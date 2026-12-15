# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Shared utilities for tt-device-mcp."""

import http.client
import json
import socket
import sys
import time

from tt_device_mcp.constants import resolve_socket

# A broker restart (an install or an autoupdate) leaves its socket gone for a few seconds, up to
# about 20 s. Retry only the connect step, and only on a refused connect or a missing socket file:
# in both cases nothing was sent, so a retried submit can never create a duplicate job.
CONNECT_WAIT_SEC = 60.0
CONNECT_BACKOFF_FIRST_SEC = 0.5
CONNECT_BACKOFF_MAX_SEC = 5.0


def _backoff_delays(wait):
    """The sleeps of one wait: 0.5 s doubling to 5 s, the last cut so they add up to ``wait``."""
    delay, left = CONNECT_BACKOFF_FIRST_SEC, wait
    while left > 0:
        yield min(delay, left)
        left -= delay
        delay = min(delay * 2, CONNECT_BACKOFF_MAX_SEC)


def retry_unreachable(attempt, *, sleep=None, wait=None):
    """Call ``attempt()`` (a connect step); on ConnectionRefusedError or FileNotFoundError only, sleep with a short
    backoff and retry until CONNECT_WAIT_SEC of sleeping is spent. Prints one line to stderr on the first wait.
    After the last retry the original exception is raised. Other errors propagate at once. ``wait`` overrides the
    budget in seconds; 0 means one attempt, no wait (probes that must report a dead broker at once)."""
    sleep = sleep or time.sleep
    wait = CONNECT_WAIT_SEC if wait is None else wait
    delays = _backoff_delays(wait)
    first = True
    while True:
        try:
            return attempt()
        except (ConnectionRefusedError, FileNotFoundError):
            delay = next(delays, None)
            if delay is None:
                raise
            if first:
                first = False
                print(
                    f"tt-device-mcp: broker not reachable; a broker restart may be in progress, "
                    f"retrying for up to {wait:g}s",
                    file=sys.stderr,
                    flush=True,
                )
            sleep(delay)


def _connect_uds(socket_path: str, timeout, *, wait=None) -> socket.socket:
    """Connect to a unix socket, retrying a refused connect / missing socket (see
    retry_unreachable). Each attempt uses a fresh socket."""

    def attempt():
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(timeout)
        try:
            sock.connect(socket_path)
        except BaseException:
            sock.close()
            raise
        return sock

    return retry_unreachable(attempt, wait=wait)


def _uds_api_call(socket_path: str, endpoint: str, method: str, data: dict, timeout: int, *, wait=None) -> dict:
    """Same request/response as api_call, but over a unix domain socket (the broker).
    ``wait`` is the connect retry budget in seconds (see retry_unreachable; None = default)."""
    conn = http.client.HTTPConnection("localhost", timeout=timeout)
    # http.client speaks HTTP; we just swap its TCP connect for an AF_UNIX one.
    try:
        conn.sock = _connect_uds(socket_path, timeout, wait=wait)
        body = json.dumps(data).encode("utf-8") if data else None
        conn.request(method, endpoint, body=body, headers={"Content-Type": "application/json"})
        resp = conn.getresponse()
        raw = resp.read().decode()
        if resp.status >= 400:
            return {"error": f"HTTP {resp.status}: {resp.reason}"}
        return json.loads(raw)
    except (OSError, ValueError) as e:
        return {"error": f"Connection failed: {e}"}
    finally:
        conn.close()


def api_call(
    port: int,
    endpoint: str,
    method: str = "POST",
    data: dict = None,
    host: str = "localhost",
    timeout: int = 30,
    wait=None,
) -> dict:
    """Call the server's REST API over its unix socket.

    Socket-only: the host broker socket if present, else this user's standalone
    daemon socket (``port``/``host`` are ignored — kept for signature compat).
    Returns the response as a dict, or ``{"error": "..."}`` on failure. ``wait`` is the connect retry budget in seconds
    (see retry_unreachable; None = default).
    """
    socket_path = resolve_socket()
    if not socket_path:
        # The socket file may be briefly absent during a broker restart.
        def _find():
            path = resolve_socket()
            if not path:
                raise FileNotFoundError("no broker socket")
            return path

        try:
            socket_path = retry_unreachable(_find, wait=wait)
        except FileNotFoundError:
            socket_path = None
    if not socket_path:
        return {
            "error": "no tt-device-mcp server reachable (have an admin start the broker on a shared host, or run 'tt-device-mcp daemon start' on a reserved box)"
        }
    return _uds_api_call(socket_path, endpoint, method, data, timeout, wait=wait)
