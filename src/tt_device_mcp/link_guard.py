# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Spec 03 I132: the link guard, the dead-chip containment alone, for a host whose device the broker must not own.

Every LINK_WATCH_SEC it reads, for each chip the kernel lists, the port directly above it (the port's own config space,
never the chip) and PCI-removes a chip whose link dropped, so no reader on the host reaches a dead chip. Each removal is
one line in REMOVAL_LOG. It holds no device lock, opens no chip and runs no job, health or fabric check, reset, ladder
rung or power cycle: the host's own team owns recovery. While any chip reset runs on the host (a process
``job_reap.is_chip_reset_argv`` names, whoever started it) it reads and removes nothing, and it resumes on the next tick
after the last one exits. It refuses to start while the broker is active on the host, and stops when one becomes active.
"""

from __future__ import annotations

import logging
import os
import signal
import subprocess
import threading
import time
from datetime import datetime, timezone
from typing import Optional
from zoneinfo import ZoneInfo

from tt_device_mcp import job_reap
from tt_device_mcp.health import pcie_quiet
from tt_device_mcp.health.monitors import pci
from tt_device_mcp.telemetry import LINK_WATCH_SEC

REMOVAL_LOG = "/var/log/tt-device-link-guard/removals.log"
# How long a removal's log line waits for its remove: one behind a hung endpoint can block in the kernel for good.
REMOVE_WAIT_SEC = 5.0
BROKER_UNIT = "tt-device-broker.service"
SYSTEMCTL_TIMEOUT_SEC = 10
# How often a running guard checks that no broker has started beside it since.
BROKER_RECHECK_SEC = 10.0
# The refusal's exit code; the unit does not restart on it.
EXIT_BROKER_ACTIVE = 2


def chip_links() -> dict:
    """``{chip: (address, port above it)}`` for every chip the kernel lists. A chip already off the kernel's bus is
    absent: nothing to guard."""
    out = {}
    for idx in pci.sysfs_chip_ids():
        bdf = pci.chip_pci_bdf(idx)
        port = pci.parent_bridge(bdf)
        if bdf and port:
            out[idx] = (bdf, port)
    return out


def resets_running() -> dict:
    """``{pid: command line}`` of every chip reset running on the host, from the process table alone."""
    try:
        names = os.listdir(job_reap.PROC_DIR)
    except OSError:
        return {0: "process table unreadable"}
    out = {}
    for name in names:
        if name.isdigit():
            argv = job_reap._proc_argv(int(name))
            if job_reap.is_chip_reset_argv(argv):
                out[int(name)] = " ".join(argv)[:200]
    return out


def link_trigger(bdf: str, port: str) -> str:
    """Why the chip at ``bdf`` is dead, from the port above it alone, or ""."""
    if pcie_quiet.port_link_active(pci.PCI_DEVICES_DIR / port) is False:
        return "link down (Data Link Layer Link Active clear at the port above it)"
    return ""


def _attr(bdf: str, name: str) -> str:
    try:
        return (pci.PCI_DEVICES_DIR / bdf / name).read_text().strip()
    except OSError:
        return "?"


def _root_port(bdf: str) -> str:
    top = bdf
    while (up := pci.parent_bridge(top)) is not None:
        top = up
    return top


def broker_active() -> bool:
    """Whether the broker's unit is active here. A systemctl that does not answer counts as active."""
    try:
        r = subprocess.run(
            ["systemctl", "is-active", "--quiet", BROKER_UNIT], timeout=SYSTEMCTL_TIMEOUT_SEC, stdin=subprocess.DEVNULL
        )
    except FileNotFoundError:
        return False
    except (OSError, subprocess.SubprocessError):
        return True
    return r.returncode == 0


class _UtcPacific(logging.Formatter):
    """``2026-06-11 15:25:04 UTC / 08:25:04 PDT``, as the broker's own log stamps a line (without importing it)."""

    def formatTime(self, record, datefmt=None):  # noqa: ARG002 - datefmt unused by design
        dt = datetime.fromtimestamp(record.created, tz=timezone.utc)
        try:
            pacific = dt.astimezone(ZoneInfo("America/Los_Angeles")).strftime(" / %H:%M:%S %Z")
        except Exception:  # noqa: BLE001 - no tz database: UTC alone
            pacific = ""
        return f"{dt:%Y-%m-%d %H:%M:%S} UTC{pacific}"


def removal_logger(path: str = REMOVAL_LOG) -> logging.Logger:
    """A logger writing world-readable lines stamped in UTC and Pacific time to ``path``."""
    os.makedirs(os.path.dirname(path), mode=0o755, exist_ok=True)
    handler = logging.FileHandler(path)
    os.chmod(path, 0o644)
    handler.setFormatter(_UtcPacific(fmt="%(asctime)s | %(message)s"))
    log = logging.getLogger("tt-device-link-guard")
    log.handlers[:] = [handler]
    log.setLevel(logging.INFO)
    log.propagate = False
    return log


class LinkGuard:
    def __init__(self, removals: logging.Logger) -> None:
        self._removals = removals
        self._removing: dict = {}  # address -> the thread of its remove
        self._failed: set = set()  # addresses whose last remove failed: retried each tick, logged once
        self._resets: dict = {}
        self.stop = threading.Event()

    def tick(self) -> list:
        """One read. Returns the addresses it removed."""
        resets = resets_running()
        if resets:
            if not self._resets:
                print(f"link-guard: standing down while a chip reset runs: {resets}", flush=True)
            self._resets = resets
            return []
        if self._resets:
            print("link-guard: no chip reset runs; watching again", flush=True)
            self._resets = {}
        removed = []
        for idx, (bdf, port) in sorted(chip_links().items(), key=lambda kv: int(kv[0])):
            busy = self._removing.get(bdf)
            if busy is not None and busy.is_alive():
                continue
            trigger = link_trigger(bdf, port)
            # A reset that started since this tick's scan takes links down itself.
            if trigger and not resets_running():
                self._contain(bdf, port, trigger)
                removed.append(bdf)
        return removed

    def _contain(self, bdf: str, port: str, trigger: str) -> None:
        link = f"{_attr(port, 'current_link_speed')} x{_attr(port, 'current_link_width')}"
        outcome: list = []

        def remove() -> None:
            try:
                (pci.PCI_DEVICES_DIR / bdf / "remove").write_text("1")
                outcome.append("removed")
            except OSError as e:
                outcome.append(f"remove failed ({e})")

        t = threading.Thread(target=remove, name=f"link-guard-remove-{bdf}", daemon=True)
        self._removing[bdf] = t
        t.start()
        t.join(REMOVE_WAIT_SEC)
        result = outcome[0] if outcome else f"remove still running after {REMOVE_WAIT_SEC:g} s"
        if result.startswith("remove failed"):
            if bdf in self._failed:
                return
            self._failed.add(bdf)
        else:
            self._failed.discard(bdf)
        self._removals.info(f"{result} {bdf} (root port {_root_port(port)}, link {link}): {trigger}")

    def run(self) -> int:
        """Ticks until stopped (0), or until a broker is found active here (EXIT_BROKER_ACTIVE): the broker then owns
        the device's containment, and a removal under it would leave it a chip it never saw go."""
        checked = time.monotonic()
        while not self.stop.is_set():
            if time.monotonic() - checked >= BROKER_RECHECK_SEC:
                checked = time.monotonic()
                if broker_active():
                    print(f"link-guard: {BROKER_UNIT} is active on this host; stopping", flush=True)
                    return EXIT_BROKER_ACTIVE
            try:
                self.tick()
            except Exception as e:  # noqa: BLE001 - the guard must outlive any one bad read
                print(f"link-guard: read failed: {e!r}", flush=True)
            self.stop.wait(LINK_WATCH_SEC)
        return 0


def main(removals: Optional[logging.Logger] = None) -> int:
    if broker_active():
        print(f"link-guard: refusing to start: {BROKER_UNIT} is active on this host", flush=True)
        return EXIT_BROKER_ACTIVE
    guard = LinkGuard(removals or removal_logger())
    signal.signal(signal.SIGTERM, lambda *_: guard.stop.set())
    links = chip_links()
    blind = sorted(
        bdf for bdf, port in links.values() if pcie_quiet.port_link_active(pci.PCI_DEVICES_DIR / port) is None
    )
    print(f"link-guard: watching {len(links)} chip(s); removals go to {REMOVAL_LOG}", flush=True)
    if blind:
        print(f"link-guard: the port above {', '.join(blind)} does not report link state; never removed", flush=True)
    return guard.run()
