# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Spec 05 I16: a privsep broker reads a submitted env file as its submitter, never as root."""

import json
import os
import pwd
import subprocess

import pytest

import tt_device_mcp.server as srv
from tt_device_mcp import privsep
from tt_device_mcp.socket_transport import current_peer_uid


def _reader(monkeypatch, result):
    """Stand in for the reading child (switching user needs root); returns the calls made."""
    calls = []

    def run(argv, **kwargs):
        calls.append((argv, kwargs))
        if isinstance(result, Exception):
            raise result
        return subprocess.CompletedProcess(argv, *result)

    monkeypatch.setattr(privsep.subprocess, "run", run)
    return calls


def test_the_submitters_env_file_is_read_as_the_submitter(monkeypatch):
    me = pwd.getpwuid(os.getuid())
    monkeypatch.setenv("BROKER_SECRET", "x")
    calls = _reader(monkeypatch, (0, b"A=1\nB=two\n", b""))
    # The path does not exist: any read by the broker itself would fail.
    assert srv.load_env_file("job.env", "/nonexistent-ws", me.pw_uid) == {"A": "1", "B": "two"}
    ((argv, kwargs),) = calls
    assert argv[-2:] == ["--", "/nonexistent-ws/job.env"]
    assert (kwargs["user"], kwargs["group"]) == (me.pw_uid, me.pw_gid)
    assert kwargs["extra_groups"] == privsep._groups_for(me)
    assert kwargs["env"] == {}
    assert kwargs["timeout"] == privsep.ENV_FILE_READ_SEC


@pytest.mark.parametrize(
    "result, reason",
    [
        ((1, b"", b"Permission denied"), "not readable by"),
        (subprocess.TimeoutExpired("head", 5), "could not be read"),
        ((0, b"x" * (privsep.ENV_FILE_MAX_BYTES + 1), b""), "larger than"),
    ],
)
def test_a_refused_slow_or_oversized_read_is_a_value_error(monkeypatch, result, reason):
    _reader(monkeypatch, result)
    with pytest.raises(ValueError, match=reason):
        privsep.read_file_as(os.getuid(), "/x/job.env")


async def _submit(monkeypatch, tmp_path, uid):
    env_file = tmp_path / "root_only.env"
    env_file.write_text("SECRET=shh\n")
    monkeypatch.setattr(srv, "job_log_dir", None)
    monkeypatch.setattr(srv, "should_privsep", lambda: True)
    monkeypatch.setattr(privsep, "should_privsep", lambda env=None: True)
    monkeypatch.setattr(srv, "privsep_identity_error", lambda: None)
    mcp = srv.create_mcp_server()
    token = current_peer_uid.set(uid)
    try:
        out = await mcp.call_tool(
            "tt_device_job_run_bg",
            {"params": {"workspace": str(tmp_path), "command": "echo hi", "env": str(env_file)}},
        )
    finally:
        current_peer_uid.reset(token)
    return json.loads(out.content[0].text)


@pytest.mark.asyncio
async def test_an_env_file_the_submitter_cannot_read_refuses_the_submission(monkeypatch, clear_job_state, tmp_path):
    asked = []

    def refuse(uid, path):
        asked.append((uid, path))
        raise ValueError("not readable by you")

    monkeypatch.setattr(srv, "read_file_as", refuse)
    body = await _submit(monkeypatch, tmp_path, os.getuid() or 1)
    assert body.get("error") == "not readable by you" and "job_id" not in body
    assert asked == [(os.getuid() or 1, str(tmp_path / "root_only.env"))]
    assert not srv.jobs


@pytest.mark.asyncio
async def test_a_caller_without_identity_has_no_env_file_read_for_it(monkeypatch, clear_job_state, tmp_path):
    monkeypatch.setattr(srv, "get_activation_script", lambda *a, **k: pytest.fail("the env file was read"))
    body = await _submit(monkeypatch, tmp_path, None)
    assert "no peer identity" in body.get("error", "") and "job_id" not in body
