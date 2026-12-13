# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Spec 03 I61: a post-job eth read that times out keeps what the probe printed, says how far it got, and is not
read again when it had already reached the core sweep (a second ~32 s read of that mesh learns nothing).

Only stand-in probes are spawned (``sh``); the real probe and ttexalens are never run. The monitor's leaf calls
(``eth.build``, ``eth.check``) are stubbed, so the real retry decision runs."""

import json

import pytest

from tt_device_mcp import server as srv
from tt_device_mcp.health import chip_state
from tt_device_mcp.health import monitor as monitor_mod
from tt_device_mcp.health.monitor import ETH_COULD_NOT_CHECK, eth_read_progress, eth_read_timed_out
from tt_device_mcp.health.monitors import eth, subproc

ATTACH = "eth-heartbeat-probe: phase attach\n"
ETH_PASS = "eth-heartbeat-probe: phase eth dev0@0000:01:00.0\neth-links: measured=16 down=0 unreadable=0\n"
SWEEP = "core-state-probe: phase cores dev0@0000:01:00.0\n"
NOT_DONE = "core-state-probe: dev0@0000:01:00.0:1-1 go_msg signal not done (0x80)\n"


async def _probe(script: str, timeout: float = 1.0):
    return await subproc.run_probe(
        ["sh", "-c", script], timeout_sec=timeout, track=lambda p: None, stream=False, env={}, name="eth-heartbeat"
    )


@pytest.mark.asyncio
async def test_a_timed_out_probe_keeps_its_phase_and_not_done_lines():
    rc, out = await _probe(f"printf '%s' '{ATTACH}{ETH_PASS}{SWEEP}{NOT_DONE}'; sleep 30")
    assert rc is None
    text = out.decode()
    assert text.splitlines() == (ATTACH + ETH_PASS + SWEEP + NOT_DONE).splitlines()
    assert eth_read_progress(text) == (SWEEP.strip(), True)


@pytest.mark.asyncio
async def test_a_probe_that_finishes_returns_all_its_output_and_its_rc():
    rc, out = await _probe("printf 'one\\ntwo\\n'; exit 3")
    assert (rc, out) == (3, b"one\ntwo\n")


@pytest.fixture
def read(monkeypatch):
    """The first eth read of a post-job gate is ``st["text"]``, killed on its timeout, with the reads counted."""
    st = {"text": "", "reads": 0}

    async def check(argv, env, *, timeout_sec, track, cwd=None, reap_sec=0.0):
        st["reads"] += 1
        return None, st["text"]

    mon = srv.health_monitor
    monkeypatch.delenv("TT_DEVICE_MCP_ETH_HEARTBEAT_CMD", raising=False)
    monkeypatch.setattr(chip_state, "unreadable_lost", lambda: [])
    monkeypatch.setattr(eth, "build", lambda: (["probe"], {}))
    monkeypatch.setattr(eth, "check", check)
    monkeypatch.setattr(monitor_mod, "ETH_POST_JOB_RETRY_SETTLE_SEC", 0.0)
    monkeypatch.setattr(mon, "last_eth_timeout_progress", None)  # teardown restores what the test leaves
    return st, mon


@pytest.mark.asyncio
async def test_a_read_that_timed_out_with_a_core_not_done_is_not_read_again(read):
    st, mon = read
    st["text"] = (ATTACH + ETH_PASS + SWEEP + NOT_DONE).strip()
    ok, detail = await mon._post_job_eth_read(True, None)
    assert st["reads"] == 1
    assert ok is None and eth_read_timed_out(detail) and ETH_COULD_NOT_CHECK in detail
    assert f"last phase: {SWEEP.strip()}" in detail


@pytest.mark.asyncio
async def test_a_read_that_timed_out_inside_the_core_sweep_is_not_read_again(read):
    st, mon = read
    st["text"] = (ATTACH + ETH_PASS + SWEEP).strip()
    ok, detail = await mon._post_job_eth_read(True, None)
    assert st["reads"] == 1 and ok is None and eth_read_timed_out(detail)


@pytest.mark.asyncio
async def test_a_read_that_hung_in_attach_is_still_read_again(read):
    st, mon = read
    st["text"] = ATTACH.strip()
    ok, detail = await mon._post_job_eth_read(True, None)
    assert st["reads"] == 2
    assert ok is None and eth_read_timed_out(detail) and "last phase: eth-heartbeat-probe: phase attach" in detail


@pytest.mark.asyncio
async def test_a_read_that_timed_out_with_no_output_is_still_read_again(read):
    st, mon = read
    ok, detail = await mon._post_job_eth_read(True, None)
    assert st["reads"] == 2 and ok is None and eth_read_timed_out(detail)
    assert mon.last_eth_timeout_progress is None


@pytest.mark.asyncio
async def test_a_timed_out_read_leaves_the_link_baseline_and_drop_alone(read):
    st, mon = read
    path = srv.health_dir() / mon.ETH_LINK_BASELINE_FILE
    path.write_text(json.dumps({"links": 20}))
    st["text"] = (ATTACH + ETH_PASS + SWEEP + NOT_DONE).strip()  # measured=16, below the mark of 20
    ok, detail = await mon._post_job_eth_read(True, None)
    assert ok is None and eth_read_timed_out(detail)
    assert mon.last_eth_link_drop == ""
    assert json.loads(path.read_text()) == {"links": 20}
    st["text"] = st["text"].replace("measured=16", "measured=24")  # above the mark: still no ratchet
    await mon._post_job_eth_read(True, None)
    assert json.loads(path.read_text()) == {"links": 20}


@pytest.mark.asyncio
async def test_the_retry_ignores_a_futile_flag_an_earlier_read_left(read, monkeypatch):
    st, mon = read
    reads = []

    async def timed_out(*, timeout_sec, core_job=None):
        reads.append(timeout_sec)
        return None, f"{ETH_COULD_NOT_CHECK}: {eth.READ_TIMED_OUT}"

    monkeypatch.setattr(mon, "verify_eth_heartbeat", timed_out)
    mon.last_eth_timeout_progress = (SWEEP.strip(), True)  # left by an earlier read of the shared monitor
    ok, detail = await mon._post_job_eth_read(True, None)
    assert len(reads) == 2 and ok is None and eth_read_timed_out(detail)
