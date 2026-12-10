# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Spec 03 I122: the post-job gate reuses a full check with fabric that just passed after the job ended.

A hold's escalation check that passes while a job is stopped already proves the device for that job; a second full
check right after it is a minute and more of hold with no new evidence. The reuse follows the hold lift's own freshness
rule (I78): a pass on every cabled link, within HOLD_LIFT_PASS_FRESH_SEC, newer than the hold's latest fault and newer
than the job's end. Anything older, shorter or interrupted keeps the check. Device-free: every check is stubbed."""

import time

import pytest

from tests.conftest import fsm_dirty, patch_recovery
from tests.test_post_reset_gate import mesh  # noqa: F401  (fixture)
from tt_device_mcp import server as srv
from tt_device_mcp.fsm import ServerState
from tt_device_mcp.health.post_reset import FABRIC_DEBT


@pytest.fixture
def gate(mesh, monkeypatch, tmp_path):  # noqa: F811
    """A post-job gate on a held mesh whose job stopped 20 s ago and whose full check passed 10 s ago. ``ran`` records
    ``run_fabric`` of every verify the gate starts."""
    ran = []

    async def verify(expected, log, run_fabric=True, **_):
        ran.append(run_fabric)
        return True, {"snapshot": {"ok": True}, **({"fabric": {"ok": True, "detail": "ran"}} if run_fabric else {})}

    patch_recovery(monkeypatch, "_verify_device", verify)
    monkeypatch.setattr(srv, "_hugepages_shortfall", lambda: None)
    now = time.monotonic()
    fsm_dirty(srv, "gate/post-job: job ended with exit 1", why="job_killed")
    monkeypatch.setattr(srv.fsm, "fault_monotonic", now - 30)
    monkeypatch.setattr(srv, "job_stopped_monotonic", now - 20)
    monkeypatch.setattr(FABRIC_DEBT, "pass_monotonic", now - 10)
    monkeypatch.setattr(FABRIC_DEBT, "owed", "")
    log = tmp_path / "job.log"
    log.write_text("")
    return {"ran": ran, "events": mesh, "log": log, "now": now}


async def _post_job(g):
    await srv._device_health_gate(g["log"], phase="post-job", run_fabric=False, force_fabric=True)


def _reused(g) -> list:
    return [f for k, f in g["events"] if k == "fabric_pass_reused"]


@pytest.mark.asyncio
async def test_a_pass_after_the_job_and_the_fault_is_reused_and_lifts_the_hold(gate):
    FABRIC_DEBT.note_evidence({"fabric": {"ok": True}})
    assert not srv._fresh_full_pass_unproven(not_before=srv.job_stopped_monotonic)
    await _post_job(gate)
    assert gate["ran"] == [False], "no second full check"
    (event,) = _reused(gate)
    assert event["age_s"] < srv.HOLD_LIFT_PASS_FRESH_SEC and event["after_job_end_s"] > 0
    assert srv.fsm.state is ServerState.HEALTHY


@pytest.mark.asyncio
async def test_a_light_pass_after_the_job_is_not_reused(gate, monkeypatch):
    monkeypatch.setattr(FABRIC_DEBT, "pass_monotonic", 0.0)
    FABRIC_DEBT.note_evidence({"fabric": {"ok": True, "light": True}})
    assert srv._fresh_full_pass_unproven(not_before=srv.job_stopped_monotonic)
    await _post_job(gate)
    assert gate["ran"] == [True] and not _reused(gate)


@pytest.mark.asyncio
async def test_a_pass_older_than_the_freshness_bound_is_not_reused(gate, monkeypatch):
    monkeypatch.setattr(FABRIC_DEBT, "pass_monotonic", gate["now"] - srv.HOLD_LIFT_PASS_FRESH_SEC - 1)
    monkeypatch.setattr(srv, "job_stopped_monotonic", gate["now"] - srv.HOLD_LIFT_PASS_FRESH_SEC - 2)
    monkeypatch.setattr(srv.fsm, "fault_monotonic", gate["now"] - srv.HOLD_LIFT_PASS_FRESH_SEC - 3)
    await _post_job(gate)
    assert gate["ran"] == [True] and not _reused(gate)


@pytest.mark.asyncio
async def test_a_pass_older_than_the_job_end_is_not_reused(gate, monkeypatch):
    monkeypatch.setattr(srv, "job_stopped_monotonic", gate["now"] - 5)
    await _post_job(gate)
    assert gate["ran"] == [True] and not _reused(gate)


@pytest.mark.asyncio
async def test_a_pass_older_than_the_latest_fault_is_not_reused(gate, monkeypatch):
    monkeypatch.setattr(srv.fsm, "fault_monotonic", gate["now"] - 2)
    await _post_job(gate)
    assert gate["ran"] == [True] and not _reused(gate)


@pytest.mark.asyncio
async def test_a_failed_fabric_result_is_not_reused(gate):
    FABRIC_DEBT.note_fabric(False)
    await _post_job(gate)
    assert gate["ran"] == [True] and not _reused(gate)


@pytest.mark.asyncio
async def test_a_reset_since_the_pass_is_not_reused(gate):
    FABRIC_DEBT.note_reset("tt-smi -glx_reset")  # a reset voids the pass and owes a new one
    await _post_job(gate)
    assert gate["ran"] == [True] and not _reused(gate)


@pytest.mark.asyncio
async def test_no_job_end_stamp_keeps_the_check(gate, monkeypatch):
    monkeypatch.setattr(srv, "job_stopped_monotonic", 0.0)
    await _post_job(gate)
    assert gate["ran"] == [True] and not _reused(gate)
