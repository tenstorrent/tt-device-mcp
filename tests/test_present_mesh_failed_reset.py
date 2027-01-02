# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""A mesh reset that left every chip present and failed its full check goes straight to the ladder (spec 04 I79, I87).

A job ends killed, a chip drops, the bridge reset returns it, and the gate's one mesh reset brings all 32 chips back
with ARC ready: only the fabric then fails. The gate does not sit in the reset backoff until the 10-min bound; it runs
the last-chance sweep and asks for the power cycle now. While a backoff does stand for a hold whose reset failed its
full check, a waiting job's pre-job gate reuses that failed verdict and runs no fabric pass (spec 03 I78). No test
reaches a real reset."""

import time
from datetime import datetime

import pytest

from tests.conftest import patch_health_event, patch_recovery
from tests.test_arc_not_ready import EXPECTED, _fake_sysfs, _live_health
from tests.test_device_safety import _no_holders
from tt_device_mcp import server as srv
from tt_device_mcp.fsm import ServerState

ALL = range(EXPECTED)


def _rig(monkeypatch, tmp_path, *, rc=0, reset_leaves_arc_ready=True, verdict_failed=True, failed_on_fabric=True):
    """A post-job gate on a fake 32-chip bus whose chips all read ARC-not-ready, so the router picks the mesh reset.
    The reset stub models a launched reset that exits ``rc`` and fails its own full check, on the fabric pass or
    (``failed_on_fabric`` false) on an earlier step. Returns the recorder."""
    sysfs = _fake_sysfs(monkeypatch, tmp_path, enodata=ALL)
    _live_health(monkeypatch)
    dev = tmp_path / "dev"
    dev.mkdir()
    for i in ALL:
        (dev / str(i)).write_text("")
    monkeypatch.setattr(srv, "TT_DEV_DIR", str(dev))
    _no_holders(monkeypatch)
    srv.device_op_lock = None
    monkeypatch.setenv("TT_DEVICE_MCP_DEVICE_OP_LOCK", "/proc/nonexistent/nope")
    monkeypatch.setenv("TT_DEVICE_MCP_AUTO_POWER_CYCLE", "1")
    monkeypatch.setattr(srv, "device_fault_reported", "")
    monkeypatch.setattr(srv, "device_op_active", "")
    monkeypatch.setattr(srv, "isolated_chips", set())
    monkeypatch.setattr(srv, "capture_incident", lambda *a, **k: None)
    monkeypatch.setattr(srv, "chip_snapshot_event", lambda *a, **k: {})
    monkeypatch.setattr(srv.recovery_mechanism, "scope_active", lambda: None)
    monkeypatch.setattr(srv.recovery_mechanism, "auto_recovery_allowed", lambda action, *, tenant_active: (True, "ok"))
    srv.recovery_mechanism.last_reset_monotonic = 0.0
    srv.recovery_mechanism.last_reset_failed = False
    rec = {"resets": 0, "sweeps": 0, "cycles": 0, "events": [], "sysfs": sysfs}
    patch_health_event(monkeypatch, lambda kind, **k: rec["events"].append(kind))

    async def reset(indices, log):
        rec["resets"] += 1
        mech = srv.recovery_mechanism
        mech.last_reset_monotonic = time.monotonic()
        mech.last_reset_rc = rc
        mech.last_reset_failed = verdict_failed
        mech.last_reset_exit_nonzero = rc != 0
        if verdict_failed:
            mech.mark_mesh_reset_failed()
            srv.health_monitor.last_fabric_ok = False if failed_on_fabric else None
            srv.health_monitor.last_fabric_output_at = datetime.now()
        if reset_leaves_arc_ready:
            sysfs["nodata"].clear()
        return False

    async def verify(expected, log, run_fabric=True, **_):
        return False, {"fabric": {"ok": False, "detail": "fabric open failed (rc=134)"}}

    async def sweep(*a, **k):
        rec["sweeps"] += 1
        return False  # the full ladder ran, the mesh stayed unhealthy

    async def power_cycle(log, reason):
        rec["cycles"] += 1

    patch_recovery(monkeypatch, "_reset_and_verify_device", reset)
    patch_recovery(monkeypatch, "_verify_device", verify)
    monkeypatch.setattr(srv.galaxy_recovery, "_settle_and_verify_before_host_rung", sweep)
    monkeypatch.setattr(srv, "_auto_power_cycle_host", power_cycle)
    return rec


@pytest.mark.asyncio
async def test_present_mesh_failed_reset_goes_to_the_ladder_at_once(monkeypatch, tmp_path, clear_job_state):
    """All 32 chips present with ARC ready after the gate's one mesh reset, and its full check failed: the same pass
    runs the last-chance sweep (the full ladder) and requests the power cycle; no backoff is waited out."""
    rec = _rig(monkeypatch, tmp_path)
    srv._mark_device_dirty("job ended killed")

    await srv._device_health_gate(None, phase="post-job", run_fabric=True)

    assert rec["resets"] == 1
    assert rec["sweeps"] == 1, "the full ladder and last-chance sweep run before the power cycle"
    assert rec["cycles"] == 1, "the power cycle was left to the 10-min bound"
    assert "host_rung_not_deferred" in rec["events"]
    assert srv.fsm.state is not ServerState.HEALTHY, "a failed full check never releases the hold"


@pytest.mark.asyncio
async def test_present_mesh_sweep_recovery_releases_without_a_power_cycle(monkeypatch, tmp_path, clear_job_state):
    """The sweep's own full check passing ends the pass: no power cycle is asked for."""
    rec = _rig(monkeypatch, tmp_path)

    async def sweep(*a, **k):
        rec["sweeps"] += 1
        return True

    monkeypatch.setattr(srv.galaxy_recovery, "_settle_and_verify_before_host_rung", sweep)
    srv._mark_device_dirty("job ended killed")

    await srv._device_health_gate(None, phase="post-job", run_fabric=True)

    assert rec["sweeps"] == 1 and rec["cycles"] == 0


@pytest.mark.asyncio
async def test_failed_reset_with_arc_still_not_ready_keeps_the_backoff(monkeypatch, tmp_path, clear_job_state):
    """A chip still ARC-not-ready after the reset is not a present, verified mesh: the backoff and the two-strike
    rule stand, and the bound's ladder owns the rest."""
    rec = _rig(monkeypatch, tmp_path, reset_leaves_arc_ready=False)
    srv._mark_device_dirty("job ended killed")

    await srv._device_health_gate(None, phase="post-job", run_fabric=True)

    assert rec["resets"] == 1 and rec["sweeps"] == 0 and rec["cycles"] == 0


@pytest.mark.asyncio
async def test_failed_reset_that_did_not_fail_on_the_fabric_keeps_the_backoff(monkeypatch, tmp_path, clear_job_state):
    """A full check that failed on the snapshot or eth step, with no fabric verdict, is not the fabric-open failure."""
    rec = _rig(monkeypatch, tmp_path, failed_on_fabric=False)
    srv._mark_device_dirty("job ended killed")

    await srv._device_health_gate(None, phase="post-job", run_fabric=True)

    assert rec["resets"] == 1 and rec["sweeps"] == 0 and rec["cycles"] == 0


@pytest.mark.asyncio
async def test_failed_reset_that_exited_nonzero_keeps_the_backoff(monkeypatch, tmp_path, clear_job_state):
    """A reset command that hard-exited is not the fabric-only failure: the two-strike rule stands."""
    rec = _rig(monkeypatch, tmp_path, rc=1)
    srv._mark_device_dirty("job ended killed")

    await srv._device_health_gate(None, phase="post-job", run_fabric=True)

    assert rec["resets"] == 1 and rec["sweeps"] == 0 and rec["cycles"] == 0


@pytest.mark.asyncio
async def test_failed_reset_with_no_verdict_keeps_the_backoff(monkeypatch, tmp_path, clear_job_state):
    """A reset whose verify could not run (a 77: no verdict) is not a failed full check: no climb."""
    rec = _rig(monkeypatch, tmp_path, verdict_failed=False)
    srv._mark_device_dirty("job ended killed")

    await srv._device_health_gate(None, phase="post-job", run_fabric=True)

    assert rec["resets"] == 1 and rec["sweeps"] == 0 and rec["cycles"] == 0


@pytest.mark.asyncio
async def test_no_power_cycle_without_the_power_cycle_rung_opted_in(monkeypatch, tmp_path, clear_job_state):
    """With no power cycle available the fast escalation reaches no host rung: the hold stands."""
    rec = _rig(monkeypatch, tmp_path)
    monkeypatch.setenv("TT_DEVICE_MCP_AUTO_POWER_CYCLE", "0")
    srv._mark_device_dirty("job ended killed")

    await srv._device_health_gate(None, phase="post-job", run_fabric=True)

    assert rec["cycles"] == 0 and rec["sweeps"] == 0
    assert srv.fsm.state is not ServerState.HEALTHY


# -- the backoff reuses the failed verdict ---------------------------------------------------------


def _backoff_rig(monkeypatch, tmp_path, *, cooling, exit_nonzero=False, mesh_reset_spent=True):
    """A held, dirty mesh with the lift unproven; its reset failed 60 s ago (``cooling``) or long ago. Returns the
    list of verify calls as ``run_fabric`` flags."""
    rec = _rig(monkeypatch, tmp_path)
    rec["sysfs"]["nodata"].clear()  # enum + ARC read healthy: only the fabric verdict is missing
    srv._mark_device_dirty("job ended killed")
    srv.recovery_mechanism.last_reset_failed = cooling
    srv.recovery_mechanism.last_reset_exit_nonzero = exit_nonzero
    monkeypatch.setattr(srv.recovery_mechanism, "mesh_reset_spent", lambda *a, **k: mesh_reset_spent)
    srv.recovery_mechanism.last_reset_monotonic = time.monotonic() - (60.0 if cooling else 100_000.0)
    monkeypatch.setattr(srv, "_hold_lift_unproven", lambda: "no fabric pass has passed on the full cabling")
    monkeypatch.setattr(srv, "_hugepages_shortfall", lambda: None)
    calls = []

    async def verify(expected, log, run_fabric=True, **_):
        calls.append(run_fabric)
        return False, {"fabric": {"ok": False, "detail": "fabric open failed (rc=134)"}}

    patch_recovery(monkeypatch, "_verify_device", verify)
    return rec, calls


@pytest.mark.asyncio
async def test_prejob_gate_runs_no_fabric_pass_during_a_backoff(monkeypatch, tmp_path, clear_job_state):
    """A waiting job's pre-job gate, inside the backoff of a hold whose reset failed its full check, reuses that
    verdict: no fabric pass, no reset, the hold stands."""
    rec, calls = _backoff_rig(monkeypatch, tmp_path, cooling=True)
    resets_before = rec["resets"]

    await srv._device_health_gate(None, phase="pre-job", run_fabric=False)

    assert True not in calls, "the pre-job gate re-ran the fabric pass inside the backoff"
    assert rec["resets"] == resets_before and rec["cycles"] == 0
    assert "prejob_full_check_skipped_backoff" in rec["events"]
    assert srv.fsm.state is not ServerState.HEALTHY
    assert (
        srv.fsm.record.dirty and srv.fsm.record.why != "fabric_unverified"
    ), "enum+ARC alone must not turn the failed hold into a fabric-unverified one"


@pytest.mark.asyncio
async def test_prejob_gate_still_runs_its_full_check_outside_a_backoff(monkeypatch, tmp_path, clear_job_state):
    """With no backoff in force the held, dirty device's one pre-job full check is unchanged (spec 03 I78)."""
    rec, calls = _backoff_rig(monkeypatch, tmp_path, cooling=False)

    await srv._device_health_gate(None, phase="pre-job", run_fabric=False)

    assert True in calls
    assert "prejob_full_check_skipped_backoff" not in rec["events"]


@pytest.mark.asyncio
@pytest.mark.parametrize("kwargs", [{"exit_nonzero": True}, {"mesh_reset_spent": False}])
async def test_prejob_gate_runs_its_full_check_when_the_backoff_is_not_a_failed_full_check(
    monkeypatch, tmp_path, clear_job_state, kwargs
):
    """A backoff from a reset that hard-exited, or one not this hold's mesh reset, is no standing fabric verdict."""
    rec, calls = _backoff_rig(monkeypatch, tmp_path, cooling=True, **kwargs)

    await srv._device_health_gate(None, phase="pre-job", run_fabric=False)

    assert True in calls
    assert "prejob_full_check_skipped_backoff" not in rec["events"]


@pytest.mark.parametrize("rc, exit_nonzero", [(1, True), (0, False)])
def test_an_operator_reset_records_whether_it_exited_non_zero(monkeypatch, rc, exit_nonzero):
    """The backoff's standing verdict reads the exit of the last reset, operator's or the broker's."""
    monkeypatch.setattr(srv.recovery_mechanism, "last_reset_exit_nonzero", not exit_nonzero)
    monkeypatch.setattr(srv.recovery_mechanism, "mark_mesh_reset_failed", lambda: None)

    srv._note_operator_reset_outcome(rc, False, time.monotonic(), ["tt-smi", "-glx_reset"])

    assert srv.recovery_mechanism.last_reset_exit_nonzero is exit_nonzero
