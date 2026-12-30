# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Spec 03 I134: chips whose IOMMU modes still differ keep the device held on every path that could release it, and the
10-min bound repairs before it power-cycles. No test reaches a real device."""

from datetime import datetime, timedelta

import pytest

from tests.conftest import fsm_dirty, fsm_healthy, patch_recovery
from tests.test_cut_quick_check import _cut_job, _gate, cut  # noqa: F401 (fixture)
from tests.test_device_safety import _arm_fabric_only_deadline_hold, _setup_down_offbus
from tests.test_eth_timeout_retry import ADVANCING, mesh  # noqa: F401 (fixture)
from tests.test_hold_bound import _REAL_HOST_RUNG, _drain, _watchdog
from tests.test_post_job_fabric_reuse import _post_job, gate  # noqa: F401 (fixture)
from tests.test_verification_jobs import (  # noqa: F401 (fixtures)
    _finished,
    _job,
    broker_root,
    enum_arc,
    events,
    fabric_hold,
)
from tt_device_mcp import server as srv
from tt_device_mcp.fsm import ServerState
from tt_device_mcp.health import iommu_mode
from tt_device_mcp.health import monitor as monitor_mod
from tt_device_mcp.health.recovery import OUTCOME_TERMINAL

DIFFER = iommu_mode.DIFFER + ": 0000:04:00.0 identity, the others DMA-FQ"
ROW = {"fabric": {"ok": None, "detail": DIFFER}}


@pytest.fixture
def mixed(monkeypatch):
    """One chip in another mode, held by a process, so no repair can work."""

    async def refused(log=None):
        return ["0000:04:00.0"], ""

    monkeypatch.setattr(monitor_mod, "fabric_check_configured", lambda: True)
    monkeypatch.setattr(iommu_mode, "mismatch", lambda: DIFFER)
    monkeypatch.setattr(iommu_mode, "restore", refused)
    monkeypatch.setattr(iommu_mode, "bound", lambda bdf: True)
    monkeypatch.setattr(iommu_mode, "settle_left", lambda: 0.0)
    for name in ("last_fabric_skipped", "last_fabric_output", "last_fabric_output_at"):
        monkeypatch.setattr(srv.health_monitor, name, getattr(srv.health_monitor, name))  # put back after the test


async def _full_check():
    return None, await srv.health_monitor._iommu_modes_differ()


def _held():
    assert srv.fsm.state is ServerState.RECOVERING and srv._device_unavailable_for_tenant()
    assert srv.fsm.record.why == srv.FABRIC_RELIFT_WHY, "the re-check that repairs the modes owns the hold"
    assert DIFFER in srv.fsm.record.detail


@pytest.mark.asyncio
async def test_the_read_only_pass_before_an_outside_step_holds(mesh, mixed):  # noqa: F811
    mesh["eth"] = ADVANCING
    fsm_healthy(srv)
    await srv.device_health_gate(None, phase="pre-step", run_fabric=False, with_recover=False)
    _held()
    assert mesh["resets"] == []


@pytest.mark.asyncio
async def test_a_reused_full_check_does_not_hide_modes_that_differ_now(gate, monkeypatch):  # noqa: F811
    async def verify(expected, log, run_fabric=True, **_):
        return True, {"snapshot": {"ok": True}, **ROW}

    patch_recovery(monkeypatch, "_verify_device", verify)
    await _post_job(gate)
    _held()


@pytest.mark.asyncio
async def test_a_cut_that_only_lacks_one_mode_is_held_without_a_reset(cut, mixed):  # noqa: F811
    _cut_job(cut)
    await _gate()
    assert cut["resets"] == [] and "kill_mesh_reset" not in cut["events"]
    _held()


@pytest.mark.asyncio
async def test_a_cut_with_another_fault_keeps_its_recovery(cut, mixed):  # noqa: F811
    cut["core"] = {"state": "hit", "chips": 32, "cores": 4480, "not_done": 3, "ms": 900}
    _cut_job(cut)
    await _gate()
    assert cut["resets"], "a core still running owes the reset whatever the modes are"


@pytest.mark.asyncio
async def test_a_clean_stop_whose_full_check_finds_modes_that_differ_is_held_without_a_reset(
    cut, mixed, monkeypatch  # noqa: F811
):
    monkeypatch.setattr(srv.health_monitor, "verify_fabric_health", _full_check)
    _cut_job(cut, quick=False)
    await _gate()
    assert "kill_reset_deferred" in cut["events"] and cut["resets"] == []
    _held()


@pytest.mark.asyncio
@pytest.mark.parametrize("pass_on", [True, False])
@pytest.mark.parametrize("why", ["off_bus", "eth_frozen", "foreign_holder"])
async def test_an_idle_lift_hands_the_hold_to_the_repairing_re_check(
    mesh, mixed, monkeypatch, why, pass_on  # noqa: F811
):
    monkeypatch.setenv("TT_DEVICE_MCP_AUTO_FABRIC", str(int(pass_on)))
    monkeypatch.setattr(srv.FABRIC_DEBT, "runs_here", lambda expected: pass_on)
    monkeypatch.setattr(srv, "_hugepages_shortfall", lambda: None)
    monkeypatch.setattr(srv.health_monitor, "verify_fabric_health", _full_check)
    mesh["eth"] = ADVANCING
    fsm_dirty(srv, "a hold", why=why, dirty=False)
    await srv._attempt_idle_relift()
    _held()
    assert mesh["resets"] == []


@pytest.mark.asyncio
async def test_the_bound_repairs_through_its_check_window_then_sweeps_and_cycles(monkeypatch, clear_job_state):
    """After the bound's mesh reset the re-check gets the window to repair the modes. Then the sweep runs; its check
    without a verdict is no recovery, so the cycle fires."""
    escalations, _alerts, _events = _arm_fabric_only_deadline_hold(
        monkeypatch, why=srv.FABRIC_RELIFT_WHY, detail=DIFFER, age_min=10.1
    )
    _watchdog(monkeypatch)
    monkeypatch.setattr(srv, "_fabric_77_only_hold", lambda: True)
    monkeypatch.setattr(srv, "_hold_bound_host_rung", _REAL_HOST_RUNG)
    monkeypatch.setattr(srv, "_auto_power_cycle_enabled", lambda: True)
    monkeypatch.setattr(srv, "_bound_tenant_blocker", lambda bound: None)
    monkeypatch.setattr(srv.recovery_mechanism, "auto_recovery_allowed", lambda action, *, tenant_active: (True, "ok"))
    # An earlier sweep of this episode is older than the window: it does not stand in for the last one.
    monkeypatch.setattr(srv.recovery_mechanism, "unverified_sweep_77_since", srv.device_hold_episode_since)
    sweeps, cycles = [], []

    async def ladder(kind, *a, **_):
        escalations.append(kind)
        srv.health_monitor.last_fabric_output, srv.health_monitor.last_fabric_output_at = DIFFER, datetime.now()
        return OUTCOME_TERMINAL

    async def sweep(*a, **k):
        sweeps.append(k["fabric_77_unverified"])
        return False

    async def cycle(log, cause):
        cycles.append(str(cause))

    monkeypatch.setattr(srv.galaxy_recovery, "escalate", ladder)
    monkeypatch.setattr(srv.galaxy_recovery, "_settle_and_verify_before_host_rung", sweep)
    monkeypatch.setattr(srv, "_auto_power_cycle_host", cycle)
    srv._check_hold_deadline(now=datetime.now())
    await _drain()
    srv._check_hold_deadline(now=datetime.now() + timedelta(seconds=srv._HOLD_BOUND_CHECK_SEC - 30))
    await _drain()
    assert escalations == ["present-forced"] and sweeps == [] and cycles == [], "the repair gets its window"
    srv._check_hold_deadline(now=datetime.now() + timedelta(seconds=srv._HOLD_BOUND_CHECK_SEC + 5))
    await _drain()
    assert escalations == ["present-forced"] and sweeps == [True] and len(cycles) == 1


@pytest.mark.asyncio
async def test_a_down_hold_with_the_automatic_pass_off_stays(monkeypatch, tmp_path, clear_job_state):
    _setup_down_offbus(monkeypatch, tmp_path)
    monkeypatch.setattr(srv.FABRIC_DEBT, "runs_here", lambda expected: False)

    async def verify(expected, log, run_fabric=True, **_):
        return True, {"snapshot": {"ok": True}, **ROW}

    patch_recovery(monkeypatch, "_verify_device", verify)
    await srv._attempt_down_offbus_recheck()
    assert srv.fsm.state is ServerState.DOWN


@pytest.mark.asyncio
async def test_an_operators_lucky_fabric_check_lifts_nothing(
    monkeypatch, broker_root, fabric_hold, enum_arc, events  # noqa: F811
):
    async def observe(*a, **k):
        return True, {"snapshot": {"ok": True}, **ROW}

    monkeypatch.setattr(srv.fsm, "observe", observe)
    job = _finished(_job("501", f"{broker_root}/fabric-check.sh", peer_uid=0))
    assert not await srv._settle_verification_job(job)
    assert srv.fsm.state is ServerState.RECOVERING


@pytest.mark.asyncio
@pytest.mark.parametrize("window_open", [True, False])
async def test_the_re_check_starts_no_second_ladder_inside_the_bounds_window(
    mesh, mixed, monkeypatch, window_open  # noqa: F811
):
    climbs = []
    checks = []

    async def climb(*a):
        climbs.append(1)
        return True

    async def full_check():
        checks.append(1)
        return await _full_check()

    monkeypatch.setattr(srv, "_hugepages_shortfall", lambda: None)
    monkeypatch.setattr(srv.health_monitor, "verify_fabric_health", full_check)
    monkeypatch.setattr(srv, "_fabric_77_bound_reached", lambda: True)
    monkeypatch.setattr(srv, "_fabric_77_fallback", climb)
    monkeypatch.setattr(srv, "_hold_bound_check_pending", lambda age: window_open)
    fsm_dirty(srv, DIFFER, why=srv.FABRIC_RELIFT_WHY, dirty=False)
    # A re-check of this episode ran past its backoff, so the next one is due now (a fresh episode would wait it out).
    monkeypatch.setattr(srv, "_fabric_77_recheck_since", srv.fsm.record.since)
    monkeypatch.setattr(srv, "_fabric_77_rechecks", 1)
    monkeypatch.setattr(
        srv, "_fabric_77_recheck_monotonic", srv.time.monotonic() - srv.FABRIC_77_HUGEPAGES_RECHECK_SEC - 1
    )
    srv.health_monitor.last_fabric_skipped = True
    srv.health_monitor.last_fabric_output = DIFFER
    await srv._attempt_idle_relift()
    _held()
    assert checks == [1]
    assert climbs == ([] if window_open else [1])
