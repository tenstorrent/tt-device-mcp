# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Spec 04 I76: TT_DEVICE_MCP_MESH_RESET_OFF=1 keeps every tt-smi Galaxy tray reset from running.

Every path that can reach one is driven here down to the process launch, with the launch itself recorded and
never made: the 10-min bound's ladder, the hold-deadline escalation, the gate's mesh-reset rung, the
last-chance sweep before a power cycle, and the operator's reset tool. Each is run with the switch unset first
(the same driver does reach the launch) and then set (it does not). The hold stays, and only a just-passed
full check with fabric lifts it (spec 03 I78 is unchanged): with no reset to run, an idle hold is re-checked at a
bounded interval and lifts on a pass alone. No test reaches a real reset."""

from datetime import datetime

import pytest
from starlette.testclient import TestClient

from tests.conftest import fsm_dirty
from tests.test_below_floor_offbus_ladder import GONE, SHORT, _bound_ladder, _clock, _rig
from tests.test_full_ladder_before_cycle import COOLDOWN_SEC, _age, _cooldown_deferred
from tt_device_mcp import server as srv
from tt_device_mcp.device_holders import HolderScan
from tt_device_mcp.health.recovery import galaxy

SWITCH = "TT_DEVICE_MCP_MESH_RESET_OFF"


def _real_funnel(monkeypatch, tmp_path):
    """The ladder rig with the real reset funnel back in place: only the process launch is recorded."""
    order, events, counters = _rig(monkeypatch, tmp_path, held_min=11)
    return (order, events, counters, _unstub(monkeypatch))


def _unstub(monkeypatch):
    """Put the real reset funnel and the real reset-and-verify back over a rig that faked them; record launches."""
    rm = srv.recovery_mechanism
    launched = []

    async def run(argv, log, owner="[broker]health-gate", on_output=None, **k):
        launched.append(list(argv))
        return 1, ""

    async def pollers(active, log):
        return []

    async def idle(*a, **k):
        return None

    monkeypatch.setattr(rm, "reset_with_quiesce", type(rm).reset_with_quiesce.__get__(rm))
    for rec in (srv.galaxy_recovery, srv.per_target_recovery):
        monkeypatch.setattr(rec, "_reset_and_verify_device", type(rec)._reset_and_verify_device.__get__(rec))
    monkeypatch.setattr(rm, "run_scoped", run)
    monkeypatch.setattr(rm, "cpld_dump_before_recovery", idle)
    monkeypatch.setattr(rm, "clear_readers_before_reset", lambda *a, **k: _none())
    monkeypatch.setattr(rm, "_mesh_reset_preflight", lambda *a, **k: _none())
    monkeypatch.setattr(rm, "restore_pollers", lambda *a, **k: _none())
    monkeypatch.setattr(srv, "_set_device_pollers", pollers)
    monkeypatch.setattr(rm, "_set_device_pollers", pollers, raising=False)
    return launched


async def _none():
    return None


def _mesh_launches(launched):
    return [a for a in launched if any("glx_reset" in str(x) for x in a)]


def _switch(monkeypatch, off):
    if off:
        monkeypatch.setenv(SWITCH, "1")
    else:
        monkeypatch.delenv(SWITCH, raising=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("off", [False, True])
async def test_the_reset_funnel_refuses_a_mesh_reset_the_host_turned_off(monkeypatch, tmp_path, clear_job_state, off):
    _order, events, _counters, launched = _real_funnel(monkeypatch, tmp_path)
    _switch(monkeypatch, off)
    rc, out = await srv.recovery_mechanism.reset_with_quiesce(["tt-smi", "-glx_reset"], lambda m: None)
    assert bool(_mesh_launches(launched)) is (not off)
    if off:
        assert rc is None and "off by host config" in out and out.startswith("reset refused:")
    else:
        assert rc == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("off", [False, True])
async def test_the_ladder_at_the_hold_bound_runs_no_mesh_reset_when_off(monkeypatch, tmp_path, clear_job_state, off):
    _order, _events, _counters, launched = _real_funnel(monkeypatch, tmp_path)
    _switch(monkeypatch, off)
    clock = _clock(monkeypatch)
    clock.shift = galaxy._stuck_hold_ceiling_sec() - galaxy._hold_age_sec(srv.device_hold_episode_since)
    await _bound_ladder()
    assert bool(_mesh_launches(launched)) is (not off)


@pytest.mark.asyncio
@pytest.mark.parametrize("off", [False, True])
async def test_the_gate_rung_runs_no_mesh_reset_when_off(monkeypatch, tmp_path, clear_job_state, off):
    _order, _events, _counters, launched = _real_funnel(monkeypatch, tmp_path)
    _switch(monkeypatch, off)
    await srv.galaxy_recovery._fire_gate_rung(
        "post-job", galaxy.STAGE_SMI_RESET, [GONE], 32, lambda m: None, ev=None, beats=dict(SHORT)
    )
    assert bool(_mesh_launches(launched)) is (not off)


@pytest.mark.asyncio
@pytest.mark.parametrize("off", [False, True])
async def test_the_gate_rung_log_does_not_say_a_refused_reset_is_running(monkeypatch, tmp_path, clear_job_state, off):
    _order, _events, _counters, _launched = _real_funnel(monkeypatch, tmp_path)
    _switch(monkeypatch, off)
    lines = []
    await srv.galaxy_recovery._fire_gate_rung(
        "post-job", galaxy.STAGE_SMI_RESET, [GONE], 32, lines.append, ev=None, beats=dict(SHORT)
    )
    text = "\n".join(lines)
    assert ("resetting device:" in text) is (not off)
    assert ("reset refused: mesh resets are off by host config" in text) is off
    assert text.count("reset refused:") == int(off)


@pytest.mark.parametrize("off", [False, True])
@pytest.mark.parametrize("off_bus", [0, 3])
def test_the_power_cycle_required_log_names_a_drop_only_when_chips_are_off_the_bus(
    monkeypatch, tmp_path, clear_job_state, off, off_bus
):
    _rig(monkeypatch, tmp_path, held_min=11)
    _switch(monkeypatch, off)
    lines = []
    srv.galaxy_recovery._emit_reset_unrecoverable_power_cycle_required(
        lines.append, off_bus, 32, regressed=False, context="gate/post-job"
    )
    text = "\n".join(lines)
    assert "stays HELD" in text
    if off and off_bus == 0:
        assert "no-reset full check with fabric decides the lift" in text
        assert "power cycle" not in text.lower() and "AUTO_POWER_CYCLE" not in text
    else:
        assert f"{off_bus}/32 chip(s) off the PCIe bus [gate/post-job]" in text
        assert "TT_DEVICE_MCP_AUTO_POWER_CYCLE=1" in text


@pytest.mark.asyncio
@pytest.mark.parametrize("off", [False, True])
async def test_the_hold_deadline_escalation_runs_no_mesh_reset_when_off(monkeypatch, tmp_path, clear_job_state, off):
    _order, _events, _counters, launched = _real_funnel(monkeypatch, tmp_path)
    _switch(monkeypatch, off)
    since = srv.device_hold_episode_since
    fsm_dirty(srv, "gate/post-job: chip off the bus", why="eth_frozen")
    srv.device_hold_episode_since = since
    dev = tmp_path / "tenstorrent"
    dev.mkdir()
    for i in range(31):
        (dev / str(i)).mkdir()
    monkeypatch.setattr(srv, "TT_DEV_DIR", str(dev))
    monkeypatch.setattr(srv.health_monitor, "expected", lambda present: 32)
    monkeypatch.setattr(srv, "_bound_tenant_blocker", lambda *a: None)
    monkeypatch.setattr(srv, "_auto_power_cycle_enabled", lambda: True)
    await srv._force_escalate_stuck_hold()
    assert bool(_mesh_launches(launched)) is (not off)


@pytest.mark.asyncio
@pytest.mark.parametrize("off", [False, True])
async def test_the_last_chance_sweep_runs_no_mesh_reset_when_off(monkeypatch, tmp_path, clear_job_state, off):
    order, _events, _counters, clock, state = _cooldown_deferred(monkeypatch, tmp_path)
    launched = _unstub(monkeypatch)
    _switch(monkeypatch, off)
    state["cooling"] = False
    clock.shift += COOLDOWN_SEC
    await srv._hold_bound_host_rung(_age(), lambda m: None, sweep=True)
    assert bool(_mesh_launches(launched)) is (not off)


@pytest.mark.parametrize("off", [False, True])
def test_the_operator_reset_tool_runs_no_mesh_reset_when_off(monkeypatch, tmp_path, clear_job_state, off):
    _order, _events, _counters, launched = _real_funnel(monkeypatch, tmp_path)
    _switch(monkeypatch, off)
    monkeypatch.setenv("TT_DEVICE_MCP_RESET_MODE", "galaxy")
    (tmp_path / "dev").mkdir()
    (tmp_path / "dev" / "0").write_text("")
    monkeypatch.setattr(srv, "TT_DEV_DIR", str(tmp_path / "dev"))
    monkeypatch.setattr(srv, "write_action_log", lambda *a, **k: None)
    client = TestClient(srv.build_asgi_app(srv.create_mcp_server()))
    d = client.post("/api/tt_device_reset", json={"force": True}).json()
    assert bool(_mesh_launches(launched)) is (not off), d
    if off:
        assert d["status"] != "ok", d


PASS = (True, {"fabric": {"ok": True}})


def _idle_hold(monkeypatch, tmp_path, verdict, *, why="job_killed", off=True, dirty=None, latched=False):
    """A held, idle 32-chip device whose full check returns ``verdict``; any mesh reset fails the test.
    ``latched``: the monitor's I42 latch (``topology_hw_fault``) is set, as on a measured fabric fault."""
    _switch(monkeypatch, off)
    if latched:
        monkeypatch.setattr(srv.health_monitor, "topology_hw_fault", "hardware fault: needs an operator")
    fsm_dirty(srv, "gate/post-job: eth/fabric fault on a present mesh", why=why, dirty=dirty)
    calls = []

    async def observe(expected, log, **kw):
        calls.append(kw)
        srv.FABRIC_DEBT.note_fabric((verdict[1].get("fabric") or {}).get("ok"))
        return verdict

    async def no_reset(*a, **k):
        raise AssertionError("a reset ran on a host with the mesh reset off")

    monkeypatch.setattr(srv.fsm, "observe", observe)
    monkeypatch.setattr(srv.recovery_mechanism, "reset_with_quiesce", no_reset)
    monkeypatch.setattr(srv.FABRIC_DEBT, "runs_here", lambda expected: True)
    monkeypatch.setattr(srv, "_hugepages_shortfall", lambda: None)
    monkeypatch.setattr(srv, "_present_chip_indices", lambda: list(range(32)))
    monkeypatch.setattr(srv.health_monitor, "expected", lambda present: 32)
    monkeypatch.setattr(srv, "_device_liveness_reason", lambda: "")
    monkeypatch.setattr(srv, "enumerate_device_holders", lambda: HolderScan(holders=[], complete=True))
    monkeypatch.setattr(srv, "_reaped_leftover_reason", lambda scan=None: "")
    monkeypatch.setattr(srv.recovery_mechanism, "scope_active", lambda: False)
    monkeypatch.setattr(srv, "_mesh_reset_off_recheck_monotonic", 0.0)
    return calls


@pytest.mark.asyncio
async def test_a_held_idle_device_is_rechecked_and_lifts_on_a_passing_full_check_with_no_reset(
    monkeypatch, tmp_path, clear_job_state
):
    calls = _idle_hold(monkeypatch, tmp_path, PASS)
    assert srv._mesh_reset_off_recheck_armed()
    await srv._attempt_mesh_reset_off_recheck()
    assert calls and calls[0].get("run_fabric") is True
    assert srv.fsm.state is srv.ServerState.HEALTHY


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "verdict",
    [(False, {"fabric": {"ok": True}}), (True, {"fabric": {"ok": None}}), (True, {"fabric": {"ok": False}})],
    ids=["unhealthy", "fabric-77", "fabric-failed"],
)
async def test_a_held_idle_device_stays_held_when_the_recheck_does_not_pass(
    monkeypatch, tmp_path, clear_job_state, verdict
):
    calls = _idle_hold(monkeypatch, tmp_path, verdict)
    await srv._attempt_mesh_reset_off_recheck()
    assert calls
    assert srv.fsm.state is srv.ServerState.RECOVERING


@pytest.mark.asyncio
async def test_the_recheck_is_paced_and_a_runtime_fault_keeps_the_hold(monkeypatch, tmp_path, clear_job_state):
    calls = _idle_hold(monkeypatch, tmp_path, PASS)
    monkeypatch.setattr(srv, "device_fault_reported", "dispatch timeout")
    await srv._attempt_mesh_reset_off_recheck()
    await srv._attempt_mesh_reset_off_recheck()  # inside the interval: no second check
    assert len(calls) == 1
    assert srv.fsm.state is srv.ServerState.RECOVERING


@pytest.mark.asyncio
@pytest.mark.parametrize("why, dirty", [("eth_frozen", True), ("job_killed", None), ("foreign_holder", None)])
async def test_the_recheck_covers_dirty_and_generic_holds(monkeypatch, tmp_path, clear_job_state, why, dirty):
    _idle_hold(monkeypatch, tmp_path, PASS, why=why, dirty=dirty)
    assert srv._mesh_reset_off_recheck_armed()


@pytest.mark.asyncio
async def test_a_clean_self_heal_hold_is_left_to_the_read_only_relift(monkeypatch, tmp_path, clear_job_state):
    _idle_hold(monkeypatch, tmp_path, PASS, why="eth_frozen")
    assert not srv._mesh_reset_off_recheck_armed()


@pytest.mark.asyncio
async def test_the_recheck_is_off_without_the_switch(monkeypatch, tmp_path, clear_job_state):
    _idle_hold(monkeypatch, tmp_path, PASS, off=False)
    assert not srv._mesh_reset_off_recheck_armed()


@pytest.mark.asyncio
async def test_the_recheck_waits_while_a_tenant_job_is_queued_or_a_chip_is_off_the_bus(
    monkeypatch, tmp_path, clear_job_state
):
    _idle_hold(monkeypatch, tmp_path, PASS)
    monkeypatch.setattr(srv, "_device_liveness_reason", lambda: "chip 3 off the bus")
    assert not srv._mesh_reset_off_recheck_armed()
    monkeypatch.setattr(srv, "_device_liveness_reason", lambda: "")
    monkeypatch.setattr(srv, "_queue_idle", lambda: False)
    assert not srv._mesh_reset_off_recheck_armed()


@pytest.mark.asyncio
@pytest.mark.parametrize("why", [srv.FABRIC_RELIFT_WHY, "job_killed"], ids=["latched-fabric-unverified", "job-killed"])
async def test_the_idle_tick_picks_the_recheck_over_the_dirty_idle_gate(monkeypatch, tmp_path, clear_job_state, why):
    _idle_hold(monkeypatch, tmp_path, PASS, why=why, dirty=True, latched=why == srv.FABRIC_RELIFT_WHY)
    assert srv._dirty_idle_gate_armed(), "the gate would take this hold if the recheck did not come first"
    ran = []

    async def recheck():
        ran.append("recheck")

    async def gate():
        ran.append("gate")

    monkeypatch.setattr(srv, "_attempt_mesh_reset_off_recheck", recheck)
    monkeypatch.setattr(srv, "_attempt_dirty_idle_gate", gate)
    monkeypatch.setattr(srv, "_maybe_spawn_eth_rearm", lambda: None)
    monkeypatch.setattr(srv, "_down_offbus_recheck_armed", lambda: False)
    monkeypatch.setattr(srv, "_relift_task", None)
    srv._maybe_spawn_idle_relift()
    await srv._relift_task
    assert ran == ["recheck"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "verdict, lifts",
    [(PASS, True), ((True, {"fabric": {"ok": None}}), False), ((True, {"fabric": {"ok": False}}), False)],
    ids=["passes", "fabric-77", "fabric-failed"],
)
async def test_a_latched_hold_refused_at_the_funnel_lifts_only_on_a_passing_recheck(
    monkeypatch, tmp_path, clear_job_state, verdict, lifts
):
    calls = _idle_hold(monkeypatch, tmp_path, verdict, why=srv.FABRIC_RELIFT_WHY, dirty=True, latched=True)
    monkeypatch.setattr(srv, "device_hold_episode_since", datetime.now().isoformat())
    monkeypatch.setattr(srv, "read_heartbeats", lambda **kw: {str(i): 100 for i in range(32)})  # every chip on the bus
    monkeypatch.setenv("TT_DEVICE_MCP_RESET_MODE", "galaxy")
    launched = _unstub(monkeypatch)
    # The gate's own rung call, without folding its outcome: the funnel refuses the reset, so the rung recovers nothing.
    outcome = await srv.galaxy_recovery.escalate(
        "present", list(range(32)), 32, lambda m: None, measured_fault=True, stand_down=srv._startup_verify_owns_hold
    )
    assert outcome != srv.OUTCOME_RECOVERED
    assert not _mesh_launches(launched)
    assert srv.fsm.state is srv.ServerState.RECOVERING and srv.health_monitor.topology_hw_fault
    assert not calls, "the refused rung ran no check that could lift the hold"
    await srv._attempt_mesh_reset_off_recheck()
    assert calls and calls[0].get("run_fabric") is True
    assert (srv.fsm.state is srv.ServerState.HEALTHY) is lifts
    assert not _mesh_launches(launched)


@pytest.mark.asyncio
@pytest.mark.parametrize("off", [True, False], ids=["switch-on", "switch-unset"])
async def test_a_refused_rung_does_not_fold_the_hold_into_a_down_no_idle_path_rechecks(
    monkeypatch, tmp_path, clear_job_state, off
):
    calls = _idle_hold(monkeypatch, tmp_path, PASS, why=srv.FABRIC_RELIFT_WHY, dirty=True, latched=True, off=off)
    monkeypatch.setattr(srv, "device_hold_episode_since", datetime.now().isoformat())
    monkeypatch.setattr(srv, "read_heartbeats", lambda **kw: {str(i): 100 for i in range(32)})
    monkeypatch.setenv("TT_DEVICE_MCP_RESET_MODE", "galaxy")
    _unstub(monkeypatch)
    outcome = await srv.galaxy_recovery.escalate(
        "present", list(range(32)), 32, lambda m: None, measured_fault=True, stand_down=srv._startup_verify_owns_hold
    )
    assert outcome == srv.OUTCOME_TERMINAL
    srv._fold_rung_outcome(outcome, lambda m: None)
    if not off:
        assert srv.fsm.state is srv.ServerState.DOWN
        return
    assert srv.fsm.state is srv.ServerState.RECOVERING
    assert srv._mesh_reset_off_recheck_armed()
    await srv._attempt_mesh_reset_off_recheck()
    assert calls and srv.fsm.state is srv.ServerState.HEALTHY


@pytest.mark.asyncio
async def test_a_refused_rung_on_an_offbus_episode_keeps_its_down(monkeypatch, tmp_path, clear_job_state):
    _idle_hold(monkeypatch, tmp_path, PASS, why=srv.FABRIC_RELIFT_WHY, dirty=True, latched=True, off=True)
    monkeypatch.setattr(srv, "_offbus_hold_open", lambda: True)
    srv._fold_rung_outcome(srv.OUTCOME_TERMINAL, lambda m: None)
    assert srv.fsm.state is srv.ServerState.DOWN
