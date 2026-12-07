# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Spec 04 I120: TT_DEVICE_MCP_RESETS_OFF=1 keeps every reset, power cycle and reboot from running.

The switch implies TT_DEVICE_MCP_MESH_RESET_OFF (spec 04 I76: tests/test_mesh_reset_off.py), and adds the launches that
one leaves: the per-chip bridge reset, ``tt-smi -r`` and the host power cycle and reboot. Each launch point is driven
here with the switch unset first (the same driver does reach the launch) and then set (it does not), and the arming
predicates read OFF so the router never picks a rung that cannot fire. The hold stays after a failed check, and only a
just-passed full check with fabric lifts it (spec 03 I78 is unchanged). No test reaches a real reset: the process launch
is recorded and never made, and every subprocess call is a stub."""

import itertools

import pytest

from tests.conftest import fsm_dirty, fsm_healthy, patch_health_event, patch_recovery
from tests.test_below_floor_offbus_ladder import GONE, SHORT, _bound_ladder, _clock, _gate, _real_bridge_rung, _rig
from tests.test_device_safety import _no_holders, _rung
from tests.test_hold_bound import BOUND, _arm_fabric_only_deadline_hold, _drain, _tick, _watchdog
from tests.test_mesh_reset_off import PASS, _idle_hold, _real_funnel, _unstub
from tests.test_power_cycle_os_first import CYCLE, REASON, _not_launched, _steps, os_first  # noqa: F401 - the fixture
from tests.test_rung_privilege import _latch, said  # noqa: F401 - the fixture
from tt_device_mcp import privileges
from tt_device_mcp import server as srv
from tt_device_mcp.health import recovery as recovery_pkg
from tt_device_mcp.health.recovery import base as recovery_base
from tt_device_mcp.health.recovery import galaxy, pcie_guard
from tt_device_mcp.health.recovery import offbus_power_cycle as opc
from tt_device_mcp.health.recovery.stages import bridge_reset
from tt_device_mcp.health.recovery.stages import power_cycle as pc
from tt_device_mcp.server import ServerState

SWITCH = "TT_DEVICE_MCP_RESETS_OFF"
RESET_ARGVS = [
    ["tt-smi", "-r"],
    ["tt-smi", "-r", "0,1"],
    ["tt-smi", "-glx_reset"],
    ["tt-smi", "-glx_reset", "--no_reinit"],
]


def _resets(monkeypatch, off):
    if off:
        monkeypatch.setenv(SWITCH, "1")
    else:
        monkeypatch.delenv(SWITCH, raising=False)


def _spy_leadin(monkeypatch):
    """Record every step that leads a reset: the AER mask, the off-bus intent file, the reset_begin event, the CPLD dump
    and the stop of the check readers. The spy only records; the real step still runs."""
    seen = []
    real_event = srv.health_event

    def event(name, **k):
        if name == "reset_begin":
            seen.append(name)
        return real_event(name, **k)

    patch_health_event(monkeypatch, event)
    for obj, attr, label in (
        (pcie_guard, "mask_for_mesh_reset", "aer_mask"),
        (pcie_guard, "begin_offbus_reset", "offbus_intent"),
        (srv.recovery_mechanism, "cpld_dump_start", "cpld_dump"),
        (srv.recovery_mechanism, "cpld_dump_before_recovery", "cpld_dump"),
        (srv.galaxy_recovery.monitor, "stop_check_readers", "stop_check_readers"),
    ):
        real = getattr(obj, attr)

        def spy(*a, _real=real, _label=label, **k):
            seen.append(_label)
            return _real(*a, **k)

        monkeypatch.setattr(obj, attr, spy)
    return seen


@pytest.fixture
def privileged(monkeypatch):
    """Root on a systemd host with setpci and a reachable BMC: every rung's privilege is there, so only the switch can
    turn one off."""
    _latch(monkeypatch, root=True, systemd=True, setpci_bin=True, ipmitool=True, ipmi_node=True)
    monkeypatch.delenv("TT_DEVICE_MCP_AUTO_POWER_CYCLE", raising=False)


@pytest.mark.parametrize(
    "value, off", [(None, False), ("0", False), ("", False), ("true", False), ("1", True), (" 1 ", True)]
)
def test_only_the_exact_value_one_turns_recovery_off(monkeypatch, value, off):
    if value is None:
        monkeypatch.delenv(SWITCH, raising=False)
    else:
        monkeypatch.setenv(SWITCH, value)
    assert privileges.resets_off() is off
    assert recovery_base.mesh_reset_off() is off, "the switch implies the mesh switch of spec 04 I76"


@pytest.mark.asyncio
@pytest.mark.parametrize("argv", RESET_ARGVS, ids=lambda a: " ".join(a))
@pytest.mark.parametrize("off", [False, True])
async def test_the_reset_funnel_launches_no_tt_smi_reset_when_off(monkeypatch, tmp_path, clear_job_state, off, argv):
    _order, events, _counters, launched = _real_funnel(monkeypatch, tmp_path)
    _resets(monkeypatch, off)
    logged = []
    rc, out = await srv.recovery_mechanism.reset_with_quiesce(argv, logged.append)
    if off:
        assert launched == [] and rc is None
        assert out.startswith("reset refused:") and SWITCH in out and "off by host config" in out
        assert any("recovery is off by host config" in m for m in logged), logged
    else:
        assert launched == [argv] and rc == 1


@pytest.mark.parametrize("off", [False, True])
def test_the_bridge_reset_launch_writes_no_bridge_when_off(monkeypatch, tmp_path, clear_job_state, off):
    """Even with the arming forced on, the SBR itself reads the switch before its first setpci."""
    _rig(monkeypatch, tmp_path, opt_in=True)
    spy = _real_bridge_rung(monkeypatch, tmp_path)
    _resets(monkeypatch, off)
    fired = bridge_reset.secondary_bus_reset("31", "0000:40:1f.0")
    if off:
        assert fired is None and spy["setpci"] == []
    else:
        assert fired is True and any(a[-1].startswith("BRIDGE_CONTROL=") for a in spy["setpci"])


def test_every_arming_predicate_reads_off_with_the_privilege_present(monkeypatch, privileged):
    monkeypatch.setenv("TT_DEVICE_MCP_GONE_CHIP_BRIDGE_RESET", "1")
    assert bridge_reset.bridge_reset_enabled() and bridge_reset.gone_chip_bridge_reset_enabled()
    assert srv._auto_power_cycle_enabled()
    monkeypatch.setenv(SWITCH, "1")
    assert not bridge_reset.bridge_reset_enabled() and not bridge_reset.gone_chip_bridge_reset_enabled()
    assert not srv._auto_power_cycle_enabled() and opc.power_cycle_argv() is None
    assert SWITCH in bridge_reset.bridge_reset_unavailable_reason()
    assert srv._recovery_unavailable() == "", "an operator's opt-out is not the no-rights alert"


def test_the_rung_inventory_says_recovery_is_off_by_config(monkeypatch, privileged, said):  # noqa: F811
    monkeypatch.setenv(SWITCH, "1")
    srv.log_rung_inventory()
    line = next(m for lvl, m in said if lvl == "info" and m.startswith("RUNG INVENTORY"))
    for rung in ("forced-escalation", "auto-power-cycle", "bridge-reset"):
        assert f"{rung}=OFF" in line, line
    reasons = [m for _lvl, m in said if SWITCH in m and "off by host config" in m]
    assert len(reasons) >= 3, "each rung the switch turns off says why in the boot log"


@pytest.mark.parametrize("off", [False, True])
def test_the_power_cycle_and_reboot_launch_no_step_when_off(monkeypatch, os_first, off):  # noqa: F811
    _resets(monkeypatch, off)
    if not off:
        assert pc.fire_os_first(CYCLE, REASON) == "os_first"
        assert _steps(os_first) == ["preflight", "systemd-run", "reboot"]
        return
    why = _not_launched(os_first)
    assert "recovery is off by host config" in why and SWITCH in why
    assert _steps(os_first) == [] and os_first["queries"] == [], "no BMC check, request, unit or reboot ran"
    assert not any(list(pc.REBOOT_ARGV) == c[1] for c in os_first["calls"])
    assert opc.power_cycle_argv() is None


@pytest.mark.asyncio
@pytest.mark.parametrize("off", [False, True])
async def test_the_bound_ladder_launches_nothing_and_never_lifts_when_off(monkeypatch, tmp_path, clear_job_state, off):
    """The real reset funnel and the real arming under the 10-min bound's ladder, with the gone-chip SBR opted in."""
    order, _events, counters = _rig(monkeypatch, tmp_path, opt_in=True)
    launched = _unstub(monkeypatch)
    spy = _real_bridge_rung(monkeypatch, tmp_path)
    _resets(monkeypatch, off)
    monkeypatch.setattr(srv, "_bound_tenant_blocker", lambda *a: None)
    clock = _clock(monkeypatch)
    clock.shift = galaxy._stuck_hold_ceiling_sec() - galaxy._hold_age_sec(srv.device_hold_episode_since)
    await _bound_ladder()
    writes = [a for a in spy["setpci"] if a[-1].startswith("BRIDGE_CONTROL=")]
    if off:
        assert launched == [] and writes == [] and "power cycle" not in order, (launched, spy["setpci"], order)
        assert srv.isolated_chips == set(), "no gone chip is queued for a bridge reset"
    else:
        assert launched or writes or "power cycle" in order, "unset: the same driver reaches a reset"
    assert counters["dirty_cleared"] == 0 and counters["fault_cleared"] == 0, "a failed check never lifts"


@pytest.mark.asyncio
async def test_the_gate_with_the_switch_set_queues_no_gone_chip_and_runs_no_reset(
    monkeypatch, tmp_path, clear_job_state
):
    order, _events, counters = _rig(monkeypatch, tmp_path, opt_in=True)
    launched = _unstub(monkeypatch)
    leadin = _spy_leadin(monkeypatch)
    monkeypatch.setenv(SWITCH, "1")
    await _gate()
    await srv.galaxy_recovery._fire_gate_rung(
        "post-job", galaxy.STAGE_SMI_RESET, [GONE], 32, lambda m: None, ev=None, beats=dict(SHORT)
    )
    assert launched == [] and not [o for o in order if o.startswith("sbr") or o == "power cycle"], order
    assert not leadin, f"no reset lead-in ran: {leadin}"
    assert srv.isolated_chips == set()
    assert counters["dirty_cleared"] == 0 and counters["fault_cleared"] == 0


def test_the_router_names_no_power_cycle_when_off(monkeypatch, tmp_path, clear_job_state, privileged):
    """The host rung folds in ``_auto_power_cycle_enabled``: with the switch set it is not armed, so the router holds
    where it would otherwise name the power cycle."""
    _rig(monkeypatch, tmp_path)
    deps = srv.galaxy_recovery.deps
    kw = dict(host_escalation="power-cycle", last_action=galaxy.STAGE_SMI_RESET, last_action_recovered=False)
    assert _rung(monkeypatch, deps, off_bus=32, was_failing=True, **kw) == galaxy.STAGE_POWER_CYCLE
    monkeypatch.setenv(SWITCH, "1")
    for off_bus in (0, 1, 8, 32):
        assert _rung(monkeypatch, deps, off_bus=off_bus, was_failing=True, **kw) != galaxy.STAGE_POWER_CYCLE


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", [galaxy.STAGE_SMI_RESET, galaxy.STAGE_BRIDGE_RESET, galaxy.BELOW_FLOOR])
@pytest.mark.parametrize("off", [False, True])
async def test_every_stage_the_router_can_name_launches_no_reset_when_off(
    monkeypatch, tmp_path, clear_job_state, privileged, off, stage
):
    """Each stage run through the gate with the real reset funnel, the real SBR launch and the real arming, over a gone
    chip with the gone-chip bridge reset opted in. (The power cycle stage is the router's host rung, which the arming
    test above keeps unarmed, and its launch is the fire_os_first test.)"""
    order, _events, _counters = _rig(monkeypatch, tmp_path, opt_in=True)
    launched = _unstub(monkeypatch)
    spy = _real_bridge_rung(monkeypatch, tmp_path)
    monkeypatch.setattr(recovery_pkg, "bridge_reset_enabled", bridge_reset.bridge_reset_enabled)
    leadin = _spy_leadin(monkeypatch)
    _resets(monkeypatch, off)
    srv.isolated_chips.add(GONE)
    await srv.galaxy_recovery._fire_gate_rung("post-job", stage, [GONE], 32, lambda m: None, ev=None, beats=dict(SHORT))
    writes = [a for a in spy["setpci"] if a[-1].startswith("BRIDGE_CONTROL=")]
    if off:
        assert launched == [] and writes == [] and "power cycle" not in order, (launched, writes, order)
        assert not leadin, leadin
    elif stage != galaxy.BELOW_FLOOR:
        assert launched or writes or "power cycle" in order, "unset: the same driver reaches a launch"


@pytest.mark.asyncio
@pytest.mark.parametrize("off", [False, True])
async def test_the_isolated_chip_rung_rescans_but_writes_no_bridge_when_off(
    monkeypatch, tmp_path, clear_job_state, privileged, off
):
    """What still runs, reported in spec 04 I120: an isolated all-ones chip still reaches the bridge rung, which rescans
    PCI (a rescan is no reset) and, with no SBR capability, writes no bridge."""
    _rig(monkeypatch, tmp_path, opt_in=True)
    spy = _real_bridge_rung(monkeypatch, tmp_path)
    monkeypatch.setattr(recovery_pkg, "bridge_reset_enabled", bridge_reset.bridge_reset_enabled)
    _resets(monkeypatch, off)
    srv.isolated_chips.add(GONE)
    await srv.galaxy_recovery._recover_isolated_chips(lambda m: None)
    writes = [a for a in spy["setpci"] if a[-1].startswith("BRIDGE_CONTROL=")]
    assert bool(writes) is (not off), spy["setpci"]
    assert spy["rescan"] >= 1, "the PCI rescan runs either way"


@pytest.mark.asyncio
@pytest.mark.parametrize("age_sec", [BOUND / 2, BOUND + 5, 3 * BOUND])
async def test_no_forced_run_spawns_at_or_below_the_bound_when_off(monkeypatch, clear_job_state, age_sec):
    """Unlike the mesh switch alone (a run below the bound still follows FORCE_ESCALATE), nothing spawns: every rung it
    would run is a reset. /health says why, and no hold lifts."""
    monkeypatch.setenv(SWITCH, "1")
    escalations, _alerts, events = _arm_fabric_only_deadline_hold(
        monkeypatch, why="eth_frozen", detail="gate/post-job: eth/fabric fault on a present mesh", age_min=age_sec / 60
    )
    _watchdog(monkeypatch)
    for _ in range(3):
        _tick(10)
        await _drain()
    assert srv._maybe_spawn_forced_escalation() is False
    assert escalations == [] and "host_rung" not in events and "hold_deadline_forced_escalation" not in events
    assert srv.fsm.state != ServerState.HEALTHY
    note = srv._hold_escalation_note()
    assert SWITCH in note and "no reset, power cycle or reboot runs" in note and "full health check" in note
    if age_sec >= BOUND:
        health = srv._hold_bound_health()
        assert health["next_step"] == "off_by_config" and health["forced_ladder_off"] is True
        said = srv._escalate_held_job_past_bound(
            type("J", (), {"id": "7", "owner": "tenant"})(), 2 * BOUND, 2 * BOUND, "device held"
        )
        assert SWITCH in said and "stays held" in said


@pytest.mark.asyncio
@pytest.mark.parametrize("off", [False, True])
async def test_the_hold_deadline_escalation_runs_no_reset_or_power_cycle_when_off(
    monkeypatch, tmp_path, clear_job_state, off
):
    order, _events, _counters = _rig(monkeypatch, tmp_path, held_min=11)
    launched = _unstub(monkeypatch)
    _resets(monkeypatch, off)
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
    await srv._force_escalate_stuck_hold()
    if off:
        assert launched == [] and "power cycle" not in order, (launched, order)
    else:
        assert launched or "power cycle" in order
    assert srv.fsm.state != ServerState.HEALTHY


@pytest.mark.asyncio
@pytest.mark.parametrize("pass_check", [True, False], ids=["passes", "fails"])
async def test_a_held_device_lifts_only_on_a_passing_full_check_with_no_reset_when_off(
    monkeypatch, tmp_path, clear_job_state, pass_check
):
    verdict = PASS if pass_check else (True, {"fabric": {"ok": False}})
    calls = _idle_hold(monkeypatch, tmp_path, verdict, off=False)
    monkeypatch.setenv(SWITCH, "1")
    assert srv._mesh_reset_off_recheck_armed(), "the switch brings the bounded read-only recheck of spec 04 I76"
    await srv._attempt_mesh_reset_off_recheck()
    assert calls and calls[0].get("run_fabric") is True
    assert (srv.fsm.state is ServerState.HEALTHY) is pass_check
    assert pass_check or srv.fsm.state is ServerState.RECOVERING


@pytest.mark.parametrize("path", ["/api/tt_device_reset", "/api/tt_device_reset_stream"])
def test_a_forced_operator_reset_stops_no_job_and_launches_nothing_when_off(monkeypatch, tmp_path, path):
    """Spec 04 I120: the operator reset is refused before it stops the running job, so a forced reset kills no
    tenant run for a reset the funnel would refuse anyway."""
    from tests.test_reset import _client

    (tmp_path / "0").write_text("")
    monkeypatch.setenv("TT_DEVICE_MCP_RESETS_OFF", "1")
    launched, stopped = [], []

    async def reset(argv, *a, **k):
        launched.append(argv)
        return 0, ""

    async def terminate(*a, **k):
        stopped.append(a)

    monkeypatch.setattr(srv.recovery_mechanism, "run_scoped", reset)
    monkeypatch.setattr(srv, "_terminate_job", terminate)
    monkeypatch.setattr(srv, "_terminate_process_group", terminate)
    monkeypatch.setattr(srv, "current_process", type("P", (), {"pid": 4242})())
    monkeypatch.setattr(srv, "current_job_id", "7")
    blocker = {"job_id": "7", "owner": "alice", "job_status": "running"}
    monkeypatch.setattr(srv, "_reset_blocking_job", lambda: blocker)

    resp = _client(monkeypatch, tmp_path).post(path, json={"force": True})

    assert resp.status_code == 200
    assert "TT_DEVICE_MCP_RESETS_OFF=1" in resp.text
    assert "refused" in resp.text
    assert launched == [] and stopped == [], "a forced reset stopped the job or ran a reset with recovery off"


RESET_STAGES = {galaxy.STAGE_SMI_RESET, galaxy.STAGE_BRIDGE_RESET, galaxy.STAGE_POWER_CYCLE, galaxy.BELOW_FLOOR}


def _every_fault_class():
    """The router's inputs swept over every fault class (whole tray, partial off-bus, frozen chips, gone-chip SBR
    candidates, ARC not ready, a due dispatch or kill reset), before any action and after each action that failed."""
    for off_bus, frozen, sbr, arc, due, last, was_failing, host in itertools.product(
        (0, 1, 8, 16, 32),
        (0, 3),
        (0, 1),
        (0, 2),
        ({}, {"dispatch_reset_due": True}, {"kill_reset_due": True}),
        (None, galaxy.STAGE_SMI_RESET, galaxy.STAGE_BRIDGE_RESET, galaxy.STAGE_POWER_CYCLE),
        (False, True),
        ("power-cycle", "reboot", "unset"),
    ):
        yield dict(
            off_bus=off_bus,
            frozen_chips=frozen,
            sbr_candidates=sbr,
            arc_not_ready=arc,
            last_action=last,
            last_action_recovered=None if last is None else False,
            was_failing=was_failing,
            host_escalation=host,
            **due,
        )


def test_the_router_names_no_reset_bridge_mesh_or_power_cycle_stage_for_any_fault_class_when_off(
    monkeypatch, tmp_path, clear_job_state, privileged
):
    """Spec 04 I120: with the switch set the router names no reset, bridge, mesh, power-cycle or below-floor stage (its
    rescan and bridge rungs included) for any fault class; the unset router reaches each of them over the same inputs.
    """
    _rig(monkeypatch, tmp_path, opt_in=True)
    deps = srv.galaxy_recovery.deps
    cases = list(_every_fault_class())
    monkeypatch.delenv(SWITCH, raising=False)
    named = {_rung(monkeypatch, deps, **kw) for kw in cases}
    assert RESET_STAGES <= named, f"unset, the sweep reaches every reset stage: {sorted(named)}"
    monkeypatch.setenv(SWITCH, "1")
    for kw in cases:
        stage = _rung(monkeypatch, deps, **kw)
        assert stage not in RESET_STAGES, (stage, kw)


def test_the_router_still_releases_and_holds_fabric_unverified_when_off(
    monkeypatch, tmp_path, clear_job_state, privileged
):
    """A healthy full check still releases, and an unverified fabric stays held."""
    _rig(monkeypatch, tmp_path, opt_in=True)
    deps = srv.galaxy_recovery.deps
    monkeypatch.setenv(SWITCH, "1")
    healthy = dict(healthy=True, was_failing=True, fabric_ok=True, fabric_ran=True)
    assert _rung(monkeypatch, deps, **healthy) == galaxy.RELEASE
    assert _rung(
        monkeypatch, deps, **dict(healthy, fabric_ok=None, fabric_ran=False, holding_fabric_unverified=True)
    ) in (
        galaxy.HOLD_FABRIC_UNVERIFIED,
        galaxy.WAIT,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("off", [False, True])
async def test_the_reset_runs_no_lead_in_when_off(monkeypatch, tmp_path, clear_job_state, privileged, off):
    """Spec 04 I120: the AER mask, the off-bus intent file, the reset_begin event, the CPLD dump and the reader stop that
    lead a reset do not run either: the reset attempt returns not-recovered before any of them."""
    _rig(monkeypatch, tmp_path, opt_in=True)
    seen = []
    patch_health_event(monkeypatch, lambda name, **k: seen.append(name))
    g = srv.galaxy_recovery
    monkeypatch.setattr(pcie_guard, "mask_for_mesh_reset", lambda log: seen.append("aer_mask") or None)
    monkeypatch.setattr(pcie_guard, "begin_offbus_reset", lambda *a, **k: seen.append("offbus_intent"))
    monkeypatch.setattr(pcie_guard, "chips_off_bus", lambda expected: 0)
    monkeypatch.setattr(g.mechanism, "cpld_dump_start", lambda *a, **k: seen.append("cpld_dump") or None)

    async def stop_readers(*a, **k):
        seen.append("stop_check_readers")
        return []

    async def reset(argv, log, *a, **k):
        seen.append("reset_with_quiesce")
        return 0, ""

    monkeypatch.setattr(g.monitor, "stop_check_readers", stop_readers)
    monkeypatch.setattr(g.mechanism, "reset_with_quiesce", reset)
    monkeypatch.setattr(g.monitor, "expected", lambda n: 4)
    monkeypatch.setenv("TT_DEVICE_MCP_RESET_MODE", "galaxy")
    monkeypatch.setattr(g.mechanism, "await_foreign_scope", lambda log: _false())
    monkeypatch.setattr(g.mechanism, "scope_active", lambda: None)
    _resets(monkeypatch, off)
    logged = []
    done = await g._reset_and_verify_device_once(["0", "1", "2", "3"], logged.append)
    if off:
        assert done is False and seen == [], seen
        assert any("off by host config" in m and "the hold stays" in m for m in logged), logged
        swept = await g._issue_all_resets_back_to_back([4], 4, logged.append, do_sbr=True)
        assert swept is False and seen == [], seen
    else:
        assert "reset_begin" in seen and "aer_mask" in seen and "offbus_intent" in seen, "unset: the lead-in runs"


async def _false():
    return False


@pytest.mark.asyncio
@pytest.mark.parametrize("off", [False, True])
async def test_an_unhealthy_mesh_after_a_clean_job_is_held_not_released_when_off(monkeypatch, tmp_path, off):
    """Spec 04 I120, spec 03 I78: the router returns WAIT for every reset it would name, and the gate still holds the
    device: a mesh found unhealthy from a HEALTHY state is marked dirty so no tenant runs on it before a full check."""
    (tmp_path / "0").write_text("")
    monkeypatch.setattr(srv, "TT_DEV_DIR", str(tmp_path))
    _no_holders(monkeypatch)
    srv.device_op_lock = None
    monkeypatch.setenv("TT_DEVICE_MCP_DEVICE_OP_LOCK", "/proc/nonexistent/nope")
    monkeypatch.setattr(srv, "capture_incident", lambda *a, **k: None)
    fsm_healthy(srv)
    srv.recovery_mechanism.last_reset_failed = False
    srv.isolated_chips = set()

    async def unhealthy(expected, log, run_fabric=True, **_):
        return False, {"snapshot": {"ok": False, "detail": "chip 13 off the bus"}}

    async def reset(indices, log):
        return False

    patch_recovery(monkeypatch, "_verify_device", unhealthy)
    patch_recovery(monkeypatch, "_reset_and_verify_device", reset)
    monkeypatch.setattr(srv.recovery_mechanism, "scope_active", lambda: None)
    _resets(monkeypatch, off)
    await srv._device_health_gate(None, phase="post-job", run_fabric=False)
    assert srv.fsm.state is not ServerState.HEALTHY, "the unhealthy mesh is held in both cases"
