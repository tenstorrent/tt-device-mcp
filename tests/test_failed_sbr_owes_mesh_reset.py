# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Spec 04 I124: a chip that left the bus and that no bridge reset (SBR) brought back owes one mesh reset before the
hold may lift, even when a rescan the broker did not run brings it back. No test reaches a real reset, setpci, rescan or power cycle.
"""

import time
from datetime import datetime, timedelta
from unittest.mock import AsyncMock

import pytest

from tests.conftest import patch_health_event
from tests.test_below_floor_offbus_ladder import ALL, GONE, SHORT, _bound_ladder, _real_bridge_rung, _rig
from tests.test_classac_power_cycle_direct import _gate_in_cooldown, rig  # noqa: F401
from tests.test_sweep_reprobe import _arm, _sweep
from tt_device_mcp import server as srv
from tt_device_mcp.health import recovery as recovery_pkg
from tt_device_mcp.health.monitors import heartbeat, pci
from tt_device_mcp.health.post_reset import FABRIC_DEBT
from tt_device_mcp.health.recovery import galaxy, pcie_guard

BACK = "back by an outside rescan"


def _debt() -> set:
    return srv.recovery_mechanism.reset_owed_chips


def _real_rung(monkeypatch, tmp_path, order, bus, *, returns=True, sbr_heals=False):
    """The real bridge-reset rung on _rig: chip 31's bridge write fires and the chip stays dead. ``returns``: right after the rung
    a rescan the broker did not run brings its node and heartbeat back."""
    spy = _real_bridge_rung(monkeypatch, tmp_path)
    node = tmp_path / "class" / f"tenstorrent!{GONE}"

    def back():
        node.write_text("")
        bus["beats"] = dict(ALL)

    rung = srv.galaxy_recovery._recover_isolated_chips

    async def rung_then_back(log, **kw):
        ok = await rung(log, **kw)
        if returns and GONE not in bus["beats"]:
            order.append(BACK)
            back()
        return ok

    async def rescan(label, fn, *a, **k):
        order.append(label)

    if sbr_heals:  # the bridge reset's own rescan re-enumerates the chip
        monkeypatch.setattr(pcie_guard, "rescan_tt_root_ports", back)

    async def arc_alive(chips, log):
        return []

    monkeypatch.setattr(srv.galaxy_recovery, "_recover_isolated_chips", rung_then_back)
    monkeypatch.setattr(recovery_pkg, "pci_rescan", rescan)
    monkeypatch.setattr(srv.galaxy_recovery, "_arc_dead_after_bridge_reset", arc_alive)
    monkeypatch.setattr(srv, "read_heartbeats", lambda: dict(bus["beats"]))
    monkeypatch.setattr(heartbeat, "read_heartbeats", lambda **kw: dict(bus["beats"]))
    monkeypatch.setattr(pcie_guard, "chips_off_bus", lambda expected: expected - len(bus["beats"]))
    return spy


# --- 1: the real bridge rung --------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("bridge", [True, False], ids=["write-failed", "no-bridge"])
async def test_a_chip_no_bridge_reset_brought_back_owes_a_mesh_reset_however_it_returns(
    monkeypatch, tmp_path, clear_job_state, bridge
):
    order, _events, _counters = _rig(monkeypatch, tmp_path, opt_in=True)
    spy = _real_rung(monkeypatch, tmp_path, order, {"beats": dict(SHORT)})
    if not bridge:
        (pci.PCI_DEVICES_DIR / "0000:40:1f.0" / "secondary_bus_number").write_text("1\n")
    srv.isolated_chips = {GONE}

    assert await srv.galaxy_recovery._recover_isolated_chips(lambda m: None) is False

    assert bool(spy["setpci"]) is bridge
    assert order[-1] == BACK and "rescan" not in order
    assert _debt() == {GONE}


@pytest.mark.asyncio
@pytest.mark.parametrize("left_bus", [True, False])
async def test_the_below_floor_rungs_record_the_debt_only_for_a_chip_that_left_the_bus(
    monkeypatch, tmp_path, clear_job_state, left_bus
):
    """No bridge reset is allowed for it: the chip gets no rung, and may only come back by an outside rescan."""
    order, _events, _counters = _rig(monkeypatch, tmp_path)
    monkeypatch.setattr(galaxy, "chip_node_present", lambda bdf: not left_bus)

    got = await srv.galaxy_recovery._below_floor_gate_rungs({GONE}, 32, lambda m: None, "post-job", "t0")

    assert got == galaxy.OUTCOME_WAITING and order == []
    assert _debt() == ({GONE} if left_bus else set())


def _gone_node(monkeypatch):
    """Chip 31's PCI node is gone and no reset runs."""
    monkeypatch.setattr(srv, "device_pci_map", {"30": "0000:30:00.0", GONE: "0000:41:00.0"})
    monkeypatch.setattr(srv, "chip_node_present", lambda bdf: bdf != "0000:41:00.0")
    monkeypatch.setattr(srv, "read_heartbeats", lambda: dict(SHORT))
    monkeypatch.setattr(srv.recovery_mechanism, "scope_active", lambda: None)
    srv.isolated_chips = set()


@pytest.mark.asyncio
@pytest.mark.parametrize("left", [31, 0], ids=["one-gone", "all-gone"])
async def test_a_chip_the_sampler_saw_off_the_bus_owes_the_reset(monkeypatch, clear_job_state, left):
    """Recorded as the hold opens, so a chip back before any rung looked still owes it."""
    _gone_node(monkeypatch)
    monkeypatch.setenv("TT_DEVICE_MCP_EXPECTED_CHIPS", "32")
    monkeypatch.setattr(srv.sampler, "short_count_strikes", 0)
    monkeypatch.setattr(srv.sampler, "all_chips_gone_strikes", 0)
    patch_health_event(monkeypatch, lambda kind, **f: None)

    await srv.sampler.check_for_dead_chips({str(i): [1000 + i] for i in range(left)})
    assert _debt() == set()  # one short sample is a blip
    await srv.sampler.check_for_dead_chips({str(i): [2000 + i] for i in range(left)})

    assert srv.fsm.record.dirty and _debt() == {GONE}


@pytest.mark.parametrize("excuse", ["in-flight", "scope", "isolated", "renumbered"])
def test_a_reset_an_isolated_or_a_renumbered_chip_records_no_debt(monkeypatch, clear_job_state, excuse):
    _gone_node(monkeypatch)
    if excuse == "in-flight":
        monkeypatch.setattr(srv.recovery_mechanism, "reset_in_flight", True)
    elif excuse == "scope":
        monkeypatch.setattr(srv.recovery_mechanism, "scope_active", lambda: "reset.scope")
    elif excuse == "isolated":
        srv.isolated_chips = {GONE}
    else:  # alive at another PCI address than the broker's start-up map says
        monkeypatch.setattr(srv, "read_heartbeats", lambda: dict(ALL))

    srv._note_gone_chips()

    assert _debt() == set()


@pytest.mark.asyncio
async def test_the_gate_records_a_gone_chip_before_any_rung(monkeypatch, tmp_path, clear_job_state):
    """The chip is back right after the gate saw it off: the mesh reset still runs before the release."""
    order, _events, _counters = _rig(monkeypatch, tmp_path, verdicts=[False, True], held_min=0)
    bus = {"beats": dict(SHORT)}
    _clearing_mesh_resets(monkeypatch)
    _gate_setup(monkeypatch, tmp_path, order)
    _gone_node(monkeypatch)
    monkeypatch.setattr(srv, "read_heartbeats", lambda: dict(bus["beats"]))
    monkeypatch.setattr(pcie_guard, "chips_off_bus", lambda expected: expected - len(bus["beats"]))
    note = srv._note_gone_chips

    def note_then_back():
        note()
        bus["beats"] = dict(ALL)

    monkeypatch.setattr(srv, "_note_gone_chips", note_then_back)

    await srv._device_health_gate(None, phase="post-job", run_fabric=False)

    assert "mesh reset" in order and "release" in order[order.index("mesh reset") :], order


def test_a_mesh_reset_that_failed_before_the_chip_was_back_does_not_spend_the_owed_one(monkeypatch, clear_job_state):
    m = srv.recovery_mechanism
    monkeypatch.setattr(m, "mesh_reset_failed_since_release", True)
    monkeypatch.setattr(m, "mesh_reset_failed_episode", None)
    assert m.mesh_reset_spent("t0", []) is True
    _debt().add(GONE)
    assert m.mesh_reset_spent("t0", []) is False


@pytest.mark.asyncio
async def test_a_later_bridge_reset_that_heals_the_chip_removes_its_debt(monkeypatch, tmp_path, clear_job_state):
    order, _events, _counters = _rig(monkeypatch, tmp_path, opt_in=True)
    _real_rung(monkeypatch, tmp_path, order, {"beats": dict(SHORT)}, returns=False, sbr_heals=True)
    _debt().add(GONE)
    srv.isolated_chips = {GONE}

    assert await srv.galaxy_recovery._recover_isolated_chips(lambda m: None) is True

    assert _debt() == set()


# --- 2: the last-chance sweep -------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_sweep_runs_the_mesh_reset_before_any_full_check_while_the_debt_is_open(monkeypatch, galaxy_trays):
    g, rec = _arm(monkeypatch, heals_after_sbr=True, verdicts=[True])
    order = []
    sbr, mesh, verify = g._recover_isolated_chips, g.mechanism.reset_with_quiesce, g._verify_device

    async def failing_sbr(log):
        order.append("sbr")
        _debt().add("16")
        await sbr(log)  # every chip is back on the bus afterwards
        return False

    async def clearing_mesh(argv, log, *a, **k):
        order.append("mesh reset")
        _debt().clear()  # as reset_with_quiesce does once the reset ran to an exit
        return await mesh(argv, log, *a, **k)

    async def check(expected, log, run_fabric=True, **k):
        order.append("full check" if run_fabric else "check without fabric")
        return await verify(expected, log, run_fabric=run_fabric, **k)

    monkeypatch.setattr(g, "_recover_isolated_chips", failing_sbr)
    monkeypatch.setattr(g.mechanism, "reset_with_quiesce", clearing_mesh)
    monkeypatch.setattr(g, "_verify_device", check)
    monkeypatch.setattr(srv, "_clear_device_dirty", lambda **kw: order.append("release") or True)

    assert await _sweep(g) is True
    assert order == ["sbr", "mesh reset", "full check", "release"]


# --- 3: the gate's rungs ------------------------------------------------------------------------


def _clearing_mesh_resets(monkeypatch):
    """_rig's two mesh-reset fakes, clearing the debt as the real reset does."""
    g = srv.galaxy_recovery
    mesh, bare = srv.recovery_mechanism.reset_with_quiesce, g._reset_and_verify_device

    async def quiesce(argv, log, *a, **k):
        _debt().clear()
        return await mesh(argv, log, *a, **k)

    async def reset_and_verify(indices, log):
        _debt().clear()
        return await bare(indices, log)

    monkeypatch.setattr(srv.recovery_mechanism, "reset_with_quiesce", quiesce)
    monkeypatch.setattr(g, "_reset_and_verify_device", reset_and_verify)


def _gate_setup(monkeypatch, tmp_path, order):
    """The whole device_health_gate on a host with no cooldown: chip 31 isolated, the first probe unhealthy."""
    (tmp_path / "dev").mkdir()
    for i in range(31):
        (tmp_path / "dev" / str(i)).write_text("")
    monkeypatch.setattr(srv, "TT_DEV_DIR", str(tmp_path / "dev"))
    monkeypatch.setenv("TT_DEVICE_MCP_DEVICE_OP_LOCK", "/proc/nonexistent/nope")
    srv.device_op_lock = None
    monkeypatch.setattr(srv.health_monitor, "expected", lambda present: 32)
    monkeypatch.setattr(srv, "chip_snapshot_event", lambda *a, **k: {})
    monkeypatch.setattr(srv, "capture_incident", lambda *a, **k: None)
    monkeypatch.setattr(srv, "device_fault_reported", "")
    monkeypatch.setattr(srv.recovery_mechanism, "last_reset_failed", False)
    monkeypatch.setattr(srv.recovery_mechanism, "last_reset_monotonic", 0.0)
    srv.device_hold_episode_since = None
    srv.isolated_chips = {GONE}
    monkeypatch.setattr(srv, "_clear_device_dirty", lambda **kw: order.append("release") or True)


@pytest.mark.asyncio
@pytest.mark.parametrize("rung", ["bridge-reset", "below-floor"])
async def test_the_gate_runs_the_owed_mesh_reset_before_the_full_check_and_the_release(
    monkeypatch, tmp_path, clear_job_state, rung
):
    """bridge-reset: the real rung fails and the chip then comes back by an outside rescan. below-floor: no SBR
    candidate, and the chip comes back the same way after the below-floor rungs."""
    order, events, _counters = _rig(monkeypatch, tmp_path, opt_in=rung == "bridge-reset", verdicts=[False, True])
    bus = {"beats": dict(SHORT)}
    if rung == "bridge-reset":
        _real_rung(monkeypatch, tmp_path, order, bus)
    else:
        monkeypatch.setattr(srv, "read_heartbeats", lambda: dict(bus["beats"]))
        monkeypatch.setattr(pcie_guard, "chips_off_bus", lambda expected: expected - len(bus["beats"]))

        rungs = srv.galaxy_recovery._below_floor_gate_rungs

        async def rungs_then_back(*a, **k):
            got = await rungs(*a, **k)
            order.append(BACK)
            bus["beats"] = dict(ALL)
            return got

        monkeypatch.setattr(srv.galaxy_recovery, "_below_floor_gate_rungs", rungs_then_back)
    _clearing_mesh_resets(monkeypatch)
    _gate_setup(monkeypatch, tmp_path, order)

    if rung == "below-floor":
        srv.isolated_chips = set()

    await srv._device_health_gate(None, phase="post-job", run_fabric=False)

    assert BACK in order, order
    assert "mesh reset" in order, order
    reset_at = order.index("mesh reset")
    assert "release" in order and order.index("release") > reset_at, order
    # The one check before the reset is the gate's own probe, which found the mesh unhealthy.
    assert sum(1 for s in order[:reset_at] if "check" in s) == 1, order
    assert "full check" in order[reset_at:], order
    assert "power cycle" not in order, order


@pytest.mark.asyncio
@pytest.mark.parametrize("first_check", [True, False], ids=["healthy", "fabric-failed"])
async def test_a_gate_that_finds_the_chips_back_and_healthy_still_runs_the_owed_mesh_reset(
    monkeypatch, tmp_path, clear_job_state, first_check
):
    """The chip came back on its own after the bridge rung ended: no rung runs before this gate's healthy read."""
    order, _events, _counters = _rig(monkeypatch, tmp_path, verdicts=[first_check, True])
    monkeypatch.setattr(srv, "read_heartbeats", lambda: dict(ALL))
    monkeypatch.setattr(srv, "_fast_checks_ok", lambda state: True)
    monkeypatch.setattr(pcie_guard, "chips_off_bus", lambda expected: 0)
    _clearing_mesh_resets(monkeypatch)
    _gate_setup(monkeypatch, tmp_path, order)
    (tmp_path / "dev" / GONE).write_text("")
    srv.isolated_chips = set()
    _debt().add(GONE)

    await srv._device_health_gate(None, phase="pre-job", run_fabric=False)

    reset_at = order.index("mesh reset")
    assert "release" not in order[:reset_at], order
    assert "full check" in order[reset_at:] and "release" in order[reset_at:], order


# --- 4: the 10-min bound ------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_bound_ladder_runs_the_mesh_reset_before_the_full_check(monkeypatch, tmp_path, clear_job_state):
    """before_host_rung=False: the ladder's own path."""
    order, _events, _counters = _rig(monkeypatch, tmp_path, opt_in=True, mesh_rc=0, verdicts=[True])
    _real_rung(monkeypatch, tmp_path, order, {"beats": dict(SHORT)})
    _clearing_mesh_resets(monkeypatch)
    monkeypatch.setattr(srv, "_clear_device_dirty", lambda **kw: order.append("release") or True)

    await _bound_ladder()  # the outcome is read off the FSM, which the recording release leaves as it was

    assert BACK in order, order
    reset_at = order.index("mesh reset")
    assert not [s for s in order[:reset_at] if "check" in s or s == "release"], order
    assert "full check" in order[reset_at:] and "release" in order[reset_at:], order
    assert "power cycle" not in order, order


@pytest.mark.asyncio
@pytest.mark.parametrize("before_host_rung", [False, True])
async def test_the_bound_rungs_with_the_debt_open_never_check_ahead_of_the_mesh_reset(
    monkeypatch, tmp_path, clear_job_state, before_host_rung
):
    """False: the rungs hand back to the ladder, which owes the reset. True (the caller power-cycles on False): the
    rungs run the reset and the full check themselves. The hold is young: the reset has to end before the bound."""
    order, _events, _counters = _rig(monkeypatch, tmp_path, opt_in=True, mesh_rc=0, verdicts=[True], held_min=2)
    _real_rung(monkeypatch, tmp_path, order, {"beats": dict(SHORT)})
    _clearing_mesh_resets(monkeypatch)
    monkeypatch.setattr(galaxy, "_settle_before_host_rung_sec", lambda: 0)
    monkeypatch.setattr(srv, "_clear_device_dirty", lambda **kw: order.append("release") or True)
    srv.isolated_chips = {GONE}

    recovered = await srv.galaxy_recovery._below_floor_bound_rungs(
        {GONE}, 32, lambda m: None, before_host_rung=before_host_rung
    )

    assert BACK in order, order
    assert recovered is before_host_rung, order
    after = order[order.index(BACK) + 1 :]
    assert after == (["mesh reset", "full check", "release"] if before_host_rung else []), order
    assert "power cycle" not in order, order


@pytest.mark.asyncio
async def test_before_the_host_rung_the_owed_mesh_reset_runs_past_the_bound_and_after_an_earlier_one(
    monkeypatch, tmp_path, clear_job_state
):
    """The hold is past its bound and its one I97 mesh reset is spent, but this bridge reset failed after it."""
    order, _events, _counters = _rig(monkeypatch, tmp_path, opt_in=True, mesh_rc=0, verdicts=[True], held_min=21)
    _real_rung(monkeypatch, tmp_path, order, {"beats": dict(SHORT)})
    _clearing_mesh_resets(monkeypatch)
    monkeypatch.setattr(galaxy, "_settle_before_host_rung_sec", lambda: 0)
    monkeypatch.setattr(srv, "_clear_device_dirty", lambda **kw: order.append("release") or True)
    monkeypatch.setattr(srv.galaxy_recovery, "_whole_mesh_reset_spent", srv.device_hold_episode_since)
    srv.isolated_chips = {GONE}

    assert await srv.galaxy_recovery._below_floor_bound_rungs({GONE}, 32, lambda m: None, before_host_rung=True)

    assert order[order.index(BACK) + 1 :] == ["mesh reset", "full check", "release"]


@pytest.mark.asyncio
@pytest.mark.parametrize("owed", [True, False])
async def test_a_refused_owed_mesh_reset_leaves_the_host_rung_to_the_caller(monkeypatch, galaxy_trays, owed):
    """The full check passes, the lift is refused. With the debt open no pass can ever lift: the climb goes on.
    Without it the hold only waits for a fabric pass, as before."""
    g, _rec = _arm(monkeypatch, heals_after_sbr=True, verdicts=[True])
    if owed:
        _debt().add("16")
    monkeypatch.setattr(srv, "_clear_device_dirty", lambda **kw: False)

    assert await _sweep(g) is not owed


@pytest.mark.asyncio
async def test_a_sweep_that_ran_no_reset_holds_with_the_debt_open(monkeypatch, galaxy_trays):
    """A tenant or a cycling reset stopped the sweep: None holds, False would send the caller to the power cycle."""
    g, _rec = _arm(monkeypatch, heals_after_sbr=True, verdicts=[True])
    _debt().add("16")

    async def nothing_ran(*a, **k):
        return False

    monkeypatch.setattr(g, "_issue_all_resets_back_to_back", nothing_ran)
    monkeypatch.setattr(srv, "_clear_device_dirty", lambda **kw: False)

    assert await _sweep(g) is None


# --- 5: the lift and what clears the debt -------------------------------------------------------


def _passed_full_check(monkeypatch):
    """A multi-chip fabric host, held, whose full check with fabric has just passed."""
    monkeypatch.setattr(srv.health_monitor, "expected", lambda present: 32)
    monkeypatch.setattr(FABRIC_DEBT, "runs_here", lambda expected: True)
    srv._mark_device_dirty("test: held", why="probe_unhealthy")
    monkeypatch.setattr(FABRIC_DEBT, "pass_monotonic", time.monotonic() + 1)
    monkeypatch.setattr(FABRIC_DEBT, "owed", "")


def test_the_hold_does_not_lift_on_a_passing_check_while_the_debt_is_open(monkeypatch, clear_job_state):
    _passed_full_check(monkeypatch)
    assert srv._hold_lift_unproven() == "", "control: the pass alone would lift it"
    _debt().add(GONE)

    assert "no mesh reset has run since" in srv._hold_lift_unproven()
    assert srv._clear_device_dirty(verified=True, why="test") is False
    assert srv.fsm.state is not srv.ServerState.HEALTHY


def _stub_reset_surroundings(monkeypatch, rc, text=""):
    m = srv.recovery_mechanism
    ran = []

    async def nothing(*a, **k):
        return ""

    async def pollers(active, log):
        return []

    async def run_scoped(argv, log, owner="[broker]health-gate", on_output=None, **k):
        ran.append(argv)
        return rc, text

    monkeypatch.setattr(m, "cpld_dump_before_recovery", nothing)
    monkeypatch.setattr(m, "clear_readers_before_reset", nothing)
    monkeypatch.setattr(m, "restore_pollers", nothing)
    monkeypatch.setattr(m, "_override_unclassified", lambda *a, **k: "")
    monkeypatch.setattr(m, "_set_device_pollers", pollers)
    monkeypatch.setattr(m, "run_scoped", run_scoped)
    monkeypatch.setattr(m, "reset_fence", None)
    return ran


@pytest.mark.asyncio
@pytest.mark.parametrize("rc", [0, 1, None])
async def test_a_reset_that_ran_to_an_exit_clears_the_debt_and_a_timed_out_one_keeps_it(
    monkeypatch, clear_job_state, rc
):
    ran = _stub_reset_surroundings(monkeypatch, rc)
    _debt().add(GONE)

    got, _ = await srv.recovery_mechanism.reset_with_quiesce(["tt-smi", "-r", "0"], lambda m: None)

    assert ran and got == rc
    assert _debt() == (set() if rc is not None else {GONE})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "text, kept",
    [("ipmitool raw\nIPMI command failed\n", True), ("Waiting for all 32 chips to show up\n", False)],
    ids=["no-re-power", "re-powered"],
)
async def test_a_failed_mesh_reset_clears_the_debt_only_when_the_trays_were_re_powered(
    monkeypatch, clear_job_state, text, kept
):
    _stub_reset_surroundings(monkeypatch, 1, text)
    monkeypatch.setattr(srv.recovery_mechanism, "_post_reset_cut", AsyncMock(return_value=False))  # no rescan here
    _debt().add(GONE)

    got, _ = await srv.recovery_mechanism.reset_with_quiesce(["tt-smi", "-glx_reset"], lambda m: None)

    assert got == 1
    assert _debt() == ({GONE} if kept else set())


@pytest.mark.asyncio
async def test_a_refused_reset_keeps_the_debt(monkeypatch, clear_job_state):
    ran = _stub_reset_surroundings(monkeypatch, 0)
    monkeypatch.setattr(srv.recovery_mechanism, "reset_fence", lambda: "fenced for the test")
    _debt().add(GONE)

    got, _ = await srv.recovery_mechanism.reset_with_quiesce(["tt-smi", "-r", "0"], lambda m: None)

    assert got is None and ran == []
    assert _debt() == {GONE}


# --- 6: the reset cooldown with a HEALTHY FSM ---------------------------------------------------


@pytest.mark.asyncio
async def test_an_unhealthy_gate_in_the_cooldown_holds_a_healthy_fsm_and_the_next_job_re_verifies(
    rig, monkeypatch, tmp_path, clear_job_state  # noqa: F811
):
    """The later re-verification is _ensure_device_clean_for_next_job: a dirty device gets a pre-job gate."""
    from tests import test_classac_power_cycle_direct as classac

    monkeypatch.setattr(classac, "fsm_dirty", lambda *a, **k: None)  # the gate starts with the FSM HEALTHY
    assert srv.fsm.state is srv.ServerState.HEALTHY

    rungs = await _gate_in_cooldown(rig, monkeypatch, tmp_path, set())

    assert srv.fsm.state is not srv.ServerState.HEALTHY
    assert srv.fsm.record.dirty and srv.fsm.record.why == "probe_unhealthy"
    assert srv._device_unavailable_for_tenant().startswith("device is dirty and unverified")
    assert rungs == [] and rig["order"] == []

    gates = []

    async def gate(job_log_file, **kwargs):
        gates.append(kwargs)

    monkeypatch.setattr(srv, "_device_health_gate", gate)
    await srv._ensure_device_clean_for_next_job(None)
    assert gates == [{"phase": "pre-job", "run_fabric": False}]


# --- 7: a present-mesh hold left with the debt --------------------------------------------------


@pytest.mark.asyncio
async def test_the_forced_escalation_resets_a_healthy_present_mesh_hold_that_owes_one(
    monkeypatch, tmp_path, clear_job_state
):
    """Every chip present and healthy, no gate running: the watchdog's escalation runs the mesh reset and only then
    can the real lift release the hold."""
    order, events, _counters = _rig(monkeypatch, tmp_path, mesh_rc=0, verdicts=[True])
    real_lift = _REAL_CLEAR
    monkeypatch.setattr(srv, "read_heartbeats", lambda: dict(ALL))
    monkeypatch.setattr(pcie_guard, "chips_off_bus", lambda expected: 0)
    _passed_full_check(monkeypatch)
    srv.device_hold_episode_since = (datetime.now() - timedelta(minutes=21)).isoformat()
    srv.device_hold_episode_reason = "gate/post-job: eth/fabric fault on a present mesh"
    monkeypatch.setattr(srv, "device_hold_escalation_kind", "")
    monkeypatch.setattr(srv, "_present_chip_indices", lambda: [str(i) for i in range(32)])
    _clearing_mesh_resets(monkeypatch)

    def lift(**kw):
        released = real_lift(**kw)
        order.append("release" if released else "lift refused")
        return released

    monkeypatch.setattr(srv, "_clear_device_dirty", lift)
    _debt().add(GONE)
    assert srv._hold_lift_unproven(), "the debt alone keeps the hold"

    await srv._force_escalate_stuck_hold()

    assert "mesh reset" in order, (order, events)
    assert _debt() == set()
    assert "release" in order and order.index("release") > order.index("mesh reset"), (order, events)
    assert srv.fsm.state is srv.ServerState.HEALTHY


_REAL_CLEAR = srv._clear_device_dirty
