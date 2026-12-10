# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""A fabric check the broker's own dead-chip isolation killed is no verdict (03 I82).

The field case: a chip left the bus during the startup fabric pass, ``_kill_device_holders``
SIGKILLed the validator with every other holder, and the check "exited -9" was recorded as an
UNHEALTHY fabric. That -9 is the broker's, not the links': the run is neither a pass nor a link
fault, the fabric is unknown, and a full pass is owed before anything is released. No process is
spawned here: the fabric runner is stubbed.
"""

import signal

import pytest

from tests.conftest import fsm_dirty, fsm_healthy, patch_health_event, patch_recovery
from tt_device_mcp import server as srv
from tt_device_mcp.device_holders import HolderScan
from tt_device_mcp.fsm import ServerState
from tt_device_mcp.health import evidence
from tt_device_mcp.health import monitor as mon
from tt_device_mcp.health.monitor import HealthMonitor
from tt_device_mcp.health.monitors import fabric
from tt_device_mcp.health.post_reset import FABRIC_DEBT

REASON = "chip(s) 15 left the PCIe bus"
_BAD_LINKS = "fabric-check: running run_cluster_validation --send-traffic\nunhealthy ethernet connections: 3"
_PARTIAL = "fabric-check: running run_cluster_validation --send-traffic"
_MISMATCH = "Connection mismatch detected\nfound 2 missing port/cable connections\nfound 0 extra port/cable connections"


@pytest.fixture(params=["wrapper", "built-in"])
def fab(request, monkeypatch, health_deps):
    """Both fabric paths: an operator wrapper (its exit code is the verdict, so a bare -9 reads UNHEALTHY) and the
    built-in validator (its output is classified, here a partial run that already printed bad links)."""
    m = HealthMonitor(health_deps)
    state = {"rc": -signal.SIGKILL, "kill": True, "text": _BAD_LINKS}

    async def check(argv, env, **kw):
        if state["kill"]:
            m.note_fabric_check_killed(REASON)  # the dead-chip isolation fires mid-run
        return state["rc"], state["text"]

    override = "fabric-wrapper" if request.param == "wrapper" else ""
    monkeypatch.setattr(m, "_fabric_check_cmd", lambda: override)
    monkeypatch.setattr(m, "_begin_action_row", lambda *a, **k: None)
    rows = []
    monkeypatch.setattr(m, "_write_action_log", lambda *a, **k: rows.append(a))
    monkeypatch.delenv("TTDEV_FABRIC_DESCRIPTOR", raising=False)
    monkeypatch.setattr(fabric, "build_command", lambda descriptor=True: (["run_cluster_validation"], {}))
    monkeypatch.setattr(fabric, "check", check)
    state["rows"] = rows
    return m, state


@pytest.mark.asyncio
async def test_a_fabric_check_killed_by_dead_chip_isolation_is_no_verdict(fab):
    m, state = fab
    m.last_fabric_ok = True  # an earlier pass
    FABRIC_DEBT.note_fabric(True)
    ok, detail = await m.verify_fabric_health(60)
    assert ok is None, f"a killed check is neither a pass nor a link fault: {detail}"
    assert "KILLED by dead-chip isolation" in detail and REASON in detail and "exit -9" in detail
    assert m.last_fabric_ok is None, "the fabric is unknown: no failed verdict, and no earlier pass covers it"
    assert m.last_fabric_skipped is False, "not a 77: it feeds no I46 route-fault streak"
    assert m.fabric_verdict()["result"] == "skipped", "never recorded as a fail (no link-fault class)"
    assert FABRIC_DEBT.owed and REASON in FABRIC_DEBT.owed, "a full pass is owed after recovery"
    assert FABRIC_DEBT.pass_monotonic == 0.0, "the earlier pass no longer vouches for a lift"
    assert state["rows"][-1][3] == "killed", "the jobs-list row says killed, not failed"
    evs = [x for x in evidence.read_health_events() if x["kind"] == "fabric_check_no_verdict"]
    assert evs and evs[-1]["cause"] == "killed_by_dead_chip_isolation" and evs[-1]["rc"] == -9
    assert not [
        x for x in evidence.read_health_events() if x["kind"] == "fabric_check_unavailable"
    ], "not reported as a host with no fabric coverage"


@pytest.mark.asyncio
async def test_the_kill_mark_is_read_once_and_a_later_pass_settles_the_debt(fab):
    m, state = fab
    await m.verify_fabric_health(60)
    assert FABRIC_DEBT.owed
    state.update(kill=False, rc=0, text="all links ok")
    ok, _ = await m.verify_fabric_health(60)
    assert ok is True and m.last_fabric_ok is True, "the next run is judged on its own"
    assert not FABRIC_DEBT.owed, "only a passing full check settles what the kill left owed"


@pytest.mark.asyncio
async def test_a_minus_9_the_isolation_did_not_cause_keeps_its_old_verdict(fab):
    """Only the broker's own dead-chip kill is voided: a -9 from anywhere else is judged as before."""
    m, state = fab
    state["kill"] = False
    ok, _ = await m.verify_fabric_health(60)
    assert ok is False, "a -9 the broker did not cause still reads as unhealthy"
    assert not FABRIC_DEBT.owed


@pytest.fixture
def mismatch(monkeypatch, health_deps, tmp_path):
    """The built-in path with a cabling descriptor whose first run stops on a 2-missing-cable
    mismatch, so the traffic-only rerun (I45) follows; ``state["kill_on"]`` is the run the dead-chip
    isolation kills (1 = the descriptor run, 2 = the rerun)."""
    m = HealthMonitor(health_deps)
    desc = tmp_path / "desc.textproto"
    desc.write_text("x")
    monkeypatch.setenv("TTDEV_FABRIC_DESCRIPTOR", str(desc))
    monkeypatch.setattr(fabric, "_validator_paths", lambda: ("bin", "root", str(desc)))
    monkeypatch.setattr(mon, "_cached_topology_mismatch", lambda d: None)
    monkeypatch.setattr(m, "_fabric_check_cmd", lambda: "")
    monkeypatch.setattr(m, "_begin_action_row", lambda *a, **k: None)
    monkeypatch.setattr(m, "_write_action_log", lambda *a, **k: None)
    monkeypatch.setattr(fabric, "build_command", lambda descriptor=True: (["run_cluster_validation"], {}))
    state = {"calls": 0, "kill_on": 2, "text": _BAD_LINKS}

    async def check(argv, env, **kw):
        state["calls"] += 1
        if state["calls"] == state["kill_on"]:
            m.note_fabric_check_killed(REASON)
            return -signal.SIGKILL, state["text"] if state["calls"] == 2 else _MISMATCH
        return 1, _MISMATCH

    monkeypatch.setattr(fabric, "check", check)
    return m, state


@pytest.mark.asyncio
@pytest.mark.parametrize("text", [_BAD_LINKS, _PARTIAL], ids=["bad-links", "partial"])
async def test_a_kill_during_the_traffic_only_rerun_is_no_verdict_either(mismatch, text):
    """The kill lands in the rerun that follows a descriptor mismatch: its -9 is neither the bad
    links it already printed (a link fault) nor, with only missing cables, an I47 cable fault."""
    m, state = mismatch
    state["text"] = text
    m.last_fabric_ok = True
    FABRIC_DEBT.note_fabric(True)
    ok, detail = await m.verify_fabric_health(60)
    assert state["calls"] == 2, "the kill landed in the rerun"
    assert ok is None and "KILLED by dead-chip isolation" in detail, detail
    assert fabric.CABLE_FAULT not in detail and not m.fabric_known_fault, "no I47 cable fault declared"
    assert m.last_fabric_ok is None and m.last_fabric_skipped is False
    assert m.fabric_verdict()["result"] == "skipped"
    assert FABRIC_DEBT.owed and REASON in FABRIC_DEBT.owed and FABRIC_DEBT.pass_monotonic == 0.0
    assert not [x for x in evidence.read_health_events() if x["kind"] == "fabric_known_fault"]


@pytest.mark.asyncio
async def test_a_kill_during_the_descriptor_run_starts_no_rerun(mismatch):
    """Killed in the descriptor run, the check ends there: no ~45-100 s rerun on a chip that left
    the bus, and no cable fault from the mismatch the killed run printed."""
    m, state = mismatch
    state["kill_on"] = 1
    ok, detail = await m.verify_fabric_health(60)
    assert state["calls"] == 1, "no traffic-only rerun after a killed run"
    assert ok is None and "KILLED by dead-chip isolation" in detail, detail
    assert not m.fabric_known_fault and FABRIC_DEBT.owed


@pytest.mark.asyncio
async def test_dead_chip_isolation_marks_the_fabric_check_killed_and_no_lift_follows(monkeypatch, health_deps):
    """server._kill_device_holders, the one place that kills the in-flight fabric pass, marks it, and the
    hold it leaves cannot lift without a fresh passing full check (I78), while the 10-min
    bound (04 I76) runs on the hold's age, not on a fabric verdict."""
    monkeypatch.setattr(srv, "health_monitor", HealthMonitor(health_deps))
    monkeypatch.setattr(srv, "enumerate_device_holders", lambda: HolderScan(holders=[], complete=True))
    killed = []
    monkeypatch.setattr(srv.os, "killpg", lambda pid, sig: killed.append((pid, sig)))
    monkeypatch.setattr(srv, "current_process", None)
    monkeypatch.setenv("TT_DEVICE_MCP_FABRIC_CHECK_CMD", "fabric-wrapper")
    monkeypatch.setenv("TT_DEVICE_MCP_EXPECTED_CHIPS", "32")

    class FakeProc:
        pid = 3210

    srv.health_monitor.fabric_check_proc = FakeProc()
    FABRIC_DEBT.note_fabric(True)
    await srv._kill_device_holders(REASON)

    assert (3210, signal.SIGKILL) in killed
    assert srv.health_monitor._fabric_killed.startswith(REASON), "the reason first; each chip's address after it"
    assert FABRIC_DEBT.owed and FABRIC_DEBT.pass_monotonic == 0.0
    # Even a release that verified enum+ARC (the chip came back) is refused: the debt holds it
    # fabric-unverified, so only a fresh passing fabric pass can free it.
    assert srv._clear_device_dirty(verified=True, why="test lift") is False, "the release funnel refuses"
    assert srv.fsm.state is not ServerState.HEALTHY
    assert srv._hold_lift_unproven(), "no passing fabric pass since the kill"


@pytest.mark.asyncio
async def test_isolation_with_no_fabric_check_in_flight_marks_nothing(monkeypatch, health_deps):
    monkeypatch.setattr(srv, "health_monitor", HealthMonitor(health_deps))
    monkeypatch.setattr(srv, "enumerate_device_holders", lambda: HolderScan(holders=[], complete=True))
    monkeypatch.setattr(srv.os, "killpg", lambda pid, sig: None)
    monkeypatch.setattr(srv, "current_process", None)
    await srv._kill_device_holders(REASON)
    assert srv.health_monitor._fabric_killed == ""
    assert not FABRIC_DEBT.owed


# ---- the gate: an enum+ARC healthy read with a chip isolated, or a killed pass, keeps the hold dirty ----

_KILLED = {
    "snapshot": {"ok": True},
    "fabric": {"ok": None, "detail": f"{mon.FABRIC_KILLED_BY_ISOLATION} (40s, exit -9): {REASON}; no verdict"},
}


@pytest.fixture
def gate(monkeypatch, tmp_path, clear_job_state):
    """A 32-chip broker whose every verify reads enum+ARC healthy with a fabric run the isolation
    killed. Nothing spawns: verify, resets and host rungs are stubbed."""
    for i in range(32):
        (tmp_path / str(i)).write_text("")
    monkeypatch.setattr(srv, "TT_DEV_DIR", str(tmp_path))
    monkeypatch.setattr(srv.health_monitor, "expected", lambda present: 32)
    monkeypatch.setattr(srv.health_monitor, "known_fabric_fault", lambda: "")
    monkeypatch.setenv("TT_DEVICE_MCP_FABRIC_CHECK_CMD", "true")
    monkeypatch.setenv("TT_DEVICE_MCP_DEVICE_OP_LOCK", "/proc/nonexistent/nope")
    monkeypatch.setattr(srv, "enumerate_device_holders", lambda: HolderScan(holders=[], complete=True))
    monkeypatch.setattr(srv, "device_op_lock", None)
    monkeypatch.setattr(srv, "device_op_active", "")
    monkeypatch.setattr(srv, "device_fault_reported", "")
    monkeypatch.setattr(srv, "capture_incident", lambda *a, **k: None)
    monkeypatch.setattr(srv, "chip_snapshot_event", lambda *a, **k: {})
    monkeypatch.setattr(srv, "_hugepages_shortfall", lambda: None)
    monkeypatch.setattr(srv.recovery_mechanism, "scope_active", lambda: None)
    monkeypatch.setattr(srv.recovery_mechanism, "last_reset_monotonic", 0.0)
    monkeypatch.setattr(srv.recovery_mechanism, "last_reset_failed", False)
    events = []
    patch_health_event(monkeypatch, lambda kind, *a, **f: events.append((kind, f)))
    seen = {"resets": 0, "rungs": []}

    async def verify(expected, log, run_fabric=True, **_):
        return True, dict(_KILLED)

    async def reset(indices, log):
        seen["resets"] += 1
        return True

    async def escalate(rung, *a, **k):
        seen["rungs"].append(rung)
        return srv.OUTCOME_WAITING

    patch_recovery(monkeypatch, "_verify_device", verify)
    patch_recovery(monkeypatch, "_reset_and_verify_device", reset)
    monkeypatch.setattr(srv.galaxy_recovery, "escalate", escalate)
    return events, seen


def _gate_event(events):
    return [f for k, f in events if k == "gate"][-1]


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["post-job", "startup"])
async def test_the_gate_never_logs_healthy_nor_clears_dirty_while_a_chip_is_isolated(gate, monkeypatch, phase):
    """The field case: chip 15 left the bus, the isolation killed the fabric pass, and the next gate read enum+ARC
    healthy."""
    events, _ = gate
    monkeypatch.setattr(srv, "isolated_chips", {"15"})
    fsm_dirty(srv, REASON, why="heartbeat")
    kwargs = {"force_fabric": True} if phase == "startup" else {}
    await srv._device_health_gate(None, phase=phase, run_fabric=True, **kwargs)
    ev = _gate_event(events)
    assert ev["healthy"] is False and ev["enum_arc_healthy"] is True
    assert "isolated off the bus" in ev["unverified"]
    assert "device_dirty_cleared" not in [k for k, _ in events]
    assert srv.fsm.record.dirty and srv.fsm.record.why == "heartbeat"
    assert srv.fsm.state is not ServerState.HEALTHY


@pytest.mark.asyncio
async def test_a_killed_pass_with_no_chip_still_isolated_keeps_the_hold_dirty(gate, monkeypatch):
    """The chip came back (isolated_chips is empty) but this pass's fabric run was the one the
    isolation killed: still no verdict, so the gate logs unhealthy and the release funnel refuses."""
    events, _ = gate
    fsm_dirty(srv, REASON, why="heartbeat")
    await srv._device_health_gate(None, phase="post-job", run_fabric=True)
    ev = _gate_event(events)
    assert ev["healthy"] is False and ev["unverified"] == "fabric check killed by dead-chip isolation"
    assert "device_dirty_cleared" not in [k for k, _ in events]
    assert srv.fsm.record.dirty and srv.fsm.record.why == "heartbeat"
    FABRIC_DEBT.note_fabric(None)  # the killed pass owes one (note_fabric_check_killed)
    assert srv._clear_device_dirty(verified=True, why="gate/post-job: verified healthy") is False
    assert srv.fsm.state is not ServerState.HEALTHY


@pytest.mark.asyncio
async def test_a_clean_record_with_a_chip_isolated_is_marked_dirty_not_held_clean(gate, monkeypatch):
    """A HEALTHY record when the gate finds a chip isolated opens the dirty hold, not a clean 77 one."""
    events, _ = gate
    monkeypatch.setattr(srv, "isolated_chips", {"15"})
    fsm_healthy(srv)
    await srv._device_health_gate(None, phase="post-job", run_fabric=True)
    assert srv.fsm.record.dirty and srv.fsm.record.why == "heartbeat"
    assert srv.fsm.record.why != srv.FABRIC_RELIFT_WHY
    assert srv.fsm.state is not ServerState.HEALTHY


def _fake_sysfs(tmp_path, monkeypatch):
    """A root complex pci0000:80 with chip 15 still enumerated at 0000:88:00.0 under bridge 0000:80:01.0,
    and bridge 0000:80:02.0 whose chip the broker removed (only its record knows its address)."""
    from tt_device_mcp.health.monitors import pci

    root = tmp_path / "devices" / "pci0000:80"
    chip = root / "0000:80:01.0" / "0000:88:00.0"
    chip.mkdir(parents=True)
    (root / "0000:80:02.0").mkdir()
    bus = tmp_path / "bus"
    bus.mkdir()
    for node in (chip, root / "0000:80:01.0", root / "0000:80:02.0"):
        (bus / node.name).symlink_to(node)
    cls = tmp_path / "class" / "tenstorrent!15"
    cls.mkdir(parents=True)
    (cls / "device").symlink_to(chip)
    monkeypatch.setattr(pci, "PCI_DEVICES_DIR", bus)
    monkeypatch.setattr(pci, "SYSFS_CLASS_DIR", tmp_path / "class")
    monkeypatch.setitem(pci.REMOVED_CHIPS, "16", {"bdf": "0000:89:00.0", "bridge": "0000:80:02.0"})


@pytest.mark.asyncio
async def test_the_killed_line_names_each_chips_address_root_complex_seconds_and_last_step(
    tmp_path, monkeypatch, health_deps
):
    _fake_sysfs(tmp_path, monkeypatch)
    m = HealthMonitor(health_deps)
    clock = {"t": 1000.0}
    monkeypatch.setattr(mon.time, "monotonic", lambda: clock["t"])
    step = "fabric-check: step 2026-12-10T08:00:34Z dispatch tray pci0000:80 started"

    async def check(argv, env, **kw):
        m._fabric_started = 1000.0  # what _track sets as the check starts
        clock["t"] = 1034.4
        m.note_fabric_check_killed("chip(s) 15,16 left the PCIe bus")
        return -signal.SIGKILL, f"fabric-check: running run_cluster_validation\n{step}\n"

    monkeypatch.setenv("TT_DEVICE_MCP_FABRIC_CHECK_CMD", "fabric-wrapper")
    monkeypatch.setattr(m, "_fabric_check_cmd", lambda: "fabric-wrapper")
    monkeypatch.setattr(m, "_begin_action_row", lambda *a, **k: None)
    monkeypatch.setattr(m, "_write_action_log", lambda *a, **k: None)
    monkeypatch.setattr(fabric, "check", check)
    ok, detail = await m.verify_fabric_health(60)
    assert ok is None
    assert "chip(s) 15,16 left the PCIe bus; chip 15 0000:88:00.0 (pci0000:80) at 34s" in detail
    assert "; chip 16 0000:89:00.0 (pci0000:80) at 34s" in detail, "a removed chip is read from its record"
    assert "(last step: " in detail and "dispatch tray pci0000:80 started" in detail.split("(last step: ", 1)[1]


def test_an_aer_reason_keeps_its_prefix_first_with_the_chip_suffix(tmp_path, monkeypatch, health_deps):
    _fake_sysfs(tmp_path, monkeypatch)
    m = HealthMonitor(health_deps)
    m.note_fabric_check_killed(f"{mon.AER_BURST_REASON} 15, 16 (12 errors)")  # the AER reasons join ids with ", "
    assert m._fabric_killed == (
        f"{mon.AER_BURST_REASON} 15, 16 (12 errors); chip 15 0000:88:00.0 (pci0000:80); chip 16 0000:89:00.0 (pci0000:80)"
    )
    assert " at " not in m._fabric_killed, "no check start recorded: no seconds"


def test_an_unknown_chip_reads_question_marks_and_a_reason_without_ids_is_unchanged(health_deps, monkeypatch):
    from tt_device_mcp.health.monitors import pci

    monkeypatch.setattr(pci, "SYSFS_CLASS_DIR", pci.Path("/nonexistent-class"))
    monkeypatch.setattr(pci, "PCI_DEVICES_DIR", pci.Path("/nonexistent-bus"))
    m = HealthMonitor(health_deps)
    m.note_fabric_check_killed("chip(s) 99 left the PCIe bus")
    assert m._fabric_killed.endswith("; chip 99 ? (?)")
    m.note_fabric_check_killed("full check deadline")
    assert m._fabric_killed == "full check deadline"
