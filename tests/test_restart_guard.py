# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""A start that follows a healthy or in-use device, with every chip on the bus and its heartbeat advancing, never
resets or power cycles the device when its own start check fails: the new build is at fault, so the device stays
held and the updater rolls the build back (spec 03 I129, spec 08 I34). A chip off the bus or a stopped heartbeat,
a boot, a power cycle, a crash and a record that is missing or not green keep normal recovery.
"""

import asyncio
import json
import signal
from types import SimpleNamespace

import pytest

from tests.test_eth_timeout_retry import ADVANCING, FROZEN, mesh  # noqa: F401 (fixture)
from tests.test_startup_check_skip import BOOT, NOW, PASS_AT, PID, STAMP, _rows
from tt_device_mcp import server as srv
from tt_device_mcp.fsm import FsmRecord, ServerState
from tt_device_mcp.health import restart_guard
from tt_device_mcp.health.monitors.heartbeat import Verdict
from tt_device_mcp.server import PowerCycleReason
from tt_device_mcp.socket_transport import serve_unix_socket

BUILD = "b" * 40
OLD = "a" * 40


def _decide(rows, **kw):
    args = dict(
        now=NOW,
        boot_wall=BOOT,
        pid=PID,
        stamp=STAMP,
        same_boot=True,
        record_healthy=True,
        clean_stop=True,
        check_cut_off=False,
        carried=None,
        build=BUILD,
    )
    args.update(kw)
    return restart_guard.decide(rows, **args)


# ---- the pure decision ----------------------------------------------------------------------------


def test_the_guard_is_on_after_an_update_restart_on_a_healthy_record():
    g = _decide(_rows({"kind": "broker_start", "pid": PID}))
    assert g.active and g.update and g.anchor == PASS_AT
    assert g.line().startswith("restart guard on")


def test_a_plain_restart_on_the_same_boot_is_guarded_without_an_update_mark():
    for stamp in (None, STAMP - 10_000):
        g = _decide(_rows({"kind": "broker_start", "pid": PID}), stamp=stamp)
        assert g.active and not g.update, g.reason


def test_a_used_update_mark_is_no_update_restart():
    rows = _rows({"kind": "broker_start", "pid": 77, "ts": STAMP + 1}, {"kind": "broker_start", "pid": PID})
    g = _decide(rows)
    assert g.active and not g.update


@pytest.mark.parametrize(
    "kw,why",
    [
        ({"same_boot": False}, "rebooted"),
        ({"record_healthy": False}, "unhealthy or dirty"),
        ({"clean_stop": False, "stamp": None}, "crash"),
        ({"check_cut_off": True}, "cut off"),
    ],
)
def test_every_other_start_keeps_normal_recovery(kw, why):
    g = _decide(_rows({"kind": "broker_start", "pid": PID}), **kw)
    assert not g.active and why in g.reason


def test_a_missing_or_old_full_pass_keeps_normal_recovery():
    assert "no full check pass" in _decide(_rows(passed=False)).reason
    assert "before this boot" in _decide(_rows(), boot_wall=PASS_AT + 1).reason


@pytest.mark.parametrize(
    "row",
    [
        {"kind": "power_cycle_requested"},
        {"kind": "reset_ladder_start"},
        {"kind": "hold_start"},
        {"kind": "gate", "phase": "post-job", "healthy": False, "unverified": "x"},
        {"kind": "post_job_pre_pass_reset", "ran": True, "job_exit": 0},
        {"kind": "post_job_pre_pass_reset", "ran": False, "job_exit": 1},
    ],
)
def test_a_reset_hold_power_cycle_or_failed_job_since_the_pass_is_doubt(row):
    g = _decide(_rows(row, {"kind": "broker_start", "pid": PID}))
    assert not g.active and "since the last full pass" in g.reason


def test_a_clean_job_since_the_pass_is_no_doubt():
    jobs = [{"kind": "device_op_begin"}, {"kind": "device_op_end"}, {"kind": "pcie_aer_delta", "chips": []}]
    assert _decide(_rows(*jobs, {"kind": "broker_start", "pid": PID})).active


def test_a_guarded_start_carries_to_the_next_start_on_the_boot():
    carried = {"build": BUILD, "rollback": False}
    # Even with a journal full of doubt (the failed check wrote rows): the carried marker says why.
    rows = _rows({"kind": "gate", "phase": "startup", "healthy": False, "unverified": "fabric"})
    g = _decide(rows, carried=carried, record_healthy=False)
    assert g.active and "earlier start" in g.reason


def test_the_previous_build_after_a_rollback_is_not_guarded():
    carried = {"build": BUILD, "rollback": True, "since": PASS_AT + 50}
    g = _decide(_rows(), carried=carried, build=OLD)
    assert not g.active and "previous build" in g.reason
    # The same build again (a plain restart during the rollback wait) keeps the guard.
    assert _decide(_rows(), carried=carried, build=BUILD).active


def test_a_rollback_marker_a_later_start_has_spent_no_longer_exempts_the_next_build():
    """The rolled-back build predates the guard and never clears the marker: the next update on the boot (build C)
    is judged from the record, so a failed check there is guarded."""
    since = PASS_AT + 50
    carried = {"build": BUILD, "rollback": True, "since": since}
    spent = _rows({"kind": "broker_start", "pid": 77, "ts": since + 5}, {"kind": "broker_start", "pid": PID})
    g = _decide(spent, carried=carried, build="c" * 40)
    assert g.active and "last full check passed" in g.reason
    # The rolled-back build's own start, with no row after the marker yet, is still exempt.
    unspent = _rows({"kind": "broker_start", "pid": PID})
    assert not _decide(unspent, carried=carried, build=OLD).active
    # A spent marker on a record that is not healthy keeps normal recovery.
    assert not _decide(spent, carried=carried, build="c" * 40, record_healthy=False).active


def test_a_second_restart_on_the_failing_build_keeps_the_rollback_request():
    """The marker of a guard that asked for a rollback carries it, so a restart before the updater ran still asks."""
    carried = {"build": BUILD, "rollback": True}
    g = _decide(_rows(), carried=carried)
    assert g.active and g.update
    assert not _decide(_rows(), carried={"build": BUILD, "rollback": False}).update


def test_no_orderly_stop_row_is_a_crash_unless_the_updater_restarted_the_broker():
    rows = _rows({"kind": "broker_start", "pid": PID})
    g = _decide(rows, clean_stop=False, stamp=STAMP - 10_000)
    assert not g.active and not g.update and "crash" in g.reason
    g = _decide(rows, clean_stop=False)
    assert g.active and g.update, "a build from before the row could not have written one"


def test_a_clean_stop_row_is_valid_for_its_boot_only(tmp_path):
    path = tmp_path / restart_guard.CLEAN_STOP_FILE
    restart_guard.write_clean_stop(path, "100")
    assert restart_guard.read_marker(path, "100") is not None
    assert restart_guard.read_marker(path, "101") is None


def test_a_marker_from_another_boot_is_ignored(tmp_path):
    path = tmp_path / restart_guard.MARKER_FILE
    restart_guard.write_marker(path, "100", build=BUILD, since=1.0, rollback=True)
    assert restart_guard.read_marker(path, "100") == {"boot_id": "100", "build": BUILD, "since": 1.0, "rollback": True}
    assert restart_guard.read_marker(path, "101") is None
    assert restart_guard.read_marker(path, "") is None
    restart_guard.clear_marker(path)
    assert not path.exists() and restart_guard.read_marker(path, "100") is None
    path.write_text("not json")
    assert restart_guard.read_marker(path, "100") is None
    restart_guard.clear_marker(tmp_path / "missing")  # no error


def test_the_start_skip_refactor_keeps_its_doubt_messages():
    rows = _rows({"kind": "power_cycle_requested"})
    assert start_skip_doubt(rows) == "power_cycle_requested since the last full pass"
    assert start_skip_doubt([{"kind": "gate", "phase": "startup"}]) == "gate row without a readable time"


def start_skip_doubt(rows):
    from tt_device_mcp.health import start_skip

    return start_skip.doubt_since(rows, PASS_AT, PID)


# ---- the broker side -------------------------------------------------------------------------------


@pytest.fixture
def broker(monkeypatch, tmp_path):
    """A running broker with a scratch root and health dir, every chip on the bus with its heartbeat advancing, and
    the updater's lap recorded rather than run."""
    events = []
    laps = []
    monkeypatch.setenv("TTDEV_ROOT", str(tmp_path))
    monkeypatch.setattr(srv, "health_dir", lambda: tmp_path)
    monkeypatch.setattr(srv, "_boot_btime_id", lambda: str(int(BOOT)))
    monkeypatch.setattr(srv, "_installed_sha", lambda: BUILD)
    monkeypatch.setattr(srv, "health_event", lambda kind, **kw: events.append((kind, kw)))
    monkeypatch.setattr(srv, "_run_update_lap", lambda: _record_lap(laps))
    monkeypatch.setattr(srv, "host_pci_verdict", lambda: (True, "32/32", {}))
    monkeypatch.setattr(srv, "read_heartbeats", lambda: {str(i): 1 for i in range(32)})
    monkeypatch.setattr(srv.health_monitor, "expected", lambda present: 32)
    monkeypatch.setattr(srv, "heartbeat_verdict", lambda expected: (Verdict.HEALTHY, "ticking", {}))
    monkeypatch.setattr(srv, "_restart_guard", None)
    monkeypatch.setattr(srv, "_restart_guard_alert_at", None)
    monkeypatch.setattr(srv, "_restart_guard_close_armed", False)
    monkeypatch.setattr(srv, "_rollback_requested", "")
    monkeypatch.setattr(srv.fsm, "_loaded_same_boot", True)
    monkeypatch.setattr(srv.fsm, "_record", FsmRecord(state=ServerState.HEALTHY, why="", since="x"))
    monkeypatch.setattr(srv.fsm, "_on_close", [])
    (tmp_path / "last-apply").write_text(f"{int(STAMP)}\n")
    restart_guard.write_clean_stop(
        tmp_path / restart_guard.CLEAN_STOP_FILE, str(int(BOOT))
    )  # the last stop was orderly
    return type("Broker", (), {"events": events, "laps": laps, "root": tmp_path})


async def _record_lap(laps):
    laps.append(1)
    return 0


def _journal(monkeypatch, rows):
    monkeypatch.setattr(srv, "read_health_events", lambda strict=False: rows)


def _log(lines):
    return lines.append


def test_the_broker_guards_a_start_after_its_own_update_restart(broker, monkeypatch):
    """A green record before the update and nothing since: the start is guarded and marked an update restart."""
    _journal(monkeypatch, _rows({"kind": "broker_start", "pid": PID}))
    monkeypatch.setattr(srv.os, "getpid", lambda: PID)
    monkeypatch.setattr(srv.time, "time", lambda: NOW)
    g = srv._decide_restart_guard()
    assert g.active and g.update, g.reason


def _at_start(monkeypatch):
    _journal(monkeypatch, _rows({"kind": "broker_start", "pid": PID}))
    monkeypatch.setattr(srv.os, "getpid", lambda: PID)
    monkeypatch.setattr(srv.time, "time", lambda: NOW)


def _crash_start(broker):
    """The last broker left no orderly-stop row, and the updater did not restart it (its stamp is long past)."""
    (broker.root / restart_guard.CLEAN_STOP_FILE).unlink(missing_ok=True)
    (broker.root / "last-apply").write_text(f"{int(NOW) - 1000}\n")


def test_an_update_restart_is_guarded_with_or_without_the_row_the_old_build_could_not_write(broker, monkeypatch):
    _at_start(monkeypatch)
    (broker.root / restart_guard.CLEAN_STOP_FILE).unlink()
    guard = srv._decide_restart_guard()
    assert guard.active and guard.update, guard.reason


def test_the_stop_signal_leaves_the_row_that_keeps_the_next_start_guarded(broker, monkeypatch):
    """An orderly stop (unit stop or update restart, both SIGTERM) leaves a row; a crash leaves none."""
    _at_start(monkeypatch)
    _crash_start(broker)
    assert not srv._decide_restart_guard().active, "no row: a crash"
    srv._note_orderly_stop(signal.SIGTERM)
    assert srv._decide_restart_guard().active, "SIGTERM left the row"


async def test_the_start_spends_the_row_so_a_later_crash_leaves_none(broker, monkeypatch):
    """The first start reads the row and clears it; a crash of that broker then reads as a crash."""
    _at_start(monkeypatch)
    srv._note_orderly_stop(signal.SIGTERM)
    assert srv._decide_restart_guard().active
    monkeypatch.setattr(srv, "_startup_tasks_done", False)
    monkeypatch.setattr(srv, "_startup_skip_decision", None)
    monkeypatch.setattr(srv, "_decide_startup_skip", lambda: None)

    def stop_here():
        raise RuntimeError("past the guard decision")

    monkeypatch.setattr(srv, "_restore_dead_chip_stuck", stop_here)
    with pytest.raises(RuntimeError, match="past the guard"):
        await srv.run_startup_tasks()
    assert srv._restart_guard is not None and srv._restart_guard.active
    assert not (broker.root / restart_guard.CLEAN_STOP_FILE).exists()
    _crash_start(broker)
    assert not srv._decide_restart_guard().active


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT])
async def test_the_socket_server_calls_its_stop_hook_on_both_stop_signals(broker, tmp_path, monkeypatch, sig):
    """Production serves the socket only, so the socket server's own stop hook counts, not just the HTTP one."""
    stops = []
    # uvicorn re-raises each captured stop signal to the process when serve() ends; this one was only simulated.
    monkeypatch.setattr(signal, "raise_signal", lambda _sig: None)

    async def app(scope, receive, send):
        pass

    server = await serve_unix_socket(app, str(tmp_path / "s.sock"), on_stop=stops.append)
    server.handle_exit(sig, None)
    server.should_exit = True
    await server._tt_serve_task
    assert stops == [sig]


def test_a_hold_carried_on_this_boot_survives_a_crash_start(broker, monkeypatch):
    """The marker records a device already held under the guard; a crash of the holding broker keeps it."""
    _at_start(monkeypatch)
    (broker.root / restart_guard.CLEAN_STOP_FILE).unlink()
    restart_guard.write_marker(broker.root / restart_guard.MARKER_FILE, str(int(BOOT)), build=BUILD, since=NOW - 5)
    assert srv._decide_restart_guard().active


def test_a_boot_or_a_dirty_record_is_not_guarded_by_the_broker(broker, monkeypatch):
    _journal(monkeypatch, _rows({"kind": "broker_start", "pid": PID}))
    monkeypatch.setattr(srv.os, "getpid", lambda: PID)
    monkeypatch.setattr(srv.time, "time", lambda: NOW)
    monkeypatch.setattr(srv.fsm, "_loaded_same_boot", False)
    assert not srv._decide_restart_guard().active
    monkeypatch.setattr(srv.fsm, "_loaded_same_boot", True)
    monkeypatch.setattr(srv.fsm, "_record", FsmRecord(state=ServerState.HEALTHY, why="", since="x", dirty=True))
    assert not srv._decide_restart_guard().active


def test_an_unreadable_journal_is_doubt(broker, monkeypatch):
    def boom(strict=False):
        raise OSError("gone")

    monkeypatch.setattr(srv, "read_health_events", boom)
    g = srv._decide_restart_guard()
    assert not g.active and "could not be made" in g.reason


@pytest.mark.parametrize("chips", [8, 32])
def test_the_live_read_is_green_with_every_expected_chip_on_the_bus(broker, monkeypatch, chips):
    """8 of 8 chips on the bus with every heartbeat advancing (and the 32-chip case) is green; one short is not."""
    monkeypatch.setattr(srv, "read_heartbeats", lambda: {str(i): 1 for i in range(chips)})
    monkeypatch.setattr(srv.health_monitor, "expected", lambda present: chips)
    assert srv._restart_guard_live_fault() == ""
    monkeypatch.setattr(srv, "read_heartbeats", lambda: {str(i): 1 for i in range(chips - 1)})
    assert f"{chips - 1} of {chips}" in srv._restart_guard_live_fault()


async def test_the_guard_holds_while_every_chip_is_on_the_bus(broker, monkeypatch):
    monkeypatch.setattr(srv, "_restart_guard", restart_guard.Guard(True, "r", update=True))
    assert await srv._restart_guard_blocks(lambda m: None, context="gate/startup") is True
    assert srv._restart_guard is not None


@pytest.mark.parametrize(
    "pci,beat",
    [
        ((False, "link down", {}), (Verdict.HEALTHY, "", {})),
        ((None, "none on the bus", {}), (Verdict.HEALTHY, "", {})),
        ((True, "ok", {}), (Verdict.UNHEALTHY, "ARC frozen on chip 3", {})),
    ],
)
async def test_a_chip_off_the_bus_or_a_stopped_heartbeat_ends_the_guard(broker, monkeypatch, pci, beat):
    """The off-bus case: normal recovery (the ladder, then the power cycle) is back at once and for good."""
    monkeypatch.setattr(srv, "_restart_guard", restart_guard.Guard(True, "r", update=True))
    monkeypatch.setattr(srv, "host_pci_verdict", lambda: pci)
    monkeypatch.setattr(srv, "heartbeat_verdict", lambda expected: beat)
    assert await srv._restart_guard_blocks(lambda m: None, context="gate/startup") is False
    assert srv._restart_guard is None
    # The next read would be green again: the guard stays gone.
    monkeypatch.setattr(srv, "host_pci_verdict", lambda: (True, "32/32", {}))
    monkeypatch.setattr(srv, "heartbeat_verdict", lambda expected: (Verdict.HEALTHY, "ticking", {}))
    assert await srv._restart_guard_blocks(lambda m: None, context="gate/startup") is False


async def test_a_short_heartbeat_count_ends_the_guard(broker, monkeypatch):
    monkeypatch.setattr(srv, "_restart_guard", restart_guard.Guard(True, "r"))
    monkeypatch.setattr(srv, "read_heartbeats", lambda: {str(i): 1 for i in range(31)})
    assert await srv._restart_guard_blocks(lambda m: None, context="x") is False
    assert srv._restart_guard is None


async def test_a_read_that_cannot_run_ends_the_guard(broker, monkeypatch):
    def boom():
        raise RuntimeError("no sysfs")

    monkeypatch.setattr(srv, "_restart_guard", restart_guard.Guard(True, "r"))
    monkeypatch.setattr(srv, "host_pci_verdict", boom)
    assert await srv._restart_guard_blocks(lambda m: None, context="x") is False
    assert srv._restart_guard is None


async def test_no_guard_blocks_nothing(broker):
    assert await srv._restart_guard_blocks(lambda m: None, context="x") is False
    srv._restart_guard = restart_guard.Guard(False, "r")
    assert await srv._restart_guard_blocks(lambda m: None, context="x") is False


async def test_a_guarded_failed_check_pages_once_asks_for_a_rollback_and_keeps_the_hold(broker):
    lines = []
    srv._restart_guard = restart_guard.Guard(True, "r", update=True)
    srv._restart_guard_hold("gate/startup", "fabric: 2 links short", _log(lines))
    srv._restart_guard_hold("gate/startup", "fabric: 2 links short", _log(lines))
    await asyncio.sleep(0)
    kinds = [k for k, _ in broker.events]
    assert kinds.count("restart_guard_hold") == 1, kinds  # one page per window
    page = next(kw for k, kw in broker.events if k == "restart_guard_hold")
    assert page["severity"] == "high" and page["build"] == BUILD and "links short" in page["check"]
    assert (broker.root / "rollback-request").read_text().strip() == BUILD
    assert kinds.count("update_rollback_requested") == 1
    assert len(broker.laps) == 1, "the updater's lap is kicked now, once"
    marker = json.loads((broker.root / restart_guard.MARKER_FILE).read_text())
    assert marker["build"] == BUILD and marker["rollback"] is True
    assert any("No reset" in line for line in lines)


async def test_a_plain_restart_holds_without_a_rollback(broker):
    srv._restart_guard = restart_guard.Guard(True, "r", update=False)
    srv._restart_guard_hold("gate/startup", "fabric", _log([]))
    await asyncio.sleep(0)
    assert not (broker.root / "rollback-request").exists() and broker.laps == []
    marker = json.loads((broker.root / restart_guard.MARKER_FILE).read_text())
    assert marker["rollback"] is False
    assert "restart_guard_hold" in [k for k, _ in broker.events]


async def test_the_page_repeats_at_the_next_window(broker, monkeypatch):
    srv._restart_guard = restart_guard.Guard(True, "r")
    srv._restart_guard_hold("gate/startup", "fabric", _log([]))
    srv._restart_guard_alert_at = None  # what the 10-minute recheck does before it reruns the check
    srv._restart_guard_hold("gate/startup", "fabric", _log([]))
    assert [k for k, _ in broker.events].count("restart_guard_hold") == 2


async def test_the_power_cycle_backstop_refuses_under_the_guard(broker, monkeypatch):
    """Guarded, failed check, no power cycle request, the rollback asked, the hold kept."""
    srv._restart_guard = restart_guard.Guard(True, "r", update=True)
    reason = PowerCycleReason(
        "hold deadline: the full check still fails", trigger="hold_deadline", fault_class="unknown"
    )
    fired = await srv._auto_power_cycle_host(lambda m: None, reason)
    assert fired is False
    assert not any("power_cycle" in k and "guard" not in k for k, _ in broker.events), broker.events
    srv._restart_guard_hold("gate/startup", "fabric", _log([]))
    await asyncio.sleep(0)
    assert (broker.root / "rollback-request").read_text().strip() == BUILD


async def test_the_power_cycle_backstop_runs_once_a_chip_leaves_the_bus(broker, monkeypatch):
    fired = []

    async def fire(*a, **k):
        fired.append(k.get("label"))
        return True

    srv._restart_guard = restart_guard.Guard(True, "r", update=True)
    monkeypatch.setattr(srv, "host_pci_verdict", lambda: (False, "31/32", {}))
    monkeypatch.setattr(srv, "_power_cycle_context", lambda: (_ for _ in ()).throw(RuntimeError("no memory")))
    monkeypatch.setattr(srv, "recovery_mechanism", SimpleNamespace(_fire_recovery_escalation=fire))
    reason = PowerCycleReason("hold deadline: a chip is off the bus", trigger="hold_deadline", fault_class="unknown")
    assert await srv._auto_power_cycle_host(lambda m: None, reason) is True
    assert fired == ["auto BMC power cycle"] and srv._restart_guard is None


async def test_the_hold_closing_on_a_pass_ends_the_guard_and_its_marker(broker):
    srv._restart_guard = restart_guard.Guard(True, "r", update=True)
    srv._restart_guard_hold("gate/startup", "fabric", _log([]))
    assert (broker.root / restart_guard.MARKER_FILE).exists()
    srv._end_restart_guard("the hold closed on a passing full check")
    assert srv._restart_guard is None and not (broker.root / restart_guard.MARKER_FILE).exists()
    assert "restart_guard_ended" in [k for k, _ in broker.events]
    srv._end_restart_guard("again")  # a guard already gone is a no-op


async def test_the_guard_page_does_not_end_when_the_start_check_fails_again(broker, monkeypatch):
    """The recheck reruns the start check with no skip decision; it never opens a new fabric-check call site."""
    seen = []

    async def verify():
        seen.append(srv._startup_skip_decision)

    class Done:
        def done(self):
            return True

    monkeypatch.setattr(srv, "_startup_verify_task", Done())
    monkeypatch.setattr(srv, "_verify_fabric_on_start", verify)
    monkeypatch.setattr(srv, "_startup_skip_decision", object())
    srv._restart_guard = restart_guard.Guard(True, "r")
    srv._restart_guard_alert_at = 5.0
    await srv._restart_guard_recheck(lambda m: None)
    assert seen == [None] and srv._restart_guard_alert_at is None
    assert srv._restart_guard is not None


# ---- the gate: a failed start check on a guarded start --------------------------------------------------


@pytest.fixture
def guarded_mesh(mesh, broker, monkeypatch):  # noqa: F811
    """The real gate on a 32-chip mesh whose reads are healthy but the one under test, on a guarded start."""
    mesh["eth"] = ADVANCING
    monkeypatch.setattr(srv, "_restart_guard", restart_guard.Guard(True, "r", update=True))
    return mesh


async def _startup_gate():
    await srv._device_health_gate(None, phase="startup", run_fabric=True, force_fabric=True)


def _paged_and_asked_for_rollback(broker):
    kinds = [k for k, _ in broker.events]
    assert kinds.count("restart_guard_hold") == 1, kinds
    assert (broker.root / "rollback-request").read_text().strip() == BUILD
    marker = json.loads((broker.root / restart_guard.MARKER_FILE).read_text())
    assert marker["build"] == BUILD and marker["rollback"] is True


async def test_a_failed_fabric_check_on_a_guarded_start_resets_nothing(guarded_mesh, broker, armed_power_cycle):
    """Every chip on the bus, every heartbeat advancing, the fabric pass fails: no reset, no ladder, no power cycle,
    the device stays held, the page names the check and the build, and the updater is asked for the rollback."""
    guarded_mesh["fabric_bad"] = True
    guarded_mesh["reset_heals"] = False
    await _startup_gate()
    assert guarded_mesh["resets"] == [] and armed_power_cycle == []
    assert srv.fsm.state is not ServerState.HEALTHY
    _paged_and_asked_for_rollback(broker)
    page = next(kw for k, kw in broker.events if k == "restart_guard_hold")
    assert page["severity"] == "high" and "link 3-4" in page["check"] and page["build"] == BUILD


async def test_a_fabric_pass_with_no_verdict_on_a_guarded_start_pages_and_holds(
    guarded_mesh, broker, armed_power_cycle
):
    guarded_mesh["fabric_77"] = True
    await _startup_gate()
    assert guarded_mesh["resets"] == [] and armed_power_cycle == []
    assert srv.fsm.state is not ServerState.HEALTHY
    _paged_and_asked_for_rollback(broker)


async def test_a_frozen_eth_core_on_a_guarded_start_pages_and_holds(guarded_mesh, broker, armed_power_cycle):
    guarded_mesh["eth"] = FROZEN
    await srv._device_health_gate(None, phase="post-job", run_fabric=False)
    assert guarded_mesh["resets"] == [] and armed_power_cycle == []
    assert srv.fsm.state is not ServerState.HEALTHY
    _paged_and_asked_for_rollback(broker)


async def test_a_chip_off_the_bus_ends_the_guard_and_normal_recovery_takes_over(guarded_mesh, broker, monkeypatch):
    """The off-bus case: the same failed check with a chip gone is no fault of the new build; the guard drops, writes
    no page and no rollback request, and the gate's own recovery decides, as without a guard."""
    guarded_mesh["fabric_bad"] = True
    guarded_mesh["reset_heals"] = False
    monkeypatch.setattr(srv, "host_pci_verdict", lambda: (False, "31/32", {}))
    await _startup_gate()
    assert srv._restart_guard is None
    assert not (broker.root / "rollback-request").exists()
    assert "restart_guard_hold" not in [k for k, _ in broker.events]
    assert srv.fsm.state is not ServerState.HEALTHY, "a failed check still never releases"


async def test_a_failed_start_fabric_check_after_an_update_on_a_green_record_holds_and_asks_for_rollback(
    guarded_mesh, broker, armed_power_cycle, monkeypatch
):
    """Every chip on the bus, heartbeats advancing, a green record before the auto-update, the start fabric check
    fails: the guard comes from the record, then no reset, no power cycle request, the rollback is asked for and the
    hold stays. (The 8-chip live read is the parametrized read test above.)"""
    _journal(monkeypatch, _rows({"kind": "broker_start", "pid": PID}))
    monkeypatch.setattr(srv.os, "getpid", lambda: PID)
    monkeypatch.setattr(srv.time, "time", lambda: NOW)
    guard = srv._decide_restart_guard()
    assert guard.active and guard.update, guard.reason
    monkeypatch.setattr(srv, "_restart_guard", guard)
    guarded_mesh["fabric_bad"] = True
    guarded_mesh["reset_heals"] = False
    await _startup_gate()
    assert guarded_mesh["resets"] == [] and armed_power_cycle == []
    assert srv.fsm.state is not ServerState.HEALTHY
    _paged_and_asked_for_rollback(broker)


async def test_a_failed_start_check_after_a_crash_is_not_guarded_and_normal_recovery_decides(
    guarded_mesh, broker, armed_power_cycle, monkeypatch
):
    """A green record, nothing since, every chip present, but the last broker left no orderly-stop row: the start is
    not guarded, so the failed fabric check takes the gate's own present-mesh hold (no page, no rollback request),
    the hold-deadline escalation enters the ladder at the bound, and the power cycle entry point is not refused."""
    _at_start(monkeypatch)
    _crash_start(broker)
    guard = srv._decide_restart_guard()
    assert not guard.active and "crash" in guard.reason
    monkeypatch.setattr(srv, "_restart_guard", None)
    guarded_mesh["fabric_bad"] = True
    guarded_mesh["reset_heals"] = False
    await _startup_gate()
    assert srv.fsm.state is not ServerState.HEALTHY
    assert "restart_guard_hold" not in [k for k, _ in broker.events]
    assert not (broker.root / "rollback-request").exists()
    assert await srv._restart_guard_blocks(_log([]), context="power cycle") is False

    entered = []

    class LadderEntered(Exception):
        pass

    def device_op(what):
        entered.append(what)
        raise LadderEntered

    monkeypatch.setattr(srv, "_forced_run_route", lambda kind, age: SimpleNamespace(action="run"))
    monkeypatch.setattr(srv, "device_hold_tenant_deferred", False)
    monkeypatch.setattr(srv, "device_hold_escalation_kind", "forced")
    monkeypatch.setattr(srv, "_hold_bound_sec", lambda: 600.0)
    monkeypatch.setattr(srv, "_hold_age_now", lambda: 700.0)
    monkeypatch.setattr(srv, "_device_op", device_op)
    with pytest.raises(LadderEntered):
        await srv._force_escalate_stuck_hold()
    assert entered == ["hold-deadline-escalate"]


async def test_the_ladder_and_its_cooldown_power_cycle_refuse_under_the_guard(guarded_mesh, broker, armed_power_cycle):
    """The idle relift, the forced ladder and the gate's escalations all enter through the ladder's phase."""
    g = srv.galaxy_recovery
    out = await g._escalate_phase("idle-relift", [], 32, _log([]), stage=None, ev=None, beats=None, measured_fault=True)
    assert out == "waiting"
    assert await g.power_cycle_direct_in_cooldown("startup", 32, None, _log([])) is None
    assert guarded_mesh["resets"] == [] and armed_power_cycle == []
    assert srv._restart_guard is not None


async def test_the_hold_deadline_escalation_reruns_the_check_at_the_bound_and_ladders_nothing(broker, monkeypatch):
    srv._restart_guard = restart_guard.Guard(True, "r", update=True)
    rechecks = []

    async def recheck(log):
        rechecks.append(1)

    def no_ladder(*a, **k):
        pytest.fail("the ladder ran under the guard")

    monkeypatch.setattr(srv, "_restart_guard_recheck", recheck)
    monkeypatch.setattr(srv, "_forced_run_route", lambda kind, age: SimpleNamespace(action="run"))
    monkeypatch.setattr(srv, "device_hold_tenant_deferred", False)
    monkeypatch.setattr(srv, "device_hold_escalation_kind", "forced")
    monkeypatch.setattr(srv, "_hold_bound_sec", lambda: 600.0)
    monkeypatch.setattr(srv, "_device_op", no_ladder)
    for age, want in ((100.0, 0), (700.0, 1)):
        monkeypatch.setattr(srv, "_hold_age_now", lambda age=age: age)
        await srv._force_escalate_stuck_hold()
        assert len(rechecks) == want


async def test_a_passing_check_on_a_guarded_start_releases_with_no_page(guarded_mesh, broker):
    await _startup_gate()
    assert guarded_mesh["resets"] == []
    assert "restart_guard_hold" not in [k for k, _ in broker.events]
    assert not (broker.root / "rollback-request").exists()
