# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""A fault that three broker power cycles in a row did not heal is a hardware fault: the broker stops requesting
power cycles and running reset rungs for it, keeps the device held and shows it as a hardware fault (spec 04 I122).
"""

import json
import time
from datetime import datetime
from types import SimpleNamespace

import pytest

from tests.test_eth_timeout_retry import ADVANCING, mesh  # noqa: F401 (fixture)
from tests.test_health_hold_report import EXPECTED, START, T0, held  # noqa: F401 (fixture)
from tests.test_restart_guard import broker  # noqa: F401 (fixture)
from tt_device_mcp import cli
from tt_device_mcp import server as srv
from tt_device_mcp.fsm import ServerState
from tt_device_mcp.health import hardware_fault as hf
from tt_device_mcp.health.recovery import base as recovery_base
from tt_device_mcp.server import PowerCycleReason

SIG = "B1:5"
OTHER = "B1:6"
OLDER = "D:5"  # a fault already on record that the box no longer shows
NOW = time.time()


def _row(n, sig=SIG, boot=None):
    """One broker power cycle, ``n`` hours before now, requested on its own boot."""
    return {
        "action": "power-cycle",
        "boot_id": boot or f"boot-{n}",
        "at_epoch": NOW - n * 3600,
        "fault_signature": sig,
    }


@pytest.fixture
def fault(broker, monkeypatch):  # noqa: F811
    """The broker with its ledger in the scratch health dir, the host on its own new boot, and the live fault
    signature the test sets with ``fault.live``."""
    d = broker.root
    monkeypatch.setattr(recovery_base, "health_dir", lambda: d)
    monkeypatch.setattr(srv.recovery_mechanism, "_current_boot_id", lambda: "boot-now")
    monkeypatch.setattr(srv.recovery_mechanism, "power_cycle_retry", None)
    broker.live = SIG
    broker.path = d / hf.RECORD_FILE

    async def read():
        return broker.live

    monkeypatch.setattr(srv, "_fault_signature_now", read)

    def ledger(*rows):
        (d / recovery_base.AUTO_RECOVERY_LEDGER).write_text("".join(json.dumps(r) + "\n" for r in rows))

    broker.ledger = ledger
    return broker


def _log():
    lines = []
    return lines, lines.append


def _reason():
    return PowerCycleReason("hold deadline: the full check still fails", trigger="hold_deadline", fault_class="unknown")


@pytest.fixture
def fires(monkeypatch):
    """The power-cycle fire path, recording each request that reaches it."""
    sent = []

    async def fire(action, **kw):
        sent.append(action)
        return True

    monkeypatch.setattr(srv.recovery_mechanism, "_fire_recovery_escalation", fire)
    monkeypatch.setattr(srv, "_power_cycle_context", lambda: ("unknown", {}, ""))
    return sent


# ---- the pure rule --------------------------------------------------------------------------------


def test_the_signature_is_the_class_and_the_sorted_chip_set():
    assert hf.signature("B1", [7, "3", 3]) == "B1:3,7"
    assert hf.chips_of("B1:3,7") == {3, 7} and hf.chips_of("D:") == frozenset()


@pytest.mark.parametrize(
    "sigs, live, opens",
    [
        ([SIG] * 3, SIG, True),
        ([SIG] * 4, SIG, True),
        ([SIG] * 2, SIG, False),
        ([SIG, SIG, OTHER], OTHER, False),
        ([OTHER, SIG, SIG], SIG, False),
        ([SIG] * 3, OTHER, False),
        ([SIG, SIG, None], SIG, False),
    ],
)
def test_it_opens_only_on_three_in_a_row_with_the_live_signature_unchanged(sigs, live, opens):
    cycles = [{"fault_signature": s, "at_epoch": i} for i, s in enumerate(sigs)]
    got = hf.open_decision(cycles, live)
    assert (got is not None) is opens
    if opens:
        assert got["signature"] == SIG and got["cycles"] == len(sigs) and got["first_at"] == 0


def test_the_count_is_three():
    assert hf.HARDWARE_FAULT_CYCLES == 3


# ---- the ledger carries the signature -------------------------------------------------------------


async def test_a_power_cycle_record_carries_the_fault_it_was_requested_for(fault, monkeypatch):
    rm = srv.recovery_mechanism

    async def sign():
        return SIG

    monkeypatch.setattr(rm, "fault_signature", sign)
    monkeypatch.setattr(rm, "cpld_dump_before_recovery", lambda ev, log: _done())
    monkeypatch.setattr(rm, "power_cycle_journal", None)
    await rm._fire_recovery_escalation(
        "power-cycle",
        row_owner="x",
        label="auto BMC power cycle",
        detail="d",
        fire=lambda: True,
        log=lambda m: None,
        reason=_reason(),
    )
    rows = rm.read_auto_recovery_ledger()
    assert [r["fault_signature"] for r in rows if r["action"] == "power-cycle"] == [SIG]


async def _done():
    return None


# ---- the rule at the power-cycle decision ----------------------------------------------------------


async def test_three_failed_cycles_with_one_signature_stop_the_fourth_and_show_a_hardware_fault(fault, fires):
    fault.ledger(_row(12), _row(8), _row(4))
    lines, log = _log()
    assert await srv._auto_power_cycle_host(log, _reason()) is False
    assert fires == []
    rec = hf.read_open(fault.path)
    assert rec["signature"] == SIG and rec["cycles"] == 3 and rec["first_at"] == NOW - 12 * 3600
    assert any(m.startswith("HARDWARE FAULT:") and SIG in m for m in lines)
    assert "hardware_fault_open" in [k for k, _ in fault.events]
    # the record is what /health and `status` read
    line = cli.hardware_fault_line({"signature": SIG, "cycles": 3, "since": "2026-12-15T09:00:00"})
    assert "hardware_fault" in line and SIG in line and "3 power cycles" in line and "2026-12-15T09:00:00" in line


async def test_two_failed_cycles_still_get_the_third_request(fault, fires):
    fault.ledger(_row(8), _row(4))
    assert await srv._auto_power_cycle_host(_log()[1], _reason()) is True
    assert fires == ["power-cycle"] and hf.read_open(fault.path) is None


async def test_a_different_signature_after_the_third_cycle_gets_normal_recovery(fault, fires):
    fault.ledger(_row(12), _row(8), _row(4))
    fault.live = OTHER
    assert await srv._auto_power_cycle_host(_log()[1], _reason()) is True
    assert fires == ["power-cycle"] and hf.read_open(fault.path) is None


async def test_no_count_before_the_host_has_booted_after_the_last_cycle(fault, fires, monkeypatch):
    """The live read taken before the boot says nothing about whether that cycle healed."""
    fault.ledger(_row(12), _row(8), _row(4, boot="boot-now"))
    assert await srv._hardware_fault_blocks(_log()[1], context="x") is False
    assert hf.read_open(fault.path) is None


async def test_a_cycle_a_passing_check_followed_does_not_count(fault, fires):
    fault.ledger(_row(12), _row(8), _row(4))
    (fault.root / recovery_base.AUTO_RECOVERY_VERIFIED).write_text(
        json.dumps({"boot_id": "boot-5", "at_epoch": NOW - 6 * 3600})
    )
    assert await srv._auto_power_cycle_host(_log()[1], _reason()) is True and fires == ["power-cycle"]


async def test_an_unsigned_record_never_counts(fault, fires):
    fault.ledger(_row(12, sig=None), _row(8, sig=None), _row(4, sig=None))
    assert await srv._auto_power_cycle_host(_log()[1], _reason()) is True


async def test_the_open_record_blocks_every_decision_for_its_signature(fault, fires):
    fault.ledger(_row(12), _row(8), _row(4))
    for _ in range(3):
        assert await srv._auto_power_cycle_host(_log()[1], _reason()) is False
    assert fires == []
    assert await srv._hold_blocks(_log()[1], context="escalate(gate)") is True  # the dep every galaxy rung asks


async def test_the_same_chips_under_another_family_are_not_held_and_the_record_stays(fault, fires):
    fault.ledger(_row(12), _row(8), _row(4))
    await srv._auto_power_cycle_host(_log()[1], _reason())
    fault.live = "D:5"  # chip 5 is on the bus now but not ready: another fault
    assert await srv._auto_power_cycle_host(_log()[1], _reason()) is True and fires == ["power-cycle"]
    assert hf.read_open(fault.path) is not None


async def test_a_chip_read_that_fails_keeps_the_record_and_the_hold(fault, fires):
    fault.ledger(_row(12), _row(8), _row(4))
    await srv._auto_power_cycle_host(_log()[1], _reason())
    fault.live = None
    assert await srv._auto_power_cycle_host(_log()[1], _reason()) is False and fires == []
    assert hf.read_open(fault.path) is not None


async def test_a_reset_that_owns_the_chips_opens_nothing_and_closes_nothing(fault, fires, monkeypatch):
    monkeypatch.setattr(srv.recovery_mechanism, "scope_active", lambda: "tt-reset.scope")
    fault.ledger(_row(12), _row(8), _row(4))
    assert await srv._hardware_fault_blocks(_log()[1], context="x") is False and hf.read_open(fault.path) is None
    hf.write_open(fault.path, {"signature": SIG, "cycles": 3, "first_at": 1, "last_at": 2}, since=1.0)
    fault.live = "D:"  # every chip reads back mid-reset: no verdict
    assert await srv._hardware_fault_blocks(_log()[1], context="x") is True
    assert hf.read_open(fault.path) is not None


# ---- closing ---------------------------------------------------------------------------------------


async def test_a_passing_full_check_closes_the_record(fault, fires):
    fault.ledger(_row(12), _row(8), _row(4))
    await srv._auto_power_cycle_host(_log()[1], _reason())
    assert hf.read_open(fault.path) is not None
    srv.recovery_mechanism.note_mesh_verified()
    assert hf.read_open(fault.path) is None
    assert await srv._hardware_fault_blocks(_log()[1], context="x") is False


async def test_a_different_chip_set_closes_the_record_and_the_next_cycle_is_normal(fault, fires):
    fault.ledger(_row(12), _row(8), _row(4))
    await srv._auto_power_cycle_host(_log()[1], _reason())
    fault.live = "B1:5,9"  # a repair, or another chip
    lines, log = _log()
    assert await srv._auto_power_cycle_host(log, _reason()) is True
    assert fires == ["power-cycle"] and hf.read_open(fault.path) is None
    assert any("hardware fault closed" in m for m in lines)
    assert "hardware_fault_closed" in [k for k, _ in fault.events]
    # the three old cycles no longer count toward a new fault
    fault.live = SIG
    assert await srv._hardware_fault_blocks(_log()[1], context="x") is False


async def test_another_fault_on_the_same_chips_opens_its_own_record_after_three_cycles(fault, fires):
    hf.write_open(fault.path, {"signature": OLDER, "cycles": 3, "first_at": 1, "last_at": 2}, since=1.0)
    fault.ledger(_row(12, sig=OLDER), _row(8), _row(4))  # two cycles for the new fault (B1:5): normal recovery
    assert await srv._hardware_fault_blocks(_log()[1], context="x") is False
    assert hf.read_open(fault.path)["signature"] == OLDER
    fault.ledger(_row(12), _row(8), _row(4))  # three: it is held in the old record's place
    assert await srv._hardware_fault_blocks(_log()[1], context="x") is True
    assert hf.read_open(fault.path)["signature"] == SIG


async def test_a_broker_start_on_a_booting_host_keeps_the_record_open_and_a_settled_different_chip_set_closes_it(
    fault, mesh, monkeypatch, fires  # noqa: F811
):
    mesh["eth"] = ADVANCING
    mesh["fabric_bad"] = True
    fault.ledger(_row(12), _row(8), _row(4))
    hf.write_open(fault.path, {"signature": SIG, "cycles": 3, "first_at": 1, "last_at": 2}, since=1.0)
    monkeypatch.setattr(srv, "_startup_tasks_done", False)
    monkeypatch.setattr(srv, "should_privsep", lambda: False)
    fault.live = "B1:5,7"  # the host is still booting: chip 7 is not ready yet, so the chip set reads different
    await srv.run_startup_tasks()
    assert hf.read_open(fault.path)["signature"] == SIG
    assert await srv._auto_power_cycle_host(_log()[1], _reason()) is False and fires == []
    fault.live = "D:"  # settled: every chip is back on the bus after a repair
    await srv._device_health_gate(None, phase="startup", run_fabric=True, force_fabric=True)
    assert hf.read_open(fault.path) is None
    assert mesh["fabric"] and srv.fsm.state is not ServerState.HEALTHY


async def test_the_operator_clear_re_arms_recovery_and_never_lifts_the_hold(fault, fires, monkeypatch, capsys):
    fault.ledger(_row(12), _row(8), _row(4))
    await srv._auto_power_cycle_host(_log()[1], _reason())
    held_state = (srv.fsm.state, srv.device_held_since if hasattr(srv, "device_held_since") else None)
    monkeypatch.setattr("tt_device_mcp.health.evidence.health_dir", lambda: fault.root)
    monkeypatch.setattr(cli.os, "geteuid", lambda: 0)
    assert cli.cmd_clear_fault(SimpleNamespace()) == 0
    assert "Cleared the hardware fault" in capsys.readouterr().out
    assert hf.read_open(fault.path) is None
    assert (srv.fsm.state, srv.device_held_since if hasattr(srv, "device_held_since") else None) == held_state
    # recovery is re-armed: the same fault gets its normal cycle, and the count starts again
    assert await srv._auto_power_cycle_host(_log()[1], _reason()) is True and fires == ["power-cycle"]
    assert cli.cmd_clear_fault(SimpleNamespace()) == 0
    assert "No hardware fault is open" in capsys.readouterr().out


def test_the_clear_command_fails_where_the_record_cannot_be_written(fault, monkeypatch, capsys):
    hf.write_open(fault.path, {"signature": SIG, "cycles": 3, "first_at": 1, "last_at": 2}, since=1.0)
    monkeypatch.setattr("tt_device_mcp.health.evidence.health_dir", lambda: fault.root)
    monkeypatch.setattr(cli.os, "geteuid", lambda: 0)
    monkeypatch.setattr(hf, "write_cleared", lambda path, now: False)
    assert cli.cmd_clear_fault(SimpleNamespace()) == 1
    assert hf.read_open(fault.path) is not None


def test_the_clear_command_refuses_a_caller_that_is_not_root(fault, monkeypatch, capsys):
    hf.write_open(fault.path, {"signature": SIG, "cycles": 3, "first_at": 1, "last_at": 2}, since=1.0)
    monkeypatch.setattr("tt_device_mcp.health.evidence.health_dir", lambda: fault.root)
    monkeypatch.setattr(cli.os, "geteuid", lambda: 1000)
    assert cli.cmd_clear_fault(SimpleNamespace()) == 1
    assert "sudo" in capsys.readouterr().out and hf.read_open(fault.path) is not None


def test_the_record_survives_a_broker_restart_and_a_host_boot(fault, monkeypatch):
    hf.write_open(fault.path, {"signature": SIG, "cycles": 3, "first_at": 1, "last_at": 2}, since=1.0)
    fault.ledger()  # nothing in the ledger: the record alone holds
    monkeypatch.setattr(srv.recovery_mechanism, "_current_boot_id", lambda: "a-newer-boot")
    import asyncio

    assert asyncio.run(srv._hardware_fault_blocks(_log()[1], context="startup")) is True
    assert hf.read_open(fault.path)["signature"] == SIG


# ---- the 10-minute ladder and the hold --------------------------------------------------------------


async def test_the_ten_minute_ladder_is_skipped_only_for_the_open_signature(fault, monkeypatch):
    fault.ledger(_row(12), _row(8), _row(4))
    entered = []

    class Stop(Exception):
        pass

    def op(name):
        entered.append(name)
        raise Stop

    monkeypatch.setattr(srv, "_forced_run_route", lambda kind, age: SimpleNamespace(action="run"))
    monkeypatch.setattr(srv, "device_hold_tenant_deferred", False)
    monkeypatch.setattr(srv, "device_hold_escalation_kind", "forced")
    monkeypatch.setattr(srv, "_hold_bound_sec", lambda: 600.0)
    monkeypatch.setattr(srv, "_hold_age_now", lambda: 700.0)
    monkeypatch.setattr(srv, "_device_op", op)
    await srv._force_escalate_stuck_hold()
    assert entered == [] and hf.read_open(fault.path) is not None
    fault.live = OTHER  # a different fault: its ladder runs
    with pytest.raises(Stop):
        await srv._force_escalate_stuck_hold()
    assert entered == ["hold-deadline-escalate"]


async def test_the_gate_resets_nothing_and_the_device_stays_held_under_an_open_fault(
    fault, mesh, armed_power_cycle  # noqa: F811
):
    mesh["eth"] = ADVANCING
    mesh["fabric_bad"] = True
    mesh["reset_heals"] = False
    fault.ledger(*[_row(h, sig="D:") for h in (12, 8, 4)])
    fault.live = "D:"
    await srv._device_health_gate(None, phase="startup", run_fabric=True, force_fabric=True)
    assert mesh["resets"] == [] and armed_power_cycle == []
    assert srv.fsm.state is not ServerState.HEALTHY, "no hold lifts without a passing full check"
    assert hf.read_open(fault.path)["signature"] == "D:"


# ---- what /health and status show -------------------------------------------------------------------


# ``held`` comes last in these: its heartbeats must win over the broker fixture's.
def test_health_shows_the_hold_class_the_signature_cycles_and_since_time(fault, held):  # noqa: F811
    held["off"] = {5}
    hf.write_open(fault.path, {"signature": SIG, "cycles": 3, "first_at": 1, "last_at": 2}, since=START)
    p = srv._health_payload(now=datetime.fromtimestamp(T0))
    assert p["hold_class"] == "hardware_fault"
    assert p["hardware_fault"] == {
        "signature": SIG,
        "cycles": 3,
        "first_at": datetime.fromtimestamp(1).isoformat(timespec="seconds"),
        "since": datetime.fromtimestamp(START).isoformat(timespec="seconds"),
    }
    assert p["next_rung"] is None and p["next_rung_at"] is None, "nothing is armed for it"
    assert p["hold_bound"]["next_step"] == "hardware_fault", "the bound names no ladder or cycle"
    assert "hardware_fault" in srv.hold_report.HOLD_CLASSES


def test_health_shows_no_hardware_fault_for_another_fault_on_the_box(fault, held):  # noqa: F811
    held["off"] = {6}
    hf.write_open(fault.path, {"signature": SIG, "cycles": 3, "first_at": 1, "last_at": 2}, since=START)
    p = srv._health_payload(now=datetime.fromtimestamp(T0))
    assert p["hardware_fault"] is None and p["hold_class"] != "hardware_fault"


def test_health_shows_no_hardware_fault_when_none_is_open(fault, held):  # noqa: F811
    p = srv._health_payload(now=datetime.fromtimestamp(T0))
    assert p["hardware_fault"] is None and p["hold_class"] != "hardware_fault"


def test_the_status_overview_names_the_hardware_fault_only_when_one_is_open():
    assert cli.hardware_fault_line(None) == "" and cli.hardware_fault_line({}) == ""
    lines = cli.overview_lines([], [], [], fault={"signature": SIG, "cycles": 3, "since": "s"})
    assert lines[-1].startswith("Hold class: hardware_fault") and SIG in lines[-1]
    assert cli.overview_lines([], [], []) == cli.overview_lines([], [], [], fault=None)
