# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""An operator's wrapper that exits 78 reports a missing cable: a hardware verdict, held as a known fabric
fault and paged once, never a 77 the broker resets and climbs the ladder for (03 I47).
No device is opened: the wrapper and the alert hook are stand-ins."""

import pytest

from tt_device_mcp import server as srv
from tt_device_mcp.constants import FABRIC_CHECK_CANNOT_CHECK_RC, FABRIC_CHECK_HARDWARE_FAULT_RC
from tt_device_mcp.health import monitor as monitor_mod
from tt_device_mcp.health.monitor import HealthMonitor
from tt_device_mcp.health.monitors import fabric

_LINE = "fabric-check: HARDWARE FAULT: 1 port/cable connection(s) of d missing and none extra"


@pytest.fixture
def cable(monkeypatch, health_deps, tmp_path):
    """A HealthMonitor running an operator's wrapper that answers ``state['run']``."""
    m = HealthMonitor(health_deps)
    state = {
        "run": (FABRIC_CHECK_HARDWARE_FAULT_RC, f"  what():  Connection mismatch detected.\n{_LINE}\n"),
        "events": [],
    }

    async def check(argv, env, **kw):
        return state["run"]

    monkeypatch.setattr(m, "_fabric_check_cmd", lambda: "/opt/fabric-check.sh")
    monkeypatch.setattr(m, "_begin_action_row", lambda *a, **k: None)
    monkeypatch.setattr(m, "_write_action_log", lambda *a, **k: state.setdefault("status", a[3]))
    monkeypatch.setattr(fabric, "build_command", lambda: (["/bin/bash", "-c", "x"], {}))
    monkeypatch.setattr(fabric, "check", check)
    monkeypatch.setattr(monitor_mod, "health_dir", lambda: tmp_path)
    monkeypatch.setattr(monitor_mod, "_asic_bus_map", lambda: {"a": 0xC1})
    monkeypatch.setattr(monitor_mod, "_save_asic_bus_map", lambda: None)
    monkeypatch.setattr(monitor_mod, "capture_incident", lambda *a, **k: None)
    monkeypatch.setattr(monitor_mod, "health_event", lambda ev, **f: state["events"].append((ev, f)))
    return m, state


@pytest.mark.asyncio
async def test_a_missing_cable_is_a_hardware_verdict_held_and_paged_once(cable):
    m, state = cable
    ok, detail = await m._verify_fabric_health_body(60)
    assert ok is None
    assert detail.startswith("fabric HARDWARE FAULT")
    assert _LINE.split(": ", 1)[1] in detail
    assert m.known_fabric_fault().startswith(f"{fabric.CABLE_FAULT}")
    assert state["status"] == "hardware_fault"
    assert [ev for ev, _ in state["events"]] == ["fabric_known_fault"]
    assert state["events"][0][1]["cause"] == "missing_cable"
    # A re-run while the same fault is open: no second page and no second event.
    await m._verify_fabric_health_body(60)
    assert len(state["events"]) == 1


@pytest.mark.asyncio
async def test_a_missing_cable_paged_once_even_after_its_hold_expires(cable, monkeypatch):
    m, state = cable
    await m._verify_fabric_health_body(60)
    monkeypatch.setattr(m, "_fabric_known_fault_at", m._fabric_known_fault_at - 10**6)
    assert m.known_fabric_fault() == ""
    await m._verify_fabric_health_body(60)
    assert m.known_fabric_fault().startswith(fabric.CABLE_FAULT)


@pytest.mark.asyncio
async def test_a_healthy_pass_ends_the_missing_cable_fault(cable):
    m, state = cable
    await m._verify_fabric_health_body(60)
    state["run"] = (0, "all links ok\n")
    ok, _ = await m._verify_fabric_health_body(60)
    assert ok is True
    assert m.known_fabric_fault() == ""


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rc,known",
    [(FABRIC_CHECK_HARDWARE_FAULT_RC, True), (FABRIC_CHECK_CANNOT_CHECK_RC, False)],
)
async def test_an_override_wrapper_exit_78_is_the_hardware_verdict(cable, rc, known):
    """An operator's wrapper reports by exit code only: 78 is the hardware verdict, 77 stays a skip,
    and neither is the measured-bad verdict that resets."""
    m, state = cable
    state["run"] = (rc, f"  what():  Connection mismatch detected.\n{_LINE}\n")
    ok, detail = await m._verify_fabric_health_body(60)
    assert ok is None
    assert bool(m.known_fabric_fault()) is known
    if known:
        assert detail.startswith("fabric HARDWARE FAULT") and _LINE.split(": ", 1)[1] in detail


@pytest.mark.asyncio
async def test_the_broker_holds_a_missing_cable_outside_the_77_bound_without_a_reset(cable, monkeypatch):
    """The verdict reaches the hold logic: past the 77 bound no fallback release or ladder climb, and
    the deadline escalation holds a fabric-unverified hold without a reset (03 I40, 04 I30)."""
    m, _ = cable
    await m._verify_fabric_health_body(60)
    monkeypatch.setattr(srv, "health_monitor", m)
    monkeypatch.setattr(srv, "device_fault_reported", "")
    srv.fsm.on_fault(srv.FABRIC_RELIFT_WHY, detail="gate: fabric unverified", dirty=False)
    assert srv._known_fabric_fault_hold() is True
    assert srv._fabric_no_reset_hold() == "known fabric fault"
