# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Shared Galaxy gate fixture (``mesh``) for the reset-ladder tests, plus the honest-floor-message check
(spec 03 I55)."""

import pytest

from tests.conftest import fsm_dirty, patch_health_event
from tt_device_mcp import server as srv
from tt_device_mcp.device_holders import HolderScan
from tt_device_mcp.health.recovery import pcie_guard

CHIPS = 32
FAILED_LINE = "fabric-open: FAILED: Timed out while waiting for active ethernet core 27-25"
# The built-in open tool's output on a failed open.
FABRIC_OUT = f"{FAILED_LINE}\n"


class _Logger:
    def __init__(self):
        self.said = []

    def info(self, msg):
        self.said.append(("info", msg))

    def warning(self, msg):
        self.said.append(("warning", msg))

    def error(self, msg):
        self.said.append(("error", msg))

    def text(self) -> str:
        return "\n".join(m for _, m in self.said)


@pytest.fixture
def mesh(monkeypatch, tmp_path, clear_job_state, galaxy_trays):
    """A 32-chip Galaxy, every chip on the bus, whose fabric open fails. ``bad`` keeps the
    open failing; the reset records its argv and the verify records whether it ran the fabric pass."""
    st = {"bad": True, "resets": [], "verifies": [], "events": [], "alerts": []}
    for i in range(CHIPS):
        (tmp_path / str(i)).write_text("")
    monkeypatch.setattr(srv, "TT_DEV_DIR", str(tmp_path))
    monkeypatch.setattr(srv, "enumerate_device_holders", lambda: HolderScan(holders=[], complete=True))
    srv.device_op_lock = None
    monkeypatch.setenv("TT_DEVICE_MCP_DEVICE_OP_LOCK", "/proc/nonexistent/nope")
    monkeypatch.setenv("TT_DEVICE_MCP_RESET_MODE", "galaxy")
    g = srv.galaxy_recovery
    monkeypatch.setattr(srv.health_monitor, "expected", lambda present: CHIPS)
    monkeypatch.setattr(srv.health_monitor, "last_fabric_output", "")
    monkeypatch.setattr(srv.health_monitor, "last_fabric_ok", None)
    monkeypatch.setattr(srv, "read_heartbeats", lambda: {str(i): 100 + i for i in range(CHIPS)})
    monkeypatch.setattr(srv.recovery_mechanism, "scope_active", lambda: None)
    monkeypatch.setattr(srv.recovery_mechanism, "auto_recovery_allowed", lambda action, *, tenant_active: (True, "ok"))
    monkeypatch.setattr(srv.recovery_mechanism, "last_reset_failed", False)
    monkeypatch.setattr(srv.recovery_mechanism, "last_reset_monotonic", srv.time.monotonic() - 100_000.0)
    monkeypatch.setattr(pcie_guard, "chips_off_bus", lambda expected: 0)
    monkeypatch.setattr(pcie_guard, "host_reset_gate", lambda off_bus: (True, ""))
    monkeypatch.setattr(pcie_guard, "mask_for_mesh_reset", lambda log: None)

    async def verify(expected, log, run_fabric=True, **_):
        st["verifies"].append(run_fabric)
        if st["bad"]:
            srv.health_monitor.last_fabric_output = FABRIC_OUT
            srv.health_monitor.last_fabric_ok = False
            return False, {
                "snapshot": {"ok": True, "detail": "32/32"},
                "fabric": {"ok": False, "detail": FAILED_LINE},
            }
        srv.health_monitor.last_fabric_output = "all links healthy; dispatch OK"
        srv.health_monitor.last_fabric_ok = True
        return True, {"snapshot": {"ok": True, "detail": "32/32"}, "fabric": {"ok": True, "detail": "links healthy"}}

    async def no_scope(log):
        return False

    async def reset(argv, log, *a, **k):
        st["resets"].append(list(argv))
        st["bad"] = not st.get("reset_heals", True)
        return 0, ""

    for r in (g, srv.per_target_recovery):
        monkeypatch.setattr(r, "_verify_device", verify)
    monkeypatch.setattr(g.mechanism, "await_foreign_scope", no_scope)
    monkeypatch.setattr(g.mechanism, "reset_with_quiesce", reset)
    patch_health_event(monkeypatch, lambda name, *a, **k: st["events"].append(name))
    monkeypatch.setattr(srv, "chip_snapshot_event", lambda *a, **k: {})
    monkeypatch.setattr(srv, "capture_incident", lambda *a, **k: None)
    log = _Logger()
    monkeypatch.setattr(srv, "logger", log)
    st["log"] = log
    fsm_dirty(srv, "job failed: Timed out while waiting for active ethernet core 27-25")
    return st


async def _gate():
    await srv._device_health_gate(None, phase="post-job", run_fabric=False)


def test_floor_message_promises_escalation_only_when_armed(monkeypatch):
    monkeypatch.delenv("TT_DEVICE_MCP_FORCE_ESCALATE", raising=False)
    monkeypatch.delenv("TT_DEVICE_MCP_SELFHEAL_RELIFT", raising=False)
    monkeypatch.setattr(srv.recovery_mechanism, "power_cycle_cooldown_state", None)
    monkeypatch.setattr(srv, "isolated_chips", set())
    assert "~10 s" not in srv._hold_escalation_note(off_bus=1), "no early rung for a drop with no isolated chip"
    assert "climbs at the 10-min hold ceiling" in srv._hold_escalation_note(off_bus=1)
    assert "escalates at the 10-min hold ceiling" in srv._hold_escalation_note()
    # Spec 03 I55: the whole-tray power cycle is promised only while it is armed.
    monkeypatch.setattr(srv, "_auto_power_cycle_enabled", lambda: True)
    assert "goes to the power cycle at once" in srv._hold_escalation_note(off_bus=8)
    monkeypatch.setattr(srv, "_auto_power_cycle_enabled", lambda: False)
    note = srv._hold_escalation_note(off_bus=8)
    assert "goes to the power cycle" not in note and "not armed" in note and "climbs at the 10-min" in note
    monkeypatch.setattr(srv, "isolated_chips", {7})
    assert "escalates in ~10 s (chips off the bus; 120 s while a tenant holds the device)" in srv._hold_escalation_note(
        off_bus=1
    )
    # Spec 04 I96: a chip the gate counted off the bus but never isolated arms the same early rung.
    monkeypatch.setattr(srv, "isolated_chips", set())
    monkeypatch.setattr(srv, "_offbus_hold_chips", {8})
    assert "escalates in ~10 s (chips off the bus;" in srv._hold_escalation_note(off_bus=1)
    monkeypatch.setattr(srv, "_offbus_hold_chips", set())
    monkeypatch.setattr(srv, "isolated_chips", {7})
    monkeypatch.setenv("TT_DEVICE_MCP_FORCE_ESCALATE", "0")
    for off_bus in (0, 1):
        note = srv._hold_escalation_note(off_bus)
        assert "~10 s" not in note and "self-heal relift" in note
        assert "the ladder still runs at the 10-min hold bound" in note, "the bound ignores the kill switch"
    monkeypatch.setenv("TT_DEVICE_MCP_SELFHEAL_RELIFT", "0")
    note = srv._hold_escalation_note(1)
    assert "relift" not in note and "NO automatic exit" not in note and "operator must act" not in note
    assert "the ladder still runs at the 10-min hold bound" in note
