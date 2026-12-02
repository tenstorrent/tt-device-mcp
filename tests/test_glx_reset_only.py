# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Spec 04 I118: ``TT_DEVICE_MCP_RECOVERY_LIMIT=glx_reset`` limits a galaxy broker's automatic recovery to
``tt-smi -glx_reset``. Each excluded rung stays off (the per-chip reset, the per-chip bridge reset, the host power
cycle), every reset that still runs is judged by the full check with fabric before a hold lifts, and a host that does
not set the limit behaves as before."""

import pytest

from tests.conftest import patch_health_event
from tests.test_device_safety import _arm_offbus_stuck_hold, _arm_stuck_hold, _rung
from tests.test_dispatch_failure_reset import _gate, mesh  # noqa: F401 - the fixture is used by name
from tt_device_mcp import privileges
from tt_device_mcp import server as srv
from tt_device_mcp.fsm import ServerState
from tt_device_mcp.health.recovery import (
    BLOCKED,
    STAGE_BRIDGE_RESET,
    STAGE_POWER_CYCLE,
    STAGE_SMI_RESET,
    _declared_reset_mode,
    select_recovery,
)
from tt_device_mcp.health.recovery import offbus_power_cycle as opc
from tt_device_mcp.health.recovery.galaxy import GalaxyRecovery
from tt_device_mcp.health.recovery.per_target import PerTargetRecovery
from tt_device_mcp.health.recovery.stages import bridge_reset

LIMIT = privileges.RECOVERY_LIMIT_ENV


@pytest.fixture
def limited(monkeypatch):
    """The limit set, and every probe that would otherwise allow the excluded rungs reading true."""
    monkeypatch.setenv(LIMIT, "glx_reset")
    monkeypatch.setenv("TT_DEVICE_MCP_AUTO_POWER_CYCLE", "1")
    monkeypatch.setenv("TT_DEVICE_MCP_POWER_CYCLE_CMD", "/usr/local/sbin/host-power-cycle --now")
    monkeypatch.setenv("TT_DEVICE_MCP_GONE_CHIP_BRIDGE_RESET", "1")
    monkeypatch.setattr(privileges, "is_root", lambda: True)
    monkeypatch.setattr(privileges, "can_ipmi", lambda: True)


@pytest.mark.parametrize(
    "value,expected",
    [("glx_reset", True), (" GLX_RESET ", True), ("", False), ("glx", False), ("1", False), ("none", False)],
)
def test_only_the_one_known_value_sets_the_limit(monkeypatch, value, expected):
    monkeypatch.setenv(LIMIT, value)
    assert privileges.glx_reset_only() is expected


def test_the_limit_removes_the_host_rung_and_the_bridge_write_whatever_the_probes_say(monkeypatch, limited):
    assert privileges.can_setpci() is False
    assert privileges.can_power_cycle() is False
    assert opc.power_cycle_argv() is None, "the command setting is ignored"
    assert srv._auto_power_cycle_enabled() is False, "AUTO_POWER_CYCLE=1 is ignored"
    assert bridge_reset.gone_chip_bridge_reset_enabled() is False, "the gone-chip opt-in is ignored"


def test_without_the_limit_the_host_rung_reads_as_before(monkeypatch, limited):
    monkeypatch.delenv(LIMIT)
    assert opc.power_cycle_argv() == ["/usr/local/sbin/host-power-cycle", "--now"]
    assert privileges.can_power_cycle() is True
    assert bridge_reset.gone_chip_bridge_reset_enabled() is True


@pytest.mark.parametrize("platform_mode", ["", "galaxy", "per-target", "loudbox", "bogus"])
def test_the_platform_is_the_galaxy_one_whatever_is_declared(monkeypatch, health_deps, platform_mode):
    """The per-target ladder resets chip by chip with ``tt-smi -r``: it is never selected under the limit."""
    monkeypatch.setenv(LIMIT, "glx_reset")
    monkeypatch.setenv("TT_DEVICE_MCP_RESET_MODE", platform_mode)
    skipped = []
    health_deps.journal_skip_once = lambda key, detail: skipped.append(key)
    assert _declared_reset_mode(health_deps.journal_skip_once) == "galaxy"
    assert isinstance(select_recovery(None, srv.recovery_mechanism, health_deps), GalaxyRecovery)
    assert ("reset_mode_glx_reset_only" in skipped) is (platform_mode not in ("", "galaxy"))


def test_without_the_limit_a_loudbox_still_resets_per_target(monkeypatch, health_deps):
    monkeypatch.delenv(LIMIT, raising=False)
    monkeypatch.setenv("TT_DEVICE_MCP_RESET_MODE", "loudbox")
    assert isinstance(select_recovery(None, srv.recovery_mechanism, health_deps), PerTargetRecovery)


def test_a_bridge_reset_candidate_is_never_routed_to_the_bridge_rung(monkeypatch, health_deps, limited):
    monkeypatch.setenv("TT_DEVICE_MCP_AUTO_POWER_CYCLE", "0")
    assert _rung(monkeypatch, health_deps, off_bus=3, sbr_candidates=3, was_failing=True) != STAGE_BRIDGE_RESET
    monkeypatch.delenv(LIMIT)
    assert _rung(monkeypatch, health_deps, off_bus=3, sbr_candidates=3, was_failing=True) == STAGE_BRIDGE_RESET


@pytest.mark.parametrize("off_bus", [8, 16, 32])
def test_a_reset_that_did_not_recover_never_climbs_to_the_power_cycle(monkeypatch, health_deps, limited, off_bus):
    """Armed and with a command set, a failed ``-glx_reset`` holds: the rung above it is not there."""
    d = _rung(
        monkeypatch, health_deps, off_bus=off_bus, was_failing=True, reset_recovered=False, off_bus_before=off_bus
    )
    assert d == BLOCKED
    assert d != STAGE_POWER_CYCLE


def test_the_same_evidence_climbs_to_the_power_cycle_without_the_limit(monkeypatch, health_deps, limited):
    monkeypatch.delenv(LIMIT)
    d = _rung(monkeypatch, health_deps, off_bus=16, was_failing=True, reset_recovered=False, off_bus_before=16)
    assert d == STAGE_POWER_CYCLE


def test_the_mesh_reset_is_still_the_rung_for_a_present_mesh_wedge(monkeypatch, health_deps, limited):
    assert _rung(monkeypatch, health_deps, off_bus=16) == STAGE_SMI_RESET
    assert _rung(monkeypatch, health_deps, off_bus=0, frozen_chips=32) == STAGE_SMI_RESET


@pytest.mark.asyncio
async def test_the_bridge_rung_and_the_dead_link_removal_do_nothing(monkeypatch, clear_job_state, limited):
    counters = _arm_offbus_stuck_hold(monkeypatch, off_bus=1, isolated={"8"})
    events = []
    patch_health_event(monkeypatch, lambda kind, **f: events.append(kind))
    g = srv.galaxy_recovery
    assert await g._sbr(lambda m: None) is False
    assert counters["sbr"] == 0, "no bridge write"
    assert await g._isolate_dead_link_chips({"3": 0}, lambda m: None, "test") == []
    assert g._sbr_owed("hold", {"3"}) == []
    assert {"sbr_skipped_glx_reset_only", "below_floor_linkdown_isolated", "sbr_owed_skipped_glx_reset_only"} <= set(
        events
    ), "each skipped step is journalled"


@pytest.mark.asyncio
async def test_an_isolated_chip_takes_the_mesh_reset_and_not_the_bridge_reset(monkeypatch, clear_job_state, limited):
    """The unlimited ladder resets an isolated chip through its bridge first; under the limit the mesh reset runs."""
    counters = _arm_offbus_stuck_hold(monkeypatch, off_bus=16, isolated={"8"})
    ran = await srv.galaxy_recovery._escalate_offbus_stuck_hold(["0", "1"], 32, lambda m: None)
    assert ran is True
    assert counters["sbr"] == 0 and counters["resets"] == 1
    assert counters["power_cycles"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("off_bus", [8, 16])
async def test_a_failed_mesh_reset_keeps_the_hold_and_requests_no_power_cycle(
    monkeypatch, clear_job_state, limited, off_bus
):
    counters = _arm_offbus_stuck_hold(monkeypatch, off_bus=off_bus, isolated=set(), reset_result=False)
    await srv.galaxy_recovery._escalate_offbus_stuck_hold(["0", "1"], 32, lambda m: None)
    assert counters["resets"] == 1 and counters["sbr"] == 0
    assert counters["power_cycles"] == 0, "the host rung is not there under the limit"
    assert counters["fault_cleared"] == 0 and counters["dirty_cleared"] == 0, "nothing lifted"


@pytest.mark.asyncio
async def test_a_stuck_present_mesh_hold_stays_held_when_its_reset_does_not_verify(
    monkeypatch, clear_job_state, limited
):
    counters = _arm_stuck_hold(monkeypatch, reset_result=False)
    ran = await srv.galaxy_recovery._escalate_stuck_hold(["0", "1"], 32, lambda m: None)
    assert ran is True and counters["resets"] == 1, "the one mesh reset ran"
    assert counters["power_cycles"] == 0
    assert counters["fault_cleared"] == 0 and counters["dirty_cleared"] == 0


@pytest.mark.asyncio
async def test_a_reset_that_runs_is_judged_by_the_full_check_with_fabric_before_the_lift(mesh, limited):  # noqa: F811
    """The gate resets the mesh with ``tt-smi -glx_reset``; the device is released only because the check after it,
    the fabric pass included, passed."""
    await _gate()
    assert mesh["resets"] == [["tt-smi", "-glx_reset"]]
    assert mesh["verifies"][-1] is True, "the post-reset check ran the fabric pass"
    assert srv.fsm.state is ServerState.HEALTHY


@pytest.mark.asyncio
async def test_a_failed_post_reset_check_keeps_the_hold(mesh, limited, monkeypatch):  # noqa: F811
    fired = []
    monkeypatch.setattr(srv, "_fire_power_cycle", lambda *_: fired.append("power-cycle"))
    mesh["reset_heals"] = False
    srv.recovery_mechanism.last_reset_failed = True
    await _gate()
    assert mesh["verifies"][-1] is True, "the post-reset check ran the fabric pass"
    assert srv.fsm.state is ServerState.RECOVERING, "a failed check never releases"
    assert fired == [], "no power cycle"
    assert mesh["resets"] and all(
        argv == ["tt-smi", "-glx_reset"] for argv in mesh["resets"]
    ), "every reset the ladder ran was the mesh reset, never a per-chip one"


@pytest.mark.parametrize("override", ["tt-smi -r 0,1", "tt-smi -r", "/opt/bin/wrapper --chips 0"])
def test_a_reset_args_override_that_is_not_the_mesh_reset_is_ignored(monkeypatch, health_deps, limited, override):
    """``RESET_ARGS`` could name a per-chip ``tt-smi -r``: under the limit only a ``-glx_reset`` command stands."""
    monkeypatch.setenv("TT_DEVICE_MCP_RESET_ARGS", override)
    skipped = []
    health_deps.journal_skip_once = lambda key, detail: skipped.append(key)
    plat = select_recovery(None, srv.recovery_mechanism, health_deps)
    assert plat.reset_argv(["0", "1"]) == ["tt-smi", "-glx_reset"]
    assert plat.reset_argv(["0", "1"]) == ["tt-smi", "-glx_reset"]
    assert "reset_args_glx_reset_only" in skipped, "the ignored override is journalled"
    monkeypatch.delenv(LIMIT)
    assert plat.reset_argv(["0", "1"]) == override.split(), "without the limit the override still wins"


def test_a_mesh_reset_args_override_still_stands_under_the_limit(monkeypatch, health_deps, limited):
    monkeypatch.setenv("TT_DEVICE_MCP_RESET_ARGS", "sudo tt-smi -glx_reset")
    plat = select_recovery(None, srv.recovery_mechanism, health_deps)
    assert plat.reset_argv(["0"]) == ["sudo", "tt-smi", "-glx_reset"]
