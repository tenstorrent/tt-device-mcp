# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Replay of a post-reset sequence seen on a Galaxy: after a reset the eth read measures fewer up links than
the high-water mark (the link-count-drop skip) while the fabric open still passes.

The eth mark must stay at the high-water mark (no rebaseline to the degraded count) whatever the fabric open says.
A failed fabric open after the reset keeps the device held and the next between-jobs gate fails the same way; a
passing one releases it and covers a later link-drop skip.

The real probe pass (HealthMonitor.update), the real eth read and the real fabric check run here;
only their leaf commands (the eth probe, the fabric open tool), the snapshot, host PCI, the reset and the
alert hook are stand-ins. No device is opened."""

import json

import pytest

from tests import test_eth_timeout_retry as etr
from tests.conftest import fsm_dirty
from tests.test_eth_timeout_retry import mesh  # noqa: F401  (fixture)
from tt_device_mcp import server as srv
from tt_device_mcp.fsm import ServerState
from tt_device_mcp.health import monitor as monitor_mod
from tt_device_mcp.health.monitor import ETH_LINK_DROP_SKIP, FABRIC_LINKS_UNSEEN, HealthMonitor
from tt_device_mcp.health.monitors import eth, fabric
from tt_device_mcp.health.post_reset import FABRIC_DEBT

HIGH_WATER = 256
LEFT = 252  # four eth links down: one QSFP_DD port connection's worth


@pytest.fixture
def replay(monkeypatch, tmp_path, mesh):  # noqa: F811
    """``mesh`` from the eth-timeout tests, with the monitor's own eth read and fabric check put back."""
    mon = srv.health_monitor
    hdir = tmp_path / "health"
    hdir.mkdir()
    mesh.update(links=LEFT, lost=False, calls=[], fabric_out=[], mon_events=[])
    (hdir / HealthMonitor.ETH_LINK_BASELINE_FILE).write_text(json.dumps({"links": HIGH_WATER}))
    (hdir / monitor_mod.ASIC_BUS_FILE).write_text('{"a": 1}')
    monkeypatch.setattr(monitor_mod, "health_dir", lambda: hdir)
    monkeypatch.setattr(monitor_mod, "_asic_bus_map", lambda: {"a": 0xC1})
    monkeypatch.setattr(monitor_mod, "health_event", lambda ev, **f: mesh["mon_events"].append((ev, f)))
    monkeypatch.setattr(srv, "last_relift_monotonic", srv.last_relift_monotonic)
    # The replayed resets take no time, so their settle is skipped here; spec 04 I32's settle has its own tests.
    monkeypatch.setattr(srv, "POST_RESET_SETTLE_SEC", 0.0)
    for attr, value in (
        ("verify_eth_heartbeat", HealthMonitor.verify_eth_heartbeat.__get__(mon)),
        ("verify_fabric_health", HealthMonitor.verify_fabric_health.__get__(mon)),
        ("_eth_heartbeat_cmd", lambda: ""),
        ("_fabric_check_cmd", lambda: ""),
        ("topology_hw_fault", ""),
        ("topology_lift_pending", False),
        ("fabric_topology", {}),
        ("_topology_alerted", set()),
        ("_begin_action_row", lambda *a, **k: None),
        ("_write_action_log", lambda *a, **k: None),
    ):
        monkeypatch.setattr(mon, attr, value)

    async def eth_check(argv, env, **kw):
        mesh["eth_reads"] += 1
        core = "core_state chips=1 cores=1 not_done=0 ms=1 verdict=ok\n" if env.get("TTDEV_CORE_STATE_CHECK") else ""
        return 0, f"all active-eth cores advancing\neth-links: measured={mesh['links']}\n{core}"

    def build_command():
        return ["fabric_open_probe"], {}

    async def fabric_check(argv, env, **kw):
        mesh["calls"].append(argv)
        mesh["fabric_out"].append((len(mesh["resets"]), mesh["lost"]))
        if mesh["lost"]:
            return 1, "fabric-open: FAILED: open_mesh_device: 3 of 32 chips did not come up\n"
        return 0, "fabric open OK\n"

    monkeypatch.setattr(eth, "build", lambda: (["eth-probe"], {}))
    monkeypatch.setattr(eth, "check", eth_check)
    monkeypatch.setattr(fabric, "build_command", build_command)
    monkeypatch.setattr(fabric, "check", fabric_check)
    monkeypatch.setattr(fabric, "_validator_paths", lambda: ("bin", "root"))
    monkeypatch.setattr(fabric, "validator_missing", lambda: None)
    # The reset stand-in owes the fabric pass as the real reset does (04 I32).
    g = srv.galaxy_recovery
    stub_reset = g.mechanism.reset_with_quiesce

    async def reset(argv, log, *a, **k):
        FABRIC_DEBT.note_reset(" ".join(argv))
        if mesh.get("heals"):
            mesh.update(lost=False, links=mesh["links_after"])
        return await stub_reset(argv, log, *a, **k)

    monkeypatch.setattr(g.mechanism, "reset_with_quiesce", reset)
    mesh["hdir"] = hdir
    return mesh


def _mark(st) -> int:
    return json.loads((st["hdir"] / HealthMonitor.ETH_LINK_BASELINE_FILE).read_text())["links"]


def _mon_events(st) -> list[str]:
    return [ev for ev, _ in st["mon_events"]]


async def _hold_then_reset(st, resets=1):
    """The post-job gate measures the link drop and holds (no reset on a present mesh below the floor); the idle relift
    resets the held mesh with no grace (03 I56) and runs the fabric check."""
    fsm_dirty(srv, "job 7 crashed: could not find any forwarding direction", why="job_killed")
    await etr._gate()
    assert st["resets"] == [] and srv.fsm.state is ServerState.RECOVERING
    st["log"].said.clear()
    srv.last_relift_monotonic = 0.0
    await srv._attempt_idle_relift()
    assert st["resets"] == [["tt-smi", "-glx_reset"]] * resets, "the held mesh takes the present-mesh reset"


@pytest.mark.asyncio
async def test_a_post_reset_link_drop_stays_held_though_the_open_passes(replay, armed_power_cycle):
    """03 I28/I71: after a reset the eth read's link-count-drop skip (252 of 256) is the only measurement of the
    drop, and a passing fabric open cannot see it. The check fails on the drop, the device stays held and the eth mark
    is not lowered to the links that are left."""
    replay["lost"] = False
    await _hold_then_reset(replay, resets=2)
    said = replay["log"].text()
    assert f"eth-heartbeat: SKIPPED — {ETH_LINK_DROP_SKIP}: {LEFT} of {HIGH_WATER}" in said, "the real skip verdict"
    assert not any(lost for _, lost in replay["fabric_out"]), "every open that ran passed"
    assert f"fabric: UNHEALTHY — fabric check FAILED (0s): {FABRIC_LINKS_UNSEEN}: {LEFT} of {HIGH_WATER}" in said
    assert srv.health_monitor.last_fabric_ok is False and srv.health_monitor.topology_lift_pending is False
    assert srv.fsm.state is not ServerState.HEALTHY, "a failed post-reset check never releases"
    assert srv._device_unavailable_for_tenant(), "the hold is kept: no tenant reaches the mesh"
    assert srv.device_hold_episode_since, "the episode stays open for the next rung"
    assert "reset_ineffective" in replay["events"] and "host_rung_not_deferred" in replay["events"]
    assert _mark(replay) == HIGH_WATER, "the eth mark is never lowered to the links that are left"
    assert "eth_link_rebaselined" not in _mon_events(replay)

    # The next between-jobs gate fails the same way rather than lifting.
    replay["log"].said.clear()
    await etr._gate()
    said = replay["log"].text()
    assert f"{ETH_LINK_DROP_SKIP}: {LEFT} of {HIGH_WATER}" in said and FABRIC_LINKS_UNSEEN in said
    assert srv.fsm.state is not ServerState.HEALTHY and srv._device_unavailable_for_tenant()
    assert "device_released" not in replay["events"]
    assert _mark(replay) == HIGH_WATER and "eth_link_rebaselined" not in _mon_events(replay)


@pytest.mark.asyncio
async def test_the_same_sequence_with_every_link_back_releases(replay):
    """Control: the reset brings the links back, so the post-reset fabric open passes and releases the device."""
    replay.update(heals=True, links_after=HIGH_WATER, lost=False)
    await _hold_then_reset(replay)
    assert srv.health_monitor.last_fabric_ok is True
    assert srv.fsm.state is ServerState.HEALTHY, "a passing post-reset check releases"
    assert not srv._device_unavailable_for_tenant()
    assert _mark(replay) == HIGH_WATER and "eth_link_rebaselined" not in _mon_events(replay)
