# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0

"""Spec 04 I81: a mesh reset brings back the chips the broker isolated, in the same reset.

`tt-smi -glx_reset` re-powers every tray, rescans the bus and waits for every chip by itself. The broker starts no rescan
while it runs, and one after it only when a chip is still missing. A one-chip drop (class B1) heals with one mesh reset.
"""

import pytest

from tests.conftest import patch_recovery
from tests.test_no_repeat_failed_rung import (
    EXPECTED,
    ONE_SHOT,
    _beats_with_off,
    _episode,
    _false,
    _window,
)
from tt_device_mcp import server as srv
from tt_device_mcp.health.recovery import base

RESCAN = base._scoped_rescan  # the reset path's rescan: the Tenstorrent root ports only
GLX_OK_SEC = 62  # a mesh reset whose driver wait finds every chip
B1_BUDGET_SEC = 6 * 60
RECOUNT = f"Recount after reset: {EXPECTED}/{EXPECTED} chips present\n"  # the pinned tt-smi, after its own rescan


def _real_reset_path(monkeypatch, hw, clock):
    """Run the real reset_with_quiesce over a fake tt-smi that heals the dropped chip's tray and re-adds it; the settle
    and the pollers are stubbed."""

    async def to_thread(fn, *a, **k):
        if fn is RESCAN:  # the real sysfs write never runs here
            hw["rescans"].append("rescan")
            hw["off"].clear()
            return None
        return fn(*a, **k)

    async def no_sleep(_):
        return None

    async def pollers(active, log):
        return []

    async def run_scoped(argv, log, owner="[broker]health-gate", on_output=None):
        hw["resets"].append(list(argv))
        clock[0] += GLX_OK_SEC
        if "-glx_reset" in argv:
            hw["off"].clear()
            for part in (RECOUNT[:9], RECOUNT[9:]):
                on_output(part)
        return 0, RECOUNT

    monkeypatch.setattr(base, "returned_chips", lambda iso: sorted(c for c in iso if c not in hw["off"]))
    monkeypatch.setattr(srv, "_set_device_pollers", pollers)
    monkeypatch.setattr(srv.recovery_mechanism, "run_scoped", run_scoped)
    monkeypatch.setattr(srv.asyncio, "to_thread", to_thread)
    monkeypatch.setattr(srv.asyncio, "sleep", no_sleep)


def _hw():
    return {"off": {"31"}, "resets": [], "rescans": []}


@pytest.mark.asyncio
async def test_b1_replay_one_mesh_reset_heals_an_isolated_chip_inside_the_budget(monkeypatch, clear_job_state):
    """Replay of a B1 episode: chip 31 fell off and was isolated; the 120 s one-shot's mesh reset re-powers its tray."""
    clock = [ONE_SHOT]
    counters, _, _ = _episode(monkeypatch, power_cycle=True, clock=clock, off_bus=1)
    hw = _hw()
    monkeypatch.setattr(srv, "read_heartbeats", lambda: _beats_with_off(hw["off"]))
    srv.isolated_chips = {"31"}
    monkeypatch.delattr(srv.galaxy_recovery, "_reset_and_verify_device")
    monkeypatch.setattr(srv.recovery_mechanism, "await_foreign_scope", lambda log: _false())
    verifies = []

    async def sbr_no_help(log):
        counters["sbr"] += 1
        return False

    async def verify(expected, log, run_fabric=True, **_):
        verifies.append((run_fabric, len(hw["resets"])))
        assert counters["dirty_cleared"] == 0, "nothing released before the verify"
        ok = not hw["off"]
        return ok, {"snapshot": {"ok": ok}}

    patch_recovery(monkeypatch, "_recover_isolated_chips", sbr_no_help)
    patch_recovery(monkeypatch, "_verify_device", verify)
    _real_reset_path(monkeypatch, hw, clock)

    assert await _window() is True

    assert clock[0] <= B1_BUDGET_SEC, f"B1 time to recover {clock[0]:.0f}s is over its {B1_BUDGET_SEC}s budget"
    assert [r for r in hw["resets"] if "-glx_reset" in r] == hw["resets"]
    assert len(hw["resets"]) == 1, f"one mesh reset heals it, not {len(hw['resets'])}"
    assert hw["rescans"] == [], "tt-smi brought the chip back itself"
    assert verifies and all(rf is True for rf, _ in verifies), "the post-reset check runs the fabric pass"
    assert counters["dirty_cleared"] == 1 and counters["power_cycles"] == 0
    assert srv.isolated_chips == set()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("argv", "isolated", "rescans"),
    [
        (["tt-smi", "-glx_reset"], set(), 0),
        (["tt-smi", "-glx_reset"], {"31"}, 0),
        (["tt-smi", "-r", "0,1"], {"31"}, 1),
    ],
    ids=["nothing-isolated", "back-in-the-reset", "not-a-mesh-reset"],
)
async def test_a_mesh_reset_with_no_chip_missing_ends_without_a_rescan_and_any_other_reset_with_one(
    monkeypatch, clear_job_state, argv, isolated, rescans
):
    hw, seen = _hw(), []
    srv.isolated_chips = set(isolated)
    _real_reset_path(monkeypatch, hw, [0.0])

    rc, _ = await srv.recovery_mechanism.reset_with_quiesce(argv, lambda m: None, on_output=seen.append)

    assert rc == 0 and hw["rescans"] == ["rescan"] * rescans
    assert "".join(seen) == (RECOUNT if "-glx_reset" in argv else ""), "the caller still gets every chunk"
    assert srv.isolated_chips == set()
