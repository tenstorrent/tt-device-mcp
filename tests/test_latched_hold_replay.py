# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Replay of a Galaxy hold sequence on a virtual clock (spec 04 I76).

A fabric pass that could not run (rc 77) holds the device; tenant jobs hit the tenant-hold bound
again and again; about 2 h later a last-chance sweep releases the device. Each hold runs the full
reset ladder at 10 min; a full check that still fails (fabric included) asks for exactly one power
cycle per episode (a request the host never acted on is retried under spec 04 I72, not counted
here); only the bounded post-power-cycle cooldown may hold longer, and the cycle fires as it ends;
nothing is released without a passing full check. Also: a hold across a broker restart keeps its
start, and lift/fail cycles keep one clock. No device is opened."""

import time
from datetime import datetime, timedelta

import pytest

from tests.conftest import fsm_dirty
from tests.test_classac_power_cycle_direct import EXPECTED, rig  # noqa: F401 - the fixture
from tests.test_hold_bound import BOUND, _drain, _watchdog
from tt_device_mcp import server as srv

BASE = datetime(2026, 1, 5, 12, 0, 0)
HOLD_77 = "post-job: fabric check COULD NOT RUN (77)"


class _Clock(datetime):
    """srv's datetime with now() at BASE + ``t`` seconds."""

    t = 0.0

    @classmethod
    def now(cls, tz=None):
        return BASE + timedelta(seconds=cls.t)


class _Job:
    id, owner = "41", "tenant"


@pytest.fixture
def replay(rig, monkeypatch, clear_job_state):  # noqa: F811
    """``rig`` with a virtual clock, a mesh whose full check reads ``fabric_ok``, and each verdict
    and release recorded in ``order``."""
    order, g, mon = rig["order"], rig["g"], srv.health_monitor
    _Clock.t = 0.0
    monkeypatch.setattr(srv, "datetime", _Clock)
    rig.update(fabric_ok=False, checks=[])
    rig["beats"] = {str(i): 100 for i in range(EXPECTED)}
    monkeypatch.setattr(srv, "device_fault_reported", "")
    monkeypatch.setattr(srv, "isolated_chips", set())
    monkeypatch.setattr(srv, "_present_chip_indices", lambda: [str(i) for i in range(EXPECTED)])
    monkeypatch.setattr(mon, "expected", lambda n: EXPECTED)
    monkeypatch.setattr(mon, "known_fabric_fault", lambda: "")
    monkeypatch.setattr(mon, "last_fabric_output", "")
    monkeypatch.setattr(mon, "last_fabric_ok", None)
    monkeypatch.setattr(srv, "_fabric_no_reset_paged_since", None)
    monkeypatch.setattr(srv, "device_hold_job_bound_escalated", False)
    monkeypatch.setattr(srv.recovery_mechanism, "host_action_requested", None)
    _watchdog(monkeypatch)

    async def full_check(expected, log, run_fabric=True, **k):
        assert run_fabric, "every check after a reset includes the fabric"
        rig["checks"].append(rig["fabric_ok"])
        order.append(("check", rig["fabric_ok"]))
        detail = "all links ok" if rig["fabric_ok"] else "rc=77"
        return rig["fabric_ok"], {"fabric": {"ok": rig["fabric_ok"], "detail": detail}}

    async def reset_then_full_check(indices, log):
        order.append("glx_reset")
        ok, _ = await g._verify_device(EXPECTED, log, run_fabric=True)
        return ok

    def release(why):
        order.append(("released", rig["checks"][-1] if rig["checks"] else None))

    rig_cycle = srv._auto_power_cycle_host

    async def cycle_and_mark(log, reason):
        # As the real one: a launched request is marked pending, so nothing asks for a second cycle.
        await rig_cycle(log, reason)
        srv.recovery_mechanism.host_action_requested = ("power-cycle", time.monotonic())

    monkeypatch.setattr(g, "_verify_device", full_check)
    monkeypatch.setattr(g, "_reset_and_verify_device", reset_then_full_check)
    monkeypatch.setattr(srv, "_clear_device_reported_fault", release)
    monkeypatch.setattr(srv, "_auto_power_cycle_host", cycle_and_mark)
    return rig


def _open_hold(detail: str, at: float) -> None:
    _Clock.t = at
    fsm_dirty(srv, detail, why=srv.FABRIC_RELIFT_WHY)
    srv.device_hold_episode_since = srv.datetime.now().isoformat()
    srv.device_hold_episode_reason = detail


async def _tick(at: float) -> None:
    _Clock.t = at
    srv._check_hold_deadline(now=srv.datetime.now())
    await _drain()


def _cycles(order) -> int:
    return order.count("power_cycle")


def _releases_on(order) -> list:
    return [ok for step in order if isinstance(step, tuple) and step[0] == "released" for ok in [step[1]]]


@pytest.mark.asyncio
async def test_a_77_hold_gets_the_ladder_at_10_min_one_cycle_and_releases_only_on_a_pass(replay):
    order = replay["order"]
    _open_hold(HOLD_77, 0)
    assert srv._fabric_77_only_hold(), "a 77-only hold: below the bound nothing is forced"
    for at in (60, 300, BOUND - 1):
        await _tick(at)
    assert "glx_reset" not in order and _cycles(order) == 0

    await _tick(BOUND)
    assert "glx_reset" in order, "the full ladder ran at the 10-min mark"
    assert replay["checks"] and not any(replay["checks"]), "the full check after it, fabric included, failed"
    assert _cycles(order) == 1, "a failed check after the ladder asks for the power cycle"
    assert order.index("glx_reset") < order.index("power_cycle")

    # Tenant jobs hit their hold bound again and again; the watchdog keeps ticking. One cycle per episode.
    for at in range(2 * BOUND, 12 * BOUND, BOUND):
        _Clock.t = at
        said = srv._escalate_held_job_past_bound(_Job(), at, 2 * BOUND, "device held")
        assert said != "forced recovery escalation started", said
        await _tick(at + 1)
    assert _cycles(order) == 1, "never a second power-cycle request in one episode"
    assert _releases_on(order) == [], "nothing released on a failed check"


def _hold_via_gate(detail: str, at: float) -> None:
    """Open (or re-open) the hold the way production does: the tenant gate's verdict starts the
    episode clock, restoring a recorded start after a broker restart."""
    _Clock.t = at
    fsm_dirty(srv, detail, why=srv.FABRIC_RELIFT_WHY)
    srv._note_tenant_gate_verdict(detail)


def _lift_via_gate(at: float) -> None:
    _Clock.t = at
    srv._note_tenant_gate_verdict("")


def _restart_broker(monkeypatch) -> None:
    """A new broker process: in-memory hold state is gone, the recorded episode start is on disk."""
    for name, value in (
        ("device_hold_logged", False),
        ("device_hold_episode_since", ""),
        ("device_hold_escalate_bucket", 0),
        ("device_hold_deadline_bucket", 0),
        ("_hold_episode_restorable", True),
        ("_hold_bound_episode", ""),
        ("_hold_bound_ladder_age", None),
        ("_hold_bound_cycle_age", None),
        ("_hold_bound_check_failed_age", None),
    ):
        monkeypatch.setattr(srv, name, value)


@pytest.mark.asyncio
async def test_a_hold_that_spans_a_broker_restart_gets_the_ladder_10_min_after_it_began(replay, monkeypatch):
    """A hold opens, the broker restarts 8 min in (new code installed): the restored episode keeps its start, so the
    full ladder runs at 10 min of the hold, not 10 min after the restart."""
    order = replay["order"]
    _hold_via_gate(HOLD_77, 0)
    for at in (60, 300):
        await _tick(at)
    _restart_broker(monkeypatch)
    _hold_via_gate(HOLD_77, 480)
    assert srv.device_hold_episode_since == BASE.isoformat(), "the restart restored the hold's start"
    await _tick(BOUND - 1)
    assert "glx_reset" not in order
    await _tick(BOUND)
    assert "glx_reset" in order, "the ladder ran 10 min into the hold, 2 min after the restart"
    assert _cycles(order) == 1 and _releases_on(order) == []


@pytest.mark.asyncio
async def test_lift_and_fail_cycles_never_restart_the_10_min_clock(replay):
    """A hold lifts, the next job fails the same way, the hold returns; over and over. Each re-hold is the same episode:
    the full ladder still runs 10 min after the first hold opened."""
    order = replay["order"]
    _hold_via_gate(HOLD_77, 0)
    for lift, rehold in ((200, 230), (400, 430)):
        await _tick(lift - 1)
        _lift_via_gate(lift)
        _hold_via_gate(HOLD_77, rehold)
    await _tick(BOUND - 1)
    assert "glx_reset" not in order
    await _tick(BOUND + 1)
    assert "glx_reset" in order, "the ladder ran 10 min after the FIRST hold, not after the last re-hold"
