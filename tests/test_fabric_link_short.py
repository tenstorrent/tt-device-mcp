# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""The fabric link-short hold (spec 04 I83).

Every chip is on the bus, but the full fabric check counts fewer links or ports than the cabling
expects (a known fabric fault). The broker runs its full reset ladder once, on
the first watchdog tick of the hold; when the full check after it (fabric included) still fails, it
asks for the power cycle at once. No later tick in the episode runs a second glx_reset or ladder. Only
the bounded boot / post-power-cycle cooldown may delay the cycle. No test reaches a real reset or cycle."""

import time
from datetime import datetime, timedelta

import pytest

from tests.test_device_safety import _arm_fabric_only_deadline_hold, _setup_startup_hold_behind_readopted_job
from tests.test_hold_bound import _KINDS, _REAL_HOST_RUNG, BOUND, _drain, _watchdog
from tt_device_mcp import server as srv
from tt_device_mcp.health.recovery import OUTCOME_RECOVERED, OUTCOME_TERMINAL

LINK_SHORT = ["known fabric fault"]
ALL = LINK_SHORT


def _arm(monkeypatch, hold, age_sec=10):
    """A ``hold`` opened ``age_sec`` ago, with the watchdog at the start of its episode."""
    why, detail, output, beats, _ladder = _KINDS[hold]
    escalations, alerts, events = _arm_fabric_only_deadline_hold(
        monkeypatch, why=why, detail=detail, fabric_output=output, beats=beats, age_min=age_sec / 60
    )
    _watchdog(monkeypatch)
    monkeypatch.setattr(srv, "_fabric_77_only_hold", lambda: hold == "77-only")
    if hold == "known fabric fault":
        monkeypatch.setattr(srv.health_monitor, "known_fabric_fault", lambda: "known fabric fault: 2 jobs in a row")
        monkeypatch.setattr(srv.health_monitor, "fabric_known_fault", "known fabric fault", raising=False)
    if hold == "off-bus":
        monkeypatch.setattr(srv, "dead_chips", lambda b: [])

    async def host_rung(age, log, *a, **k):
        events.append("host_rung")
        srv._hold_bound_rung_pending, srv._hold_bound_cycle_age = False, age
        srv.recovery_mechanism.host_action_requested = ("power-cycle", time.monotonic())

    monkeypatch.setattr(srv, "_hold_bound_host_rung", host_rung)
    monkeypatch.setattr(srv.recovery_mechanism, "host_action_requested", None)
    return escalations, alerts, events


def _ladder(monkeypatch, escalations, outcome, *, passes=False):
    async def ladder(kind, indices, expected, log, **_):
        escalations.append(kind)
        if passes:
            monkeypatch.setattr(srv, "_recovery_degraded", lambda: False)  # the full check passed
        return outcome

    monkeypatch.setattr(srv.galaxy_recovery, "escalate", ladder)


def _tick(after_sec):
    srv._check_hold_deadline(now=datetime.now() + timedelta(seconds=after_sec))


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", [OUTCOME_RECOVERED, OUTCOME_TERMINAL])
@pytest.mark.parametrize("hold", ALL)
async def test_one_ladder_at_hold_start_then_the_power_cycle_at_once(monkeypatch, clear_job_state, hold, outcome):
    """(a) the first tick of the hold runs the full ladder; (b) a full check after it that still counts
    short (or a ladder that did not bring the mesh back) asks for the host rung in the same run, long
    before the 10-min bound; nothing is released."""
    escalations, _alerts, events = _arm(monkeypatch, hold)
    _ladder(monkeypatch, escalations, outcome)
    _tick(0)
    await _drain()
    assert srv.device_hold_escalation_kind == "fabric_link_short"
    assert escalations == ["present-forced"], "one full ladder at hold start, not at the 10-min mark"
    assert events.count("host_rung") == 1, "then the power cycle, at once"
    assert events.index("hold_deadline_forced_escalation") < events.index("host_rung")
    assert srv._recovery_degraded() and "device_released" not in events, "no release on a failed check"
    assert srv._hold_age_now() < BOUND


@pytest.mark.asyncio
@pytest.mark.parametrize("hold", ALL)
async def test_no_second_glx_reset_or_ladder_in_the_episode(monkeypatch, clear_job_state, hold):
    """(c) after the at-start pass and its power-cycle request, no later tick (the bound, the next
    ceiling window, the hold deadline) runs another glx_reset or ladder, or asks for a second cycle."""
    escalations, _alerts, events = _arm(monkeypatch, hold)
    _ladder(monkeypatch, escalations, OUTCOME_RECOVERED)
    _tick(0)
    await _drain()
    for after in range(10, max(srv._hold_deadline_sec(), 2 * BOUND) + 20, 10):
        _tick(after)
        await _drain()
    assert escalations == ["present-forced"], "the at-start pass is the episode's only ladder"
    assert events.count("host_rung") == 1 and "device_released" not in events


class _Clock(datetime):
    """The broker's ``datetime`` with a settable offset: every age the watchdog and the forced run read
    moves together, and the hold episode (its ``since``) stays the same."""

    offset = 0.0

    @classmethod
    def now(cls, tz=None):
        return datetime.now(tz) + timedelta(seconds=cls.offset)


def _clock(monkeypatch):
    monkeypatch.setattr(_Clock, "offset", 0.0)
    monkeypatch.setattr(srv, "datetime", _Clock)
    return _Clock


async def _walk(clock, start, stop, step=10):
    """One watchdog tick every ``step`` s of hold age from ``start`` (relative to the hold's opening
    age) up to ``stop``, each run drained before the next tick."""
    for after in range(start, stop, step):
        clock.offset = after
        srv._check_hold_deadline()
        await _drain()


def _carry_an_at_start_ladder(monkeypatch, hold, *, restart):
    """A link-short episode whose at-start ladder ran 20 s in and whose check released the device; it is
    held again 30 s in, now as ``hold`` (spec 04 I82 carry, or a broker restart's resume)."""
    escalations, _alerts, events = _arm(monkeypatch, hold, age_sec=30)
    srv._hold_bound_sync()
    carry = {"since": srv.device_hold_episode_since, "ladder_age": 20.0, "ladder_early": True, "cycle_age": None}
    if restart:
        monkeypatch.setattr(srv, "_hold_bound_episode", "")  # a new broker process: no bound state in memory
        srv._hold_bound_sync()
    srv._resume_hold_bound(carry)
    assert srv._hold_bound_early and srv._hold_bound_cycle_due(srv._hold_age_now())
    _ladder(monkeypatch, escalations, OUTCOME_RECOVERED)
    return escalations, events


@pytest.mark.asyncio
@pytest.mark.parametrize("restart", [False, True], ids=["carry", "broker-restart"])
@pytest.mark.parametrize("hold", ["off-bus", "generic", "77-only"])
async def test_a_rehold_of_another_class_after_a_carried_at_start_ladder_asks_for_the_host_rung_once(
    monkeypatch, clear_job_state, hold, restart
):
    """After a carried at-start ladder, a re-hold of another class below the bound goes to the
    host rung once; it never runs an unrecorded forced ladder on every tick."""
    escalations, events = _carry_an_at_start_ladder(monkeypatch, hold, restart=restart)
    monkeypatch.setattr(srv, "_offbus_one_shot_sec", lambda: 10_000.0)
    clock = _clock(monkeypatch)
    await _walk(clock, 0, 300)
    assert escalations == [], "no ladder below the bound: the carried one already ran"
    assert events.count("host_rung") == 1


async def _opted_out_or_denied(monkeypatch, escalations, events, how):
    """The real host rung, with the power cycle (the only host rung) opted out or denied for a reason that is
    not the cooldown (a stand-back check)."""
    monkeypatch.setattr(srv, "_hold_bound_host_rung", _REAL_HOST_RUNG)
    monkeypatch.setattr(srv.galaxy_recovery, "tenant_holds", lambda: False)
    monkeypatch.setattr(srv, "_bound_tenant_blocker", lambda *a: None)
    monkeypatch.setattr(srv.recovery_mechanism, "_journal_auto_recovery_denied", lambda *a: None)
    monkeypatch.setattr(srv, "_auto_power_cycle_enabled", lambda: how == "denied")
    monkeypatch.setattr(
        srv.recovery_mechanism, "auto_recovery_allowed", lambda action, **k: (False, "another host action stands")
    )

    async def no_cycle(log, reason):
        raise AssertionError("a denied power cycle never fires")

    monkeypatch.setattr(srv, "_auto_power_cycle_host", no_cycle)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "hold,how",
    [(h, how) for h in LINK_SHORT for how in ("opted-out", "denied")],
)
async def test_an_at_start_ladder_whose_host_rung_never_fired_does_not_stand_in_for_the_bounds_ladder(
    monkeypatch, clear_job_state, hold, how
):
    """The at-start ladder is a forced run below the bound."""
    escalations, _alerts, events = _arm(monkeypatch, hold)
    await _opted_out_or_denied(monkeypatch, escalations, events, how)
    _ladder(monkeypatch, escalations, OUTCOME_RECOVERED)
    clock = _clock(monkeypatch)
    await _walk(clock, 0, BOUND - 20)
    assert escalations == ["present-forced"], "the at-start ladder, and none other below the bound"
    await _walk(clock, BOUND - 20, BOUND + 20)
    assert escalations == ["present-forced"] * 2, "the bound's own full ladder at 10 min"
    await _walk(clock, BOUND + 20, 3 * BOUND + 20)
    if how == "opted-out":
        assert escalations.count("present-forced") >= 3, "a later window runs the ladder again (I76)"
    else:
        assert escalations == ["present-forced"] * 2, "a denied rung stays pending, asked each tick (I76)"
        assert srv._hold_bound_rung_pending
    assert "device_released" not in events and srv._recovery_degraded()


@pytest.mark.asyncio
@pytest.mark.parametrize("verdict", ["fails", "passes", "none"], ids=["check fails", "check passes", "no verdict"])
@pytest.mark.parametrize("hold", LINK_SHORT)
async def test_a_power_cycle_denied_before_the_ten_minute_ladder_waits_for_that_ladders_check(
    monkeypatch, clear_job_state, hold, verdict
):
    """A power cycle denied below the 10-min mark for a reason other than the cooldown arms no retry: the host rung
    stays pending. The 10-min ladder spends it."""
    escalations, _alerts, events = _arm(monkeypatch, hold)
    await _opted_out_or_denied(monkeypatch, escalations, events, "denied")
    clock = _clock(monkeypatch)
    state = {"denied": True, "hugepages": False}
    ladders, cycles = [], []

    def allowed(action, **k):
        return (False, "another host action stands") if state["denied"] else (True, "")

    async def ladder(kind, indices, expected, log, **_):
        escalations.append(kind)
        ladders.append(srv._hold_age_now())
        if len(ladders) == 2:
            state["hugepages"] = True  # the full check after the 10-min ladder waits on the pool
            state["denied"] = False  # and the denial has cleared
        return OUTCOME_RECOVERED

    async def power_cycle(log, reason):
        cycles.append(srv._hold_age_now())

    monkeypatch.setattr(srv.recovery_mechanism, "auto_recovery_allowed", allowed)
    monkeypatch.setattr(srv, "_auto_power_cycle_host", power_cycle)
    monkeypatch.setattr(srv, "_last_77_was_hugepages", lambda: state["hugepages"])
    monkeypatch.setattr(srv.galaxy_recovery, "escalate", ladder)
    await _walk(clock, 0, BOUND - 20)
    assert len(ladders) == 1 and srv._hold_bound_rung_pending, "denied below the bound, no retry: pending"
    await _walk(clock, BOUND - 20, BOUND + 20)
    assert len(ladders) == 2 and ladders[1] >= BOUND, "the 10-min ladder"
    check_end = ladders[1] + srv._HOLD_BOUND_CHECK_SEC
    mid = int(ladders[1] - srv._hold_age_now() + clock.offset + srv._HOLD_BOUND_CHECK_SEC / 2)
    await _walk(clock, int(clock.offset) + 10, mid)
    assert cycles == [], "no power cycle while the check after the ladder still waits on the pool"
    assert srv._recovery_degraded() and "device_released" not in events
    if verdict == "fails":
        state["hugepages"] = False
        assert srv._note_hold_bound_check_failed(lambda m: None), "the check ends with no pass"
        await _walk(clock, mid, mid + 20)
        assert len(cycles) == 1 and cycles[0] < check_end, "a failed verdict asks for the cycle at once"
    elif verdict == "passes":
        monkeypatch.setattr(srv, "_recovery_degraded", lambda: False)  # the full check passed: the hold lifts
        await _walk(clock, mid, int(check_end - srv._hold_age_now() + clock.offset) + 60)
        assert cycles == [], "a passing check asks for no cycle"
    else:
        await _walk(clock, mid, int(check_end - srv._hold_age_now() + clock.offset) - 20)
        assert cycles == [], "the check keeps its whole window"
        await _walk(clock, int(clock.offset) + 10, int(check_end - srv._hold_age_now() + clock.offset) + 30)
        assert len(cycles) == 1 and check_end <= cycles[0] <= check_end + 30, "the cycle at the window's end"
    assert len(ladders) == 2, "no other ladder in the window"


@pytest.mark.asyncio
@pytest.mark.parametrize("why", ["missed request", "backstop", "per-boot cap"])
@pytest.mark.parametrize("hold", LINK_SHORT)
async def test_a_retry_after_no_cycle_that_ran_does_not_defer_the_ten_minute_ladder(
    monkeypatch, clear_job_state, hold, why
):
    """Goal of spec 04 I76: only the boot / post-power-cycle cooldown holds past 10 min with no ladder."""
    escalations, _alerts, events = _arm(monkeypatch, hold)
    await _opted_out_or_denied(monkeypatch, escalations, events, "denied")
    clock = _clock(monkeypatch)
    until = datetime.now().timestamp() + 4 * BOUND  # the wait runs well past the 10-min mark
    ladders = []

    def allowed(action, **k):
        return srv.recovery_mechanism._deny_power_cycle(
            {"until": until, "last": until - 3600, "cause": why, "interval_sec": 3600, "why": why}, cooldown=False
        )

    async def ladder(kind, indices, expected, log, **_):
        escalations.append(kind)
        ladders.append(srv._hold_age_now())
        return OUTCOME_RECOVERED

    monkeypatch.setattr(srv.recovery_mechanism, "auto_recovery_allowed", allowed)
    monkeypatch.setattr(srv.galaxy_recovery, "escalate", ladder)
    await _walk(clock, 0, BOUND - 20)
    assert len(ladders) == 1 and srv.recovery_mechanism.power_cycle_retry is not None, "a retry is armed"
    assert not srv.recovery_mechanism.power_cycle_retry_cooldown
    await _walk(clock, BOUND - 20, BOUND + 20)
    assert len(ladders) == 2 and BOUND <= ladders[1] < BOUND + 20, "the full ladder at the 10-min mark"
    assert srv._recovery_degraded() and "device_released" not in events


@pytest.mark.asyncio
async def test_a_granted_host_rung_after_the_at_start_ladder_runs_no_second_ladder_at_the_bound(
    monkeypatch, clear_job_state
):
    """Only a host rung the governor granted (or a cooldown retry it armed) lets the at-start
    ladder stand in for the bound's: then no ladder runs at 10 min."""
    escalations, _alerts, events = _arm(monkeypatch, "known fabric fault")
    _ladder(monkeypatch, escalations, OUTCOME_RECOVERED)

    async def host_rung(age, log, *a, **k):
        events.append("host_rung")
        srv._hold_bound_rung_pending, srv._hold_bound_cycle_age = False, age
        srv._hold_bound_granted_age = age  # the power cycle was requested and has not healed it yet

    monkeypatch.setattr(srv, "_hold_bound_host_rung", host_rung)
    clock = _clock(monkeypatch)
    await _walk(clock, 0, BOUND + 30)
    assert escalations == ["present-forced"] and events.count("host_rung") >= 1


@pytest.mark.asyncio
async def test_an_at_start_run_that_found_another_class_is_not_spawned_again(monkeypatch, clear_job_state):
    """A chip off the bus by heartbeat (none isolated yet) is not the link-short class. The
    at-start run declines once, and no later tick spawns it again below the bound."""
    escalations, _alerts, events = _arm(monkeypatch, "known fabric fault")
    monkeypatch.setattr(srv, "read_heartbeats", lambda: {str(i): 100 for i in range(31)})
    monkeypatch.setattr(srv, "_offbus_one_shot_sec", lambda: 10_000.0)
    monkeypatch.setattr(srv, "dead_chips", lambda b: [])
    _ladder(monkeypatch, escalations, OUTCOME_RECOVERED)
    runs = []
    real = srv._maybe_spawn_forced_escalation

    def spawn():
        if srv.device_hold_escalation_kind == "fabric_link_short":
            runs.append(1)
        return real()

    monkeypatch.setattr(srv, "_maybe_spawn_forced_escalation", spawn)
    clock = _clock(monkeypatch)
    await _walk(clock, 0, 300)
    assert len(runs) == 1, "one declined run, not one per tick"
    assert escalations == []


@pytest.mark.asyncio
@pytest.mark.parametrize("hold", ALL)
async def test_a_full_check_that_passes_after_the_ladder_asks_for_no_power_cycle(monkeypatch, clear_job_state, hold):
    """(d) only a full check that passed after the ladder ends the hold's escalation: no host rung, then
    or on a later tick, and no second ladder."""
    escalations, _alerts, events = _arm(monkeypatch, hold)
    _ladder(monkeypatch, escalations, OUTCOME_RECOVERED, passes=True)
    _tick(0)
    await _drain()
    _tick(10)
    await _drain()
    assert escalations == ["present-forced"]
    assert "hold_bound_check_failed" not in events and "host_rung" not in events


@pytest.mark.asyncio
@pytest.mark.parametrize("hold", LINK_SHORT)
async def test_a_check_still_waiting_gets_the_power_cycle_by_the_bound(monkeypatch, clear_job_state, hold):
    """(d) a full check with no verdict yet (a 77 while the 1G hugepage pool fills) keeps the hold and asks for no cycle
    while it runs; it has until min(ladder end + _HOLD_BOUND_CHECK_SEC, the 10-min bound), then the host rung."""
    escalations, _alerts, events = _arm(monkeypatch, hold, age_sec=1)
    monkeypatch.setattr(srv, "_last_77_was_hugepages", lambda: True)
    clock = _clock(monkeypatch)
    ladder_sec = 120

    async def ladder(kind, indices, expected, log, **_):
        escalations.append(kind)
        clock.offset += ladder_sec
        return OUTCOME_RECOVERED

    monkeypatch.setattr(srv.galaxy_recovery, "escalate", ladder)
    await _walk(clock, 0, 1)
    assert escalations == ["present-forced"] and "host_rung" not in events, "the check waits on the pool"
    assert srv._recovery_degraded()
    assert srv.device_hold_escalation_kind == "fabric_link_short" and srv._hold_bound_early, "the at-start pass"
    lad = srv._hold_bound_ladder_age
    assert lad >= ladder_sec
    check_end = min(lad + srv._HOLD_BOUND_CHECK_SEC, BOUND)
    start = int(clock.offset) + 10
    await _walk(clock, start, start + int(check_end - srv._hold_age_now()) - 20)
    assert "host_rung" not in events, "the full check gets its time"
    await _walk(clock, int(clock.offset) + 10, BOUND + 30)
    assert escalations == ["present-forced"] and events.count("host_rung") == 1
    assert srv._hold_bound_cycle_age <= check_end + 20, "the host rung by the window's end, at the bound at the latest"


@pytest.mark.asyncio
@pytest.mark.parametrize("hold", LINK_SHORT)
async def test_the_cooldown_delays_the_cycle_only_until_its_end(monkeypatch, clear_job_state, hold):
    """(e) a running boot / post-power-cycle cooldown denies the host rung and arms the retry; the cycle
    fires on the first tick past the cooldown's end, with no second ladder."""
    escalations, _alerts, events = _arm(monkeypatch, hold)
    monkeypatch.setattr(srv, "_hold_bound_host_rung", _REAL_HOST_RUNG)  # the governor decides below
    monkeypatch.setattr(srv, "_auto_power_cycle_enabled", lambda: True)
    monkeypatch.setattr(srv.galaxy_recovery, "tenant_holds", lambda: False)
    monkeypatch.setattr(srv.recovery_mechanism, "_journal_auto_recovery_denied", lambda *a: None)
    cycles, until, state = [], datetime.now().timestamp() + 240, {"cooling": True}

    def allowed(action, tenant_active=False, **k):
        if state["cooling"]:
            return srv.recovery_mechanism._deny_power_cycle(
                {"until": until, "last": until - 1800, "cause": "boot", "interval_sec": 1800, "why": "cooldown"}
            )
        return True, ""

    async def power_cycle(log, reason):
        cycles.append(reason)

    monkeypatch.setattr(srv.recovery_mechanism, "auto_recovery_allowed", allowed)
    monkeypatch.setattr(srv, "_auto_power_cycle_host", power_cycle)
    _ladder(monkeypatch, escalations, OUTCOME_TERMINAL)
    _tick(0)
    await _drain()
    assert escalations == ["present-forced"] and cycles == []
    assert srv.recovery_mechanism.power_cycle_retry is not None, "the denial arms the retry"

    srv._check_hold_deadline(now=datetime.fromtimestamp(until - 20))
    await _drain()
    assert cycles == [], "no cycle inside the cooldown"
    state["cooling"] = False
    srv._check_hold_deadline(now=datetime.fromtimestamp(until + 1))
    await _drain()
    assert escalations == ["present-forced"], "the cooldown's end goes straight to the power cycle"
    assert len(cycles) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("hold", ["77-only", "off-bus", "generic"])
async def test_other_classes_get_no_ladder_at_hold_start(monkeypatch, clear_job_state, hold):
    """(f) the at-start pass is this class's only: a 77-only, off-bus or generic hold on its first tick
    runs no ladder from I83 (each keeps its own path: the idle relift, the off-bus one-shot, the bound)."""
    escalations, _alerts, events = _arm(monkeypatch, hold, age_sec=1)
    monkeypatch.setattr(srv, "_offbus_one_shot_sec", lambda: 60.0)
    _ladder(monkeypatch, escalations, OUTCOME_TERMINAL)
    _tick(0)
    await _drain()
    assert srv.device_hold_escalation_kind != "fabric_link_short"
    assert escalations == [] and "host_rung" not in events


def test_an_offbus_chip_is_not_the_link_short_class(monkeypatch, clear_job_state):
    """(f) with a chip isolated off the bus the hold is the partial off-bus class, which keeps its ladder."""
    _arm(monkeypatch, "known fabric fault")
    assert srv._fabric_link_short_hold() == "known fabric fault"
    monkeypatch.setattr(srv, "isolated_chips", {"29"})
    assert srv._fabric_link_short_hold() == ""
    assert not srv._fabric_link_short_ladder_due(10)


def _startup_link_short_hold(monkeypatch, tmp_path):
    """Spec 03 I75 with spec 04 I83: a broker restart re-adopted a running job and opened the startup hold 30 s ago, and
    the episode it continues is a known fabric fault, so the hold reads as the link-short class below the bound."""
    since, job, climbs, gate_calls, gate_heals, release_job, _tick_fixed, events = (
        _setup_startup_hold_behind_readopted_job(monkeypatch, tmp_path)
    )
    clock = _clock(monkeypatch)
    monkeypatch.setattr(srv, "device_hold_episode_since", (datetime.now() - timedelta(seconds=30)).isoformat())
    monkeypatch.setattr(srv, "device_hold_episode_reason", "known fabric fault: 2 jobs in a row")
    monkeypatch.setattr(srv.health_monitor, "known_fabric_fault", lambda: "known fabric fault: 2 jobs in a row")
    monkeypatch.setattr(srv, "_fabric_link_short_declined", None)
    monkeypatch.setattr(srv, "_hold_bound_episode", "")
    cycles = []

    async def power_cycle(log, reason):
        cycles.append(reason)
        srv.recovery_mechanism.host_action_requested = ("power-cycle", time.monotonic())  # as the real rung

    monkeypatch.setattr(srv.recovery_mechanism, "host_action_requested", None)
    monkeypatch.setattr(srv, "_auto_power_cycle_enabled", lambda: True)
    monkeypatch.setattr(srv.recovery_mechanism, "auto_recovery_allowed", lambda action, tenant_active: (True, ""))
    monkeypatch.setattr(srv, "_auto_power_cycle_host", power_cycle)

    async def tick(after_sec):
        clock.offset = after_sec
        srv._check_hold_deadline()
        if srv._forced_escalation_task is not None:
            await srv._forced_escalation_task

    assert srv._fabric_link_short_hold() == "known fabric fault"
    return job, climbs, gate_calls, gate_heals, release_job, tick, events, cycles


@pytest.mark.asyncio
@pytest.mark.parametrize("hold", ALL)
async def test_the_idle_relift_runs_no_glx_reset_once_the_at_start_pass_ran(monkeypatch, clear_job_state, hold):
    """(c) single flight: before the at-start pass the idle relift's present-mesh reset is its own; once
    that pass ran (and asked for the host rung) the watchdog's one ladder owns the episode's reset, and a
    measured-fault relift retry runs no other glx_reset."""
    escalations, _alerts, events = _arm(monkeypatch, hold)
    _ladder(monkeypatch, escalations, OUTCOME_RECOVERED)
    assert srv._fabric_link_short_hold(), "every chip on the bus, the fabric short: this class"
    assert not srv._link_short_relift_reset_owned(), "no pass yet: nothing owns the reset"
    _tick(0)
    await _drain()
    assert escalations == ["present-forced"] and events.count("host_rung") == 1
    assert srv._link_short_relift_reset_owned(), "the at-start pass owns the episode's reset"
