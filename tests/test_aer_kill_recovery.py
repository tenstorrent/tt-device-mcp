# SPDX-FileCopyrightText: © 2026 Tenstorrent AI ULC
#
# SPDX-License-Identifier: Apache-2.0

"""Spec 04 I119 (with I93 and 03 I48): a fabric check killed by the AER stop that lost no chip is not waited on.

The kill leaves no verdict and a full pass owed, but it measured no fault. The sweep's second mesh reset then
skips the I93 spacing, and the 77 hold re-checks at the next relift tick instead of on the I48 backoff, at most
FABRIC_AER_KILL_RETRIES times per episode; after that the hold climbs. Nothing here lifts a hold: that still needs
a full fabric pass with every expected link."""

import pytest

from tests.test_aer_check_stop import _answer, _burst, rig  # noqa: F401 - the shared fixture
from tests.test_dispatch_failure_reset import CHIPS, _gate, mesh  # noqa: F401 - the shared fixture
from tests.test_mesh_reset_repeat import GAP, _arm_power_cycle, _owe_reset, clock  # noqa: F401 - the shared fixture
from tests.test_startup_fabric_hugepages import _hold_77, _opened_ago
from tt_device_mcp import server as srv
from tt_device_mcp.fsm import ServerState
from tt_device_mcp.health import AER_BURST_REASON, AER_RISE_REASON, FABRIC_KILLED_BY_ISOLATION
from tt_device_mcp.health import monitor as health_monitor_mod
from tt_device_mcp.health.monitor import fabric_killed_by_aer

AER_REASON = f"{AER_BURST_REASON} 13 (0000:00:01.1 +14 in 3s)"
DEAD_CHIP_REASON = "chip(s) 7 stopped answering during the broker's check"


def _killed_detail(reason: str, seconds: float = 75.0) -> str:
    """The detail the monitor writes for a check killed with ``reason`` (the real writer, not a copy of its text)."""
    m = srv.health_monitor
    m._fabric_killed = reason
    _, detail = m._fabric_no_verdict("fabric-check", -9, "", seconds)
    m._note_fabric_verdict(None, detail)
    return detail


@pytest.fixture
def quiet_monitor(monkeypatch):
    monkeypatch.setattr(health_monitor_mod, "health_event", lambda *a, **k: None)
    monkeypatch.setattr(srv.health_monitor, "_write_action_log", lambda *a, **k: None)


# --- what counts as an AER kill ------------------------------------------------------------------


def test_the_telemetry_reasons_match_the_monitors_aer_markers(rig, quiet_monitor):  # noqa: F811
    """The stop's reason text is what the monitor reads back: a burst that stopped a check is an AER kill."""
    w, clock_, log, feed = rig
    reason = _burst(w, clock_, feed)
    assert reason.startswith(AER_BURST_REASON), reason
    assert _answer(w, clock_), "the chip answers, the check is killed"
    detail = _killed_detail(reason)
    assert detail.startswith(FABRIC_KILLED_BY_ISOLATION)
    assert fabric_killed_by_aer(detail) and srv.health_monitor.fabric_killed_by_aer()
    rise = f"{AER_RISE_REASON} 13, 14 (0000:00:01.1 +2) during the broker's check"
    assert fabric_killed_by_aer(_killed_detail(rise))


def test_only_an_aer_kill_reads_as_one(quiet_monitor):
    assert not fabric_killed_by_aer(_killed_detail(DEAD_CHIP_REASON)), "a dead-chip kill is not an AER kill"
    assert not srv.health_monitor.fabric_killed_by_aer()
    assert not fabric_killed_by_aer(f"fabric ok; {AER_REASON}"), "the text counts only behind the kill's prefix"
    assert not fabric_killed_by_aer("")
    _killed_detail(AER_REASON)
    srv.health_monitor._note_fabric_verdict(True, "links healthy")
    assert not srv.health_monitor.fabric_killed_by_aer(), "a later pass replaces the kill"


# --- the post-reset verify notes the kill; the sweep reads it -------------------------------------


def _evidence(detail: str) -> dict:
    return {"snapshot": {"ok": True, "detail": f"{CHIPS}/{CHIPS}"}, "fabric": {"ok": None, "detail": detail}}


@pytest.mark.parametrize(
    "healthy, detail, lost, noted, result",
    [
        (True, f"{FABRIC_KILLED_BY_ISOLATION} (75s, exit -9): {AER_REASON}; no verdict", False, True, False),
        (True, f"{FABRIC_KILLED_BY_ISOLATION} (75s, exit -9): {AER_REASON}; no verdict", True, False, False),
        (True, f"{FABRIC_KILLED_BY_ISOLATION} (75s, exit -9): {DEAD_CHIP_REASON}; no verdict", False, False, False),
        (True, "fabric-check: validator did not complete a measurement (77)", False, False, True),
        (False, f"{FABRIC_KILLED_BY_ISOLATION} (75s, exit -9): {AER_REASON}; no verdict", False, False, False),
    ],
    ids=["aer-kill", "aer-kill-chip-lost", "dead-chip-kill", "plain-77", "failed-enum"],
)
def test_the_verify_notes_an_aer_kill_only_when_no_chip_was_lost(monkeypatch, healthy, detail, lost, noted, result):
    mech = srv.galaxy_recovery.mechanism
    monkeypatch.setattr(srv, "isolated_chips", {"9"} if lost else set())
    monkeypatch.setattr(mech, "verify_aer_killed", True)  # a stale mark never carries over
    got = srv.galaxy_recovery._note_post_reset_pass(healthy, _evidence(detail), set(), lambda m: None)
    assert (mech.verify_aer_killed, got) == (noted, result)


@pytest.fixture
def first_check(mesh, monkeypatch):  # noqa: F811
    """The check right after the gate's reset ends as ``st['first']`` says ("aer" or "other_kill": killed, no verdict;
    "fail": the fixture's failing check). Every other check is the fixture's. Used ahead of the ``clock`` fixture,
    which wraps whatever verify is installed."""
    st = mesh
    st["first"] = "aer"
    g = srv.galaxy_recovery
    real = g._verify_device
    reasons = {"aer": AER_REASON, "other_kill": DEAD_CHIP_REASON}
    done = []

    async def verify(expected, log, run_fabric=True, **kw):
        if st["first"] in reasons and len(st["resets"]) == 1 and not done:
            done.append(True)
            st["verifies"].append(run_fabric)
            srv.health_monitor.last_fabric_ok = None
            detail = f"{FABRIC_KILLED_BY_ISOLATION} (75s, exit -9): {reasons[st['first']]}; no verdict"
            return True, _evidence(detail)
        return await real(expected, log, run_fabric=run_fabric, **kw)

    for r in (g, srv.per_target_recovery):
        monkeypatch.setattr(r, "_verify_device", verify)
    return st


def _second_reset_heals(state, clk):
    clk["before_reset"] = lambda: state.update(reset_heals=len(clk["runs"]) > 1)


@pytest.mark.asyncio
async def test_the_sweep_skips_the_gap_after_an_aer_killed_check_that_lost_no_chip(
    first_check, clock, monkeypatch  # noqa: F811
):
    """The gate's reset heals nothing it could measure (its check was cut short by the AER stop); the sweep runs its
    mesh reset at once, and only its full check with fabric lifts the hold."""
    first_check["reset_heals"] = False
    _second_reset_heals(first_check, clock)
    srv.recovery_mechanism.last_reset_failed = True  # a prior cycle failed: the gate climbs this pass
    _owe_reset(first_check)
    fired = _arm_power_cycle(monkeypatch)
    await _gate()
    assert first_check["resets"] == [["tt-smi", "-glx_reset"]] * 2, "the gate's reset, then the sweep's"
    assert clock["waits"] == [], "no spacing wait after a kill that measured nothing"
    assert "mesh_reset_spaced" not in first_check["events"]
    assert "post_reset_verify_aer_killed" in first_check["events"]
    assert first_check["events"].count("last_chance_reset_sweep") == 1
    assert first_check["verifies"][-1] is True, "the sweep's check ran the fabric pass"
    assert srv.fsm.state is ServerState.HEALTHY, "and its pass lifted the hold"
    assert fired == []


@pytest.mark.asyncio
@pytest.mark.parametrize("first", ["fail", "other_kill"])
async def test_the_gap_stays_for_every_other_first_reset_outcome(first_check, clock, monkeypatch, first):  # noqa: F811
    first_check["first"] = first
    first_check["reset_heals"] = False
    _second_reset_heals(first_check, clock)
    srv.recovery_mechanism.last_reset_failed = True  # a prior cycle failed: the gate climbs this pass
    _owe_reset(first_check)
    _arm_power_cycle(monkeypatch)
    await _gate()
    assert clock["waits"] == [pytest.approx(GAP - 60, abs=1)], "the spacing still runs"
    assert "mesh_reset_spaced" in first_check["events"]
    assert "post_reset_verify_aer_killed" not in first_check["events"]


# --- the idle re-check ---------------------------------------------------------------------------


def _aer_killed(monkeypatch, killed=True, *, isolated=()):
    monkeypatch.setattr(srv.health_monitor, "fabric_killed_by_aer", lambda: killed)
    monkeypatch.setattr(srv, "isolated_chips", set(isolated))


def test_an_aer_killed_check_is_rechecked_at_once(monkeypatch, tmp_path, clear_job_state):
    """After the kill the re-check is due now, not on the 120 s step, and the relift tick shrinks to 30 s."""
    _hold_77(monkeypatch, tmp_path, due=False)
    _opened_ago(monkeypatch, 30)
    monkeypatch.setattr(srv, "_fabric_77_recheck_monotonic", srv.time.monotonic() - 5)
    assert not srv._fabric_77_recheck_due(), "without a kill the first step (120 s) is not due"
    _aer_killed(monkeypatch)
    assert srv._fabric_77_recheck_due()
    assert srv._fabric_aer_kill_retry_open()
    _aer_killed(monkeypatch, killed=False)
    assert not srv._fabric_77_recheck_due(), "a check that ended any other way keeps the backoff"


@pytest.mark.asyncio
async def test_the_relift_tick_for_an_aer_kill_is_the_short_one(monkeypatch, tmp_path, clear_job_state):
    _hold_77(monkeypatch, tmp_path, due=False)
    _opened_ago(monkeypatch, 40)
    _aer_killed(monkeypatch)
    seen = []

    async def verify(expected, log, run_fabric=True, **_):
        seen.append(run_fabric)
        return True, _evidence("fabric-check: no trained link (77)")

    from tests.conftest import patch_recovery

    patch_recovery(monkeypatch, "_verify_device", verify)
    monkeypatch.setattr(srv, "last_relift_monotonic", srv.time.monotonic() - 45)  # past 30 s, short of 120 s
    await srv._attempt_idle_relift()
    assert seen == [True], "the pass re-ran 45 s after the last tick began"


@pytest.mark.asyncio
async def test_the_immediate_retries_are_bounded_then_the_hold_climbs(monkeypatch, tmp_path, clear_job_state):
    """The kill is re-checked FABRIC_AER_KILL_RETRIES times; when those are killed too the hold climbs at once
    (the 77 path's fallback), with no idle toward the 600 s bound."""
    _hold_77(monkeypatch, tmp_path, due=False)
    _opened_ago(monkeypatch, 40)
    _aer_killed(monkeypatch)
    monkeypatch.setattr(srv, "_fabric_77_recheck_since", None)
    monkeypatch.setattr(srv, "_fabric_aer_kills", 0)
    climbs = []

    async def fallback(evidence, log, escalate):
        climbs.append(srv._fabric_aer_kills)
        return True

    monkeypatch.setattr(srv, "_fabric_77_fallback", fallback)
    passes = []

    async def verify(expected, log, run_fabric=True, **_):
        passes.append(run_fabric)
        return True, _evidence("fabric check KILLED")

    from tests.conftest import patch_recovery

    patch_recovery(monkeypatch, "_verify_device", verify)
    for _ in range(srv.FABRIC_AER_KILL_RETRIES + 3):
        monkeypatch.setattr(srv, "last_relift_monotonic", 0.0)
        await srv._attempt_idle_relift()
        if climbs:
            break
    assert len(passes) == srv.FABRIC_AER_KILL_RETRIES, "two immediate re-checks"
    assert climbs == [srv.FABRIC_AER_KILL_RETRIES], "the second kill climbs in the same pass"
    assert srv._fabric_aer_kills_spent() and srv._fabric_77_bound_reached()
    assert not srv._fabric_aer_kill_retry_open(), "and no further immediate re-check is due"


def test_a_killed_check_with_a_lost_chip_keeps_the_backoff(monkeypatch, tmp_path, clear_job_state):
    """A chip isolated under the kill is the dead-chip path's: the backoff and the hold's own rules stay."""
    _hold_77(monkeypatch, tmp_path, due=False)
    _opened_ago(monkeypatch, 30)
    monkeypatch.setattr(srv, "_fabric_77_recheck_monotonic", srv.time.monotonic() - 5)
    _aer_killed(monkeypatch, isolated={"13"})
    assert not srv._fabric_aer_kill_open()
    assert not srv._fabric_77_recheck_due()
    srv._note_fabric_77_recheck()
    assert srv._fabric_aer_kills == 0, "such a kill spends none of the immediate retries"


def test_the_retry_count_resets_with_the_episode(monkeypatch, tmp_path, clear_job_state):
    _hold_77(monkeypatch, tmp_path, due=False)
    _opened_ago(monkeypatch, 30)
    _aer_killed(monkeypatch)
    for _ in range(srv.FABRIC_AER_KILL_RETRIES):
        srv._note_fabric_77_recheck()
    assert srv._fabric_aer_kills_spent()
    _opened_ago(monkeypatch, 5)  # a new episode: another `since`
    assert not srv._fabric_aer_kills_spent()
    srv._note_fabric_77_recheck()
    assert srv._fabric_aer_kills == 1
    assert srv._fabric_aer_kill_retry_open()


# --- the release still needs a full fabric pass ---------------------------------------------------


@pytest.mark.asyncio
async def test_a_release_after_aer_kills_still_needs_a_full_fabric_pass(monkeypatch, tmp_path, clear_job_state):
    """Killed checks, however many are re-run at once, never lift the hold; a later pass with a verdict does."""
    _hold_77(monkeypatch, tmp_path, due=True)
    _opened_ago(monkeypatch, 40)
    _aer_killed(monkeypatch)
    monkeypatch.setattr(srv, "_fabric_77_recheck_since", None)
    monkeypatch.setattr(srv, "_fabric_aer_kills", 0)
    monkeypatch.setattr(srv, "_fabric_77_bound_reached", lambda: False)  # the climb has its own tests
    results = [None, None, True]

    async def verify(expected, log, run_fabric=True, **_):
        ok = results.pop(0)
        return True, {"snapshot": {"ok": True}, "fabric": {"ok": ok, "detail": "pass" if ok else "killed"}}

    from tests.conftest import patch_recovery

    patch_recovery(monkeypatch, "_verify_device", verify)
    for _ in range(2):
        monkeypatch.setattr(srv, "last_relift_monotonic", 0.0)
        await srv._attempt_idle_relift()
        assert srv.fsm.state is ServerState.RECOVERING, "a killed check leaves the hold standing"
    _aer_killed(monkeypatch, killed=False)
    monkeypatch.setattr(srv, "last_relift_monotonic", 0.0)
    await srv._attempt_idle_relift()
    assert not results
    assert srv.fsm.state is not ServerState.RECOVERING, "only the pass with a fabric verdict lifts it"
