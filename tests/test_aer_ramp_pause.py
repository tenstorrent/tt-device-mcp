# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""The fabric check's traffic ramp pauses on a corrected-AER rise on a chip endpoint (03 I118).

A corrected-only rise on a chip's own endpoint below I92's stop count, while the broker's own check
runs, does not stop the run: the watch latches a pause, and the check's abort closure SIGSTOPs the
traffic child until the endpoint is quiet, resumes it, and on a repeat or a budget overrun kills the
group and fails the check, so the hold stays. Every root-port rise keeps I92's stop. No device is
touched and no process is spawned: the watch is driven by folded reads, the check body by a stubbed
fabric runner that invokes the abort closure it was handed.
"""

import asyncio
import contextlib
import signal  # the pause/resume signal assertions
from datetime import datetime

import pytest

from tests.conftest import patch_health_event, patch_recovery
from tests.test_aer_check_stop import _sig, rig  # noqa: F401 - the fixture
from tests.test_hold_bound import _watchdog
from tests.test_hold_episode_carry import _gate_passes, _isolate, _open_hold, _restore_broker_state  # noqa: F401
from tests.test_mesh_reset_off import PASS, _idle_hold, _mesh_launches, _unstub
from tt_device_mcp import server as srv
from tt_device_mcp.fsm import ServerState
from tt_device_mcp.health import monitor as mon
from tt_device_mcp.health.monitor import HealthMonitor
from tt_device_mcp.health.monitors import pci
from tt_device_mcp.telemetry import (
    AER_RAMP_PAUSE_MAX_SEC,
    AER_STOP_COUNT,
    AER_STOP_WINDOW_SEC,
)

ROOT1 = "0000:00:01.1"  # chip 13's root port (the PATHS fixture of the stop tests)
EP13 = "0000:02:00.0"  # chip 13's own endpoint


def _ksig(port1: int, adv1: int, nf1: int = 0, port2: int = 0) -> dict:
    """A `_sig` read with per-class counters on chip 13's root port: ``adv1`` corrected
    (advisory non-fatal) and ``nf1`` uncorrectable non-fatal records, totalling port1."""
    sig = _sig(port1, port2)
    sig["aer_kind"] = {
        ROOT1: {"advisory_nonfatal": adv1, "nonfatal": nf1, "fatal": 0},
        "0000:00:01.2": {"advisory_nonfatal": port2, "nonfatal": 0, "fatal": 0},
    }
    return sig


def _esig(ep: int, adv: int, nf: int = 0) -> dict:
    """A `_sig` read with ``ep`` records on chip 13's endpoint, ``adv`` of them corrected."""
    sig = _sig(0)
    sig["aer"][EP13] = ep
    sig["aer_kind"] = {EP13: {"advisory_nonfatal": adv, "nonfatal": nf, "fatal": 0}}
    return sig


# --- the watch side: what latches, what stops, what clears -------------------------


@pytest.mark.parametrize("rise", [1, 2, 3, AER_STOP_COUNT, AER_STOP_COUNT + 6])
def test_a_corrected_root_port_rise_of_any_size_still_stops(rig, rise):  # noqa: F811
    """I92 unchanged: a corrected rise of +1, +2, +3 or >= the burst count on a root port during the
    check is a stop, never a pause."""
    w, clock, log, feed = rig
    feed(_ksig(0, 0), _ksig(rise, rise))
    assert w.poll_once() is None, "the baseline read"
    clock.t += 1
    reason = w.poll_once()
    assert reason and ROOT1 in reason, reason
    assert ("root port" if rise < AER_STOP_COUNT else "AER burst") in reason, reason
    assert w.ramp_pause is None, "a stop is no pause"


@pytest.mark.parametrize("rise", [2, 3])
def test_a_corrected_endpoint_rise_below_the_burst_count_latches_a_pause(rig, rise):  # noqa: F811
    w, clock, log, feed = rig
    feed(_esig(0, 0), _esig(rise, rise))
    assert w.poll_once() is None, "the baseline read"
    clock.t += 1
    assert w.poll_once() is None, "a corrected endpoint rise below the stop count is not a stop"
    assert w.ramp_pause and "corrected-AER rise" in w.ramp_pause["why"], w.ramp_pause
    assert EP13 in w.ramp_pause["why"]
    assert not log, log


def test_an_uncorrectable_endpoint_record_latches_no_pause(rig):  # noqa: F811
    w, clock, log, feed = rig
    feed(_esig(0, 0), _esig(2, adv=1, nf=1))
    w.poll_once()  # the baseline read
    clock.t += 1
    assert w.poll_once() is None
    assert w.ramp_pause is None, "any uncorrectable record is never paused for"


def test_an_endpoint_rise_without_class_data_latches_no_pause(rig):  # noqa: F811
    w, clock, log, feed = rig
    first, second = _esig(0, 0), _esig(2, 2)
    del first["aer_kind"], second["aer_kind"]
    feed(first, second)
    w.poll_once()  # the baseline read
    clock.t += 1
    assert w.poll_once() is None and w.ramp_pause is None


def test_the_latch_keeps_its_first_at_through_the_burst(rig):  # noqa: F811
    """One burst spanning several polls latches once: a moved "at" would read as a new burst."""
    w, clock, log, feed = rig
    feed(_esig(0, 0), _esig(2, 2))
    assert w.poll_once() is None, "the baseline read"
    clock.t += 0.5
    assert w.poll_once() is None and w.ramp_pause, "the rise latches the pause"
    first_at = w.ramp_pause["at"]
    clock.t += 0.5
    feed(_esig(3, 3))
    assert w.poll_once() is None and w.ramp_pause["at"] == first_at, "the same burst keeps its at"
    # Quiet: the rise must leave the sliding window before the latch clears.
    clock.t += AER_STOP_WINDOW_SEC + 1.0
    feed(_esig(3, 3))
    assert w.poll_once() is None and w.ramp_pause is None, "quiet clears the latch"


def test_an_uncorrectable_root_port_record_still_stops(rig):  # noqa: F811
    """I92 unchanged: one uncorrectable record on a root port during the check is a stop."""
    w, clock, log, feed = rig
    feed(_ksig(0, 0), _ksig(1, adv1=0, nf1=1))
    w.poll_once()  # the baseline read
    clock.t += 1
    reason = w.poll_once()
    assert reason and "AER rise on the root port" in reason, "I92's single-record stop kept"


def test_a_corrected_endpoint_burst_at_the_stop_count_still_stops(rig):  # noqa: F811
    """A corrected endpoint rise at or above AER_STOP_COUNT is I92's burst, never a pause."""
    w, clock, log, feed = rig
    feed(_esig(0, 0), _esig(AER_STOP_COUNT, AER_STOP_COUNT))
    w.poll_once()  # the baseline read
    clock.t += 1
    reason = w.poll_once()
    assert reason and "AER burst" in reason
    assert w.ramp_pause is None


def test_a_root_port_rise_without_class_data_stops(rig):  # noqa: F811
    w, clock, log, feed = rig
    feed(_sig(0), _sig(2))
    w.poll_once()  # the baseline read
    clock.t += 1
    reason = w.poll_once()
    assert reason and "AER rise on the root port" in reason


def test_the_latch_clears_when_the_check_ends(rig):  # noqa: F811
    w, clock, log, feed = rig
    feed(_esig(0, 0), _esig(3, 3))
    assert w.poll_once() is None, "the baseline read"
    clock.t += 1
    assert w.poll_once() is None and w.ramp_pause
    # The check ends: broker_check_readers goes empty; the next poll must clear the latch.
    srv.health_monitor.fabric_check_proc = None
    feed(_esig(3, 3), _esig(3, 3))
    assert w.poll_once() is None
    assert w.ramp_pause is None, "a latch from a finished check must not leak into the next one"


# --- the check side: the ramp state machine in the abort closure -------------------


class _Proc:
    def __init__(self):
        self.pid = 4242
        self.returncode = None


class _Clock:
    """The fake the abort closure's quiet/budget arithmetic runs on: the check stub advances
    it ABORT_POLL_SEC per poll, the way run_probe's poll loop would on a real run."""

    def __init__(self):
        self.t = 0.0

    def __call__(self) -> float:
        return self.t


@pytest.fixture
def check_env(monkeypatch, health_deps):
    """A HealthMonitor whose fabric check stub invokes the abort closure on a schedule.

    The stub stands where run_probe's poll loop stands: it calls ``abort()`` every
    ABORT_POLL_SEC of *fake* clock, which the abort closure reads through
    ``time.monotonic`` in ``monitor``. ``os.killpg`` is recorded, never sent: the stubbed
    runner's pid is not a real process group."""
    from tt_device_mcp.health.monitors.subproc import ABORT_POLL_SEC

    clock = _Clock()
    monkeypatch.setattr(mon.time, "monotonic", clock)
    m = HealthMonitor(health_deps)
    latch = {"value": {}}
    hit_at = [0.0]
    signals: list = []
    health_deps.fabric_ramp_latch = lambda: latch["value"]
    health_deps.quiesce_readers = lambda what, log: contextlib.nullcontext()

    def killpg(pgid, sig):
        signals.append((pgid, int(sig)))

    monkeypatch.setattr(mon.os, "killpg", killpg)

    def build(abort_calls, plan, proc_returncode=None):
        """A fabric.check stub that calls abort() per the plan: (kind, seconds) tuples where
        kind is 'hit' (the latch holds a burst) or 'quiet' (latch empty); each plan second is
        two abort polls on the fake clock, as run_probe would poll them. ``proc_returncode``
        makes the tracked process one that already exited."""

        async def check(argv, env, *, timeout_sec, track, terminate, cwd, abort):
            proc = _Proc()
            if proc_returncode is not None:
                proc.returncode = proc_returncode
            track(proc)
            for kind, secs in plan:
                if kind == "hit":
                    hit_at[0] += 1.0  # a fresh burst latches a fresh "at": the watch clears
                    # the latch when the rise leaves its window, so a re-latch always moves it.
                    latch["value"] = {
                        "why": "corrected-AER rise on a chip endpoint (chip 13 0000:02:00.0 +2 in 2s)",
                        "at": 100.0 + hit_at[0],
                    }
                else:
                    latch["value"] = {}
                for _ in range(int(secs / ABORT_POLL_SEC)):
                    clock.t += ABORT_POLL_SEC
                    abort_calls.append(abort())
                    if abort_calls[-1]:
                        return 0, "all links ok"  # run_probe stops polling once abort says why
            return 0, "all links ok"

        return check

    return m, build, monkeypatch, signals


def _wire(monkeypatch, m, check, ramp_events):
    monkeypatch.setattr(m, "_fabric_check_cmd", lambda: "")
    monkeypatch.setattr(m, "_begin_action_row", lambda *a, **k: None)
    monkeypatch.setattr(m, "_write_action_log", lambda *a, **k: None)
    monkeypatch.delenv("TTDEV_FABRIC_DESCRIPTOR", raising=False)
    import tt_device_mcp.health.monitors.fabric as fabric_mod

    monkeypatch.setattr(fabric_mod, "build_command", lambda descriptor=True: (["rcv"], {}))
    monkeypatch.setattr(fabric_mod, "check", check)
    patch_health_event(monkeypatch, lambda kind, **f: ramp_events.append((kind, f)))
    # monitor.py's own health_event binding (spec 03 I118 events fire from the abort closure)
    monkeypatch.setattr(mon, "health_event", lambda kind, **f: ramp_events.append((kind, f)))


def _ramp_events_wire(monkeypatch, m, check, ramp_events):
    """_wire plus the AER/temps stubs the record tests need: a snapshot that advances a
    per-call counter chip "13" by a fixed delta, and a stable start/end temp pair."""
    _wire(monkeypatch, m, check, ramp_events)
    from tt_device_mcp.health.monitors import pcie_aer

    calls = {"n": 0}

    def snapshot(suspect=()):
        calls["n"] += 1
        return {"13": {"chip": 13, "aer": {"cor": calls["n"]}, "rp_aer": {"cor": calls["n"] * 2}}}

    def delta(before, after):
        return [{"chip": 13, "rp_aer": {"cor": 1}}] if before is not None else []

    monkeypatch.setattr(pcie_aer, "snapshot", snapshot)
    monkeypatch.setattr(pcie_aer, "delta", delta)
    monkeypatch.setattr(pcie_aer, "totals", lambda rows: {"chips": len(rows)})
    monkeypatch.setattr(m, "_asic_temps", lambda: {"13": 41.0})
    return calls


@pytest.mark.asyncio
async def test_a_pause_resumes_after_quiet(check_env):
    """First hit SIGSTOPs the child, quiet resumes it, the run passes normally."""
    m, build, monkeypatch, signals = check_env
    abort_calls, ramp_events = [], []
    check = build(abort_calls, [("hit", 1.0), ("quiet", 4.0)])
    _wire(monkeypatch, m, check, ramp_events)
    ok, detail = await m.verify_fabric_health(60)
    assert ok is True, detail
    kinds = [k for k, _ in ramp_events]
    assert "fabric_ramp_paused" in kinds and "fabric_ramp_resumed" in kinds, ramp_events
    assert abort_calls[-1] == "", "the run went on to its verdict"
    assert (4242, signal.SIGSTOP) in signals and (4242, signal.SIGCONT) in signals, signals


def _assert_aborted(ok, detail, signals, events, m):
    """An aborted ramp is a FAIL with its own cause, and its group is killed, not left stopped."""
    assert ok is False, "an aborted run is a failure, never a pass or a no-verdict"
    assert "FAILED" in detail and "aborted on corrected-AER burst" in detail, detail
    assert m.last_fabric_ok is False, "no pass is recorded"
    assert (4242, signal.SIGKILL) in signals, signals
    last_stop = max(i for i, s in enumerate(signals) if s[1] == signal.SIGSTOP)
    assert last_stop < signals.index((4242, signal.SIGKILL)), "the group ends killed, never left stopped"
    aborted = [f for k, f in events if k == "fabric_check_aborted"]
    assert aborted and aborted[0]["cause"] == "aer_ramp_abort", events
    assert "pci_wedged" not in str(events), "the abort is not the PCI-wedged path"
    assert "power cycle" not in str(aborted), aborted


@pytest.mark.asyncio
async def test_a_new_burst_while_paused_aborts_the_check(check_env):
    m, build, monkeypatch, signals = check_env
    abort_calls, ramp_events = [], []
    check = build(abort_calls, [("hit", 1.0), ("quiet", 0.5), ("hit", 1.0)])
    _wire(monkeypatch, m, check, ramp_events)
    ok, detail = await m.verify_fabric_health(60)
    _assert_aborted(ok, detail, signals, ramp_events, m)


@pytest.mark.asyncio
async def test_a_pause_past_the_budget_aborts(check_env):
    m, build, monkeypatch, signals = check_env
    abort_calls, ramp_events = [], []
    check = build(abort_calls, [("hit", AER_RAMP_PAUSE_MAX_SEC + 3)])
    _wire(monkeypatch, m, check, ramp_events)
    ok, detail = await m.verify_fabric_health(60)
    _assert_aborted(ok, detail, signals, ramp_events, m)


@pytest.mark.parametrize("quiet_sec, resumes", [(2.0, False), (3.0, True)])
@pytest.mark.asyncio
async def test_quiet_is_timed_from_the_last_rise_not_the_pause_start(check_env, quiet_sec, resumes):
    """A rise that kept showing for 3 s resumes only once the endpoint has been quiet for the quiet span
    after that last rise, not after the pause began."""
    m, build, monkeypatch, signals = check_env
    abort_calls, ramp_events = [], []
    check = build(abort_calls, [("hit", 3.0), ("quiet", quiet_sec)])
    _wire(monkeypatch, m, check, ramp_events)
    await m.verify_fabric_health(60)
    assert ("fabric_ramp_resumed" in [k for k, _ in ramp_events]) is resumes, ramp_events


@pytest.mark.asyncio
async def test_an_abort_never_lifts_a_hold(check_env, tmp_path, clear_job_state):
    """A device held after a failed check stays held when the real gate's next full check is aborted
    by the ramp: the hold and its episode stand, nothing is released, the group is killed and the
    journalled cause is the ramp abort."""
    m, build, monkeypatch, signals = check_env
    _isolate(monkeypatch, tmp_path)
    _watchdog(monkeypatch)
    _open_hold(monkeypatch, "missing port (topology mismatch)", 200)
    since = srv.device_hold_episode_since
    assert srv.device_hold_logged and since, "the device is held"
    _gate_passes(monkeypatch, tmp_path)  # the broker the gate runs on, its other probes healthy
    abort_calls, ramp_events, verdicts = [], [], []
    check = build(abort_calls, [("hit", 1.0), ("quiet", 0.5), ("hit", 1.0)])

    async def verify(expected, log, run_fabric=True, **_):
        """The gate's verify with the real fabric check in it: its verdict is the aborted check's."""
        ok, detail = await m.verify_fabric_health(60)
        verdicts.append(ok)
        # as HealthMonitor.update folds it: a failed fabric observation makes the pass unhealthy
        return ok is True, {"snapshot": {"ok": True}, "fabric": {"ok": ok, "detail": detail}}

    patch_recovery(monkeypatch, "_verify_device", verify)
    _wire(monkeypatch, m, check, ramp_events)
    await srv._device_health_gate(None, phase="post-job", run_fabric=True, force_fabric=True)

    assert verdicts == [False], "the gate's check was the aborted one"
    assert srv.device_hold_logged and srv.device_hold_episode_since == since, "the hold stands"
    assert srv.fsm.state is not ServerState.HEALTHY, "no lift"
    assert "device_released" not in [k for k, _ in ramp_events], ramp_events
    assert (4242, signal.SIGKILL) in signals, signals
    aborted = [f for k, f in ramp_events if k == "fabric_check_aborted"]
    assert aborted and aborted[0]["cause"] == "aer_ramp_abort" and "pci_wedged" not in str(ramp_events)


@pytest.mark.asyncio
async def test_a_dead_traffic_child_latches_no_pause(check_env):
    """A first hit on an already-finished child sends no SIGSTOP and latches no pause state."""
    m, build, monkeypatch, signals = check_env
    abort_calls, ramp_events = [], []
    check = build(abort_calls, [("hit", 1.0), ("quiet", 1.0)], proc_returncode=0)
    _wire(monkeypatch, m, check, ramp_events)
    ok, detail = await m.verify_fabric_health(60)
    assert ok is True, detail
    assert not [s for s in signals if s[1] == signal.SIGSTOP], signals
    assert "fabric_ramp_paused" not in [k for k, _ in ramp_events], ramp_events


@pytest.mark.asyncio
async def test_the_aer_record_marks_the_checks_own_window(check_env):
    """Two checks back to back: each record carries that run's snapshot, not the previous
    run's — the stale-baseline defect this test pins (I118)."""
    m, build, monkeypatch, signals = check_env
    abort_calls, ramp_events = [], []
    check = build(abort_calls, [("quiet", 0.5)])
    calls = _ramp_events_wire(monkeypatch, m, check, ramp_events)
    ok, _ = await m.verify_fabric_health(60)
    assert ok is True
    recs = [f for k, f in ramp_events if k == "fabric_check_aer"]
    assert len(recs) == 1, "one record per check"
    assert recs[0]["chips"], "the delta row is present"
    assert recs[0]["no_baseline"] is False and "13" in str(recs[0]["chips"])
    first_calls = calls["n"]
    ok, _ = await m.verify_fabric_health(60)  # a second check with a fresh baseline
    recs = [f for k, f in ramp_events if k == "fabric_check_aer"]
    assert len(recs) == 2 and calls["n"] > first_calls, "the second check snapshotted again"
    assert recs[1]["temps_start"] == {"13": 41.0} and recs[1]["temps_end"] == {"13": 41.0}


@pytest.mark.asyncio
async def test_a_record_with_no_baseline_says_so(check_env):
    """A check that exits before its run starts still records, flagged no-baseline."""
    m, build, monkeypatch, signals = check_env
    abort_calls, ramp_events = [], []
    check = build(abort_calls, [("quiet", 0.5)])
    _ramp_events_wire(monkeypatch, m, check, ramp_events)
    import tt_device_mcp.health.monitors.pcie_aer as pa

    monkeypatch.setattr(pa, "snapshot", lambda suspect=(): None)  # the body gets no baseline
    await m._verify_fabric_health_timed(60)
    recs = [f for k, f in ramp_events if k == "fabric_check_aer"]
    assert len(recs) == 1 and recs[0]["no_baseline"] is True and recs[0]["chips"] == []


@pytest.mark.asyncio
async def test_an_interrupted_check_records_against_its_own_baseline(check_env):
    """A check cancelled mid-run still writes its AER record, with its run's baseline."""
    m, build, monkeypatch, signals = check_env
    ramp_events = []

    async def cancelled(argv, env, *, timeout_sec, track, terminate, cwd, abort):
        raise asyncio.CancelledError()

    _ramp_events_wire(monkeypatch, m, cancelled, ramp_events)
    monkeypatch.setattr(mon, "_journal_fabric_interrupted", lambda *a, **k: None)
    m.check_phase = "post-job"
    with pytest.raises(asyncio.CancelledError):
        await m._verify_fabric_health_timed(60)
    recs = [f for k, f in ramp_events if k == "fabric_check_aer"]
    assert len(recs) == 1 and recs[0]["interrupted"] is True and recs[0]["phase"] == "post-job", recs
    assert recs[0]["no_baseline"] is False and recs[0]["chips"], "recorded against its own baseline"


def test_asic_temps_reads_only_the_hwmon_temp_and_skips_blocked_chips(monkeypatch, tmp_path):
    """No chip snapshot: one temperature file per chip, and a read-blocked chip is not read at all."""
    for idx, temp in (("0", "41500"), ("1", "50000")):
        hw = tmp_path / f"tenstorrent!{idx}" / "device" / "hwmon" / "hwmon0"
        hw.mkdir(parents=True)
        (hw / "temp1_input").write_text(temp)
    monkeypatch.setattr(pci, "SYSFS_CLASS_DIR", tmp_path)
    monkeypatch.setattr(pci, "_hwmon_dir", lambda dev: dev / "hwmon" / "hwmon0")
    monkeypatch.setattr(pci.chip_state, "read_blocked", lambda idx: idx == "1")
    monkeypatch.setattr(pci, "chip_snapshot", lambda *a, **k: pytest.fail("a full chip snapshot was read"))
    assert pci.asic_temps() == {"0": 41.5}


@pytest.mark.asyncio
async def test_an_aborted_ramp_with_the_mesh_reset_off_reaches_no_reset(check_env, tmp_path, clear_job_state):
    """With TT_DEVICE_MCP_MESH_RESET_OFF=1 the ramp's abort is a failed full check on a hold, and the hold's rung and
    recheck never launch a tray reset (spec 04 I76 over 03 I118): the rung is refused at the funnel (the hold stays
    RECOVERING, never DOWN), the aborted recheck keeps it, and only a later passing full check lifts it."""
    m, build, monkeypatch, signals = check_env
    abort_calls, ramp_events, verdicts = [], [], []
    _idle_hold(monkeypatch, tmp_path, PASS, why=srv.FABRIC_RELIFT_WHY, dirty=True, latched=True)

    async def observe(expected, log, **kw):
        """The gate's full check with the real fabric check in it: its verdict is the ramp's."""
        ok, detail = await m.verify_fabric_health(60)
        verdicts.append(ok)
        return ok is True, {"snapshot": {"ok": True}, "fabric": {"ok": ok, "detail": detail}}

    monkeypatch.setattr(srv.fsm, "observe", observe)
    monkeypatch.setattr(srv, "device_hold_episode_since", datetime.now().isoformat())
    monkeypatch.setattr(srv, "read_heartbeats", lambda **kw: {str(i): 100 for i in range(32)})
    monkeypatch.setenv("TT_DEVICE_MCP_RESET_MODE", "galaxy")
    launched = _unstub(monkeypatch)  # the real reset funnel back in; only the process launch is recorded
    funnel_calls = []
    real_funnel = srv.recovery_mechanism.reset_with_quiesce

    async def funnel(argv, *a, **k):
        funnel_calls.append(list(argv))
        return await real_funnel(argv, *a, **k)

    async def no_cycle(*a, **k):
        raise AssertionError("a host power cycle was requested on a host with the mesh reset off")

    monkeypatch.setattr(srv.recovery_mechanism, "reset_with_quiesce", funnel)
    monkeypatch.setattr(srv, "_auto_power_cycle_host", no_cycle)

    async def rung():
        """The hold's rung, then its outcome folded as the gate folds it: the funnel refuses, the hold stays."""
        outcome = await srv.galaxy_recovery.escalate(
            "present",
            list(range(32)),
            32,
            lambda msg: None,
            measured_fault=True,
            stand_down=srv._startup_verify_owns_hold,
        )
        srv._fold_rung_outcome(outcome, lambda msg: None)
        assert srv.fsm.state is ServerState.RECOVERING and srv._mesh_reset_off_recheck_armed()

    await rung()

    # The recheck's full check is aborted by the ramp: a failed check, the group killed, the hold kept.
    _wire(monkeypatch, m, build(abort_calls, [("hit", 1.0), ("quiet", 0.5), ("hit", 1.0)]), ramp_events)
    await srv._attempt_mesh_reset_off_recheck()
    assert verdicts == [False], "the recheck's check was the aborted one"
    assert (4242, signal.SIGKILL) in signals, signals
    assert srv.fsm.state is ServerState.RECOVERING
    assert "device_relift" not in [k for k, _ in ramp_events], ramp_events

    await rung()  # the hold that follows the abort goes to its rung again: refused, still held

    # A later recheck whose ramp stays quiet passes the full check and lifts the hold, still with no reset.
    monkeypatch.setattr(srv, "_mesh_reset_off_recheck_monotonic", 0.0)
    _wire(monkeypatch, m, build(abort_calls, [("quiet", 2.0)]), ramp_events)
    await srv._attempt_mesh_reset_off_recheck()
    assert verdicts == [False, True] and srv.fsm.state is ServerState.HEALTHY
    assert funnel_calls, "the rung did reach the reset funnel, which refused it"
    assert launched == [] and not _mesh_launches(launched), "no process of any reset was launched on the way"
