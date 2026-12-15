# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Spec 01 I76: a preempt cut that ended at SIGTERM takes a quick after-cut check instead of the reset (where the
core-state check runs), and a cut waits up to PREEMPT_RESET_WAIT_SEC for a chip reset running in the job's own tree.

The gate tests run the real probe pass on the kill-reset tests' 32-chip mesh (leaf probes stubbed)."""

import asyncio
import os
import signal
import stat
import subprocess
import threading
import types

import pytest

from tests.conftest import fsm_dirty, fsm_healthy, patch_health_event
from tests.test_eth_timeout_retry import ADVANCING, FROZEN, mesh  # noqa: F401 (fixture)
from tests.test_job_kill_reset import runner_env  # noqa: F401 (fixture)
from tests.test_kill_reset_deferred import _named, _recording_notes
from tests.test_preemptable import _ManualClock, _preempt, _readopted, _recording_dirty, _waiting_job, _witness
from tt_device_mcp import constants, job_reap
from tt_device_mcp import server as srv
from tt_device_mcp.fsm import ServerState
from tt_device_mcp.health.core import Verdict
from tt_device_mcp.health.monitors import eth

RESET = [["tt-smi", "-glx_reset"]]
CORES_OK = {"state": "ok", "chips": 32, "cores": 4480, "not_done": 0, "ms": 120}
CORES_RUNNING = {"state": "hit", "chips": 32, "cores": 4480, "not_done": 3, "ms": 900}
HB_OK = (Verdict.HEALTHY, "32 chips ticking", {"stalled": []})
HB_FROZEN = (Verdict.UNHEALTHY, "chip 5 heartbeat not advancing", {"stalled": ["5"]})


@pytest.fixture
def cut(monkeypatch, mesh):  # noqa: F811
    """The 32-chip mesh with every reading of the quick check healthy: chips present, ARC ok, chip and eth heartbeats
    advancing, every core idle."""
    mon = srv.health_monitor
    monkeypatch.setattr(mon, "last_core_state", None)
    monkeypatch.setattr(srv, "POST_KILL_SETTLE_SEC", 0)
    monkeypatch.setattr(srv, "heartbeat_supported", lambda: True)
    mesh["hb"] = HB_OK
    monkeypatch.setattr(srv, "heartbeat_verdict", lambda expected: mesh["hb"])
    mesh["core"] = CORES_OK
    mesh["eth"] = ADVANCING

    async def eth_read(timeout_sec=None, *, core_job=None):
        mesh["eth_reads"] += 1
        mon.last_core_state = mesh["core"] if core_job is not None else None
        return mesh["eth"]

    monkeypatch.setattr(mon, "verify_eth_heartbeat", eth_read)
    rows = []

    def record(name, *a, **k):
        mesh["events"].append(name)
        rows.append((name, k))

    patch_health_event(monkeypatch, record)
    mesh["rows"] = rows
    return mesh


def _cut_job(
    mesh,  # noqa: F811
    *,
    job_id="9",
    clean=True,
    in_reset=False,
    quick=True,
    episode="own",
    sigterm=None,
    debt_before=False,
):
    """The mesh after the broker's preempt kill of job ``job_id``: the job's own end opened its episode (``episode``
    "own"), it owes the kill debt, and the runner noted the end with ``quick`` (its cut_quick verdict)."""
    job = srv.Job(id=job_id, owner="alice", workspace="/w", command="pytest", queued_at="")
    job.status = srv.JobStatus.PREEMPTED
    job.stopped_clean = clean
    job.cut_sigterm = clean if sigterm is None else sigterm  # a SIGKILLed cut is no SIGTERM cut
    job.cut_in_reset = in_reset
    srv.jobs[job_id] = job
    if episode == "own":
        fsm_dirty(srv, f"job {job_id} ended preempted", job={"id": job_id})
    elif episode == "other":  # an older episode of another job
        fsm_dirty(srv, "job 1 ended killed", job={"id": "1"})
    elif episode == "hold":  # an affirmative hold, owing no reset
        fsm_dirty(srv, "fabric could not run", why="fabric_unverified", dirty=False)
    srv._owe_kill_reset(f"job {job_id} preempted")
    srv._note_kill_reset_job(
        {
            "job_id": job_id,
            "end": "preempted",
            "stop_requested": True,
            "survivors": [],
            "exited_at": srv.time.monotonic(),
            "cut_quick": quick,
            "debt_before": debt_before,
        }
    )
    return job


async def _gate(core_job=True):
    await srv._device_health_gate(
        None, phase="post-job", run_fabric=False, core_job=eth.CoreStateJob() if core_job else None
    )


def _failed(mesh):  # noqa: F811
    return _named(mesh["rows"], "cut_quick_check_failed")


# ---------------------------------------------------------------- (A) the quick check passes: no reset


@pytest.mark.asyncio
async def test_healthy_chips_and_idle_cores_after_a_cut_take_no_reset_and_no_fabric_pass(cut):
    _cut_job(cut)
    await _gate()
    assert cut["resets"] == [], "no reset after a cut that leaves healthy chips"
    assert cut["fabric"] == [], "no fabric pass either"
    assert cut["eth_reads"] >= 1, "the eth heartbeat was read"
    text = cut["log"].text()
    assert (
        "CLEAN-GATE job 9 cut: after-cut check passed (32 chips, heartbeats, eth heartbeats, cores idle): no reset"
        in text
    )
    passed = _named(cut["rows"], "cut_quick_check_passed")
    assert len(passed) == 1 and passed[0]["job"] == "9"
    assert not _failed(cut) and "kill_mesh_reset" not in cut["events"]
    assert srv.fsm.state is ServerState.HEALTHY, "the cut's own episode is closed"
    assert srv._kill_reset_debt() == "" and not srv._device_unavailable_for_tenant()
    assert srv._dispatch_reset_spent is False, "no reset spent the per-episode reset latch"


# ---------------------------------------------------------------- (A) each failing condition: reset, then the full check


async def _resets_then_checks(cut, why):  # noqa: F811
    await _gate()
    failed = _failed(cut)
    assert len(failed) == 1 and why in failed[0]["why"], failed
    assert not _named(cut["rows"], "cut_quick_check_passed")
    assert "CLEAN-GATE job 9 cut: after-cut check passed" not in cut["log"].text()
    assert cut["resets"], "a failed after-cut check keeps the reset"
    assert cut["fabric"] and min(cut["fabric"]) >= 1, "the full check, fabric included, ran after the reset"


async def _failed_check_ladder(cut, why):  # noqa: F811
    """A chip that is missing or an ARC that is not healthy is not the present-mesh reset's fault class: the failed-check
    ladder (the chip's own rung) takes the device, as it does without the quick check."""
    await _gate()
    failed = _failed(cut)
    assert len(failed) == 1 and why in failed[0]["why"], failed
    assert not _named(cut["rows"], "cut_quick_check_passed")
    assert "CLEAN-GATE job 9 cut: after-cut check passed" not in cut["log"].text()
    assert "kill_mesh_reset" not in cut["events"]
    assert srv.fsm.state is not ServerState.HEALTHY, "never released as a clean cut"


@pytest.mark.asyncio
async def test_a_missing_chip_keeps_the_failed_check_ladder(cut):
    cut["snapshot"] = (False, "31 of 32 chips enumerated")
    _cut_job(cut)
    await _failed_check_ladder(cut, "chip(s) present with ARC healthy")


@pytest.mark.asyncio
async def test_an_arc_that_is_not_healthy_keeps_the_failed_check_ladder(cut):
    cut["snapshot"] = (False, "chip 7: ARC not responding")
    _cut_job(cut)
    await _failed_check_ladder(cut, "chip(s) present with ARC healthy")


@pytest.mark.asyncio
async def test_a_frozen_chip_heartbeat_keeps_the_failed_check_ladder(cut):
    cut["hb"] = HB_FROZEN
    _cut_job(cut)
    await _failed_check_ladder(cut, "chip heartbeats advancing")


@pytest.mark.asyncio
async def test_a_core_still_running_keeps_the_reset_and_the_full_check(cut):
    cut["core"] = CORES_RUNNING
    _cut_job(cut)
    await _resets_then_checks(cut, "no core still running")


@pytest.mark.asyncio
async def test_an_unsupported_chip_heartbeat_is_no_pass(cut, monkeypatch):
    monkeypatch.setattr(srv, "heartbeat_supported", lambda: False)
    _cut_job(cut)
    await _resets_then_checks(cut, "chip heartbeats advancing")


@pytest.mark.asyncio
async def test_a_frozen_eth_heartbeat_is_no_pass_and_keeps_todays_hold(cut):
    cut["eth"] = FROZEN
    _cut_job(cut)
    await _gate()
    failed = _failed(cut)
    assert len(failed) == 1 and "eth heartbeats advancing" in failed[0]["why"], failed
    assert not _named(cut["rows"], "cut_quick_check_passed")
    assert cut["resets"] == [] and cut["fabric"] == [], "a frozen core is held, never reset or sent traffic"
    assert srv.fsm.state is ServerState.RECOVERING


@pytest.mark.asyncio
async def test_an_eth_read_with_no_verdict_is_no_pass(cut):
    cut["eth"] = (None, "skipped (eth-heartbeat read could not check): probe exited 1")
    _cut_job(cut)
    await _resets_then_checks(cut, "eth heartbeats advancing")


@pytest.mark.asyncio
async def test_a_cut_that_needed_sigkill_keeps_the_reset_and_the_full_check(cut):
    _cut_job(cut, clean=False)
    await _gate()
    assert not _named(cut["rows"], "cut_quick_check_passed") and "cut_quick_check_failed" not in cut["events"]
    assert cut["resets"], "SIGKILL is not a cut the quick check covers: the reset stays"
    assert cut["fabric"] and min(cut["fabric"]) >= 1
    assert srv._kill_reset_debt() == ""


@pytest.mark.asyncio
async def test_a_cut_that_was_resetting_chips_keeps_the_reset_and_the_full_check(cut):
    _cut_job(cut, in_reset=True)
    await _gate()
    assert not _named(cut["rows"], "cut_quick_check_passed") and "cut_quick_check_failed" not in cut["events"]
    assert "kill_reset_deferred" not in cut["events"], "no full check first: the reset comes first"
    assert cut["resets"], "a job that was resetting chips never takes the quick check or the deferral"
    assert cut["fabric"] and min(cut["fabric"]) >= 1


@pytest.mark.asyncio
async def test_a_device_that_already_owed_a_reset_keeps_it(cut):
    """The runner notes quick=False when a debt was open before this job's cut."""
    _cut_job(cut, quick=False)
    await _gate()
    assert not _named(cut["rows"], "cut_quick_check_passed")
    assert cut["resets"] or cut["fabric"], "today's path ran: the deferral's full check or the reset"
    assert "CLEAN-GATE job 9 cut: after-cut check passed" not in cut["log"].text()


@pytest.mark.asyncio
@pytest.mark.parametrize("episode", ["other", "hold"])
async def test_a_device_that_was_already_held_or_dirty_keeps_the_reset(cut, episode):
    _cut_job(cut, episode=episode)
    await _gate()
    assert not _named(cut["rows"], "cut_quick_check_passed")
    assert "CLEAN-GATE job 9 cut: after-cut check passed" not in cut["log"].text()
    assert cut["resets"] or cut["fabric"] or srv.fsm.state is not ServerState.HEALTHY


# ---------------------------------------------------------------- (A) where the core-state check is off: today's path


@pytest.mark.asyncio
async def test_with_the_operators_own_eth_command_the_cut_takes_todays_path(cut, monkeypatch):
    monkeypatch.setenv("TT_DEVICE_MCP_ETH_HEARTBEAT_CMD", "/opt/x/eth-heartbeat")
    assert srv.health_monitor.core_state_enabled() is False
    _cut_job(cut)
    await _gate()
    assert not _named(cut["rows"], "cut_quick_check_passed") and "cut_quick_check_failed" not in cut["events"]
    assert len(_named(cut["rows"], "kill_reset_deferred")) == 1, "today's deferral: full check first"
    assert cut["fabric"] == [0], "the full check ran its fabric pass"
    assert "CLEAN-GATE job 9 cut: after-cut check passed" not in cut["log"].text()


@pytest.mark.asyncio
async def test_with_no_core_state_read_asked_for_the_cut_takes_todays_path(cut):
    assert srv.health_monitor.core_state_enabled() is True
    _cut_job(cut)
    await _gate(core_job=False)
    assert not _named(cut["rows"], "cut_quick_check_passed") and "cut_quick_check_failed" not in cut["events"]
    assert cut["fabric"] == [0], "today's deferral ran its full check"


@pytest.mark.asyncio
async def test_a_cut_in_a_chip_reset_keeps_todays_deferral_where_the_check_is_off(cut, monkeypatch):
    monkeypatch.setenv("TT_DEVICE_MCP_ETH_HEARTBEAT_CMD", "/opt/x/eth-heartbeat")
    assert srv.health_monitor.core_state_enabled() is False
    _cut_job(cut, in_reset=True)
    await _gate()
    assert len(_named(cut["rows"], "kill_reset_deferred")) == 1, "check off: nothing changes, the full check goes first"


@pytest.mark.asyncio
async def test_a_passing_cut_check_releases_through_the_ordinary_release_and_a_pci_latch_refuses_it(cut, monkeypatch):
    latch = types.SimpleNamespace(latched=True, clear=lambda why: False, pending=lambda: "write to 0000:01:00.0")
    monkeypatch.setattr(srv, "PCI_WRITER", latch)
    _cut_job(cut)
    await _gate()
    assert srv.fsm.state is not ServerState.HEALTHY, "a blocked PCI write still holds the device"
    assert not _named(cut["rows"], "cut_quick_check_passed") and not _failed(cut)
    assert cut["resets"] == [] and "CLEAN-GATE job 9 cut: after-cut check passed" not in cut["log"].text()
    assert srv._cut_episode_release == "", "the exemption lasts only inside the release"


@pytest.mark.asyncio
async def test_a_hold_opened_between_the_cut_check_and_the_release_stays_held(cut, monkeypatch):
    release = srv._release_cut_episode

    def release_after_another_hold_opened(job_id):
        fsm_dirty(srv, "fabric could not run", why="fabric_unverified", dirty=False)
        return release(job_id)

    monkeypatch.setattr(srv, "_release_cut_episode", release_after_another_hold_opened)
    _cut_job(cut)
    await _gate()
    assert srv.fsm.state is not ServerState.HEALTHY and srv.fsm.record.why == "fabric_unverified"
    assert not _named(cut["rows"], "cut_quick_check_passed")
    assert "CLEAN-GATE job 9 cut: after-cut check passed" not in cut["log"].text()
    assert srv._cut_episode_release == ""


def test_the_cut_exemption_lifts_no_episode_but_the_cut_jobs_own(cut, monkeypatch):
    monkeypatch.setenv("TT_DEVICE_MCP_FABRIC_CHECK_CMD", "/opt/x/fabric-check")  # a host where the fabric pass runs
    fsm_dirty(srv, "job 1 ended killed", job={"id": "1"})
    assert srv._release_cut_episode("9") is False, "another job's episode is no cut's own"
    assert srv.fsm.state is not ServerState.HEALTHY
    srv._cut_episode_release = "9"
    try:
        assert srv._hold_lift_unproven(), "with the exemption set for job 9, job 1's episode still needs the full pass"
        assert srv._clear_device_dirty(verified=True, why="test") is False
    finally:
        srv._cut_episode_release = ""
    assert srv.fsm.record.why == "job_killed" and srv.fsm.state is not ServerState.HEALTHY
    assert _named(cut["rows"], "hold_lift_refused")


# ---------------------------------------------------------------- the runner's verdict on a cut


@pytest.mark.asyncio
async def test_the_runner_marks_an_unwitnessed_sigterm_cut_as_a_quick_check_candidate(monkeypatch, clear_job_state):
    notes = _recording_notes(monkeypatch)
    _witness(monkeypatch, clean=True, ok=False, why="cannot subscribe to process events")
    job, sent, gate, dirty, owed = await _preempt(monkeypatch, "961", "sleep 60", kill_grace=5)
    assert sent and signal.SIGKILL not in sent, sent
    assert [(n["job_id"], n["cut_quick"]) for n in notes] == [("961", True)]


@pytest.mark.asyncio
async def test_the_runner_marks_a_cut_after_an_open_debt_as_no_candidate(monkeypatch, clear_job_state):
    notes = _recording_notes(monkeypatch)
    _witness(monkeypatch, clean=True, ok=False, why="cannot subscribe to process events")
    srv._owe_kill_reset("job 1 timeout")  # a debt open before this job's cut
    job, sent, gate, dirty, owed = await _preempt(monkeypatch, "962", "sleep 60", kill_grace=5)
    assert [(n["job_id"], n["cut_quick"]) for n in notes] == [("962", False)]


@pytest.mark.asyncio
async def test_the_runner_marks_a_cut_after_an_open_episode_as_no_candidate(monkeypatch, clear_job_state):
    notes = _recording_notes(monkeypatch)
    _witness(monkeypatch, clean=True, ok=False, why="cannot subscribe to process events")
    fsm_healthy(srv)  # the pre-job gate would clear an episode from before the job: it opens while the job runs

    def episode():
        fsm_dirty(srv, "job 1 ended killed", job={"id": "1"})

    job, sent, gate, dirty, owed = await _preempt(monkeypatch, "963", "sleep 60", kill_grace=5, while_running=episode)
    assert [(n["job_id"], n["cut_quick"]) for n in notes] == [("963", False)]


async def _cut_by_the_runner(cut, monkeypatch, job_id, *, command="sleep 60", kill_grace=5, **witness):  # noqa: F811
    """The real runner cuts a preemptable job; its recorded end then feeds the real post-job gate of the 32-chip mesh,
    the way the broker's own gate follows the runner. Returns the job and the end the runner noted."""
    notes = _recording_notes(monkeypatch)
    _witness(monkeypatch, **witness)
    fsm_healthy(srv)
    real_owe = srv._owe_kill_reset  # _preempt records the runner's debt instead of opening it: the gate needs it open
    job, sent, gate, dirty, owed = await _preempt(monkeypatch, job_id, command, kill_grace=kill_grace)
    monkeypatch.setattr(srv, "_owe_kill_reset", real_owe)
    assert len(notes) == 1 and notes[0]["job_id"] == job_id, notes
    srv.jobs.pop(job_id, None)
    _cut_job(
        cut,
        job_id=job_id,
        clean=job.stopped_clean,
        sigterm=job.cut_sigterm,
        in_reset=job.cut_in_reset,
        quick=notes[0]["cut_quick"],
        debt_before=notes[0]["debt_before"],
    )
    return job, notes[0], sent


@pytest.mark.asyncio
async def test_a_sigterm_cut_with_a_process_dying_from_the_signal_and_a_passing_check_skips_the_reset(
    cut, monkeypatch, clear_job_state
):
    """The job's process died from the broker's own SIGTERM (the witness is not clean, exit 143): that is the job ending
    on SIGTERM. The quick check passes: released, no reset, no fabric pass."""
    job, note, sent = await _cut_by_the_runner(
        cut, monkeypatch, "981", clean=False, why="pid 4242 of the job died from a signal", signals=[15]
    )
    assert signal.SIGKILL not in sent and job.preempt_clean is False and job.cut_sigterm is True
    assert note["cut_quick"] is True
    await _gate()
    assert cut["resets"] == [] and cut["fabric"] == []
    assert len(_named(cut["rows"], "cut_quick_check_passed")) == 1
    assert srv.fsm.state is ServerState.HEALTHY and srv._kill_reset_debt() == ""


@pytest.mark.asyncio
async def test_the_same_cut_with_the_core_state_not_proven_keeps_the_reset(cut, monkeypatch, clear_job_state):
    job, note, sent = await _cut_by_the_runner(
        cut, monkeypatch, "982", clean=False, why="pid 4242 of the job died from a signal", signals=[15]
    )
    assert note["cut_quick"] is True
    cut["core"] = None  # the eth read returned with no core-state fact
    await _gate()
    assert not _named(cut["rows"], "cut_quick_check_passed")
    failed = _failed(cut)
    assert len(failed) == 1 and "no core still running" in failed[0]["why"], failed
    assert cut["resets"], "an unproven check keeps the reset"
    assert cut["fabric"] and min(cut["fabric"]) >= 1, "and the full check after it"


@pytest.mark.asyncio
async def test_a_cut_that_needed_sigkill_keeps_the_reset_through_the_runner(cut, monkeypatch, clear_job_state):
    job, note, sent = await _cut_by_the_runner(
        cut, monkeypatch, "983", command="trap '' INT TERM; sleep 60", kill_grace=1, clean=True, status=0, signals=[]
    )
    assert signal.SIGKILL in sent and job.stopped_clean is False and job.cut_sigterm is False
    assert note["cut_quick"] is False
    await _gate()
    assert not _named(cut["rows"], "cut_quick_check_passed") and not _failed(cut)
    assert cut["resets"] and cut["fabric"] and min(cut["fabric"]) >= 1


@pytest.mark.asyncio
async def test_a_cut_that_was_resetting_chips_keeps_the_reset_through_the_runner(cut, monkeypatch, clear_job_state):
    async def reset_still_running(job_id, pid, scope, tag):
        srv.jobs[job_id].cut_in_reset = True

    monkeypatch.setattr(srv, "_wait_out_chip_reset", reset_still_running)
    job, note, sent = await _cut_by_the_runner(
        cut, monkeypatch, "984", clean=False, why="pid 4242 of the job died from a signal", signals=[15]
    )
    assert job.cut_in_reset is True and note["cut_quick"] is False
    await _gate()
    assert not _named(cut["rows"], "cut_quick_check_passed") and not _failed(cut)
    assert "kill_reset_deferred" not in cut["events"]
    assert cut["resets"] and cut["fabric"] and min(cut["fabric"]) >= 1


@pytest.mark.asyncio
async def test_a_debt_before_the_cut_takes_no_quick_check_through_the_runner(cut, monkeypatch, clear_job_state):
    srv._owe_kill_reset("job 1 timeout")
    job, note, sent = await _cut_by_the_runner(
        cut, monkeypatch, "985", clean=False, why="pid 4242 of the job died from a signal", signals=[15]
    )
    assert note["cut_quick"] is False and note["debt_before"] is True
    await _gate()
    assert not _named(cut["rows"], "cut_quick_check_passed")
    assert cut["resets"], "the reset stays, and no full check runs ahead of it"
    assert not _named(cut["rows"], "kill_reset_deferred")
    assert "CLEAN-GATE job 985 cut: after-cut check passed" not in cut["log"].text()


@pytest.mark.asyncio
@pytest.mark.parametrize("sig", [9, 11])
async def test_a_process_that_died_from_another_signal_is_no_sigterm_cut(monkeypatch, clear_job_state, sig):
    notes = _recording_notes(monkeypatch)
    _witness(monkeypatch, clean=False, why="pid 4242 of the job died from a signal", signals=[15, sig])
    job, sent, gate, dirty, owed = await _preempt(monkeypatch, "986", "sleep 60", kill_grace=5)
    assert job.cut_sigterm is False
    assert [(n["job_id"], n["cut_quick"]) for n in notes] == [("986", False)]


@pytest.mark.asyncio
async def test_a_witnessed_clean_cut_that_left_a_busy_clock_takes_the_quick_check(monkeypatch, clear_job_state):
    """The busy AI clock a killed job leaves is no exclusion: the debt it opens is the cut's own, and the check's
    reading of the cores decides."""
    notes = _recording_notes(monkeypatch)
    monkeypatch.setattr(srv, "_aiclk_left_busy", lambda *a, **k: {"0": 1350})
    _witness(monkeypatch, clean=True, status=143, signals=[])
    job, sent, gate, dirty, owed = await _preempt(monkeypatch, "987", "sleep 60", kill_grace=5)
    assert job.preempt_clean is True and job.cut_sigterm is True
    assert owed and "busy AI clock" in owed[0], owed
    assert [(n["job_id"], n["cut_quick"]) for n in notes] == [("987", True)]


@pytest.mark.asyncio
async def test_a_busy_clock_cut_passes_the_quick_check_and_releases(cut, monkeypatch, clear_job_state):
    monkeypatch.setattr(srv, "_aiclk_left_busy", lambda *a, **k: {"0": 1350})
    job, note, sent = await _cut_by_the_runner(cut, monkeypatch, "988", clean=True, status=143, signals=[])
    assert note["cut_quick"] is True
    await _gate()
    assert cut["resets"] == [] and cut["fabric"] == []
    assert len(_named(cut["rows"], "cut_quick_check_passed")) == 1
    assert srv.fsm.state is ServerState.HEALTHY


@pytest.mark.asyncio
async def test_a_declined_cut_check_logs_why(cut):
    """A cut whose debt does not take the check names the first condition it missed."""
    _cut_job(cut, clean=False)
    await _gate()
    assert "CLEAN-GATE job 9 cut: no after-cut check (the cut needed SIGKILL" in cut["log"].text()


def test_the_post_kill_holder_rows_name_the_holder(monkeypatch):
    from tt_device_mcp.device_holders import DeviceHolder

    scan = types.SimpleNamespace(
        holders=[DeviceHolder(pid=4242, uid=1234, scoped=False, contained=True)], gaps=[], gap_pids=[], complete=True
    )
    monkeypatch.setattr(srv, "holder_state", lambda pid: "S")
    monkeypatch.setattr(srv, "pid_gap_rows", lambda scan: [])
    monkeypatch.setattr(srv, "_runs_infra_exe", lambda pid, names: False)
    rows = srv._post_kill_blocking_holders(scan)
    assert len(rows) == 1
    row = rows[0]
    assert (row["pid"], row["uid"], row["contained"], row["scoped"], row["infra"]) == (
        4242,
        1234,
        True,
        False,
        False,
    )
    assert row["verdict"] == "holds" and row["telemetry"] is False
    assert "user" not in row, "the poll reads no identity; the wait reads it once, off the loop"


def _holders_after_the_cut(monkeypatch, *, infra, exe):
    """The device scan after the cut finds one process outside the broker holding a device node."""
    from tt_device_mcp.device_holders import DeviceHolder

    scan = types.SimpleNamespace(
        holders=[DeviceHolder(pid=4242, uid=0, scoped=False, contained=False, infra=infra)],
        gaps=[],
        gap_pids=[],
        complete=True,
    )
    monkeypatch.setattr(srv, "enumerate_device_holders", lambda: scan)
    monkeypatch.setattr(srv, "_runs_infra_exe", lambda pid, names: exe in names)
    monkeypatch.setattr(srv, "holder_state", lambda pid: "S")
    monkeypatch.setattr(
        srv, "read_holder_identities", lambda pids: [{"pid": p, "user": "root", "cmdline": exe} for p in pids]
    )
    monkeypatch.setattr(srv, "pid_gap_rows", lambda scan: [])
    monkeypatch.setattr(srv, "POST_KILL_REAP_WAIT_SEC", 0)


@pytest.mark.asyncio
async def test_a_telemetry_reader_holding_the_device_does_not_keep_the_reset(cut, monkeypatch):
    _holders_after_the_cut(monkeypatch, infra=True, exe="tt_telemetry_server")
    _cut_job(cut)
    await _gate()
    assert cut["resets"] == [] and cut["fabric"] == []
    assert len(_named(cut["rows"], "cut_quick_check_passed")) == 1
    assert srv.fsm.state is ServerState.HEALTHY and srv._kill_reset_debt() == ""
    (settle,) = _named(cut["rows"], "post_kill_settle")
    assert settle["route"] == "no_reset", "the reader the wait ignored is no holder left"
    assert [h["pid"] for h in settle["holders"]] == [4242], "the event still names it"
    assert "post_kill_settle: route no_reset" in cut["log"].text()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "infra,exe",
    [
        (False, "python3"),  # a tenant
        (False, "tt_telemetry_server"),  # the name alone is no infrastructure: a tenant uid or scope rules it out
        (True, "some_other_infra_daemon"),  # infrastructure by configuration, not the telemetry reader
    ],
)
async def test_any_other_holder_after_the_cut_keeps_the_reset(cut, monkeypatch, infra, exe):
    _holders_after_the_cut(monkeypatch, infra=infra, exe=exe)
    _cut_job(cut)
    await _gate()
    assert not _named(cut["rows"], "cut_quick_check_passed")
    assert "no after-cut check (a process outside the broker holds a device node: pid 4242" in cut["log"].text()
    assert cut["resets"], "the reset stays"


@pytest.mark.asyncio
@pytest.mark.parametrize("opened", ["hold", "debt"])
async def test_a_hold_or_debt_opened_during_the_post_kill_wait_keeps_the_reset(cut, monkeypatch, opened):
    _cut_job(cut)
    owed = []
    monkeypatch.setattr(srv, "_post_reset_debt", lambda: "a reset owes a fabric pass" if owed else "")
    quiesce = srv._post_kill_quiesce

    async def wait_then_open(expected, log, ignore_telemetry=False):
        out = await quiesce(expected, log, ignore_telemetry=ignore_telemetry)
        if opened == "hold":
            fsm_dirty(srv, "fabric could not run", why="fabric_unverified", dirty=False)
        else:
            owed.append(1)
        return out

    monkeypatch.setattr(srv, "_post_kill_quiesce", wait_then_open)
    await _gate()
    assert not _named(cut["rows"], "cut_quick_check_passed")
    reason = "a chip reset still owes a fabric pass" if opened == "debt" else "another episode or debt is open"
    assert f"CLEAN-GATE job 9 cut: no after-cut check ({reason})" in cut["log"].text()
    assert cut["resets"] or cut["fabric"] or srv.fsm.state is not ServerState.HEALTHY


@pytest.mark.asyncio
async def test_the_settle_wait_skips_a_telemetry_reader_only_when_asked(cut, monkeypatch):
    _holders_after_the_cut(monkeypatch, infra=True, exe="tt_telemetry_server")
    monkeypatch.setattr(srv, "POST_KILL_SETTLE_SEC", 7)
    slept = []

    async def sleep(sec):
        slept.append(sec)

    monkeypatch.setattr(srv.asyncio, "sleep", sleep)
    _cut_job(cut)
    for ignore in (True, False):
        slept.clear()
        out = await srv._post_kill_quiesce(32, lambda msg: None, ignore_telemetry=ignore)
        assert [h["pid"] for h in out["holders"]] == [4242], "the route still sees every holder"
        assert out["holders"][0]["user"] == "root" and out["holders"][0]["cmdline"] == "tt_telemetry_server"
        assert (7 in slept) is ignore, f"the mesh settles only when the reader is ignored (ignore={ignore}): {slept}"


@pytest.mark.asyncio
@pytest.mark.parametrize("core_job", [True, False])
async def test_the_gate_ignores_the_telemetry_reader_only_where_the_cut_may_take_the_check(cut, monkeypatch, core_job):
    _holders_after_the_cut(monkeypatch, infra=True, exe="tt_telemetry_server")
    asked = []
    quiesce = srv._post_kill_quiesce

    async def spy(expected, log, ignore_telemetry=False):
        asked.append(ignore_telemetry)
        return await quiesce(expected, log, ignore_telemetry=ignore_telemetry)

    monkeypatch.setattr(srv, "_post_kill_quiesce", spy)
    _cut_job(cut)
    await _gate(core_job=core_job)
    assert asked == [core_job], "no core-state read asked for: today's wait on every holder"


# ---------------------------------------------------------------- (B) a cut waits for a chip reset in flight


def _fake_tool(tmp_path, name, body):
    """An executable shell script named ``name``: the broker reads a process's argv, so a script of that name run as
    ``bash <path>/tt-smi -r`` reads as the tool."""
    path = tmp_path / name
    path.write_text("#!/bin/bash\n" + body + "\n")
    path.chmod(path.stat().st_mode | stat.S_IXUSR)
    return str(path)


@pytest.mark.parametrize(
    "argv,reset",
    [
        (["tt-smi", "-r"], True),
        (["tt-smi", "-r", "0,1"], True),
        (["tt-smi", "--reset"], True),
        (["tt-smi", "-glx_reset"], True),
        (["tt-smi", "-glx_reset_auto"], True),
        (["/usr/bin/tt-smi", "-glx_reset"], True),
        (["/usr/bin/python3", "/home/u/venv/bin/tt-smi", "-r"], True),
        (["bash", "/opt/x/tt_smi_rescan.sh"], True),
        (["python3", "-m", "tt_smi", "-glx_reset"], True),
        (["python3", "-u", "/venv/bin/tt-smi", "-r"], True),
        (["python3", "/opt/tt_smi.py", "-r"], True),
        (["sh", "-e", "/opt/x/tt_smi_rescan.sh"], True),
        (["/opt/x/tt_smi_rescan.sh"], True),
        (["tt-smi"], False),
        (["tt-smi", "-s"], False),
        (["tt-smi", "--snapshot"], False),
        (["pytest", "-k", "tt-smi -r"], False),
        (["bash", "-c", "tt-smi -r"], False),
        (["tt-smi", "--reset=0,1"], True),
        (["tt-smi", "-r0"], True),
        (["tt-smi", "-r0,1"], True),
        (["sudo", "-E", "env", "A=1", "B=2", "tt-smi", "-r"], True),
        (["sudo", "-u", "root", "nice", "-n", "5", "python3", "-m", "tt_smi", "-r"], True),
        (["grep", "x", "a", "b", "c", "d", "e", "tt-smi", "-r"], False),
        (["tt-smi", "-rescan"], False),
        (["sh", "-c", "A=1 tt-smi -r"], False),
        (["sleep", "-r"], False),
        ([], False),
    ],
)
def test_which_command_lines_are_a_chip_reset(argv, reset):
    assert job_reap.is_chip_reset_argv(argv) is reset


def test_a_chip_reset_in_the_jobs_own_tree_is_found_and_a_sibling_job_is_not(tmp_path):
    tool = _fake_tool(tmp_path, "tt_smi_rescan.sh", "sleep 30")
    mine = subprocess.Popen(["bash", tool], start_new_session=True)
    other = subprocess.Popen(["bash", tool], start_new_session=True)
    idle = subprocess.Popen(["sleep", "30"], start_new_session=True)
    try:
        found = {}
        for _ in range(100):
            found = job_reap.chip_resets_in_flight(mine.pid)
            if found:
                break
            threading.Event().wait(0.05)
        assert list(found) == [mine.pid] and "tt_smi_rescan.sh" in found[mine.pid], found
        assert job_reap.chip_resets_in_flight(idle.pid) == {}, "a job running no reset"
    finally:
        for p in (mine, other, idle):
            p.kill()
            p.wait()


def _timed_signals(monkeypatch):
    sent = []
    real = os.killpg

    def killpg(pgid, sig):
        if sig:
            sent.append((srv.time.monotonic(), signal.Signals(sig)))
        return real(pgid, sig)

    monkeypatch.setattr(srv.os, "killpg", killpg)
    return sent


def _tool_job(job_id):
    job = srv.Job(
        id=job_id, owner="server", workspace="/tmp", command="x", queued_at="t", timeout_sec=1, preemptable=True
    )
    job.status = srv.JobStatus.RUNNING
    srv.jobs[job_id] = job
    return job


def _spawn_reaped(argv):
    p = subprocess.Popen(argv, start_new_session=True)
    reaper = threading.Thread(target=p.wait, daemon=True)
    reaper.start()
    return p, reaper


@pytest.mark.asyncio
async def test_a_cut_waits_for_the_chip_reset_to_end_and_then_cuts(monkeypatch, clear_job_state, tmp_path, caplog):
    """The reset ends inside the bound: no signal is sent before it, the job is cut after it, and the job counts as one
    that was resetting chips."""
    import logging

    log = logging.getLogger("cut-wait")
    monkeypatch.setattr(srv, "logger", log)
    monkeypatch.setattr(srv, "_scope_active", lambda scope: False)
    monkeypatch.setattr(srv, "PREEMPT_KILL_GRACE_SEC", 5)
    monkeypatch.setattr(srv, "PREEMPT_RESET_WAIT_SEC", 20)
    job = _tool_job("971")
    sent = _timed_signals(monkeypatch)
    # The reset ends on its own after 1.5 s; a handler-less job would die on any SIGTERM before that.
    tool = _fake_tool(tmp_path, "tt_smi_rescan.sh", "sleep 1.5")
    p, reaper = _spawn_reaped(["bash", tool])
    try:
        began = srv.time.monotonic()
        with caplog.at_level(logging.INFO, logger=log.name):
            await srv._preempt_kill("971", p.pid, reset_wait=True)
        reaper.join(5)
        assert p.returncode == 0, "the reset ran to its end: nothing signalled it"
        assert all(t - began >= 1.4 for t, _ in sent), f"a signal went out while the reset ran: {sent}"
        assert job.cut_in_reset is False, "the reset ended inside the bound: the after-cut check decides"
        assert "971" not in srv.preempt_forced_job_ids, "the job ended itself while the wait ran: no debt"
        text = "\n".join(r.getMessage() for r in caplog.records)
        assert "a chip reset is running in the job" in text and "holding the cut up to 20s" in text
        assert "the chip reset ended after" in text and "cutting the job" in text
    finally:
        srv.preempt_forced_job_ids.discard("971")
        if p.poll() is None:
            p.kill()
        reaper.join(5)


@pytest.mark.asyncio
async def test_a_cut_stops_waiting_at_the_bound_and_kills_as_today(monkeypatch, clear_job_state, tmp_path, caplog):
    import logging

    log = logging.getLogger("cut-bound")
    monkeypatch.setattr(srv, "logger", log)
    monkeypatch.setattr(srv, "_scope_active", lambda scope: False)
    monkeypatch.setattr(srv, "PREEMPT_KILL_GRACE_SEC", 5)
    monkeypatch.setattr(srv, "PREEMPT_RESET_WAIT_SEC", 1.5)
    job = _tool_job("972")
    sent = _timed_signals(monkeypatch)
    tool = _fake_tool(tmp_path, "tt_smi_rescan.sh", "sleep 60")
    p, reaper = _spawn_reaped(["bash", tool])
    try:
        began = srv.time.monotonic()
        with caplog.at_level(logging.INFO, logger=log.name):
            await srv._preempt_kill("972", p.pid, reset_wait=True)
        reaper.join(5)
        assert p.returncode == -signal.SIGTERM, "the reset outlived the bound and was cut"
        first = sent[0][0] - began
        assert 1.5 <= first < 3.5, f"SIGTERM came {first:.1f}s in: after the bound, not long after it"
        assert job.cut_in_reset is True
        assert "972" in srv.preempt_forced_job_ids, "kill and reset as today: the debt stays"
        text = "\n".join(r.getMessage() for r in caplog.records)
        assert "the chip reset is still running after" in text
    finally:
        srv.preempt_forced_job_ids.discard("972")
        if p.poll() is None:
            p.kill()
        reaper.join(5)


@pytest.mark.asyncio
async def test_a_cut_with_no_reset_in_flight_waits_not_at_all(monkeypatch, clear_job_state, caplog):
    import logging

    log = logging.getLogger("cut-none")
    monkeypatch.setattr(srv, "logger", log)
    monkeypatch.setattr(srv, "_scope_active", lambda scope: False)
    monkeypatch.setattr(srv, "PREEMPT_KILL_GRACE_SEC", 5)
    job = _tool_job("973")
    sent = _timed_signals(monkeypatch)
    p, reaper = _spawn_reaped(["sleep", "60"])
    try:
        began = srv.time.monotonic()
        with caplog.at_level(logging.INFO, logger=log.name):
            await srv._preempt_kill("973", p.pid, reset_wait=True)
        reaper.join(5)
        assert sent[0][0] - began < 1.0 and job.cut_in_reset is False
        assert not any("chip reset" in r.getMessage() for r in caplog.records)
    finally:
        srv.preempt_forced_job_ids.discard("973")
        if p.poll() is None:
            p.kill()
        reaper.join(5)


@pytest.mark.asyncio
async def test_the_wait_for_a_reset_never_exceeds_sixty_seconds(monkeypatch, clear_job_state):
    """A reset that never ends: on the broker's own clock the hold lasts the bound and not a second more."""
    assert constants.PREEMPT_RESET_WAIT_SEC == 60 and srv.PREEMPT_RESET_WAIT_SEC == 60
    clock = _ManualClock()
    monkeypatch.setattr(srv, "time", clock)
    seen = []

    def in_flight(pid, scope=None, tag=None):
        seen.append(clock.now)
        return {1234: "tt-smi -glx_reset"}

    async def sleep(sec):
        clock.now += sec

    monkeypatch.setattr(srv, "chip_resets_in_flight", in_flight)
    monkeypatch.setattr(
        srv, "asyncio", types.SimpleNamespace(**{**vars(asyncio), "sleep": sleep, "to_thread": asyncio.to_thread})
    )
    job = _tool_job("974")
    began = clock.now
    assert await srv._wait_out_chip_reset("974", 1234, None, None) is True
    held = clock.now - began
    assert 60 <= held < 60.6, f"held {held}s"
    assert job.cut_in_reset is True
    assert len(seen) >= 60, "it kept looking until the bound"


# ---------------------------------------------------------------- the watchdog's cut passes the reset wait


@pytest.mark.asyncio
async def test_the_preempt_watchdog_holds_its_cut_for_a_reset_in_the_jobs_tree(monkeypatch, clear_job_state, tmp_path):
    """End to end: a job running a chip reset is not signalled before the reset ends (inside the bound)."""
    _witness(monkeypatch, clean=True, ok=False, why="cannot subscribe to process events")
    monkeypatch.setattr(srv, "PREEMPT_RESET_WAIT_SEC", 20)
    started = tmp_path / "reset-started"
    tool = _fake_tool(tmp_path, "tt_smi_rescan.sh", f"touch {started}; sleep 4")
    job, sent, gate, dirty, owed = await _preempt(
        monkeypatch, "975", f"bash {tool}; sleep 60", kill_grace=5, ready=started
    )
    assert job.cut_in_reset is False, "the reset ended inside the bound: the after-cut check decides"
    assert sent and sent[0] is signal.SIGTERM


@pytest.mark.asyncio
async def test_a_readopted_job_is_cut_with_the_reset_wait_too(monkeypatch, tmp_path, clear_job_state):
    """A job restored after a broker restart is cut by the same preempt, so it waits for a chip reset in its scope too."""
    monkeypatch.setenv("TT_DEVICE_MCP_JOB_EXIT_DIR", str(tmp_path))
    monkeypatch.setattr(srv, "_SCOPE_POLL_SEC", 0.01)
    monkeypatch.setattr(srv, "PREEMPT_GRACE_SEC", 0)
    _recording_dirty(monkeypatch)
    active = {"v": True}
    seen = []
    monkeypatch.setattr(srv, "_scope_active", lambda scope: active["v"])

    async def fake_kill(job_id, pid, **kw):
        seen.append((job_id, pid, kw))
        active["v"] = False

    monkeypatch.setattr(srv, "_preempt_kill", fake_kill)
    _readopted("031", served_sec=2400, timeout_sec=300)
    _waiting_job("961")

    await asyncio.wait_for(srv._monitor_readopted_scope("031", "ttdev-job-031.scope"), timeout=5)
    assert seen == [("031", None, {"reset_wait": True})]
