# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Spec 01 I74: a pending update gets its lap at a natural job end, and the next dispatch waits for it.

A worker that resubmits seconds after each job end leaves the timer-driven lap no idle moment. At a job's
natural end the broker starts the lap itself and holds dispatch for at most TTDEV_UPDATE_JOB_END_HOLD_SEC.
The lap is a fake here (`_run_update_lap`); the updater's side of the contract (spec 08 I33) is tested in
test_deploy_autoupdate_idle_gate.py.
"""

import asyncio
import json
import os
from pathlib import Path

import pytest

from tests.conftest import patch_health_event
from tests.test_job_kill_reset import _stop, _until, runner_env  # noqa: F401 (fixture)
from tt_device_mcp import server as srv

PENDING = "b" * 40
INSTALLED = "a" * 40


@pytest.fixture
def box(monkeypatch, tmp_path, runner_env):  # noqa: F811
    """A broker root with an update pending, the hold on at 90 s, a fake lap the test releases, and the events
    (patched after the runner environment, which records only names)."""
    root = tmp_path / "root"
    root.mkdir()
    (root / "installed.sha").write_text(INSTALLED + "\n")
    (root / "update-ready").write_text(PENDING + "\n")
    monkeypatch.setenv("TTDEV_ROOT", str(root))
    monkeypatch.setenv(srv.UPDATE_JOB_END_HOLD_ENV, "90")
    monkeypatch.setattr(srv, "DISPATCH_HOLD_POLL_SEC", 0.02)
    events = []
    patch_health_event(monkeypatch, lambda name, *a, **k: events.append((name, k)))
    lap = {"calls": 0, "go": asyncio.Event(), "rc": 0, "installs": False}

    async def fake_lap():
        lap["calls"] += 1
        await lap["go"].wait()
        if lap["installs"]:
            (root / "installed.sha").write_text(PENDING + "\n")
        return lap["rc"]

    monkeypatch.setattr(srv, "_run_update_lap", fake_lap)
    yield {"root": root, "events": events, "lap": lap}
    task = srv._job_end_hold_task
    if task is not None and not task.done():
        task.cancel()


def _names(box):
    return [n for n, _ in box["events"]]


def _end_event(box):
    return next(k for n, k in box["events"] if n == "update_job_end_hold_end")


async def _hold_over(box):
    return await _until(lambda: "update_job_end_hold_end" in _names(box))


def _mark_path() -> Path:
    return srv.update_job_end_hold_mark()


@pytest.mark.asyncio
async def test_a_pending_update_and_a_natural_job_end_hold_dispatch_and_start_the_lap(box):
    srv._start_job_end_update_hold("7", True)
    assert await _until(lambda: box["lap"]["calls"] == 1), "the update lap was not started at the job end"
    assert srv._dispatch_hold_holder(), "dispatch is not held"
    pid, epoch = _mark_path().read_text().split()
    assert int(pid) == os.getpid() and int(epoch) > 0, "the updater's mark names this broker"
    start = next(k for n, k in box["events"] if n == "update_job_end_hold_start")
    assert start["job_id"] == "7" and start["pending"] == PENDING and start["bound_sec"] == 90
    box["lap"]["go"].set()
    assert await _hold_over(box)


@pytest.mark.asyncio
async def test_no_pending_update_means_no_hold(box):
    for shape in ("none", "installed", "quiet", "garbage"):
        ready = box["root"] / "update-ready"
        if shape == "none":
            ready.unlink()
        elif shape == "installed":
            ready.write_text(INSTALLED + "\n")
        elif shape == "quiet":  # still coalescing: the updater has not found it ready
            ready.unlink()
            (box["root"] / "pending-head").write_text(f"1700000000 {PENDING} 1700000000\n")
        else:
            ready.write_text("\n")
        srv._start_job_end_update_hold("7", True)
        await asyncio.sleep(0.05)
        assert box["lap"]["calls"] == 0 and box["events"] == [], shape
        assert not srv._dispatch_hold_holder() and not _mark_path().exists(), shape


@pytest.mark.asyncio
async def test_a_killed_or_preempted_job_end_starts_no_hold(box, runner_env):  # noqa: F811
    srv._start_job_end_update_hold("7", False)
    await asyncio.sleep(0.05)
    assert box["lap"]["calls"] == 0 and box["events"] == [] and not srv._dispatch_hold_holder()
    # And through the real runner: a job the tenant kills is no natural end.
    job, runner = await _start_job("961", "sleep 600")
    try:
        assert await _until(lambda: job.status is srv.JobStatus.RUNNING)
        await srv.create_mcp_server().call_tool("tt_device_job_kill", {"params": {"job_id": "961", "owner": job.owner}})
        assert await _until(lambda: job.finished_at is not None and srv.current_job_id != job.id)
    finally:
        await _stop(runner)
    await asyncio.sleep(0.1)
    assert job.status is srv.JobStatus.KILLED
    assert box["lap"]["calls"] == 0 and "update_job_end_hold_start" not in _names(box)


async def _start_job(job_id, command):
    job = srv.Job(
        id=job_id, owner=srv.submitting_owner(), workspace="/tmp", command=command, queued_at="t", timeout_sec=600
    )
    srv.jobs[job_id] = job
    await srv.get_job_queue().put(job_id)
    return job, asyncio.create_task(srv.job_runner())


@pytest.mark.asyncio
async def test_the_hold_lifts_at_the_bound(box, monkeypatch):
    monkeypatch.setenv(srv.UPDATE_JOB_END_HOLD_ENV, "0.2")
    srv._start_job_end_update_hold("7", True)  # the fake lap never ends
    assert srv._dispatch_hold_holder()
    assert await _hold_over(box), "the hold outlived its bound"
    end = _end_event(box)
    assert end["reason"] == "bound" and 0.1 <= end["held_sec"] < 5, end
    assert not srv._dispatch_hold_holder() and not _mark_path().exists()


@pytest.mark.asyncio
async def test_the_hold_lifts_when_the_install_finishes(box):
    box["lap"]["installs"] = True
    srv._start_job_end_update_hold("7", True)
    assert srv._dispatch_hold_holder()
    box["lap"]["go"].set()
    assert await _hold_over(box)
    assert _end_event(box)["reason"] == "installed"
    assert not srv._dispatch_hold_holder() and not _mark_path().exists()


@pytest.mark.asyncio
async def test_a_failed_lap_lifts_the_hold_and_logs_why(box):
    box["lap"]["go"].set()
    box["lap"]["rc"] = 3
    srv._start_job_end_update_hold("7", True)
    assert await _hold_over(box)
    end = _end_event(box)
    assert end["reason"] == "lap_failed" and end["rc"] == 3, end
    assert not srv._dispatch_hold_holder() and not _mark_path().exists()
    # A lap that deferred (busy, quiet period) ends it too, with its own reason.
    box["events"].clear()
    box["lap"]["rc"] = 0
    srv._start_job_end_update_hold("8", True)
    assert await _hold_over(box)
    assert _end_event(box)["reason"] == "lap_deferred"


@pytest.mark.asyncio
async def test_setting_zero_turns_the_hold_off(box, monkeypatch):
    monkeypatch.setenv(srv.UPDATE_JOB_END_HOLD_ENV, "0")
    srv._start_job_end_update_hold("7", True)
    await asyncio.sleep(0.05)
    assert box["lap"]["calls"] == 0 and box["events"] == [] and not srv._dispatch_hold_holder()
    assert not _mark_path().exists()
    for raw, want in (("", 90.0), ("junk", 90.0), ("-5", 90.0), ("nan", 90.0), ("30", 30.0), ("99999", 900.0)):
        monkeypatch.setenv(srv.UPDATE_JOB_END_HOLD_ENV, raw)
        assert srv._update_job_end_hold_sec() == want, raw


@pytest.mark.asyncio
async def test_a_job_queued_under_the_hold_survives_a_restart(box, runner_env):  # noqa: F811
    """The job waits QUEUED through the hold; the broker restarts (the lap's own install); its spec is on disk and
    the job runs after the restart. Nothing the hold does touches the spec."""
    tmp = runner_env["tmp"]
    first, runner = await _start_job("971", "true")
    try:
        assert await _until(lambda: "update_job_end_hold_start" in _names(box)), "no hold at the job end"
        second = srv.Job(
            id="972",
            owner=first.owner,
            workspace="/tmp",
            command=f"touch {tmp / 'second-ran'}",
            queued_at="2026-07-17T00:00:00",
            timeout_sec=600,
        )
        srv.jobs["972"] = second
        srv._persist_queued_job(second)
        await srv.get_job_queue().put("972")
        await asyncio.sleep(0.3)
        assert second.status is srv.JobStatus.QUEUED and not (tmp / "second-ran").exists(), "dispatched under the hold"
        spec = srv._queued_spec_path("972")
        assert spec.exists() and json.loads(spec.read_text())["id"] == "972"
    finally:
        await _stop(runner)  # the broker is stopped by the update
        task = srv._job_end_hold_task
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    # The new broker: in-memory state gone, a mark left behind by the old one is cleared at startup.
    srv.jobs.clear()
    srv.job_queue = None
    srv._ensure_async_primitives()
    srv._remove_job_end_mark()
    await srv._restore_queued_jobs()
    assert sorted(srv.jobs) == ["972"] and srv.get_job_queue().get_nowait() == "972", "the queued job was lost"
    assert srv.jobs["972"].command.startswith("touch ")
    assert not _mark_path().exists()


@pytest.mark.asyncio
async def test_the_next_job_waits_out_the_hold_then_runs(box, runner_env):  # noqa: F811
    tmp = runner_env["tmp"]
    box["lap"]["installs"] = False
    first, runner = await _start_job("981", "true")
    try:
        assert await _until(lambda: "update_job_end_hold_start" in _names(box))
        second = srv.Job(
            id="982",
            owner=first.owner,
            workspace="/tmp",
            command=f"touch {tmp / 'second-ran'}",
            queued_at="t",
            timeout_sec=600,
        )
        srv.jobs["982"] = second
        await srv.get_job_queue().put("982")
        await asyncio.sleep(0.3)
        assert second.status is srv.JobStatus.QUEUED, "dispatch ran through the hold"
        box["lap"]["go"].set()
        assert await _until(lambda: second.finished_at is not None, tries=400), "the job never ran after the hold"
    finally:
        await _stop(runner)
    assert second.status is srv.JobStatus.COMPLETED and (tmp / "second-ran").exists()
    assert _end_event(box)["reason"] == "lap_deferred"
