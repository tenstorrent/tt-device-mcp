# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Spec 04 I121: a confirmed all-chips blackout under a running broker job ends the job through the
preempt kill and requests the class C power cycle without waiting for the job's own exit or the
post-job gate. Real processes and real signals; the power cycle itself is a recording fake, so no
device, BMC or host action is touched."""

from __future__ import annotations

import asyncio
import signal
import subprocess
import sys
import threading
import time
from typing import Optional

import pytest

from tests.conftest import patch_health_event
from tt_device_mcp import server as srv
from tt_device_mcp.health.monitors import heartbeat
from tt_device_mcp.health.recovery.galaxy import FAULT_CLASS_ALL_OFF

CHIPS = 32
GRACE = 1.0
_REAL_KILLPG = srv.os.killpg

# A tenant that ignores SIGTERM, so only the SIGKILL after the grace ends it.
_STUBBORN = (
    "import signal,sys,time; signal.signal(signal.SIGTERM, signal.SIG_IGN); print('up', flush=True); time.sleep(60)"
)


class _Cycle:
    """A power cycle that records how it was asked, and what the job looked like at that moment."""

    def __init__(self, job: "srv.Job", result: Optional[bool] = True) -> None:
        self.job = job
        self.result = result
        self.calls: list = []

    async def _power_cycle_direct(self, fault_class, offbus, expected, log, *, context, force=False):
        self.calls.append((fault_class, set(offbus), expected, self.job.status, context))
        return self.result


@pytest.fixture
def rig(monkeypatch, clear_job_state):
    """A 32-chip host with the power cycle opted in, a stubborn tenant job RUNNING, and the
    signals sent to its process group recorded."""
    monkeypatch.setenv("TT_DEVICE_MCP_EXPECTED_CHIPS", str(CHIPS))
    monkeypatch.setattr(srv, "PREEMPT_KILL_GRACE_SEC", GRACE)
    monkeypatch.setattr(srv, "_auto_power_cycle_enabled", lambda: True)
    monkeypatch.setattr(srv, "_scope_active", lambda unit: False)
    monkeypatch.setattr(srv.recovery_mechanism, "reset_in_flight", False)
    monkeypatch.setattr(srv.sampler, "dead_chip_strikes", {})

    async def noop(*a, **k):
        return None

    monkeypatch.setattr(srv.sampler, "isolate_dead_chips", noop)
    monkeypatch.setattr(srv, "chip_snapshot_event", lambda *a, **k: None)
    marks: list = []
    monkeypatch.setattr(srv, "_mark_device_dirty", lambda reason, job=None, **kw: marks.append(reason))
    cleared: list = []
    monkeypatch.setattr(srv, "_clear_device_dirty", lambda **kw: cleared.append(kw))
    events: list = []
    patch_health_event(monkeypatch, lambda kind, **f: events.append((kind, f)))

    proc = subprocess.Popen([sys.executable, "-c", _STUBBORN], start_new_session=True, stdout=subprocess.PIPE)
    assert proc.stdout.readline().strip() == b"up"
    job = srv.Job(id="971", owner="o", workspace="/", command="c", queued_at="")
    job.status = srv.JobStatus.RUNNING
    job.pid = proc.pid
    srv.jobs["971"] = job

    def reap() -> None:
        proc.wait()
        job.status = srv.JobStatus.KILLED  # what the runner does once the tree is gone

    reaper = threading.Thread(target=reap, daemon=True)
    reaper.start()
    sent: list = []

    def killpg(pgid, sig):
        if sig:
            sent.append(signal.Signals(sig))
        return _REAL_KILLPG(pgid, sig)

    monkeypatch.setattr(srv.os, "killpg", killpg)
    cycle = _Cycle(job)
    monkeypatch.setattr(srv, "galaxy_recovery", cycle)
    yield proc, job, cycle, sent, marks, cleared, events
    srv.preempt_forced_job_ids.discard("971")
    srv.reset_killed_job_ids.discard("971")
    srv.reset_killed_causes.pop("971", None)
    srv._class_c_preempted_job_ids.discard("971")
    if proc.poll() is None:
        proc.kill()
    reaper.join(5)


def _blackout(n: int = CHIPS, live: tuple = ()) -> dict:
    return {str(i): ((100,) if i in live else (heartbeat.ALL_ONES,)) for i in range(n)}


async def _drain() -> None:
    """Wait for the handler the sampler spawned, if any."""
    task = getattr(srv, "_class_c_preempt_task", None)
    if task is not None:
        await asyncio.wait_for(task, 30)


async def _two_samples_nodrain(sample: dict) -> None:
    await srv.sampler.check_for_dead_chips(sample)
    await srv.sampler.check_for_dead_chips(sample)
    await asyncio.sleep(0.1)  # let the spawned handler reach the busy device op


async def _two_samples(sample: dict) -> None:
    await srv.sampler.check_for_dead_chips(sample)
    await srv.sampler.check_for_dead_chips(sample)
    await _drain()


@pytest.mark.asyncio
async def test_a_confirmed_blackout_under_a_job_preempts_it_and_requests_the_power_cycle(rig):
    """I121: SIGTERM, then SIGKILL after PREEMPT_KILL_GRACE_SEC, then the class C request with no mesh
    reset first, with the job already out of RUNNING and no wait for its own exit or the post-job gate."""
    proc, job, cycle, sent, marks, cleared, events = rig
    await srv.sampler.check_for_dead_chips(_blackout())
    assert sent == [] and cycle.calls == [], "one all-ones sample is a re-init blip: nothing is killed"
    t0 = asyncio.get_running_loop().time()
    await srv.sampler.check_for_dead_chips(_blackout())
    await _drain()
    took = asyncio.get_running_loop().time() - t0
    assert sent[0] is signal.SIGTERM and signal.SIGKILL in sent, sent
    assert proc.poll() == -signal.SIGKILL
    assert GRACE <= took < GRACE + 5, "the job gets the preempt grace, not the 60 s graceful ladder"
    assert len(cycle.calls) == 1
    fault_class, off, expected, status_then, _ = cycle.calls[0]
    assert fault_class == FAULT_CLASS_ALL_OFF and off == {str(i) for i in range(CHIPS)} and expected == CHIPS
    assert status_then is not srv.JobStatus.RUNNING, "the request follows the kill, not the job's natural end"
    assert len(marks) == 1, "the sampler still dirties the device"
    assert "class_c_job_preempted" in [k for k, _ in events]


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", ["one_chip_alive", "short_sample"])
async def test_a_partial_drop_under_a_job_keeps_the_deferral(rig, shape):
    """I121: a drop that leaves any expected chip on the bus is not class C: no signal, the job stays
    RUNNING and no power cycle is requested here (the ladder owns it)."""
    proc, job, cycle, sent, marks, cleared, events = rig
    sample = _blackout(live=(5,)) if shape == "one_chip_alive" else _blackout(CHIPS - 1)
    await _two_samples(sample)
    assert sent == [] and cycle.calls == []
    assert job.status is srv.JobStatus.RUNNING and proc.poll() is None
    assert "class_c_job_preempted" not in [k for k, _ in events]


@pytest.mark.asyncio
async def test_the_preemption_fires_once_per_job(rig):
    proc, job, cycle, sent, marks, cleared, events = rig
    await _two_samples(_blackout())
    await srv.sampler.check_for_dead_chips(_blackout())
    await _drain()
    assert len(cycle.calls) == 1 and sent.count(signal.SIGKILL) == 1


@pytest.mark.asyncio
async def test_no_power_cycle_opted_in_leaves_the_job_alone(rig, monkeypatch):
    """I121: a host that never opted in to the power cycle keeps the old path: there is nothing to
    request, so the job is not cut short."""
    proc, job, cycle, sent, marks, cleared, events = rig
    monkeypatch.setattr(srv, "_auto_power_cycle_enabled", lambda: False)
    await _two_samples(_blackout())
    assert sent == [] and cycle.calls == []
    assert job.status is srv.JobStatus.RUNNING


@pytest.mark.asyncio
async def test_after_the_cycle_the_hold_needs_a_passing_full_check_with_fabric(rig):
    """I121: the preemption lifts nothing. Whether the request fired or a guard held it, the dirty mark
    stays until the startup or gate full check with fabric clears it."""
    proc, job, cycle, sent, marks, cleared, events = rig
    cycle.result = False  # a guard (stand-back, rate limit) holds the cycle
    await _two_samples(_blackout())
    assert len(cycle.calls) == 1
    assert cleared == [], "the preemption never clears the dirty mark"
    assert len(marks) == 1


@pytest.mark.asyncio
async def test_a_power_cycle_already_requested_is_not_asked_again(rig, monkeypatch):
    """I121: while a requested host power cycle is pending, the job is left to it: no second kill, no second request."""
    proc, job, cycle, sent, marks, cleared, events = rig
    monkeypatch.setattr(srv.recovery_mechanism, "host_action_requested", ("power-cycle", time.monotonic()))
    await _two_samples(_blackout())
    assert sent == [] and cycle.calls == []
    assert job.status is srv.JobStatus.RUNNING


@pytest.mark.asyncio
async def test_a_job_a_reset_is_already_killing_is_not_preempted_again(rig):
    """I121: a job recovery already marked killed is not the live job: it is not picked, signalled or latched."""
    proc, job, cycle, sent, marks, cleared, events = rig
    srv.reset_killed_job_ids.add(job.id)
    await _two_samples(_blackout())
    assert sent == [] and cycle.calls == []
    assert job.id not in srv._class_c_preempted_job_ids


@pytest.mark.asyncio
async def test_a_job_that_ends_while_the_device_op_is_busy_is_left_alone(rig):
    """I121: the device op can be busy (an operator reset, a gate pass). A job that ends meanwhile is neither marked
    killed nor followed by a stale power cycle request."""
    proc, job, cycle, sent, marks, cleared, events = rig
    async with srv._device_op("busy"):
        await _two_samples_nodrain(_blackout())
        job.status = srv.JobStatus.COMPLETED
    await _drain()
    assert sent == [] and cycle.calls == []
    assert job.id not in srv.reset_killed_job_ids
