# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Job priority classes (spec 01 I75).

A job carries a class (`low`, `normal`, `high`, `serving`). A queued higher class runs ahead of a lower one,
first in, first out inside a class, and below the operator verification jobs at the head. A queued higher-class
job also counts as contention for a running preemptable job of a lower class from its arrival, with the same
grace; a job that is not preemptable is never ended for a waiter. No class means `normal`: the order and the
kill timing are the ones every job had before.
"""

import asyncio
import json
import signal
import sys
import time
import types

import pytest

import tt_device_mcp.server as srv
from tests.test_preemptable import (
    _fast_preempt,
    _free_device_lock,
    _no_workspace_activation,
    _recording_dirty,
    _recording_post_job_gate,
    _recording_signals,
    _until_finished,
    _until_running,
    _waiting_job,
)


def _job(job_id, job_class=None, **kw):
    extra = {} if job_class is None else {"job_class": job_class}
    return srv.Job(id=job_id, owner="o", workspace="/", command="c", queued_at="", **extra, **kw)


def _queue(*specs):
    """A JobQueue holding the given (id, class) jobs, queued in the order given."""
    q = srv.JobQueue()
    for jid, cls in specs:
        srv.jobs[jid] = _job(jid, cls)
        q.put_nowait(jid)
    return q


def test_queue_order_follows_the_class_then_arrival(clear_job_state):
    """I75: serving, high, normal, low; first in, first out inside each class; a yield-at-once job below all."""
    q = _queue(
        ("1", "low"),
        ("2", "normal"),
        ("3", "high"),
        ("4", "serving"),
        ("5", "low"),
        ("6", "normal"),
        ("7", "serving"),
        ("8", "high"),
    )
    srv.jobs["9"] = _job("9", "serving", preemptable=True, yield_at_once=True)
    q.put_nowait("9")
    assert list(q._queue) == ["4", "7", "3", "8", "2", "6", "1", "5", "9"]


def test_a_verification_job_stays_ahead_of_every_class(clear_job_state):
    """I75: the head of the queue is the operator verification jobs, FIFO among themselves, whatever the classes."""
    q = _queue(("1", "serving"), ("2", "low"))
    for jid in ("3", "4"):
        srv.jobs[jid] = _job(jid, "low")
        q.put_head_nowait(jid)
    srv.jobs["5"] = _job("5", "serving")
    q.put_nowait("5")
    assert list(q._queue) == ["3", "4", "1", "5", "2"]


def test_no_class_orders_the_queue_as_before(clear_job_state):
    """I75: jobs submitted without a class are all `normal`: arrival order, the head first, a yield-at-once job last."""
    q = srv.JobQueue()
    for jid in ("1", "2", "3"):
        srv.jobs[jid] = _job(jid)
        assert srv.jobs[jid].job_class == "normal"
        q.put_nowait(jid)
    srv.jobs["4"] = _job("4", preemptable=True, yield_at_once=True)
    q.put_nowait("4")
    srv.jobs["5"] = _job("5")
    q.put_head_nowait("5")
    srv.jobs["6"] = _job("6")
    q.put_nowait("6")
    assert list(q._queue) == ["5", "1", "2", "3", "6", "4"]


def test_a_handed_back_job_is_first_of_its_class(clear_job_state):
    """I75: a held tenant job handed back goes ahead of queued jobs of its own class, never ahead of a higher one or
    of a verification job."""
    q = _queue(("1", "serving"), ("2", "normal"), ("3", "normal"), ("4", "low"))
    srv.jobs["5"] = _job("5", "normal")
    q.put_back_nowait("5")
    assert list(q._queue) == ["1", "5", "2", "3", "4"]
    srv.jobs["6"] = _job("6", "low")
    q.put_back_nowait("6")
    assert list(q._queue) == ["1", "5", "2", "3", "6", "4"]
    # A handed-back yield-at-once job keeps going first among the tenant jobs, as before classes.
    srv.jobs["7"] = _job("7", "serving", preemptable=True, yield_at_once=True)
    q.put_back_nowait("7")
    assert list(q._queue) == ["7", "1", "5", "2", "3", "6", "4"]


def _app(monkeypatch, tmp_path):
    srv.device_op_lock = None
    monkeypatch.setattr(srv, "job_log_dir", tmp_path)
    monkeypatch.setattr(srv, "get_activation_script", lambda *a, **k: ("", {}))
    monkeypatch.setenv("TT_DEVICE_MCP_DEVICE_OP_LOCK", "/proc/nonexistent/nope")
    monkeypatch.setenv("TT_DEVICE_MCP_JOB_EXIT_DIR", str(tmp_path))
    monkeypatch.setattr(srv, "job_runner_task", None)
    monkeypatch.setattr(srv, "job_runner", lambda: asyncio.Event().wait())
    return srv.build_asgi_app(srv.create_mcp_server())


def test_the_class_round_trips_through_the_header_and_the_spool(monkeypatch, clear_job_state, tmp_path):
    """I75: a submitted class is in the job, its log header, its status and its spool spec, and is read back from the
    header (re-adoption) and from the spool (restore). The default class writes no header line."""
    from starlette.testclient import TestClient

    app = _app(monkeypatch, tmp_path)
    body = {"workspace": "/tmp", "command": "sleep 100", "timeout_sec": 300}
    with TestClient(app) as client:
        high = client.post("/api/tt_device_job_run_bg", json={**body, "job_class": "high"}).json()
        plain = client.post("/api/tt_device_job_run_bg", json=body).json()
        status = client.post("/api/tt_device_job_status", json={"job_id": high["job_id"]}).json()
        plain_status = client.post("/api/tt_device_job_status", json={"job_id": plain["job_id"]}).json()
    job, other = srv.jobs[high["job_id"]], srv.jobs[plain["job_id"]]
    assert job.job_class == "high" and other.job_class == "normal"
    assert status["job_class"] == "high" and "job_class" not in plain_status
    assert "CLASS:       high" in open(job.log_file).read()
    assert "CLASS:" not in open(other.log_file).read()
    assert srv._job_from_log(job.id).job_class == "high"
    assert srv._job_from_log(other.id).job_class == "normal"
    spec = json.loads(srv._queued_spec_path(job.id).read_text())
    assert spec["job_class"] == "high"
    assert json.loads(srv._queued_spec_path(other.id).read_text())["job_class"] == "normal"


@pytest.mark.asyncio
async def test_a_restored_spool_keeps_each_jobs_class_and_order(monkeypatch, clear_job_state, tmp_path):
    """I75: a restart restores the queue in class order from the spooled specs."""
    monkeypatch.setattr(srv, "job_log_dir", tmp_path)
    monkeypatch.setattr(srv, "_queued_client_gone", lambda spec: None)
    for jid, cls in (("1", "low"), ("2", "serving"), ("3", "normal")):
        srv._persist_queued_job(
            srv.Job(id=jid, owner="o", workspace="/", command="c", queued_at=f"2026-01-01T00:00:0{jid}", job_class=cls)
        )

    async def enqueue(job):
        srv.get_job_queue().put_nowait(job.id)

    monkeypatch.setattr(srv, "_enqueue_job", enqueue)
    await srv._restore_queued_jobs()
    assert {j: srv.jobs[j].job_class for j in "123"} == {"1": "low", "2": "serving", "3": "normal"}
    assert list(srv.get_job_queue()._queue) == ["2", "3", "1"]


def test_an_unknown_class_is_refused_and_a_stored_one_reads_as_normal(monkeypatch, clear_job_state, tmp_path):
    """I75: a submit with another class is refused and queues nothing; a spec or header with another class, or none,
    reads as `normal`."""
    from starlette.testclient import TestClient

    app = _app(monkeypatch, tmp_path)
    with TestClient(app) as client:
        bad = client.post(
            "/api/tt_device_job_run_bg",
            json={"workspace": "/tmp", "command": "true", "timeout_sec": 300, "job_class": "urgent"},
        ).json()
    assert "job_class" in bad.get("error", "") and "job_id" not in bad, bad
    assert not srv.jobs
    assert srv._valid_job_class("urgent") == "normal"
    assert srv._valid_job_class(None) == "normal"
    assert srv._valid_job_class("serving") == "serving"


@pytest.mark.parametrize("sub", ["run-bg", "run"])
@pytest.mark.parametrize("flag", [["--class", "serving"], ["--class", "low"], []])
def test_the_cli_flag_carries_the_class(monkeypatch, sub, flag):
    """I75: `--class` is sent as `job_class` by run and run-bg; no flag sends `normal`."""
    import tt_device_mcp.cli as cli

    sent = {}

    def fake_call(port, tool, payload):
        sent.update(payload)
        return {"error": "stop here"}

    monkeypatch.setattr(cli, "is_daemon_running", lambda *a, **k: True)
    monkeypatch.setattr(cli, "mcp_tool_call", fake_call)
    monkeypatch.setattr(sys, "argv", ["tt-device-mcp", sub, *flag, "-t", "120", "true"])
    try:
        cli.main()
    except SystemExit:
        pass
    assert sent.get("job_class") == (flag[1] if flag else "normal"), sent


def _running(job_id, job_class=None, **kw):
    job = _job(job_id, job_class, preemptable=kw.pop("preemptable", True), timeout_sec=1000, **kw)
    job.status = srv.JobStatus.RUNNING
    srv.jobs[job_id] = job
    return job


def _waiting(job_id, job_class=None, arrived=100.0):
    job = _job(job_id, job_class)
    job.queued_monotonic = arrived
    srv.jobs[job_id] = job
    return job


@pytest.fixture
def no_idle_guest(monkeypatch):
    monkeypatch.setattr(srv, "_guest_idle_ok", lambda: False)


def test_a_higher_class_waiter_ends_a_preemptable_job_inside_its_limit(clear_job_state, no_idle_guest):
    """I75: far inside its limit, a running preemptable `normal` job is under contention once a `high` job queues, and
    its kill is due PREEMPT_GRACE_SEC after that arrival: the same grace as past the limit."""
    worker = _running("1")
    _waiting("2", "high", arrived=100.0)
    limit_end = 5000.0
    assert set(srv._preempt_waiters(worker, now=120.0, past_limit=False)) == {"2"}
    assert srv._preempt_kill_at(worker, limit_end, now=120.0) == 100.0 + srv.PREEMPT_GRACE_SEC
    # The kill's cause names the early end only for a class waiter; any other kill keeps its wording.
    worker.preempt_limit_monotonic, worker.preempt_killed_monotonic = limit_end, 160.0
    assert srv._outranked(worker) and "inside the 1000s limit" in srv._preempt_waited(worker)
    worker.contention_waiters = frozenset({"dispatch-hold:1"})
    assert not srv._outranked(worker) and "past the 1000s limit" in srv._preempt_waited(worker)
    # A serving waiter counts for a `high` job; the grace counts from the earliest waiter.
    big = _running("3", "high")
    _waiting("4", "serving", arrived=110.0)
    assert set(srv._preempt_waiters(big, now=120.0, past_limit=False)) == {"4"}


def test_a_waiter_queued_before_the_job_began_never_cuts_its_grace(clear_job_state, no_idle_guest):
    """I75: inside the limit the grace counts from the job's start, or its re-adoption, when the higher-class waiter
    queued earlier: the job always gets its full PREEMPT_GRACE_SEC to end itself."""
    worker = _running("1")
    _waiting("2", "high", arrived=100.0)
    assert srv._preempt_kill_at(worker, 5000.0, now=500.0, started=490.0) == 490.0 + srv.PREEMPT_GRACE_SEC
    # Past the limit the limit itself is the floor, as before.
    other = _running("3")
    assert srv._preempt_kill_at(other, 400.0, now=500.0, started=490.0) == 400.0 + srv.PREEMPT_GRACE_SEC


def test_a_same_or_lower_class_waiter_waits_for_the_limit(clear_job_state, no_idle_guest):
    """I75: a queued job of the same or a lower class, or a plain one against a plain one, is no contention inside the
    limit (as before); past the limit every waiter counts, whatever its class."""
    worker = _running("1", "high")
    _waiting("2", "high")
    _waiting("3", "normal")
    _waiting("4", "low")
    assert srv._preempt_waiters(worker, now=120.0, past_limit=False) == {}
    assert srv._preempt_kill_at(worker, 5000.0, now=120.0) is None
    assert set(srv._preempt_waiters(worker, now=120.0, past_limit=True)) == {"2", "3", "4"}
    srv.jobs.clear()
    plain = _running("5")
    _waiting("6")
    assert srv._preempt_waiters(plain, now=120.0, past_limit=False) == {}
    assert srv._preempt_kill_at(plain, 5000.0, now=120.0) is None
    # A yield-at-once job is below every class: never a higher-class waiter.
    srv.jobs.clear()
    low = _running("7", "low")
    srv.jobs["8"] = _job("8", "serving", preemptable=True, yield_at_once=True)
    srv.jobs["8"].queued_monotonic = 100.0
    assert srv._preempt_waiters(low, now=120.0, past_limit=False) == {}


async def _run_with_waiter(monkeypatch, job, waiter_class, *, hold_sec):
    """Run ``job`` through the real runner with a queued waiter of ``waiter_class`` (grace 1 s); return the signals
    the broker sent and the post-job gate calls. The waiter is kept out of the runner's queue so it never dispatches."""
    _free_device_lock(monkeypatch)
    _no_workspace_activation(monkeypatch)
    gate = _recording_post_job_gate(monkeypatch)
    _recording_dirty(monkeypatch)
    _fast_preempt(monkeypatch, grace=1, kill_grace=1)
    srv.jobs[job.id] = job
    sent = _recording_signals(monkeypatch, job)
    await srv.get_job_queue().put(job.id)
    runner = asyncio.create_task(srv.job_runner())
    try:
        await _until_running(job)
        await asyncio.sleep(0.2)
        assert sent == [], f"signalled with nobody waiting: {sent}"
        arrived = time.monotonic()
        waiting = _waiting_job("950")
        waiting.job_class = waiter_class
        await _until_finished(job, limit_sec=hold_sec)
    finally:
        runner.cancel()
        await asyncio.gather(runner, return_exceptions=True)
    return sent, gate, arrived


def _runner_job(job_id, command, **kw):
    return srv.Job(id=job_id, owner="tenant", workspace="/tmp", command=command, queued_at="t", timeout_sec=1000, **kw)


@pytest.mark.asyncio
async def test_the_runner_ends_a_preemptable_job_inside_its_limit_for_a_higher_class_after_the_grace(
    monkeypatch, clear_job_state
):
    """I75: far inside its 1000 s limit, a running preemptable `normal` job gets SIGTERM about PREEMPT_GRACE_SEC after
    a `serving` job queues, ends PREEMPTED, and keeps I20's post-job path (flagged, full gate)."""
    job = _runner_job("990", "sleep 60", preemptable=True)
    sent, gate, arrived = await _run_with_waiter(monkeypatch, job, "serving", hold_sec=15)
    assert job.status is srv.JobStatus.PREEMPTED, job.status.value
    assert sent and sent[0][1] is signal.SIGTERM, sent
    assert 0.8 <= sent[0][0] - arrived <= 4, sent[0][0] - arrived
    assert "inside the 1000s limit" in job.error, job.error
    assert gate == [{"job_failed": True}], gate


@pytest.mark.asyncio
async def test_a_same_or_lower_class_waiter_never_ends_a_job_inside_its_limit(monkeypatch, clear_job_state):
    """I75: a `normal` waiter behind a running preemptable `normal` job (today's case) and a `low` one behind a `high`
    job leave it running to its own end, with no signal."""
    for waiter_class, own_class in (("normal", "normal"), ("low", "high")):
        srv.jobs.clear()
        job = _runner_job("990", "sleep 2.5", preemptable=True, job_class=own_class)
        sent, _, _ = await _run_with_waiter(monkeypatch, job, waiter_class, hold_sec=15)
        assert job.status is srv.JobStatus.COMPLETED, (waiter_class, job.status.value)
        assert sent == [], (waiter_class, sent)


@pytest.mark.asyncio
async def test_a_job_that_is_not_preemptable_is_never_ended_early(monkeypatch, clear_job_state):
    """I75: a running job that was not submitted preemptable is never ended for a waiter, whatever its class."""
    job = _runner_job("990", "sleep 2.5")
    sent, _, _ = await _run_with_waiter(monkeypatch, job, "serving", hold_sec=15)
    assert job.status is srv.JobStatus.COMPLETED, job.status.value
    assert sent == [], sent


def test_a_reported_position_is_the_dispatch_position(monkeypatch, clear_job_state):
    """I75: a `serving` job queued behind three `normal` ones runs next, so it reports position 1, not 4."""
    q = _queue(("1", "normal"), ("2", "normal"), ("3", "normal"), ("4", "serving"))
    for job in srv.jobs.values():
        job.status = srv.JobStatus.QUEUED
    monkeypatch.setattr(srv, "job_queue", q)
    assert [j.id for j in q.queued_in_order()] == ["4", "1", "2", "3"]
    assert [srv._queue_position(i) for i in ("4", "1", "3", "9")] == [1, 2, 4, 0]
    # The job the runner took off the queue and holds back (gate, cooldown) is still queued and still next.
    q.get_nowait()
    assert [j.id for j in q.queued_in_order()] == ["4", "1", "2", "3"]


@pytest.mark.asyncio
async def test_submit_status_and_wait_report_the_dispatch_position(monkeypatch, clear_job_state, tmp_path):
    """I75: behind a running job, jobs of mixed classes are told the place they will run in: the submit reply, the
    queue status and a waiting job_wait all agree with the queue's own order, never with arrival."""
    from mcp.server.mcpserver import Context

    from tt_device_mcp.socket_transport import current_peer_uid, current_via_mcp

    _app(monkeypatch, tmp_path)
    _running("0")
    mcp = srv.create_mcp_server()
    submitted = {}
    tok, via = current_peer_uid.set(4242), current_via_mcp.set(False)
    try:
        for cls in ("normal", "normal", "serving", "high", "low"):
            params = {"workspace": "/tmp", "command": "true", "job_class": cls}
            reply = json.loads((await mcp.call_tool("tt_device_job_run_bg", {"params": params})).content[0].text)
            submitted[reply["job_id"]] = reply
        ids = list(submitted)
        order = [ids[2], ids[3], ids[0], ids[1], ids[4]]  # serving, high, normal, normal, low
        assert [j.id for j in srv.get_job_queue().queued_in_order()] == order
        # Told at submit time, each job's place counts the jobs ahead of it then.
        assert [submitted[i]["position"] for i in ids] == [1, 2, 1, 2, 5]
        assert f"position {submitted[ids[2]]['position']} " in submitted[ids[2]]["message"]

        queued = json.loads((await mcp.call_tool("tt_device_queue_status", {})).content[0].text)["queued"]
        assert [(r["id"], r["position"]) for r in queued] == [(i, n + 1) for n, i in enumerate(order)]

        seen = []

        async def progress(self, progress, total=None, message=None):
            seen.append(message)

        async def end_wait(_delay):
            srv.jobs[ids[0]].status = srv.JobStatus.COMPLETED

        async def no_log(self, *args, **kwargs):
            pass

        monkeypatch.setattr(Context, "report_progress", progress)
        monkeypatch.setattr(Context, "info", no_log)
        monkeypatch.setattr(asyncio, "sleep", end_wait)
        await mcp.call_tool("tt_device_job_wait", {"params": {"job_id": ids[0]}})
    finally:
        current_via_mcp.reset(via)
        current_peer_uid.reset(tok)
    assert seen[0].startswith("Queued (position 3, waiting for 0)"), seen


def test_a_clean_end_while_only_a_higher_class_waits_keeps_its_post_job_check(monkeypatch, clear_job_state):
    """I75: a job that ends with 0 on its own while only a higher-class job waits may not have yielded, so it keeps
    its post-job check; with nobody waiting, I20's self-yield skip is as before."""
    monkeypatch.setattr(srv, "_kill_reset_debt", lambda: False)
    monkeypatch.setattr(srv, "fsm", types.SimpleNamespace(state=srv.ServerState.HEALTHY))
    job = _running("1")
    job.status, job.preempt_yielded, job.exit_code = srv.JobStatus.COMPLETED, True, 0
    assert srv._preempted_exit0_needs_no_check(job)
    _waiting("2", "normal")
    assert srv._preempted_exit0_needs_no_check(job)
    _waiting("3", "high")
    assert not srv._preempted_exit0_needs_no_check(job)
    # A yield-at-once job has no class contention: an ordinary waiter alone gives it I73's skip.
    guest = _running("4", yield_at_once=True)
    guest.status, guest.preempt_yielded, guest.exit_code = srv.JobStatus.COMPLETED, True, 0
    assert srv._preempted_exit0_needs_no_check(guest)
