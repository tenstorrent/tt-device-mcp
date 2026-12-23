# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0

"""Spec 05 I15: a container a broker job started is that job's own. Its parent is the container runtime, outside the
job's scope; what ties it to the job is the job's tag (``JOB_TAG_ENV``, random per run) in its environment. A container
without a tag this broker minted (a cluster pod, another user's ``docker run``, a guessed tag) stays foreign."""

import os

import pytest

from tests.test_pre_reset_holder_scan import _Box
from tt_device_mcp import device_holders as dh
from tt_device_mcp import job_reap

TAG = "41-0a1b2c3d4e5f"
JOB_CTR = 7101  # the job's ``docker run -e TT_DEVICE_MCP_JOB_TAG ...``
USER_CTR = 7202  # another user's ``docker run``, outside the broker
FORGED_CTR = 7303  # a container with a tag this broker never minted
POD = 7404  # a cluster pod
DOCKER = "0::/system.slice/docker-{}.scope\n"
POD_CGROUP = "0::/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod7.slice/cri-containerd-7.scope\n"


def _stage(proc, pid, cgroup, env=()):
    d = proc / str(pid)
    d.mkdir(parents=True)
    (d / "cgroup").write_text(cgroup)
    (d / "comm").write_text("diag\n")
    (d / "environ").write_bytes(b"\0".join([b"PATH=/usr/bin", *env]) + b"\0")


@pytest.fixture
def host(tmp_path, monkeypatch):
    """Four container holders, each uid 1001; only the first carries a tag this broker minted."""
    proc = tmp_path / "proc"
    _stage(proc, JOB_CTR, DOCKER.format("266e"), [f"{dh.JOB_TAG_ENV}={TAG}".encode()])
    _stage(proc, USER_CTR, DOCKER.format("77aa"))
    _stage(proc, FORGED_CTR, DOCKER.format("88bb"), [f"{dh.JOB_TAG_ENV}=41-ffffffffffff".encode()])
    _stage(proc, POD, POD_CGROUP)
    driver = tmp_path / "driver"
    for pid in (JOB_CTR, USER_CTR, FORGED_CTR, POD):
        (driver / str(pid)).mkdir(parents=True)
        (driver / str(pid) / "pids").write_text(f"{pid}\n")
    monkeypatch.setattr(dh, "_job_tags", set())
    dh.note_job_tag(TAG)
    monkeypatch.setattr(dh, "SCOPE_PROC_DIR", str(proc))
    monkeypatch.setattr(job_reap, "LEFTOVER_PROC_DIR", str(proc))
    monkeypatch.setattr(dh, "DRIVER_PROC_DIR", str(driver))
    monkeypatch.setattr(dh, "_proc_uid", lambda pid: 1001)
    monkeypatch.setattr(dh, "_process_holds_device", lambda pid: True)
    monkeypatch.setattr(dh, "descends_from", lambda pid, ancestor: pid == ancestor)
    monkeypatch.setattr(dh, "is_broker_internal", lambda pid, **k: False)
    scan = dh.enumerate_device_holders()
    return {h.pid: h for h in scan.holders}, scan


def test_only_the_container_with_a_minted_tag_is_the_jobs(host):
    holders, scan = host
    assert sorted(holders) == [JOB_CTR, USER_CTR, FORGED_CTR, POD]
    assert holders[JOB_CTR].scoped and holders[JOB_CTR].contained and dh.broker_owned(holders[JOB_CTR])
    for pid in (USER_CTR, FORGED_CTR, POD):
        assert holders[pid].contained and not holders[pid].scoped and not dh.broker_owned(holders[pid])


def test_an_unreadable_environment_leaves_the_container_foreign(host, monkeypatch):
    os.remove(f"{dh.SCOPE_PROC_DIR}/{JOB_CTR}/environ")
    assert not dh.carries_job_tag(JOB_CTR) and not dh.make_holder(JOB_CTR, 1001).scoped


def test_an_environment_read_that_does_not_answer_leaves_the_container_foreign(host, monkeypatch):
    """A holder stuck in the kernel can hold the mmap lock an environ read waits on: the read is bounded."""
    seen = []
    monkeypatch.setattr(job_reap, "_bounded_read", lambda pid, name, timeout: seen.append((name, timeout)))
    assert not dh.carries_job_tag(JOB_CTR) and seen == [("environ", dh.JOB_TAG_READ_SEC)]


def test_a_finished_jobs_tag_no_longer_ties_its_container(host):
    dh.drop_job_tag(TAG)
    assert not dh.make_holder(JOB_CTR, 1001).scoped


def test_reclaim_signals_the_jobs_container_and_no_other(host):
    _, scan = host
    signals = []
    dh.reclaim_foreign_holders(
        grace_sec=0,
        select=lambda h: True,
        kill=lambda pid, sig: signals.append(pid),
        sleep=lambda _: None,
        rescan=lambda: scan,
        read_starttime=lambda pid: "fixed",
        getpgid=lambda pid: pid,
    )
    assert set(signals) == {JOB_CTR}


def test_the_dead_chip_stop_and_kill_take_the_jobs_container_and_no_other(host, monkeypatch):
    from tt_device_mcp import server as srv

    _, scan = host
    sent, journal = [], []
    monkeypatch.setattr(srv, "enumerate_device_holders", lambda: scan)
    monkeypatch.setattr(srv, "descends_from", lambda pid, ancestor: pid == ancestor)
    monkeypatch.setattr(srv, "is_broker_internal", lambda pid, **k: False)
    monkeypatch.setattr(srv.health_monitor, "fabric_check_proc", None, raising=False)
    monkeypatch.setattr(srv, "current_process", None, raising=False)
    monkeypatch.setattr(srv.os, "kill", lambda pid, sig: sent.append((pid, sig)))
    monkeypatch.setattr(srv, "_note_reader_killed", lambda *a, **k: None, raising=False)
    stopped = srv._stop_device_users("chip 16 left the bus")
    srv._signal_device_holders(
        "chip 16 left the bus", tuple(stopped), journal=lambda kind, **f: journal.append((kind, f))
    )
    assert {pid for pid, _ in sent} == {JOB_CTR}
    rows = [f for kind, f in journal if kind == "foreign_holder_not_signalled"]
    assert sorted(r["pid"] for r in rows[0]["foreign_left"]) == [USER_CTR, FORGED_CTR, POD]


@pytest.mark.asyncio
async def test_the_pre_reset_scan_counts_the_jobs_container_as_the_jobs_and_a_pod_as_foreign(host, monkeypatch):
    """Before a power cycle (04 I103) a holder outside the broker's jobs is foreign; the job's container is not."""
    holders, _ = host
    box = _Box(monkeypatch, [holders[JOB_CTR], holders[POD]], tenants=[holders[JOB_CTR], holders[POD]])
    result = await box.run(tenants_block=True, foreign_yield=True)
    assert [r["pid"] for r in result.tenants] == [JOB_CTR] and [r["pid"] for r in result.foreign] == [POD]
    assert box.sent == {}
