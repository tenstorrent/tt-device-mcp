# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0

"""DEVICE IDLE status (spec 03 I54): while a job holds the device, a 1 s host-side sampler says
whether the job is doing device work, and every status surface shows ``DEVICE IDLE for <n>`` once
it has done none for more than the threshold. Unknown is never shown as idle."""

import asyncio
import json
import os
import threading
from types import SimpleNamespace

import pytest

from tests import test_device_safety
from tests.conftest import fsm_healthy
from tests.test_device_safety import _run_one_job
from tt_device_mcp import cli, device_activity, device_holders, job_reap
from tt_device_mcp import server as srv
from tt_device_mcp.device_activity import (
    ACTIVE,
    IDLE,
    UNKNOWN,
    ActivityTracker,
    DeviceActivitySampler,
    JobActivitySource,
)


class Clock:
    def __init__(self, t: float = 100.0) -> None:
        self.t = t

    def __call__(self) -> float:
        return self.t


def _sampler(samples, clock=None, idle_after=1.0, interval=1.0):
    """A sampler fed ``samples`` (working, why) at ``interval`` steps of a fake clock, never started."""
    clock = clock or Clock()
    s = DeviceActivitySampler(lambda: (None, ""), interval=interval, idle_after=idle_after, clock=clock, wall=clock)
    for i, working in enumerate(samples):
        if i:
            clock.t += interval
        s.sample_once(working, "test")
    return s, clock


# --- the state machine ---------------------------------------------------------------------------


def test_a_gap_of_one_second_or_less_never_reads_idle():
    t = ActivityTracker(idle_after=1.0)
    assert t.observe(False, 0.0, 0.0) == ACTIVE
    assert t.observe(False, 0.5, 0.5) == ACTIVE
    assert t.observe(False, 1.0, 1.0) == ACTIVE, "exactly the threshold is not MORE than it"
    assert t.observe(True, 1.4, 1.4) == ACTIVE
    assert t.idle_total_sec() == 0.0


def test_a_gap_over_one_second_reads_idle_and_counts_up():
    t = ActivityTracker(idle_after=1.0)
    for now in (0.0, 1.0):
        t.observe(False, now, now)
    assert t.observe(False, 1.01, 1.01) == IDLE
    t.observe(False, 4.0, 4.0)
    v = t.view(4.0, 1.0)
    assert v["activity"] == IDLE
    assert v["idle_seconds"] == 4.0
    assert v["activity_label"] == "DEVICE IDLE for 4s"
    assert v["idle_since"] is not None


def test_idle_clears_on_the_first_sample_with_work_and_the_total_is_kept():
    t = ActivityTracker(idle_after=1.0)
    for now in (0.0, 1.0, 2.0, 3.0):
        t.observe(False, now, now)
    assert t.state == IDLE
    assert t.observe(True, 4.0, 4.0) == ACTIVE
    v = t.view(4.0, 1.0)
    assert v["activity_label"] == "active"
    assert v["idle_seconds"] is None
    assert v["idle_total_sec"] == 3.0
    # A new quiet stretch starts its own count from zero.
    assert t.observe(False, 5.0, 5.0) == ACTIVE
    assert t.observe(False, 6.5, 6.5) == IDLE
    assert t.idle_total_sec() == 4.5


def test_unknown_is_never_idle_and_restarts_the_count():
    t = ActivityTracker(idle_after=1.0)
    assert t.view(0.0, 1.0)["activity"] == UNKNOWN, "never sampled reads unknown"
    t.observe(False, 0.0, 0.0)
    t.observe(False, 1.0, 1.0)
    assert t.observe(None, 2.0, 2.0) == UNKNOWN
    assert t.view(2.0, 1.0)["activity_label"] == "activity unknown"
    # The quiet count starts over after a read that could not tell.
    assert t.observe(False, 3.0, 3.0) == ACTIVE
    assert t.observe(False, 4.0, 4.0) == ACTIVE
    assert t.observe(False, 4.5, 4.5) == IDLE


def test_a_stale_view_reads_unknown_not_the_last_idle():
    s, clock = _sampler([False, False, False])
    assert s.view()["activity"] == IDLE
    clock.t += device_activity.STALE_INTERVALS * s.interval + 0.1
    v = s.view()
    assert v["activity"] == UNKNOWN
    assert "not answered" in v["activity_why"]
    assert "IDLE" not in v["activity_label"]


# --- the source (read-only /proc and driver reads) -----------------------------------------------


@pytest.fixture
def proc(monkeypatch):
    """Fake driver holder record and per-pid CPU; every pid listed in ``members`` is in the job."""
    ns = SimpleNamespace(driver=(set(), True), cpu={}, members={4001, 4002})
    monkeypatch.setattr(device_holders, "_driver_holder_pids", lambda: ns.driver)
    monkeypatch.setattr(device_holders, "read_proc_cpu", lambda pid: ns.cpu.get(pid))
    monkeypatch.setattr(JobActivitySource, "_is_member", lambda self, p: p in ns.members)
    return ns


def test_no_job_process_holding_the_device_is_no_work(proc):
    proc.driver = ({9999}, True)  # a foreign holder is not the job's work
    working, why = JobActivitySource(4001)()
    assert working is False
    assert "no job process" in why


def test_a_holder_whose_cpu_moves_is_work_and_a_flat_one_is_not(proc):
    proc.driver = ({4001}, True)
    src = JobActivitySource(4001)
    proc.cpu[4001] = (10, "s")
    assert src()[0] is True, "the first sight of a holder counts as work"
    proc.cpu[4001] = (12, "s")
    assert src()[0] is True
    assert src()[0] is False, "flat CPU time on a holder is no device work"
    proc.cpu[4001] = (12, "t")  # a reused pid is a new process, not the same flat one
    assert src()[0] is True


def test_an_unreadable_holder_record_is_unknown(proc, monkeypatch):
    proc.driver = (set(), False)  # a device's record could not be read
    assert JobActivitySource(4001)()[0] is None
    # No driver record at all: fall back to the job's own fds; one unreadable is unknown.
    proc.driver = None
    monkeypatch.setattr(job_reap, "job_processes", lambda pid, scope, tag: {4001: None})
    monkeypatch.setattr(job_reap, "_holds_device", lambda p: None)
    assert JobActivitySource(4001)()[0] is None
    # A holder that exits between the two reads is unknown, not idle.
    proc.driver = ({4001}, True)
    proc.cpu.clear()
    assert JobActivitySource(4001)()[0] is None


# --- the chips a job opened (spec 03 I123) ------------------------------------------------------


@pytest.fixture
def chips(proc, monkeypatch):
    """The driver's per-chip holder record, in ``proc.by_chip`` ({chip index: pids}, complete)."""
    proc.by_chip = ({}, True)
    monkeypatch.setattr(device_holders, "_driver_holder_map", lambda: proc.by_chip)
    return proc


def test_the_opened_chips_are_the_ones_the_jobs_own_processes_held(chips):
    chips.driver = ({4001, 9999}, True)
    chips.by_chip = ({0: {4001}, 1: {9999}, 2: {4001, 9999}, 3: set()}, True)
    src = JobActivitySource(4001)
    src()
    assert src.opened_chips() == frozenset({0, 2}), "a foreign holder's chip is not the job's"


def test_the_opened_chips_accumulate_over_every_sample(chips):
    chips.driver = ({4001}, True)
    src = JobActivitySource(4001)
    chips.by_chip = ({0: {4001}}, True)
    src()
    chips.by_chip = ({1: {4001}}, True)
    src()
    chips.driver = (set(), True)  # the job let go before the last sample
    src()
    assert src.opened_chips() == frozenset({0, 1})


@pytest.mark.parametrize("record", [None, ({0: {4001}}, False)], ids=["no-record", "incomplete-record"])
def test_a_holder_the_sampler_cannot_place_on_a_chip_makes_the_set_unknown(chips, record):
    chips.driver = ({4001}, True)
    src = JobActivitySource(4001)
    chips.by_chip = ({0: {4001}}, True)
    src()
    chips.by_chip = record
    src()
    assert src.opened_chips() is None


def test_a_job_that_was_never_seen_holding_a_chip_has_no_opened_set(chips):
    chips.driver = ({9999}, True)
    chips.by_chip = ({0: {9999}}, True)
    src = JobActivitySource(4001)
    src()
    assert src.opened_chips() is None


# --- the tt-metal tree a job ran from (spec 03 I123) --------------------------------------------

RING = "struct go_ring_t { go_msg_t slot[8]; };\nstruct mailboxes_t { go_ring_t go_messages[9]; };\n"
FLAT = "struct mailboxes_t { go_msg_t go_messages[1]; };\n"


def _tree(path, text):
    header = path / "tt_metal/hw/inc/hostdev/dev_msgs.h"
    header.parent.mkdir(parents=True)
    header.write_text(text)
    return path


@pytest.fixture
def holders(chips, monkeypatch, tmp_path):
    """Adds a job process that holds the device: ``holders(pid, mapped library, TT_METAL_HOME, root)``."""
    monkeypatch.setattr(job_reap, "LEFTOVER_PROC_DIR", str(tmp_path / "proc"))
    chips.driver = (set(), True)

    def add(pid, lib=None, home=None, root="/"):
        d = tmp_path / "proc" / str(pid)
        d.mkdir(parents=True, exist_ok=True)
        line = "7f00-7f01 r-xp 00000000 08:01 12 "
        (d / "maps").write_text("7f02-7f03 rw-p 00000000 00:00 0 \n" + (f"{line}  {lib}\n" if lib else ""))
        (d / "environ").write_text(f"A=1\0TT_METAL_HOME={home}\0" if home else "A=1\0")
        (d / "ns").mkdir(exist_ok=True)
        if not (d / "ns/mnt").is_symlink():
            (d / "ns/mnt").symlink_to(os.readlink("/proc/self/ns/mnt"))
        if not (d / "root").is_symlink():
            (d / "root").symlink_to(root)
        chips.members.add(pid)
        chips.driver[0].add(pid)
        chips.cpu[pid] = (1, "s")

    return add


def _layout(src):
    src()
    for t in list(src._layout_reads.values()):
        t.join(5)
    return src.core_layout()


@pytest.mark.parametrize("lib", ["build_Release/lib/libtt_metal.so", "build/tt_metal/libtt_metal.so"])
def test_the_layout_is_the_one_of_the_tree_the_holder_mapped_its_library_from(holders, tmp_path, lib):
    tree = _tree(tmp_path / "ran", RING)
    holders(4001, tree / lib, home=tmp_path / "gone")
    holders(4002)  # a holder that does not run tt-metal says nothing
    src = JobActivitySource(4001)
    assert _layout(src) == "ring"
    device_holders._driver_holder_pids()[0].clear()
    assert _layout(src) == "ring", "kept after the process is gone"


def test_a_library_built_outside_its_tree_is_placed_by_the_processs_own_tt_metal_home(holders, tmp_path):
    holders(4001, tmp_path / "out/build/lib/libtt_metal.so", home=_tree(tmp_path / "ran", FLAT))
    assert _layout(JobActivitySource(4001)) == "flat112"


def test_a_tree_in_a_container_is_read_through_the_processs_root(holders, tmp_path):
    _tree(tmp_path / "rootfs/work", RING)
    holders(4001, "/work/build/lib/libtt_metal.so", root=tmp_path / "rootfs")
    assert _layout(JobActivitySource(4001)) == "ring"


def test_a_symlink_in_a_container_is_never_followed_to_a_host_tree(holders, tmp_path):
    host_tree = _tree(tmp_path / "host", RING)
    (tmp_path / "rootfs").mkdir()
    (tmp_path / "rootfs/work").symlink_to(host_tree)
    holders(4001, "/out/build/lib/libtt_metal.so", home="/work", root=tmp_path / "rootfs")
    assert _layout(JobActivitySource(4001)) is None


def test_a_process_with_its_own_mounts_gets_no_symlink_followed_either(holders, tmp_path):
    (tmp_path / "link").symlink_to(_tree(tmp_path / "ran", RING))
    holders(4001, "/out/build/lib/libtt_metal.so", home=tmp_path / "link")
    assert _layout(JobActivitySource(4001)) == "ring", "the broker's own view: a symlink means the same"
    mnt = tmp_path / "proc/4001/ns/mnt"
    mnt.unlink()
    mnt.symlink_to("mnt:[1]")
    assert _layout(JobActivitySource(4001)) is None


def test_a_home_with_dot_dot_is_refused_and_the_runtime_root_comes_first(holders, tmp_path):
    ran, other = _tree(tmp_path / "ran", RING), _tree(tmp_path / "other", FLAT)
    holders(4001, "/out/build/lib/libtt_metal.so", home=f"{tmp_path}/x/../ran")
    assert _layout(JobActivitySource(4001)) is None
    (tmp_path / "proc/4001/environ").write_text(f"TT_METAL_HOME={other}\0TT_METAL_RUNTIME_ROOT={ran}\0")
    assert _layout(JobActivitySource(4001)) == "ring"


def test_without_the_drivers_record_an_exited_child_does_not_hide_the_layout(holders, chips, monkeypatch, tmp_path):
    holders(4001, _tree(tmp_path / "ran", RING) / "build/lib/libtt_metal.so")
    chips.driver = None
    monkeypatch.setattr(job_reap, "job_processes", lambda pid, scope, tag: {4001: None, 4002: None})
    monkeypatch.setattr(job_reap, "_holds_device", lambda p: True if p == 4001 else None)
    monkeypatch.setattr(job_reap, "_read_stat", lambda p: None)
    src = JobActivitySource(4001)
    assert _layout(src) == "ring"
    monkeypatch.setattr(job_reap, "_read_stat", lambda p: SimpleNamespace(state="S"))
    assert _layout(src) is None, "a live process whose fds cannot be read may hold the device"


def test_samples_that_stalled_give_no_layout(holders, monkeypatch, tmp_path):
    holders(4001, _tree(tmp_path / "ran", RING) / "build/lib/libtt_metal.so")
    src = JobActivitySource(4001)
    assert _layout(src) == "ring"
    src._sampled_at -= 6
    assert src.core_layout() is None, "the last sample is too old"
    assert _layout(src) is None, "a gap stays a gap once the samples go on"


def test_trees_that_differ_or_cannot_be_told_give_no_layout(holders, tmp_path):
    assert _layout(JobActivitySource(4001)) is None, "no holder"
    holders(4001, _tree(tmp_path / "a", RING) / "build/lib/libtt_metal.so")
    assert _layout(JobActivitySource(4001)) == "ring"
    holders(4002, tmp_path / "nowhere/build/lib/libtt_metal.so")
    assert _layout(JobActivitySource(4001)) is None, "one that cannot be told"
    holders(4002, _tree(tmp_path / "b", FLAT) / "build/lib/libtt_metal.so")
    assert _layout(JobActivitySource(4001)) is None, "two that differ"
    (tmp_path / "proc/4002/maps").write_text("")
    assert _layout(JobActivitySource(4001)) is None, "one that is exiting"
    (tmp_path / "proc/4002/maps").unlink()
    assert _layout(JobActivitySource(4001)) is None, "one whose maps cannot be read"


def test_a_sample_that_could_not_see_every_holder_gives_no_layout(holders, chips, tmp_path):
    holders(4001, _tree(tmp_path / "a", RING) / "build/lib/libtt_metal.so")
    seen, partial = JobActivitySource(4001), JobActivitySource(4001)
    assert _layout(seen) == _layout(partial) == "ring"
    del chips.cpu[4001]
    assert _layout(seen) == "ring", "a holder already read that is now gone"
    chips.driver[0].add(4002)
    assert _layout(seen) is None, "one gone before it was read"
    chips.driver = ({4001}, False)
    assert _layout(partial) is None, "an incomplete holder record"


def test_a_holder_that_loads_the_library_later_is_looked_at_again(holders, tmp_path):
    holders(4001)
    src = JobActivitySource(4001)
    assert _layout(src) is None
    holders(4001, _tree(tmp_path / "ran", RING) / "build/lib/libtt_metal.so")
    assert _layout(src) == "ring"


def test_a_stuck_tree_read_delays_no_sample_and_is_not_started_twice(holders, monkeypatch):
    holders(4001)
    release, calls = threading.Event(), []
    monkeypatch.setattr(
        device_activity, "_process_layout", lambda pid: (calls.append(pid), release.wait(10)) and (0, 0)
    )
    src = JobActivitySource(4001)
    try:
        assert src()[0] is True and src()[0] is False
        assert calls == [4001] and src.core_layout() is None
    finally:
        release.set()


def test_the_runner_keeps_the_layout_until_the_post_job_read(monkeypatch, clear_job_state):
    job = _running_idle_job(monkeypatch)
    monkeypatch.setattr(srv._job_activity["970"].source, "core_layout", lambda: "ring", raising=False)
    srv._stop_job_activity("970", job)
    assert srv._job_ran_layout.pop("970") == "ring"


def test_the_runner_keeps_the_opened_chips_as_pci_addresses_until_the_post_job_read(monkeypatch, clear_job_state):
    job = _running_idle_job(monkeypatch)
    monkeypatch.setattr(srv._job_activity["970"].source, "opened_chips", lambda: frozenset({0, 2}), raising=False)
    srv._stop_job_activity("970", job)
    monkeypatch.setattr(srv, "chip_pci_bdfs", lambda: {0: "0000:01:00.0", 1: "0000:02:00.0", 2: "0000:03:00.0"})
    assert srv._opened_chip_bdfs(srv._job_opened_chips.pop("970")) == frozenset({"0000:01:00.0", "0000:03:00.0"})
    assert "970" not in srv._job_opened_chips


@pytest.mark.parametrize(
    "opened, bdfs",
    [(None, {0: "0000:01:00.0"}), (frozenset({5}), {0: "0000:01:00.0"})],
    ids=["no-set", "chip-without-an-address"],
)
def test_an_opened_set_that_cannot_be_named_by_address_is_unknown(monkeypatch, opened, bdfs):
    monkeypatch.setattr(srv, "chip_pci_bdfs", lambda: bdfs)
    assert srv._opened_chip_bdfs(opened) is None


def test_every_finished_job_tells_the_monitor_which_chips_it_opened(monkeypatch, clear_job_state):
    told = []
    monkeypatch.setattr(srv, "health_monitor", SimpleNamespace(note_job_opened=told.append))
    monkeypatch.setattr(srv, "chip_pci_bdfs", lambda: {0: "0000:01:00.0", 2: "0000:03:00.0"})
    job = _running_idle_job(monkeypatch)
    monkeypatch.setattr(srv._job_activity["970"].source, "opened_chips", lambda: frozenset({0, 2}), raising=False)
    srv._stop_job_activity("970", job)
    srv._stop_job_activity("973", None)  # a job with no sampler: not known
    assert told == [frozenset({"0000:01:00.0", "0000:03:00.0"}), None]


def test_a_new_job_with_a_recycled_id_starts_with_no_opened_set(monkeypatch, clear_job_state):
    monkeypatch.setitem(srv._job_opened_chips, "972", frozenset({0}))
    srv._start_job_activity("972", 1234, None, None)
    try:
        assert "972" not in srv._job_opened_chips
    finally:
        srv._stop_job_activity("972", None)


# --- cadence and lifetime ------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_sampler_reads_once_per_interval_and_a_failed_read_is_unknown():
    clock = Clock()
    sleeps = []
    reads = []

    def source():
        reads.append(clock.t)
        clock.t += 0.2  # each read takes 0.2 s of the interval
        if len(reads) == 2:
            raise OSError("boom")
        return False, "quiet"

    async def sleep(sec):
        sleeps.append(sec)
        clock.t += sec
        if len(sleeps) == 4:
            raise asyncio.CancelledError

    s = DeviceActivitySampler(source, interval=1.0, idle_after=1.0, clock=clock, wall=clock, sleep=sleep)
    with pytest.raises(asyncio.CancelledError):
        await s.run()
    assert sleeps == pytest.approx([0.8] * 4), "the read time comes out of the 1 s interval"
    assert [round(b - a, 6) for a, b in zip(reads, reads[1:])] == [1.0] * 3
    assert s.tracker.samples == 4
    assert s.tracker.why == "quiet"


@pytest.mark.asyncio
async def test_the_sampler_runs_only_while_the_job_runs(monkeypatch, clear_job_state):
    """Started at spawn with the job's pid, stopped once the process is gone and before the
    post-job gate, and the job keeps its idle total."""
    made = []

    class Recording(DeviceActivitySampler):
        def __init__(self, source, **kw):
            super().__init__(lambda: (False, "quiet"), interval=0.01, idle_after=0.0)
            self.pid = source.pid
            made.append(self)

    monkeypatch.setattr(device_activity, "DeviceActivitySampler", Recording)
    job, *_ = await _run_one_job(monkeypatch, "961", privsep=False, scope_active=True)
    assert len(made) == 1, "one sampler per job"
    assert made[0].pid, "the sampler follows the job's own process"
    assert made[0].task is not None and made[0].task.done(), "the sampler outlived the job"
    assert srv._job_activity == {}
    assert job.idle_total_sec is not None


@pytest.mark.asyncio
async def test_the_sampler_is_stopped_before_the_post_job_gate(monkeypatch, clear_job_state):
    seen_at_gate = []

    async def _gate(job_log_file, job_failed=False, clean_exit_code=None, **_):
        seen_at_gate.append(dict(srv._job_activity))

    class Quiet(DeviceActivitySampler):
        def __init__(self, source, **kw):
            super().__init__(lambda: (False, "quiet"), interval=0.01, idle_after=0.0)

    monkeypatch.setattr(device_activity, "DeviceActivitySampler", Quiet)
    real_job_end = srv._pcie_job_end

    async def _slow_job_end(job_id):
        # The job is already marked finished here; a slow host can sit this long before the gate.
        await asyncio.sleep(0.2)
        await real_job_end(job_id)

    monkeypatch.setattr(srv, "_pcie_job_end", _slow_job_end)
    # _run_one_job quiets the gate with a no-op; watch it instead.
    monkeypatch.setattr(
        test_device_safety, "_quiet_post_job_gate", lambda mp: mp.setattr(srv, "_verify_device_after_job", _gate)
    )
    await _run_one_job(monkeypatch, "962", privsep=False, scope_active=True, until=lambda: bool(seen_at_gate))
    assert seen_at_gate, "the post-job gate never ran"
    assert seen_at_gate == [{}], "the sampler was still running on the between-jobs path"


def test_a_sampler_that_cannot_start_leaves_the_job_alone(monkeypatch, clear_job_state):
    def boom(*a, **k):
        raise RuntimeError("no loop")

    monkeypatch.setattr(device_activity, "DeviceActivitySampler", boom)
    srv._start_job_activity("963", 1234, None, None)
    assert srv.job_activity_view("963") is None
    srv._stop_job_activity("963", None)  # nothing to stop: no error


# --- the surfaces --------------------------------------------------------------------------------


def _running_idle_job(monkeypatch, job_id="970", samples=(False, False, False, False, False)):
    job = srv.Job(id=job_id, owner="tenant", workspace="/tmp/ws", command="sleep 600", queued_at="2026-10-14T09:59:00")
    job.status = srv.JobStatus.RUNNING
    job.started_at = "2026-10-14T10:00:00"
    srv.jobs[job_id] = job
    sampler, _ = _sampler(list(samples))
    monkeypatch.setitem(srv._job_activity, job_id, sampler)
    return job


def test_queue_status_shows_device_idle_on_the_running_row(monkeypatch, clear_job_state):
    _running_idle_job(monkeypatch)
    row = srv._get_queue_status()["running"][0]
    assert row["activity"] == IDLE
    assert row["activity_label"] == "DEVICE IDLE for 4s"
    assert row["idle_seconds"] == 4.0


def test_queue_status_without_a_sampler_has_no_activity_fields(clear_job_state):
    job = srv.Job(id="971", owner="tenant", workspace="/tmp/ws", command="x", queued_at="t")
    job.status = srv.JobStatus.RUNNING
    srv.jobs["971"] = job
    assert "activity" not in srv._get_queue_status()["running"][0]


def test_health_carries_the_running_jobs_activity(monkeypatch, clear_job_state):
    fsm_healthy(srv)
    assert "device_activity" not in srv._health_payload(), "absent while no job runs"
    _running_idle_job(monkeypatch)
    act = srv._health_payload()["device_activity"]
    assert act["job_id"] == "970"
    assert act["activity"] == IDLE
    assert act["activity_label"].startswith("DEVICE IDLE for ")


@pytest.mark.asyncio
async def test_job_status_tool_shows_idle_while_running_and_the_total_after(monkeypatch, clear_job_state):
    from tt_device_mcp.socket_transport import current_peer_uid, current_via_mcp

    job = _running_idle_job(monkeypatch)
    mcp = srv.create_mcp_server()
    tok, mtok = current_peer_uid.set(4242), current_via_mcp.set(False)
    try:
        out = json.loads((await mcp.call_tool("tt_device_job_status", {"params": {"job_id": "970"}})).content[0].text)
        assert out["activity_label"] == "DEVICE IDLE for 4s"

        srv._stop_job_activity("970", job)
        job.status = srv.JobStatus.COMPLETED
        job.finished_at = "2026-10-14T10:10:00"
        out = json.loads((await mcp.call_tool("tt_device_job_status", {"params": {"job_id": "970"}})).content[0].text)
        assert "activity_label" not in out, "a finished job has no live activity"
        assert out["idle_total_sec"] == 4.0
    finally:
        current_peer_uid.reset(tok)
        current_via_mcp.reset(mtok)


@pytest.mark.asyncio
async def test_job_status_tool_keeps_the_idle_total_for_a_finished_job_only(monkeypatch, clear_job_state):
    """The end-of-run total is a finished job's field: in the window after _stop_job_activity set it and before the
    runner marks the job finished, the status shows no total (spec 03 I54)."""
    from tt_device_mcp.socket_transport import current_peer_uid, current_via_mcp

    job = _running_idle_job(monkeypatch)
    mcp = srv.create_mcp_server()
    tok, mtok = current_peer_uid.set(4242), current_via_mcp.set(False)
    try:
        srv._stop_job_activity("970", job)
        assert job.status == srv.JobStatus.RUNNING and job.idle_total_sec is not None
        out = json.loads((await mcp.call_tool("tt_device_job_status", {"params": {"job_id": "970"}})).content[0].text)
        assert "idle_total_sec" not in out, "a job still running reports no end-of-run total"
        assert "readopted" not in out
    finally:
        current_peer_uid.reset(tok)
        current_via_mcp.reset(mtok)


def test_the_footer_records_the_idle_total_and_still_parses(tmp_path, clear_job_state):
    job = srv.Job(id="972", owner="tenant", workspace="/tmp", command="x", queued_at="2026-10-14T10:00:00")
    job.status = srv.JobStatus.COMPLETED
    job.exit_code = 0
    job.started_at = "2026-10-14T10:00:01"
    job.finished_at = "2026-10-14T10:00:11"
    job.idle_total_sec = 6.0
    log = tmp_path / "job.log"
    log.write_text("")
    srv.write_job_log_footer(log, job)
    lines = log.read_text().splitlines()
    assert "DEVICE IDLE: 6.0s" in lines
    parsed = srv._parse_job_log_footer(lines)
    assert parsed.get("status") or parsed, "the footer no longer parses"
    assert "RUNTIME:     10.0s" in lines


def test_the_cli_overview_marks_only_an_idle_job():
    base = {"id": "973", "owner": "tenant", "command": "sleep 600", "started_at": None}
    idle = dict(base, activity="idle", activity_label="DEVICE IDLE for 4m12s")
    lines = cli.overview_lines([idle], [], [])
    assert any(line.strip() == "DEVICE IDLE for 4m12s" for line in lines)
    for state, label in (("active", "active"), ("unknown", "activity unknown"), (None, None)):
        row = dict(base, activity=state, activity_label=label)
        assert not any("IDLE" in line for line in cli.overview_lines([row], [], [])), state


def test_cli_status_of_one_job_prints_its_device_line(monkeypatch, capsys):
    answer = {"job_id": "974", "status": "running", "command": "x", "activity_label": "DEVICE IDLE for 9s"}
    monkeypatch.setattr(cli, "is_daemon_running", lambda port: True)
    monkeypatch.setattr(cli, "mcp_tool_call", lambda port, tool, args: dict(answer))
    args = SimpleNamespace(port=0, target=None, job="974")
    assert cli.cmd_status(args) == 0
    assert "Device:  DEVICE IDLE for 9s" in capsys.readouterr().out

    answer = {"job_id": "974", "status": "completed", "command": "x", "idle_total_sec": 9.0}
    assert cli.cmd_status(args) == 0
    assert "Idle:    9.0s" in capsys.readouterr().out


def test_watch_redraws_every_second(monkeypatch, capsys):
    assert cli.WATCH_INTERVAL_SEC == 1.0
    slept = []

    def _sleep(sec):
        slept.append(sec)
        raise KeyboardInterrupt

    monkeypatch.setattr(cli, "is_daemon_running", lambda port: True)
    monkeypatch.setattr(cli, "_overview", lambda port, limit, color: (["RUNNING"], None))
    monkeypatch.setattr(cli.time, "sleep", _sleep)
    assert cli.cmd_watch(SimpleNamespace(port=0, count=None)) == 0
    assert slept == [1.0]
