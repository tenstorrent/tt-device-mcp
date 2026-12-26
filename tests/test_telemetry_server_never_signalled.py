# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""The cluster's telemetry server holds the device for as long as the node is up, in a container the broker did not
start. No path of the broker ever stops, signals or kills it, or another process of its pod: not the dead-chip stop and
kill, not the pre-reset holder scan, not a reclaim, not the in-flight reader cut (spec 04 I6).

The tests stage the /proc tree of a node whose device is held by the server (root, in a kubepods container scope), by a
second process of the same pod, and by one tenant. They use only the staged tree and the public seams, so they also run
against the tree before the fix, where the dead-chip kill signals the server."""

import os
import signal
import types

import pytest

from tests.test_pre_reset_holder_scan import _Box
from tt_device_mcp import device_holders as dh
from tt_device_mcp import pre_reset_scan as prs
from tt_device_mcp import server as srv


@pytest.fixture(autouse=True)
def _owned(broker_owned_holders):
    """These tests cover how the broker signals its own holders (spec 05 I15 keeps it off any other)."""


SERVER = 3927038
POD_HELPER = 3927100
TENANT = 144208
OTHER_POD_ROOT = 5000
POD = "kubepods-burstable-podb6e0.slice"
POD_CGROUP = f"0::/kubepods.slice/kubepods-burstable.slice/{POD}/cri-containerd-{{}}.scope\n"
OTHER_POD_CGROUP = "0::/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod99.slice/cri-containerd-9.scope\n"
USER_CGROUP = "0::/user.slice/user-2008.slice/session-3.scope\n"


def _stage(proc, pid, *, cgroup, comm, exe=None):
    d = proc / str(pid)
    d.mkdir(parents=True)
    (d / "cgroup").write_text(cgroup)
    (d / "comm").write_text(comm + "\n")
    if exe:
        os.symlink(exe, d / "exe")


@pytest.fixture
def node(tmp_path, monkeypatch):
    """Holders: the telemetry server, a helper of its pod with another name, a root process of another pod, a tenant."""
    proc = tmp_path / "proc"
    _stage(
        proc,
        SERVER,
        cgroup=POD_CGROUP.format("a1"),
        comm="tt_telemetry_se",
        exe="/tt-telemetry/build/bin/tt_telemetry_server",
    )
    _stage(proc, POD_HELPER, cgroup=POD_CGROUP.format("a2"), comm="sidecar", exe="/usr/bin/sidecar")
    _stage(proc, OTHER_POD_ROOT, cgroup=OTHER_POD_CGROUP, comm="inference", exe="/usr/bin/inference")
    _stage(proc, TENANT, cgroup=USER_CGROUP, comm="python3", exe="/usr/bin/python3")
    driver = tmp_path / "driver"
    (driver / "0").mkdir(parents=True)
    pids = (SERVER, POD_HELPER, OTHER_POD_ROOT, TENANT)
    (driver / "0" / "pids").write_text("".join(f"{p}\n" for p in pids))
    uids = {SERVER: 0, POD_HELPER: 0, OTHER_POD_ROOT: 0, TENANT: 2008}
    monkeypatch.setattr(dh, "SCOPE_PROC_DIR", str(proc))
    monkeypatch.setattr(dh, "DRIVER_PROC_DIR", str(driver))
    monkeypatch.setattr(dh, "_proc_uid", lambda pid: uids.get(pid))
    monkeypatch.setattr(dh, "_process_holds_device", lambda pid: True)
    return dh.enumerate_device_holders()


def _by_pid(scan):
    return {h.pid: h for h in scan.holders}


def test_the_server_and_its_pod_are_infrastructure_and_nothing_else_is(node):
    holders = _by_pid(node)
    assert holders[SERVER].infra and holders[POD_HELPER].infra
    assert not holders[OTHER_POD_ROOT].infra and holders[OTHER_POD_ROOT].contained
    assert not holders[TENANT].infra
    assert [h.pid for h in node.foreign_holders(None)] == [OTHER_POD_ROOT, TENANT]


def test_the_server_is_found_by_comm_when_its_exe_is_unreadable(node, tmp_path):
    os.unlink(tmp_path / "proc" / str(SERVER) / "exe")
    assert _by_pid(dh.enumerate_device_holders())[SERVER].infra


def test_a_server_name_under_a_tenant_uid_or_in_a_job_scope_is_still_a_tenant(node, tmp_path, monkeypatch):
    proc = tmp_path / "proc"
    monkeypatch.setattr(dh, "_proc_uid", lambda pid: 2008 if pid == SERVER else 0)
    assert not _by_pid(dh.enumerate_device_holders())[SERVER].infra
    monkeypatch.setattr(dh, "_proc_uid", lambda pid: 0)
    (proc / str(SERVER) / "cgroup").write_text("0::/system.slice/ttdev-job-7.scope\n")
    assert not _by_pid(dh.enumerate_device_holders())[SERVER].infra


@pytest.fixture
def dead_chip(monkeypatch, node):
    """The broker's dead-chip stop and kill over the staged node; every signal is recorded, none is sent."""
    sent = []
    monkeypatch.setattr(srv, "enumerate_device_holders", lambda: node)
    monkeypatch.setattr(srv.health_monitor, "fabric_check_proc", None, raising=False)
    monkeypatch.setattr(srv, "current_process", None, raising=False)
    monkeypatch.setattr(srv.os, "kill", lambda pid, sig: sent.append((pid, sig)))
    monkeypatch.setattr(srv, "_note_reader_killed", lambda *a, **k: None, raising=False)
    return sent


def test_the_dead_chip_stop_and_kill_leave_the_server_and_its_pod_alone(dead_chip):
    """The reported case: a chip dropped while the telemetry server held the device."""
    stopped = srv._stop_device_users("chip 16 left the bus")
    killed, survivors = srv._signal_device_holders("chip 16 left the bus", tuple(stopped))
    assert {pid for pid, _ in dead_chip} == {OTHER_POD_ROOT, TENANT}
    assert (SERVER, signal.SIGSTOP) not in dead_chip and (SERVER, signal.SIGKILL) not in dead_chip
    assert sorted(s["pid"] for s in stopped) == [OTHER_POD_ROOT, TENANT]
    assert sorted(k["pid"] for k in killed) == [OTHER_POD_ROOT, TENANT] and survivors == []


def test_the_in_flight_reader_cut_selects_neither_the_server_nor_its_pod(node):
    holders = _by_pid(node)
    assert not srv._inflight_reader(holders[SERVER]) and not srv._inflight_reader(holders[POD_HELPER])
    assert srv._inflight_reader(holders[TENANT])


@pytest.mark.parametrize("select", [None, lambda h: True], ids=["tenant-rule", "select-everything"])
def test_reclaim_never_signals_the_server_or_its_pod(node, select):
    signals = []
    res = dh.reclaim_foreign_holders(
        grace_sec=0,
        select=select,
        kill=lambda pid, sig: signals.append(pid),
        sleep=lambda _: None,
        rescan=lambda: node,
        read_starttime=lambda pid: "fixed",
        getpgid=lambda pid: pid,
    )
    assert SERVER not in signals and POD_HELPER not in signals
    assert {h.pid for h in res.signalled} == {OTHER_POD_ROOT, TENANT}


@pytest.mark.asyncio
@pytest.mark.parametrize("foreign_yield", [False, True], ids=["operator-reset", "escalation"])
async def test_the_pre_reset_scan_never_signals_the_server_or_its_pod(monkeypatch, node, foreign_yield):
    box = _Box(monkeypatch, node.holders)
    monkeypatch.setattr(prs, "is_tenant", dh.is_tenant)
    await box.run(tenants_block=False, foreign_yield=foreign_yield)
    assert SERVER not in box.sent and POD_HELPER not in box.sent
    assert set(box.sent) <= {OTHER_POD_ROOT, TENANT}


def test_a_holder_row_built_for_one_pid_is_classified_like_a_scanned_one(node):
    """The pre-reset scan builds a row for a pid the driver names but the scan could not attribute."""
    assert dh.make_holder(SERVER, 0).infra and dh.make_holder(POD_HELPER, 0).infra
    assert not dh.make_holder(TENANT, 2008).infra


def _rescan(tmp_path, monkeypatch, pid, *, cgroup, exe, uid=0):
    """Stage one more driver-named holder next to the node's and scan again."""
    _stage(tmp_path / "proc", pid, cgroup=cgroup, comm=os.path.basename(exe)[:15], exe=exe)
    with open(tmp_path / "driver" / "0" / "pids", "a") as f:
        f.write(f"{pid}\n")
    monkeypatch.setattr(dh, "_proc_uid", lambda p: 2008 if p == TENANT else (uid if p == pid else 0))
    return _by_pid(dh.enumerate_device_holders())[pid]


def test_the_dead_chip_kill_journals_the_infrastructure_it_leaves(dead_chip, monkeypatch):
    """The server may still map the lost chip: it is not signalled, and the record says so, once per kill."""
    rows = []
    early = []
    monkeypatch.setattr(srv, "health_event", lambda kind, **f: early.append(kind))
    stopped = srv._stop_device_users("chip 16 left the bus")
    assert early == [], "the stop before the remove writes no journal row"

    groups = []
    monkeypatch.setattr(srv.health_monitor, "fabric_check_proc", types.SimpleNamespace(pid=7001), raising=False)
    monkeypatch.setattr(srv.health_monitor, "note_fabric_check_killed", lambda *a, **k: None, raising=False)
    monkeypatch.setattr(srv.os, "killpg", lambda pid, sig: groups.append(pid))
    monkeypatch.setattr(srv, "job_processes", lambda pid: {}, raising=False)

    def journal(kind, **f):
        rows.append((kind, f, len(groups)))

    killed, survivors = srv._signal_device_holders("chip 16 left the bus", tuple(stopped), journal)
    assert [kind for kind, _, _ in rows] == ["infra_holder_not_signalled"]
    assert groups == [7001] and rows[0][2] == 1, "the row is written after the fabric check's kill, never ahead of it"
    fields = rows[0][1]
    assert fields["host_at_risk"] is True and fields["reason"] == "chip 16 left the bus"
    assert sorted(fields["infra_left"], key=lambda r: r["pid"]) == [
        {"pid": SERVER, "exe": "tt_telemetry_server"},
        {"pid": POD_HELPER, "exe": "sidecar"},
    ]
    assert survivors == [] and {pid for pid, _ in dead_chip} == {OTHER_POD_ROOT, TENANT}
    # no writer given (the broker's own kill path): the synchronous journal takes the row
    sync = []
    monkeypatch.setattr(srv, "health_event", lambda kind, **f: sync.append(kind))
    srv._signal_device_holders("chip 16 left the bus", ())
    assert sync == ["infra_holder_not_signalled"]


def test_a_kill_with_no_infrastructure_journals_nothing(dead_chip, monkeypatch, node):
    rows = []
    only_tenants = dh.HolderScan(source="driver")
    only_tenants.holders = [h for h in node.holders if not h.infra]
    monkeypatch.setattr(srv, "enumerate_device_holders", lambda: only_tenants)
    srv._signal_device_holders("chip 16 left the bus", (), lambda kind, **f: rows.append(kind))
    assert rows == []


def test_the_infrastructure_record_names_the_deleted_exe_and_adds_no_survivor(dead_chip, tmp_path):
    """A server replaced on disk reads ``... (deleted)``: the record names it without the suffix, and it is no survivor."""
    exe = tmp_path / "proc" / str(SERVER) / "exe"
    os.unlink(exe)
    os.symlink("/tt-telemetry/build/bin/tt_telemetry_server (deleted)", exe)
    rows = []
    _, survivors = srv._signal_device_holders("lost", (), lambda kind, **f: rows.append(f))
    assert {"pid": SERVER, "exe": "tt_telemetry_server"} in rows[0]["infra_left"] and survivors == []


def test_an_exe_marked_deleted_is_still_the_server(node, tmp_path):
    exe = tmp_path / "proc" / str(SERVER) / "exe"
    os.unlink(exe)
    os.symlink("/tt-telemetry/build/bin/tt_telemetry_server (deleted)", exe)
    os.unlink(tmp_path / "proc" / str(SERVER) / "comm")
    assert _by_pid(dh.enumerate_device_holders())[SERVER].infra


def test_the_infra_holders_env_var_names_more_infrastructure(node, tmp_path, monkeypatch):
    """A name in TT_DEVICE_MCP_INFRA_HOLDERS (exe basename, comma list, blanks ignored) is infrastructure under a low uid, and no tenant."""
    other = "/opt/node-agent/bin/chip-exporter"
    outside = "0::/system.slice/exporter.service\n"
    assert not _rescan(tmp_path, monkeypatch, 6001, cgroup=outside, exe=other).infra
    monkeypatch.setenv(dh.INFRA_HOLDERS_ENV, " chip-exporter , ,other-name")
    assert _by_pid(dh.enumerate_device_holders())[6001].infra
    assert not _rescan(tmp_path, monkeypatch, 6002, cgroup=USER_CGROUP, exe=other, uid=2008).infra
    # the env name makes no other process infrastructure
    assert not _by_pid(dh.enumerate_device_holders())[OTHER_POD_ROOT].infra


def test_a_scan_walks_proc_once_for_every_pod_holder(node, tmp_path, monkeypatch):
    """The pod match is built once per scan, not once per holder that sits in a pod."""
    for pid in (6101, 6102, 6103, 6104):
        _rescan(tmp_path, monkeypatch, pid, cgroup=POD_CGROUP.format(pid), exe="/usr/bin/worker")
    walks = []
    real = os.listdir
    proc = str(tmp_path / "proc")
    monkeypatch.setattr(dh.os, "listdir", lambda p=".": walks.append(p) or real(p) if str(p) == proc else real(p))
    scan = dh.enumerate_device_holders()
    assert all(_by_pid(scan)[pid].infra for pid in (POD_HELPER, 6101, 6102, 6103, 6104))
    assert walks.count(proc) <= 1


@pytest.mark.parametrize(
    "cgroup, is_pod",
    [
        (
            "0::/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod6e0_1f.slice/cri-containerd-a.scope\n",
            True,
        ),
        ("0::/kubepods.slice/kubepods-pod6e01.slice/cri-containerd-a.scope\n", True),
        (
            "0::/kubepods.slice/kubepods-besteffort.slice/kubepods-besteffort-pod6e01.slice/cri-containerd-a.scope\n",
            True,
        ),
        ("0::/kubepods/burstable/pod6e0b1f3a-1/abcdef\n", True),
        ("0::/kubelet.slice/kubelet-kubepods.slice/kubelet-kubepods-pod6e01.slice/cri-containerd-a.scope\n", True),
        ("0::/system.slice/web-pod7.slice/app.scope\n", False),
        ("0::/user.slice/user-2008.slice/user@2008.service/app-pod1.slice/x.scope\n", False),
        ("0::/system.slice/podman-4.service\n", False),
    ],
    ids=[
        "systemd-qos",
        "systemd-guaranteed",
        "systemd-besteffort",
        "cgroupfs",
        "custom-cgroup-root",
        "other-pod-slice",
        "user-pod-slice",
        "podman",
    ],
)
def test_only_the_kubelet_pod_forms_make_a_pod(node, tmp_path, cgroup, is_pod):
    """A "-pod" slice of another manager is no pod: a process that merely shares it with the server is no infrastructure."""
    for pid in (SERVER, POD_HELPER):
        (tmp_path / "proc" / str(pid) / "cgroup").write_text(cgroup)
    assert (dh._pod_unit(POD_HELPER) is not None) is is_pod
    holders = _by_pid(dh.enumerate_device_holders())
    assert holders[SERVER].infra and holders[POD_HELPER].infra is is_pod
