# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Holders below MIN_TENANT_UID that are still tenants: broker-scoped job stragglers and the
operator's TT_DEVICE_MCP_TENANT_UIDS.

A job run under a service account (uid < 1000) was invisible to every holder check. Once it was
marked killed or finished, the queue no longer reported it running, yet its processes held the
device for seconds more while their scope wound down, and a reset or forced verify could fire under
them."""

import os
import pwd

import pytest

import tt_device_mcp.server as srv
from tests.test_pre_reset_holder_scan import _Box
from tt_device_mcp import device_holders as dh
from tt_device_mcp import pre_reset_scan as prs
from tt_device_mcp.device_holders import DeviceHolder, HolderScan

SERVICE_UID = 996  # a system account: below MIN_TENANT_UID


def _stage_cgroup(root, pid, text):
    d = root / str(pid)
    d.mkdir(parents=True, exist_ok=True)
    (d / "cgroup").write_text(text)


@pytest.fixture
def scope_proc(tmp_path, monkeypatch):
    root = tmp_path / "proc"
    root.mkdir()
    monkeypatch.setattr(dh, "SCOPE_PROC_DIR", str(root))
    return root


@pytest.fixture(autouse=True)
def _fresh_tenant_uid_cache():
    dh._tenant_uid_cache.clear()
    dh._tenant_uid_warned.clear()
    yield
    dh._tenant_uid_cache.clear()
    dh._tenant_uid_warned.clear()


# ------------------------------------------------------------------ scope detection


@pytest.mark.parametrize(
    "cgroup",
    [
        "0::/system.slice/ttdev-job-859.scope\n",  # cgroup v2
        "0::/system.slice/ttdev-exec-4100-3.scope\n",
        "12:pids:/system.slice/ttdev-job-12.scope\n1:name=systemd:/system.slice/ttdev-job-12.scope\n",  # v1
    ],
)
def test_a_process_in_a_broker_scope_is_scoped(scope_proc, cgroup):
    _stage_cgroup(scope_proc, 4242, cgroup)
    assert dh.in_broker_scope(4242) is True


@pytest.mark.parametrize(
    "cgroup",
    [
        "0::/user.slice/user-1000.slice/session-3.scope\n",
        "0::/system.slice/some-daemon.service\n",
        "0::/system.slice/ttdev-job-859.service\n",  # the prefix alone is not a scope
        "0::/system.slice/not-ttdev-job-1.scope\n",
    ],
)
def test_a_process_outside_a_broker_scope_is_not_scoped(scope_proc, cgroup):
    _stage_cgroup(scope_proc, 4242, cgroup)
    assert dh.in_broker_scope(4242) is False


def test_an_unreadable_cgroup_is_not_scoped(scope_proc):
    assert dh.in_broker_scope(4242) is False


def test_the_fd_walk_marks_a_scoped_holder(tmp_path, monkeypatch, scope_proc):
    fake_dev = tmp_path / "dev"
    fake_dev.mkdir()
    (fake_dev / "0").write_text("")
    monkeypatch.setattr(dh, "DEVICE_DIR", str(fake_dev))
    _stage_cgroup(scope_proc, os.getpid(), "0::/system.slice/ttdev-job-7.scope\n")

    fd = os.open(fake_dev / "0", os.O_RDONLY)
    try:
        scan = dh.enumerate_device_holders()
    finally:
        os.close(fd)
    (me,) = [h for h in scan.holders if h.pid == os.getpid()]
    assert me.scoped is True


def test_the_driver_record_marks_a_scoped_holder(tmp_path, monkeypatch, scope_proc):
    driver = tmp_path / "driver"
    (driver / "0").mkdir(parents=True)
    (driver / "0" / "pids").write_text("4242\n4343\n")
    monkeypatch.setattr(dh, "DRIVER_PROC_DIR", str(driver))
    monkeypatch.setattr(dh, "_proc_uid", lambda pid: SERVICE_UID)
    monkeypatch.setattr(dh, "_process_holds_device", lambda pid: True)
    _stage_cgroup(scope_proc, 4242, "0::/system.slice/ttdev-job-859.scope\n")
    _stage_cgroup(scope_proc, 4343, "0::/system.slice/some-daemon.service\n")

    scan = dh.enumerate_device_holders()
    assert {h.pid: h.scoped for h in scan.holders} == {4242: True, 4343: False}
    assert [h.pid for h in scan.foreign_holders(None)] == [4242]


def test_scoped_is_not_part_of_holder_identity():
    assert DeviceHolder(pid=1, uid=SERVICE_UID, scoped=True) == DeviceHolder(pid=1, uid=SERVICE_UID)


# ------------------------------------------------------------------ the tenant rule


def test_the_uid_floor_still_decides_unscoped_holders():
    assert dh.is_tenant(DeviceHolder(pid=1, uid=1000)) is True
    assert dh.is_tenant(DeviceHolder(pid=1, uid=SERVICE_UID)) is False
    assert dh.is_tenant(DeviceHolder(pid=1, uid=0)) is False


def test_a_scoped_holder_is_a_tenant_whatever_its_uid():
    assert dh.is_tenant(DeviceHolder(pid=1, uid=SERVICE_UID, scoped=True)) is True
    assert dh.is_tenant(DeviceHolder(pid=1, uid=0, scoped=True)) is True


def test_tenant_uids_env_names_extra_tenants_by_uid_or_name(monkeypatch):
    name, uid = "svc-runner", 113
    monkeypatch.setattr(dh.pwd, "getpwnam", lambda n: pwd.struct_passwd((n, "x", uid, uid, "", "/", "/bin/sh")))
    monkeypatch.setenv(dh.TENANT_UIDS_ENV, f" {SERVICE_UID} , {name},")
    assert dh.configured_tenant_uids() == frozenset({SERVICE_UID, uid})
    assert dh.is_tenant(DeviceHolder(pid=1, uid=SERVICE_UID)) is True
    assert dh.is_tenant(DeviceHolder(pid=1, uid=uid)) is True
    assert dh.is_tenant(DeviceHolder(pid=1, uid=114)) is False


@pytest.mark.parametrize("entry", ["0", pwd.getpwuid(0).pw_name])
def test_tenant_uids_env_never_makes_root_a_tenant(monkeypatch, caplog, entry):
    """Root's daemons hold the device permanently: as a tenant, every gate, reset and reclaim
    would stay blocked for good. Root is ignored, with a warning, by uid or by name."""
    monkeypatch.setenv(dh.TENANT_UIDS_ENV, f"{entry},{SERVICE_UID}")
    with caplog.at_level("WARNING", logger="tt-device-mcp"):
        assert dh.configured_tenant_uids() == frozenset({SERVICE_UID})
    assert dh.is_tenant(DeviceHolder(pid=1, uid=0)) is False
    assert "root" in caplog.text


def test_an_unresolved_tenant_name_is_retried_not_cached(monkeypatch, caplog):
    """A lookup that fails at the first scan (the directory service is down) must not leave the account unprotected
    until a restart: the next scan asks again, and only a fully resolved value is cached."""
    directory = {}
    lookups = []

    def getpwnam(name):
        lookups.append(name)
        if name not in directory:
            raise KeyError(name)
        return pwd.struct_passwd((name, "x", directory[name], directory[name], "", "/", "/bin/sh"))

    monkeypatch.setattr(dh.pwd, "getpwnam", getpwnam)
    monkeypatch.setenv(dh.TENANT_UIDS_ENV, "svc-runner")
    with caplog.at_level("WARNING", logger="tt-device-mcp"):
        assert dh.configured_tenant_uids() == frozenset()
        assert dh.configured_tenant_uids() == frozenset()
    assert caplog.text.count("svc-runner") == 1, caplog.text

    directory["svc-runner"] = 113  # the directory service is back
    assert dh.is_tenant(DeviceHolder(pid=1, uid=113)) is True
    n = len(lookups)
    assert dh.configured_tenant_uids() == frozenset({113})
    assert len(lookups) == n, "a fully resolved value is cached"


def test_tenant_uids_env_unset_adds_nothing(monkeypatch):
    monkeypatch.delenv(dh.TENANT_UIDS_ENV, raising=False)
    assert dh.configured_tenant_uids() == frozenset()


# ------------------------------------------------------------------ every consumer uses it


def test_the_reset_gate_refuses_over_a_scoped_service_account_holder():
    scan = HolderScan(holders=[DeviceHolder(pid=4242, uid=SERVICE_UID, scoped=True)], complete=True)
    d = dh.evaluate_reset_gate(None, scan)
    assert d.allowed is False and [h.pid for h in d.foreign_holders] == [4242]
    # The caller's own scoped holder is still its own.
    assert dh.evaluate_reset_gate(SERVICE_UID, scan).allowed is True


def test_the_reset_gate_refuses_over_a_configured_tenant_uid(monkeypatch):
    monkeypatch.setenv(dh.TENANT_UIDS_ENV, str(SERVICE_UID))
    scan = HolderScan(holders=[DeviceHolder(pid=4242, uid=SERVICE_UID)], complete=True)
    assert dh.evaluate_reset_gate(None, scan).allowed is False


def test_reclaim_signals_a_scoped_service_account_holder():
    scan = HolderScan(
        holders=[DeviceHolder(pid=8, uid=113), DeviceHolder(pid=4242, uid=SERVICE_UID, scoped=True)],
        complete=True,
    )
    signals = []
    res = dh.reclaim_foreign_holders(
        grace_sec=0,
        kill=lambda pid, sig: signals.append((pid, sig)),
        sleep=lambda _: None,
        rescan=lambda: scan if not signals else HolderScan(holders=[], complete=True),
        read_starttime=lambda pid: "fixed",
        getpgid=lambda pid: -1 if pid == os.getpid() else pid,
    )
    assert [p for p, _ in signals] == [4242]
    assert res.survivors == []


def test_the_ladder_counts_a_scoped_straggler_of_a_killed_job_as_a_tenant(monkeypatch):
    """The window this closes: the job is no longer RUNNING, its scope still holds the device."""
    g = srv.galaxy_recovery
    monkeypatch.setattr(g.deps, "job_running", lambda: False)
    straggler = HolderScan(holders=[DeviceHolder(pid=4242, uid=SERVICE_UID, scoped=True)], complete=True)
    assert g._tenant_active(straggler) is True
    assert g._tenant_active(straggler, force=True) is True, "force never waives a known tenant"
    infra = HolderScan(holders=[DeviceHolder(pid=4242, uid=SERVICE_UID)], complete=True)
    assert g._tenant_active(infra) is False


def test_dispatch_waits_for_a_scoped_service_account_holder(monkeypatch):
    holder = DeviceHolder(pid=4242, uid=SERVICE_UID, scoped=True)
    monkeypatch.setattr(srv, "_present_chip_indices", lambda: ["0"])
    monkeypatch.setattr(srv, "enumerate_device_holders", lambda: HolderScan(holders=[holder], complete=True))
    monkeypatch.setattr(dh, "_read_proc_ppid", {}.get)  # not the broker's child
    assert "pid 4242" in srv._tenant_holder_reason()

    unscoped = DeviceHolder(pid=4242, uid=SERVICE_UID)
    monkeypatch.setattr(srv, "enumerate_device_holders", lambda: HolderScan(holders=[unscoped], complete=True))
    assert srv._tenant_holder_reason() == ""


def test_a_slurm_step_is_not_free_beside_a_scoped_service_account_holder(monkeypatch):
    holder = DeviceHolder(pid=4242, uid=SERVICE_UID, scoped=True)
    monkeypatch.setattr(srv, "enumerate_device_holders", lambda: HolderScan(holders=[holder], complete=True))
    monkeypatch.setattr(srv, "_device_degraded_for_tenant", lambda: "")
    verdict = srv._slurm_step_verdict(require_free=True)
    assert [h["pid"] for h in verdict.get("holders", [])] == [4242], verdict


# ------------------------------------------------------------------ device containers


@pytest.mark.parametrize(
    "cgroup",
    [
        "0::/system.slice/docker-3f2a9c.scope\n",  # docker, systemd driver
        "12:pids:/docker/3f2a9c\n1:name=systemd:/docker/3f2a9c\n",  # docker, cgroupfs driver (v1)
        "0::/kubepods.slice/kubepods-pod1.slice/cri-containerd-3f2a9c.scope\n",
        "0::/user.slice/user-1000.slice/user@1000.service/user.slice/libpod-3f2a9c.scope/container\n",  # rootless
    ],
)
def test_a_process_in_a_container_cgroup_is_contained(scope_proc, cgroup):
    _stage_cgroup(scope_proc, 4242, cgroup)
    assert dh.in_container(4242) is True
    assert dh.in_broker_scope(4242) is False


@pytest.mark.parametrize(
    "cgroup",
    [
        "0::/system.slice/docker.service\n",  # dockerd itself
        "0::/system.slice/tt-telemetry.service\n",
        "0::/system.slice/ttdev-job-859.scope\n",
        "0::/user.slice/user-1000.slice/session-3.scope\n",
    ],
)
def test_a_process_outside_a_container_cgroup_is_not_contained(scope_proc, cgroup):
    _stage_cgroup(scope_proc, 4242, cgroup)
    assert dh.in_container(4242) is False


def test_an_unreadable_cgroup_is_not_contained(scope_proc):
    assert dh.in_container(4242) is False


def test_the_driver_record_marks_a_contained_holder(tmp_path, monkeypatch, scope_proc):
    driver = tmp_path / "driver"
    (driver / "0").mkdir(parents=True)
    (driver / "0" / "pids").write_text("4242\n4343\n")
    monkeypatch.setattr(dh, "DRIVER_PROC_DIR", str(driver))
    monkeypatch.setattr(dh, "_proc_uid", lambda pid: 0)
    monkeypatch.setattr(dh, "_process_holds_device", lambda pid: True)
    _stage_cgroup(scope_proc, 4242, "0::/system.slice/docker-3f2a9c.scope\n")
    _stage_cgroup(scope_proc, 4343, "0::/system.slice/tt-telemetry.service\n")

    scan = dh.enumerate_device_holders()
    assert {h.pid: h.contained for h in scan.holders} == {4242: True, 4343: False}
    assert [h.pid for h in scan.foreign_holders(None)] == [4242]


def test_a_contained_holder_is_a_tenant_whatever_its_uid():
    assert dh.is_tenant(DeviceHolder(pid=1, uid=0, contained=True)) is True
    assert dh.is_tenant(DeviceHolder(pid=1, uid=SERVICE_UID, contained=True)) is True
    assert DeviceHolder(pid=1, uid=0, contained=True) == DeviceHolder(pid=1, uid=0)


ROOT_CONTAINER = DeviceHolder(pid=4242, uid=0, contained=True)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "holder, phase, holds",
    [
        (ROOT_CONTAINER, "post-job", True),
        (DeviceHolder(pid=4242, uid=1000, contained=True), "post-job", True),
        (ROOT_CONTAINER, "pre-job", False),  # ordinary contention before a job: no hold to invent
        (DeviceHolder(pid=4242, uid=1000), "post-job", False),  # a user's process, not a container: unchanged
    ],
)
async def test_the_post_job_gate_holds_beside_a_container_left_by_the_job(monkeypatch, holder, phase, holds):
    """No probe, fabric pass or release runs beside a container; after a job it opens a foreign-holder hold, which the
    10-min bound then owns (04 I103), even on a device that read HEALTHY."""
    monkeypatch.setattr(srv, "enumerate_device_holders", lambda: HolderScan(holders=[holder], complete=True))
    monkeypatch.setattr(srv, "_reaped_leftover_reason", lambda scan: "")
    monkeypatch.setattr(srv, "_log_foreign_holder_identities", lambda *a: [])

    async def observe(*a, **k):
        raise AssertionError("no probe beside a tenant")

    monkeypatch.setattr(srv.fsm, "observe", observe)
    monkeypatch.setattr(srv, "_present_chip_indices", lambda: pytest.fail("no device read beside a tenant"))
    await srv._device_health_gate(None, phase=phase, run_fabric=True)
    if holds:
        assert srv.fsm.state is srv.ServerState.RECOVERING
        assert srv.fsm.record.why == "foreign_holder" and "pid 4242" in srv.fsm.record.detail
        assert srv._hold_is_tenant_held()
    else:
        assert srv.fsm.state is srv.ServerState.HEALTHY


def test_a_container_blocks_resets_until_the_bound_whose_ladder_clears_it(monkeypatch):
    """Before the 10-min bound a container is a tenant no reset runs under; from the bound on it yields like any holder
    outside a broker scope (04 I103), so the ladder and its full check run and a failure goes on to the power cycle."""
    monkeypatch.setattr(srv.galaxy_recovery.deps, "job_running", lambda: False)
    monkeypatch.setattr(srv, "enumerate_device_holders", lambda: HolderScan(holders=[ROOT_CONTAINER], complete=True))
    monkeypatch.setattr(
        srv.galaxy_recovery.deps,
        "enumerate_device_holders",
        lambda: HolderScan(holders=[ROOT_CONTAINER], complete=True),
    )
    assert srv._bound_tenant_holds(False) is True
    assert srv._bound_tenant_holds(True) is False


# ------------------------------------------------------------------ infrastructure holders in a container

POD_CGROUP = "0::/kubepods.slice/kubepods-pod1.slice/cri-containerd-3f2a9c.scope\n"


def _stage_exe(root, pid, name, comm=None):
    """A staged /proc/<pid>: an exe link (None leaves it unreadable) and a comm."""
    d = root / str(pid)
    d.mkdir(parents=True, exist_ok=True)
    if name is not None:
        os.symlink(f"/tt-telemetry/build/bin/{name}", d / "exe")
    (d / "comm").write_text((comm if comm is not None else (name or "")[:15]) + "\n")


@pytest.fixture
def driver_scan(tmp_path, monkeypatch, scope_proc):
    """enumerate_device_holders() over a driver record naming the pids given to the returned callable."""

    def scan(*pids, uid=0):
        d = tmp_path / "driver"
        (d / "0").mkdir(parents=True, exist_ok=True)
        (d / "0" / "pids").write_text("".join(f"{p}\n" for p in pids))
        monkeypatch.setattr(dh, "DRIVER_PROC_DIR", str(d))
        monkeypatch.setattr(dh, "_proc_uid", lambda pid: uid)
        monkeypatch.setattr(dh, "_process_holds_device", lambda pid: True)
        return dh.enumerate_device_holders()

    return scan


def test_a_telemetry_server_with_a_tenant_uid_is_still_a_tenant(scope_proc, driver_scan):
    """The exemption is from the container rule only: the uid rules still apply."""
    _stage_cgroup(scope_proc, 4242, POD_CGROUP)
    _stage_exe(scope_proc, 4242, "tt_telemetry_server")
    assert [dh.is_tenant(h) for h in driver_scan(4242, uid=1000).holders] == [True]


def test_a_contained_telemetry_server_is_found_by_comm_when_exe_is_unreadable(scope_proc, driver_scan):
    _stage_cgroup(scope_proc, 4242, POD_CGROUP)
    _stage_exe(scope_proc, 4242, None, comm="tt_telemetry_se")  # the kernel's 15-character cut
    scan = driver_scan(4242)
    assert scan.foreign_holders(None) == []
    assert dh.evaluate_reset_gate(None, scan).allowed is True


def test_another_contained_root_process_is_still_a_tenant(scope_proc, driver_scan):
    _stage_cgroup(scope_proc, 4242, POD_CGROUP)
    _stage_exe(scope_proc, 4242, "python3")
    _stage_cgroup(scope_proc, 4343, POD_CGROUP)
    _stage_exe(scope_proc, 4343, "tt_telemetry_server_x")  # a longer name is not the default's
    _stage_cgroup(scope_proc, 4444, POD_CGROUP)  # no exe, no comm: unknown reads as a tenant
    scan = driver_scan(4242, 4343, 4444)
    assert [h.pid for h in scan.foreign_holders(None)] == [4242, 4343, 4444]


def test_a_telemetry_server_in_a_broker_scope_is_still_a_tenant(scope_proc, driver_scan):
    _stage_cgroup(scope_proc, 4242, "0::/system.slice/ttdev-job-859.scope\n")
    _stage_exe(scope_proc, 4242, "tt_telemetry_server")
    scan = driver_scan(4242)
    assert [h.scoped for h in scan.holders] == [True]
    assert [h.pid for h in scan.foreign_holders(None)] == [4242]
    # Inside a broker scope and a container at once: the scope still decides.
    _stage_cgroup(scope_proc, 4242, "0::/system.slice/docker-3f2a9c.scope/ttdev-job-859.scope\n")
    assert [h.pid for h in driver_scan(4242).foreign_holders(None)] == [4242]


def test_infra_holders_env_adds_a_name_and_never_removes_the_default(monkeypatch, scope_proc, driver_scan):
    _stage_cgroup(scope_proc, 4242, POD_CGROUP)
    _stage_exe(scope_proc, 4242, "node_exporter")
    _stage_cgroup(scope_proc, 4343, POD_CGROUP)
    _stage_exe(scope_proc, 4343, "tt_telemetry_server")
    assert [h.pid for h in driver_scan(4242, 4343).foreign_holders(None)] == [4242]
    monkeypatch.setenv(dh.INFRA_HOLDERS_ENV, " node_exporter, ,other")
    assert driver_scan(4242, 4343).foreign_holders(None) == []
    monkeypatch.setenv(dh.INFRA_HOLDERS_ENV, "other")  # naming something else drops nothing
    assert [h.pid for h in driver_scan(4242, 4343).foreign_holders(None)] == [4242]


@pytest.mark.asyncio
async def test_the_post_job_gate_releases_beside_a_contained_telemetry_server(monkeypatch, scope_proc, driver_scan):
    """With only the telemetry server holding the device, the post-job gate opens no foreign-holder hold and goes on to
    the device probe, as it does with no holder at all."""
    _stage_cgroup(scope_proc, 4242, POD_CGROUP)
    _stage_exe(scope_proc, 4242, "tt_telemetry_server")
    scan = driver_scan(4242)
    monkeypatch.setattr(srv, "enumerate_device_holders", lambda: scan)
    monkeypatch.setattr(srv, "_reaped_leftover_reason", lambda scan: "")
    monkeypatch.setattr(srv, "_log_foreign_holder_identities", lambda *a: pytest.fail("no holder to name"))
    read = []

    def present():
        read.append(True)
        raise RuntimeError("device read reached")

    monkeypatch.setattr(srv, "_present_chip_indices", present)
    with pytest.raises(RuntimeError, match="device read reached"):
        await srv._device_health_gate(None, phase="post-job", run_fabric=True)
    assert read and srv.fsm.state is srv.ServerState.HEALTHY


# ------------------------------------------- infrastructure holders are never signalled by a reset or kill path


@pytest.mark.asyncio
@pytest.mark.parametrize("foreign_yield", [False, True], ids=["operator-reset", "escalation"])
async def test_the_pre_reset_scan_never_signals_a_contained_telemetry_server(
    monkeypatch, scope_proc, driver_scan, foreign_yield
):
    """The hold-deadline escalation scans with foreign_yield: it killed the telemetry server, then reset."""
    _stage_cgroup(scope_proc, 4242, POD_CGROUP)
    _stage_exe(scope_proc, 4242, "tt_telemetry_server")
    box = _Box(monkeypatch, driver_scan(4242).holders)
    monkeypatch.setattr(prs, "is_tenant", dh.is_tenant)
    result = await box.run(tenants_block=True, foreign_yield=foreign_yield)
    assert box.sent == {}
    assert result.killed == [] and result.tenants == []
    assert result.outcome == "clear" and result.refusal() == ""


@pytest.mark.asyncio
async def test_pre_reset_scan_still_kills_another_contained_root_reader_that_yields(
    monkeypatch, scope_proc, driver_scan
):
    """Control: with the same escalation scan a contained root process that is no infrastructure holder is a reader."""
    _stage_cgroup(scope_proc, 4242, POD_CGROUP)
    _stage_exe(scope_proc, 4242, "sleep")
    scan = driver_scan(4242)
    box = _Box(monkeypatch, scan.holders, release_after=("TERM",))
    monkeypatch.setattr(prs, "is_tenant", dh.is_tenant)
    result = await box.run(tenants_block=True, foreign_yield=True)
    assert box.sent == {4242: ["TERM"]} and result.outcome == "killed"


@pytest.mark.asyncio
async def test_the_dead_chip_kill_and_stop_skip_a_telemetry_server(monkeypatch, scope_proc, driver_scan):
    _stage_exe(scope_proc, 4242, "tt_telemetry_server")
    _stage_exe(scope_proc, 4343, "stray_tool")
    scan = driver_scan(4242, 4343)
    monkeypatch.setattr(srv, "enumerate_device_holders", lambda: scan)
    monkeypatch.setattr(srv.health_monitor, "fabric_check_proc", None, raising=False)
    monkeypatch.setattr(srv, "current_process", None, raising=False)
    sent = []
    monkeypatch.setattr(srv.os, "kill", lambda pid, sig: sent.append((pid, sig)))
    monkeypatch.setattr(srv, "_note_reader_killed", lambda *a, **k: None, raising=False)
    stopped = srv._stop_device_users("chip 3 left the bus")
    killed, _ = srv._signal_device_holders("chip 3 left the bus")
    assert [s["pid"] for s in stopped] == [4343] and [k["pid"] for k in killed] == [4343]
    assert {pid for pid, _ in sent} == {4343}


def test_no_reclaim_and_no_dead_chip_refusal_record_signals_a_telemetry_server(monkeypatch, scope_proc, driver_scan):
    """Both reclaim callers: the default tenant rule and the in-flight cut's selector."""
    _stage_cgroup(scope_proc, 4242, POD_CGROUP)
    _stage_exe(scope_proc, 4242, "tt_telemetry_server")
    scan = driver_scan(4242)
    signals = []
    for select in (None, srv._inflight_reader):
        res = dh.reclaim_foreign_holders(
            grace_sec=0,
            select=select,
            kill=lambda pid, sig: signals.append((pid, sig)),
            sleep=lambda _: None,
            rescan=lambda: scan,
            read_starttime=lambda pid: "fixed",
            getpgid=lambda pid: pid,
        )
        assert res.signalled == [] and res.survivors == []
    assert signals == []
    monkeypatch.setattr(srv, "enumerate_device_holders", lambda: scan)
    monkeypatch.setattr(srv, "_read_proc_starttime", lambda pid: "fixed")
    monkeypatch.setattr(srv, "current_process", None)
    assert srv._find_inflight_readers() == ([], True)
    assert srv._note_dead_kill_refused("chip dead", [0]) == []
    assert srv._kill_refused_pids == {}
