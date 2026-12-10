# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""The opt-in setting that turns the broker's own fabric passes off (spec 03 I119, spec 01 I72).

``TT_DEVICE_MCP_AUTO_FABRIC=0``: every check the broker starts on its own (startup, post-job, ladder and
hold-lift verifies, the idle relift) runs the quick check only, the log says the pass was skipped, and the
explicit fabric pass an operator asks for runs only on an idle box. Unset, nothing changes.
"""

import asyncio
import logging
from pathlib import Path

import pytest

from tests.conftest import fsm_dirty
from tests.test_device_safety import _restart_broker
from tests.test_job_kill_reset import _PRESENT
from tests.test_reset_full_check_goal8 import _REAL_VERIFY_ON_START, FABRIC_OK, rig  # noqa: F401 (fixture)
from tt_device_mcp import server as srv
from tt_device_mcp.fsm import ServerState
from tt_device_mcp.health.monitor import HealthMonitor
from tt_device_mcp.health.monitors import fabric
from tt_device_mcp.health.post_reset import FABRIC_DEBT, FabricDebt
from tt_device_mcp.health.recovery.galaxy import HOLD_FABRIC_UNVERIFIED, RELEASE, _route

SKIP_GREP = r"HEALTH-GATE\[startup\] fabric: SKIPPED \(automatic fabric pass off by setting\)"


@pytest.fixture
def setting_off(monkeypatch):
    monkeypatch.setenv(fabric.AUTO_FABRIC_ENV, "0")


@pytest.mark.parametrize(
    "value,on", [(None, True), ("", True), ("1", True), ("yes", True), ("0", False), (" 0 ", False)]
)
def test_the_setting_is_off_only_for_zero(monkeypatch, value, on):
    if value is None:
        monkeypatch.delenv(fabric.AUTO_FABRIC_ENV, raising=False)
    else:
        monkeypatch.setenv(fabric.AUTO_FABRIC_ENV, value)
    assert fabric.auto_enabled() is on


# --- the monitor: one skip point for every automatic path -------------------------------------


def _monitor(monkeypatch, health_deps):
    m = HealthMonitor(health_deps)
    calls = {"eth": 0, "fabric": 0}

    async def healthy_pci(expected):
        return True, "ok"

    async def eth(timeout_sec=60.0, *, core_job=None):
        calls["eth"] += 1
        return True, "advancing"

    async def fabric_pass(*a, **k):
        calls["fabric"] += 1
        return True, "links healthy"

    monkeypatch.setattr(m, "_verify_device", healthy_pci)
    monkeypatch.setattr(m, "verify_eth_heartbeat", eth)
    monkeypatch.setattr(m, "verify_fabric_health", fabric_pass)
    return m, calls


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "ask", [{"run_fabric": True}, {"run_fabric": True, "force_fabric": True}, {"run_fabric": False, "run_eth": True}]
)
async def test_off_runs_no_eth_read_and_no_fabric_pass_and_says_so(monkeypatch, health_deps, setting_off, ask):
    m, calls = _monitor(monkeypatch, health_deps)
    lines = []

    st = await m.update("post-job", log=lines.append, **ask)

    assert calls == {"eth": 0, "fabric": 0}
    assert fabric.AUTO_FABRIC_SKIP_LINE in lines
    assert st.healthy is True and st.fabric_ran is False
    assert st.of("fabric") is None, "a skip records no fabric observation: it is no 77 and no pass"
    assert st.of("pci") is not None


@pytest.mark.asyncio
async def test_off_with_no_automatic_pass_asked_says_nothing(monkeypatch, health_deps, setting_off):
    m, calls = _monitor(monkeypatch, health_deps)
    lines = []
    await m.update("pre-job", log=lines.append, run_fabric=False)
    assert fabric.AUTO_FABRIC_SKIP_LINE not in lines and calls == {"eth": 0, "fabric": 0}


@pytest.mark.asyncio
async def test_on_by_default_the_same_asks_still_run_the_pass(monkeypatch, health_deps):
    monkeypatch.delenv(fabric.AUTO_FABRIC_ENV, raising=False)
    m, calls = _monitor(monkeypatch, health_deps)
    lines = []
    st = await m.update("post-job", log=lines.append, run_fabric=True)
    assert calls["fabric"] == 1 and st.fabric_ran is True
    assert fabric.AUTO_FABRIC_SKIP_LINE not in lines


# --- the router, the debt and the release --------------------------------------------------------


def test_router_releases_a_present_mesh_with_no_verdict_when_off_and_holds_it_when_on():
    ev = {**_PRESENT, "healthy": True, "off_bus": 0, "frozen_chips": 0}
    assert _route(**ev) == HOLD_FABRIC_UNVERIFIED
    assert _route(**ev, fabric_auto=False) == RELEASE


def test_off_owes_no_fabric_pass_to_a_release(monkeypatch, setting_off):
    monkeypatch.setenv("TT_DEVICE_MCP_FABRIC_CHECK_CMD", "true")
    debt = FabricDebt()
    debt.note_reset("broker start", journal=lambda *a, **k: None)
    assert debt.blocks_release(32) == ""
    monkeypatch.delenv(fabric.AUTO_FABRIC_ENV)
    assert debt.blocks_release(32) == "broker start"


# --- the startup gate (the proof the first start of a new build shows) ----------------------------


async def _start(r, monkeypatch, tmp_path):
    await _restart_broker(monkeypatch, tmp_path / "fsm.json")
    srv.fsm.on_next_close(r.released)
    r.order.append("reset")
    monkeypatch.setattr(srv, "readopted_scopes", {})
    monkeypatch.setattr(srv, "_hugepages_shortfall", lambda: None)
    monkeypatch.setattr(srv.fabric, "validator_missing", lambda: None)
    await _REAL_VERIFY_ON_START()


@pytest.mark.asyncio
async def test_startup_with_the_setting_off_runs_no_fabric_pass_logs_it_and_releases(
    rig,  # noqa: F811
    monkeypatch,
    tmp_path,
    setting_off,
    caplog,  # noqa: F811
):
    monkeypatch.setattr(srv, "logger", logging.getLogger("tt_device_mcp.test_auto_fabric"))
    with caplog.at_level(logging.INFO):
        await _start(rig, monkeypatch, tmp_path)

    assert "fabric" not in rig.order and "eth" not in rig.order, rig.order
    assert rig.order[-1] == "release" and srv.fsm.state is ServerState.HEALTHY
    text = caplog.text
    import re

    assert re.search(SKIP_GREP, text), text
    assert f"STARTUP FABRIC {fabric.AUTO_FABRIC_ENV}=0" in text
    assert "HEALTH-GATE[startup] fabric: OK" not in text


@pytest.mark.asyncio
async def test_startup_default_is_unchanged_and_runs_the_fabric_pass(rig, monkeypatch, tmp_path, caplog):  # noqa: F811
    monkeypatch.delenv(fabric.AUTO_FABRIC_ENV, raising=False)
    monkeypatch.setattr(srv, "logger", logging.getLogger("tt_device_mcp.test_auto_fabric"))
    with caplog.at_level(logging.INFO):
        await _start(rig, monkeypatch, tmp_path)
    assert rig.order.index("fabric") < rig.order.index("release")
    assert "SKIPPED (automatic fabric pass off" not in caplog.text
    assert fabric.AUTO_FABRIC_ENV not in caplog.text


@pytest.mark.asyncio
async def test_startup_off_waits_for_the_pool_then_runs_the_quick_check_and_releases(
    rig,  # noqa: F811
    monkeypatch,
    tmp_path,
    setting_off,
):
    """No gate runs before the 1G pool exists, and none runs a fabric pass."""
    monkeypatch.setattr(srv, "HUGEPAGES_POLL_SEC", 0.01)
    await _restart_broker(monkeypatch, tmp_path / "fsm.json")
    srv.fsm.on_next_close(rig.released)
    rig.order.append("reset")
    monkeypatch.setattr(srv, "readopted_scopes", {})
    monkeypatch.setattr(srv.fabric, "validator_missing", lambda: None)
    polls = []

    def short_then_met():
        polls.append(len(rig.order))
        return (0, 32) if len(polls) < 4 else None

    monkeypatch.setattr(srv, "_hugepages_shortfall", short_then_met)
    await _REAL_VERIFY_ON_START()

    assert len(polls) >= 4, polls
    assert rig.order[-1] == "release" and srv.fsm.state is ServerState.HEALTHY, rig.order
    assert "fabric" not in rig.order and "eth" not in rig.order, rig.order
    assert set(polls) == {polls[0]}, "a check ran while the pool was short"


@pytest.mark.asyncio
async def test_startup_off_with_a_pool_that_stays_short_keeps_the_hold_and_never_releases(
    rig,  # noqa: F811
    monkeypatch,
    tmp_path,
    setting_off,
):
    monkeypatch.setattr(srv, "STARTUP_HUGEPAGES_WAIT_SEC", 0.03)
    monkeypatch.setattr(srv, "HUGEPAGES_POLL_SEC", 0.01)
    await _restart_broker(monkeypatch, tmp_path / "fsm.json")
    srv.fsm.on_next_close(rig.released)
    rig.order.append("reset")
    monkeypatch.setattr(srv, "readopted_scopes", {})
    monkeypatch.setattr(srv.fabric, "validator_missing", lambda: None)
    monkeypatch.setattr(srv, "_hugepages_shortfall", lambda: (0, 32))
    try:
        await _REAL_VERIFY_ON_START()
        assert srv.fsm.state is ServerState.RECOVERING and srv.fsm.record.why == srv.FABRIC_RELIFT_WHY
        assert "release" not in rig.order and "fabric" not in rig.order, rig.order
        assert rig.order == ["reset"], "the hold took a reset for a pool that is only short"
        # The pool lands: the prerequisite watcher owes the pass, and the idle relift's quick check releases.
        monkeypatch.setattr(srv, "_hugepages_shortfall", lambda: None)
        for _ in range(100):
            if srv._startup_fabric_owed() or srv.fsm.state is ServerState.HEALTHY:
                break
            await asyncio.sleep(0.02)
        await srv._attempt_idle_relift()
        assert srv.fsm.state is ServerState.HEALTHY and rig.order[-1] == "release", (rig.order, srv.fsm.record)
        assert "fabric" not in rig.order and "reset" == rig.order[0] and rig.order.count("reset") == 1, rig.order
    finally:
        task = srv._startup_prereq_task
        if task is not None:
            task.cancel()


@pytest.mark.asyncio
async def test_startup_off_relift_never_releases_a_hold_that_carries_a_measured_fabric_fault(
    rig,  # noqa: F811
    monkeypatch,
    tmp_path,
    setting_off,
):
    monkeypatch.setattr(srv, "STARTUP_HUGEPAGES_WAIT_SEC", 0.03)
    monkeypatch.setattr(srv, "HUGEPAGES_POLL_SEC", 0.01)
    monkeypatch.setenv("TT_DEVICE_MCP_FABRIC_RELIFT", "1")
    await _restart_broker(monkeypatch, tmp_path / "fsm.json")
    srv.fsm.on_next_close(rig.released)
    monkeypatch.setattr(srv, "readopted_scopes", {})
    monkeypatch.setattr(srv.fabric, "validator_missing", lambda: None)
    monkeypatch.setattr(srv, "_hugepages_shortfall", lambda: (0, 32))
    try:
        await _REAL_VERIFY_ON_START()
        assert srv.fsm.state is ServerState.RECOVERING
        monkeypatch.setattr(srv, "_hugepages_shortfall", lambda: None)
        monkeypatch.setattr(srv.health_monitor, "last_fabric_ok", False)
        await srv._attempt_idle_relift()
        assert srv.fsm.state is ServerState.RECOVERING and "release" not in rig.order, rig.order
    finally:
        task = srv._startup_prereq_task
        if task is not None:
            task.cancel()


# --- an operator reset's verify ---------------------------------------------------------------


@pytest.mark.asyncio
async def test_operator_reset_verify_runs_the_quick_check_only_when_off(rig, monkeypatch, setting_off):  # noqa: F811
    fsm_dirty(srv, "operator reset", why="job_killed")
    srv.fsm.on_next_close(rig.released)
    lines = []
    rc, _ = await srv.recovery_mechanism.reset_with_quiesce(["tt-smi", "-glx_reset"], lambda m: None)
    assert rc == 0
    await srv._verify_operator_reset(32, srv.galaxy_recovery, lines.append, "operator reset")
    after = rig.after_last_reset()
    assert "fabric" not in after and after[-1] == "release", rig.order
    assert any(fabric.AUTO_FABRIC_SKIP_LINE in line for line in lines), lines


@pytest.mark.asyncio
async def test_a_reset_through_the_funnel_stamps_its_start_and_its_end_for_the_checks_context_log(
    rig, monkeypatch, setting_off  # noqa: F811
):
    """Spec 03 I126: the check after a reset logs which reset it was and how long ago it ended."""
    from tt_device_mcp.health.post_reset import LAST_ENDED

    fsm_dirty(srv, "operator reset", why="job_killed")
    rc, _ = await srv.recovery_mechanism.reset_with_quiesce(["tt-smi", "-glx_reset"], lambda m: None)
    assert rc == 0
    snap = LAST_ENDED.snapshot()
    assert (snap["last"], snap["reset"]) == ("reset", "tt-smi -glx_reset")
    assert snap["since_reset_end_s"] is not None and snap["since_reset_end_s"] < 60


# --- /health ------------------------------------------------------------------------------------


def test_health_payload_shows_the_setting(monkeypatch):
    monkeypatch.delenv(fabric.AUTO_FABRIC_ENV, raising=False)
    assert srv._health_payload()["auto_fabric"] is True
    monkeypatch.setenv(fabric.AUTO_FABRIC_ENV, "0")
    assert srv._health_payload()["auto_fabric"] is False


# --- an explicit fabric pass runs only on an idle box --------------------------------------------


def _job(job_id="j1", verification="fabric", status=None):
    job = srv.Job(id=job_id, owner="u", workspace="/w", command="c", queued_at="2026-01-01T00:00:00")
    job.verification = verification
    job.status = status or srv.JobStatus.QUEUED
    return job


@pytest.fixture
def idle_box(monkeypatch, clear_job_state):
    monkeypatch.setattr(srv, "jobs", {})


def test_idle_box_runs_the_explicit_fabric_pass(idle_box, setting_off):
    assert srv._fabric_request_busy_reason(_job()) == ""


def test_a_queued_job_refuses_the_explicit_fabric_pass(idle_box, setting_off):
    srv.get_job_queue().put_nowait("x")
    assert "queued" in srv._fabric_request_busy_reason(_job())


def test_the_busy_check_ignores_every_job_with_the_setting_on_and_non_fabric_jobs(idle_box, monkeypatch):
    srv.get_job_queue().put_nowait("x")
    monkeypatch.delenv(fabric.AUTO_FABRIC_ENV, raising=False)
    assert srv._fabric_request_busy_reason(_job()) == ""
    monkeypatch.setenv(fabric.AUTO_FABRIC_ENV, "0")
    assert srv._fabric_request_busy_reason(_job(verification="")) == "", "an ordinary job is no fabric request"


@pytest.mark.asyncio
async def test_a_refused_fabric_request_fails_the_job_and_changes_nothing_else(
    idle_box, monkeypatch, tmp_path, setting_off
):
    events = []
    monkeypatch.setattr(srv, "health_event", lambda kind, **f: events.append((kind, f)))
    job = _job()
    srv.jobs["j1"] = job
    log = tmp_path / "job.log"
    state_before, owed_before = srv.fsm.state, FABRIC_DEBT.owed
    await srv._refuse_job_fabric_busy(job, log, "other jobs are queued")
    assert job.status == srv.JobStatus.FAILED
    assert "fabric pass not run" in job.error and "other jobs are queued" in job.error
    assert [k for k, _ in events] == ["fabric_request_refused"]
    assert srv.fsm.state is state_before and FABRIC_DEBT.owed == owed_before
    assert "runs only on an idle box" in log.read_text() and "Resubmit when the box is idle" in log.read_text()


# --- the installer keeps the key across its own rewrite of /etc/default --------------------------


def test_the_installer_reads_the_key_before_it_rewrites_etc_default_and_writes_it_back():
    text = (Path(__file__).parent.parent / "deploy" / "install-tt-device-broker.sh").read_text()
    read = text.index("TTDEV_AUTO_FABRIC:-")
    rewrite = text.index("cat > /etc/default/tt-device-broker")
    back = text.index('echo "TTDEV_AUTO_FABRIC=')
    apply = text.index("apply-host-config.sh", back)
    assert read < rewrite < back < apply
