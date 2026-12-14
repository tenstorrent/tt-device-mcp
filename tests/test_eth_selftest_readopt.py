# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""A broker start that re-adopts a running job times the eth read only after the job ended (spec 03 I28).

A read opened beside a tenant job hangs past its budget, and the rung then stayed off for the broker's life: the
startup check's own retry was paced out, and the after-cut quick check treats an unarmed rung as no pass.
"""

import asyncio
import contextlib
import time
from datetime import datetime

import pytest

import tt_device_mcp.server as srv
from tt_device_mcp.health.core import HealthState, Observation, Verdict

from .conftest import fsm_healthy, patch_health_event


@pytest.fixture
def start(monkeypatch):
    """A privsep broker start with one re-adopted job, the self-test recorded, and the startup gate stubbed."""
    monkeypatch.setattr(srv, "_startup_tasks_done", False)
    monkeypatch.setattr(srv, "should_privsep", lambda: True)
    monkeypatch.setattr(srv, "_SCOPE_POLL_SEC", 0.01)
    monkeypatch.setattr(srv, "_startup_skip_decision", None)
    monkeypatch.setattr(srv, "eth_check_armed", False)
    monkeypatch.setattr(srv, "eth_check_disarm_reason", "startup self-test has not run yet")
    monkeypatch.setattr(srv, "eth_rearm_retryable", False)
    monkeypatch.setattr(srv, "_eth_full_check_retry_owed", False)
    monkeypatch.setattr(srv, "_eth_selftest_deferred", False)
    monkeypatch.setitem(srv.readopted_scopes, "job-a", "ttdev-job-a.scope")
    monkeypatch.setattr(srv.fabric, "validator_missing", lambda: None)
    patch_health_event(monkeypatch, lambda kind, **f: None)
    seen = {"selftest": [], "gate": [], "op": [], "selftest_sec": 0}

    async def selftest():
        seen["selftest"].append(bool(srv.readopted_scopes))
        seen["op"].append(srv.device_op_active)
        await asyncio.sleep(seen["selftest_sec"])
        srv.eth_check_armed = True
        srv.eth_check_disarm_reason = ""
        return ""

    async def noop():
        pass

    async def gate(*a, **k):
        seen["gate"].append(srv.eth_check_armed)

    async def hugepages():
        return True

    @contextlib.asynccontextmanager
    async def quiesced(*a, **k):
        yield

    monkeypatch.setattr(srv, "selftest_eth_heartbeat", selftest)
    monkeypatch.setattr(srv, "reconcile_running_scopes", noop)
    monkeypatch.setattr(srv, "_restore_queued_jobs", noop)
    monkeypatch.setattr(srv, "_record_startup_health", noop)
    monkeypatch.setattr(srv, "_await_startup_hugepages", hugepages)
    monkeypatch.setattr(srv, "_pollers_quiesced_for", quiesced)
    monkeypatch.setattr(srv, "_device_health_gate", gate)
    return seen


_REAL_VERIFY = srv._verify_fabric_on_start


@pytest.mark.asyncio
async def test_a_restart_over_a_running_job_times_the_eth_read_after_the_job_ends(monkeypatch, start):
    real_verify = srv._verify_fabric_on_start
    monkeypatch.setattr(srv, "_verify_fabric_on_start", lambda: asyncio.sleep(0))
    await srv.run_startup_tasks()
    assert start["selftest"] == [], "the read ran beside the re-adopted job"
    assert "re-adopted job" in srv.eth_check_disarm_reason, "/health must say why the rung is off"

    verify = asyncio.create_task(real_verify())
    await asyncio.sleep(0.1)
    assert start["selftest"] == [] and start["gate"] == [], "the startup check ran while the job still held the chips"

    srv.readopted_scopes.pop("job-a")
    await asyncio.wait_for(verify, 5)
    assert start["selftest"] == [False], "one self-test, once the job's scope was gone"
    assert start["op"] == ["eth-selftest"], "the deferred self-test ran without the device-op lock"
    assert start["gate"] == [True], "the startup check read behind an unarmed rung"
    assert srv.eth_check_armed is True


@pytest.mark.asyncio
async def test_a_restart_with_no_job_still_times_the_read_at_start(monkeypatch, start):
    srv.readopted_scopes.clear()
    monkeypatch.setattr(srv, "_verify_fabric_on_start", lambda: asyncio.sleep(0))
    await srv.run_startup_tasks()
    assert start["selftest"] == [False]


@pytest.mark.asyncio
async def test_a_job_that_ends_before_the_verify_task_starts_still_gets_the_read(monkeypatch, start):
    monkeypatch.setattr(srv, "_verify_fabric_on_start", lambda: asyncio.sleep(0))
    await srv.run_startup_tasks()
    srv.readopted_scopes.pop("job-a")  # the scope ended between the deferral and the verify task's first look
    await asyncio.wait_for(_REAL_VERIFY(), 5)
    assert start["selftest"] == [False] and start["gate"] == [True]


@pytest.mark.asyncio
async def test_a_slow_deferred_selftest_does_not_move_the_jobs_end_time(monkeypatch, start):
    monkeypatch.setattr(srv, "_verify_fabric_on_start", lambda: asyncio.sleep(0))
    await srv.run_startup_tasks()
    start["selftest_sec"] = 0.3
    verify = asyncio.create_task(_REAL_VERIFY())
    await asyncio.sleep(0.05)
    before = time.time()
    srv.readopted_scopes.clear()
    await asyncio.wait_for(verify, 5)
    assert start["selftest"] == [False]
    assert srv._startup_verify_ready_wall is not None
    assert srv._startup_verify_ready_wall - before < 0.2, "the self-test's budget delayed the hold's 10-minute clock"


@pytest.fixture
def unarmed(monkeypatch):
    """A startup self-test that hung with a reader present, a moment ago."""
    monkeypatch.setattr(srv, "eth_check_armed", False)
    monkeypatch.setattr(srv, "eth_check_disarm_reason", "read hung past the 10s self-test budget")
    monkeypatch.setattr(srv, "eth_rearm_retryable", True)
    monkeypatch.setattr(srv, "eth_rearm_no_reader", False)
    monkeypatch.setattr(srv, "_last_eth_rearm_monotonic", time.monotonic())
    patch_health_event(monkeypatch, lambda kind, **f: None)
    fsm_healthy(srv)


@pytest.mark.asyncio
async def test_a_failed_selftest_is_retried_at_the_next_idle_full_check_then_paced(monkeypatch, unarmed):
    attempts = []

    async def selftest():
        attempts.append(1)
        srv._last_eth_rearm_monotonic = time.monotonic()  # the real self-test stamps its own attempt
        srv._eth_full_check_retry_owed = True  # the real self-test owes a retry again when it leaves the rung off
        return ""

    monkeypatch.setattr(srv, "selftest_eth_heartbeat", selftest)
    srv._eth_full_check_retry_owed = True
    await srv._rearm_eth_before_check()
    assert attempts == [1], "the full check did not retry the rung the startup self-test left off"
    await srv._rearm_eth_before_check()
    assert attempts == [1], "a second hang is paced to the rearm interval, not retried at every full check"


@pytest.mark.asyncio
async def test_a_startup_selftest_that_hangs_owes_the_next_full_check_a_retry(monkeypatch):
    monkeypatch.setattr(srv, "eth_check_armed", False)
    monkeypatch.setattr(srv, "ETH_CHECK_SELFTEST_BUDGET_SEC", 0.3)
    monkeypatch.setattr(srv, "_eth_full_check_retry_owed", False)
    monkeypatch.delenv("TTDEV_ETH_CHECK_ARMED", raising=False)
    monkeypatch.setenv("TT_DEVICE_MCP_ETH_HEARTBEAT_CMD", "sleep 5")
    patch_health_event(monkeypatch, lambda kind, **f: None)
    fsm_healthy(srv)
    await srv._startup_eth_selftest()
    assert srv.eth_check_armed is False and srv._eth_full_check_retry_owed is True

    monkeypatch.setenv("TT_DEVICE_MCP_ETH_HEARTBEAT_CMD", "exit 0")
    await srv._rearm_eth_before_check()
    assert srv.eth_check_armed is True, "the retry right behind the startup attempt was paced out"
    assert srv._eth_full_check_retry_owed is False


@pytest.mark.asyncio
async def test_a_second_hang_keeps_the_rung_off_and_the_next_full_check_paced(monkeypatch):
    monkeypatch.setattr(srv, "eth_check_armed", False)
    monkeypatch.setattr(srv, "ETH_CHECK_SELFTEST_BUDGET_SEC", 0.3)
    monkeypatch.delenv("TTDEV_ETH_CHECK_ARMED", raising=False)
    monkeypatch.setenv("TT_DEVICE_MCP_ETH_HEARTBEAT_CMD", "sleep 5")
    patch_health_event(monkeypatch, lambda kind, **f: None)
    fsm_healthy(srv)
    await srv._startup_eth_selftest()
    await srv._rearm_eth_before_check()
    assert (
        srv._eth_selftest_runs == 2 and srv.eth_check_armed is False
    ), "the owed retry did not run, or armed on a hang"
    assert srv._eth_full_check_retry_owed is False, "a second hang left a debt that unpaces every later full check"

    monkeypatch.setenv("TT_DEVICE_MCP_ETH_HEARTBEAT_CMD", "exit 0")
    await srv._rearm_eth_before_check()
    assert srv._eth_selftest_runs == 2, "a third full check inside the interval re-ran the self-test"


@pytest.mark.asyncio
async def test_a_start_with_no_reader_stays_paced(monkeypatch):
    monkeypatch.setattr(srv, "eth_check_armed", False)
    monkeypatch.setattr(srv.eth, "build", lambda: None)
    patch_health_event(monkeypatch, lambda kind, **f: None)
    await srv._startup_eth_selftest()
    assert srv._eth_full_check_retry_owed is False


def test_the_quick_after_cut_check_fails_closed_on_an_unarmed_eth_rung():
    def ob(monitor, verdict, detail=""):
        return Observation(monitor, verdict, detail, {}, "post-job")

    healthy = [ob(m, Verdict.HEALTHY) for m in ("heartbeat", "pci", "core_state")]
    skipped = ob("eth_heartbeat", Verdict.SKIPPED, "eth-heartbeat rung not armed on this host")
    state = HealthState("post-job", datetime.now(), 32, tuple(healthy + [skipped]))
    assert "eth heartbeats advancing not proven" in srv._cut_quick_failed(state, 32)
    armed = HealthState("post-job", datetime.now(), 32, tuple(healthy + [ob("eth_heartbeat", Verdict.HEALTHY)]))
    assert srv._cut_quick_failed(armed, 32) == ""
