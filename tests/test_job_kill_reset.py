# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Spec 01 I66: a tt_device_job_run whose client goes away (a cancel or a disconnect) kills its job,
whole process group included, on its own task. Spec 03 I69: a job the broker stopped mid-run (its
timeout, or a requested kill) owes the mesh one reset, then the full check, before release; a failed
post-reset check stays held and climbs, never releases.

The gate tests run the real probe pass on the eth-timeout tests' mesh (only leaf probes stubbed)."""

import asyncio
import logging
import os
import signal
import subprocess
import threading
import time
from pathlib import Path

import httpx2
import pytest

from tests.conftest import fsm_dirty, patch_health_event
from tests.test_eth_timeout_retry import ADVANCING, TIMED_OUT, mesh  # noqa: F401 (fixture)
from tt_device_mcp import constants
from tt_device_mcp import server as srv
from tt_device_mcp.fsm import ServerState
from tt_device_mcp.health import monitor as monitor_mod
from tt_device_mcp.health.monitors import eth
from tt_device_mcp.health.recovery import STAGE_SMI_RESET
from tt_device_mcp.health.recovery.galaxy import _route

# ---------------------------------------------------------------- spec 03 I69: the gate


@pytest.fixture
def killed(mesh):  # noqa: F811
    """The mesh after a job the broker stopped mid-run: the passive eth read advances (a kill leaves
    no timed-out read to flag), the runner marked the device dirty and owes the reset."""
    mesh["eth"] = ADVANCING
    fsm_dirty(srv, "job 7 ended timeout")
    srv._owe_kill_reset("job 7 timeout")
    return mesh


async def _gate():
    await srv._device_health_gate(None, phase="post-job", run_fabric=False)


@pytest.mark.asyncio
async def test_a_timeout_resets_then_runs_the_full_check_before_release(killed):
    await _gate()
    assert killed["resets"] == [["tt-smi", "-glx_reset"]], "one present-mesh reset"
    assert killed["fabric"] == [1], "no pre-reset fabric pass; the full check after the reset ran it"
    assert killed["eth_reads"] == 1, "no pre-reset eth read; the full check read the eth cores"
    assert killed["events"].count("kill_mesh_reset") == 1
    assert killed["captured"][0][0] == "job_killed"
    assert srv.fsm.state is ServerState.HEALTHY, "the full check after the reset released it"
    assert srv._dispatch_reset_spent is True, "the reset spends the per-episode reset latch"
    assert srv._kill_reset_debt() == ""


@pytest.mark.asyncio
async def test_a_failed_post_kill_check_stays_held_and_climbs(killed, armed_power_cycle):
    killed["reset_heals"] = False
    srv.recovery_mechanism.last_reset_failed = True  # a prior cycle failed: the host rung is due
    await _gate()
    assert killed["resets"][0] == ["tt-smi", "-glx_reset"]
    assert killed["fabric"] and min(killed["fabric"]) >= 1, "every fabric pass ran after the reset"
    assert srv.fsm.state is ServerState.RECOVERING, "a failed post-kill check never releases"
    assert armed_power_cycle == ["power-cycle"], "it climbs to the power cycle"
    # Spec 04 I93: the sweep's mesh reset first waited out the gap after the kill reset.
    assert "mesh_reset_spaced" in killed["events"]


@pytest.mark.asyncio
async def test_a_failed_post_kill_check_without_a_host_rung_stays_held(killed):
    killed["reset_heals"] = False
    await _gate()
    assert len(killed["resets"]) == 1
    assert srv.fsm.state is ServerState.RECOVERING, "held, never released"
    assert srv._device_unavailable_for_tenant(), "no tenant runs on a mesh the post-kill check failed"


@pytest.mark.asyncio
async def test_a_spent_latch_skips_the_kill_reset_onto_todays_path(killed, monkeypatch):
    monkeypatch.setattr(srv, "_dispatch_reset_spent", True)
    await _gate()
    assert "kill_mesh_reset" not in killed["events"] and "kill_reset_skipped" in killed["events"]
    assert killed["fabric"] and killed["fabric"][0] == 0, "the dirty exit's fabric pass ran as before"
    assert srv._kill_reset_debt() == "", "the debt is cleared, not carried"


@pytest.mark.asyncio
async def test_a_reset_since_the_kill_settles_the_debt(killed):
    srv.recovery_mechanism.last_reset_monotonic = srv.time.monotonic() + 1.0
    assert srv._kill_reset_debt() == ""
    await _gate()
    assert "kill_mesh_reset" not in killed["events"] and "kill_reset_skipped" not in killed["events"]


@pytest.mark.asyncio
async def test_no_debt_without_a_kill_keeps_todays_path(mesh):  # noqa: F811
    mesh["eth"] = ADVANCING
    fsm_dirty(srv, "job 7 ended failed (exit 1)")
    await _gate()
    assert "kill_mesh_reset" not in mesh["events"]
    assert mesh["fabric"] and mesh["fabric"][0] == 0, "a plain dirty exit keeps its pre-reset fabric pass"


# ---------------------------------------------------------------- spec 03 I74: the startup gate pays


async def _startup_gate(**kw):
    await srv._device_health_gate(None, phase="startup", run_fabric=True, force_fabric=True, **kw)


@pytest.mark.asyncio
async def test_the_startup_gate_pays_an_open_debt_with_one_full_check(killed):
    """A re-adopted job the broker stopped before the startup check: one reset, then the one full
    check, fabric included, before release; no pass before the reset and no second gate after."""
    await _startup_gate()
    assert killed["resets"] == [["tt-smi", "-glx_reset"]], "one present-mesh reset"
    assert killed["fabric"] == [1], "one fabric pass, after the reset; none before it"
    assert killed["events"].count("kill_mesh_reset") == 1
    assert srv.fsm.state is ServerState.HEALTHY, "the full check after the reset released it"
    assert srv._kill_reset_debt() == "", "paid: the runner's door owes nothing after"


@pytest.mark.asyncio
async def test_a_failed_startup_kill_check_stays_held(killed):
    killed["reset_heals"] = False
    await _startup_gate()
    assert len(killed["resets"]) == 1
    assert srv.fsm.state is ServerState.RECOVERING, "a failed post-reset check never releases"
    assert srv._device_unavailable_for_tenant()


@pytest.mark.asyncio
async def test_the_read_only_startup_probe_leaves_the_debt(killed):
    await srv._device_health_gate(None, phase="startup", run_fabric=False, with_recover=False)
    assert killed["resets"] == [] and "kill_mesh_reset" not in killed["events"]
    assert srv._kill_reset_debt() == "job 7 timeout", "a read-only pass has no rung to pay it with"


@pytest.mark.asyncio
async def test_a_debt_owed_after_the_startup_check_is_paid_by_the_post_job_gate(mesh):  # noqa: F811
    mesh["eth"] = ADVANCING
    await _startup_gate()
    assert mesh["resets"] == [] and mesh["fabric"] == [0], "no debt: the startup pass ran as before"
    fsm_dirty(srv, "job 8 ended timeout")
    srv._owe_kill_reset("job 8 timeout")
    await _gate()
    assert mesh["resets"] == [["tt-smi", "-glx_reset"]] and mesh["fabric"] == [0, 1]
    assert srv.fsm.state is ServerState.HEALTHY and srv._kill_reset_debt() == ""


# A job that failed on its own because the runtime could not bring the device up (firmware init timed out on the cores)
# exits a plain 1. Its debt keeps the clean-exit shortcut (03 I36) off: one reset, then the full check with fabric.
_FW_INIT_DEBT = "job 7 failed: runtime could not initialize the device ('failed to initialize fw')"


@pytest.fixture
def fw_init_failed(mesh, monkeypatch):  # noqa: F811
    """The mesh after a job that ended itself in exit 1: every quick check passes, the last fabric verdict is green and
    nothing happened during the job, so only a debt stands between it and the I36 shortcut."""
    mesh["eth"] = ADVANCING
    monkeypatch.setattr(srv.health_monitor, "last_fabric_ok", True)
    monkeypatch.setattr(srv, "_pcie_cycle", {"job": "007", "job_rows": []})
    monkeypatch.setattr(srv, "isolated_chips", set())
    return mesh


async def _clean_exit_1_gate():
    await srv._verify_device_after_job(None, job_failed=True, clean_exit_code=1)


@pytest.mark.asyncio
async def test_a_fw_init_failure_resets_then_runs_the_full_check_before_release(fw_init_failed):
    srv._owe_kill_reset(_FW_INIT_DEBT)
    await _clean_exit_1_gate()
    assert fw_init_failed["resets"] == [["tt-smi", "-glx_reset"]], "one present-mesh reset, no clean-exit shortcut"
    assert fw_init_failed["fabric"] == [1], "the full check after the reset ran the fabric pass"
    assert "kill_mesh_reset" in fw_init_failed["events"]
    assert "post_job_fabric_skipped" not in fw_init_failed["events"]
    assert srv.fsm.state is ServerState.HEALTHY, "released only on the post-reset pass"
    assert srv._kill_reset_debt() == ""


@pytest.mark.asyncio
async def test_a_clean_software_exit_with_no_debt_runs_no_forced_pass_and_no_reset(fw_init_failed):
    await _clean_exit_1_gate()
    assert fw_init_failed["resets"] == [] and fw_init_failed["fabric"] == [], "a plain failure is not a device event"
    assert "post_job_fabric_skipped" in fw_init_failed["events"]
    assert srv.fsm.state is ServerState.HEALTHY


@pytest.mark.asyncio
async def test_a_failed_check_after_the_fw_init_reset_stays_held(fw_init_failed):
    fw_init_failed["reset_heals"] = False
    srv._owe_kill_reset(_FW_INIT_DEBT)
    await _clean_exit_1_gate()
    assert fw_init_failed["resets"][0] == ["tt-smi", "-glx_reset"]
    assert fw_init_failed["fabric"] and min(fw_init_failed["fabric"]) >= 1, "every fabric pass ran after the reset"
    assert srv.fsm.state is ServerState.RECOVERING, "a failed post-reset check never releases"
    assert srv._device_unavailable_for_tenant()


@pytest.mark.asyncio
async def test_an_exit_0_job_with_a_log_marker_gets_the_reset_then_the_full_check(fw_init_failed):
    """The post-job gate for an exit-0 job whose log shows a fatal marker runs as for a failed job: one reset, then
    the full check with fabric, released only on that pass (03 I69)."""
    srv._owe_kill_reset("job 7 completed: job log: failed to initialize FW")
    await srv._verify_device_after_job(None, job_failed=True, job_exit=0)
    assert fw_init_failed["resets"] == [["tt-smi", "-glx_reset"]], "one present-mesh reset"
    assert fw_init_failed["fabric"] == [1], "the full check after the reset ran the fabric pass"
    assert srv.fsm.state is ServerState.HEALTHY and srv._kill_reset_debt() == ""


# ---------------------------------------------------------------- spec 03 I116: a job that did not exit 0

_PLAIN_DEBT = "job 7 failed (exit 8)"
_PRE_PASS = "HEALTH-GATE[post-job] pre-pass reset: "


@pytest.fixture
def pre_pass(fw_init_failed, monkeypatch, caplog):
    """The fw_init mesh with every fabric-event field recorded and the server log captured."""
    rows = []
    patch_health_event(
        monkeypatch, lambda name, *a, **k: (fw_init_failed["events"].append(name), rows.append((name, k)))
    )
    log = logging.getLogger("tt-device-mcp-test-pre-pass")
    monkeypatch.setattr(srv, "logger", log)
    caplog.set_level(logging.INFO, logger=log.name)
    fw_init_failed["rows"] = rows
    return fw_init_failed


def _pre_pass_lines(caplog):
    return [r.getMessage() for r in caplog.records if r.getMessage().startswith(_PRE_PASS)]


def _pre_pass_row(pre_pass):
    rows = [k for n, k in pre_pass["rows"] if n == "post_job_pre_pass_reset"]
    assert len(rows) == 1, "one journal row per post-job gate"
    return rows[0]


@pytest.mark.asyncio
@pytest.mark.parametrize("exit_code", [8, 137], ids=["plain-nonzero", "oom-killed"])
async def test_a_failed_job_resets_before_the_full_pass_and_logs_it(pre_pass, caplog, exit_code):
    """A job that exited nonzero with no other trace: the forced pass is kept (no clean-exit shortcut here, as after
    a signal death), and the one present-mesh reset runs before it."""
    srv._owe_kill_reset(_PLAIN_DEBT)
    srv._note_plain_exit_debt(False)
    await srv._verify_device_after_job(None, job_failed=True, job_exit=exit_code)
    assert pre_pass["resets"] == [["tt-smi", "-glx_reset"]], "one present-mesh reset"
    assert pre_pass["fabric"] == [1], "the only fabric pass ran after the reset"
    assert srv.fsm.state is ServerState.HEALTHY, "released only on the post-reset full check"
    (line,) = _pre_pass_lines(caplog)
    assert line.startswith(f"{_PRE_PASS}ran (job exit {exit_code}, ") and line.endswith("s)")
    row = _pre_pass_row(pre_pass)
    assert row["ran"] is True and row["job_exit"] == exit_code and row["reset_sec"] >= 0


def _kill_mesh_reset_rows(pre_pass):
    return [k for n, k in pre_pass["rows"] if n == "kill_mesh_reset"]


@pytest.mark.asyncio
async def test_a_plain_exit_reset_says_so_and_a_kill_reset_says_kill(pre_pass, caplog):
    """The operator log and the journal row name the cause: a plain nonzero exit is not described as a kill."""
    pre_pass["eth"] = TIMED_OUT
    srv._owe_kill_reset(_PLAIN_DEBT)
    srv._note_plain_exit_debt(False)
    await srv._verify_device_after_job(None, job_failed=True, clean_exit_code=8, job_exit=8)
    (row,) = _kill_mesh_reset_rows(pre_pass)
    assert row["cause"] == "plain_exit"
    text = "\n".join(r.getMessage() for r in caplog.records)
    assert "a job that ended without exit 0 owes the mesh one reset" in text
    assert "a kill mid-run can leave the mesh wedged" not in text


@pytest.mark.asyncio
@pytest.mark.parametrize("exit_code", [8, 137], ids=["plain-nonzero", "oom-killed"])
async def test_a_plain_exit_debt_paid_outside_the_shortcut_says_plain_exit(pre_pass, caplog, exit_code):
    """No clean-exit shortcut here: the plain debt goes through the kill-debt reset, and its text and cause still say
    the job ended without exit 0, not that a kill left the mesh wedged."""
    srv._owe_kill_reset(_PLAIN_DEBT)
    srv._note_plain_exit_debt(False)
    await srv._verify_device_after_job(None, job_failed=True, job_exit=exit_code)
    (row,) = _kill_mesh_reset_rows(pre_pass)
    assert row["cause"] == "plain_exit"
    text = "\n".join(r.getMessage() for r in caplog.records)
    assert "a job that ended without exit 0 owes the mesh one reset" in text
    assert "a kill mid-run can leave the mesh wedged" not in text


@pytest.mark.asyncio
async def test_a_kill_reset_keeps_its_kill_text_and_cause(pre_pass, caplog):
    srv._owe_kill_reset("job 7 timeout")
    await srv._verify_device_after_job(None, job_failed=True, job_exit=-9)
    (row,) = _kill_mesh_reset_rows(pre_pass)
    assert row["cause"] == "kill"
    text = "\n".join(r.getMessage() for r in caplog.records)
    assert "a kill mid-run can leave the mesh wedged" in text
    assert "owes the mesh one reset" not in text


@pytest.mark.asyncio
async def test_a_failed_check_after_the_pre_pass_reset_stays_held(pre_pass):
    pre_pass["reset_heals"] = False
    srv._owe_kill_reset(_PLAIN_DEBT)
    srv._note_plain_exit_debt(False)
    await srv._verify_device_after_job(None, job_failed=True, job_exit=8)
    assert pre_pass["resets"][0] == ["tt-smi", "-glx_reset"]
    assert pre_pass["fabric"] and min(pre_pass["fabric"]) >= 1, "no fabric pass ran before the reset"
    assert srv.fsm.state is ServerState.RECOVERING, "a failed post-reset check never releases"
    assert srv._device_unavailable_for_tenant()


@pytest.mark.asyncio
@pytest.mark.parametrize("exit_code", [8, 126])
async def test_a_plain_exit_that_takes_the_clean_exit_shortcut_runs_no_reset(pre_pass, caplog, exit_code):
    """No traffic pass runs, so there is none for a reset to precede: the shortcut settles the debt and the gate
    says the pre-pass reset was skipped, and that the debt it logged as owed was settled with no reset."""
    debt = f"job 7 failed (exit {exit_code})"
    srv._owe_kill_reset(debt)
    srv._note_plain_exit_debt(False)
    await srv._verify_device_after_job(None, job_failed=True, clean_exit_code=exit_code, job_exit=exit_code)
    assert pre_pass["resets"] == [] and pre_pass["fabric"] == []
    assert "kill_mesh_reset" not in pre_pass["events"]
    assert "post_job_fabric_skipped" in pre_pass["events"]
    assert srv._kill_reset_debt() == ""
    assert _pre_pass_lines(caplog) == [f"{_PRE_PASS}skipped (job exit {exit_code}, 0s)"]
    assert _pre_pass_row(pre_pass)["ran"] is False
    text = "\n".join(r.getMessage() for r in caplog.records)
    assert f"CLEAN-GATE {debt}: the mesh owes one reset, then the full check, before release" in text
    assert f"CLEAN-GATE {debt}: the quick reads after its clean software exit all passed; debt settled" in text


_JOB_ROW = {"chip": 18, "bdf": "0000:41:00.0", "root_port": "0000:40:01.1", "tray": 3}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("row", "resets"),
    [
        ({"aer": {"cor": 17}, "rp_aer": {"cor": 1}}, 0),
        ({"aer": {"cor": 3, "nonfatal": 1}}, 1),
        ({"link": {"before": {"speed": "32.0 GT/s", "width": 16}, "after": {"speed": "8.0 GT/s", "width": 16}}}, 1),
    ],
    ids=["correctable-only", "nonfatal", "link-change"],
)
async def test_a_plain_exit_resets_for_job_aer_unless_every_row_is_correctable(pre_pass, monkeypatch, row, resets):
    """Correctable AER counts alone keep the eth path and its no-reset settle of the plain debt; any other row in the
    job's PCIe record pays the debt with the present-mesh reset, then the full pass."""
    monkeypatch.setattr(srv, "_pcie_cycle", {"job": "007", "job_rows": [{**_JOB_ROW, **row}]})
    srv._owe_kill_reset(_PLAIN_DEBT)
    srv._note_plain_exit_debt(False)
    await srv._verify_device_after_job(None, job_failed=True, clean_exit_code=8, job_exit=8)
    assert len(pre_pass["resets"]) == resets
    assert pre_pass["fabric"] == ([1] if resets else [])
    assert ("post_job_fabric_skipped" in pre_pass["events"]) is (not resets)
    assert srv._kill_reset_debt() == ""


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "read",
    [
        (None, f"{monitor_mod.ETH_LINK_DROP_SKIP}: 31 of 32 links up"),
        (None, f"{monitor_mod.ETH_COULD_NOT_CHECK}: the read crashed"),
        TIMED_OUT,
    ],
    ids=["link-drop-skip", "could-not-check", "timed-out"],
)
async def test_a_plain_exit_whose_eth_read_has_no_verdict_resets_before_the_full_pass(pre_pass, caplog, read):
    """The shortcut keeps the debt open through the read. A read with no verdict would run the traffic pass with no
    reset ahead of it, so the gate pays the debt with the present-mesh reset first, then runs the one pass."""
    pre_pass["eth"] = read
    srv._owe_kill_reset(_PLAIN_DEBT)
    srv._note_plain_exit_debt(False)
    await srv._verify_device_after_job(None, job_failed=True, clean_exit_code=8, job_exit=8)
    assert pre_pass["resets"] == [["tt-smi", "-glx_reset"]], "one present-mesh reset"
    assert pre_pass["fabric"] == [1], "the only fabric pass ran after the reset"
    assert pre_pass["events"].count("kill_mesh_reset") == 1
    assert srv.fsm.state is ServerState.HEALTHY, "released only on the post-reset full check"
    assert srv._kill_reset_debt() == ""
    assert "debt settled with no reset" not in "\n".join(r.getMessage() for r in caplog.records)
    (line,) = _pre_pass_lines(caplog)
    assert line.startswith(f"{_PRE_PASS}ran (job exit 8, ")
    assert _pre_pass_row(pre_pass)["ran"] is True


@pytest.mark.asyncio
async def test_a_plain_exit_whose_pass_ran_with_the_reset_unavailable_is_not_logged_as_settled_by_quick_reads(
    pre_pass, caplog, monkeypatch
):
    """The reset's guard refuses (the per-episode reset latch is spent), so the no-verdict eth read runs the traffic
    pass: the quick reads did not settle the debt, and the log never says they did."""
    monkeypatch.setattr(srv, "_dispatch_reset_spent", True)
    pre_pass["eth"] = TIMED_OUT
    srv._owe_kill_reset(_PLAIN_DEBT)
    srv._note_plain_exit_debt(False)
    await srv._verify_device_after_job(None, job_failed=True, clean_exit_code=8, job_exit=8)
    assert pre_pass["resets"] == [] and pre_pass["fabric"], "the traffic pass ran with no reset ahead of it"
    assert "debt settled with no reset" not in "\n".join(r.getMessage() for r in caplog.records)


@pytest.fixture
def core_failed(fw_init_failed, monkeypatch):
    """The fw_init mesh whose post-job eth read also answers the Tensix core-state read (``core`` in the dict)."""
    mon = srv.health_monitor
    monkeypatch.setattr(mon, "last_core_state", None)  # restored after the test; the fake assigns it
    fw_init_failed["core"] = {"state": "ok", "chips": 32, "cores": 4480, "not_done": 0, "ms": 900}

    async def eth_read(timeout_sec=None, *, core_job=None):
        mon.last_core_state = fw_init_failed["core"] if core_job is not None else None
        fw_init_failed["eth_reads"] += 1
        return fw_init_failed["eth"]

    monkeypatch.setattr(mon, "verify_eth_heartbeat", eth_read)
    return fw_init_failed


async def _failed_gate(**kw):
    await srv._device_health_gate(None, phase="post-job", run_fabric=False, force_fabric=True, clean_exit_code=8, **kw)


@pytest.mark.asyncio
async def test_a_failed_job_whose_post_job_reads_are_clean_is_released_with_no_reset_and_no_check(core_failed):
    """The I36 shortcut gives a failed job the exit-0 job's reads (host-pci, ARC heartbeat, eth heartbeat, core state)
    and nothing else: a clean read releases it, with no reset and no full check."""
    await _failed_gate(core_job=eth.CoreStateJob(failed=True))
    assert core_failed["resets"] == [] and core_failed["fabric"] == []
    assert "post_job_fabric_skipped" in core_failed["events"] and "kill_mesh_reset" not in core_failed["events"]
    assert srv.fsm.state is ServerState.HEALTHY


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "core",
    [
        {"state": "hit", "chips": 32, "cores": 4480, "not_done": 3, "ms": 900},
        {"state": "error", "chips": 32, "cores": 4000, "not_done": 0, "ms": 4100},
    ],
    ids=["core-left-running", "core-read-incomplete"],
)
async def test_a_failed_job_that_left_a_core_running_resets_once_then_the_full_check(core_failed, core):
    core_failed["core"] = core
    await _failed_gate(core_job=eth.CoreStateJob())
    assert core_failed["resets"] == [["tt-smi", "-glx_reset"]], "the one present-mesh reset"
    assert core_failed["fabric"] == [1], "the full check ran after the reset, never before it"
    assert core_failed["events"].count("kill_mesh_reset") == 1
    assert srv.fsm.state is ServerState.HEALTHY, "released only on the post-reset full check"


@pytest.mark.asyncio
async def test_a_failed_job_whose_core_read_is_unknown_resets_once_then_the_full_check(core_failed):
    """A read that could not tell is no all-clear after a failed job: the reset, then the full check, never the check
    alone; the same read after an exit-0 job owes nothing."""
    core_failed["core"] = {"state": "unknown", "chips": 32, "cores": 0, "not_done": 0, "ms": 3}
    await _failed_gate(core_job=eth.CoreStateJob(failed=True))
    assert core_failed["resets"] == [["tt-smi", "-glx_reset"]], "the one present-mesh reset"
    assert core_failed["fabric"] == [1], "the full check ran after the reset, never before it"
    assert core_failed["events"].count("kill_mesh_reset") == 1
    assert srv.fsm.state is ServerState.HEALTHY, "released only on the post-reset full check"
    assert not eth.core_owes_reset(core_failed["core"], eth.CoreStateJob()), "an exit-0 job keeps owing none"


_UNKNOWN_CORE = {"state": "unknown", "chips": 32, "cores": 0, "not_done": 0, "ms": 3}


async def _ended_job(status, exit_code):
    """The core-state job the runner builds for a job that ended with this status and code."""
    job = srv.Job(id="j", owner="u", workspace="/tmp", command="x", queued_at="t", timeout_sec=10)
    job.status, job.exit_code = status, exit_code
    clean = srv._clean_software_exit_code(job)
    return job, clean, await srv._core_state_job(job, clean)


async def _self_yield_gate(debt=_PLAIN_DEBT):
    """The post-job gate for a job that handed the device back with its own exit 75: the runner opens the plain-exit
    debt every job that ends without exit 0 owes; a stronger debt (a kill, a fw init failure) replaces it."""
    _, clean, core_job = await _ended_job(srv.JobStatus.HANDED_BACK, 75)
    assert clean == 75
    srv._owe_kill_reset(debt)
    srv._note_plain_exit_debt(debt != _PLAIN_DEBT)
    await srv._device_health_gate(
        None, phase="post-job", run_fabric=False, force_fabric=True, clean_exit_code=clean, core_job=core_job
    )


@pytest.mark.asyncio
async def test_a_clean_self_yield_with_an_unknown_core_read_and_a_clean_eth_read_owes_no_reset(core_failed):
    core_failed["core"] = _UNKNOWN_CORE
    await _self_yield_gate()
    assert core_failed["resets"] == [] and core_failed["fabric"] == []
    assert "post_job_fabric_skipped" in core_failed["events"] and "kill_mesh_reset" not in core_failed["events"]
    assert srv._kill_reset_debt() == "", "the shortcut settled the plain-exit debt"
    assert srv.fsm.state is ServerState.HEALTHY


@pytest.mark.asyncio
async def test_a_clean_self_yield_that_left_a_core_running_still_resets_then_runs_the_full_check(core_failed):
    core_failed["core"] = {"state": "hit", "chips": 32, "cores": 4480, "not_done": 3, "ms": 900}
    await _self_yield_gate()
    assert core_failed["resets"] == [["tt-smi", "-glx_reset"]], "the one present-mesh reset"
    assert core_failed["fabric"] == [1], "the full check ran after the reset, never before it"
    assert srv.fsm.state is ServerState.HEALTHY


@pytest.mark.asyncio
async def test_a_clean_self_yield_with_a_reset_debt_and_an_unknown_core_read_resets(core_failed):
    core_failed["core"] = _UNKNOWN_CORE
    await _self_yield_gate(_FW_INIT_DEBT)
    assert core_failed["resets"] == [["tt-smi", "-glx_reset"]] and core_failed["fabric"] == [1]
    assert srv.fsm.state is ServerState.HEALTHY


@pytest.mark.asyncio
async def test_a_clean_self_yield_whose_eth_read_timed_out_resets_then_runs_the_full_check(core_failed):
    core_failed["core"] = _UNKNOWN_CORE
    core_failed["eth"] = TIMED_OUT
    await _self_yield_gate()
    assert core_failed["resets"] == [["tt-smi", "-glx_reset"]] and core_failed["fabric"] == [1]
    assert srv.fsm.state is ServerState.HEALTHY


@pytest.mark.asyncio
async def test_a_plain_nonzero_exit_with_an_unknown_core_read_still_resets_then_runs_the_full_check(core_failed):
    """Only the exit-75 hand-back is excused: any other failed job keeps the reset."""
    core_failed["core"] = _UNKNOWN_CORE
    _, clean, core_job = await _ended_job(srv.JobStatus.FAILED, 8)
    assert clean == 8 and core_job.failed is True
    await _failed_gate(core_job=core_job)
    assert core_failed["resets"] == [["tt-smi", "-glx_reset"]] and core_failed["fabric"] == [1]
    assert srv.fsm.state is ServerState.HEALTHY


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status, exit_code",
    [(srv.JobStatus.KILLED, 75), (srv.JobStatus.FAILED, -9), (srv.JobStatus.FAILED, 137)],
    ids=["broker-killed", "signal-death", "shell-signal-death"],
)
async def test_an_exit_75_after_a_broker_kill_or_a_signal_death_is_no_clean_self_yield(core_failed, status, exit_code):
    """A stop by the broker, or a death by signal, owes the reset however the job's exit reads: no clean exit reaches
    the shortcut, and the one that does reach the core-state job is not excused."""
    core_failed["core"] = _UNKNOWN_CORE
    job, clean, core_job = await _ended_job(status, exit_code)
    assert clean is None, "no clean software exit"
    assert (await srv._core_state_job(job, 75)).failed is True
    srv._owe_kill_reset("job j was killed")
    await srv._device_health_gate(
        None, phase="post-job", run_fabric=False, force_fabric=True, clean_exit_code=clean, core_job=core_job
    )
    assert core_failed["resets"] == [["tt-smi", "-glx_reset"]] and core_failed["fabric"] == [1]
    assert srv.fsm.state is ServerState.HEALTHY


@pytest.mark.asyncio
async def test_only_a_handed_back_job_is_a_self_yield_in_the_core_state_job():
    for status in (srv.JobStatus.FAILED, srv.JobStatus.KILLED, srv.JobStatus.TIMEOUT, srv.JobStatus.PREEMPTED):
        job, _, _ = await _ended_job(status, 75)
        assert (await srv._core_state_job(job, 75)).failed is True, status
    job, _, core_job = await _ended_job(srv.JobStatus.HANDED_BACK, 75)
    assert core_job.failed is False
    assert not eth.core_owes_reset(_UNKNOWN_CORE, core_job)
    assert eth.core_owes_reset({"state": "hit", "chips": 32, "cores": 1, "not_done": 1, "ms": 1}, core_job)


@pytest.mark.asyncio
async def test_a_failed_guest_job_with_no_known_layout_keeps_the_reset(core_failed):
    core_failed["core"] = {"state": "unknown", "chips": 32, "cores": 0, "not_done": 0, "ms": 3}
    await _failed_gate(core_job=eth.CoreStateJob(guest=True))
    assert core_failed["resets"] == [["tt-smi", "-glx_reset"]] and core_failed["fabric"] == [1]
    assert srv.fsm.state is ServerState.HEALTHY


@pytest.mark.asyncio
async def test_a_failed_job_never_gets_the_full_check_without_the_reset_first(core_failed):
    """A core left running, and the reset cannot heal: every fabric pass that ran came after the reset."""
    core_failed["core"] = {"state": "hit", "chips": 32, "cores": 4480, "not_done": 3, "ms": 900}
    core_failed["reset_heals"] = False
    await _failed_gate(core_job=eth.CoreStateJob())
    assert core_failed["resets"][0] == ["tt-smi", "-glx_reset"]
    assert core_failed["fabric"] and min(core_failed["fabric"]) >= 1
    assert srv.fsm.state is ServerState.RECOVERING


@pytest.mark.asyncio
async def test_a_broker_stop_debt_is_never_given_up_for_the_shortcut(pre_pass):
    srv._owe_kill_reset(_FW_INIT_DEBT)
    await srv._verify_device_after_job(None, job_failed=True, clean_exit_code=1, job_exit=1)
    assert pre_pass["resets"] == [["tt-smi", "-glx_reset"]]
    assert "post_job_fabric_skipped" not in pre_pass["events"]


@pytest.mark.asyncio
async def test_an_exit_0_gate_runs_no_reset_and_logs_skipped(pre_pass, caplog):
    await srv._verify_device_after_job(None, job_exit=0)
    assert pre_pass["resets"] == []
    assert _pre_pass_lines(caplog) == [f"{_PRE_PASS}skipped (job exit 0, 0s)"]
    row = _pre_pass_row(pre_pass)
    assert row["ran"] is False and row["job_exit"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "command, owed",
    [("exit 8", True), ("kill -KILL $$", True), ("true", False)],
    ids=["exit-8", "signal-death", "exit-0"],
)
async def test_the_runner_owes_the_reset_for_every_job_end_without_exit_0(runner_env, monkeypatch, command, owed):
    monkeypatch.setattr(srv, "_aiclk_left_busy", lambda *a, **k: {})
    job, runner = await _start("943", command)
    try:
        assert await _until(lambda: _runner_done(job))
    finally:
        await _stop(runner)
    assert bool(srv._kill_reset_debt()) == owed
    assert srv._kill_reset_plain == owed, "owed for the exit alone, so the clean-exit shortcut still settles it"
    assert ("kill_reset_owed" in runner_env["events"]) == owed


@pytest.mark.asyncio
async def test_a_plain_exit_keeps_a_broker_stop_debt_still_open(runner_env, monkeypatch):
    monkeypatch.setattr(srv, "_aiclk_left_busy", lambda *a, **k: {})
    srv._owe_kill_reset(_FW_INIT_DEBT)
    job, runner = await _start("944", "exit 8")
    try:
        assert await _until(lambda: _runner_done(job))
    finally:
        await _stop(runner)
    assert srv._kill_reset_debt() and not srv._kill_reset_plain, "the open debt is not downgraded to the plain one"


_PRESENT = dict(
    healthy=False,
    fault_reported=False,
    fabric_ok=None,
    fabric_ran=False,
    dirty=True,
    fabric_forced=False,
    off_bus=0,
    frozen_chips=0,
    expected=32,
    sbr_candidates=0,
    galaxy_floor=True,
    reboot_floor=False,
    eth_frozen=False,
    cooling=False,
    reset_scope_active=False,
    was_failing=False,
    last_action=None,
    last_action_recovered=False,
    host_escalation=False,
    reboot_blocked=False,
)


def test_router_kill_reset_needs_a_present_unfrozen_mesh():
    assert _route(**_PRESENT, kill_reset_due=True) == STAGE_SMI_RESET
    for shape in ({"off_bus": 1, "sbr_candidates": 1}, {"frozen_chips": 2}):
        ev = {**_PRESENT, **shape}
        assert _route(**ev, kill_reset_due=True) == _route(**ev), f"{shape}: the debt changes nothing"


# ---------------------------------------------------------------- spec 03 I69: the runner owes it


def _pgid_members(pgid: int) -> list[int]:
    out = []
    for name in os.listdir("/proc"):
        if not name.isdigit():
            continue
        try:
            with open(f"/proc/{name}/stat") as f:
                fields = f.read().rsplit(")", 1)[1].split()
        except OSError:
            continue
        if fields[0] != "Z" and int(fields[2]) == pgid:
            out.append(int(name))
    return out


@pytest.fixture
def runner_env(monkeypatch, tmp_path, clear_job_state):
    """The real runner on a plain (non-privsep) host, its post-job gate off the device."""
    srv.device_op_lock = None
    monkeypatch.setenv("TT_DEVICE_MCP_DEVICE_OP_LOCK", "/proc/nonexistent/nope")
    monkeypatch.setenv("TT_DEVICE_MCP_HEALTH_CHECK", "0")
    monkeypatch.setattr(srv, "job_log_dir", tmp_path)

    async def _noop(*a, **k):
        return None

    async def _free_gate(job_log_file):
        return ""

    monkeypatch.setattr(srv, "_verify_device_after_job", _noop)
    monkeypatch.setattr(srv, "_await_device_free_for_tenant", _free_gate)
    monkeypatch.setattr(srv, "_tenant_holder_reason", lambda: "")
    monkeypatch.setattr(srv, "get_activation_script", lambda *a, **kw: ("", {}))
    monkeypatch.setattr(srv, "privsep_prefix_for", lambda uid, unit=None: None)
    # No job here runs in a scope: a live broker on this host may run a real ttdev-job-<id>.scope
    # whose id a test's job reuses, and its kill must not take the scope path.
    monkeypatch.setattr(srv, "_scope_active", lambda scope: False)
    monkeypatch.setattr(srv, "list_active_job_scopes", lambda: {})
    # The lifespan and job_run start a runner when none is live; a test owns its runner (or has
    # none, so a submitted job stays QUEUED).
    monkeypatch.setattr(srv, "job_runner_task", _HeldRunner())
    events = []
    monkeypatch.setattr(srv, "health_event", lambda name, *a, **k: events.append(name))
    groups = _record_job_groups(monkeypatch)
    yield {"tmp": tmp_path, "events": events, "groups": groups}
    _kill_left_groups(groups)


def _record_job_groups(monkeypatch) -> list[int]:
    """Every job the runner spawns here, by its process group (pid == pgid). A test that cancels its runner leaves the
    job running for re-adoption, as a broker shutdown does; teardown kills it."""
    groups = []
    real = asyncio.create_subprocess_shell

    def _setsid_default_int():
        signal.signal(signal.SIGINT, signal.SIG_DFL)
        os.setsid()

    async def spawn(cmd, *a, preexec_fn=None, **kw):
        own_group = preexec_fn is os.setsid
        proc = await real(cmd, *a, preexec_fn=_setsid_default_int if own_group else preexec_fn, **kw)
        if own_group:
            groups.append(proc.pid)
        return proc

    monkeypatch.setattr(srv.asyncio, "create_subprocess_shell", spawn)
    return groups


def _kill_left_groups(groups: list[int]) -> None:
    """SIGKILL each recorded job group with a live member and wait (bounded) until it is gone."""
    for pgid in groups:
        if _pgid_members(pgid):
            try:
                os.killpg(pgid, signal.SIGKILL)
            except ProcessLookupError:
                pass
    for _ in range(100):
        if not any(_pgid_members(g) for g in groups):
            return
        time.sleep(0.02)


def test_a_host_job_scope_with_the_tests_job_id_is_not_the_tests_job(runner_env, monkeypatch):
    """A broker on the host runs ttdev-job-323.scope while a test's job 323 is killed: the test's
    kill must not see that scope (it took the scope path and asked to SIGINT the live job)."""
    host = subprocess.CompletedProcess([], 0, stdout="ttdev-job-323.scope loaded active running\n")
    monkeypatch.setattr(srv.subprocess, "run", lambda *a, **k: host)
    assert not srv._scope_active(srv.job_scope_unit("323"))
    assert srv.list_active_job_scopes() == {}


class _HeldRunner:
    """Stands in for a live singleton runner so the server starts none of its own."""

    def done(self):
        return False


async def _until(pred, tries=400):
    for _ in range(tries):
        if pred():
            return True
        await asyncio.sleep(0.025)
    return False


def _runner_done(job) -> bool:
    """The runner has finished the job's bookkeeping, where it takes the spec 03 I69 debt."""
    return job.finished_at is not None and srv.current_job_id != job.id


async def _start(job_id: str, command: str, timeout_sec: int = 600, log_file: str = "", queued_at: str = "t"):
    job = srv.Job(
        id=job_id,
        owner=srv.submitting_owner(),
        workspace="/tmp",
        command=command,
        queued_at=queued_at,
        timeout_sec=timeout_sec,
    )
    if log_file:
        job.log_file = log_file
    srv.jobs[job_id] = job
    await srv.get_job_queue().put(job_id)
    runner = asyncio.create_task(srv.job_runner())
    return job, runner


def _runner_done(job):
    """The runner has booked the job's end. A kill sets ``finished_at`` before the runner sees the
    exit, and a runner cancelled before then leaves the job for re-adoption, owing no reset."""
    return job.finished_at is not None and srv.current_job_id != job.id


async def _stop(runner):
    runner.cancel()
    await asyncio.gather(runner, return_exceptions=True)


def _slow_exit(monkeypatch):
    """A loaded host: the runner sees the job's streams close well after its processes are gone."""
    real = srv.aio.wait_for

    async def late(aw, timeout):
        result = await real(aw, timeout)
        await asyncio.sleep(0.5)
        return result

    monkeypatch.setattr(srv.aio, "wait_for", late)


@pytest.mark.asyncio
@pytest.mark.parametrize("slow", [False, True], ids=["prompt", "slow-exit"])
async def test_a_requested_kill_of_a_running_job_owes_the_reset(runner_env, monkeypatch, slow):
    if slow:
        _slow_exit(monkeypatch)
    job, runner = await _start("931", "sleep 600 | sleep 600")
    try:
        assert await _until(lambda: job.status is srv.JobStatus.RUNNING and job.pid)
        assert await _until(lambda: len(_pgid_members(job.pid)) >= 2)
        mcp = srv.create_mcp_server()
        await mcp.call_tool("tt_device_job_kill", {"params": {"job_id": "931", "owner": job.owner}})
        assert await _until(lambda: _runner_done(job))
    finally:
        await _stop(runner)
    assert job.status is srv.JobStatus.KILLED
    assert srv._kill_reset_debt().startswith("job 931"), "the next post-job gate owes one reset"
    assert "kill_reset_owed" in runner_env["events"]
    assert "931" not in srv.request_killed_job_ids


@pytest.mark.asyncio
async def test_no_debt_for_a_reset_killed_or_completed_job(runner_env):
    job, runner = await _start("932", "true")
    try:
        assert await _until(lambda: _runner_done(job))
    finally:
        await _stop(runner)
    assert job.status is srv.JobStatus.COMPLETED and srv._kill_reset_debt() == ""

    job, runner = await _start("933", "sleep 600")
    try:
        assert await _until(lambda: job.status is srv.JobStatus.RUNNING and job.pid)
        srv.reset_killed_job_ids.add("933")  # our own reset took the device from it
        os.killpg(job.pid, 9)
        assert await _until(lambda: _runner_done(job))
    finally:
        await _stop(runner)
    assert srv._kill_reset_debt() == "", "a death our own reset caused owes no second reset"


@pytest.mark.asyncio
async def test_a_recovery_kill_is_killed_with_its_cause_before_the_sweep(runner_env, monkeypatch):
    """Spec 01 I70: by the time the sweep runs (the first await after the exit), the job already
    reads KILLED with recovery's cause, and its log says so; its stderr is not the cause."""
    seen = {}

    async def snapshot(job_id, *a, **k):
        job = srv.jobs[job_id]
        seen.update(status=job.status, error=job.error, log=Path(job.log_file).read_text())
        return []

    monkeypatch.setattr(srv, "reap_job_survivors", snapshot)
    job, runner = await _start("934", "echo own-stderr >&2; sleep 600")
    job.log_file = str(runner_env["tmp"] / "run_934.log")  # as _queue_job names it; the runner has not run yet
    try:
        assert await _until(lambda: job.status is srv.JobStatus.RUNNING and job.pid)
        assert await _until(lambda: "own-stderr" in Path(job.log_file).read_text())
        srv._mark_job_device_fault_failed("934", "device recovery kill: chip 3 left the PCIe bus")
        os.killpg(job.pid, 9)
        assert await _until(lambda: _runner_done(job))
    finally:
        await _stop(runner)
    assert seen["status"] is srv.JobStatus.KILLED, "never FAILED from the signal exit"
    # The error keeps the job's own output tail; recovery's cause is its last line, not that tail.
    last = seen["error"].splitlines()[-1]
    assert last.startswith(srv.RECOVERY_KILL_MARKER) and "chip 3 left the PCIe bus" in last
    assert "own-stderr" not in last
    killed_line = next(ln for ln in seen["log"].splitlines() if ln.startswith(srv.RECOVERY_KILL_MARKER))
    assert "chip 3 left the PCIe bus" in killed_line and "own-stderr" not in killed_line
    assert job.status is srv.JobStatus.KILLED and "chip 3 left the PCIe bus" in job.error
    assert "934" not in srv.reset_killed_causes, "the cause is read once"


@pytest.mark.asyncio
@pytest.mark.parametrize("exit_cmd", ["exit 1", "true"], ids=["failed", "exit0"])
async def test_a_recycled_id_after_a_fault_branch_recovery_kill_owes_its_reset(runner_env, monkeypatch, exit_cmd):
    """Spec 01 I70 / 03 I69: a recovery-killed job whose log names a device fault takes the fault branch, and that
    branch drops its reset-killed marker and cause too."""
    monkeypatch.setattr(srv, "_aiclk_left_busy", lambda *a, **k: {"0": 1350})
    srv._mark_job_device_fault_failed("951", "device recovery kill: chip 3 left the PCIe bus")
    job, runner = await _start("951", f"echo 'fabric router sync: timeout'; {exit_cmd}")
    job.log_file = str(runner_env["tmp"] / "run_951.log")
    try:
        assert await _until(lambda: _runner_done(job))
    finally:
        await _stop(runner)
    assert job.status is srv.JobStatus.KILLED
    assert "951" not in srv.reset_killed_job_ids and "951" not in srv.reset_killed_causes

    # The id comes round again: a job that dies with the device open owes the reset (I69).
    again, runner = await _start("951", "exit 1")
    again.log_file = str(runner_env["tmp"] / "run_951b.log")
    try:
        assert await _until(lambda: _runner_done(again))
    finally:
        await _stop(runner)
    assert again.status is srv.JobStatus.FAILED, "never KILLED by a recovery that was not its own"
    assert srv.RECOVERY_KILL_MARKER not in (again.error or "")
    assert srv._kill_reset_debt().startswith("job 951"), "not excused from the reset it owes"


@pytest.mark.asyncio
async def test_a_recovery_killed_job_that_exited_0_is_no_clean_job(runner_env, monkeypatch):
    """Spec 01 I70 decision: a recovery kill is not a preemption (user rule for a preempted exit 0: I20 only)."""
    seen = {}

    def route(failed, tail):
        seen["route"] = failed
        return None

    carry = []
    monkeypatch.setattr(srv.health_monitor, "note_job_fabric_route_fault", route)
    monkeypatch.setattr(srv, "_note_hold_carry_job", lambda edge, ok=False: carry.append((edge, ok)))
    srv._mark_job_device_fault_failed("952", "device recovery kill: chip 3 left the PCIe bus")
    job, runner = await _start("952", "true")
    job.log_file = str(runner_env["tmp"] / "run_952.log")
    try:
        assert await _until(lambda: _runner_done(job))
    finally:
        await _stop(runner)
    assert job.status is srv.JobStatus.KILLED and job.exit_code == 0
    assert seen == {"route": True}, "read as failed by the fabric note"
    assert ("end", True) not in carry and ("end", False) in carry, "the carry window stays open"
    assert srv._kill_reset_debt() == "", "recovery's own reset stands; no second one"
    assert "952" not in srv.reset_killed_job_ids and "952" not in srv.reset_killed_causes


def test_the_test_reset_drops_every_kill_marker(clear_job_state):
    """A runner stopped mid-job can leave its markers behind, and job ids recycle (001-999): a
    leftover reset-killed id would excuse a later test's job from the debt it owes."""
    srv.reset_killed_job_ids.add("001")
    srv.request_killed_job_ids.add("001")
    srv._owe_kill_reset("job 001 killed")
    srv._reset_for_testing()
    assert not srv.reset_killed_job_ids and not srv.request_killed_job_ids
    assert srv._kill_reset_debt() == ""


# ---------------------------------------------------------------- spec 01 I66: the client goes away


class _Recorded(set):
    """``_client_gone_kills`` that remembers every task it held."""

    def __init__(self):
        super().__init__()
        self.seen = []

    def add(self, t):
        self.seen.append(t)
        super().add(t)


async def _job_run_then_cancel(params: dict, wait_for):
    """Drive tt_device_job_run over a real MCP session, cancel the call once ``wait_for(job)`` holds,
    then close the session (the disconnect)."""
    from mcp.client import Client

    async with Client(srv.create_mcp_server()) as client:
        call = asyncio.create_task(client.call_tool("tt_device_job_run", {"params": params}))
        assert await _until(lambda: len(srv.jobs) == 1 and wait_for(next(iter(srv.jobs.values()))))
        call.cancel()
        await asyncio.gather(call, return_exceptions=True)
    return next(iter(srv.jobs.values()))


def _params(tmp, command, **extra):
    return {"owner": "tenant", "workspace": str(tmp), "command": command, "timeout_sec": 600, **extra}


@pytest.mark.asyncio
@pytest.mark.parametrize("slow", [False, True], ids=["prompt", "slow-exit"])
async def test_a_disconnect_kills_the_whole_process_group(runner_env, monkeypatch, slow):
    if slow:
        _slow_exit(monkeypatch)
    monkeypatch.setattr(srv, "_client_gone_kills", _Recorded())
    runner = asyncio.create_task(srv.job_runner())
    try:
        members = []

        def running(job):
            if job.status is srv.JobStatus.RUNNING and job.pid and len(_pgid_members(job.pid)) >= 2:
                members.extend(_pgid_members(job.pid))
                return True
            return False

        job = await _job_run_then_cancel(_params(runner_env["tmp"], "sleep 600 | sleep 600"), running)
        assert await _until(lambda: _runner_done(job)), "the job outlived its client"
        assert await _until(lambda: not _pgid_members(job.pid))
        assert await _until(srv._kill_reset_debt), "the runner reaps after the group is gone"
    finally:
        await _stop(runner)
    assert job.status is srv.JobStatus.KILLED
    assert len(members) >= 2 and not any(
        os.path.exists(f"/proc/{p}/stat") and p in _pgid_members(job.pid) for p in members
    )
    assert "job_run_client_gone" in runner_env["events"]
    assert srv._kill_reset_debt().startswith(f"job {job.id}"), "a kill mid-run owes the reset (spec 03 I69)"


@pytest.mark.asyncio
async def test_the_kill_runs_on_its_own_task_outside_the_cancelled_scope(runner_env, monkeypatch):
    rec = _Recorded()
    monkeypatch.setattr(srv, "_client_gone_kills", rec)
    job = await _job_run_then_cancel(_params(runner_env["tmp"], "true"), lambda j: True)
    assert len(rec.seen) == 1, "one kill task, created outside the cancelled handler"
    result = await asyncio.wait_for(rec.seen[0], 60)
    assert result == {"status": "cancelled", "job_id": job.id} and job.status is srv.JobStatus.KILLED
    assert not rec, "the task drops its own reference once done"


@pytest.mark.asyncio
async def test_a_cancel_while_queued_cancels_the_job(runner_env, monkeypatch):
    rec = _Recorded()
    monkeypatch.setattr(srv, "_client_gone_kills", rec)
    job = await _job_run_then_cancel(_params(runner_env["tmp"], "true"), lambda j: True)
    # Generous bounds: on a loaded host the server's handler task can take seconds to unwind the cancel.
    assert await _until(lambda: rec.seen, tries=2400), "the client-gone kill task is recorded"
    await asyncio.wait_for(asyncio.gather(*rec.seen), 60)
    assert await _until(lambda: job.status is not srv.JobStatus.QUEUED, tries=2400)
    assert job.status is srv.JobStatus.KILLED, "a queued job nobody waits for never runs"
    assert srv._kill_reset_debt() == "", "a job that never ran owes no reset"


@pytest.mark.asyncio
@pytest.mark.parametrize("keep", [False, True], ids=["kill", "keep-running"])
async def test_a_cancel_while_the_log_prune_runs_still_kills_the_job(runner_env, monkeypatch, keep):
    """Spec 01 I66: ``_queue_job`` registers the job, then awaits its log pruning thread."""
    rec = _Recorded()
    monkeypatch.setattr(srv, "_client_gone_kills", rec)
    pruning, release = threading.Event(), threading.Event()

    def slow_prune(*a, **k):
        pruning.set()
        release.wait(60)

    monkeypatch.setattr(srv, "prune_job_logs", slow_prune)
    from mcp.client import Client

    try:
        async with Client(srv.create_mcp_server()) as client:
            call = asyncio.create_task(
                client.call_tool(
                    "tt_device_job_run", {"params": _params(runner_env["tmp"], "true", keep_running_on_disconnect=keep)}
                )
            )
            assert await _until(pruning.is_set, tries=2400), "the prune thread started"
            assert len(srv.jobs) == 1, "the job is registered before the prune"
            call.cancel()
            await asyncio.gather(call, return_exceptions=True)
    finally:
        release.set()
    job = next(iter(srv.jobs.values()))
    if keep:
        assert await _until(lambda: "job_run_client_gone" in runner_env["events"], tries=2400)
        assert not rec.seen and job.status is srv.JobStatus.QUEUED, "kept: no kill"
        return
    assert await _until(lambda: rec.seen, tries=2400), "a kill task was started for the job"
    assert len(rec.seen) == 1
    assert await asyncio.wait_for(rec.seen[0], 60) == {"status": "cancelled", "job_id": job.id}
    assert job.status is srv.JobStatus.KILLED, "the job left QUEUED"
    assert "job_run_client_gone" in runner_env["events"]


class _Statuses(srv.Job):
    """A Job that records every status it is given."""

    def __setattr__(self, name, value):
        if name == "status":
            self.__dict__.setdefault("statuses", []).append(value)
        super().__setattr__(name, value)


@pytest.mark.asyncio
async def test_a_kill_queued_on_the_lock_ahead_of_the_runner_wins(runner_env, monkeypatch):
    """Another coroutine holds the lock across an await; a kill queues on it, then the runner does."""
    tmp = runner_env["tmp"]
    at_door, go = asyncio.Event(), asyncio.Event()
    real_hold = srv._wait_out_dispatch_hold

    async def _pause_the_first_job(job, job_log_file):
        if job.id == "941":
            at_door.set()
            await go.wait()
            return False
        return await real_hold(job, job_log_file)

    monkeypatch.setattr(srv, "_wait_out_dispatch_hold", _pause_the_first_job)
    common = {"owner": srv.submitting_owner(), "workspace": "/tmp", "queued_at": "t", "timeout_sec": 600}
    first = _Statuses(id="941", command=f"touch {tmp / 'first-ran'}", **common)
    second = srv.Job(id="942", command=f"touch {tmp / 'second-ran'}", **common)
    for job in (first, second):
        srv.jobs[job.id] = job
        await srv.get_job_queue().put(job.id)
    runner = asyncio.create_task(srv.job_runner())
    lock = srv.get_lock()
    try:
        assert await _until(at_door.is_set)
        await lock.acquire()  # the other coroutine, mid-await
        try:
            kill = asyncio.create_task(
                srv.create_mcp_server().call_tool(
                    "tt_device_job_kill", {"params": {"job_id": "941", "owner": first.owner}}
                )
            )
            assert await _until(lambda: len(lock._waiters or ()) == 1), "the kill waits on the lock"
            go.set()
            assert await _until(lambda: len(lock._waiters or ()) == 2), "the runner waits behind it"
        finally:
            lock.release()
        reply = await asyncio.wait_for(kill, 60)
        assert await _until(lambda: _runner_done(second)), "the queue moves on to the next job"
    finally:
        await _stop(runner)
    assert "cancelled" in str(reply)
    assert srv.JobStatus.RUNNING not in first.statuses, "a cancelled job was marked RUNNING"
    assert first.status is srv.JobStatus.KILLED and first.started_at is None and first.pid is None
    assert not (tmp / "first-ran").exists(), "a cancelled job's process was started"
    assert second.status is srv.JobStatus.COMPLETED and (tmp / "second-ran").exists()
    assert srv._kill_reset_debt() == "", "a job that never ran owes no reset"


@pytest.mark.asyncio
async def test_keep_running_on_disconnect_leaves_the_job_running(runner_env, monkeypatch):
    rec = _Recorded()
    monkeypatch.setattr(srv, "_client_gone_kills", rec)
    job = await _job_run_then_cancel(
        _params(runner_env["tmp"], "true", keep_running_on_disconnect=True), lambda j: True
    )
    # The server logs the event in its own handler task, which can still be unwinding the cancel when
    # the client side returns; on a loaded host wait for it with a generous bound.
    assert await _until(lambda: "job_run_client_gone" in runner_env["events"], tries=2400)
    assert rec.seen == [] and job.status is srv.JobStatus.QUEUED, "the opt-out keeps the job"


# ---------------------------------------------------------------- spec 03 I69: every broker kill


@pytest.mark.asyncio
async def test_a_hung_job_owes_the_reset(runner_env, monkeypatch):
    monkeypatch.setattr(srv, "HUNG_SILENCE_SEC", 1)
    monkeypatch.setattr(srv, "HUNG_POLL_SEC", 0.05)
    job, runner = await _start("934", "echo working; sleep 600")
    try:
        assert await _until(lambda: _runner_done(job))
        assert await _until(srv._kill_reset_debt)
    finally:
        await _stop(runner)
    assert job.status is srv.JobStatus.HUNG
    assert srv._kill_reset_debt().startswith("job 934"), "the hung reaper's kill owes the reset too"


def _recording_ladder(monkeypatch, graces):
    """_terminate_job stand-in: records the SIGINT window it was given, then ends the group
    through the real ladder with a short window so the test does not wait it out."""

    async def _ladder(job_id, pid, grace_sec=srv.GRACEFUL_KILL_GRACE_SEC):
        graces.append(grace_sec)
        return await srv._terminate_process_group(pid, grace_sec=0.2)

    monkeypatch.setattr(srv, "_terminate_job", _ladder)


@pytest.mark.asyncio
async def test_a_hung_reap_gives_sigint_the_short_window(runner_env, monkeypatch):
    """01 I10: a job silent for HUNG_SILENCE_SEC does not unwind on SIGINT (on a galaxy box both silence reaps ran the
    full 60 s and ended at SIGTERM), and it owes the reset either way."""
    monkeypatch.setattr(srv, "HUNG_SILENCE_SEC", 1)
    monkeypatch.setattr(srv, "HUNG_POLL_SEC", 0.05)
    graces = []
    _recording_ladder(monkeypatch, graces)
    job, runner = await _start("936", "echo working; sleep 600")
    try:
        assert await _until(lambda: _runner_done(job))
        assert await _until(srv._kill_reset_debt)
    finally:
        await _stop(runner)
    assert job.status is srv.JobStatus.HUNG
    assert graces == [srv.HUNG_SIGINT_GRACE_SEC], f"hung reap SIGINT window {graces}, want the short one"
    assert srv._kill_reset_debt().startswith("job 936"), "the short window must not drop the I69 reset"


@pytest.mark.asyncio
async def test_a_runner_timeout_keeps_the_full_sigint_window(runner_env, monkeypatch):
    """Only the silence reap is shortened: a job stopped at its time limit may be mid-run and
    unwinding, so it keeps GRACEFUL_KILL_GRACE_SEC."""
    monkeypatch.setattr(srv, "HUNG_SILENCE_SEC", 0)
    graces = []
    _recording_ladder(monkeypatch, graces)
    job, runner = await _start("937", "sleep 600", timeout_sec=1)
    try:
        assert await _until(lambda: _runner_done(job))
    finally:
        await _stop(runner)
    assert job.status is srv.JobStatus.TIMEOUT
    assert graces == [srv.GRACEFUL_KILL_GRACE_SEC]


def test_the_hung_sigint_window_is_short_and_the_rest_of_the_ladder_unchanged():
    assert constants.HUNG_SIGINT_GRACE_SEC == 10
    assert constants.HUNG_SIGINT_GRACE_SEC < constants.GRACEFUL_KILL_GRACE_SEC
    assert constants.GRACEFUL_KILL_GRACE_SEC == 60, "non-hung kills keep the full SIGINT window"
    assert constants.SIGTERM_GRACE_SEC == 15
    assert constants.PREEMPT_GRACE_SEC == 60, "preemption's contention grace is not this change"


@pytest.mark.asyncio
async def test_a_runner_timeout_owes_the_reset(runner_env):
    job, runner = await _start("935", "sleep 600", timeout_sec=1)
    try:
        assert await _until(lambda: _runner_done(job))
        assert await _until(srv._kill_reset_debt)
    finally:
        await _stop(runner)
    assert job.status is srv.JobStatus.TIMEOUT
    assert srv._kill_reset_debt().startswith("job 935")


@pytest.mark.asyncio
async def test_a_failed_job_that_left_the_clock_busy_owes_the_reset(runner_env, monkeypatch):
    """A child killed from outside the broker: the job's shell exits a plain 1, but its chips still
    read the busy AI clock, so it died with the device open and the gate resets first."""
    monkeypatch.setattr(srv, "_aiclk_left_busy", lambda *a, **k: {"0": 1350, "1": 1350})
    job, runner = await _start("936", "exit 1")
    try:
        assert await _until(lambda: _runner_done(job))
    finally:
        await _stop(runner)
    assert job.status is srv.JobStatus.FAILED and job.exit_code == 1
    debt = srv._kill_reset_debt()
    assert debt.startswith("job 936 failed with 2 chip(s) left at the busy AI clock (max 1350 MHz)")
    assert "kill_reset_owed" in runner_env["events"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "output, want",
    [
        (
            "TT_THROW: Device 0: Timeout (10000 ms) waiting for physical cores to finish",
            "job 940 failed: runtime could not initialize the device ('waiting for physical cores to finish')",
        ),
        (
            "Device 0 init: failed to initialize FW! Try resetting the board.",
            "job 940 failed: runtime could not initialize the device ('failed to initialize fw')",
        ),
        (
            "Timeout detected (metal_context.cpp:100): device timeout, potential hang detected, the device is unrecoverable",
            "job 940 failed: runtime reported the device unrecoverable",
        ),
        ("AssertionError: expected 3, got 4", "job 940 failed (exit 1)"),
    ],
    ids=["cores-timeout", "fw-init", "unrecoverable-marker", "plain-exit-1"],
)
async def test_a_job_that_could_not_initialize_the_device_owes_the_reset(runner_env, monkeypatch, output, want):
    """A job that exits 1 because the runtime could not bring the device up (or said it is unrecoverable) owes one
    reset and the full check (03 I69); a plain exit 1 owes the plain-exit debt (03 I116), which the clean-exit
    shortcut (03 I36) still settles."""
    monkeypatch.setattr(srv, "_aiclk_left_busy", lambda *a, **k: {})
    job, runner = await _start("940", f"echo '{output}'; exit 1", log_file=str(runner_env["tmp"] / "940.log"))
    try:
        assert await _until(lambda: _runner_done(job))
    finally:
        await _stop(runner)
    assert job.status is srv.JobStatus.FAILED and job.exit_code == 1
    assert srv._kill_reset_debt() == want
    assert srv._kill_reset_plain == (want == "job 940 failed (exit 1)")
    assert "kill_reset_owed" in runner_env["events"]


def _record_post_job_gate(monkeypatch) -> list[dict]:
    """Replace the post-job gate with a recorder of how the runner called it."""
    calls: list[dict] = []

    async def gate(job_log_file, **kw):
        calls.append(kw)

    monkeypatch.setattr(srv, "_verify_device_after_job", gate)
    return calls


async def _run_job(job_id: str, command: str, tmp, gate_calls: list):
    job, runner = await _start(
        job_id, command, log_file=str(tmp / f"{job_id}.log"), queued_at=srv.datetime.now().isoformat()
    )
    try:
        assert await _until(lambda: _runner_done(job) and gate_calls)
    finally:
        await _stop(runner)
    return job


@pytest.mark.asyncio
@pytest.mark.parametrize("marker", srv._JOB_LOG_FATAL_MARKERS, ids=["fw-init", "unrecoverable"])
async def test_an_exit_0_job_whose_log_shows_a_fatal_device_marker_owes_the_reset(runner_env, monkeypatch, marker):
    """A job that exits 0 but whose log tail holds a fatal device marker takes the failed-job path: the non-plain
    reset debt with the reason `job log: <marker>`, and the gate told it failed (never the exit-0 path)."""
    monkeypatch.setattr(srv, "_aiclk_left_busy", lambda *a, **k: {})
    calls = _record_post_job_gate(monkeypatch)
    carry = []
    monkeypatch.setattr(srv, "_note_hold_carry_job", lambda edge, **kw: carry.append((edge, kw)))
    job = await _run_job("941", f"echo 'warn: {marker.upper()}!'; exit 0", runner_env["tmp"], calls)
    assert job.status is srv.JobStatus.COMPLETED and job.exit_code == 0
    assert srv._kill_reset_debt() == f"job 941 completed: job log: {marker}"
    assert not srv._kill_reset_plain
    assert "kill_reset_owed" in runner_env["events"]
    assert len(calls) == 1 and calls[0]["job_failed"] is True
    # The release before this job was not proven right by it (spec 04 I82).
    assert ("end", {"ok": True}) not in carry


def _log_header(command: str) -> str:
    """The header the submit path writes before a job's output: the command line sits above its end marker."""
    return f"JOB ID: 1\nCOMMAND:     {command}\n{'=' * 70}\n\n[Waiting to start...]\n\n"


def test_a_marker_only_in_the_log_header_does_not_count(tmp_path):
    """The command line sits in the header; only output after it is the job's own."""
    marker = srv._JOB_LOG_FATAL_MARKERS[0]
    log = tmp_path / "job.log"
    log.write_text(_log_header(f"grep '{marker}' old.log") + "all done\n")
    assert srv._scan_job_log_for_fatal_marker(log) is None
    log.write_text(log.read_text() + f"{marker}\n")
    assert srv._scan_job_log_for_fatal_marker(log) == f"job log: {marker}"


@pytest.mark.asyncio
async def test_an_exit_0_job_with_a_clean_log_keeps_the_quick_gate(runner_env, monkeypatch):
    monkeypatch.setattr(srv, "_aiclk_left_busy", lambda *a, **k: {})
    calls = _record_post_job_gate(monkeypatch)
    job = await _run_job(
        "942", "echo 'warn: retrying the read'; echo 'all 12 tests passed'; exit 0", runner_env["tmp"], calls
    )
    assert job.status is srv.JobStatus.COMPLETED and job.exit_code == 0
    assert srv._kill_reset_debt() == ""
    assert "kill_reset_owed" not in runner_env["events"]
    assert len(calls) == 1 and calls[0]["job_failed"] is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "command, preemptable, status, failed",
    [
        ("exit 3", False, "FAILED", True),
        ("true", False, "COMPLETED", False),
        ("kill -9 $$", False, "FAILED", False),
        ("exit 75", True, "HANDED_BACK", False),
    ],
    ids=["clean-failure", "exit-0", "signal-death", "handed-back"],
)
async def test_the_runner_tells_the_core_read_a_job_failed_only_for_a_clean_failure(
    runner_env, monkeypatch, command, preemptable, status, failed
):
    """The core read's `failed` comes from the runner's own clean-exit code: a clean nonzero exit is a failed job,
    an exit 0 or a signal death is not, and a contended exit-75 hand-back is the job yielding, never a failure
    (03 I123)."""
    monkeypatch.setattr(srv, "_aiclk_left_busy", lambda *a, **k: {})
    monkeypatch.setattr(srv, "_preempt_contended", lambda limit_end, job: True)  # a waiter is there
    calls = _record_post_job_gate(monkeypatch)
    job, runner = await _start(
        "946", command, log_file=str(runner_env["tmp"] / "946.log"), queued_at=srv.datetime.now().isoformat()
    )
    job.preemptable = preemptable
    try:
        assert await _until(lambda: _runner_done(job) and calls)
    finally:
        await _stop(runner)
    assert job.status is getattr(srv.JobStatus, status), job.status.value
    assert len(calls) == 1 and calls[0]["core_job"].failed is failed


@pytest.mark.asyncio
async def test_a_fatal_marker_outside_the_log_tail_does_not_count(runner_env, monkeypatch):
    """The marker sits in output older than the 64 KB tail window the scan reads."""
    monkeypatch.setattr(srv, "_aiclk_left_busy", lambda *a, **k: {})
    calls = _record_post_job_gate(monkeypatch)
    marker = srv._JOB_LOG_FATAL_MARKERS[0]
    job = await _run_job(
        "943",
        f"echo '{marker}'; yes 'padding line of ordinary output' | head -n 4000; exit 0",
        runner_env["tmp"],
        calls,
    )
    assert job.status is srv.JobStatus.COMPLETED and job.exit_code == 0
    assert srv._kill_reset_debt() == ""
    assert len(calls) == 1 and calls[0]["job_failed"] is False


@pytest.mark.asyncio
async def test_a_nonzero_job_with_the_exit_0_marker_keeps_its_own_path(runner_env, monkeypatch):
    """A job that exits 1 keeps the runtime-init debt text it always had, not the `job log:` one."""
    monkeypatch.setattr(srv, "_aiclk_left_busy", lambda *a, **k: {})
    calls = _record_post_job_gate(monkeypatch)
    job = await _run_job("944", "echo 'failed to initialize FW'; exit 1", runner_env["tmp"], calls)
    assert job.status is srv.JobStatus.FAILED and job.exit_code == 1
    assert (
        srv._kill_reset_debt() == "job 944 failed: runtime could not initialize the device ('failed to initialize fw')"
    )
    assert len(calls) == 1 and calls[0]["job_failed"] is True


@pytest.mark.parametrize("signature", srv._RUNTIME_INIT_FAULT_SIGNATURES + srv._DEVICE_FAULT_SIGNATURES)
def test_a_signature_only_in_the_log_header_matches_no_scan(tmp_path, signature):
    """A command that greps for a fault text echoes it into the header; the output scans read only what follows."""
    log = tmp_path / "job.log"
    log.write_text(_log_header(f"grep '{signature}' old.log") + "no match\n")
    assert srv._scan_output_for_runtime_init_fault(log) is None
    assert srv._scan_output_for_device_fault(log) is None
    log.write_text(log.read_text() + f"{signature}\n")
    assert srv._scan_output_for_runtime_init_fault(log) or srv._scan_output_for_device_fault(log)


@pytest.mark.asyncio
async def test_a_failed_job_whose_command_only_names_the_fw_init_text_keeps_the_plain_path(runner_env, monkeypatch):
    """Exit 1 with clean output and a command that mentions the text: the plain failed-job debt, not the runtime-init one."""
    monkeypatch.setattr(srv, "_aiclk_left_busy", lambda *a, **k: {})
    calls = _record_post_job_gate(monkeypatch)
    command = "grep -q 'failed to initialize FW' /dev/null"
    log = runner_env["tmp"] / "945.log"
    log.write_text(_log_header(command))
    job = await _run_job("945", command, runner_env["tmp"], calls)
    assert job.status is srv.JobStatus.FAILED and job.exit_code == 1
    assert "could not initialize" not in srv._kill_reset_debt()
    assert srv._kill_reset_plain


@pytest.mark.asyncio
async def test_no_fw_init_debt_for_a_job_our_own_reset_killed(runner_env, monkeypatch):
    """Our reset killed it mid-init: the death is ours, so it owes no second reset."""
    monkeypatch.setattr(srv, "_aiclk_left_busy", lambda *a, **k: {})
    srv.reset_killed_job_ids.add("941")
    job, runner = await _start(
        "941", "echo 'failed to initialize FW'; exit 1", log_file=str(runner_env["tmp"] / "941.log")
    )
    try:
        assert await _until(lambda: _runner_done(job))
    finally:
        await _stop(runner)
    assert srv._kill_reset_debt() == ""


@pytest.mark.asyncio
@pytest.mark.parametrize("at_end", [{}, {"0": 1350}], ids=["idle-at-job-end", "busy-at-job-end"])
async def test_the_runner_hands_the_job_end_clock_and_the_gates_fabric_pass_to_the_record(
    runner_env, monkeypatch, at_end
):
    """03 B-post-job clock check: the runner's own read at the job's end, before the gate, decides who the busy clock
    after the gate is blamed on. Idle then, and the gate's fabric pass killed by dead-chip isolation: the pass."""
    m = srv.health_monitor
    monkeypatch.setattr(m, "last_fabric_ok", None)
    clocks = {"now": dict(at_end) or {"0": 800}}
    monkeypatch.setattr(srv, "chip_snapshot", lambda: {i: {"tt_aiclk": v} for i, v in clocks["now"].items()})

    async def _gate(*a, **k):
        # The gate's fabric pass opened the mesh (busy clock) and was killed mid-run.
        clocks["now"] = {"0": 1350, "1": 1350}
        m._note_fabric_verdict(None, f"{monitor_mod.FABRIC_KILLED_BY_ISOLATION} (70s, exit -9): chip 1; no verdict")

    monkeypatch.setattr(srv, "_verify_device_after_job", _gate)
    fields = []
    monkeypatch.setattr(srv, "health_event", lambda name, *a, **k: fields.append((name, k)))
    job, runner = await _start("939", "exit 1")
    try:
        assert await _until(lambda: _runner_done(job))
        # The runner is done before the post-job gate records the event: wait for the record.
        assert await _until(lambda: any(n == "aiclk_busy_after_job" for n, _ in fields))
    finally:
        await _stop(runner)
    noted = [(k["at_job_end"], k["cause"], k["gate_fabric"]) for n, k in fields if n == "aiclk_busy_after_job"]
    want = ("busy", "job", "killed") if at_end else ("idle", "gate_fabric_check", "killed")
    assert noted == [want]


OFF_BUS = 0xFFFFFFFF


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "clocks, want_debt",
    [
        ({"0": OFF_BUS, "1": 800}, "job 938 failed (exit 1)"),
        ({"0": 6000, "1": 800}, "job 938 failed (exit 1)"),
        ({"0": OFF_BUS, "1": 1350}, "job 938 failed with 1 chip(s) left at the busy AI clock (max 1350 MHz)"),
    ],
    ids=["off-bus-chip", "implausible-clock", "off-bus-beside-a-busy-chip"],
)
async def test_an_off_bus_clock_read_is_not_a_busy_clock(runner_env, monkeypatch, clocks, want_debt):
    """An off-bus chip reads 0xFFFFFFFF for its AI clock. That is not a chip left open: it owes no busy-clock debt and
    no aiclk_busy_after_job record (the job's own nonzero exit still owes the plain one, 03 I116)."""
    monkeypatch.setattr(srv, "chip_snapshot", lambda: {i: {"tt_aiclk": v} for i, v in clocks.items()})
    job, runner = await _start("938", "exit 1")
    try:
        assert await _until(lambda: _runner_done(job))
        if "busy" in want_debt:
            assert await _until(lambda: "aiclk_busy_after_job" in runner_env["events"])
        else:
            assert await _until(lambda: "kill_reset_owed" in runner_env["events"])
    finally:
        await _stop(runner)
    assert job.status is srv.JobStatus.FAILED and job.exit_code == 1
    assert srv._kill_reset_debt() == want_debt
    assert "kill_reset_owed" in runner_env["events"]
    assert ("aiclk_busy_after_job" in runner_env["events"]) == ("busy" in want_debt)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "command, busy, reset_killed, want_debt",
    [
        ("exit 1", {}, False, "job 937 failed (exit 1)"),
        ("true", {"0": 1350}, False, ""),
        ("exit 1", {"0": 1350}, True, ""),
    ],
    ids=["failed-idle-clock", "exit0-busy-clock", "our-reset-killed-it"],
)
async def test_no_clock_debt_for_a_closed_device_an_exit0_or_our_own_kill(
    runner_env, monkeypatch, command, busy, reset_killed, want_debt
):
    """An idle clock means the job closed the device (only the plain-exit debt of 03 I116 stands); an exit-0 job is
    never read and owes no reset; a death our own reset caused owes no second reset."""
    reads = []
    monkeypatch.setattr(srv, "_aiclk_left_busy", lambda *a, **k: reads.append(1) or dict(busy))
    if reset_killed:
        srv.reset_killed_job_ids.add("937")
    job, runner = await _start("937", command)
    try:
        assert await _until(lambda: _runner_done(job))
    finally:
        await _stop(runner)
    assert srv._kill_reset_debt() == want_debt
    if command == "true":
        assert reads == [], "an exit-0 job's clock is never read"


def _readopted_job(job_id, served_sec, timeout_sec):
    started = (srv.datetime.now() - srv.timedelta(seconds=served_sec)).isoformat()
    job = srv.Job(
        id=job_id,
        owner="o",
        workspace="/w",
        command="c",
        queued_at="",
        status=srv.JobStatus.RUNNING,
        started_at=started,
    )
    job.timeout_sec = timeout_sec
    srv.jobs[job_id] = job
    return job


@pytest.mark.asyncio
async def test_a_readopted_job_past_its_timeout_owes_the_reset(monkeypatch, tmp_path, clear_job_state):
    monkeypatch.setenv("TT_DEVICE_MCP_JOB_EXIT_DIR", str(tmp_path))
    monkeypatch.setattr(srv, "_SCOPE_POLL_SEC", 0.01)
    active = {"v": True}
    monkeypatch.setattr(srv, "_scope_active", lambda scope: active["v"])

    async def fake_terminate(scope, grace_sec=0):
        active["v"] = False
        return False

    monkeypatch.setattr(srv, "_terminate_scope", fake_terminate)
    _readopted_job("940", 2400, 1500)
    await asyncio.wait_for(srv._monitor_readopted_scope("940", "ttdev-job-940.scope"), timeout=5)
    assert srv.jobs["940"].status is srv.JobStatus.TIMEOUT
    assert srv._kill_reset_debt().startswith("re-adopted job 940"), "a re-adopted timeout owes the reset"


@pytest.mark.asyncio
async def test_a_requested_kill_of_a_readopted_job_owes_the_reset_and_leaves_no_id(
    monkeypatch, tmp_path, clear_job_state
):
    monkeypatch.setenv("TT_DEVICE_MCP_JOB_EXIT_DIR", str(tmp_path))
    monkeypatch.setattr(srv, "_SCOPE_POLL_SEC", 0.01)
    monkeypatch.setattr(srv, "_scope_active", lambda scope: False)
    job = _readopted_job("941", 10, 1500)
    job.status = srv.JobStatus.KILLED  # what _kill_job stamps before it stops the scope
    srv.request_killed_job_ids.add("941")
    await asyncio.wait_for(srv._monitor_readopted_scope("941", "ttdev-job-941.scope"), timeout=5)
    assert srv._kill_reset_debt().startswith("re-adopted job 941")
    assert "941" not in srv.request_killed_job_ids, "the id leaked past the job's end"


@pytest.mark.asyncio
async def test_the_runner_pays_an_owed_debt_before_a_queued_job(runner_env, monkeypatch):
    calls = []

    async def gate(job_log_file, job_failed=False, **k):
        calls.append((job_failed, srv.jobs["952"].status))
        srv._clear_kill_reset_debt()

    monkeypatch.setattr(srv, "_verify_device_after_job", gate)
    srv.readopted_scopes["950"] = "ttdev-job-950.scope"
    srv._owe_kill_reset("re-adopted job 950 timeout")
    job, runner = await _start("952", "true")
    try:
        await asyncio.sleep(0.3)
        assert calls == [] and job.status is srv.JobStatus.QUEUED, "nothing runs beside the re-adopted job"
        srv.readopted_scopes.pop("950")
        assert await _until(lambda: _runner_done(job))
    finally:
        await _stop(runner)
    assert calls[0] == (True, srv.JobStatus.QUEUED), "paid by the post-job gate, before the job's door"
    assert job.status is srv.JobStatus.COMPLETED


@pytest.mark.asyncio
async def test_the_door_payment_waits_out_an_external_step(runner_env, monkeypatch):
    """The debt is paid after the external-step wait, just before the pre-job gate: a pre-step gate
    holding the device is never overlapped, and the payment's holder scan is taken after it."""
    calls = []

    async def gate(job_log_file, job_failed=False, **k):
        calls.append(srv.external_step_active)
        srv._clear_kill_reset_debt()

    monkeypatch.setattr(srv, "_verify_device_after_job", gate)
    srv._owe_kill_reset("re-adopted job 954 timeout")
    token = srv._reserve_external_step("pre-step 1.0")
    job, runner = await _start("955", "true")
    try:
        await asyncio.sleep(0.3)
        assert calls == [] and job.status is srv.JobStatus.QUEUED, "paid under a pre-step gate's holder scan"
        srv._release_external_step(token)
        assert await _until(lambda: job.finished_at is not None)
    finally:
        srv._release_external_step(token)
        await _stop(runner)
    assert calls[0] == "", "paid once the external step released"
    assert job.status is srv.JobStatus.COMPLETED


@pytest.mark.asyncio
async def test_a_broker_kill_logs_the_process_tree_it_stopped(runner_env, monkeypatch, caplog):
    log = logging.getLogger("tt-device-mcp-test-kill")
    monkeypatch.setattr(srv, "logger", log)
    job, runner = await _start("953", "sleep 600 | sleep 600", timeout_sec=1)
    with caplog.at_level(logging.INFO, logger=log.name):
        try:
            assert await _until(lambda: _runner_done(job))
        finally:
            await _stop(runner)
    lines = [r.getMessage() for r in caplog.records if "KILLED process tree" in r.getMessage()]
    assert len(lines) == 1, lines
    assert "job_id=953" in lines[0] and "reason=timeout after 1s" in lines[0]
    assert f"pgid {job.pid}" in lines[0] and "ladder ended at SIGINT" in lines[0]


@pytest.mark.asyncio
async def test_a_rest_run_bg_timeout_owes_the_reset(runner_env):
    app = srv.build_asgi_app(srv.create_mcp_server())
    async with httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app), base_url="http://broker") as client:
        res = (
            await client.post(
                "/api/tt_device_job_run_bg", json={"workspace": "/tmp", "command": "sleep 600", "timeout_sec": 1}
            )
        ).json()
    job = srv.jobs[res["job_id"]]
    runner = asyncio.create_task(srv.job_runner())
    try:
        assert await _until(lambda: _runner_done(job))
        assert await _until(srv._kill_reset_debt)
    finally:
        await _stop(runner)
    assert job.status is srv.JobStatus.TIMEOUT
    assert srv._kill_reset_debt().startswith(f"job {job.id}"), "REST run-bg is the same runner: same debt"


def _record_waits(monkeypatch):
    """Every positive wait asked for, on the loop or in a worker thread: a wall-clock bound fails on a loaded host."""
    waits = []
    sleep, thread_sleep = asyncio.sleep, time.sleep

    async def recorded_sleep(delay, *a, **k):
        if delay > 0:
            waits.append(delay)
        return await sleep(delay, *a, **k)

    def recorded_thread_sleep(delay):
        if delay > 0:
            waits.append(delay)
        thread_sleep(delay)

    monkeypatch.setattr(asyncio, "sleep", recorded_sleep)
    monkeypatch.setattr(time, "sleep", recorded_thread_sleep)
    return waits


@pytest.mark.asyncio
async def test_a_reaped_leftover_defers_the_debt_with_no_reset_and_no_wait(killed, monkeypatch):
    leftover = "device held by 1 leftover process(es) of reaped job(s): pid 4242 (job 7)"
    monkeypatch.setattr(srv, "_reaped_leftover_reason", lambda scan=None: leftover)
    waits = _record_waits(monkeypatch)
    await _gate()
    assert waits == [], "the skip adds no wait"
    assert killed["resets"] == [] and killed["fabric"] == [] and killed["eth_reads"] == 0
    assert srv._kill_reset_debt() == "job 7 timeout", "the debt is kept for the gate after the leftover"
    assert srv.fsm.record.dirty, "still dirty: no tenant runs before the verify"
    # A host reboot ends the process, and the debt with it (memory only): the startup gate re-proves
    # the mesh with the full check, fabric included, and pays no kill reset.
    monkeypatch.setattr(srv, "_reaped_leftover_reason", lambda scan=None: "")
    srv._clear_kill_reset_debt()
    await srv._device_health_gate(None, phase="startup", run_fabric=True, force_fabric=True)
    assert killed["resets"] == [] and killed["fabric"] == [0], "the startup full check ran its fabric pass"
    assert "kill_mesh_reset" not in killed["events"]


@pytest.mark.asyncio
async def test_a_debt_inside_a_failed_resets_cooldown_is_skipped_with_no_wait(killed, monkeypatch):
    monkeypatch.setattr(srv.recovery_mechanism, "last_reset_failed", True)
    monkeypatch.setattr(srv.recovery_mechanism, "last_reset_monotonic", srv._kill_reset_owed_at - 1.0)
    assert srv.recovery_mechanism.cooling() and srv._kill_reset_debt()
    waits = _record_waits(monkeypatch)
    await _gate()
    assert waits == [], "the skip adds no wait"
    assert "kill_reset_skipped" in killed["events"] and "kill_mesh_reset" not in killed["events"]
    assert killed["resets"] == [], "no reset inside the cooldown"
    assert killed["fabric"] and killed["fabric"][0] == 0, "the dirty exit's full check ran instead"
    assert srv._kill_reset_debt() == "", "the debt is cleared, not carried"


# ------------------------------------------- spec 03 I69: preemption kills and re-adopted resets


async def _preempt_kill_a_group(argv, job_id):
    proc = await asyncio.create_subprocess_exec(*argv, start_new_session=True)
    try:
        await asyncio.sleep(0.2)  # let the shell set its traps
        await srv._preempt_kill(job_id, proc.pid)
        return await asyncio.wait_for(proc.wait(), timeout=5), proc.pid
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()


@pytest.mark.asyncio
async def test_a_preempt_kill_that_outlives_sigterm_logs_the_process_tree(monkeypatch, caplog, clear_job_state):
    """A preemption kill that has to go to SIGKILL is a kill like any other: one KILLED line naming
    the group and the step, and a warning that the tree outlived SIGTERM."""
    log = logging.getLogger("tt-device-mcp-test-preempt-kill")
    monkeypatch.setattr(srv, "logger", log)
    monkeypatch.setattr(srv, "PREEMPT_KILL_GRACE_SEC", 0.3)
    monkeypatch.setattr(srv, "_scope_active", lambda scope: False)
    with caplog.at_level(logging.INFO, logger=log.name):
        rc, pid = await _preempt_kill_a_group(["sh", "-c", "trap '' TERM; sleep 600"], "960")
    assert rc == -9, "SIGKILL reached the group"
    lines = [r.getMessage() for r in caplog.records if "KILLED process tree" in r.getMessage()]
    assert len(lines) == 1, lines
    assert "job_id=960" in lines[0] and "reason=preempted (a job waited 60s past its time limit)" in lines[0]
    assert f"pgid {pid}" in lines[0] and "ladder ended at SIGKILL (preempt kill)" in lines[0]
    assert any("survived SIGTERM" in r.getMessage() for r in caplog.records)
    assert "960" in srv.preempt_forced_job_ids, "a preemption kill is a broker-side timeout"


@pytest.mark.asyncio
async def test_every_preemption_kill_owes_the_reset(monkeypatch, caplog, clear_job_state):
    """Spec 03 I69: a job that had its minute and did not end itself was killed mid-run."""
    log = logging.getLogger("tt-device-mcp-test-preempt-term")
    monkeypatch.setattr(srv, "logger", log)
    monkeypatch.setattr(srv, "_scope_active", lambda scope: False)
    with caplog.at_level(logging.INFO, logger=log.name):
        rc, _ = await _preempt_kill_a_group(["sleep", "600"], "962")
    assert rc == -signal.SIGTERM
    lines = [r.getMessage() for r in caplog.records if "KILLED process tree" in r.getMessage()]
    assert len(lines) == 1 and "ladder ended at SIGTERM (preempt kill)" in lines[0], lines
    assert "962" in srv.preempt_forced_job_ids


@pytest.mark.asyncio
async def test_a_reset_that_stops_a_readopted_job_logs_the_process_tree(monkeypatch, caplog, clear_job_state):
    log = logging.getLogger("tt-device-mcp-test-readopted-reset")
    monkeypatch.setattr(srv, "logger", log)

    async def reaped(scope, grace_sec=0):
        return True  # outlived SIGINT; `systemctl stop` reaped it

    monkeypatch.setattr(srv, "_terminate_scope", reaped)
    with caplog.at_level(logging.INFO, logger=log.name):
        await srv._stop_readopted_job_for_reset("961", "ttdev-job-961.scope")
    lines = [r.getMessage() for r in caplog.records if "KILLED process tree" in r.getMessage()]
    assert len(lines) == 1, lines
    assert "job_id=961" in lines[0] and "reason=device reset" in lines[0]
    assert "stopped unit ttdev-job-961.scope; ladder ended at systemctl stop (survived SIGINT)" in lines[0]


@pytest.mark.asyncio
async def test_a_preemption_owes_and_pays_the_reset_before_the_next_job(runner_env, monkeypatch):
    """Spec 03 I69: a preemption kill owes one reset, then the full check, paid by the preempted
    job's own post-job gate before the waiting job is dispatched."""
    monkeypatch.setattr(srv, "PREEMPT_POLL_SEC", 0.05)
    monkeypatch.setattr(srv, "PREEMPT_GRACE_SEC", 1)
    monkeypatch.setattr(srv, "PREEMPT_KILL_GRACE_SEC", 0.5)
    monkeypatch.setattr(srv, "HUNG_SILENCE_SEC", 0)
    calls = []

    async def gate(job_log_file, job_failed=False, **k):
        calls.append((job_failed, srv._kill_reset_debt(), srv.jobs["971"].status))
        srv._clear_kill_reset_debt()  # the gate's reset is what settles it

    monkeypatch.setattr(srv, "_verify_device_after_job", gate)
    preempted = srv.Job(
        id="970",
        owner="t",
        workspace="/tmp",
        command="trap '' INT TERM; sleep 30",  # ignores SIGTERM: only the kill's SIGKILL ends it
        queued_at="t",
        timeout_sec=1,
        preemptable=True,
    )
    srv.jobs["970"] = preempted
    await srv.get_job_queue().put("970")
    waiting, runner = await _start("971", "true")
    try:
        assert await _until(lambda: waiting.finished_at is not None, tries=600)
    finally:
        await _stop(runner)
    assert preempted.status is srv.JobStatus.PREEMPTED
    assert calls[0][0] is True and calls[0][1].startswith("job 970 preempted"), calls
    assert calls[0][2] is srv.JobStatus.QUEUED, "paid before the waiting job's door"
    assert "kill_reset_owed" in runner_env["events"]
    assert "970" not in srv.preempt_forced_job_ids, "the id leaked past the job's end"
    assert waiting.status is srv.JobStatus.COMPLETED


@pytest.mark.asyncio
async def test_a_preemption_debt_resets_then_runs_the_full_check_before_release(mesh):  # noqa: F811
    """The gate pays a preemption's debt like a timeout's: one reset, then the full check, fabric included."""
    mesh["eth"] = ADVANCING
    fsm_dirty(srv, "job 8 ended preempted (exit -9)")
    srv._owe_kill_reset("job 8 preempted")
    await _gate()
    assert mesh["resets"] == [["tt-smi", "-glx_reset"]], "one present-mesh reset"
    assert mesh["fabric"] == [1], "the full check after the reset ran the fabric pass"
    assert srv.fsm.state is ServerState.HEALTHY
    assert srv._kill_reset_debt() == ""


@pytest.mark.asyncio
async def test_a_preemption_debt_whose_full_check_fails_stays_held(mesh):  # noqa: F811
    """A killed preemption whose full check after the reset fails (the fabric pass moves no traffic) never releases the
    device to the waiting job: it stays held and goes on to the bounded recovery."""
    mesh["eth"] = ADVANCING
    mesh["reset_heals"] = False
    fsm_dirty(srv, "job 9 ended preempted (exit -9)")
    srv._owe_kill_reset("job 9 preempted")
    await _gate()
    assert mesh["resets"][0] == ["tt-smi", "-glx_reset"], "the debt's reset ran first"
    assert mesh["fabric"] and min(mesh["fabric"]) >= 1, "every fabric pass ran after the reset"
    assert srv.fsm.state is ServerState.RECOVERING, "a failed post-kill full check never releases"
    assert srv._device_unavailable_for_tenant(), "the waiting job must not get a mesh that failed its check"


@pytest.mark.asyncio
async def test_a_preempted_readopted_job_owes_the_reset(monkeypatch, tmp_path, clear_job_state):
    monkeypatch.setenv("TT_DEVICE_MCP_JOB_EXIT_DIR", str(tmp_path))
    monkeypatch.setattr(srv, "_SCOPE_POLL_SEC", 0.01)
    monkeypatch.setattr(srv, "_scope_active", lambda scope: False)
    job = _readopted_job("963", 10, 1500)
    job.preempt_killed_monotonic = 1.0  # the monitor's preemption killed it
    srv.preempt_forced_job_ids.add("963")
    await asyncio.wait_for(srv._monitor_readopted_scope("963", "ttdev-job-963.scope"), timeout=5)
    assert srv.jobs["963"].status is srv.JobStatus.PREEMPTED
    assert srv._kill_reset_debt().startswith("re-adopted job 963")
    assert "963" not in srv.preempt_forced_job_ids, "the id leaked past the job's end"


async def _kill(job) -> str:
    """Ask the broker's kill tool to stop the job; the tool's reply, as text."""
    mcp = srv.create_mcp_server()
    result = await mcp.call_tool("tt_device_job_kill", {"params": {"job_id": job.id, "owner": job.owner}})
    return str(result)


def _record_spool_removals(monkeypatch):
    """The ids whose spool the runner dropped: it does so only at the end of its own cancel or finish branch, so a runner
    stopped (shut down) before that never appears."""
    removed = []
    real = srv.remove_job_spool
    monkeypatch.setattr(srv, "remove_job_spool", lambda job_id: (removed.append(job_id), real(job_id))[1])
    return removed


def _hold_before_spawn(monkeypatch, fail=False):
    """Hold a dequeued job at the last setup step before its spawn lock; returns (reached, release) threading events."""
    reached, release = threading.Event(), threading.Event()
    real = srv.open_job_spool

    def _held_spool(job_id):
        reached.set()
        release.wait(10)
        if fail:
            raise OSError("no space left on device")
        return real(job_id)

    monkeypatch.setattr(srv, "open_job_spool", _held_spool)
    return reached, release


@pytest.mark.asyncio
async def test_a_kill_between_dequeue_and_spawn_cancels_the_job_and_owes_nothing(runner_env, monkeypatch):
    """01 I77: a kill that lands after the job was dequeued but before its process exists is not lost. The job never
    spawns, never runs a byte of its command, ends as cancelled (the queued-cancel path), and owes no reset and no
    device check."""
    checks = []

    async def _record_check(*a, **k):
        checks.append(a)

    monkeypatch.setattr(srv, "_verify_device_after_job", _record_check)
    reached, release = _hold_before_spawn(monkeypatch)
    removed = _record_spool_removals(monkeypatch)
    marker = runner_env["tmp"] / "ran"
    log = runner_env["tmp"] / "job-934.log"
    job, runner = await _start("934", f"touch {marker}", log_file=str(log))
    try:
        assert await _until(reached.is_set)
        assert job.status is srv.JobStatus.RUNNING and job.pid is None, "dequeued, not yet spawned"
        await _kill(job)
        assert job.status is srv.JobStatus.KILLED
        release.set()
        assert await _until(lambda: "934" in removed), "the runner reached the end of its cancel branch"
    finally:
        release.set()
        await _stop(runner)
    assert job.status is srv.JobStatus.KILLED and job.pid is None and job.exit_code is None
    assert job.started_at is None, "a job that never started has no start time"
    assert not marker.exists(), "the command never ran"
    assert runner_env["groups"] == [], "no process was spawned"
    assert "934" not in srv.request_killed_job_ids
    assert srv._kill_reset_debt() == "", "no reset is owed for a job that never ran"
    assert "kill_reset_owed" not in runner_env["events"]
    assert checks == [], "no post-job device check started"
    assert srv.CANCELLED_QUEUED_MARKER in log.read_text(), "the log ends as a cancel, as for a queued job"


@pytest.mark.asyncio
async def test_a_kill_with_nothing_live_while_the_spawn_is_under_way_is_not_recorded(runner_env, monkeypatch):
    """01 I77: a kill that finds no scope and no pid (the spawn is under way) sends no signal. It is refused, and the
    job that then runs and exits 0 is COMPLETED with no reset owed; it is never marked killed."""
    spawning, release = asyncio.Event(), asyncio.Event()
    spawn_now = srv.asyncio.create_subprocess_shell

    async def _held_spawn(*a, **k):
        spawning.set()
        await release.wait()
        return await spawn_now(*a, **k)

    monkeypatch.setattr(srv.asyncio, "create_subprocess_shell", _held_spawn)
    job, runner = await _start("935", "true")
    try:
        await asyncio.wait_for(spawning.wait(), timeout=5)
        reply = await _kill(job)
        assert "no signal was sent" in reply
        assert job.status is srv.JobStatus.RUNNING, "the refused kill changed nothing"
        assert "935" not in srv.request_killed_job_ids
        release.set()
        assert await _until(lambda: _runner_done(job))
    finally:
        release.set()
        await _stop(runner)
    assert job.status is srv.JobStatus.COMPLETED and job.exit_code == 0
    assert srv._kill_reset_debt() == "", "the exit-0 path owes no reset"
    assert "kill_reset_owed" not in runner_env["events"]


@pytest.mark.asyncio
async def test_a_setup_step_failing_after_the_cancel_does_not_turn_it_into_a_failure(runner_env, monkeypatch):
    """01 I77: the kill cancelled the job before its spawn; a setup step then raising leaves it cancelled, with no
    post-job check, not FAILED."""
    checks = []

    async def _record_check(*a, **k):
        checks.append(a)

    monkeypatch.setattr(srv, "_verify_device_after_job", _record_check)
    reached, release = _hold_before_spawn(monkeypatch, fail=True)
    removed = _record_spool_removals(monkeypatch)
    job, runner = await _start("937", "true")
    try:
        assert await _until(reached.is_set)
        await _kill(job)
        release.set()
        assert await _until(lambda: "937" in removed), "the runner reached the end of its cancel branch"
    finally:
        release.set()
        await _stop(runner)
    assert job.status is srv.JobStatus.KILLED
    assert checks == [] and srv._kill_reset_debt() == ""


@pytest.mark.asyncio
async def test_a_kill_of_a_job_whose_scope_is_up_but_whose_pid_is_not_yet_recorded_still_signals_it(
    runner_env, monkeypatch
):
    """01 I77: the refusal is only for a job with no scope and no pid. A scope that is already live is signalled."""
    spawning, release = asyncio.Event(), asyncio.Event()
    spawn_now = srv.asyncio.create_subprocess_shell
    signalled = []

    async def _held_spawn(*a, **k):
        spawning.set()
        await release.wait()
        return await spawn_now(*a, **k)

    async def _record_terminate(job_id, pid, *a, **k):
        signalled.append((job_id, pid))
        return ""

    monkeypatch.setattr(srv.asyncio, "create_subprocess_shell", _held_spawn)
    monkeypatch.setattr(srv, "_scope_active", lambda scope: True)
    monkeypatch.setattr(srv, "_terminate_job", _record_terminate)
    job, runner = await _start("938", "true")
    try:
        await asyncio.wait_for(spawning.wait(), timeout=5)
        assert "no signal was sent" not in await _kill(job)
    finally:
        release.set()
        await _stop(runner)
    assert signalled == [("938", None)]
    assert "938" in srv.request_killed_job_ids


@pytest.mark.asyncio
async def test_a_gone_client_whose_job_is_mid_spawn_has_its_kill_repeated_until_the_job_has_a_process(
    runner_env, monkeypatch
):
    """01 I77: the kill refused while the spawn is under way is asked again for a gone client, so its job is still
    stopped once it has a process, with the kill's reset owed."""
    rec = _Recorded()
    monkeypatch.setattr(srv, "_client_gone_kills", rec)
    monkeypatch.setattr(srv, "CLIENT_GONE_KILL_RETRY_SEC", 0.01)
    spawning, release = asyncio.Event(), asyncio.Event()
    spawn_now = srv.asyncio.create_subprocess_shell

    async def _held_spawn(*a, **k):
        spawning.set()
        await release.wait()
        return await spawn_now(*a, **k)

    monkeypatch.setattr(srv.asyncio, "create_subprocess_shell", _held_spawn)
    runner = asyncio.create_task(srv.job_runner())
    try:
        job = await _job_run_then_cancel(_params(runner_env["tmp"], "sleep 600"), lambda j: spawning.is_set())
        assert await _until(lambda: rec.seen, tries=2400)
        await asyncio.sleep(0.2)
        assert job.status is srv.JobStatus.RUNNING and not rec.seen[0].done(), "refused, and still asking"
        release.set()
        await asyncio.wait_for(rec.seen[0], 60)
        assert await _until(lambda: _runner_done(job), tries=2400)
    finally:
        release.set()
        await _stop(runner)
    assert job.status is srv.JobStatus.KILLED
    assert srv._kill_reset_debt().startswith(f"job {job.id}")


@pytest.mark.asyncio
async def test_a_kill_of_a_live_job_still_signals_it_and_owes_the_reset(runner_env):
    """01 I77 leaves the live kill alone: a job with a pid gets its signal, ends KILLED and owes the one reset."""
    job, runner = await _start("936", "sleep 600")
    try:
        assert await _until(lambda: job.status is srv.JobStatus.RUNNING and job.pid)
        assert not job.spawn_pending, "the spawn flag is cleared once the process exists"
        assert "no signal was sent" not in await _kill(job)
        assert await _until(lambda: _runner_done(job))
    finally:
        await _stop(runner)
    assert job.status is srv.JobStatus.KILLED
    assert srv._kill_reset_debt().startswith("job 936")
    assert "kill_reset_owed" in runner_env["events"]
