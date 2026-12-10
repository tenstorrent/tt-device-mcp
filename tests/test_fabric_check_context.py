# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Every fabric check logs what ran before it and how it ended (03 I126).

Logging only: the fabric runner is stubbed, no process is spawned, and the pass rule is the one every other
fabric test already pins.
"""

import signal

import pytest

from tt_device_mcp.health import monitor as mon
from tt_device_mcp.health.monitor import HealthMonitor
from tt_device_mcp.health.monitors import fabric
from tt_device_mcp.health.post_reset import DEVICE_CLOSE_CLOCK, FABRIC_DEBT, LAST_ENDED, LastEnded

REASON = "chip(s) 15 left the PCIe bus"
_STEP = "fabric-check: step 2026-12-10T08:00:01Z "


def test_the_newest_end_is_the_last_one_and_unknown_figures_are_none():
    le = LastEnded()
    assert le.snapshot()["last"] == "broker start"
    snap = le.snapshot()
    assert snap["job"] is None and snap["since_job_end_s"] is None and snap["since_reset_end_s"] is None
    le.note_job_ended("j1", 32, at=le.broker_start + 10)
    snap = le.snapshot(now=le.broker_start + 25)
    assert (snap["last"], snap["job"], snap["job_chips"], snap["since_job_end_s"]) == ("job", "j1", 32, 15.0)
    le.note_reset_started("reset 3", at=le.broker_start + 30)
    snap = le.snapshot(now=le.broker_start + 40)
    assert snap["last"] == "reset", "a reset with no end stamped still ran after the job, so it counts from its start"
    assert snap["since_reset_end_s"] is None and snap["since_reset_start_s"] == 10.0
    le.note_reset_ended(at=le.broker_start + 38)
    snap = le.snapshot(now=le.broker_start + 40)
    assert (snap["last"], snap["reset"], snap["since_reset_end_s"]) == ("reset", "reset 3", 2.0)


def test_a_funnel_exit_that_started_no_reset_stamps_no_end():
    le = LastEnded()
    le.note_reset_ended(at=5.0)
    assert le.reset_end == 0.0 and le.snapshot()["since_reset_end_s"] is None
    le.note_reset_started("r", at=6.0)
    le.note_reset_ended(at=7.0)
    le.note_reset_ended(at=9.0)
    assert le.reset_end == 7.0, "a second exit with no new start does not move it"


def test_the_debt_marks_a_reset_start_and_the_chip_close_clock_feeds_the_snapshot():
    FABRIC_DEBT.note_reset("tt-smi reset", at=100.0)
    assert LAST_ENDED.reset == "tt-smi reset" and LAST_ENDED.reset_start == 100.0
    FABRIC_DEBT.note_reset("unknown", at=0.0)
    assert LAST_ENDED.reset == "tt-smi reset", "a reset of unknown time is no start"
    DEVICE_CLOSE_CLOCK.last_close = LAST_ENDED.broker_start + 4
    assert LAST_ENDED.snapshot(now=LAST_ENDED.broker_start + 9)["since_close_s"] == 5.0


@pytest.fixture
def events(monkeypatch):
    got = []
    monkeypatch.setattr(mon, "health_event_detached", lambda kind, **f: got.append({"kind": kind, **f}))
    return got


@pytest.fixture
def fab(monkeypatch, health_deps, events):
    m = HealthMonitor(health_deps)
    state = {"rc": 0, "text": "all links ok", "kill": False}

    async def check(argv, env, **kw):
        m.last_fabric_output, m.last_fabric_output_at = state["text"], mon.datetime.now()
        if state["kill"]:
            m.note_fabric_check_killed(REASON)
        return state["rc"], state["text"]

    logged = []

    class _Log:
        def info(self, line):
            logged.append(line)

        warning = error = debug = info

    m._logger = lambda: _Log()
    monkeypatch.setattr(m, "_fabric_check_cmd", lambda: "fabric-wrapper")
    monkeypatch.setattr(m, "_begin_action_row", lambda *a, **k: None)
    monkeypatch.setattr(m, "_write_action_log", lambda *a, **k: None)
    monkeypatch.setattr(fabric, "build_command", lambda descriptor=True: (["run_cluster_validation"], {}))
    monkeypatch.setattr(fabric, "check", check)
    state["log"] = logged
    return m, state


def _kinds(events, kind):
    return [e for e in events if e["kind"] == kind]


@pytest.mark.asyncio
async def test_a_passing_check_logs_its_context_and_its_outcome_under_one_id(fab, events):
    m, state = fab
    LAST_ENDED.note_job_ended("job-7", 32)
    m.check_phase, m._check_expected = "post-job", 32
    ok, _ = await m.verify_fabric_health(60)
    assert ok is True
    (ctx,), (out,) = _kinds(events, "fabric_check_context"), _kinds(events, "fabric_check_outcome")
    assert ctx["check"] == out["check"]
    assert (ctx["phase"], ctx["last"], ctx["job"], ctx["job_chips"], ctx["expected"]) == (
        "post-job",
        "job",
        "job-7",
        32,
        32,
    )
    assert ctx["since_job_end_s"] is not None and ctx["since_reset_end_s"] is None
    assert out["outcome"] == "pass" and out["lost"] == [] and out["seconds"] >= 0
    assert any(
        f"check {ctx['check']} start: phase=post-job" in ln and "job job-7 (32 chips)" in ln for ln in state["log"]
    )
    assert any(f"check {ctx['check']} end: pass" in ln for ln in state["log"])


@pytest.mark.asyncio
async def test_a_failed_check_names_its_stage_and_tray(fab, events):
    m, state = fab
    state["rc"], state["text"] = 1, _STEP + "dispatch stage: dispatch started on tray pci0000:80\nboom"
    ok, _ = await m.verify_fabric_health(60)
    assert ok is False
    (out,) = _kinds(events, "fabric_check_outcome")
    assert (out["outcome"], out["stage"], out["tray"]) == ("fail", "dispatch", "pci0000:80")


@pytest.mark.asyncio
async def test_a_killed_check_names_each_lost_chip_from_the_loss_text(fab, events, monkeypatch):
    m, state = fab
    monkeypatch.setattr(mon.pci, "chip_location", lambda idx: "0000:86:00.0 (pci0000:80)")
    state["rc"], state["kill"] = -signal.SIGKILL, True
    state["text"] = _STEP + "validator stage: run_cluster_validation started on every tray"
    m._fabric_started = mon.time.monotonic() - 16
    ok, _ = await m.verify_fabric_health(60)
    assert ok is None
    (out,) = _kinds(events, "fabric_check_outcome")
    assert out["outcome"] == "killed" and out["stage"] == "validator" and out["tray"] == "pci0000:80"
    assert out["lost"] == [
        {"chip": 15, "bdf": "0000:86:00.0", "root_complex": "pci0000:80", "at_s": out["lost"][0]["at_s"]}
    ]
    assert out["lost"][0]["at_s"] is not None


def test_the_loss_pattern_reads_back_what_the_loss_text_builder_writes(health_deps, monkeypatch):
    m = HealthMonitor(health_deps)
    monkeypatch.setattr(mon.pci, "chip_location", lambda idx: f"0000:8{int(idx) % 10}:00.0 (pci0000:80)")
    m._fabric_started = mon.time.monotonic() - 34
    got = mon._LOSS_WHERE_RE.findall("chip(s) 13,14 left the PCIe bus" + m._dropped_chips_where("chip(s) 13,14"))
    assert [(c[0], c[1], c[2]) for c in got] == [
        ("13", "0000:83:00.0", "pci0000:80"),
        ("14", "0000:84:00.0", "pci0000:80"),
    ]
    assert all(c[3] in ("34", "35") for c in got)


@pytest.mark.asyncio
async def test_a_check_that_raises_still_logs_an_error_outcome(fab, events, monkeypatch):
    m, _ = fab

    async def broken(*a, **k):
        raise RuntimeError("body broke")

    monkeypatch.setattr(m, "_verify_fabric_health_body", broken)
    with pytest.raises(RuntimeError):
        await m.verify_fabric_health(60)
    (ctx,), (out,) = _kinds(events, "fabric_check_context"), _kinds(events, "fabric_check_outcome")
    assert ctx["check"] == out["check"] and out["outcome"] == "error"


@pytest.mark.asyncio
async def test_a_failure_to_log_never_fails_the_check(fab, monkeypatch):
    m, _ = fab

    def boom(*a, **k):
        raise RuntimeError("journal gone")

    monkeypatch.setattr(mon, "health_event_detached", boom)
    ok, _ = await m.verify_fabric_health(60)
    assert ok is True


def test_a_step_names_its_stage_and_tray():
    assert fabric.step_stage_tray(
        "dispatch stage: dispatch ended on tray pci0000:40 (exit 0) at 2026-01-02T03:04:09Z"
    ) == (
        "dispatch",
        "pci0000:40",
    )
    assert fabric.step_stage_tray("validator stage: run_cluster_validation started on every tray at x") == (
        "validator",
        "",
    )
    assert fabric.step_stage_tray("") == ("", "")


def test_the_step_tray_pattern_is_the_pci_root_complex_pattern():
    from tt_device_mcp.health.monitors import pci

    assert pci._ROOT_COMPLEX_RE.pattern in fabric._STEP_TRAY.pattern


@pytest.mark.asyncio
async def test_the_post_reset_verify_and_the_full_gate_name_their_phase(monkeypatch):
    """The phase each check logs is the caller's own, never the observe/verify default."""
    from tests.conftest import patch_recovery
    from tt_device_mcp import server as srv

    seen = {}

    async def verify(expected, log, **kw):
        seen["verify"] = kw.get("phase")
        return True, {"fabric": {"ok": True}}

    patch_recovery(monkeypatch, "_verify_device", verify)
    await srv.galaxy_recovery._verify_device_after_reset(2, lambda m: None)
    assert seen["verify"] == "post-reset"

    async def observe(expected, log, **kw):
        seen["observe"] = kw.get("phase")
        return True, {"fabric": {"ok": True}}

    monkeypatch.setattr(FABRIC_DEBT, "runs_here", lambda expected: True)
    monkeypatch.setattr(srv, "_hugepages_shortfall", lambda: None)
    monkeypatch.setattr(srv.fsm, "observe", observe)
    await srv._full_check_gate(2, lambda m: None)
    assert seen["observe"] == "full-gate"


@pytest.mark.asyncio
async def test_a_runner_error_stamps_the_job_end_but_keeps_an_earlier_stamp_with_its_chips(monkeypatch):
    from tt_device_mcp import server as srv

    calls = []

    async def loop():
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("disk full")

    monkeypatch.setattr(srv, "_job_runner_loop", loop)
    monkeypatch.setattr(srv, "runner_job_id", "j-err")
    await srv.job_runner()
    assert LAST_ENDED.job == "j-err" and LAST_ENDED.job_chips is None
    LAST_ENDED.note_job_ended("j-err", 8)
    monkeypatch.setattr(srv, "runner_job_id", "j-err")
    calls.clear()
    await srv.job_runner()
    assert LAST_ENDED.job_chips == 8, "the normal exit's stamp is not overwritten by the error path"
