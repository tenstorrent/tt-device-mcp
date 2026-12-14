# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""The pre-job clock step lifts a leftover AICLK cap before a job (spec 03 I130).

A stage that capped the clock and did not clear it leaves every later timing wrong. With the host opted in, a job that
is neither yield-at-once nor a verification job starts only after each chip's AICLK max is read: a cap below stock is
lifted back to stock and read back (one retry), and one line goes in the job record. The step is
a read plus the stock-clock message: it never sets a cap, and it is off unless the host sets the switch.
"""

import asyncio
import sys
from pathlib import Path

import pytest

import tt_device_mcp.server as srv
from tests.test_restart_drain import _job, _quiet_runner, _run_until_done
from tt_device_mcp import aiclk_cap


class _Chips:
    """A stand-in for the helper subprocess: chips with an AICLK max, a restore that works or not."""

    def __init__(self, arb: dict, *, restore_works: bool = True, lifts_on_try: int = 1):
        self.arb = dict(arb)
        self.restore_works = restore_works
        self.lifts_on_try = lifts_on_try
        self.calls: list = []

    async def __call__(self, *args):
        self.calls.append(args)
        if args[0] == "restore":
            tries = sum(c[0] == "restore" for c in self.calls)
            if self.restore_works and tries >= self.lifts_on_try:
                self.arb = {i: srv.STOCK_AICLK_MHZ for i in self.arb}
        return dict(self.arb)

    def verbs(self) -> list:
        return [c[0] for c in self.calls]


@pytest.fixture
def opted_in(monkeypatch):
    monkeypatch.setenv("TT_DEVICE_MCP_PREJOB_CLOCK_LIFT", "1")


async def _step(monkeypatch, tmp_path, chips, **kw):
    monkeypatch.setattr(srv, "_aiclk_helper", chips)
    log = tmp_path / "job.log"
    log.write_text("")
    await srv._prejob_clock_lift(log, skip=kw.get("skip", False))
    return log.read_text()


async def test_a_cap_found_is_restored_read_back_and_named_in_one_line(monkeypatch, tmp_path, opted_in):
    chips = _Chips({0: 1200, 1: 1200, 2: 1350})
    text = await _step(monkeypatch, tmp_path, chips)
    assert text.count("\n") == 1, text
    assert "pre-job: AICLK cap 1200 MHz found on 2 chips, restored to stock 1350 MHz" in text
    # One read, one restore (every chip); the restore's own readback is the proof.
    assert chips.calls == [("read",), ("restore",)]
    assert chips.arb == {0: 1350, 1: 1350, 2: 1350}


async def test_a_retry_that_lifts_the_cap_is_still_one_line(monkeypatch, tmp_path, opted_in):
    chips = _Chips({0: 1200}, lifts_on_try=2)
    text = await _step(monkeypatch, tmp_path, chips)
    assert chips.verbs() == ["read", "restore", "restore"]
    assert text.count("\n") == 1 and "found on 1 chip, restored to stock 1350 MHz" in text, text


async def test_no_cap_means_no_restore_and_no_line(monkeypatch, tmp_path, opted_in):
    chips = _Chips({0: 1350, 1: 1350})
    text = await _step(monkeypatch, tmp_path, chips)
    assert text == ""
    assert chips.verbs() == ["read"], "a clean clock got a write"


async def test_a_yield_at_once_job_is_skipped_with_no_read_and_no_write(monkeypatch, tmp_path, opted_in):
    chips = _Chips({0: 1200})
    text = await _step(monkeypatch, tmp_path, chips, skip=True)
    assert text == ""
    assert chips.calls == []


async def test_a_restore_that_fails_twice_starts_the_job_capped_and_the_line_says_so(
    monkeypatch, tmp_path, opted_in
):
    chips = _Chips({0: 1200, 1: 1000}, restore_works=False)
    text = await _step(monkeypatch, tmp_path, chips)
    assert chips.verbs() == ["read", "restore", "restore"], "one restore and one retry, no more"
    assert text.count("\n") == 1, text
    assert "AICLK cap 1000/1200 MHz found on 2 chips, still capped at 1000/1200 MHz on 2" in text
    assert "the job starts capped" in text


async def test_a_restore_that_cannot_be_read_back_is_not_shown_lifted(monkeypatch, tmp_path, opted_in):
    calls = []

    async def helper(*args):
        calls.append(args)
        return {0: 1200} if args[0] == "read" else None

    text = await _step(monkeypatch, tmp_path, helper)
    assert "still capped at 1200 MHz" in text, text
    assert [c[0] for c in calls] == ["read", "restore", "restore"]


async def test_a_clock_that_cannot_be_read_says_so_and_lifts_nothing(monkeypatch, tmp_path, opted_in):
    calls = []

    async def helper(*args):
        calls.append(args)

    text = await _step(monkeypatch, tmp_path, helper)
    assert text.count("\n") == 1 and "AICLK clock state not read" in text, text
    assert calls == [("read",)]


async def test_the_step_is_off_by_default_and_makes_no_chip_call(monkeypatch, tmp_path):
    monkeypatch.delenv("TT_DEVICE_MCP_PREJOB_CLOCK_LIFT", raising=False)
    chips = _Chips({0: 1200})
    text = await _step(monkeypatch, tmp_path, chips)
    assert text == "" and chips.calls == []
    monkeypatch.setenv("TT_DEVICE_MCP_PREJOB_CLOCK_LIFT", "0")
    text = await _step(monkeypatch, tmp_path, chips)
    assert text == "" and chips.calls == []


async def test_a_helper_that_raises_never_stops_the_job(monkeypatch, tmp_path, opted_in):
    async def helper(*args):
        raise RuntimeError("boom")

    text = await _step(monkeypatch, tmp_path, helper)
    assert "AICLK clock step failed (RuntimeError)" in text


async def test_the_helper_subprocess_is_the_brokers_interpreter_and_parses_its_lines(monkeypatch):
    seen = {}

    class _Proc:
        returncode = 0

        async def communicate(self):
            return b"0 0000:01:00.0 arb 1200\n1 0000:02:00.0 arb unread\nreadback 1/2\n", b""

    async def spawn(*argv, **kw):
        seen["argv"] = argv
        return _Proc()

    monkeypatch.setattr(srv.asyncio, "create_subprocess_exec", spawn)
    per = await srv._aiclk_helper("restore")
    assert per == {0: 1200, 1: None}
    assert seen["argv"] == (sys.executable, "-I", "-m", "tt_device_mcp.aiclk_cap", "restore")


async def test_a_helper_that_exits_nonzero_reads_as_not_read(monkeypatch):
    class _Proc:
        returncode = 3

        async def communicate(self):
            return b"0 0000:01:00.0 arb 1200\n", b""

    async def spawn(*argv, **kw):
        return _Proc()

    monkeypatch.setattr(srv.asyncio, "create_subprocess_exec", spawn)
    assert await srv._aiclk_helper("read") is None


async def test_a_clock_read_on_only_some_chips_is_named_not_taken_for_stock(monkeypatch, tmp_path, opted_in):
    chips = _Chips({0: None, 1: 1350})
    text = await _step(monkeypatch, tmp_path, chips)
    assert chips.verbs() == ["read"], "no cap is proven, so nothing is sent"
    assert text.count("\n") == 1 and "clock not read on 1 chip" in text, text


async def test_an_unread_chip_is_named_in_the_line_of_a_cap_that_was_found(monkeypatch, tmp_path, opted_in):
    chips = _Chips({0: 1200, 1: None})
    text = await _step(monkeypatch, tmp_path, chips)
    assert text.count("\n") == 1, text
    assert "found on 1 chip, restored to stock 1350 MHz; clock not read on 1 chip" in text


# --- the runner: the step runs before the hold check; a yield-at-once or verification job is left alone ---------


async def test_a_job_that_starts_capped_gets_the_log_line_before_it_starts(
    monkeypatch, tmp_path, clear_job_state, opted_in
):
    ws = _quiet_runner(monkeypatch, tmp_path)
    monkeypatch.setattr(srv, "_aiclk_helper", _Chips({0: 1200}, restore_works=False))
    job = _job(tmp_path, ws, "973", "exit 3")
    await srv.get_job_queue().put("973")
    await _run_until_done(job)
    assert job.exit_code == 3
    log = Path(job.log_file).read_text()
    assert log.count("pre-job: AICLK cap") == 1 and "the job starts capped" in log, log
    assert log.index("pre-job: AICLK cap") < log.index("[Started at"), "the line comes before the job starts"


async def test_a_hold_taken_during_the_clock_step_keeps_the_job_queued(
    monkeypatch, tmp_path, clear_job_state, opted_in
):
    """The step runs ahead of the dispatch-hold check, so a hold taken while it works still stops the spawn (01 I18)."""
    ws = _quiet_runner(monkeypatch, tmp_path)
    monkeypatch.setattr(srv, "DISPATCH_HOLD_POLL_SEC", 0.02)
    held = []
    monkeypatch.setattr(srv, "_dispatch_hold_holder", lambda: "updater" if held else None)
    chips = _Chips({0: 1200})

    async def helper(*args):
        if not chips.calls:
            held.append(True)  # the auto-updater takes the hold while the step first works
        return await chips(*args)

    monkeypatch.setattr(srv, "_aiclk_helper", helper)
    marker = tmp_path / "ran"
    job = _job(tmp_path, ws, "978", f"touch {marker}")
    await srv.get_job_queue().put("978")
    runner = asyncio.create_task(srv.job_runner())
    try:
        for _ in range(50):
            await asyncio.sleep(0.02)
        assert job.status == srv.JobStatus.QUEUED and not marker.exists(), "the job spawned past the hold"
        assert "[waiting:" in Path(job.log_file).read_text()
        held.clear()
        for _ in range(500):
            if job.finished_at:
                break
            await asyncio.sleep(0.02)
        assert marker.exists(), "the job did not run once the hold ended"
    finally:
        runner.cancel()
        await asyncio.gather(runner, return_exceptions=True)


async def test_a_yield_at_once_job_makes_no_chip_call_in_the_runner(monkeypatch, tmp_path, clear_job_state, opted_in):
    ws = _quiet_runner(monkeypatch, tmp_path)
    chips = _Chips({0: 1200})
    monkeypatch.setattr(srv, "_aiclk_helper", chips)
    job = _job(tmp_path, ws, "975", "exit 3")
    job.yield_at_once = True
    await srv.get_job_queue().put("975")
    await _run_until_done(job)
    assert job.exit_code == 3 and chips.calls == []
    assert "pre-job: AICLK" not in Path(job.log_file).read_text()


# --- the helper module: its only message is the stock-clock one ----------------------------------


class _Dev:
    def __init__(self, umd, i):
        self.umd, self.i = umd, i

    def init_tt_device(self):
        pass

    def arc_msg(self, msg, wait, args, timeout):
        self.umd.msgs.append((self.i, msg, wait, list(args), timeout))
        if args == [0, 1]:
            self.umd.arb[self.i] = 1350
        return [0]

    def get_arc_telemetry_reader(self):
        return self.umd.reader(self.i)


class _FakeUmd:
    class TelemetryTag:
        AICLK_ARB_MAX = "aiclk_arb_max"

    def __init__(self, arb):
        self.arb = dict(arb)
        self.msgs: list = []
        self.TTDevice = type("TTDevice", (), {"create": staticmethod(lambda i: _Dev(self, i))})

    def reader(self, i):
        umd = self

        class _Reader:
            def is_entry_available(self, tag):
                return umd.arb[i] is not None

            def read_entry(self, tag):
                return 0xABCD0000 | umd.arb[i]  # the high half is not the clock

        return _Reader()


def _run_helper(monkeypatch, capsys, umd, *argv):
    monkeypatch.setitem(sys.modules, "tt_umd", umd)
    monkeypatch.setattr(aiclk_cap, "_chip_ids", lambda: {0: "0000:01:00.0", 1: "0000:02:00.0", 2: "0000:03:00.0"})
    monkeypatch.setattr(aiclk_cap, "TELEMETRY_SETTLE_SEC", 0)
    rc = aiclk_cap.main(list(argv))
    return rc, capsys.readouterr().out


def test_the_helper_read_sends_no_message(monkeypatch, capsys):
    umd = _FakeUmd({0: 1200, 1: 1350, 2: None})
    rc, out = _run_helper(monkeypatch, capsys, umd, "read")
    assert rc == 0 and umd.msgs == []
    assert out.splitlines() == ["0 0000:01:00.0 arb 1200", "1 0000:02:00.0 arb 1350", "2 0000:03:00.0 arb unread"]


def test_the_helper_restore_sends_only_the_stock_clock_message_to_every_chip(monkeypatch, capsys):
    umd = _FakeUmd({0: 1200, 1: 1350, 2: 1000})
    rc, out = _run_helper(monkeypatch, capsys, umd, "restore")
    assert rc == 0
    assert umd.msgs == [(i, 0x23, True, [0, 1], 1000) for i in (0, 1, 2)]
    assert out.splitlines()[:3] == ["0 0000:01:00.0 arb 1350", "1 0000:02:00.0 arb 1350", "2 0000:03:00.0 arb 1350"]
    assert out.splitlines()[-1] == "readback 3/3"


def test_the_helper_has_no_way_to_set_a_cap():
    import inspect

    src = inspect.getsource(aiclk_cap)
    assert "[0, 1]" in src and src.count("arc_msg(") == 1
    assert aiclk_cap.main.__code__.co_argcount == 1
    with pytest.raises(SystemExit):
        aiclk_cap.main(["1200"])  # a cap in MHz is not an action


def test_the_helper_without_umd_exits_3_and_prints_no_chip_lines(monkeypatch, capsys):
    monkeypatch.setitem(sys.modules, "tt_umd", None)
    monkeypatch.setattr(aiclk_cap, "_chip_ids", lambda: {0: "0000:01:00.0"})
    assert aiclk_cap.main(["read"]) == 3
    assert capsys.readouterr().out == ""


async def test_a_job_killed_during_the_clock_step_never_spawns(monkeypatch, tmp_path, clear_job_state, opted_in):
    ws = _quiet_runner(monkeypatch, tmp_path)
    marker = tmp_path / "spawned"
    job = _job(tmp_path, ws, "976", f"touch {marker}")
    calls = []

    async def helper(*args):
        calls.append(args)
        job.status = srv.JobStatus.KILLED  # a kill that lands while the step runs
        return {0: 1350}

    monkeypatch.setattr(srv, "_aiclk_helper", helper)
    await srv.get_job_queue().put("976")
    runner = asyncio.create_task(srv.job_runner())
    try:
        for _ in range(100):
            if calls:
                break
            await asyncio.sleep(0.02)
        await asyncio.sleep(0.3)
    finally:
        runner.cancel()
        await asyncio.gather(runner, return_exceptions=True)
    assert calls and job.status == srv.JobStatus.KILLED and not marker.exists(), "a killed job was started"


async def test_a_verification_job_makes_no_chip_call_in_the_runner(monkeypatch, tmp_path, clear_job_state, opted_in):
    ws = _quiet_runner(monkeypatch, tmp_path)
    chips = _Chips({0: 1200})
    monkeypatch.setattr(srv, "_aiclk_helper", chips)
    job = _job(tmp_path, ws, "979", "exit 3")
    job.verification = "fabric"
    await srv.get_job_queue().put("979")
    await _run_until_done(job)
    assert job.exit_code == 3 and chips.calls == []
    assert "pre-job: AICLK" not in Path(job.log_file).read_text()
