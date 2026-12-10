# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""A broker that restarts itself to apply an update on a running host skips the startup fabric check
when the record on disk shows nothing touched the chips since the last full pass (spec 03 I127).
Every other start, and every doubt, runs the full check.
"""

import contextlib
import json

import pytest

from tt_device_mcp import server as srv
from tt_device_mcp.health import post_reset, start_skip
from tt_device_mcp.health.monitors.heartbeat import Verdict
from tt_device_mcp.health.post_reset import FabricDebt

BOOT = 1_000_000.0
STAMP = 1_050_000.0
START = STAMP + 4.0
PASS_AT = 1_040_000.0
NOW = START
PID = 4242


def _gate_pass(at=PASS_AT, **extra):
    row = {
        "ts": at,
        "kind": "gate",
        "phase": "startup",
        "healthy": True,
        "unverified": "",
        "dirty": False,
        "fabric": {
            "result": "pass",
            "missing_vs_cabling": 0,
            "extra_vs_cabling": 0,
            "links_short": False,
            "age_s": 0.0,
        },
    }
    row.update(extra)
    return row


def _rows(*after, passed=True):
    base = [{"ts": PASS_AT - 60, "kind": "broker_start", "pid": 1}]
    if passed:
        base.append(_gate_pass())
    return base + [dict(r, ts=r.get("ts", PASS_AT + 100 + i)) for i, r in enumerate(after)]


def _decide(rows, **kw):
    args = dict(
        now=NOW,
        boot_wall=BOOT,
        start_wall=START,
        pid=PID,
        stamp=STAMP,
        same_boot=True,
        expected=32,
        present=32,
    )
    args.update(kw)
    return start_skip.decide(rows, **args)


def test_skip_on_a_clean_update_restart():
    clean_job = [
        {"kind": "device_op_begin"},
        {"kind": "device_op_end"},
        {"kind": "pcie_aer_delta", "chips": []},
        {"kind": "update_job_end_hold_start", "job_id": "j", "pending": 1},
        {"kind": "update_job_end_hold_end"},
        {"kind": "gate", "phase": "post-job", "healthy": True, "unverified": "", "fabric": {"result": "none"}},
        {"kind": "post_job_pre_pass_reset", "ran": False, "job_exit": 0},
        {"kind": "broker_start", "pid": PID},
    ]
    d = _decide(_rows(*clean_job))
    assert d.skip, d.reason
    assert d.passed_at == PASS_AT and d.age_s == NOW - PASS_AT
    assert "skipped" in d.line() and "events since: none" in d.line()


def test_a_non_update_start_skips_nothing():
    # crash, hand restart or unit restart: the updater's mark is absent, old, or already spent.
    assert not _decide(_rows(), stamp=None).skip
    assert not _decide(_rows(), stamp=STAMP - 3600).skip  # a hand restart an hour after the apply
    assert not _decide(_rows(), stamp=START + 10).skip  # a mark from the future
    spent = _rows({"kind": "broker_start", "pid": 77, "ts": STAMP + 1})  # a crash right after the apply
    assert "already used" in _decide(spent).reason


def test_a_new_boot_runs_the_full_check():
    assert not _decide(_rows(), same_boot=False).skip
    # a pass from before the boot, whatever the saved boot id says
    assert "before this boot" in _decide(_rows(), boot_wall=PASS_AT + 1).reason


def test_a_missing_or_corrupt_record_runs_the_full_check(tmp_path):
    assert "no full check pass" in _decide([]).reason
    assert "no full check pass" in _decide(_rows(passed=False)).reason
    assert "unreadable" in _decide(_rows(), unreadable=1).reason
    path = tmp_path / "events.jsonl"
    path.write_text(json.dumps(_gate_pass()) + "\n{torn")
    rows, bad = start_skip.load_rows([tmp_path / "nope", path])
    assert len(rows) == 1 and bad == 1
    assert start_skip.read_stamp(tmp_path / "missing") is None
    (tmp_path / "stamp").write_text("12x\n")
    assert start_skip.read_stamp(tmp_path / "stamp") is None
    (tmp_path / "stamp").write_text("0123\n")
    assert start_skip.read_stamp(tmp_path / "stamp") == 123.0


def test_a_pass_that_is_not_green_or_too_old_runs_the_full_check():
    short = _gate_pass()
    short["fabric"] = dict(short["fabric"], result="pass", links_short=True)
    assert "no full check pass" in _decide([short]).reason
    failed = _rows({"kind": "gate", "phase": "post-job", "healthy": False, "unverified": "fabric"})
    assert "gate since" in _decide(failed).reason
    failed_check = _rows({"kind": "fabric_check_outcome", "check": "x", "outcome": "fail"})
    assert "fabric_check_outcome since" in _decide(failed_check).reason
    assert "too old" in _decide(_rows(), now=PASS_AT + start_skip.PASS_MAX_AGE_SEC + 1).reason


def test_a_post_job_gate_without_a_fabric_pass_is_no_doubt_but_a_startup_one_is():
    none = {"kind": "gate", "phase": "post-job", "healthy": True, "unverified": "", "fabric": {"result": "none"}}
    assert _decide(_rows(none)).skip
    assert not _decide(_rows(dict(none, phase="startup"))).skip


def test_a_light_check_is_no_full_pass():
    rows = [
        {"ts": PASS_AT, "kind": "fabric_check_context", "check": "a", "light": True},
        {"ts": PASS_AT + 1, "kind": "fabric_check_outcome", "check": "a", "outcome": "pass"},
    ]
    assert "no full check pass" in _decide(rows).reason
    rows[0]["light"] = False
    assert _decide(rows).skip


@pytest.mark.parametrize(
    "row",
    [
        {"kind": "reset_begin"},
        {"kind": "tenant_reset_detected", "chips": ["0"]},
        {"kind": "kill_mesh_reset"},
        {"kind": "auto_power_cycle_request"},
        {"kind": "power_cycle_confirmed"},
        {"kind": "post_reset_verify_chip_lost"},
    ],
)
def test_a_reset_or_power_cycle_since_runs_the_full_check(row):
    assert not _decide(_rows(row)).skip


@pytest.mark.parametrize(
    "row",
    [
        {"kind": "job_killed"},
        {"kind": "post_job_pre_pass_reset", "ran": False, "job_exit": 1},
        {"kind": "post_job_fabric_skipped", "reason": "clean_software_exit", "exit_code": 75},
        {"kind": "post_job_fabric_skipped", "reason": "timeout", "exit_code": 0},
        {"kind": "fabric_check_outcome", "check": "x", "outcome": "killed"},
    ],
)
def test_a_failed_killed_or_timed_out_job_since_runs_the_full_check(row):
    assert not _decide(_rows(row)).skip


@pytest.mark.parametrize(
    "row",
    [
        {"kind": "kill_reset_owed", "why": "job 9 failed (exit 1)"},
        {"kind": "post_job_pre_pass_reset", "ran": True, "job_exit": 0},
        {"kind": "pcie_aer_delta", "chips": [{"chip": 7, "gone": True}]},
        {"kind": "fabric_check_aer", "chips": [7]},
        {"kind": "post_reset_fabric_owed", "reset": "tenant job 9"},
    ],
)
def test_a_post_job_reset_owed_since_runs_the_full_check(row):
    assert not _decide(_rows(row)).skip


@pytest.mark.parametrize("kind", ["device_held", "stuck_hold_escalation", "chip_hung_held", "tray_down_latched"])
def test_a_hold_since_runs_the_full_check(kind):
    assert not _decide(_rows({"kind": kind})).skip


def test_an_unknown_row_is_doubt():
    assert "mystery since" in _decide(_rows({"kind": "mystery"})).reason


def test_a_short_chip_count_runs_the_full_check():
    assert "chip count 31 of 32" in _decide(_rows(), present=31).reason
    assert not _decide(_rows(), expected=0, present=0).skip


# ---- the broker side: the cheap reads, the carried lift, the log row ------------------------------


@pytest.fixture
def broker(monkeypatch):
    calls = []

    @contextlib.asynccontextmanager
    async def op(name):
        yield

    monkeypatch.setattr(srv, "_device_op", op)
    monkeypatch.setattr(srv.health_monitor, "expected", lambda present: 32)
    monkeypatch.setattr(srv, "host_pci_verdict", lambda: (True, "32/32", {}))
    monkeypatch.setattr(srv, "read_heartbeats", lambda: {str(i): 1 for i in range(32)})
    monkeypatch.setattr(srv, "heartbeat_verdict", lambda expected: (Verdict.HEALTHY, "ticking", {}))
    monkeypatch.setattr(srv, "health_event", lambda kind, **kw: calls.append((kind, kw)))
    monkeypatch.setattr(post_reset, "health_event", lambda kind, **kw: calls.append((kind, kw)))
    monkeypatch.setattr(srv, "FABRIC_DEBT", FabricDebt())
    srv.FABRIC_DEBT.owed = "broker start"
    return calls


async def test_the_skip_lifts_through_the_verified_clear_and_journals_the_row(broker, monkeypatch):
    seen = []

    def clear(*, verified=False, why=""):
        seen.append((verified, srv.FABRIC_DEBT.owed, srv.FABRIC_DEBT.pass_monotonic > 0))
        return True

    monkeypatch.setattr(srv, "_clear_device_dirty", clear)
    d = start_skip.Decision(True, "ok", PASS_AT, 10.0)
    assert await srv._release_startup_on_cheap_reads(d) == ""
    assert seen == [(True, "", True)]  # debt settled and the carried pass fresh, for this lift only
    assert srv.FABRIC_DEBT.pass_monotonic == 0.0 and srv.FABRIC_DEBT.owed == ""
    assert [k for k, _ in broker] == ["post_reset_fabric_settled", "startup_check_skipped"]


async def test_a_refused_lift_leaves_the_start_owing_its_pass_and_journals_no_settle(broker, monkeypatch):
    monkeypatch.setattr(srv, "_clear_device_dirty", lambda **k: False)
    why = await srv._release_startup_on_cheap_reads(start_skip.Decision(True, "ok", PASS_AT, 10.0))
    assert "refused" in why
    assert srv.FABRIC_DEBT.owed == "broker start" and srv.FABRIC_DEBT.pass_monotonic == 0.0
    assert broker == []


@pytest.mark.parametrize("state", ["recovering", "down"])
def test_an_episode_the_last_broker_left_open_runs_the_full_check(monkeypatch, tmp_path, state):
    from tt_device_mcp.fsm import FsmRecord, ServerState

    monkeypatch.setattr(srv.fsm, "_record", FsmRecord(state=ServerState(state), why="gate_error", since="x"))
    d = srv._decide_startup_skip()
    assert not d.skip and "not healthy" in d.reason
    monkeypatch.setattr(srv.fsm, "_record", FsmRecord(state=ServerState.HEALTHY, why="", since="x", dirty=True))
    assert not srv._decide_startup_skip().skip


@pytest.mark.parametrize(
    "pci,beat",
    [
        ((False, "link down", {}), (Verdict.HEALTHY, "", {})),
        ((None, "none on the bus", {}), (Verdict.HEALTHY, "", {})),
        ((True, "ok", {}), (Verdict.UNHEALTHY, "ARC frozen on chip 3", {})),
    ],
)
async def test_a_quick_read_not_green_runs_the_full_check(broker, monkeypatch, pci, beat):
    monkeypatch.setattr(srv, "host_pci_verdict", lambda: pci)
    monkeypatch.setattr(srv, "heartbeat_verdict", lambda expected: beat)
    monkeypatch.setattr(srv, "_clear_device_dirty", lambda **k: pytest.fail("lifted"))
    why = await srv._release_startup_on_cheap_reads(start_skip.Decision(True, "ok", PASS_AT, 10.0))
    assert "not green" in why
    assert srv.FABRIC_DEBT.owed == "broker start"  # the full check still owes its pass


async def test_a_short_heartbeat_count_runs_the_full_check(broker, monkeypatch):
    monkeypatch.setattr(srv, "read_heartbeats", lambda: {str(i): 1 for i in range(31)})
    monkeypatch.setattr(srv, "_clear_device_dirty", lambda **k: pytest.fail("lifted"))
    assert "31 of 32" in await srv._release_startup_on_cheap_reads(start_skip.Decision(True, "ok", PASS_AT, 1.0))


async def test_another_reset_owed_keeps_its_debt_and_does_not_lift(broker, monkeypatch):
    srv.FABRIC_DEBT.owed = "operator reset"
    monkeypatch.setattr(srv, "_clear_device_dirty", lambda **k: pytest.fail("lifted"))
    why = await srv._release_startup_on_cheap_reads(start_skip.Decision(True, "ok", PASS_AT, 1.0))
    assert "operator reset" in why and srv.FABRIC_DEBT.owed == "operator reset"
    assert srv.FABRIC_DEBT.pass_monotonic == 0.0


def test_the_carried_pass_never_outlives_the_lift():
    """Every other lift still needs a just-passed full check: after the skip nothing vouches for the next one."""
    debt = FabricDebt()
    debt.owed = "broker start"
    with debt.carried_pass():
        assert debt.pass_monotonic > 0
    assert debt.pass_monotonic == 0.0 and not debt.passed_since_start
    with pytest.raises(RuntimeError):
        with debt.carried_pass():
            raise RuntimeError
    assert debt.pass_monotonic == 0.0


@pytest.fixture
def verify(monkeypatch, broker):
    ran = []

    async def gate(*a, **k):
        ran.append(k.get("phase"))

    @contextlib.asynccontextmanager
    async def quiet(*a, **k):
        yield

    async def hugepages():
        return True

    monkeypatch.setattr(srv, "_device_health_gate", gate)
    monkeypatch.setattr(srv, "_pollers_quiesced_for", quiet)
    monkeypatch.setattr(srv, "_await_startup_hugepages", hugepages)
    monkeypatch.setattr(srv, "readopted_scopes", set())
    monkeypatch.setattr(srv, "_sync_fsm_readopted_jobs", lambda: None)
    monkeypatch.setattr(srv.fsm, "set_startup_check", lambda *a, **k: None)
    monkeypatch.setattr(srv.fabric, "validator_missing", lambda: None)
    return ran


@pytest.mark.parametrize("decision", [None, start_skip.Decision(False, "no update restart mark")])
async def test_every_other_start_runs_the_forced_startup_gate(verify, broker, monkeypatch, decision):
    monkeypatch.setattr(srv, "_startup_skip_decision", decision)
    await srv._verify_fabric_on_start()
    assert verify == ["startup"]
    assert ("startup_check_ran" in [k for k, _ in broker]) == (decision is not None)


async def test_a_skipping_start_runs_no_gate_and_a_refused_skip_runs_it(verify, broker, monkeypatch):
    monkeypatch.setattr(srv, "_startup_skip_decision", start_skip.Decision(True, "ok", PASS_AT, 10.0))
    monkeypatch.setattr(srv, "_clear_device_dirty", lambda **k: True)
    await srv._verify_fabric_on_start()
    assert verify == []
    monkeypatch.setattr(srv, "_clear_device_dirty", lambda **k: False)
    srv.FABRIC_DEBT.owed = "broker start"
    await srv._verify_fabric_on_start()
    assert verify == ["startup"]


async def test_a_job_re_adopted_from_the_previous_broker_runs_the_full_check(verify, broker, monkeypatch):
    monkeypatch.setattr(srv, "_startup_skip_decision", start_skip.Decision(True, "ok", PASS_AT, 10.0))
    monkeypatch.setattr(srv, "readopted_scopes", set())
    monkeypatch.setattr(srv, "_clear_device_dirty", lambda **k: pytest.fail("lifted"))
    monkeypatch.setattr(srv, "sorted", lambda s: ["ttdev-job-1.scope"], raising=False)
    await srv._verify_fabric_on_start()
    assert verify == ["startup"]


# ---- the checks' context log: what a start reads must name a real job and a real reset start -------


@pytest.mark.parametrize("job_id, stamped", [(None, ""), ("j-9", "j-9")])
async def test_a_runner_error_stamps_a_job_end_only_when_a_job_was_dequeued(monkeypatch, job_id, stamped):
    from tt_device_mcp.health.post_reset import LAST_ENDED

    monkeypatch.setattr(LAST_ENDED, "job", "")
    calls = iter([RuntimeError("boom"), None])

    async def loop():
        err = next(calls)
        if err:
            raise err

    async def verify(*a, **k):
        return None

    monkeypatch.setattr(srv, "_job_runner_loop", loop)
    monkeypatch.setattr(srv, "_verify_device_after_job", verify)
    monkeypatch.setattr(srv, "_mark_device_dirty", lambda *a, **k: None)
    monkeypatch.setattr(srv, "runner_job_id", job_id)
    await srv.job_runner()
    assert LAST_ENDED.job == stamped


def test_a_debt_noted_without_the_stamp_leaves_the_reset_start_to_the_funnel(monkeypatch):
    from tt_device_mcp.health.post_reset import LAST_ENDED

    monkeypatch.setattr(LAST_ENDED, "reset_start", 0.0)
    debt = FabricDebt()
    debt.note_reset("tt-smi -r", stamp=False)
    assert debt.owed == "tt-smi -r" and LAST_ENDED.reset_start == 0.0
    debt.note_reset("tt-smi -r")
    assert LAST_ENDED.reset_start > 0.0


@pytest.mark.parametrize("refused, stamped", [("a holder is still open", False), ("", True)])
async def test_the_funnel_stamps_the_reset_start_only_when_the_reset_starts(monkeypatch, refused, stamped):
    from tt_device_mcp.health.post_reset import LAST_ENDED

    mech = srv.recovery_mechanism
    monkeypatch.setattr(LAST_ENDED, "reset_start", 0.0)
    monkeypatch.setattr(srv, "FABRIC_DEBT", FabricDebt())
    monkeypatch.setattr(mech, "reset_fence", None, raising=False)

    async def pollers(active, log):
        return []

    async def restore(*a, **k):
        return None

    async def readers(argv, owner, log):
        return refused

    async def nothing(*a, **k):
        return None

    async def run(argv, log, owner="[broker]health-gate", *a, **k):
        return 0, ""

    monkeypatch.setattr(mech, "_set_device_pollers", pollers)
    monkeypatch.setattr(mech, "restore_pollers", restore)
    monkeypatch.setattr(mech, "clear_readers_before_reset", readers)
    monkeypatch.setattr(mech, "cpld_dump_before_recovery", nothing)
    monkeypatch.setattr(mech, "run_scoped", run)
    await mech.reset_with_quiesce(["tt-smi", "-r"], lambda m: None)
    assert (LAST_ENDED.reset_start > 0.0) is stamped
