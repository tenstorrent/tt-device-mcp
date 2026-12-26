# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""The auto-update applies only at an idle moment (spec 08 I7, I18, I20, I24).

A running job holds an update back: the restart drops its client's socket (a client may kill the job
for it, which owes a kill reset) and holds the queue for the new broker's startup checks. Holding
dispatch over a running job is worse, because the broker counts a live hold as one more waiting job
and preempts a no-time-limit job for it. So a busy lap touches nothing (no hold, no drain, no
preempt, no restart), logs `decision=deferred reason=busy ...` and tries again a minute later, and
no time bound forces an apply. An in-flight DEVICE OP bars the update outright: a tt-smi that
KillMode=control-group SIGTERMs mid-reset is a half-reset mesh and a chassis power cycle.
"""

import json
import os
import re
import subprocess
import time
from pathlib import Path

import pytest

from tests.deploy_helpers import LAP_STAND_INS, _clock, _own_window
from tt_device_mcp.server import UPDATE_LAP_ARGV

# Fork-heavy deploy-script laps: one xdist worker runs them all (conftest: --dist loadgroup).
pytestmark = pytest.mark.xdist_group("forks")

_SCRIPT = Path(__file__).resolve().parent.parent / "deploy" / "tt-device-autoupdate.sh"


def test_the_idle_gate_is_always_on_with_no_setting():
    # spec 08 I24: no setting turns the gate off or bounds it; the old defer knobs are gone.
    text = _SCRIPT.read_text()
    assert text.count('busy_gate "') == 2 and "TTDEV_MAX_DEFER_SEC" not in text
    assert "applying anyway" not in text and "idle gate off" not in text


def test_no_drain_bound_or_preempt_wait_is_left_in_the_updater():
    """Nothing can force an apply on a busy box, so no bound, drain or preempt code is left."""
    text = _SCRIPT.read_text()
    for gone in ("JOB_CAP", "PREEMPT_TAIL", "GATE_CAP", "OP_CAP", "broker_preempt", "wait_job_boundary", "draining"):
        assert gone not in text, gone


def test_an_in_flight_device_op_still_bars_the_update():
    # Unconditional, and before the idle gate: no knob may turn this one off.
    text = _SCRIPT.read_text()
    op_bar = text.index("device op in flight")
    assert "exit 0" in text[op_bar : op_bar + 200]
    assert text.index("ttdev-reset-") < text.index("count_busy\nbusy_gate")


def test_the_dispatch_hold_is_written_only_after_an_idle_count():
    text = _SCRIPT.read_text()
    gate = text[text.index("\ncount_busy\nbusy_gate") : text.index("# The recovery deferral once more")]
    assert gate.index('busy_gate "before the dispatch hold"') < gate.index("hold_write")
    assert gate.count("hold_write") == 1


# --- the gate, run for real ------------------------------------------------------------------------
# Cut from the script between the hold and the "applying" line, under stand-ins for systemd, pgrep,
# the /proc scan and the sleep. `kid` (a file) makes pgrep list a child of the broker; `scopes` is
# what systemd lists as running job scopes; `queued` persists that many queued specs.

_BUSY = ("children=", "holders=", "scopes=", "queued=")


def _gate(
    tmp_path,
    *,
    scopes="",
    queued=0,
    kid=False,
    lap=False,
    stand_ins="",
    lap_stand_ins=True,
    env=None,
    main_pid=4242,
    install=None,
    broker_state="active",
    idle_timeout=None,
    applied=False,
    mark=None,
    root_window=False,
):
    """`lap`: the broker's own update lap is also one of its children. `mark`: (pid, age_sec) writes the broker's job-end hold mark (spec 08 I33) beside the dispatch hold.
    `install`: also run the last look before the restart (spec 08 I24), with this shell text standing in for the
    install between the gate and it; the restart then follows the STATE write. `applied` (with `install`): run on
    through the restart to the `applied` decision the lap logs. `root_window`: keep the script's own rule that the
    window file is root's; else the test's user stands in for root."""
    text = _SCRIPT.read_text()
    start = text.index("# Dispatch hold (spec 08 I18")
    end = text.index('echo "autoupdate: applying', start)
    # The update window and its opt-in setting are defined at the top of the script, before the cut.
    window = text.index("# The serving owner's window")
    gate = text[window : text.index("# The clock: whole seconds", window)] + text[start:end]
    # The validator wait is decided before the cut's end (spec 08 I35) and tested in its own file: here it decides nothing.
    gate = "validator_start() { :; }\nVALIDATOR_STOP=0\n" + gate
    if not root_window:
        gate = _own_window(gate)
    if install is not None:
        look = text.index("# Last look before the restart (spec 08 I24)")
        state_write = text.index('echo "$remote_sha" > "$STATE"', look)
        gate += 'echo "autoupdate: applying"\n' + install + "\n" + text[look:state_write]
        if applied:
            gate += text[state_write : text.index("# One line in the broker's event journal", state_write)]
    if idle_timeout is not None:
        assert gate.count("IDLE_CMD_TIMEOUT=15\n") == 1
        gate = gate.replace("IDLE_CMD_TIMEOUT=15\n", f"IDLE_CMD_TIMEOUT={idle_timeout}\n")
    hold = tmp_path / "run" / "dispatch-hold"
    hold.parent.mkdir()
    if mark is not None:
        (hold.parent / "update-job-end-hold").write_text(f"{mark[0]} {int(time.time()) - mark[1]}\n")
    assert gate.count("HOLD=/run/tt-device-broker/dispatch-hold\n") == 1
    gate = gate.replace("HOLD=/run/tt-device-broker/dispatch-hold\n", f"HOLD={hold}\n")
    # No real /proc holders. nullglob for this one expansion only: an empty stand-in /proc has nothing to scan, as an
    # empty /proc would (not its unmatched pattern). Every other glob in the cut runs as in production.
    assert gate.count("for p in /proc/[0-9]*; do") == 1
    gate = gate.replace(
        "for p in /proc/[0-9]*; do",
        f'shopt -s nullglob; procs=({tmp_path}/proc/[0-9]*); shopt -u nullglob; for p in "${{procs[@]}}"; do',
    )
    trace = tmp_path / "trace"
    logs = tmp_path / "logs"
    (logs / "queued").mkdir(parents=True)
    for i in range(queued):
        (logs / "queued" / f"{i}.json").write_text("{}")
    if kid:
        (tmp_path / "kid").write_text("")
    if lap:
        (tmp_path / "lap").write_text("")
    if scopes:
        (tmp_path / "scope").write_text(scopes)
    root = tmp_path / "root"
    root.mkdir()
    prelude = f"""set -u
SOCK={tmp_path / "broker.sock"}; ROOT={root}; BR=main; remote_sha=abc123; INHIBIT={tmp_path / "device-op.lock"}; STATE={root / "installed.sha"}; READY={root / "update-ready"}
LAST_APPLY={root / "last-apply"}; LAST_APPLY_NRESTARTS={root / "nrestarts"}; RECOVERY_PENDING={root / "rp"}; src_desc=test
installed_sha=old111; PREVIOUS_SHA={root / "previous.sha"}
{_clock(text)}seen() {{ local h; if [ -e "$HOLD" ]; then read -r h < "$HOLD"; echo "$1 held $h" >> {trace}; else echo "$1 free" >> {trace}; fi; }}
sleep() {{ seen "sleep $*"; }}
pgrep() {{
    seen pgrep
    local cmd=""; [[ " $* " == *" -a "* ]] && cmd=1   # real pgrep prints command lines only under -a
    [ -e {tmp_path / "kid"} ] && echo "777${{cmd:+ systemd-run --scope ttdev-job-1}}"
    [ -e {tmp_path / "lap"} ] && echo "778${{cmd:+ {" ".join(UPDATE_LAP_ARGV)}}}"
    return 0
}}
ls() {{ :; }}  # no real /proc holders
curl() {{ cat {tmp_path / "health"} 2>/dev/null; }}  # the broker's /health: whatever the test wrote
recovery_gate() {{ recovery_why=""; return 1; }}  # a healthy broker: spec 08 I23 has its own tests
systemctl() {{
    case "$*" in
        *list-units*ttdev-job-*) [ -e {tmp_path / "scope"} ] && cat {tmp_path / "scope"} ;;
        is-active*) echo {broker_state} ;;
        show*) echo {main_pid} ;;
        restart*) seen restart ;;
    esac
}}
{LAP_STAND_INS if lap_stand_ins else ''}{stand_ins}
"""
    tail = 'echo "autoupdate: applying"\n' if install is None else 'echo "$remote_sha" > "$STATE"\n'
    script = prelude + gate + ("" if applied else tail + "systemctl restart tt-device-broker\n")
    env = {
        "PATH": "/usr/bin:/bin",
        "TTDEV_HOLD_SETTLE_SEC": "7",
        "TTDEV_LOG_DIR": str(logs),
        **(env or {}),
    }
    done = subprocess.run(["bash", "-c", script], capture_output=True, text=True, env=env, timeout=60)
    lines = trace.read_text().splitlines() if trace.exists() else []
    return done, lines, hold


def _log(tmp_path):
    log = tmp_path / "logs" / "autoupdate.log"
    return log.read_text().splitlines() if log.exists() else []


def _deferred(tmp_path, done, trace, hold, *, where="before the dispatch hold", held=False):
    """The lap deferred: no drain, preempt or restart, any hold released, and one `deferred ... busy` decision logged.
    `held`: the lap took the hold first (a test run under it said busy), so its trace shows the hold and the settle."""
    assert done.returncode == 0, done.stderr
    assert "applying" not in done.stdout + done.stderr, done.stderr
    assert not hold.exists() and not list(hold.parent.glob("dispatch-hold*")), "a deferring lap wrote a dispatch hold"
    assert held or not any(" held " in t for t in trace), f"a deferring lap held dispatch: {trace}"
    assert not any(t.startswith("restart") for t in trace), f"a deferring lap restarted the broker: {trace}"
    assert held or not any(t.startswith("sleep") for t in trace), f"a deferring lap waited (drained): {trace}"
    log = _log(tmp_path)
    assert len(log) == 1 and "decision=deferred" in log[0] and " reason=busy (" in log[0], log
    assert where in log[0] and "no drain, preempt or restart, any hold released" in log[0], log[0]
    assert all(k in log[0] for k in _BUSY), log[0]
    assert not (tmp_path / "root" / "installed.sha").exists()


def test_a_running_broker_job_defers_the_lap_with_no_hold(tmp_path):
    done, trace, hold = _gate(tmp_path, kid=True)
    _deferred(tmp_path, done, trace, hold)
    assert "children=1" in done.stderr and "nothing drained or restarted, any hold released" in done.stderr, done.stderr


def test_a_running_job_scope_defers_the_lap_with_no_hold(tmp_path):
    """A re-adopted job is no child of the broker: its ttdev-job scope is what shows it."""
    done, trace, hold = _gate(tmp_path, scopes="ttdev-job-428.scope loaded active running")
    _deferred(tmp_path, done, trace, hold)
    assert "children=0" in done.stderr and "scopes=1" in done.stderr, done.stderr


def test_a_queued_job_defers_the_lap_with_no_hold(tmp_path):
    """A queued spec is about to be a running job: the update waits for the queue to empty too."""
    done, trace, hold = _gate(tmp_path, queued=2)
    _deferred(tmp_path, done, trace, hold)
    assert "queued=2" in done.stderr and "children=0" in done.stderr, done.stderr
    assert len(list((tmp_path / "logs" / "queued").glob("*.json"))) == 2, "the queued specs were touched"


# --- spec 08 I33: queued specs the broker itself holds back for the lap -------------------------------------


def _dead_pid():
    pid = 4_000_000
    while Path(f"/proc/{pid}").exists():
        pid += 1
    return pid


def test_a_busy_deferral_says_the_update_is_ready_and_the_install_clears_it(tmp_path):
    """The broker holds at a job end only for a sha past every gate (spec 08 I33): the busy deferral names it."""
    done, trace, hold = _gate(tmp_path, kid=True)
    assert done.returncode == 0 and "busy" in done.stderr, done.stderr
    assert (tmp_path / "root" / "update-ready").read_text() == "abc123\n"
    clear = tmp_path / "again"
    clear.mkdir()
    ready = clear / "root" / "update-ready"
    done, trace, hold = _gate(clear, install=f"echo abc123 > {ready}", applied=True)
    assert done.returncode == 0 and not ready.exists(), done.stderr  # the install that restarts the broker clears it


def test_queued_specs_under_a_live_job_end_mark_do_not_defer_the_lap(tmp_path):
    """The broker holds its queue for this lap (its mark is live: pid alive, young): the specs are no busy signal."""
    done, trace, hold = _gate(tmp_path, queued=2, mark=(os.getpid(), 5))
    assert done.returncode == 0, done.stderr
    assert "applying" in done.stdout, (done.stdout, done.stderr)
    assert trace[-1].startswith("restart held "), trace
    assert len(list((tmp_path / "logs" / "queued").glob("*.json"))) == 2, "the queued specs were touched"
    assert not any("decision=deferred" in line for line in _log(tmp_path)), _log(tmp_path)


def test_queued_specs_with_a_dead_or_stale_job_end_mark_still_defer(tmp_path):
    for n, mark in enumerate(((_dead_pid(), 5), (os.getpid(), 901), (os.getpid(), -60))):
        box = tmp_path / str(n)
        box.mkdir()
        done, trace, hold = _gate(box, queued=1, mark=mark)
        _deferred(box, done, trace, hold)
        assert "queued=1" in done.stderr and "queued_held" not in done.stderr, (mark, done.stderr)
    junk = tmp_path / "junk"
    junk.mkdir()
    done, trace, hold = _gate(junk, queued=1, mark=("x", 5))  # not a pid
    _deferred(junk, done, trace, hold)


def test_a_running_job_still_defers_under_a_live_job_end_mark(tmp_path):
    """The mark excuses queued specs only: a running job (a child or a scope) still defers the lap."""
    done, trace, hold = _gate(tmp_path, kid=True, queued=1, mark=(os.getpid(), 5))
    _deferred(tmp_path, done, trace, hold)
    assert "children=1" in done.stderr, done.stderr
    scoped = tmp_path / "scoped"
    scoped.mkdir()
    done, trace, hold = _gate(
        scoped, scopes="ttdev-job-428.scope loaded active running", queued=1, mark=(os.getpid(), 5)
    )
    _deferred(scoped, done, trace, hold)
    assert "scopes=1" in done.stderr, done.stderr


def test_the_broker_s_own_update_lap_is_no_running_job_under_a_live_mark(tmp_path):
    """The lap the broker starts at a job end is its child for as long as it runs: with nothing else on the box it
    is not busy, so the lap can install."""
    done, trace, hold = _gate(tmp_path, lap=True, mark=(os.getpid(), 5))
    assert done.returncode == 0 and "applying" in done.stdout, (done.stdout, done.stderr)
    assert not any("decision=deferred" in line for line in _log(tmp_path)), _log(tmp_path)


def test_only_the_lap_is_excused_under_a_live_mark(tmp_path):
    """A job's child or scope beside the lap still defers; the lap itself is not counted."""
    done, trace, hold = _gate(tmp_path, lap=True, kid=True, mark=(os.getpid(), 5))
    _deferred(tmp_path, done, trace, hold)
    assert "children=1" in done.stderr, done.stderr
    scoped = tmp_path / "scoped"
    scoped.mkdir()
    done, trace, hold = _gate(
        scoped, lap=True, scopes="ttdev-job-428.scope loaded active running", mark=(os.getpid(), 5)
    )
    _deferred(scoped, done, trace, hold)
    assert "children=0" in done.stderr and "scopes=1" in done.stderr, done.stderr


def test_the_lap_child_is_counted_without_a_live_mark(tmp_path):
    """A lap child under a dead, stale or missing mark is a child like any other."""
    for n, mark in enumerate(((_dead_pid(), 5), (os.getpid(), 901), (os.getpid(), -60), None)):
        box = tmp_path / str(n)
        box.mkdir()
        done, trace, hold = _gate(box, lap=True, mark=mark)
        _deferred(box, done, trace, hold)
        assert "children=1" in done.stderr, (mark, done.stderr)


def test_the_mark_is_read_again_under_the_lap_s_own_hold(tmp_path):
    """The broker drops its mark and dispatches a queued job between the first count and the recount: the recount
    sees a queued spec with no live mark, and the lap defers instead of restarting over it."""
    mark = tmp_path / "run" / "update-job-end-hold"
    # `sleep` is the settle between the two counts: the broker's mark goes away there.
    drop = f'sleep() {{ seen "sleep $*"; rm -f {mark}; }}\n'
    done, trace, hold = _gate(tmp_path, queued=1, mark=(os.getpid(), 5), stand_ins=drop)
    _deferred(tmp_path, done, trace, hold, where="under the dispatch hold", held=True)
    assert "queued=1" in done.stderr and "queued_held" not in done.stderr, done.stderr


def _stream_holder(tmp_path):
    """The box's stream: a worker's tenant holding the device inside a broker job's scope cgroup, with the broker's
    scope list unreadable (no child, no listed scope). A stream always holds a broker job."""
    proc = tmp_path / "proc" / "4321"
    proc.mkdir(parents=True)
    (proc / "cgroup").write_text("0::/system.slice/ttdev-job-029.scope\n")
    stand_ins = """
ls() { [ "$2" = "%s/fd" ] && echo "lrwx------ 1 u u 64 Oct 21 13:00 3 -> /dev/tenstorrent/0"; return 0; }
stat() { echo 1000; }
""" % proc
    return _gate(tmp_path, stand_ins=stand_ins)


def test_a_stream_holding_the_device_defers_the_lap_with_no_hold(tmp_path):
    """The stream-hold signal the box status shows is read from the broker's own jobs: the stream's job is running, so
    its holder is counted and the lap defers, never draining or ending the worker."""
    done, trace, hold = _stream_holder(tmp_path)
    _deferred(tmp_path, done, trace, hold)
    assert "holders=1" in done.stderr and "children=0" in done.stderr, done.stderr


def test_a_busy_box_is_never_forced_by_the_time_it_has_waited(tmp_path):
    """Every lap defers, however many came before: no bound, setting or old defer knob lets one apply."""
    for lap, env in enumerate(({}, {"TTDEV_MAX_DEFER_SEC": "0"}, {"TTDEV_MAX_DEFER_SEC": "86400"}, {})):
        d = tmp_path / f"lap{lap}"
        d.mkdir()
        done, trace, hold = _gate(d, kid=True, env=env)
        _deferred(d, done, trace, hold)


# --- a preemptable job and the optional idle command (spec 08 I24) -------------------------------
# A serving worker is a preemptable broker job that stays RUNNING while it has no work. The box's own
# idle command (TTDEV_UPDATE_IDLE_CMD) says whether its holder has work in flight; /health's "preempt"
# field says the running job is preemptable. `n` counts the sleeps, so a stand-in can change the box
# between polls: `events` maps a sleep number to shell text run at that sleep.


_JOB_SCOPE = "ttdev-job-j1.scope loaded active running broker job j1"


def _window_file(tmp_path):
    window = tmp_path / "update-window"
    window.write_text("")
    return window


def _preemptable_box(tmp_path, idle_cmd, *, label="PREEMPTABLE 5min", events=None, extra="", window=True, **kw):
    """`window`: the serving owner's update window file exists (TTDEV_UPDATE_WINDOW_FILE is set to it); False leaves
    the setting unset."""
    (tmp_path / "health").write_text('{"preempt": "%s", "preempt_job_id": "j1"}' % label)
    runs = tmp_path / "idle-runs"
    env = {"TTDEV_UPDATE_IDLE_CMD": f"echo x >> {runs}; {idle_cmd}"} if idle_cmd is not None else {}
    if window == "missing":
        env["TTDEV_UPDATE_WINDOW_FILE"] = str(tmp_path / "no-such-window")
    elif window:
        env["TTDEV_UPDATE_WINDOW_FILE"] = str(_window_file(tmp_path))
    cases = "".join(f"        {n}) {text} ;;\n" for n, text in (events or {}).items())
    stand_ins = f"""{extra}n=0
sleep() {{ seen "sleep $*"; n=$((n+1)); case $n in
{cases}        *) : ;; esac; }}
"""
    done, trace, hold = _gate(tmp_path, kid=True, scopes=_JOB_SCOPE, env=env, stand_ins=stand_ins, **kw)
    return done, trace, hold, len(runs.read_text().split()) if runs.exists() else 0


def _job_ends(tmp_path):
    return f"rm -f {tmp_path / 'scope'}"


def _health(tmp_path, label):
    return f"""echo '{{"preempt": "{label}"}}' > {tmp_path / "health"}"""


def test_an_idle_preemptable_job_is_handed_over_by_the_brokers_preempt_and_the_update_applies(tmp_path):
    """The idle command passes before the hold, under it and at each poll until the preempt starts; the job then ends
    and the lap goes on to install and restart, its hold standing."""
    events = {3: _health(tmp_path, "PREEMPTING 50s"), 4: _job_ends(tmp_path) + f"; rm -f {tmp_path / 'kid'}"}
    done, trace, hold, runs = _preemptable_box(tmp_path, "echo 'idle: y'", events=events, install="true", applied=True)
    assert done.returncode == 0, done.stderr
    assert "applying" in done.stdout + done.stderr and any(t.startswith("restart") for t in trace), trace
    assert any(t.startswith("restart held") for t in trace), "the restart came without the dispatch hold"
    assert runs == 3, "the idle command runs before the hold, under it and once before the preempt starts"
    log = _log(tmp_path)
    assert len(log) == 1 and " decision=applied " in log[0] and log[0].endswith("; idle_verdict=idle: y"), log


# --- TTDEV_UPDATE_WINDOW_ONLY (spec 08 I24): install only inside the owner's window ----------------------

_STALE_MARKER = 'echo old > "$READY"\n'


def _only(tmp_path, *, window=True, idle_cmd=None, knob="1", **kw):
    """The setting on (`knob`; None leaves it unset), the window file present or absent, and the optional idle command,
    which logs each run to `idle-runs`. Returns what _gate does, plus how often the idle command ran."""
    env = {"TTDEV_UPDATE_WINDOW_FILE": str(_window_file(tmp_path) if window else tmp_path / "no-such-window")}
    if knob is not None:
        env["TTDEV_UPDATE_WINDOW_ONLY"] = knob
    runs = tmp_path / "idle-runs"
    if idle_cmd is not None:
        env["TTDEV_UPDATE_IDLE_CMD"] = f"echo x >> {runs}; {idle_cmd}"
    done, trace, hold = _gate(tmp_path, env=env, **kw)
    return done, trace, hold, len(runs.read_text().split()) if runs.exists() else 0


def _ready(tmp_path):
    return tmp_path / "root" / "update-ready"


def test_window_only_an_idle_box_outside_the_window_defers_with_no_hold_and_no_marker(tmp_path):
    """Idle is no reason to install outside the window: no hold, and a marker an earlier lap left is removed, so the
    broker has no pending sha to hold a job end for."""
    done, trace, hold, runs = _only(tmp_path, window=False, idle_cmd="true", stand_ins=_STALE_MARKER)
    _deferred(tmp_path, done, trace, hold)
    assert "outside the owner's update window" in _log(tmp_path)[0], _log(tmp_path)
    assert "outside the owner's update window" in done.stderr, done.stderr
    assert not _ready(tmp_path).exists(), "a lap outside the window left update-ready for the broker's job-end hold"
    assert runs == 0, "the idle command ran with the window closed"


def test_window_only_a_job_end_lap_outside_the_window_installs_nothing_and_holds_nothing(tmp_path):
    """The lap the broker starts at a natural job end (spec 01 I74) is a lap like any other: a worker that resubmitted
    at once leaves a queued job, and the window still decides, with no hold and no marker."""
    done, trace, hold, runs = _only(tmp_path, window=False, queued=1, stand_ins=_STALE_MARKER)
    _deferred(tmp_path, done, trace, hold)
    assert "outside the owner's update window" in _log(tmp_path)[0], _log(tmp_path)
    assert not _ready(tmp_path).exists()


def test_window_only_a_running_job_outside_the_window_defers_and_leaves_no_marker(tmp_path):
    done, trace, hold, runs = _only(tmp_path, window=False, kid=True)
    _deferred(tmp_path, done, trace, hold)
    assert "outside the owner's update window" in _log(tmp_path)[0], _log(tmp_path)
    assert not _ready(tmp_path).exists()


def test_window_only_an_idle_box_inside_the_window_applies_under_the_hold(tmp_path):
    done, trace, hold, runs = _only(tmp_path)
    assert done.returncode == 0 and "applying" in done.stdout + done.stderr, done.stderr
    assert trace[1].startswith("sleep 7 held ") and trace[-1].startswith("restart held "), trace


def test_window_only_the_idle_command_is_asked_on_an_idle_box_before_the_hold_and_under_it(tmp_path):
    done, trace, hold, runs = _only(tmp_path, idle_cmd="true")
    assert done.returncode == 0 and "applying" in done.stdout + done.stderr, done.stderr
    assert runs == 2, "the idle command runs before the hold and once more under it"


def test_window_only_an_idle_command_that_says_busy_defers_an_idle_box_but_keeps_the_marker(tmp_path):
    """Inside the window the sha is ready for an idle moment: the marker stays, so the broker's job-end lap retries."""
    done, trace, hold, runs = _only(tmp_path, idle_cmd="exit 1")
    _deferred(tmp_path, done, trace, hold)
    assert "the idle command exited 1" in _log(tmp_path)[0], _log(tmp_path)
    assert _ready(tmp_path).read_text() == "abc123\n"
    assert runs == 1


def test_window_only_a_window_that_closes_under_the_hold_releases_it_and_defers(tmp_path):
    """The owner takes the window back during the settle: the second look releases the hold and defers, no marker."""
    closes = f'sleep() {{ seen "sleep $*"; rm -f {tmp_path / "update-window"}; }}'
    done, trace, hold, runs = _only(tmp_path, idle_cmd="true", stand_ins=closes)
    _deferred(tmp_path, done, trace, hold, where="under the dispatch hold", held=True)
    assert "outside the owner's update window" in _log(tmp_path)[0], _log(tmp_path)
    assert not _ready(tmp_path).exists()
    assert runs == 1, "the idle command was asked under the hold with the window closed"


def test_window_only_an_idle_command_that_turns_busy_under_the_hold_releases_it_and_defers(tmp_path):
    flag = tmp_path / "asked"
    done, trace, hold, runs = _only(tmp_path, idle_cmd=f"[ -e {flag} ] && exit 1; : > {flag}")
    _deferred(tmp_path, done, trace, hold, where="under the dispatch hold", held=True)
    assert "the idle command exited 1" in _log(tmp_path)[0], _log(tmp_path)
    assert runs == 2


def test_window_only_without_a_window_file_installs_nothing(tmp_path):
    """A box set to install only inside a window, with no window file named, has no window: it never installs."""
    done, trace, hold = _gate(tmp_path, env={"TTDEV_UPDATE_WINDOW_ONLY": "1"})
    _deferred(tmp_path, done, trace, hold)
    assert "TTDEV_UPDATE_WINDOW_ONLY=1 needs TTDEV_UPDATE_WINDOW_FILE" in done.stderr, done.stderr


def _aged(window, age):
    then = time.time() - age
    os.utime(window, (then, then))


@pytest.mark.parametrize("bad", ["stale", "future", "not root's", "a directory", "a link"])
def test_window_only_a_file_that_is_not_a_fresh_regular_file_of_root_is_a_closed_window(tmp_path, bad):
    window = _window_file(tmp_path)
    if bad == "stale":
        _aged(window, 3601)
    elif bad == "future":
        _aged(window, -600)
    elif bad == "a directory":
        window.unlink()
        window.mkdir()
    elif bad == "a link":
        window.rename(tmp_path / "real")
        window.symlink_to(tmp_path / "real")
    elif os.getuid() == 0:
        os.chown(window, 65534, 65534)
    env = {"TTDEV_UPDATE_WINDOW_FILE": str(window), "TTDEV_UPDATE_WINDOW_ONLY": "1"}
    done, trace, hold = _gate(tmp_path, env=env, root_window=bad == "not root's")
    _deferred(tmp_path, done, trace, hold)
    assert "outside the owner's update window" in _log(tmp_path)[0], _log(tmp_path)


@pytest.mark.parametrize("age, installs", [(2900, True), (3100, False)])
def test_window_only_an_install_starts_only_with_ten_minutes_of_the_window_left(tmp_path, age, installs):
    window = _window_file(tmp_path)
    _aged(window, age)
    env = {"TTDEV_UPDATE_WINDOW_FILE": str(window), "TTDEV_UPDATE_WINDOW_ONLY": "1"}
    done, trace, hold = _gate(tmp_path, env=env)
    if installs:
        assert done.returncode == 0 and trace[-1].startswith("restart held "), (done.stderr, trace)
    else:
        _deferred(tmp_path, done, trace, hold)


@pytest.mark.parametrize("age, restarts", [(3500, True), (3601, False)])
def test_window_only_the_restart_point_counts_the_full_sixty_minutes(tmp_path, age, restarts):
    window = _window_file(tmp_path)
    env = {"TTDEV_UPDATE_WINDOW_FILE": str(window), "TTDEV_UPDATE_WINDOW_ONLY": "1"}
    done, trace, hold = _gate(tmp_path, env=env, install=f"touch -d '{age} seconds ago' {window}")
    assert done.returncode == 0, done.stderr
    assert any(t.startswith("restart held") for t in trace) == restarts, (done.stderr, trace)


def test_window_only_a_window_that_closes_during_the_handover_stops_the_install(tmp_path):
    """The look right before the install: the job was handed over inside the window, which closed while it ended."""
    window = tmp_path / "update-window"
    events = {
        3: _health(tmp_path, "PREEMPTING 50s"),
        4: _job_ends(tmp_path) + f"; rm -f {tmp_path / 'kid'} {window}",
    }
    done, trace, hold, _ = _preemptable_box(
        tmp_path, "true", events=events, extra="TTDEV_UPDATE_WINDOW_ONLY=1\n", install="echo INSTALLED"
    )
    assert done.returncode == 0 and "INSTALLED" not in done.stdout, (done.stdout, done.stderr)
    assert not any(t.startswith("restart") for t in trace) and not hold.exists(), trace
    assert "right before the install: outside the owner's update window" in _log(tmp_path)[0], _log(tmp_path)


def test_without_window_only_any_existing_file_still_opens_the_window(tmp_path):
    """Boxes without the setting keep the old rule: an old file of any owner lets the idle command decide."""
    events = {3: _health(tmp_path, "PREEMPTING 50s"), 4: _job_ends(tmp_path) + f"; rm -f {tmp_path / 'kid'}"}
    aged = f"touch -d '3 days ago' {tmp_path / 'update-window'}\n"
    done, trace, hold, _ = _preemptable_box(tmp_path, "true", events=events, extra=aged, root_window=True)
    assert done.returncode == 0 and any(t.startswith("restart held") for t in trace), (done.stderr, trace)


def test_both_scripts_read_the_window_file_by_the_same_rule():
    def rule(name):
        text = (_SCRIPT.parent / name).read_text()
        start = text.index("window_file_fresh() {")
        return text[start : text.index("\n}\n", start)]

    assert rule("tt-device-autoupdate.sh") == rule("install-fabric-validator.sh")


@pytest.mark.parametrize("knob", [None, "0", "yes"], ids=["unset", "zero", "not one"])
def test_without_window_only_an_idle_box_installs_with_the_window_closed_as_before(tmp_path, knob):
    done, trace, hold, runs = _only(tmp_path, window=False, knob=knob, idle_cmd="exit 1", stand_ins=_STALE_MARKER)
    assert done.returncode == 0 and "applying" in done.stdout + done.stderr, done.stderr
    assert runs == 0, "the idle command is asked on an idle box only with the setting on"
    assert _ready(tmp_path).read_text() == "old\n", "the setting off must leave update-ready alone"
    assert "ignored" not in done.stderr, done.stderr


def test_the_stale_marker_is_dropped_at_the_top_before_any_gate_that_could_exit_without_touching_it():
    text = _SCRIPT.read_text()
    top = text.index('if outside_window && [ -e "$READY" ]; then rm -f')
    assert top < text.index("device op in flight") < text.index("count_busy\nbusy_gate")


def test_an_idle_command_that_says_busy_defers_and_leaves_no_hold(tmp_path):
    done, trace, hold, runs = _preemptable_box(tmp_path, "exit 1")
    _deferred(tmp_path, done, trace, hold)
    assert "the idle command exited 1" in done.stderr and runs == 1, (done.stderr, runs)


def test_an_idle_command_that_times_out_defers(tmp_path):
    done, trace, hold, runs = _preemptable_box(tmp_path, "echo 'busy: slow'; sleep 30", idle_timeout=1)
    _deferred(tmp_path, done, trace, hold)
    assert (
        "the idle command timed out after 1s" in done.stderr and "timed out after 1s" in _log(tmp_path)[0]
    ), done.stderr


def test_a_preemptable_job_with_no_idle_command_set_defers(tmp_path):
    """Unset is the safe default: a running preemptable job counts as busy."""
    done, trace, hold, _ = _preemptable_box(tmp_path, None)
    _deferred(tmp_path, done, trace, hold)
    assert "no idle command is set" in done.stderr, done.stderr


@pytest.mark.parametrize("window", [False, "missing"], ids=["setting unset", "file absent"])
def test_a_warm_worker_with_no_window_defers_without_asking_the_idle_command(tmp_path, window):
    """The default: a running job is never ended by an update. With the setting unset, or set to a file that is not
    there, a warm worker whose idle command says idle is still busy: no hold, no preempt, and the command is not asked,
    so the update waits for the worker to exit by itself."""
    done, trace, hold, runs = _preemptable_box(tmp_path, "true", window=window)
    _deferred(tmp_path, done, trace, hold)
    assert "a job is running and no update window is open" in done.stderr and runs == 0, (done.stderr, runs)


def test_the_idle_commands_first_output_line_is_logged_with_a_busy_decision(tmp_path):
    """The log says why the holder said busy: its first stdout line, sanitized and capped at 200 characters."""
    done, trace, hold, runs = _preemptable_box(tmp_path, "printf 'busy: stream s1\\033[0m\\nsecond line\\n'; exit 1")
    _deferred(tmp_path, done, trace, hold)
    assert "; idle_verdict=busy: stream s1[0m" in _log(tmp_path)[0], _log(tmp_path)
    assert "second line" not in _log(tmp_path)[0]
    long = tmp_path / "long"
    long.mkdir()
    done, trace, hold, runs = _preemptable_box(long, "printf 'x%.0s' $(seq 300); exit 1")
    _deferred(long, done, trace, hold)
    assert re.search(r"idle_verdict=x{200}$", _log(long)[0]), _log(long)


def test_a_window_that_closes_before_the_preempt_releases_the_hold_with_no_preempt(tmp_path):
    """The owner takes the window back while the lap waits for the preempt: the hold goes at once and the lap defers."""
    window = tmp_path / "update-window"
    done, trace, hold, runs = _preemptable_box(tmp_path, "true", events={2: f"rm -f {window}"})
    _deferred(tmp_path, done, trace, hold, where="while waiting for the handover", held=True)
    assert "the update window closed" in done.stderr, done.stderr
    assert not any(t.startswith("restart") for t in trace), trace


@pytest.mark.parametrize("window", [False, True], ids=["no window", "window open"])
def test_a_non_preemptable_job_defers_without_asking_the_idle_command(tmp_path, window):
    """An open update window never makes a non-preemptable job interruptible."""
    (tmp_path / "health").write_text('{"fsm_state": "healthy"}')
    runs = tmp_path / "idle-runs"
    env = {"TTDEV_UPDATE_IDLE_CMD": f"echo x >> {runs}"}
    if window:
        env["TTDEV_UPDATE_WINDOW_FILE"] = str(_window_file(tmp_path))
    done, trace, hold = _gate(tmp_path, kid=True, env=env)
    _deferred(tmp_path, done, trace, hold)
    assert "a non-preemptable job is running" in done.stderr and not runs.exists(), done.stderr


def test_a_queued_job_beside_an_idle_preemptable_job_defers(tmp_path):
    done, trace, hold, runs = _preemptable_box(tmp_path, "true", queued=1)
    _deferred(tmp_path, done, trace, hold)
    assert "a job is queued" in done.stderr and runs == 0, (done.stderr, runs)


@pytest.mark.parametrize(
    "passes, where",
    [(1, "under the dispatch hold"), (2, "while waiting for the handover")],
)
def test_an_idle_command_turning_busy_before_the_preempt_releases_the_hold_with_no_preempt(tmp_path, passes, where):
    """It passed before the hold; it says busy under the hold, or at a poll before the broker's preempt starts: the hold
    goes at once and the lap defers, so the broker never preempts the job."""
    idle = f"[ $(wc -l < {tmp_path / 'idle-runs'}) -le {passes} ]"
    done, trace, hold, runs = _preemptable_box(tmp_path, idle)
    _deferred(tmp_path, done, trace, hold, where=where, held=True)
    assert "the idle command exited 1" in done.stderr and runs == passes + 1, (done.stderr, runs)
    assert not any(t.startswith("restart") for t in trace), trace


def test_a_preempt_that_never_starts_releases_the_hold_and_defers(tmp_path):
    done, trace, hold, _ = _preemptable_box(tmp_path, "true")
    _deferred(tmp_path, done, trace, hold, where="while waiting for the handover", held=True)
    assert "did not start the preempt in time" in done.stderr, done.stderr


def test_a_preempted_job_that_never_ends_releases_the_hold_and_defers(tmp_path):
    done, trace, hold, _ = _preemptable_box(tmp_path, "true", label="PREEMPTING 10s")
    _deferred(tmp_path, done, trace, hold, where="while waiting for the handover", held=True)
    assert "the preempted job did not end in time" in done.stderr, done.stderr


def test_a_post_job_gate_outlasting_the_job_wait_is_waited_out_and_the_update_applies(tmp_path):
    """After the preempted job ends, the broker's post-job gate runs as broker children for longer than the job wait:
    the lap holds on until they end, then applies."""
    gate_polls = 80
    events = {
        3: _health(tmp_path, "PREEMPTING 50s"),
        4: _job_ends(tmp_path),
        gate_polls: f"rm -f {tmp_path / 'kid'}",
    }
    done, trace, hold, _ = _preemptable_box(tmp_path, "true", events=events)
    assert done.returncode == 0, done.stderr
    assert "applying" in done.stdout + done.stderr and any(t.startswith("restart held") for t in trace), trace
    assert sum(t.startswith("sleep") for t in trace) > gate_polls, "the lap did not wait out the gate"
    assert not _log(tmp_path), "an applying lap logs no deferral"


def test_a_device_op_after_the_job_ended_is_waited_out_before_the_install(tmp_path):
    """The post-job gate holds the device-op lock with a live pid: nothing is installed until it clears."""
    lock = tmp_path / "device-op.lock"
    events = {
        3: _health(tmp_path, "PREEMPTING 50s"),
        4: f"{_job_ends(tmp_path)}; rm -f {tmp_path / 'kid'}; echo \"$$ gate\" > {lock}",
        70: f"rm -f {lock}; echo op-cleared >> {tmp_path / 'trace'}",
    }
    done, trace, hold, _ = _preemptable_box(tmp_path, "true", events=events)
    assert done.returncode == 0, done.stderr
    assert "op-cleared" in trace and any(t.startswith("restart held") for t in trace), trace
    assert trace.index("op-cleared") < next(i for i, t in enumerate(trace) if t.startswith("restart")), trace


def test_a_quiet_gap_after_the_job_shorter_than_the_brokers_pre_gate_reads_is_not_the_gates_end(tmp_path):
    """After the job ends the broker ends leftover processes and reads the PCIe counts and the tenant heartbeats with
    no child and no lock; the gate's lock comes after. Twelve quiet polls (24 s, that span) are no reason to install."""
    lock = tmp_path / "device-op.lock"
    events = {
        3: _health(tmp_path, "PREEMPTING 50s"),
        4: f"{_job_ends(tmp_path)}; rm -f {tmp_path / 'kid'}",
        16: f"echo \"$$ gate\" > {lock}; echo gate-took-lock >> {tmp_path / 'trace'}",
        50: f"rm -f {lock}; echo op-cleared >> {tmp_path / 'trace'}",
    }
    done, trace, hold, _ = _preemptable_box(tmp_path, "true", events=events)
    assert done.returncode == 0, done.stderr
    assert "gate-took-lock" in trace, "the lap went on to the install before the gate took its lock"
    assert (
        trace.index("gate-took-lock")
        < trace.index("op-cleared")
        < next(i for i, t in enumerate(trace) if t.startswith("restart"))
    ), trace
    assert any(t.startswith("restart held") for t in trace), trace
    assert not _log(tmp_path), "an applying lap logs no deferral"


def test_the_hold_is_written_afresh_at_each_poll_of_the_post_job_wait(tmp_path):
    """The broker drops a hold older than DISPATCH_HOLD_MAX_SEC, less than the post-job wait can last."""
    marker = f"echo job-ended >> {tmp_path / 'trace'}"
    events = {
        3: _health(tmp_path, "PREEMPTING 50s"),
        4: f"{_job_ends(tmp_path)}; {marker}",
        30: f"rm -f {tmp_path / 'kid'}",
    }
    extra = 'N=0; au_now() { N=$((N+1)); printf -v "$1" %s $((1000000000 + N)); }\n'
    done, trace, hold, _ = _preemptable_box(tmp_path, "true", events=events, extra=extra)
    assert done.returncode == 0, done.stderr
    waits = trace[trace.index("job-ended") :]
    stamps = {t.split()[-1] for t in waits if t.startswith("sleep 2 held ")}
    assert len(stamps) > 5, f"the hold was not rewritten during the post-job wait: {waits}"
    assert not _log(tmp_path), "an applying lap logs no deferral"


@pytest.mark.parametrize("op", ["children", "lock"])
def test_a_post_job_gate_outliving_the_cap_releases_the_hold_and_defers(tmp_path, op):
    """Each au_now reading is 100 s on: the gate is still running past POST_GATE_SEC from the job's end."""
    lock = tmp_path / "device-op.lock"
    end = _job_ends(tmp_path) + ("" if op == "children" else f"; rm -f {tmp_path / 'kid'}; echo \"$$ gate\" > {lock}")
    events = {3: _health(tmp_path, "PREEMPTING 50s"), 4: end}
    extra = 'N=0; au_now() { N=$((N+1)); printf -v "$1" %s $((1000 + N * 100)); }\n'
    done, trace, hold, _ = _preemptable_box(tmp_path, "true", events=events, extra=extra)
    _deferred(tmp_path, done, trace, hold, where="while waiting for the broker's post-job gate", held=True)
    assert "still running 936s after the job ended" in done.stderr, done.stderr


def test_the_handover_waits_cover_the_brokers_grace_and_the_idle_command_is_bounded():
    from tt_device_mcp.constants import (
        DEVICE_RESET_TIMEOUT_SEC,
        FABRIC_CHECK_TIMEOUT_SEC,
        FULL_CHECK_PER_CHIP_SEC,
        PREEMPT_GRACE_SEC,
        PREEMPT_KILL_GRACE_SEC,
        SURVIVOR_KILL_WAIT_SEC,
        SURVIVOR_TERM_GRACE_SEC,
    )
    from tt_device_mcp.server import JOB_END_HEARTBEAT_READ_SEC, PCIE_SNAPSHOT_TIMEOUT_SEC

    text = _SCRIPT.read_text()
    poll, end, cap = (
        int(re.search(rf"^{k}=(\d+)", text, re.M).group(1)) for k in ("POLL_SEC", "END_POLLS", "POST_GATE_SEC")
    )
    assert poll * end >= PREEMPT_GRACE_SEC + PREEMPT_KILL_GRACE_SEC
    assert cap >= DEVICE_RESET_TIMEOUT_SEC + FABRIC_CHECK_TIMEOUT_SEC + 32 * FULL_CHECK_PER_CHIP_SEC
    quiet = int(re.search(r"^QUIET_POLLS=(\d+)", text, re.M).group(1))
    # What the broker does with no child and no lock before its post-job gate: the quiet window outlasts it.
    pre_gate = SURVIVOR_TERM_GRACE_SEC + SURVIVOR_KILL_WAIT_SEC + PCIE_SNAPSHOT_TIMEOUT_SEC + JOB_END_HEARTBEAT_READ_SEC
    assert quiet * poll > pre_gate
    assert "IDLE_CMD_TIMEOUT=15\n" in text and 'timeout -k 2 "$IDLE_CMD_TIMEOUT" bash -c "$IDLE_CMD"' in text


def test_an_idle_box_takes_the_hold_applies_and_keeps_it_until_the_restart(tmp_path):
    done, trace, hold = _gate(tmp_path)
    assert done.returncode == 0, done.stderr
    assert "applying" in done.stdout, done.stderr
    assert trace[0] == "pgrep free", f"the box was not counted before the hold: {trace}"
    assert trace[1].startswith("sleep 7 held "), f"the settle did not run under the hold: {trace}"
    pid, epoch = trace[1].split()[-2:]
    assert int(pid) > 0 and abs(int(epoch) - time.time()) < 60, trace[1]
    assert trace[2].startswith("pgrep held "), f"the box was not counted again under the hold: {trace}"
    assert trace[-1].startswith("restart held "), trace
    assert not _log(tmp_path), "an apply logs its decision after the restart, not in the gate"


def test_the_hold_appears_whole(tmp_path):
    """The broker removes a hold it cannot parse, so the hold is never seen empty or half-written:
    it is written under another name and renamed into place."""
    done, trace, hold = _gate(tmp_path, stand_ins='mv() { seen "mv $*"; command mv "$@"; }')
    assert done.returncode == 0, done.stderr
    assert trace[1].startswith(f"mv -f {hold}.") and trace[1].endswith(f" {hold} free"), trace
    assert trace[2].startswith("sleep 7 held "), f"the rename did not put the hold in place: {trace}"
    assert not list(hold.parent.glob("dispatch-hold.*")), "the lap left a temporary hold file behind"


def test_a_job_arriving_under_the_hold_releases_it_at_once_with_no_preempt(tmp_path):
    """A dispatch already past the broker's check shows up as a child during the settle: the lap lets go of the hold
    right then (a live hold is one more waiting job, which preempts a no-time-limit job) and defers."""
    arrives = f"sleep() {{ seen \"sleep $*\"; : > {tmp_path / 'kid'}; }}"
    done, trace, hold = _gate(tmp_path, stand_ins=arrives)
    assert done.returncode == 0, done.stderr
    assert trace[1].startswith("sleep 7 held "), trace  # the hold stood for the settle only
    assert [t.split()[0] for t in trace] == ["pgrep", "sleep", "pgrep"], trace
    assert not hold.exists(), "the hold outlived the lap that deferred"
    assert not any(t.startswith("restart") for t in trace), trace
    assert "applying" not in done.stdout + done.stderr
    log = _log(tmp_path)
    assert len(log) == 1 and "decision=deferred" in log[0] and "under the dispatch hold" in log[0], log
    assert "children=1" in done.stderr and "no drain, preempt or restart, any hold released" in log[0], log


def test_the_hold_is_released_inside_the_brokers_preempt_trigger():
    """The broker preempts a no-time-limit job once a hold has stood a while (spec 01 I20): the settle that the hold
    stands for stays far under it."""
    text = _SCRIPT.read_text()
    assert 'sleep "${TTDEV_HOLD_SETTLE_SEC:-2}"' in text
    from tt_device_mcp import constants

    assert 2 < constants.PREEMPT_GRACE_SEC


def test_the_cut_runs_with_the_production_glob_options(tmp_path):
    # A test-only shell option over the real cut hides regressions in its globs (an unguarded queued/*.json loop counts
    # its unmatched pattern as a job under bash's defaults, not under nullglob), so the simulation leaves bash's glob
    # options as production has them. Read before the cut (the prelude's options) and after it (what it leaves behind).
    show = "shopt nullglob failglob dotglob extglob >&2"
    done, _, _ = _gate(tmp_path, stand_ins=show, install=show)
    assert done.returncode == 0, done.stderr
    for opt in ("nullglob", "failglob", "dotglob", "extglob"):
        assert len(re.findall(rf"^{opt}\s+off$", done.stderr, re.M)) == 2, done.stderr


def test_a_stopped_broker_has_no_children_to_count(tmp_path):
    """MainPID 0 is a stopped broker, and `pgrep -P 0` lists init and kthreadd."""
    init_kids = "pgrep() { seen pgrep; echo 1; echo 2; }\n"
    done, trace, hold = _gate(tmp_path, main_pid=0, stand_ins=init_kids)
    assert done.returncode == 0, done.stderr
    assert "applying" in done.stdout and not any(t.startswith("pgrep") for t in trace), trace
    assert trace[-1].startswith("restart held "), trace

    running = tmp_path / "running"
    running.mkdir()
    done, trace, hold = _gate(running, stand_ins=init_kids)
    _deferred(running, done, trace, hold)
    assert "children=2" in done.stderr, done.stderr


def test_a_device_holder_outside_any_broker_job_defers_the_lap_too(tmp_path):
    """A tenant that opened the device on its own is no broker job, but a restart still must not meet it: no bound
    forces the apply over it either."""
    proc = tmp_path / "proc" / "4321"
    proc.mkdir(parents=True)
    (proc / "cgroup").write_text("0::/user.slice/user-1000.slice/session-3.scope\n")
    stand_ins = """
ls() { [ "$2" = "%s/fd" ] && echo "lrwx------ 1 u u 64 Oct 21 13:00 3 -> /dev/tenstorrent/0"; return 0; }
stat() { echo 1000; }
""" % proc
    done, trace, hold = _gate(tmp_path, stand_ins=stand_ins)
    _deferred(tmp_path, done, trace, hold)
    assert "holders=1" in done.stderr, done.stderr


def test_a_deferred_lap_never_writes_to_the_host_journal(tmp_path):
    """The decision log's journal line goes to a stand-in, never the real logger: a suite run
    would otherwise leave fake decision=deferred lines in the running user's journal."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    calls = tmp_path / "logger-calls"
    shim = bin_dir / "logger"
    shim.write_text(f'#!/bin/sh\necho "$*" >> {calls}\n')
    shim.chmod(0o755)
    lap = tmp_path / "lap"
    lap.mkdir()
    done, trace, hold = _gate(lap, kid=True, env={"PATH": f"{bin_dir}:/usr/bin:/bin"})
    _deferred(lap, done, trace, hold)
    assert not calls.exists(), f"the lap called the real logger: {calls.read_text()}"


def test_the_apply_ends_in_a_full_broker_restart():
    """The update's restart is an ordinary stop and start, so the new broker runs its whole startup check (spec 03 I4)
    before its queue opens: no reload, no kill, no knob that skips it."""
    text = _SCRIPT.read_text()
    tail = text[text.index('echo "autoupdate: applying') :]
    assert tail.count("systemctl restart tt-device-broker") == 1
    for shortcut in ("reload", "kill -HUP", "SKIP", "--no-block"):
        assert shortcut not in tail, shortcut


# --- spec 08 I24: the last look before the restart -------------------------------------------------


def _no_restart_at_the_restart_point(tmp_path, done, trace, hold):
    assert done.returncode == 0, done.stderr
    assert "not restarting, not marking current" in done.stderr, done.stderr
    assert not any(t.startswith("restart") for t in trace), f"the broker was restarted over a busy box: {trace}"
    assert not any(t.startswith("sleep") and "held" in t for t in trace[3:]), f"the last look waited: {trace}"
    assert not hold.exists(), "a lap that restarts nothing kept dispatch held"
    assert not (tmp_path / "root" / "installed.sha").exists(), "a restart that did not run was marked current"
    log = _log(tmp_path)
    assert len(log) == 1 and "decision=deferred" in log[0] and "at the restart point" in log[0], log
    assert "no drain, preempt or restart" in log[0], log


def test_a_job_running_at_the_restart_point_gets_no_restart_and_no_wait(tmp_path):
    """The gate saw an idle box, but a job runs by the time the install is done: the lap lets go of the hold and
    leaves installed.sha on the old sha, so the next idle lap applies. It never waits the job out."""
    done, trace, hold = _gate(tmp_path, install=f": > {tmp_path / 'kid'}")
    _no_restart_at_the_restart_point(tmp_path, done, trace, hold)
    assert "children=1" in _log(tmp_path)[0], _log(tmp_path)


def test_a_device_op_at_the_restart_point_gets_no_restart(tmp_path):
    """A device op the last look finds with no job running is never restarted over (I7): no wait, no restart."""
    inhibit = tmp_path / "device-op.lock"
    done, trace, hold = _gate(tmp_path, install=f"echo {os.getpid()} tt_device_reset > {inhibit}")
    _no_restart_at_the_restart_point(tmp_path, done, trace, hold)


def test_a_reset_scope_at_the_restart_point_gets_no_restart(tmp_path):
    scope = """
_sc=$(declare -f systemctl | sed '1d')
eval "systemctl_job() $_sc"
systemctl() { case "$*" in *list-units*ttdev-reset-*) echo "ttdev-reset-7.scope loaded active running" ;; *) systemctl_job "$@" ;; esac; }
"""
    done, trace, hold = _gate(tmp_path, stand_ins=scope, install=":")
    _no_restart_at_the_restart_point(tmp_path, done, trace, hold)


def test_an_idle_box_at_the_restart_point_is_restarted_under_a_fresh_hold(tmp_path):
    done, trace, hold = _gate(tmp_path, install=":")
    assert done.returncode == 0, done.stderr
    assert trace[-1].startswith("restart held "), trace
    assert (tmp_path / "root" / "installed.sha").read_text().strip() == "abc123"
    assert not _log(tmp_path)


def test_window_only_an_idle_command_that_fails_at_the_restart_point_gets_no_restart(tmp_path):
    """The worker comes back during the install: the idle command passed before the hold and under it, then fails at
    the last look, so the hold is released, nothing restarts and installed.sha stays old."""
    runs = tmp_path / "idle-runs"
    done, trace, hold, count = _only(tmp_path, idle_cmd=f'[ "$(wc -l < {runs})" -lt 3 ]', install=":")
    _no_restart_at_the_restart_point(tmp_path, done, trace, hold)
    assert "the idle command exited 1 at the restart point" in _log(tmp_path)[0], _log(tmp_path)
    assert count == 3, "the idle command is asked before the hold, under it and at the last look"


def test_window_only_a_window_taken_back_during_the_install_gets_no_restart(tmp_path):
    done, trace, hold, _ = _only(tmp_path, idle_cmd="true", install=f"rm -f {tmp_path / 'update-window'}")
    _no_restart_at_the_restart_point(tmp_path, done, trace, hold)
    assert "outside the owner's update window at the restart point" in _log(tmp_path)[0], _log(tmp_path)
    assert not _ready(tmp_path).exists()


@pytest.mark.parametrize("knob", [None, "0"], ids=["unset", "zero"])
def test_without_window_only_the_restart_point_ignores_the_window_and_the_idle_command(tmp_path, knob):
    done, trace, hold, runs = _only(tmp_path, window=False, knob=knob, idle_cmd="exit 1", install=":")
    assert done.returncode == 0, done.stderr
    assert trace[-1].startswith("restart held "), trace
    assert runs == 0 and not _log(tmp_path)


def test_nothing_slow_runs_between_the_last_busy_look_and_the_restart():
    text = _SCRIPT.read_text()
    last = text.index("Last look before the restart")
    assert text.index('chmod -R a+rX "$VENV"') < last
    tail = text[last : text.index("systemctl restart tt-device-broker")]
    assert "chmod" not in tail


def test_the_obsolete_pending_defer_marker_is_removed_once():
    assert 'rm -f "$ROOT/pending.defer"' in _SCRIPT.read_text()


# --- the autoupdate_apply event: a restart the update caused, traceable from the journal ----------


def _apply_event(tmp_path, health_dir, restart_rc=0):
    """The script from its restart on, with a stub restart that exits `restart_rc`, under the
    broker's own journal-dir variable."""
    text = _SCRIPT.read_text()
    block = text[text.index("systemctl restart tt-device-broker\n") :]
    script = (
        "set -u\ninstalled_sha=old111; remote_sha=new222; src_desc=test\n"
        f"LAST_APPLY_NRESTARTS={tmp_path}/last-apply.nrestarts\n"
        f"RECOVERY_PENDING={tmp_path}/recovery.defer\n"
        f"systemctl() {{ return {restart_rc}; }}\n" + _clock(text) + "au_log() { :; }\n" + block
    )
    env = {"PATH": "/usr/bin:/bin", "TT_DEVICE_MCP_HEALTH_DIR": str(health_dir)}
    return subprocess.run(["bash", "-c", script], capture_output=True, text=True, env=env, timeout=30)


def _events(health):
    return [json.loads(line) for line in (health / "health_events.jsonl").read_text().splitlines()]


def test_apply_appends_one_autoupdate_apply_event_in_the_broker_schema(tmp_path):
    health = tmp_path / "health"
    health.mkdir()
    (health / "health_events.jsonl").write_text('{"kind": "x"}\n')
    done = _apply_event(tmp_path, health)
    assert done.returncode == 0, done.stderr
    recs = _events(health)
    assert len(recs) == 2
    rec = recs[1]
    assert rec["kind"] == "autoupdate_apply"
    assert (rec["from_sha"], rec["to_sha"]) == ("old111", "new222")
    assert "idle" not in rec and "drained_s" not in rec, rec
    assert rec["restart_rc"] == 0 and "broker restarted at new222" in done.stderr, done.stderr
    assert isinstance(rec["ts"], float) and rec["iso"].endswith("Z") and len(rec["iso"]) == 20


def test_a_failed_restart_is_recorded_as_failed(tmp_path):
    """No `set -e`: a failed restart still reaches the event, which must not read as a clean apply."""
    health = tmp_path / "health"
    health.mkdir()
    done = _apply_event(tmp_path, health, restart_rc=5)
    (rec,) = _events(health)
    assert rec["kind"] == "autoupdate_apply" and rec["restart_rc"] == 5, rec
    assert "broker restart at new222 failed (rc=5" in done.stderr, done.stderr
    assert "broker restarted at" not in done.stderr, done.stderr


def test_the_event_goes_to_the_brokers_journal_dir():
    """The broker's journal override (spec 06), not a second deploy-only name for the same dir."""
    statements = [s for s in _SCRIPT.read_text().splitlines() if s.startswith("EVENTS=")]
    assert statements == ['EVENTS="${TT_DEVICE_MCP_HEALTH_DIR:-/var/lib/tt-device-broker/health}/health_events.jsonl"']


def test_a_failed_event_write_only_warns(tmp_path):
    done = _apply_event(tmp_path, tmp_path / "missing")
    assert done.returncode == 0
    assert "warning: could not append autoupdate_apply" in done.stderr


_DEPLOY = _SCRIPT.parent


def test_the_validator_build_runs_at_idle_priority_with_bounded_parallelism():
    """The build that follows an update must not compete with a box that serves: idle class on CPU
    and disk, the lowest cgroup weights, and a bounded `-j` (a quarter of the cores by default)."""
    unit = (_DEPLOY / "tt-device-fabric-validator.service").read_text()
    for line in ("Nice=19", "CPUSchedulingPolicy=idle", "IOSchedulingClass=idle", "CPUWeight=1", "IOWeight=1"):
        assert re.search(rf"^{re.escape(line)}$", unit, re.M), line
    build = (_DEPLOY / "install-fabric-validator.sh").read_text()
    assert re.search(r'^JOBS="\$\{TTDEV_VALIDATOR_JOBS:-\$\(\( \(\$\(nproc\) \+ 3\) / 4 \)\)\}"$', build, re.M)
    assert '-j "$JOBS"' in build
    assert " -j $(nproc)" not in build and '-j"$(nproc)' not in build
