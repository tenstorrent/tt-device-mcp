# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Autoupdate and a broker in recovery (spec 08 I23), and the update decision log (I22).

A restart between two rungs of a hold throws the episode back to the startup check, a forced
fabric pass on a mesh the broker already knows is bad. So while /health reports a hold, or the
FSM is recovering or down, the update waits, bounded: never past the point where the hold itself
is older than the bound, nor past the bound since the update was first deferred. Every decision
is written, with time and both shas, where it outlives a reboot.

The script's sections run for real, cut from it, under stand-ins for curl, logger, systemctl and
the clock. Nothing here touches the host's broker, socket, inhibit file or journal.
"""

import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

import pytest

from tests.deploy_helpers import _clock

# Fork-heavy deploy-script laps: one xdist worker runs them all (conftest: --dist loadgroup).
pytestmark = pytest.mark.xdist_group("forks")

_SCRIPT = Path(__file__).resolve().parent.parent / "deploy" / "tt-device-autoupdate.sh"
_OLD = "1" * 40
_NEW = "2" * 40


def _health(held=False, state="healthy", age=None):
    body = {"status": "degraded" if held else "ok", "held": held, "fsm_state": state}
    if age is not None:
        body["held_age_sec"] = age
    return json.dumps(body)


def _top():
    """From the decision log through the recovery gate: everything an update lap decides before it touches dispatch."""
    text = _SCRIPT.read_text()
    top = text[text.index("# Apply rate limit (spec 08 I21)") : text.index("# Dispatch hold (spec 08 I18")]
    assert top.count("INHIBIT=/run/tt-device-broker/device-op.lock\n") == 1
    return top


def _tail():
    text = _SCRIPT.read_text()
    # The owner's-window and idle-command definitions the last look calls, defined at the top of the script.
    window = text[text.index("# The serving owner's window") : text.index("# The clock: whole seconds")]
    return window + text[text.index("# Last look before the restart") :]


def _run(tmp_path, body, *, health=(), env=None, pending=None, curl_fails=False, stand_ins=""):
    """Run `body` under the stand-ins. `health` is the /health answers in call order (the last one repeats)."""
    root = tmp_path / "root"
    root.mkdir(exist_ok=True)
    logs = tmp_path / "logs"
    venv = tmp_path / "venv"
    (venv / "bin").mkdir(parents=True, exist_ok=True)
    py = venv / "bin" / "python"
    if not py.exists():
        py.symlink_to(sys.executable)
    answers = tmp_path / "health.answers"
    answers.write_text("".join(h + "\n" for h in health))
    calls = tmp_path / "health.calls"
    calls.write_text("0")
    trace = tmp_path / "trace"
    if pending is not None:
        (root / "recovery.defer").write_text(pending)
    body = body.replace("INHIBIT=/run/tt-device-broker/device-op.lock\n", f"INHIBIT={tmp_path / 'device-op.lock'}\n")
    prelude = f"""set -u
BR=main; ROOT={root}; VENV={venv}; STATE={root}/installed.sha; READY={root}/update-ready; src_desc=test
installed_sha={_OLD}; remote_sha={_NEW}; PREVIOUS_SHA={root}/previous.sha
echo {_OLD} > "$STATE"
HOLD={tmp_path}/dispatch-hold
{_clock(_SCRIPT.read_text())}curl() {{
    {"return 22" if curl_fails else ""}
    local n a  # builtins only: a cat, wc and sed per call were three forks
    read -r n < {calls}; n=$((n+1)); echo "$n" > {calls}
    mapfile -t a < {answers}
    [ "$n" -le "${{#a[@]}}" ] || n=${{#a[@]}}
    [ "$n" -ge 1 ] || return 1
    printf '%s\n' "${{a[n-1]}}"
}}
logger() {{ echo "logger $*" >> {trace}; }}
sleep() {{ echo "sleep $*" >> {trace}; }}
systemctl() {{
    case "$*" in
        restart*) echo "restart" >> {trace} ;;
    esac
}}
op_in_flight() {{ return 1; }}
# The live-pid part of the op probe: every op the stand-ins report is the broker's own.
op_lock_live() {{ op_in_flight; }}
hold_write() {{ :; }}
count_busy() {{ kids=0; holders=0; scopes=0; queued=0; busy=0; }}
{stand_ins}
"""
    # Coalescing off (I21): these laps are about the recovery gate, and the /health answers are in call order.
    env = {
        "PATH": "/usr/bin:/bin",
        "TTDEV_LOG_DIR": str(logs),
        "TTDEV_APPLY_QUIET_SEC": "0",
        "TTDEV_APPLY_STAGGER_SEC": "0",
        **(env or {}),
    }
    done = subprocess.run(["bash", "-c", prelude + body], capture_output=True, text=True, env=env, timeout=60)
    lines = trace.read_text().splitlines() if trace.exists() else []
    log = logs / "autoupdate.log"
    return done, lines, (log.read_text().splitlines() if log.exists() else [])


def _gate(tmp_path, **kw):
    return _run(tmp_path, _top() + 'echo "GATE PASSED"\n', **kw)


# --- the gate before an update starts -----------------------------------------------------------


def test_a_fresh_hold_defers_the_update(tmp_path):
    done, trace, log = _gate(tmp_path, health=[_health(held=True, state="recovering", age=60)])
    assert done.returncode == 0, done.stderr
    assert "GATE PASSED" not in done.stdout
    assert "broker recovery in progress" in done.stderr
    assert len(log) == 1 and "decision=deferred" in log[0] and "hold_age=60s" in log[0], log
    assert (tmp_path / "root" / "recovery.defer").read_text().split()[0] == _NEW


def test_a_recovering_or_down_fsm_defers_without_a_held_flag(tmp_path):
    for state in ("recovering", "down"):
        sub = tmp_path / state
        sub.mkdir()
        done, _, log = _gate(sub, health=[_health(state=state)])
        assert done.returncode == 0, done.stderr
        assert "GATE PASSED" not in done.stdout, state
        assert f"fsm={state}" in log[0], log


def test_a_healthy_broker_is_not_deferred_for(tmp_path):
    done, _, log = _gate(tmp_path, health=[_health()])
    assert "GATE PASSED" in done.stdout, done.stderr
    assert log == []
    assert not (tmp_path / "root" / "recovery.defer").exists()


def test_a_broker_that_does_not_answer_is_not_deferred_for(tmp_path):
    # An update may be exactly what a wedged broker needs.
    done, _, log = _gate(tmp_path, curl_fails=True)
    assert "GATE PASSED" in done.stdout, done.stderr
    assert log == []


def test_a_hold_older_than_the_bound_lets_the_update_apply(tmp_path):
    # Every fault class's budget is under the bound: a hold past it is over budget, and the update may be its fix.
    done, _, _ = _gate(tmp_path, health=[_health(held=True, state="recovering", age=1200)])
    assert "GATE PASSED" in done.stdout, done.stderr
    assert "past the deferral bound" in done.stderr
    done, _, _ = _gate(tmp_path, health=[_health(held=True, state="recovering", age=1199)])
    assert "GATE PASSED" not in done.stdout


def test_an_update_waits_at_most_the_bound_across_holds(tmp_path):
    """Clocked from the first deferral of a pending update: a hold that keeps coming back, or a
    newer commit, does not restart the clock."""
    first = int(time.time()) - 1201
    done, _, _ = _gate(tmp_path, health=[_health(held=True, age=30)], pending=f"{'3' * 40} {first}\n")
    assert "GATE PASSED" in done.stdout, done.stderr
    # Inside the bound it still waits, and keeps the first deferral's clock for the new sha.
    first = int(time.time()) - 600
    done, _, _ = _gate(tmp_path, health=[_health(held=True, age=30)], pending=f"{'3' * 40} {first}\n")
    assert "GATE PASSED" not in done.stdout
    sha, since = (tmp_path / "root" / "recovery.defer").read_text().split()
    assert sha == _NEW and int(since) == first


def test_the_bound_is_capped_at_30_minutes_and_0_turns_it_off(tmp_path):
    big = {"TTDEV_RECOVERY_DEFER_SEC": "99999"}
    done, _, _ = _gate(tmp_path, health=[_health(held=True, age=1799)], env=big)
    assert "GATE PASSED" not in done.stdout
    done, _, _ = _gate(tmp_path, health=[_health(held=True, age=1800)], env=big)
    assert "GATE PASSED" in done.stdout, done.stderr
    done, _, _ = _gate(tmp_path, health=[_health(held=True, age=5)], env={"TTDEV_RECOVERY_DEFER_SEC": "0"})
    assert "GATE PASSED" in done.stdout, done.stderr


@pytest.mark.parametrize(
    "line",
    [
        'RECOVERY_DEFER="${TTDEV_RECOVERY_DEFER_SEC:-1200}"',
        'AU_LOG="${TTDEV_LOG_DIR:-/var/log/tt-device-broker}/autoupdate.log"',
    ],
    ids=["default-bound-20-min", "log-in-broker-log-dir"],
)
def test_the_script_defaults(line):
    assert line in _SCRIPT.read_text()


def test_the_device_op_bar_still_comes_first_and_is_logged(tmp_path):
    # Unconditional, before the recovery gate: no bound lets an update restart over a running op.
    (tmp_path / "device-op.lock").write_text(f"{os.getpid()} reset\n")
    done, _, log = _gate(tmp_path, health=[_health()], env={"TTDEV_RECOVERY_DEFER_SEC": "0"})
    assert "GATE PASSED" not in done.stdout
    assert "device op in flight" in done.stderr
    assert len(log) == 1 and "decision=deferred" in log[0] and "device op in flight (reset)" in log[0]
    text = _SCRIPT.read_text()
    assert text.index("device op in flight") < text.index("if recovery_gate; then") < text.index("# Dispatch hold")


def test_each_deferral_names_its_deadline(tmp_path):
    # The deadline is the bound from the hold's start or from the first deferral, whichever is
    # sooner: a 600 s old hold under a 1200 s bound applies about 600 s from now.
    now = int(time.time())
    done, _, log = _gate(tmp_path, health=[_health(held=True, state="recovering", age=600)])
    assert "GATE PASSED" not in done.stdout
    m = re.search(r"apply_by=([^\s)]+)", log[0])
    assert m, log
    got = subprocess.run(["date", "-d", m.group(1), "+%s"], capture_output=True, text=True, check=True)
    assert abs(int(got.stdout) - (now + 600)) <= 5, (m.group(1), now)
    # An earlier first deferral of this update is the sooner deadline.
    sub = tmp_path / "pending"
    sub.mkdir()
    done, _, log = _gate(sub, health=[_health(held=True, age=60)], pending=f"{_NEW} {now - 1100}\n")
    got = subprocess.run(
        ["date", "-d", re.search(r"apply_by=([^\s)]+)", log[0]).group(1), "+%s"],
        capture_output=True,
        text=True,
        check=True,
    )
    assert abs(int(got.stdout) - (now + 100)) <= 5, log


_RESET_SCOPE = """systemctl() {
    case "$*" in
        list-units*ttdev-reset-*) echo "ttdev-reset-1234.scope loaded active running reset" ;;
        restart*) echo "restart" >> TRACE ;;
    esac
}
"""


def test_a_running_reset_scope_always_defers_even_past_the_bound(tmp_path):
    """A reset step is bounded, so it is waited out with no bound of the updater's own: a restart mid-reset kills the
    running tt-smi. Holds well past the bound, or no /health at all, change nothing."""
    stand_ins = _RESET_SCOPE.replace("TRACE", str(tmp_path / "trace"))
    for name, kw in (
        ("held_past_bound", {"health": [_health(held=True, state="recovering", age=99999)]}),
        ("healthy", {"health": [_health()]}),
        ("no_health", {"curl_fails": True}),
        ("bound_off", {"health": [_health(held=True, age=5)], "env": {"TTDEV_RECOVERY_DEFER_SEC": "0"}}),
    ):
        sub = tmp_path / name
        sub.mkdir()
        done, trace, log = _gate(sub, stand_ins=stand_ins, **kw)
        assert done.returncode == 0, (name, done.stderr)
        assert "GATE PASSED" not in done.stdout, name
        assert "reset scope is still running" in done.stderr, name
        assert len(log) == 1 and "decision=deferred" in log[0] and "device reset scope running" in log[0], log
        assert "apply_by=" in log[0], log
        assert "restart" not in trace, name


def test_a_running_job_on_a_healthy_broker_is_left_to_the_idle_rule(tmp_path):
    """A job is not a recovery: the recovery gate lets the lap through, and the idle gate after it
    (spec 08 I20, I24: drain at once, bounded by the job cap) decides."""
    body = json.loads(_health())
    body.update(running=1, queued=2, total_jobs=3)
    done, _, log = _gate(tmp_path, health=[json.dumps(body)])
    assert "GATE PASSED" in done.stdout, done.stderr
    assert log == []
    assert not (tmp_path / "root" / "recovery.defer").exists()
    text = _SCRIPT.read_text()
    assert (
        text.index("if recovery_gate; then")
        < text.index("# Idle gate (spec 08 I24)")
        < text.index("count_busy\nbusy_gate")
    )


def test_the_deferral_touches_no_recovery_switch():
    """It delays the update's restart only; it never turns off or slows a rung (msg: recovery is
    the broker's, in code, and nothing in the updater weakens it)."""
    text = _SCRIPT.read_text()
    section = text[text.index("# Recovery deferral (spec 08 I23)") : text.index("# Dispatch hold")]
    for switch in ("AUTO_REBOOT", "AUTO_POWER_CYCLE", "AUTO_UBB_RESET", "hold-release", "/hold", "POST", "systemctl"):
        assert switch not in section, switch


# --- the last look before the restart ------------------------------------------------------------


def _pre_install():
    """From the idle gate through the last recovery check before the install."""
    text = _SCRIPT.read_text()
    return text[text.index("\ncount_busy\nbusy_gate") : text.index("trap au_exit EXIT\n")]


def _apply(tmp_path, busy="handover=0", **kw):
    """The top gate (healthy at first), the idle gate and the check before the install, and the restart tail, with the
    install in between elided (the busy test is an idle stand-in: the idle gate's own tests cover it). /health is asked once at the top, once before the install and once before the restart.
    """
    body = (
        _top() + "busy_gate() { " + busy + "; }\n" + _pre_install() + 'trap au_exit EXIT\necho "INSTALLED"\n' + _tail()
    )
    return _run(tmp_path, body, **kw)


def test_a_clean_apply_restarts_and_logs_it(tmp_path):
    done, trace, log = _apply(tmp_path, health=[_health()])
    assert done.returncode == 0, done.stderr
    assert "restart" in trace
    assert (tmp_path / "root" / "installed.sha").read_text().strip() == _NEW
    assert len(log) == 1 and "decision=applied" in log[0], log


def test_a_hold_that_began_before_the_install_defers_before_it(tmp_path):
    hold = tmp_path / "dispatch-hold"
    stand_in = f"hold_write() {{ : > {hold}; }}"
    done, trace, log = _apply(
        tmp_path,
        health=[_health(), _health(held=True, state="recovering", age=20)],
        stand_ins=stand_in + "\nhold_write",
    )
    assert done.returncode == 0, done.stderr
    assert "INSTALLED" not in done.stdout, "the lap installed and then stopped short of the restart"
    assert "restart" not in trace
    # installed.sha stays on the old sha, so the next lap goes through every gate again, and the
    # dispatch hold the idle gate took is dropped.
    assert (tmp_path / "root" / "installed.sha").read_text().strip() == _OLD
    assert not hold.exists()
    assert len(log) == 1 and "decision=deferred" in log[0] and "before the install" in log[0], log
    assert "hold_age=20s" in log[0], log


def test_a_hold_that_began_during_the_install_does_not_stop_the_restart(tmp_path):
    """pip and apply-host-config have changed the broker's code by then: an old broker left on it
    is worse than a restart, whose startup check holds the device again."""
    done, trace, log = _apply(tmp_path, health=[_health(), _health(), _health(held=True, state="recovering", age=20)])
    assert done.returncode == 0, done.stderr
    assert "INSTALLED" in done.stdout
    assert "restart" in trace
    assert (tmp_path / "root" / "installed.sha").read_text().strip() == _NEW
    assert "began during the install" in done.stderr
    assert len(log) == 1 and "decision=applied" in log[0] and "into a recovery" in log[0], log
    assert not (tmp_path / "root" / "recovery.defer").exists()


def test_no_recovery_deferral_comes_after_the_install_starts():
    """Every recovery deferral is decided before pip runs. The only stop after it is the last look
    (I24): a busy box, a device op, a closed window or an idle command saying busy at the restart point, which a
    restart may never cross."""
    text = _SCRIPT.read_text()
    install = text.index('"$VENV/bin/pip" install')
    # The restart path's reset (the last one); a no-restart apply's reset never reaches a restart.
    assert text.rindex("if recovery_gate; then") < text.rindex('git -C "$clone" reset --hard') < install
    after = text[install:]
    assert "if recovery_gate" not in after
    deferrals = re.findall(r'au_log deferred "([^"]*)"', after)
    assert deferrals == [
        "busy (children=$kids holders=$holders scopes=${scopes:-0}) at the restart point; "
        "no drain, preempt or restart, the next lap retries",
        "outside the owner's update window at the restart point; no drain, preempt or restart, the next lap retries",
        "$idle_why at the restart point; no drain, preempt or restart, the next lap retries"
        "${idle_verdict:+; idle_verdict=$idle_verdict}",
    ], deferrals
    # Spec 08 I35: the wait for the build the apply started (bounded by its own timeout) is the last look.
    assert "\nvalidator_wait late\n" in after


def test_a_device_op_at_restart_time_is_never_restarted_over_nor_waited_for(tmp_path):
    done, trace, log = _apply(tmp_path, health=[_health()], stand_ins="op_in_flight() { return 0; }")
    assert done.returncode == 0, done.stderr
    assert "restart" not in trace and [t for t in trace if t.startswith("sleep")] == [
        "sleep 2"
    ], trace  # only the settle
    assert (tmp_path / "root" / "installed.sha").read_text().strip() == _OLD
    assert len(log) == 1 and "decision=deferred" in log[0] and "at the restart point" in log[0], log


def test_a_job_at_restart_time_is_never_restarted_over_nor_waited_for(tmp_path):
    # Idle at the gate and under the hold, a child by the last look.
    stand_ins = (
        "_n=0\ncount_busy() { _n=$((_n+1)); kids=0; holders=0; scopes=0; queued=0; busy=0; [ $_n -lt 3 ] || kids=1; }"
    )
    done, trace, log = _apply(tmp_path, health=[_health()], stand_ins=stand_ins)
    assert done.returncode == 0, done.stderr
    assert "restart" not in trace and [t for t in trace if t.startswith("sleep")] == [
        "sleep 2"
    ], trace  # only the settle
    assert (tmp_path / "root" / "installed.sha").read_text().strip() == _OLD
    assert len(log) == 1 and "decision=deferred" in log[0] and "children=1" in log[0], log


def test_the_restart_still_comes_after_the_last_look():
    tail = _tail()
    assert tail.index("count_busy\n") < tail.index("recovery_gate || :") < tail.index('> "$STATE"')
    assert tail.index('> "$STATE"') < tail.index("systemctl restart tt-device-broker")


# --- the decision log (spec 08 I22) --------------------------------------------------------------


def test_each_decision_line_has_time_both_shas_and_a_reason(tmp_path):
    done, trace, log = _gate(tmp_path, health=[_health(held=True, age=60)])
    line = log[0]
    m = re.match(
        r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d[+-]\d{4}) decision=deferred branch=main old=(\w+) new=(\w+) reason=(.+)$",
        line,
    )
    assert m, line
    assert m.group(2) == _OLD and m.group(3) == _NEW and "broker recovery in progress" in m.group(4)
    # The same line goes to the journal under a stable tag.
    assert any(t.startswith("logger -t tt-device-autoupdate -- ") and t.endswith(line) for t in trace), trace


def test_an_apply_that_stops_is_logged_as_failed(tmp_path):
    body = _top() + 'echo "autoupdate: applying"\ntrap au_exit EXIT\nexit 1\n'
    done, _, log = _run(tmp_path, body, health=[_health()])
    assert done.returncode == 1
    assert len(log) == 1 and "decision=failed" in log[0] and "exit 1" in log[0], log


def test_the_log_is_kept_to_about_a_mebibyte(tmp_path):
    logs = tmp_path / "logs"
    logs.mkdir()
    (logs / "autoupdate.log").write_text("x" * 1048576)
    done, _, log = _gate(tmp_path, health=[_health(held=True, age=60)])
    assert len(log) == 1 and "decision=deferred" in log[0]
    assert (logs / "autoupdate.log.1").stat().st_size == 1048576
