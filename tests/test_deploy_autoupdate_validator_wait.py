# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Autoupdate does not restart into a build whose pinned validator is not built yet (spec 08 I35).

A pin change restarts the broker onto a startup fabric check that runs the tool under validator/current. So the
lap defers until the new key is built in either slot (the build leaves `current` on the old key; the install pass
moves it right before the restart), bounded, never on a rollback, and never when the pin did not change; a lap after
the one that started the build defers before the busy gates, and a handover lap starts the build too. The gates and
the restart tail run for real, cut from the script, with a real clone of commits and the real
install-fabric-validator.sh (committed 0644, as the pulled tree has it) answering `--key`, `--built` and `--flip`.
"""

import re
import shutil
import subprocess
import time
from pathlib import Path

import pytest

from tests.test_deploy_autoupdate_recovery_defer import _apply, _health, _run, _tail  # noqa: F401

# Fork-heavy deploy-script laps: one xdist worker runs them all (conftest: --dist loadgroup).
pytestmark = pytest.mark.xdist_group("forks")

_DEPLOY = Path(__file__).resolve().parent.parent / "deploy"
_INSTALL = _DEPLOY / "install-fabric-validator.sh"
_SHA_A = "a" * 40
_SHA_B = "b" * 40
_FABRIC = "build/fabric_open_probe"
_PREJOB = "build/dispatch_probe"
_NO_REPO = ("-c", "user.name=t", "-c", "user.email=t@example.com")


def _pin(sha):
    return (
        "TTDEV_VALIDATOR_REPO=none\n"
        f"TTDEV_VALIDATOR_SHA={sha}\n"
        "TTDEV_VALIDATOR_TOOLCHAIN=none\nTTDEV_VALIDATOR_TARGET=none\nTTDEV_PREJOB_DISPATCH_TARGET=none\n"
        f"TTDEV_VALIDATOR_BIN_REL={_FABRIC}\nTTDEV_PREJOB_DISPATCH_BIN_REL={_PREJOB}\n"
    )


def _git(repo, *args):
    return subprocess.run(
        ["git", *_NO_REPO, "-C", str(repo), *args], capture_output=True, text=True, check=True
    ).stdout.strip()


def _clone(tmp_path):
    """A clone with three commits: A (pin A), B (pin B), C (pin B, another file changed). Returns the shas."""
    repo = tmp_path / "clone"
    (repo / "deploy").mkdir(parents=True)
    _git(repo, "init", "-q")
    shas = []
    for pin_sha, extra in ((_SHA_A, "1"), (_SHA_B, "1"), (_SHA_B, "2")):
        shutil.copy(_INSTALL, repo / "deploy" / "install-fabric-validator.sh")
        (repo / "deploy" / "fabric-validator.pin").write_text(_pin(pin_sha))
        (repo / "deploy" / "other").write_text(extra)
        (repo / "deploy" / "fabric-validator-x.patch").write_text(f"patch {pin_sha[0]}\n")
        _git(repo, "add", "-A")
        _git(repo, "commit", "-q", "-m", "c")
        shas.append(_git(repo, "rev-parse", "HEAD"))
    return repo, shas


def _stage(tmp_path):
    """$ROOT as the apply leaves it: the staged installer and the new pin. Returns the validator root."""
    root = tmp_path / "root"
    root.mkdir(exist_ok=True)
    shutil.copy(_INSTALL, root / "install-fabric-validator.sh")
    (root / "install-fabric-validator.sh").chmod(0o755)  # as the apply stages it
    (root / "fabric-validator.pin").write_text(_pin(_SHA_B))
    return tmp_path / "validator"


def _build(vroot, key=_SHA_B, slot="", flipped=True):
    """A finished build in a slot; `current` points at it once the build has flipped."""
    for rel in (_FABRIC, _PREJOB):
        f = vroot / (key + slot) / rel
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text("#!/bin/sh\n")
        f.chmod(0o755)
    if flipped:
        (vroot / "current").unlink(missing_ok=True)
        (vroot / "current").symlink_to(vroot / (key + slot))


# The build's start and the unit lookup, recorded in the trace; START_RC and ACTIVE steer them.
_UNITS = """systemctl() {
    case "$*" in
        restart*) echo "restart" >> $TRACE; readlink -f "$TTDEV_VALIDATOR_ROOT/current" > $TRACE.current 2>/dev/null; return 0 ;;
        stop*) echo "$1 $*" >> $TRACE; : > $TRACE.stopped ;;  # OTHER is gone once anything is stopped
        start*) echo "$1 $*" >> $TRACE ;;
        list-units*) [ -z "${OTHER:-}" ] || [ -e $TRACE.stopped ] || echo "$OTHER loaded active running x" ;;
        is-active*) return ${ACTIVE:-1} ;;
    esac
}
systemd-run() { echo "systemd-run $*" >> $TRACE; return ${START_RC:-0}; }
"""


def _abandon():
    """validator_abandon as the script defines it, ahead of the part the lap tests cut out."""
    text = (_DEPLOY / "tt-device-autoupdate.sh").read_text()
    return text[text.index("validator_abandon() {") : text.index("# Already current.")]


def _started(trace):
    return [ln for ln in trace if ln.startswith("systemd-run")]


def _lap(tmp_path, repo, old, new, *, env=None, rollback=0, pending=None, stand_ins="", health=None, staged=None, **kw):
    vroot = _stage(tmp_path)
    (tmp_path / "trace").unlink(missing_ok=True)  # each lap's own trace
    if staged is not None:  # the installed commit's installer, as it stands on the box
        (tmp_path / "root" / "install-fabric-validator.sh").write_text(staged)
    if pending is not None:
        (tmp_path / "root" / "validator.defer").write_text(pending)
    stand_in = (
        f"clone={repo}\ninstalled_sha={old}; remote_sha={new}; rollback={rollback}; bad_sha=\n"
        f"BAD_HEAD={tmp_path}/bad-head; ROLLBACK_REQUEST={tmp_path}/rollback-request\n"
    )
    env = {"TTDEV_VALIDATOR_ROOT": str(vroot), "TRACE": str(tmp_path / "trace"), **(env or {})}
    return _apply(
        tmp_path, health=health or [_health()], env=env, stand_ins=stand_in + _UNITS + _abandon() + stand_ins, **kw
    )


def _deferred(done, trace, log):
    assert done.returncode == 0, done.stderr
    assert "restart" not in trace
    assert "INSTALLED" not in done.stdout, "a deferral for the validator comes before the install"
    assert "pinned fabric validator not built yet" in done.stderr
    assert "decision=deferred" in log[-1] and "pinned fabric validator not built yet" in log[-1], log
    assert "no drain, preempt or restart" in log[-1]


def _applied(done, trace, log, tmp_path, sha):
    assert done.returncode == 0, done.stderr
    assert "restart" in trace
    assert (tmp_path / "root" / "installed.sha").read_text().strip() == sha
    assert "decision=applied" in log[-1], log


def test_a_pin_change_defers_until_the_binary_appears_then_applies(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    # The stand-in's own `installed_sha=` is the old one; the lap decides on the commits' pins.
    done, trace, log = _lap(tmp_path, repo, a, b)
    _deferred(done, trace, log)
    assert (tmp_path / "root" / "installed.sha").read_text().strip() == "1" * 40, "not marked current"
    assert not (tmp_path / "dispatch-hold").exists() and not (tmp_path / "root" / "update-ready").exists()
    assert (tmp_path / "root" / "validator.defer").read_text().split()[0] == _SHA_B
    assert len(_started(trace)) == 1 and f"--unit=tt-device-fabric-validator-{_SHA_B}" in _started(trace)[0], trace
    # The build lands: the next lap restarts and clears the clock.
    _build(tmp_path / "validator")
    done, trace, log = _lap(tmp_path, repo, a, b)
    _applied(done, trace, log, tmp_path, b)
    assert not (tmp_path / "root" / "validator.defer").exists()


def test_the_second_build_slot_counts_as_built(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    _build(_stage(tmp_path), slot=".build")
    _applied(*_lap(tmp_path, repo, a, b), tmp_path, b)


def _current(tmp_path):
    return Path(tmp_path / "validator" / "current").resolve()


def test_a_build_beside_the_old_current_counts_as_built_and_current_moves_before_the_restart(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    vroot = _stage(tmp_path)
    _build(vroot, key=_SHA_A)  # the previous pin is live, and the old broker runs on it
    _build(vroot, slot=".build", flipped=False)  # the new pin's build has landed in its slot, `current` not moved
    assert _current(tmp_path) == vroot / _SHA_A
    done, trace, log = _lap(tmp_path, repo, a, b)
    _applied(done, trace, log, tmp_path, b)
    assert not _started(trace), "built: no second build"
    # `current` moved in the install pass, and was on the new key when the broker restarted.
    assert Path((tmp_path / "trace.current").read_text().strip()) == vroot / f"{_SHA_B}.build"
    assert _current(tmp_path) == vroot / f"{_SHA_B}.build"


def test_a_deferred_lap_leaves_current_on_the_old_key(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    vroot = _stage(tmp_path)
    _build(vroot, key=_SHA_A)
    done, trace, log = _lap(tmp_path, repo, a, b)
    _deferred(done, trace, log)
    assert _current(tmp_path) == vroot / _SHA_A
    # The old pin's timer, the one run that could move `current` while the wait lasts, is stopped before the build.
    assert trace.index("stop stop tt-device-fabric-validator.timer") < trace.index(_started(trace)[0]), trace
    # The build is asked not to move it either.
    assert _started(trace)[0].endswith(" --no-flip")


def test_the_install_pass_moves_current_only_for_a_pin_change_that_is_built(tmp_path):
    repo, (a, b, c) = _clone(tmp_path)
    vroot = _stage(tmp_path)
    _build(vroot, key=_SHA_A)
    # The bound ran out with nothing built: the install goes ahead, `current` stays, and the lap says so.
    done, trace, log = _lap(tmp_path, repo, a, b, pending=f"{_SHA_B} 1\n", env={"TTDEV_VALIDATOR_WAIT_SEC": "600"})
    _applied(done, trace, log, tmp_path, b)
    assert _current(tmp_path) == vroot / _SHA_A and "current stays on the previous tool" in done.stderr
    # No pin change: nothing is looked at, nothing moves.
    other = tmp_path / "same"
    other.mkdir()
    vroot = _stage(other)
    _build(vroot, key=_SHA_A)
    _applied(*_lap(other, repo, b, c), other, c)
    assert _current(other) == vroot / _SHA_A


def test_the_installer_builds_without_moving_current_and_flips_when_told(tmp_path):
    vroot = tmp_path / "validator"
    pin = tmp_path / "root" / "fabric-validator.pin"
    _stage(tmp_path)
    pin.write_text(_pin(_SHA_B))
    _build(vroot, key=_SHA_A)  # live
    env = {"TTDEV_VALIDATOR_ROOT": str(vroot), "PATH": "/usr/bin:/bin"}

    def run(mode):
        return subprocess.run(
            ["bash", str(_INSTALL), str(pin), mode], capture_output=True, text=True, env=env, timeout=60
        )

    assert run("--built").returncode == 1 and run("--flip").returncode == 1, "nothing built: nothing to say or move"
    assert not (vroot / _SHA_B).exists(), "neither mode builds"
    _build(vroot, slot=".build", flipped=False)
    assert run("--built").returncode == 0 and _current(tmp_path) == vroot / _SHA_A
    assert run("--no-flip").returncode == 0 and _current(tmp_path) == vroot / _SHA_A, "already built: no flip"
    assert run("--flip").returncode == 0 and _current(tmp_path) == vroot / f"{_SHA_B}.build"
    assert run("--key").stdout.strip() == _SHA_B
    # The default run is unchanged: an already-built pin is flipped to.
    _build(vroot, key=_SHA_A)
    assert run("").returncode == 0 and _current(tmp_path) == vroot / f"{_SHA_B}.build"


def test_a_lap_after_the_build_started_defers_before_any_gate(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    done, trace, log = _lap(
        tmp_path, repo, a, b, pending=f"{_SHA_B} {int(time.time())}\n", busy="echo GATE; exit 0", env={"ACTIVE": "0"}
    )
    _deferred(done, trace, log)
    assert "GATE" not in done.stdout, "the busy gates ran, and took a dispatch hold the lap then dropped"
    assert not _started(trace), "a build is started once"


@pytest.mark.parametrize(
    "pending", ["{b} abc\n", "{b} 08\n", "{b} 12 34\n", "{b} 99999999999\n", "{b}\n", "{a} 1\n", ""]
)
def test_a_defer_record_that_is_unusable_starts_the_count_over(tmp_path, pending):
    repo, (a, b, _) = _clone(tmp_path)
    done, trace, log = _lap(tmp_path, repo, a, b, pending=pending.format(a=_SHA_A, b=_SHA_B))
    _deferred(done, trace, log)
    key, since = (tmp_path / "root" / "validator.defer").read_text().split()
    assert key == _SHA_B and 0 < int(since) <= time.time() + 1


def test_a_defer_record_that_cannot_be_written_applies(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    (tmp_path / "root").mkdir(exist_ok=True)
    (tmp_path / "root" / "validator.defer").mkdir()  # not a file: nothing can be read or written there
    _applied(*_lap(tmp_path, repo, a, b), tmp_path, b)


def test_an_update_that_leaves_the_pin_alone_is_unchanged(tmp_path):
    repo, (_, b, c) = _clone(tmp_path)
    _stage(tmp_path)  # nothing is built, and nothing is waited for
    _applied(*_lap(tmp_path, repo, b, c), tmp_path, c)
    assert not (tmp_path / "root" / "validator.defer").exists()


def test_the_bound_applies_past_the_wait(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    done, trace, log = _lap(tmp_path, repo, a, b, pending=f"{_SHA_B} 1\n", env={"TTDEV_VALIDATOR_WAIT_SEC": "600"})
    _applied(done, trace, log, tmp_path, b)
    assert not _started(trace), "past the bound the lap installs; it does not start another build"
    assert "still not built after" in done.stderr
    assert not (tmp_path / "root" / "validator.defer").exists()


def test_every_path_that_installs_after_a_build_started_stops_that_keys_build_first(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    unit = f"stop stop tt-device-fabric-validator-{_SHA_B}.service"
    # The bound ran out with the build unit still running: it ends before the install, and the timer it stopped runs again.
    done, trace, log = _lap(
        tmp_path, repo, a, b, pending=f"{_SHA_B} 1\n", env={"TTDEV_VALIDATOR_WAIT_SEC": "600", "ACTIVE": "0"}
    )
    _applied(done, trace, log, tmp_path, b)
    assert "INSTALLED" in done.stdout and not _started(trace), (done.stdout, trace)
    # The install pass then owns `current`: its own --flip step runs, and the unbuilt key leaves it on the old tool.
    assert f"pinned fabric validator {_SHA_B} not built; current stays on the previous tool" in done.stderr, done.stderr
    assert (
        trace.index(unit) < trace.index("start start tt-device-fabric-validator.timer") < trace.index("restart")
    ), trace
    # A build that cannot be started again, or started at all: the same.
    for pending, why in ((f"{_SHA_B} {int(time.time()) - 100}\n", "did not restart"), (None, "did not start")):
        done, trace, log = _lap(tmp_path, repo, a, b, pending=pending, env={"START_RC": "1"})
        _applied(done, trace, log, tmp_path, b)
        assert why in done.stderr and unit in trace and trace.index(unit) < trace.index("restart"), (why, trace)


def test_the_wait_is_counted_from_the_first_deferral_of_that_key(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    since = int(time.time()) - 100
    done, trace, log = _lap(
        tmp_path, repo, a, b, pending=f"{_SHA_B} {since}\n", env={"TTDEV_VALIDATOR_WAIT_SEC": "600", "ACTIVE": "0"}
    )
    _deferred(done, trace, log)
    assert (tmp_path / "root" / "validator.defer").read_text().split() == [
        _SHA_B,
        str(since),
    ], "the clock keeps its start"
    assert "waited=1" in log[0] and "bound=600s" in log[0], log


def test_an_old_clock_for_another_key_starts_over(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    done, trace, log = _lap(tmp_path, repo, a, b, pending=f"{_SHA_A} 1\n", env={"TTDEV_VALIDATOR_WAIT_SEC": "600"})
    _deferred(done, trace, log)
    assert (tmp_path / "root" / "validator.defer").read_text().split()[0] == _SHA_B


def test_the_wait_bound_never_passes_the_build_units_timeout(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    since = int(time.time()) - 7300
    env = {"TTDEV_VALIDATOR_WAIT_SEC": "86400"}
    _applied(*_lap(tmp_path, repo, a, b, pending=f"{_SHA_B} {since}\n", env=env), tmp_path, b)


# The idle gate hands a preemptable job over to the broker; the stand-ins stop at the decision.
_HANDOVER = {
    "busy": "handover=1",
    "stand_ins": 'defer_busy() { echo "DEFER $*"; exit 0; }\nawait_handover() { echo HANDOVER; }',
}


def test_a_handover_lap_starts_the_build_and_hands_nothing_over_while_the_new_pin_is_unbuilt(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    done, trace, log = _lap(tmp_path, repo, a, b, **_HANDOVER)
    _deferred(done, trace, log)
    assert "HANDOVER" not in done.stdout and "DEFER" not in done.stdout, done.stdout
    assert len(_started(trace)) == 1 and not (tmp_path / "dispatch-hold").exists(), trace
    assert (tmp_path / "root" / "validator.defer").read_text().split()[0] == _SHA_B, "the wait is recorded"


def test_handover_laps_on_a_pin_change_end_in_a_handover_within_the_bound(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    env = {"TTDEV_VALIDATOR_WAIT_SEC": "600"}
    # Lap 1 starts the build; a lap while it runs waits before the gates, preempting nothing.
    _deferred(*_lap(tmp_path, repo, a, b, env=env, **_HANDOVER))
    since = (tmp_path / "root" / "validator.defer").read_text().split()[1]
    done, trace, log = _lap(tmp_path, repo, a, b, env={**env, "ACTIVE": "0"}, **_HANDOVER)
    _deferred(done, trace, log)
    assert "HANDOVER" not in done.stdout and not _started(trace)
    # A build that ended without landing is started again, from the same first lap.
    done, trace, log = _lap(tmp_path, repo, a, b, env=env, **_HANDOVER)
    _deferred(done, trace, log)
    assert len(_started(trace)) == 1 and (tmp_path / "root" / "validator.defer").read_text().split()[1] == since
    # Past the bound the lap hands over and installs, as it did before the pin changed.
    (tmp_path / "root" / "validator.defer").write_text(f"{_SHA_B} 1\n")
    done, trace, log = _lap(tmp_path, repo, a, b, env=env, **_HANDOVER)
    assert "HANDOVER" in done.stdout and "INSTALLED" in done.stdout and "restart" in trace, (done.stdout, done.stderr)
    assert not _started(trace) and "still not built after" in done.stderr
    assert f"stop stop tt-device-fabric-validator-{_SHA_B}.service" in trace and trace.index(
        f"stop stop tt-device-fabric-validator-{_SHA_B}.service"
    ) < trace.index("restart")
    # A handover that then ends the lap installs nothing: the build and the recorded wait stay.
    (tmp_path / "root" / "validator.defer").write_text(f"{_SHA_B} 1\n")
    ends = {
        **_HANDOVER,
        "stand_ins": 'defer_busy() { echo "DEFER $*"; exit 0; }\nawait_handover() { echo HANDOVER; exit 0; }',
    }
    done, trace, log = _lap(tmp_path, repo, a, b, env=env, **ends)
    assert "HANDOVER" in done.stdout and "INSTALLED" not in done.stdout and not any(t.startswith("stop") for t in trace)
    assert (tmp_path / "root" / "validator.defer").read_text().split() == [_SHA_B, "1"]


def test_a_handover_lap_whose_build_cannot_start_hands_over_once(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    done, trace, log = _lap(tmp_path, repo, a, b, env={"START_RC": "1"}, **_HANDOVER)
    assert done.stdout.count("HANDOVER") == 1 and "INSTALLED" in done.stdout and "restart" in trace
    assert done.stderr.count("build did not start") == 1, "decided at the handover, not again before the install"


def test_a_handover_is_taken_once_the_new_pin_is_live(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    _build(_stage(tmp_path))
    done, trace, log = _lap(tmp_path, repo, a, b, **_HANDOVER)
    assert "HANDOVER" in done.stdout and "DEFER" not in done.stdout, done.stdout


def test_a_rollback_never_waits(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    _applied(*_lap(tmp_path, repo, b, a, rollback=1), tmp_path, a)


def test_a_key_that_cannot_be_read_does_not_wait(tmp_path):
    repo, (a, _, _) = _clone(tmp_path)
    gone = "f" * 40  # not a commit of the clone: `git archive` fails, there is no key
    _applied(*_lap(tmp_path, repo, a, gone), tmp_path, gone)


def test_an_installed_build_that_is_not_in_the_clone_does_not_wait(tmp_path):
    repo, (_, b, _) = _clone(tmp_path)
    _applied(*_lap(tmp_path, repo, "f" * 40, b), tmp_path, b)


def test_a_pulled_installer_without_the_no_flip_mode_starts_no_build_and_no_old_flip(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    # A pulled commit older than `--no-flip` (the branch moved back): its installer would flip, so no build runs
    # through it; and a staged installer without `--flip` would build inline, so it is not asked to flip.
    _git(repo, "checkout", "-q", "-b", "older", b)
    (repo / "deploy" / "install-fabric-validator.sh").write_text(
        f'#!/bin/bash\n[ "$2" = --key ] && echo {_SHA_B}  # = --key ]\n'
    )
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", "older")
    older = _git(repo, "rev-parse", "HEAD")
    staged = f'#!/bin/bash\necho "RAN $*" >> {tmp_path}/ran\n'
    done, trace, log = _lap(tmp_path, repo, a, older, staged=staged)
    _applied(done, trace, log, tmp_path, older)
    assert not _started(trace) and "build did not start" in done.stderr
    assert "current stays on the previous tool" in done.stderr and not (tmp_path / "ran").exists()


def test_a_handover_lap_with_the_key_built_beside_current_hands_over(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    vroot = _stage(tmp_path)
    _build(vroot, key=_SHA_A)
    _build(vroot, slot=".build", flipped=False)
    done, trace, log = _lap(tmp_path, repo, a, b, **_HANDOVER)
    assert "HANDOVER" in done.stdout and "INSTALLED" in done.stdout and not _started(trace), done.stdout


def test_a_handover_lap_waits_for_another_validator_build(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    env = {"OTHER": "tt-device-fabric-validator-cccc.service"}
    done, trace, log = _lap(tmp_path, repo, a, b, env=env, **_HANDOVER)
    _deferred(done, trace, log)
    assert "HANDOVER" not in done.stdout and not _started(trace)


def test_the_build_log_line_names_current_and_runs_nothing(tmp_path):
    vroot = tmp_path / "validator"
    pin = tmp_path / "root" / "fabric-validator.pin"
    _stage(tmp_path)
    pin.write_text(_pin(_SHA_B))
    _build(vroot, key=_SHA_A)
    stubs = tmp_path / "stubs"
    stubs.mkdir()
    (stubs / "current").write_text(f"#!/bin/sh\ntouch {tmp_path}/ran\n")
    (stubs / "current").chmod(0o755)
    env = {
        "TTDEV_VALIDATOR_ROOT": str(vroot),
        "PATH": f"{stubs}:/usr/bin:/bin",
        "TTDEV_VALIDATOR_REPO": str(tmp_path / "none"),
    }
    done = subprocess.run(
        ["bash", str(_INSTALL), str(pin), "--no-flip"], capture_output=True, text=True, env=env, timeout=60
    )
    assert "until it lands and current points at it" in done.stderr, done.stderr
    assert not (tmp_path / "ran").exists(), "a word in the log line ran as a command"


def test_the_installer_prefers_the_live_slot_when_both_are_built(tmp_path):
    vroot = tmp_path / "validator"
    _stage(tmp_path)
    pin = tmp_path / "root" / "fabric-validator.pin"
    _build(vroot, slot=".build", flipped=False)
    _build(vroot)  # both slots built, `current` in the first
    _build(vroot, slot=".build")  # ... and now in the second
    env = {"TTDEV_VALIDATOR_ROOT": str(vroot), "PATH": "/usr/bin:/bin"}
    done = subprocess.run(["bash", str(_INSTALL), str(pin), "--flip"], capture_output=True, env=env, timeout=60)
    assert done.returncode == 0 and _current(tmp_path) == vroot / f"{_SHA_B}.build"


def test_the_staged_installer_is_not_run_on_the_new_pin(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    # The installed commit's installer fails at once on the new pin (it reads variables the pin dropped), so a build
    # or a look through it never succeeds; the pulled tree's own installer does both.
    staged = (
        f'#!/bin/bash\n[ "${{2:-}}" = --flip ] && exec bash {_INSTALL} "$@"\necho "RAN $*" >> {tmp_path}/ran\nexit 1\n'
    )
    done, trace, log = _lap(tmp_path, repo, a, b, staged=staged)
    _deferred(done, trace, log)
    assert len(_started(trace)) == 1 and "validator-pin/deploy/install-fabric-validator.sh" in _started(trace)[0]
    _build(tmp_path / "validator", slot=".build", flipped=False)
    _applied(*_lap(tmp_path, repo, a, b, staged=staged), tmp_path, b)
    assert not (tmp_path / "ran").exists(), (tmp_path / "ran").read_text()


def test_an_old_commits_own_installer_is_never_run(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    # A commit from before `--key` existed: its installer would run as an install, so the lap must not call it.
    _git(repo, "checkout", "-q", "-b", "old", a)
    (repo / "deploy" / "install-fabric-validator.sh").write_text(
        "#!/bin/bash\necho RAN >> " + str(tmp_path / "ran") + "\n"
    )
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", "old")
    old = _git(repo, "rev-parse", "HEAD")
    _deferred(*_lap(tmp_path, repo, old, b))
    assert not (tmp_path / "ran").exists()


def _current_lap(tmp_path, *, record):
    """The script's "already current" branch, cut out and run with the box on the commit it pulled."""
    text = (_DEPLOY / "tt-device-autoupdate.sh").read_text()
    body = text[text.index("validator_abandon() {") : text.index('echo "autoupdate: $BR ')]
    if record is not None:
        (tmp_path / "root").mkdir(exist_ok=True)
        (tmp_path / "root" / "validator.defer").write_text(record)
    stand_ins = f"installed_sha={_SHA_B}; remote_sha={_SHA_B}\n" + _UNITS
    return _run(tmp_path, body + "echo FELL_THROUGH\n", stand_ins=stand_ins, env={"TRACE": str(tmp_path / "trace")})


def test_a_lap_that_finds_the_box_current_ends_the_wait(tmp_path):
    done, trace, _ = _current_lap(tmp_path, record=f"{_SHA_B} 5\n")
    assert done.returncode == 0 and "FELL_THROUGH" not in done.stdout, done.stderr
    assert not (tmp_path / "root" / "validator.defer").exists()
    assert trace == [
        f"stop stop tt-device-fabric-validator-{_SHA_B}.service",
        "start start tt-device-fabric-validator.timer",
    ]


def test_a_current_box_with_no_wait_starts_and_stops_nothing(tmp_path):
    done, trace, _ = _current_lap(tmp_path, record=None)
    assert done.returncode == 0 and "FELL_THROUGH" not in done.stdout and trace == [], (done.stderr, trace)


def test_the_defer_and_the_early_look_start_and_stop_nothing():
    text = (_DEPLOY / "tt-device-autoupdate.sh").read_text()
    defer = text[text.index("validator_defer() {") : text.index("validator_unit() {")]
    wait = text[text.index("validator_wait() {") : text.index('[ ! -e "$VALIDATOR_PENDING" ] || validator_wait')]
    code = "\n".join(ln for ln in (defer + wait).splitlines() if not ln.lstrip().startswith("#"))
    for word in ("fabric-check", "kill", "hold_write", "reset", "systemd-run", "systemctl stop", "systemctl start"):
        assert word not in code, word


def test_the_build_starts_from_the_pulled_trees_pin_at_idle_priority(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    done, trace, log = _lap(tmp_path, repo, a, b)
    _deferred(done, trace, log)
    (call,) = _started(trace)
    pin = tmp_path / "root" / "validator-pin"
    pinned = f"{pin}/deploy/fabric-validator.pin"
    # The pulled tree's own installer, never the staged one (the installed commit's), on the pulled tree's pin.
    assert "--no-block" in call and call.endswith(f"{pin}/deploy/install-fabric-validator.sh {pinned} --no-flip"), call
    assert f"{tmp_path}/root/install-fabric-validator.sh" not in call
    assert f"TTDEV_VALIDATOR_SHA={_SHA_B}" in Path(pinned).read_text()
    assert (pin / "deploy" / "fabric-validator-x.patch").read_text() == "patch b\n", "the pin's patches come with it"
    # The old pin's timer is stopped first, so no run of the old pin competes with the build.
    assert trace.index("stop stop tt-device-fabric-validator.timer") < trace.index(call), trace
    # The same scheduling as the validator unit's own, so the build never competes with serving.
    unit = (_DEPLOY / "tt-device-fabric-validator.service").read_text()
    for prop in ("Nice", "CPUSchedulingPolicy", "IOSchedulingClass", "CPUWeight", "IOWeight"):
        (value,) = re.findall(rf"^{prop}=(.*)$", unit, re.M)
        assert f"-p {prop}={value}" in call, prop
    # A transient service has no start timeout; its run time is bounded at the unit's own 7200 s.
    assert "TimeoutStartSec=7200" in unit and "-p RuntimeMaxSec=7200" in call


def test_a_build_that_is_already_running_is_waited_for_not_started_again(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    done, trace, log = _lap(tmp_path, repo, a, b, env={"ACTIVE": "0"})
    _deferred(done, trace, log)
    assert not _started(trace)
    assert (tmp_path / "root" / "validator.defer").read_text().split()[0] == _SHA_B


def test_a_build_that_cannot_start_installs_instead_of_waiting(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    done, trace, log = _lap(tmp_path, repo, a, b, env={"START_RC": "1"})
    _applied(done, trace, log, tmp_path, b)
    assert "build did not start" in done.stderr
    assert not (tmp_path / "root" / "validator.defer").exists()


def test_no_build_starts_while_another_validator_unit_runs(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    env = {"OTHER": "tt-device-fabric-validator-cccc.service"}
    done, trace, log = _lap(tmp_path, repo, a, b, env=env)
    _deferred(done, trace, log)
    assert not _started(trace) and "another validator build runs" in log[-1], (trace, log)
    assert not (tmp_path / "root" / "validator.defer").exists(), "no wait is recorded for a build never started"
    assert not (tmp_path / "root" / "validator-pin").exists(), "the running build's pin files are not replaced"
    # With a wait recorded and that key's build ended, the same: the clock keeps its start.
    since = int(time.time()) - 100
    done, trace, log = _lap(tmp_path, repo, a, b, env=env, pending=f"{_SHA_B} {since}\n")
    _deferred(done, trace, log)
    assert not _started(trace) and (tmp_path / "root" / "validator.defer").read_text().split() == [_SHA_B, str(since)]


def test_a_wait_for_another_key_is_ended_with_its_build_stopped(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    done, trace, log = _lap(
        tmp_path, repo, a, b, pending=f"{_SHA_A} 1\n", env={"OTHER": f"tt-device-fabric-validator-{_SHA_A}.service"}
    )
    _deferred(done, trace, log)
    stop = trace.index(f"stop stop tt-device-fabric-validator-{_SHA_A}.service")
    assert stop < trace.index("start start tt-device-fabric-validator.timer") < trace.index(_started(trace)[0]), trace


def test_a_wait_for_a_pin_the_update_no_longer_changes_is_ended(tmp_path):
    repo, (_, b, c) = _clone(tmp_path)
    done, trace, log = _lap(tmp_path, repo, b, c, pending=f"{_SHA_A} 5\n")
    _applied(done, trace, log, tmp_path, c)
    assert f"stop stop tt-device-fabric-validator-{_SHA_A}.service" in trace and not _started(trace), trace
    assert "start start tt-device-fabric-validator.timer" in trace


def test_a_build_that_landed_is_left_alone(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    _build(_stage(tmp_path))
    done, trace, log = _lap(tmp_path, repo, a, b, pending=f"{_SHA_B} 5\n")
    _applied(done, trace, log, tmp_path, b)
    assert not any(ln.startswith("stop") for ln in trace), "its unit may still be finishing"


def test_a_build_that_ended_without_landing_is_restarted_on_an_idle_lap_with_the_same_clock(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    since = int(time.time()) - 100
    done, trace, log = _lap(tmp_path, repo, a, b, pending=f"{_SHA_B} {since}\n")  # no unit is active
    _deferred(done, trace, log)
    assert len(_started(trace)) == 1 and "build restarted" in log[-1], (trace, log)
    assert (tmp_path / "root" / "validator.defer").read_text().split() == [_SHA_B, str(since)]


def test_a_build_that_ended_without_landing_starts_nothing_on_a_busy_lap(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    pending = f"{_SHA_B} {int(time.time()) - 100}\n"
    done, trace, log = _lap(tmp_path, repo, a, b, pending=pending, busy="echo BUSY; exit 0")
    assert "BUSY" in done.stdout and not _started(trace), trace


def test_a_build_that_cannot_restart_installs_within_the_bound(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    pending = f"{_SHA_B} {int(time.time()) - 100}\n"
    done, trace, log = _lap(tmp_path, repo, a, b, pending=pending, env={"START_RC": "1"})
    _applied(done, trace, log, tmp_path, b)
    assert "did not restart" in done.stderr


def test_a_busy_lap_starts_no_build(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    done, trace, log = _lap(tmp_path, repo, a, b, busy="echo BUSY; exit 0")
    assert "BUSY" in done.stdout and not _started(trace), trace
    assert not (tmp_path / "root" / "validator.defer").exists()
    assert not any(ln.startswith("stop") for ln in trace), "the timer is left alone"
    # The same lap on an idle box starts it.
    idle = tmp_path / "idle"
    idle.mkdir()
    assert len(_started(_lap(idle, repo, a, b)[1])) == 1


def test_a_recovery_hold_starts_no_build(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    held = _health(held=True, state="recovering", age=20)
    done, trace, log = _lap(tmp_path, repo, a, b, health=[_health(), held])
    assert "before the install" in log[-1] and not _started(trace), (trace, log)
    idle = tmp_path / "idle"
    idle.mkdir()
    assert len(_started(_lap(idle, repo, a, b)[1])) == 1


def test_no_validator_decision_comes_after_the_install_starts():
    """The wait is decided on the lap before the install: no look at the validator follows the first step that
    changes the broker's code, and the build starts only after every idle, window and recovery deferral."""
    text = (_DEPLOY / "tt-device-autoupdate.sh").read_text()
    start = text.index("\nvalidator_start\n")
    for step in (
        "trap au_exit EXIT\n",
        "REQUIRED_STAGES=(",
        '"$VENV/bin/pip" install',
        'bash "$clone/deploy/apply-host-config.sh"',
    ):
        assert start < text.index(step), step
    for gate in ('busy_gate "under the dispatch hold"', "await_handover\n", "if recovery_gate; then"):
        assert text.index(gate) < start, gate
    after = text[start + len("\nvalidator_start\n") :]
    for call in ("validator_wait", "validator_start", "validator_defer", "validator_build"):
        assert call not in after, call


def test_only_the_start_runs_a_build():
    text = (_DEPLOY / "tt-device-autoupdate.sh").read_text()
    assert text.count("systemd-run ") == 1
    assert text.index("systemd-run ") < text.index("validator_start() {")
