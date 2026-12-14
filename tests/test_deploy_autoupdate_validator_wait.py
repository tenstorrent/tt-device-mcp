# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Autoupdate does not restart into a build whose pinned validator is not built yet (spec 08 I35).

A pin change restarts the broker onto a startup fabric check that runs the tool under validator/current,
which the build moves only when it has finished. So the lap defers until `current` is in a build slot of the
new key, bounded, never on a rollback, and never when the pin did not change; a lap after the one that
started the build defers before the busy gates. The gates and the restart tail run for real, cut from the
script, with a real clone of commits and the real install-fabric-validator.sh answering `--key`.
"""

import shutil
import subprocess
import time
from pathlib import Path

import pytest

from tests.test_deploy_autoupdate_recovery_defer import _apply, _health, _tail  # noqa: F401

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


def _lap(tmp_path, repo, old, new, *, env=None, rollback=0, pending=None, stand_ins="", **kw):
    vroot = _stage(tmp_path)
    if pending is not None:
        (tmp_path / "root" / "validator.defer").write_text(pending)
    stand_in = (
        f"clone={repo}\ninstalled_sha={old}; remote_sha={new}; rollback={rollback}; bad_sha=\n"
        f"BAD_HEAD={tmp_path}/bad-head; ROLLBACK_REQUEST={tmp_path}/rollback-request\n"
    )
    env = {"TTDEV_VALIDATOR_ROOT": str(vroot), **(env or {})}
    return _apply(tmp_path, health=[_health()], env=env, stand_ins=stand_in + stand_ins, **kw)


def _deferred(done, trace, log):
    assert done.returncode == 0, done.stderr
    assert "restart" not in trace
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
    # The build lands: the next lap restarts and clears the clock.
    _build(tmp_path / "validator")
    done, trace, log = _lap(tmp_path, repo, a, b)
    _applied(done, trace, log, tmp_path, b)
    assert not (tmp_path / "root" / "validator.defer").exists()


def test_the_second_build_slot_counts_as_built(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    _build(_stage(tmp_path), slot=".build")
    _applied(*_lap(tmp_path, repo, a, b), tmp_path, b)


def test_a_build_that_has_not_moved_current_is_not_built_yet(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    vroot = _stage(tmp_path)
    _build(vroot, key=_SHA_A)  # the previous pin is live
    _build(vroot, slot=".build", flipped=False)  # the new pin's tools are in place, the flip is not
    _deferred(*_lap(tmp_path, repo, a, b))


def test_a_lap_after_the_build_started_defers_before_any_gate(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    done, trace, log = _lap(tmp_path, repo, a, b, pending=f"{_SHA_B} {int(time.time())}\n")
    _deferred(done, trace, log)
    assert "INSTALLED" not in done.stdout, "the install ran under a hold the lap then dropped"
    (tmp_path / "root" / "validator.defer").unlink()
    done, trace, log = _lap(tmp_path, repo, a, b)
    assert "INSTALLED" in done.stdout, "the first lap installs, which starts the build"
    _deferred(done, trace, log)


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
    assert "still not built after" in done.stderr
    assert not (tmp_path / "root" / "validator.defer").exists()


def test_the_wait_is_counted_from_the_first_deferral_of_that_key(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    since = int(time.time()) - 100
    done, trace, log = _lap(
        tmp_path, repo, a, b, pending=f"{_SHA_B} {since}\n", env={"TTDEV_VALIDATOR_WAIT_SEC": "600"}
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


def test_a_handover_is_not_taken_while_the_new_pin_is_unbuilt(tmp_path):
    repo, (a, b, _) = _clone(tmp_path)
    done, trace, log = _lap(tmp_path, repo, a, b, **_HANDOVER)
    assert "DEFER before the handover" in done.stdout and "HANDOVER" not in done.stdout, done.stdout
    assert "INSTALLED" not in done.stdout and "restart" not in trace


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


def test_a_lap_that_finds_the_box_current_drops_the_clock():
    text = (_DEPLOY / "tt-device-autoupdate.sh").read_text()
    current = text[text.index('if [ "$installed_sha" = "$remote_sha" ]; then') :][:600]
    assert 'rm -f "$ROOT/validator.defer"' in current


def test_the_defer_starts_and_stops_nothing():
    text = (_DEPLOY / "tt-device-autoupdate.sh").read_text()
    gate = text[text.index("# A pin change (spec 08 I35)") : text.index("# Once a lap has recorded the wait")]
    code = "\n".join(ln for ln in gate.splitlines() if not ln.lstrip().startswith("#"))
    for word in ("fabric-check", "systemctl", "kill", "hold_write", "reset"):
        assert word not in code, word
