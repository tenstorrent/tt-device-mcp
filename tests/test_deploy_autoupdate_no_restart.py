# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Spec 08 I29: an update that changes no file the broker uses moves the tree and installed.sha
without restarting the broker.

Every restart reruns the full startup check, fabric pass included, so a push that changes only
docs, tests or CI config is a restart for nothing. The allowlist is explicit and fail-safe: any
other path, a diff that cannot be computed, a clone not at the installed sha or a broker that is
not healthy restarts as before. The rate limit (I21) and the idle gate (I24) still gate the lap.

Each lap below runs the script's own lines, from the installed-sha read to its end, against a real
git clone in tmp_path, with systemd, pip, the staging `install` and the host-config apply stubbed
to record what ran.
"""

import json
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from tests.deploy_helpers import LAP_STAND_INS, _clock, _own_window

# Fork-heavy deploy-script laps: one xdist worker runs them all (conftest: --dist loadgroup).
pytestmark = pytest.mark.xdist_group("forks")

_SCRIPT = Path(__file__).resolve().parent.parent / "deploy" / "tt-device-autoupdate.sh"
_HEALTHY = '{"status":"ok","held":false,"fsm_state":"healthy","fsm_why":null}'
_HELD = '{"status":"ok","held":true,"held_reason":"fabric check failed","fsm_state":"recovering","fsm_why":"x"}'
_GIT_ENV = {
    "PATH": "/usr/bin:/bin",
    "GIT_CONFIG_NOSYSTEM": "1",
    "GIT_AUTHOR_NAME": "t",
    "GIT_AUTHOR_EMAIL": "t@example.com",
    "GIT_COMMITTER_NAME": "t",
    "GIT_COMMITTER_EMAIL": "t@example.com",
    # No background `git maintenance run --auto` after each fixture commit: a fork per commit.
    "GIT_CONFIG_COUNT": "2",
    "GIT_CONFIG_KEY_0": "maintenance.auto",
    "GIT_CONFIG_VALUE_0": "false",
    "GIT_CONFIG_KEY_1": "gc.auto",
    "GIT_CONFIG_VALUE_1": "0",
}


def _git(repo, *args):
    env = {**_GIT_ENV, "HOME": str(repo.parent)}
    return subprocess.run(
        ["git", "-C", str(repo), *args], capture_output=True, text=True, env=env, check=True
    ).stdout.strip()


def _commit(repo, files):
    for rel, body in files.items():
        f = repo / rel
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(body)
        if rel.endswith(".sh"):
            f.chmod(0o755)
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", "c")
    return _git(repo, "rev-parse", "HEAD")


_BASE = {
    "README.md": "readme\n",
    "pyproject.toml": "[project]\nname='x'\n",
    "src/tt_device_mcp/server.py": "x = 1\n",
    "src/tt_device_mcp/health/gate.py": "g = 1\n",
    "deploy/apply-host-config.sh": "#!/bin/sh\n",
    "deploy/tt-device-autoupdate.sh": "#!/bin/sh\n# v1\n",
    "deploy/tt-device-fabric-check.sh": "#!/bin/sh\n",
    "deploy/tt-device-reconcile.sh": "#!/bin/sh\n",
    "deploy/tt-device-client-setup.sh": "#!/bin/sh\n",
    "deploy/tt-device-eth-heartbeat-probe.py": "\n",
    "deploy/fabric-validator.pin": "PIN=1\n",
    "specs/08-deployment.md": "spec\n",
    "tests/test_x.py": "def test(): pass\n",
    ".github/workflows/ci.yml": "on: push\n",
}


@pytest.fixture(scope="module")
def _base_clone(tmp_path_factory):
    """The base commit, built once per module: each test copies it rather than re-running git."""
    clone = tmp_path_factory.mktemp("base") / "src"
    clone.mkdir()
    _git(clone, "init", "-q", "-b", "main")
    return clone, _commit(clone, _BASE)


@pytest.fixture
def box(tmp_path, _base_clone):
    """A clone at the installed sha, and the box state around it."""
    clone = tmp_path / "root" / "src"
    shutil.copytree(_base_clone[0], clone, symlinks=True)
    installed = _base_clone[1]
    (tmp_path / "root" / "installed.sha").write_text(installed + "\n")
    eth = tmp_path / "root" / "eth-venv" / "bin" / "python"
    eth.parent.mkdir(parents=True)
    eth.write_text("#!/bin/sh\nexit 0\n")
    eth.chmod(0o755)
    pip = tmp_path / "venv" / "bin" / "pip"
    pip.parent.mkdir(parents=True)
    pip.write_text(f"#!/bin/sh\necho pip >> {tmp_path / 'trace'}\n")
    pip.chmod(0o755)
    (tmp_path / "logs" / "queued").mkdir(parents=True)
    (tmp_path / "run").mkdir()
    return {"tmp": tmp_path, "clone": clone, "installed": installed}


def _lap(box, sha, *, now=10_000, health=_HEALTHY, job_polls=0, stand_ins=""):
    """One lap that has just resolved `sha`. `job_polls`: a running job scope that ends after that
    many drain polls. Returns (completed process, trace lines, events)."""
    tmp = box["tmp"]
    root = tmp / "root"
    trace = tmp / "trace"
    polls = tmp / "polls"
    text = _SCRIPT.read_text()
    body = text[text.index("# Read as $(cat) would") :]
    for old, new in (
        ("INHIBIT=/run/tt-device-broker/device-op.lock\n", f"INHIBIT={tmp / 'device-op.lock'}\n"),
        ("for p in /proc/[0-9]*; do", f"for p in {tmp}/proc/[0-9]*; do"),
    ):
        assert body.count(old) == 1, old
        body = body.replace(old, new)
    prelude = f"""set -u
HOLD={tmp / 'run' / 'dispatch-hold'}; IDLE_CMD=""; idle_verdict=""
ROOT={root}; CLONE={root}/src; clone={root}/src; STATE={root}/installed.sha; READY={root}/update-ready; VENV={tmp}/venv
BR=main; src_desc=test; TT_DEVICE_MCP_HEALTH_DIR={root}
remote_sha={sha}
log() {{  # "$* $(cat "$STATE")", read without a fork
    local _s=""
    if [ -f "$STATE" ] && [ -r "$STATE" ]; then
        IFS= read -r -d '' _s < "$STATE"
        while [[ $_s == *$'\n' ]]; do _s=${{_s%$'\n'}}; done
    else
        _s=$(cat "$STATE")
    fi
    echo "$* $_s" >> {trace}
}}
date() {{ echo {now}; }}
{_clock(text)}au_now() {{ printf -v "$1" %s {now}; }}
chmod() {{ :; }}
ls() {{ :; }}
pgrep() {{ :; }}
install() {{ log "stage $3"; }}
bash() {{ log "host-config"; }}
sleep() {{ log "sleep"; echo x >> {polls}; }}
job_running() {{  # fewer than {job_polls} lines in {polls}, counted without cat | wc
    local _n=0 _l
    if [ -f {polls} ]; then while IFS= read -r _l; do _n=$((_n + 1)); done < {polls}; fi
    [ "$_n" -lt {job_polls} ]
}}
systemctl() {{
    case "$*" in
        restart*) log restart ;;
        is-active*) echo active ;;
        show*NRestarts*) echo 0 ;;
        show*MainPID*) echo 4242 ;;
        show*ActiveEnterTimestampMonotonic*) echo "" ;;
        *list-units*ttdev-job-*) job_running && echo "ttdev-job-1.scope loaded active running" ;;
    esac
}}
curl() {{ printf '%s' '{health}'; }}
WINDOW_ONLY=0; outside_window() {{ false; }}
{LAP_STAND_INS}{stand_ins}
"""
    run_env = {
        **_GIT_ENV,
        "HOME": str(tmp),
        "TTDEV_HOLD_SETTLE_SEC": "0",
        "TTDEV_APPLY_QUIET_SEC": "0",
        "TTDEV_APPLY_STAGGER_SEC": "0",
        "TTDEV_LOG_DIR": str(tmp / "logs"),
    }
    done = subprocess.run(["bash", "-c", prelude + body], capture_output=True, text=True, env=run_env, timeout=60)
    lines = trace.read_text().splitlines() if trace.exists() else []
    trace.unlink(missing_ok=True)
    events_file = root / "health_events.jsonl"
    events = [json.loads(x) for x in events_file.read_text().splitlines()] if events_file.exists() else []
    return done, lines, events


def _installed(box):
    return (box["tmp"] / "root" / "installed.sha").read_text().strip()


def _head(box):
    return _git(box["clone"], "rev-parse", "HEAD")


def _restarts(lines):
    return [x for x in lines if x.startswith("restart")]


def _push(box, files):
    """A new commit on top of the clone's HEAD, the clone and its worktree left as they were, as a
    fetch leaves them. One `git fast-import` writes it, not an add/commit/rev-parse/reset each."""
    clone = box["clone"]
    marks = clone.parent / "push.marks"
    cmds = [b"commit refs/test/push\nmark :1\ncommitter t <t@example.com> 1700000000 +0000\ndata 1\nc\nfrom HEAD^0\n"]
    for rel, body in files.items():
        data = body.encode()
        mode = b"100755" if rel.endswith(".sh") else b"100644"
        cmds.append(b"M %s inline %s\ndata %d\n%s\n" % (mode, rel.encode(), len(data), data))
    env = {**_GIT_ENV, "HOME": str(clone.parent)}
    subprocess.run(
        [
            "git",
            "-C",
            str(clone),
            "-c",
            "fastimport.unpackLimit=1",
            "fast-import",
            "--quiet",
            "--force",
            f"--export-marks={marks}",
        ],
        input=b"".join(cmds),
        capture_output=True,
        env=env,
        check=True,
    )
    (sha,) = [line.split()[1] for line in marks.read_text().splitlines() if line.startswith(":1 ")]
    return sha


def test_a_docs_tests_and_ci_only_update_moves_the_tree_and_installed_sha_with_no_restart(box):
    new = _push(
        box,
        {
            "README.md": "readme 2\n",
            "specs/08-deployment.md": "spec 2\n",
            "deploy/README.md": "deploy docs\n",
            "docs/guide.md": "guide\n",
            "tests/test_x.py": "def test(): assert 1\n",
            ".github/workflows/ci.yml": "on: [push]\n",
        },
    )
    done, lines, events = _lap(box, new)
    assert done.returncode == 0, done.stderr
    assert _restarts(lines) == [], lines
    # Nothing installed, staged, drained or applied: none of it changed, and no hold was taken.
    assert lines == [], lines
    assert _installed(box) == new == _head(box)
    assert "broker not restarted" in done.stderr, done.stderr
    assert not (box["tmp"] / "root" / "last-apply").exists(), "a no-restart apply moved the rate limit"
    # The decision log (I22) records it as an apply, with both shas and no restart.
    (logged,) = (box["tmp"] / "logs" / "autoupdate.log").read_text().splitlines()
    assert "decision=applied" in logged and "no restart" in logged, logged
    assert f"old={box['installed']}" in logged and f"new={new}" in logged, logged
    (ev,) = events
    assert ev["kind"] == "autoupdate_applied_no_restart"
    assert ev["from_sha"] == box["installed"] and ev["to_sha"] == new
    assert sorted(ev["changed_paths"]) == sorted(
        [
            ".github/workflows/ci.yml",
            "README.md",
            "deploy/README.md",
            "docs/guide.md",
            "specs/08-deployment.md",
            "tests/test_x.py",
        ]
    )
    # The next lap finds it current and does nothing.
    done, lines, events = _lap(box, new)
    assert done.returncode == 0 and lines == [] and len(events) == 1, (done.stderr, lines)


def test_a_mixed_update_restarts(box):
    new = _push(box, {"README.md": "readme 2\n", "src/tt_device_mcp/server.py": "x = 2\n"})
    done, lines, events = _lap(box, new)
    assert done.returncode == 0, done.stderr
    assert "restart needed: changes src/tt_device_mcp/server.py" in done.stderr, done.stderr
    assert _restarts(lines) == [f"restart {new}"], lines
    assert "pip" in lines and f"host-config {box['installed']}" in lines, lines
    assert _installed(box) == new == _head(box)
    assert [e["kind"] for e in events] == ["autoupdate_apply"]


@pytest.mark.parametrize(
    "path",
    [
        "src/tt_device_mcp/health/gate.py",  # health check
        "src/tt_device_mcp/server.py",  # package code
        "src/tt_device_mcp/notes.md",  # package data: never by extension
        "deploy/tt-device-fabric-check.sh",  # staged script the fabric check runs
        "deploy/fabric-validator.pin",  # validator pin
        "deploy/tt-device-broker.service",  # systemd unit, new file
        "pyproject.toml",  # dependencies
        "requirements.txt",  # dependencies
        "deploy/tt-device-reconcile.sh",  # a sibling staged script reconcile runs
        "deploy/tt-device-autoupdate.sh.new",  # not the updater: the match is exact
        "install.sh",  # unknown top-level file
    ],
)
def test_an_update_touching_anything_the_broker_uses_restarts(box, path):
    new = _push(box, {"docs/guide.md": "g\n", path: "changed\n"})
    done, lines, events = _lap(box, new)
    assert done.returncode == 0, done.stderr
    assert f"restart needed: changes {path}" in done.stderr, done.stderr
    assert _restarts(lines) == [f"restart {new}"], lines
    assert "host-config" in " ".join(lines)
    assert [e["kind"] for e in events] == ["autoupdate_apply"]


_UPDATER = "deploy/tt-device-autoupdate.sh"
# Stages for real, so the test can read what landed in $ROOT.
_REAL_INSTALL = 'install() { command install "$@" && log "stage $3"; }'


def test_an_updater_only_update_stages_the_new_updater_and_does_not_restart(box):
    """No broker process reads the updater: the reconcile timer runs its staged copy. So a change
    to it is staged, before installed.sha moves, and the broker is not restarted."""
    new = _push(box, {_UPDATER: "#!/bin/sh\n# v2\n"})
    done, lines, events = _lap(box, new, stand_ins=_REAL_INSTALL)
    assert done.returncode == 0, done.stderr
    assert _restarts(lines) == [], lines
    # Only the updater is staged, and it is staged while installed.sha still names the old sha.
    assert lines == [f"stage {box['clone']}/{_UPDATER} {box['installed']}"], lines
    assert (box["tmp"] / "root" / "autoupdate.sh").read_text() == "#!/bin/sh\n# v2\n"
    assert _installed(box) == new == _head(box)
    assert "broker not restarted; staged the new autoupdate.sh" in done.stderr, done.stderr
    assert not (box["tmp"] / "root" / "last-apply").exists(), "a no-restart apply moved the rate limit"
    (logged,) = (box["tmp"] / "logs" / "autoupdate.log").read_text().splitlines()
    assert "decision=applied" in logged and "no restart" in logged and "staged the new autoupdate.sh" in logged
    (ev,) = events
    assert ev["kind"] == "autoupdate_applied_no_restart" and ev["changed_paths"] == [_UPDATER]
    done, lines, events = _lap(box, new)
    assert done.returncode == 0 and lines == [] and len(events) == 1, (done.stderr, lines)


def test_an_updater_and_tests_update_does_not_restart(box):
    """The shape of a fork-light updater release: the script and its tests, nothing else."""
    new = _push(box, {_UPDATER: "#!/bin/sh\n# v2\n", "tests/test_x.py": "def test(): assert 2\n"})
    done, lines, events = _lap(box, new)
    assert done.returncode == 0, done.stderr
    assert _restarts(lines) == [] and "pip" not in lines, lines
    assert [x for x in lines if x.startswith("stage")] == [f"stage {box['clone']}/{_UPDATER} {box['installed']}"]
    assert _installed(box) == new
    (ev,) = events
    assert sorted(ev["changed_paths"]) == sorted([_UPDATER, "tests/test_x.py"])


def test_a_docs_only_update_stages_nothing(box):
    new = _push(box, {"docs/guide.md": "g\n"})
    done, lines, _ = _lap(box, new)
    assert done.returncode == 0, done.stderr
    assert lines == [], lines
    assert "staged" not in done.stderr and _installed(box) == new


def test_a_failed_updater_stage_leaves_installed_sha_and_the_next_lap_restarts(box):
    new = _push(box, {_UPDATER: "#!/bin/sh\n# v2\n"})
    done, lines, events = _lap(box, new, stand_ins="install() { return 1; }")
    assert done.returncode == 1, done.stderr
    assert "staging autoupdate.sh failed" in done.stderr, done.stderr
    assert _restarts(lines) == [] and events == [], lines
    assert _installed(box) == box["installed"] and _head(box) == new
    assert "decision=failed" in (box["tmp"] / "logs" / "autoupdate.log").read_text()
    # The clone is now ahead of installed.sha: the next lap takes the full apply and restart.
    done, lines, events = _lap(box, new)
    assert done.returncode == 0, done.stderr
    assert "restart needed: the clone is at" in done.stderr, done.stderr
    assert _restarts(lines) == [f"restart {new}"] and _installed(box) == new


@pytest.mark.parametrize(
    "path",
    [
        "src/tt_device_mcp/server.py",  # broker module
        "deploy/apply-host-config.sh",  # host config
        "deploy/tt-device-broker.service",  # systemd unit
        "deploy/fabric-validator.pin",  # validator
        "pyproject.toml",  # packaging
    ],
)
def test_an_updater_change_with_anything_the_broker_uses_restarts(box, path):
    new = _push(box, {_UPDATER: "#!/bin/sh\n# v2\n", path: "changed\n"})
    done, lines, events = _lap(box, new)
    assert done.returncode == 0, done.stderr
    assert f"restart needed: changes {path}" in done.stderr, done.stderr
    assert _restarts(lines) == [f"restart {new}"], lines
    assert "pip" in lines and f"stage {box['clone']}/{_UPDATER} {box['installed']}" in lines, lines
    assert _installed(box) == new
    assert [e["kind"] for e in events] == ["autoupdate_apply"]


def test_an_updater_change_with_an_unknown_installed_sha_restarts(box):
    new = _push(box, {_UPDATER: "#!/bin/sh\n# v2\n"})
    (box["tmp"] / "root" / "installed.sha").write_text("")
    done, lines, _ = _lap(box, new)
    assert done.returncode == 0, done.stderr
    assert "restart needed: installed sha '' is not a commit" in done.stderr, done.stderr
    assert _restarts(lines) == [f"restart {new}"], lines


def test_an_updater_change_whose_diff_fails_restarts(box):
    new = _push(box, {_UPDATER: "#!/bin/sh\n# v2\n"})
    fail_diff = 'git() { case " $* " in *" diff "*) return 128 ;; esac; command git "$@"; }'
    done, lines, _ = _lap(box, new, stand_ins=fail_diff)
    assert done.returncode == 0, done.stderr
    assert "restart needed: cannot diff" in done.stderr, done.stderr
    assert _restarts(lines) == [f"restart {new}"], lines


def test_a_diff_that_cannot_be_computed_restarts(box):
    new = _push(box, {"docs/guide.md": "g\n"})
    fail_diff = 'git() { case " $* " in *" diff "*) return 128 ;; esac; command git "$@"; }'
    done, lines, _ = _lap(box, new, stand_ins=fail_diff)
    assert done.returncode == 0, done.stderr
    assert "restart needed: cannot diff" in done.stderr, done.stderr
    assert _restarts(lines) == [f"restart {new}"], lines


@pytest.mark.parametrize("installed", ["", "not-a-sha", "--output=/tmp/x"])
def test_an_unreadable_installed_sha_restarts(box, installed):
    new = _push(box, {"docs/guide.md": "g\n"})
    (box["tmp"] / "root" / "installed.sha").write_text(installed + "\n" if installed else "")
    done, lines, _ = _lap(box, new)
    assert done.returncode == 0, done.stderr
    assert "is not a commit" in done.stderr, done.stderr
    assert _restarts(lines) == [f"restart {new}"], lines


def test_a_clone_left_ahead_by_an_unfinished_apply_restarts(box):
    # An earlier lap reset the clone to `mid` (a code change) and stopped before installed.sha: the
    # venv may already hold `mid`'s code. A docs-only step on top of it must not skip the restart.
    mid = _commit(box["clone"], {"src/tt_device_mcp/server.py": "x = 3\n"})
    new = _commit(box["clone"], {"docs/guide.md": "g\n"})
    _git(box["clone"], "reset", "-q", "--hard", mid)
    done, lines, _ = _lap(box, new)
    assert done.returncode == 0, done.stderr
    assert "restart needed: the clone is at" in done.stderr, done.stderr
    assert _restarts(lines) == [f"restart {new}"], lines


def test_a_broker_that_is_not_healthy_still_gets_its_restart(box):
    new = _push(box, {"docs/guide.md": "g\n"})
    done, lines, _ = _lap(box, new, health=_HELD)
    assert done.returncode == 0, done.stderr
    assert "restart needed: the broker holds the device" in done.stderr, done.stderr
    assert _restarts(lines) == [f"restart {new}"], lines


def test_the_rate_limit_still_gates_a_no_restart_apply(box):
    new = _push(box, {"docs/guide.md": "g\n"})
    (box["tmp"] / "root" / "last-apply").write_text("10000\n")
    done, lines, events = _lap(box, new, now=10_060)
    assert done.returncode == 0, done.stderr
    assert "rate-limited" in done.stderr and "(min 1800s)" in done.stderr, done.stderr
    assert _installed(box) == box["installed"] == _head(box) and events == [] and lines == []
    done, lines, events = _lap(box, new, now=11_800)
    assert done.returncode == 0, done.stderr
    assert _installed(box) == new == _head(box) and _restarts(lines) == []
    assert [e["kind"] for e in events] == ["autoupdate_applied_no_restart"]
    assert (box["tmp"] / "root" / "last-apply").read_text().strip() == "10000"


def test_a_no_restart_apply_does_not_drain_a_running_job(box):
    """The no-restart decision comes before the device-op bar and the dispatch hold: a job
    running on the device is left alone, and the tree and installed.sha move at once."""
    new = _push(box, {"docs/guide.md": "g\n"})
    done, lines, events = _lap(box, new, job_polls=3)
    assert done.returncode == 0, done.stderr
    assert "draining" not in done.stderr and "drained after" not in done.stderr, done.stderr
    assert "no drain" in done.stderr, done.stderr
    assert [x for x in lines if x.startswith("sleep")] == [], lines
    assert _installed(box) == new and _restarts(lines) == []
    (ev,) = events
    assert ev["kind"] == "autoupdate_applied_no_restart"
    assert "idle" not in ev and "drained_s" not in ev, ev


def test_a_pre_commit_config_only_update_does_not_restart(box):
    new = _push(box, {".pre-commit-config.yaml": "repos: []\n", "tests/test_x.py": "def test(): assert 3\n"})
    done, lines, events = _lap(box, new, job_polls=3)
    assert done.returncode == 0, done.stderr
    assert _restarts(lines) == [] and lines == [], lines
    assert _installed(box) == new == _head(box)
    (ev,) = events
    assert ev["kind"] == "autoupdate_applied_no_restart"


def test_a_restart_names_every_runtime_path_it_saw(box):
    """The log names all the runtime paths that forced the restart, not the first in sort order."""
    new = _push(
        box,
        {".pre-commit-config.yaml": "repos: []\n", "pyproject.toml": "x\n", "src/tt_device_mcp/a.py": "a\n"},
    )
    done, lines, _ = _lap(box, new)
    assert done.returncode == 0, done.stderr
    assert "restart needed: changes pyproject.toml, src/tt_device_mcp/a.py\n" in done.stderr, done.stderr
    assert _restarts(lines) == [f"restart {new}"], lines
    logged = (box["tmp"] / "logs" / "autoupdate.log").read_text()
    assert "restart needed: changes pyproject.toml, src/tt_device_mcp/a.py" in logged, logged


def test_a_restart_caps_the_runtime_path_list(box):
    files = {f"src/tt_device_mcp/m{i:02d}.py": f"{i}\n" for i in range(23)}
    new = _push(box, files)
    done, _, _ = _lap(box, new)
    assert done.returncode == 0, done.stderr
    (line,) = [x for x in done.stderr.splitlines() if x.startswith("autoupdate: restart needed:")]
    assert line.endswith("src/tt_device_mcp/m19.py and 3 more"), line
    assert "m20.py" not in line


def test_the_allowlist_is_the_one_the_spec_names():
    text = _SCRIPT.read_text()
    allow = "docs/*|tests/*|.github/*|*.md|.pre-commit-config.yaml|deploy/tt-device-autoupdate.sh) continue ;;"
    assert allow in text
    i = text.index("src/*) ;;")
    assert i < text.index(allow), "src/ must be refused before *.md matches"


def test_a_no_restart_apply_clears_the_recovery_deferral_clock(box):
    """Spec 08 I23: $ROOT/recovery.defer clocks an update not yet applied."""
    (box["tmp"] / "venv" / "bin" / "python").symlink_to(sys.executable)  # broker_hold parses /health
    marker = box["tmp"] / "root" / "recovery.defer"
    log = box["tmp"] / "logs" / "autoupdate.log"

    def held(age):
        return '{"status":"degraded","held":true,"fsm_state":"recovering","held_age_sec":%d}' % age

    docs = _push(box, {"docs/guide.md": "g\n"})
    done, lines, _ = _lap(box, docs, now=10_000, health=held(30))
    assert done.returncode == 0 and "deferring" in done.stderr, done.stderr
    assert marker.exists() and _installed(box) == box["installed"] and lines == []

    done, lines, _ = _lap(box, docs, now=10_300)
    assert done.returncode == 0 and "broker not restarted" in done.stderr, done.stderr
    assert _installed(box) == docs and _restarts(lines) == []
    assert not marker.exists(), "the applied update's deferral clock outlived it"

    box["installed"] = docs
    code = _push(box, {"src/tt_device_mcp/server.py": "x = 2\n"})
    done, lines, _ = _lap(box, code, now=200_000, health=held(30))
    assert done.returncode == 0, done.stderr
    assert _restarts(lines) == [] and _installed(box) == docs, (done.stderr, lines)
    assert "decision=deferred" in log.read_text().splitlines()[-1], log.read_text()
    assert marker.read_text().split() == [code, "200000"]


def _window_only(tmp, *, window, idle_cmd=""):
    """The script's window block as stand-ins, with the setting on and the window file present or not."""
    text = _SCRIPT.read_text()
    block = _own_window(text[text.index("# The serving owner's window") : text.index("# The clock: whole seconds")])
    block = block.replace("HOLD=/run/tt-device-broker/dispatch-hold\n", f"HOLD={tmp / 'run' / 'dispatch-hold'}\n")
    (tmp / "run").mkdir(exist_ok=True)
    win = tmp / "update-window"
    if window:
        win.write_text("")
    return block + f"WINDOW_FILE={win}; WINDOW_ONLY=1; IDLE_CMD={shlex.quote(idle_cmd)}\n"


def test_window_only_a_no_restart_apply_waits_for_the_window(box):
    """Spec 08 I24: moving the tree and installed.sha is an install, so with the window-only setting a
    closed window defers it, and an open one applies it as before."""
    new = _push(box, {"docs/guide.md": "g\n"})
    done, lines, events = _lap(box, new, stand_ins=_window_only(box["tmp"], window=False))
    assert done.returncode == 0, done.stderr
    assert _installed(box) == box["installed"] == _head(box) and events == [] and lines == []
    log = (box["tmp"] / "logs" / "autoupdate.log").read_text()
    assert "deferred" in log and "outside the owner's update window" in log, log
    assert not (box["tmp"] / "root" / "update-ready").exists()
    done, lines, events = _lap(box, new, stand_ins=_window_only(box["tmp"], window=True))
    assert done.returncode == 0, done.stderr
    assert _installed(box) == new == _head(box) and _restarts(lines) == []
    assert [e["kind"] for e in events] == ["autoupdate_applied_no_restart"]


def test_window_only_a_broken_broker_still_waits_for_the_window(box):
    """A broker that holds the device skips the rate limit (I21), never the owner's window; the retry inside it applies."""
    new = _push(box, {"src/tt_device_mcp/server.py": "x = 2\n"})
    (box["tmp"] / "root" / "last-apply").write_text("9990\n")
    done, lines, events = _lap(box, new, health=_HELD, stand_ins=_window_only(box["tmp"], window=False))
    assert done.returncode == 0 and "rate limit skipped" in done.stderr, done.stderr
    assert lines == [] and events == [] and _installed(box) == box["installed"] == _head(box), lines
    assert "outside the owner's update window" in (box["tmp"] / "logs" / "autoupdate.log").read_text()
    done, lines, _ = _lap(box, new, health=_HELD, stand_ins=_window_only(box["tmp"], window=True))
    assert len(_restarts(lines)) == 1 and _installed(box) == new, (done.stderr, lines)


@pytest.mark.parametrize("idle_exit, applies", [(1, False), (0, True)], ids=["worker back", "worker idle"])
def test_window_only_a_no_restart_apply_also_asks_the_idle_command(box, idle_exit, applies):
    """Spec 08 I24: with the window file present the no-restart apply still waits for the idle command, so a
    returned worker (idle command failing) sees no tree move and no installed.sha change."""
    new = _push(box, {"docs/guide.md": "g\n"})
    stand_ins = _window_only(box["tmp"], window=True, idle_cmd=f"exit {idle_exit}")
    done, lines, events = _lap(box, new, stand_ins=stand_ins)
    assert done.returncode == 0, done.stderr
    if applies:
        assert _installed(box) == new == _head(box) and _restarts(lines) == []
        return
    assert _installed(box) == box["installed"] == _head(box) and events == [] and lines == []
    log = (box["tmp"] / "logs" / "autoupdate.log").read_text()
    assert "deferred" in log and "the idle command exited 1" in log, log
