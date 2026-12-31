# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Spec 08 I26/I27: an install never takes the venv or the validator away from a live broker.

The installer pieces run against a temp root with stub python/pip/tt-smi/git/cmake on PATH. Every
stub, and every rm/mv/ln the scripts run, first and last checks a fake live consumer: each path a
running broker resolves (``$R/venv/bin/python``, ``validator/current/<binary>``) that existed at
the start must still exist. A step that removes one logs MISSING.
"""

import hashlib
import os
import re
import shutil
import subprocess
import time
from pathlib import Path

import pytest

from tests.deploy_helpers import _own_window, _statements

# Fork-heavy deploy-script laps: one xdist worker runs them all (conftest: --dist loadgroup).
pytestmark = pytest.mark.xdist_group("forks")

_REPO = Path(__file__).resolve().parent.parent
_INSTALLER = _REPO / "deploy" / "install-tt-device-broker.sh"
_VENV_LIB = _REPO / "deploy" / "broker-venv.sh"
_VALIDATOR = _REPO / "deploy" / "install-fabric-validator.sh"
_APPLY = _REPO / "deploy" / "apply-host-config.sh"

_BINS = (
    "build/programming_examples/distributed/fabric_open_probe",
    "build/programming_examples/distributed/example_probe",
)

_HOOK = """check_live() {
    local p
    for p in $LIVE_PATHS; do [ -x "$p" ] || echo "MISSING $p at $*" >>"$CHECK_LOG"; done
    echo "step $*" >>"$CHECK_LOG"
}
"""

# Venv stubs: bin/python imports succeed once pip installed the repo; tt-smi --help exits TTSMI_HELP_RC.
_VENV_PY = """#!/bin/bash
. "$HOOK"; check_live "venv-python $*"
[ -e "${0%/*}/../.installed" ]
"""
_VENV_PIP = """#!/bin/bash
. "$HOOK"; check_live "pip $*"
d="${0%/*}/.."
case "$1" in
    install) case "$*" in *--upgrade*) ;; *) touch "$d/.installed" ;; esac ;;
    wheel) while [ $# -gt 1 ]; do [ "$1" = -w ] && mkdir -p "$2"; shift; done ;;
esac
check_live "after pip $*"
"""
_VENV_TTSMI = """#!/bin/bash
. "$HOOK"; check_live "tt-smi $*"
exit "${TTSMI_HELP_RC:-0}"
"""


def _wrap(bindir: Path, name: str) -> None:
    real = shutil.which(name)
    (bindir / name).write_text(
        f'#!/bin/bash\n. "$HOOK"; check_live "{name} $*"\n{real} "$@"; rc=$?\ncheck_live "after {name} $*"\nexit $rc\n'
    )
    (bindir / name).chmod(0o700)


def _stub(bindir: Path, name: str, body: str) -> None:
    (bindir / name).write_text(body)
    (bindir / name).chmod(0o700)


def _env(tmp: Path, bindir: Path, live: list[str]) -> dict:
    hook = tmp / "hook.sh"
    hook.write_text(_HOOK)
    env = dict(os.environ)
    env.update(
        PATH=f"{bindir}:{os.environ['PATH']}",
        HOOK=str(hook),
        CHECK_LOG=str(tmp / "check.log"),
        LIVE_PATHS=" ".join(live),
        TTDEV_TT_SMI_PINNED="0",  # the stub pip installs no commit; the pin has its own tests
    )
    return env


def _log(tmp: Path) -> list[str]:
    p = tmp / "check.log"
    return p.read_text().splitlines() if p.exists() else []


def _missing(tmp: Path) -> list[str]:
    return [line for line in _log(tmp) if line.startswith("MISSING")]


# ---------------------------------------------------------------- broker venv (I26)


def _venv_bindir(tmp: Path) -> Path:
    bindir = tmp / "stubs"
    bindir.mkdir()
    _stub(
        bindir,
        "python3",
        '#!/bin/bash\n. "$HOOK"; check_live "python3 $*"\n'
        '[ "$1 $2" = "-m venv" ] || exit 99\n'
        f'mkdir -p "$3/bin"; printf "home = /usr/bin\\n" >"$3/pyvenv.cfg"\n'
        # Each stub written with builtins: a cat per file was three forks per venv build.
        f"IFS= read -r -d '' t <<'EOF' || true\n{_VENV_PY}EOF\nprintf '%s' \"$t\" >\"$3/bin/python\"\n"
        f"IFS= read -r -d '' t <<'EOF' || true\n{_VENV_PIP}EOF\nprintf '%s' \"$t\" >\"$3/bin/pip\"\n"
        f"IFS= read -r -d '' t <<'EOF' || true\n{_VENV_TTSMI}EOF\nprintf '%s' \"$t\" >\"$3/bin/tt-smi\"\n"
        'chmod 755 "$3"/bin/*\ncheck_live "after python3 $*"\n',
    )
    for name in ("rm", "mv", "ln"):
        _wrap(bindir, name)
    return bindir


def _installer_venv_block() -> str:
    """The installer's own venv step, verbatim: from its banner to the next one."""
    text = _INSTALLER.read_text()
    start = text.index('echo "==> build venv')
    return text[start : text.index('echo "==> CLI on PATH"', start)]


def _old_venv(r: Path, name: str) -> Path:
    v = r / name
    (v / "bin").mkdir(parents=True)
    for exe in ("python", "tt-smi"):
        (v / "bin" / exe).write_text("#!/bin/sh\n")
        (v / "bin" / exe).chmod(0o755)
    return v


def _run_venv(tmp: Path, script: str, live: list[str], **extra) -> subprocess.CompletedProcess:
    r, src = tmp / "root", tmp / "src"
    r.mkdir(exist_ok=True)
    src.mkdir(exist_ok=True)
    env = _env(tmp, tmp / "stubs" if (tmp / "stubs").exists() else _venv_bindir(tmp), live)
    env.update(extra)
    body = f'set -euo pipefail\nR="{r}"; REPO="{_REPO}"\n. "{_VENV_LIB}"\n{script}'
    return subprocess.run(["bash", "-c", body], env=env, capture_output=True, text=True, timeout=60)


def _live_venv_paths(r: Path) -> list[str]:
    return [str(r / "venv" / "bin" / "python"), str(r / "venv" / "bin" / "tt-smi")]


def test_installer_venv_step_never_removes_the_live_venv(tmp_path):
    """The installer's venv step, run as it stands, keeps an upgraded host's live venv whole."""
    r = tmp_path / "root"
    _old_venv(r, "venv.old")
    os.symlink("venv.old", r / "venv")
    block = _installer_venv_block().replace('"$REPO"', '"$SRC"')
    res = _run_venv(tmp_path, f'SRC="{tmp_path / "src"}"\n{block}', _live_venv_paths(r))
    assert res.returncode == 0, res.stderr
    assert _missing(tmp_path) == []
    assert os.readlink(r / "venv") == "venv.old", "the step builds beside the live venv; it does not flip it"


def test_fresh_install_builds_verifies_and_links_a_versioned_venv(tmp_path):
    res = _run_venv(tmp_path, 'n="$(venv_build "$R" "$REPO")"; venv_flip "$R" "$n"; echo "$n"', [])
    assert res.returncode == 0, res.stderr
    r = tmp_path / "root"
    new = Path(res.stdout.strip().splitlines()[-1])
    assert new.parent == r and new.name.startswith("venv.")
    assert os.readlink(r / "venv") == new.name, "a relative link, so the unit's $R/venv paths resolve through it"
    assert os.access(r / "venv" / "bin" / "python", os.X_OK)
    steps = _log(tmp_path)
    verify = [s for s in steps if s.startswith("step venv-python -c import") or s.startswith("step tt-smi --help")]
    assert any("tt_device_mcp.server" in s for s in verify)
    assert any("tt_smi" in s for s in verify)
    assert any(s.startswith("step tt-smi --help") for s in verify)


def test_upgrade_keeps_the_live_venv_until_prune(tmp_path):
    r = tmp_path / "root"
    _old_venv(r, "venv.old")
    os.symlink("venv.old", r / "venv")
    _old_venv(r, "eth-venv")
    res = _run_venv(tmp_path, 'n="$(venv_build "$R" "$REPO")"; venv_flip "$R" "$n"; echo "$n"', _live_venv_paths(r))
    assert res.returncode == 0, res.stderr
    assert _missing(tmp_path) == []
    new = Path(res.stdout.strip().splitlines()[-1]).name
    assert os.readlink(r / "venv") == new
    assert (r / "venv.old").is_dir(), "the old venv stays until the restarted broker answers /health"
    res = _run_venv(tmp_path, 'venv_prune "$R"', _live_venv_paths(r))
    assert res.returncode == 0, res.stderr
    assert not (r / "venv.old").exists()
    assert (r / new).is_dir() and (r / "eth-venv").is_dir()
    assert _missing(tmp_path) == []


def test_reinstall_of_the_same_commit_never_builds_over_the_live_venv(tmp_path):
    r = tmp_path / "root"
    res = _run_venv(tmp_path, 'n="$(venv_build "$R" "$REPO")"; venv_flip "$R" "$n"; echo "$n"', [])
    first = Path(res.stdout.strip().splitlines()[-1]).name
    res = _run_venv(tmp_path, 'n="$(venv_build "$R" "$REPO")"; echo "$n"', _live_venv_paths(r))
    assert res.returncode == 0, res.stderr
    second = Path(res.stdout.strip().splitlines()[-1]).name
    assert second != first and os.readlink(r / "venv") == first
    assert _missing(tmp_path) == []


def test_a_venv_that_fails_verification_is_discarded_and_the_live_one_kept(tmp_path):
    r = tmp_path / "root"
    _old_venv(r, "venv.old")
    os.symlink("venv.old", r / "venv")
    res = _run_venv(tmp_path, 'venv_build "$R" "$REPO" && echo built', _live_venv_paths(r), TTSMI_HELP_RC="1")
    assert res.returncode != 0 and "built" not in res.stdout
    assert "tt-smi --help failed" in res.stderr
    assert sorted(p.name for p in r.iterdir()) == ["venv", "venv.old"]
    assert os.readlink(r / "venv") == "venv.old"
    assert _missing(tmp_path) == []


def test_migration_from_a_real_dir_venv_has_only_the_two_rename_gap(tmp_path):
    r = tmp_path / "root"
    _old_venv(r, "venv")
    (r / "venv" / "marker").write_text("legacy")
    res = _run_venv(tmp_path, 'n="$(venv_build "$R" "$REPO")"; venv_flip "$R" "$n"; echo "$n"', _live_venv_paths(r))
    assert res.returncode == 0, res.stderr
    new = Path(res.stdout.strip().splitlines()[-1]).name
    assert (r / "venv").is_symlink() and os.readlink(r / "venv") == new
    assert (r / "venv.legacy" / "marker").read_text() == "legacy"
    # The live paths are absent only after the rename aside and before the link's rename in.
    steps = _log(tmp_path)
    gaps = [i for i, s in enumerate(steps) if s.startswith("MISSING")]
    assert gaps, "the consumer sees the rename-aside gap"
    for i in gaps:
        after = next(s for s in steps[i:] if s.startswith("step "))
        assert (
            after.startswith("step after mv -T") and after.endswith("venv.legacy") or after.startswith("step mv -Tf")
        ), after
    nxt = [s for s in steps if s.startswith("step mv")]
    assert nxt[-1].startswith("step mv -Tf") and nxt[-1].endswith(f"{r}/venv")
    res = _run_venv(tmp_path, 'venv_prune "$R"', _live_venv_paths(r))
    assert not (r / "venv.legacy").exists() and (r / new).is_dir()


def test_installer_flips_before_host_config_and_prunes_after_health():
    stmts = [s for s in _statements(_INSTALLER) if not s.lstrip().startswith("#")]

    def idx(*needles):
        hits = [i for i, s in enumerate(stmts) if all(n in s for n in needles)]
        assert len(hits) == 1, (needles, hits)
        return hits[0]

    assert not [s for s in stmts if 'rm -rf "$R/venv"' in s], "the live venv is never removed in place"
    build = idx("venv_build")
    flip = idx("venv_flip")
    apply = idx("bash", "apply-host-config.sh")
    restart = idx("systemctl restart tt-device-broker")
    health_fail = idx("BROKER_UP", "exit 1")
    prune = idx("venv_prune")
    assert build < flip < apply < restart < health_fail < prune


# ---------------------------------------------------------------- fabric validator (I27)


def _validator_bindir(tmp: Path) -> Path:
    bindir = tmp / "vstubs"
    bindir.mkdir()
    _stub(
        bindir,
        "git",
        '#!/bin/bash\n. "$HOOK"; check_live "git $*"\n'
        '[ "$1" = -C ] && { d="$2"; shift 2; }\n'
        'case "$1" in\n'
        '  init) mkdir -p "$d/.git" ;;\n'
        '  checkout) mkdir -p "$d/cmake" "$d/tt_metal/hw"; : >"$d/cmake/tc.cmake";\n'
        '            printf "set(ARCHS\\n    blackhole\\n)\\n" >"$d/tt_metal/hw/CMakeLists.txt" ;;\n'
        f'  apply) shift; {shutil.which("git", path=os.defpath)} -C "$d" apply "$@" || exit ;;\n'
        "esac\n"
        'check_live "after git $*"\n',
    )
    bins = " ".join(_BINS)
    _stub(
        bindir,
        "cmake",
        '#!/bin/bash\n. "$HOOK"; check_live "cmake $*"\n'
        'if [ "$1" = --build ]; then\n'
        '  p="${2%/*}"; d=(); f=()\n'
        f'  for b in {bins}; do d+=("$p/${{b%/*}}"); f+=("$p/$b"); done\n'
        '  mkdir -p "${d[@]}"; for b in "${f[@]}"; do printf \'#!/bin/sh\\n\' >"$b"; done; chmod 755 "${f[@]}"\n'
        "else\n"
        '  while [ $# -gt 0 ]; do [ "$1" = -B ] && mkdir -p "$2"; shift; done\n'
        "fi\n"
        'check_live "after cmake $*"\n',
    )
    _stub(bindir, "ninja", "#!/bin/sh\n")
    for name in ("rm", "mv", "ln"):
        _wrap(bindir, name)
    return bindir


def _pin(tmp: Path, sha: str, patches: str = "") -> Path:
    pin = tmp / f"pin-{sha}"
    pin.write_text(
        (f'TTDEV_VALIDATOR_PATCHES="{patches}"\n' if patches else "")
        + "TTDEV_VALIDATOR_REPO=https://example.invalid/tt-metal.git\n"
        f"TTDEV_VALIDATOR_SHA={sha}\n"
        "TTDEV_VALIDATOR_TOOLCHAIN=cmake/tc.cmake\n"
        f"TTDEV_VALIDATOR_TARGET=a\nTTDEV_VALIDATOR_BIN_REL={_BINS[0]}\n"
    )
    return pin


def _prefix(root: Path, name: str, bins=_BINS) -> Path:
    p = root / name
    (p / ".git").mkdir(parents=True)
    for b in bins:
        (p / b).parent.mkdir(parents=True, exist_ok=True)
        (p / b).write_text("#!/bin/sh\n")
        (p / b).chmod(0o755)
    return p


def _live_bins(root: Path, bins=_BINS) -> list[str]:
    return [str(root / "current" / b) for b in bins]


def _run_validator(
    tmp: Path,
    sha: str,
    live: list[str],
    root: str | None = None,
    patches: str = "",
    key: bool = False,
    relative: bool = False,
) -> subprocess.CompletedProcess:
    bindir = tmp / "vstubs" if (tmp / "vstubs").exists() else _validator_bindir(tmp)
    env = _env(tmp, bindir, live)
    env["TTDEV_VALIDATOR_ROOT"] = root or str(tmp / "validator")
    pin = _pin(tmp, sha, patches)
    argv = ["bash", str(_VALIDATOR), pin.name if relative else str(pin), *(["--key"] if key else [])]
    return subprocess.run(argv, env=env, cwd=tmp if relative else None, capture_output=True, text=True, timeout=60)


def _built(p: Path) -> bool:
    return all(os.access(p / b, os.X_OK) for b in _BINS)


def test_validator_fresh_build_publishes_current(tmp_path):
    res = _run_validator(tmp_path, "aaa", [])
    assert res.returncode == 0, res.stderr
    root = tmp_path / "validator"
    assert os.readlink(root / "current") == str(root / "aaa") and _built(root / "current")


def test_validator_upgrade_keeps_the_old_pin_live_until_the_flip(tmp_path):
    root = tmp_path / "validator"
    _prefix(root, "old")
    os.symlink(root / "old", root / "current")
    res = _run_validator(tmp_path, "new", _live_bins(root))
    assert res.returncode == 0, res.stderr
    assert _missing(tmp_path) == []
    assert os.readlink(root / "current") == str(root / "new") and _built(root / "new")
    assert _built(root / "old"), "the old pin stays for a one-line revert"


def test_validator_same_pin_repair_builds_beside_the_live_prefix(tmp_path):
    root = tmp_path / "validator"
    present = _BINS[1:]
    _prefix(root, "aaa", bins=present)  # the fabric binary is missing
    os.symlink(root / "aaa", root / "current")
    res = _run_validator(tmp_path, "aaa", _live_bins(root, present))
    assert res.returncode == 0, res.stderr
    assert _missing(tmp_path) == [], "a live broker never loses a validator binary it had"
    assert os.readlink(root / "current") == str(root / "aaa.build") and _built(root / "current")
    assert not [s for s in _log(tmp_path) if f"{root}/aaa/build" in s and s.startswith("step rm")]

    # Within the hour after the flip the old slot may still serve a check that started before it.
    res = _run_validator(tmp_path, "aaa", _live_bins(root))
    assert res.returncode == 0, res.stderr
    assert (root / "aaa").is_dir()
    # An hour on, it is a stale repair source and goes; current is not re-flipped.
    old = time.time() - 3700
    os.utime(root / "current", (old, old), follow_symlinks=False)
    res = _run_validator(tmp_path, "aaa", _live_bins(root))
    assert res.returncode == 0, res.stderr
    assert not (root / "aaa").exists()
    assert os.readlink(root / "current") == str(root / "aaa.build") and _built(root / "current")
    assert _missing(tmp_path) == []


def _run_timer(tmp: Path, sha: str, live: list[str], config: str) -> subprocess.CompletedProcess:
    """The validator unit's own run (`--timer`), with `config` as the host's /etc/default file."""
    (tmp / "default").write_text(config)
    text = _own_window(_VALIDATOR.read_text())
    assert text.count("/etc/default/tt-device-broker") == 2
    script = tmp / "install-fabric-validator.sh"
    script.write_text(text.replace("/etc/default/tt-device-broker", str(tmp / "default")))
    env = _env(tmp, _validator_bindir(tmp), live)
    env["TTDEV_VALIDATOR_ROOT"] = str(tmp / "validator")
    argv = ["bash", str(script), str(_pin(tmp, sha)), "--timer"]
    return subprocess.run(argv, env=env, capture_output=True, text=True, timeout=60)


def _window_only_config(tmp: Path) -> str:
    return f"TTDEV_UPDATE_WINDOW_ONLY=1\nTTDEV_UPDATE_WINDOW_FILE={tmp / 'update-window'}\n"


def test_validator_timer_run_outside_the_update_window_builds_and_moves_nothing(tmp_path):
    """Spec 08 I24: neither a build nor the flip to a slot already built happens while the window is closed."""
    unit = (_VALIDATOR.parent / "tt-device-fabric-validator.service").read_text()
    assert "\nExecStart=/opt/tt-device-broker/install-fabric-validator.sh" in unit and ".pin --timer\n" in unit
    root = tmp_path / "validator"
    _prefix(root, "old")
    _prefix(root, "new")
    os.symlink(root / "old", root / "current")
    window = tmp_path / "update-window"
    window.write_text("")
    os.utime(window, (time.time() - 3601,) * 2)
    res = _run_timer(tmp_path, "new", _live_bins(root), _window_only_config(tmp_path))
    assert res.returncode == 0 and "outside the owner's update window" in res.stderr, res.stderr
    assert os.readlink(root / "current") == str(root / "old")


@pytest.mark.parametrize("config", ["window open", "setting off", "no config"])
def test_validator_timer_run_builds_where_the_window_allows_it(tmp_path, config):
    root = tmp_path / "validator"
    _prefix(root, "old")
    os.symlink(root / "old", root / "current")
    if config == "window open":
        (tmp_path / "update-window").write_text("")
    text = {"window open": _window_only_config(tmp_path), "setting off": "UNSET=$NOT_SET\nfalse\n", "no config": ""}
    res = _run_timer(tmp_path, "new", _live_bins(root), text[config])
    assert res.returncode == 0, res.stderr
    assert os.readlink(root / "current") == str(root / "new") and _built(root / "new")


def test_validator_timer_run_with_no_live_tool_builds_outside_the_window(tmp_path):
    """A host with no built tool cannot check its fabric and serves nothing: its build is a repair, never held back."""
    res = _run_timer(tmp_path, "aaa", [], _window_only_config(tmp_path))
    assert res.returncode == 0, res.stderr
    assert _built(tmp_path / "validator" / "current")


def _stale_slots(root: Path, names: list[str], age_s: float = 3 * 86400) -> None:
    for name in names:
        _prefix(root, name)
        old = time.time() - age_s
        os.utime(root / name, (old, old))


def _live_for_an_hour(root: Path, name: str) -> None:
    _prefix(root, name)
    os.symlink(root / name, root / "current")
    old = time.time() - 3700
    os.utime(root / "current", (old, old), follow_symlinks=False)


def test_validator_prunes_slots_of_superseded_pins_once_current_is_an_hour_old(tmp_path):
    root = tmp_path / "validator"
    _live_for_an_hour(root, "ab12-1")
    _stale_slots(root, ["cd34-1", "cd34-2", "cd34-3.build"])
    (root / "lost+found").mkdir()  # not a slot: the root may be a mount point
    _stale_slots(root, ["backup"])  # not a slot either, though it starts with a hex letter
    _stale_slots(root, ["ee99"], age_s=60)  # maybe the next pin, built ahead and waiting for its flip
    res = _run_validator(tmp_path, "ab12-1", _live_bins(root))
    assert res.returncode == 0, res.stderr
    assert sorted(p.name for p in root.iterdir() if p.name != ".build.lock") == [
        "ab12-1",
        "backup",
        "current",
        "ee99",
        "lost+found",
    ]
    assert _built(root / "current") and _missing(tmp_path) == []


def test_validator_keeps_superseded_slots_while_current_is_under_an_hour_old(tmp_path):
    root = tmp_path / "validator"
    _prefix(root, "ab12-1")
    os.symlink(root / "ab12-1", root / "current")
    _stale_slots(root, ["cd34-1"])
    res = _run_validator(tmp_path, "ab12-1", _live_bins(root))
    assert res.returncode == 0, res.stderr
    assert (root / "cd34-1").is_dir()


def test_validator_flip_to_a_built_pin_prunes_nothing(tmp_path):
    root = tmp_path / "validator"
    _live_for_an_hour(root, "aaa")
    _stale_slots(root, ["bbb", "ccc.build"])
    _prefix(root, "fed1")  # the pin's own key, built but not live: the run flips to it, prunes nothing
    res = _run_validator(tmp_path, "fed1", _live_bins(root))
    assert res.returncode == 0, res.stderr
    assert os.readlink(root / "current") == str(root / "fed1")
    assert all((root / n).is_dir() for n in ("aaa", "bbb", "ccc.build"))


def test_validator_prune_waits_for_a_build_that_holds_the_lock(tmp_path):
    root = tmp_path / "validator"
    _live_for_an_hour(root, "ab12-1")
    _stale_slots(root, ["cd34-1", "cd34-2.build"])
    holder = subprocess.Popen(["flock", str(root / ".build.lock"), "sleep", "30"])
    try:
        deadline = time.monotonic() + 10
        while subprocess.run(["flock", "-n", str(root / ".build.lock"), "true"]).returncode == 0:
            assert time.monotonic() < deadline, "the holder never took the lock"
            time.sleep(0.02)
        res = _run_validator(tmp_path, "ab12-1", _live_bins(root))
    finally:
        holder.terminate()
        holder.wait()
    assert res.returncode == 0 and "already running" in res.stderr
    assert (root / "cd34-1").is_dir() and (root / "cd34-2.build").is_dir()


def test_validator_second_repair_returns_to_the_first_slot(tmp_path):
    root = tmp_path / "validator"
    _prefix(root, "aaa.build", bins=_BINS[1:])
    os.symlink(root / "aaa.build", root / "current")
    res = _run_validator(tmp_path, "aaa", _live_bins(root, _BINS[1:]))
    assert res.returncode == 0, res.stderr
    assert _missing(tmp_path) == []
    assert os.readlink(root / "current") == str(root / "aaa")


def test_validator_already_built_pin_does_not_refresh_the_link(tmp_path):
    root = tmp_path / "validator"
    _prefix(root, "aaa")
    os.symlink(root / "aaa", root / "current")
    old = time.time() - 100
    os.utime(root / "current", (old, old), follow_symlinks=False)
    res = _run_validator(tmp_path, "aaa", _live_bins(root))
    assert res.returncode == 0, res.stderr
    assert abs(os.lstat(root / "current").st_mtime - old) < 1, "the link's mtime dates its last real flip"
    assert not [s for s in _log(tmp_path) if s.startswith("step cmake")]


def _repair_under_respelled_root(tmp: Path, spelled: str, root: Path) -> None:
    # `current` was written by a run that spelled the root as `root`; this run spells it `spelled`.
    present = _BINS[1:]
    _prefix(root, "aaa", bins=present)
    os.symlink(root / "aaa", root / "current")
    res = _run_validator(tmp, "aaa", _live_bins(root, present), root=spelled)
    assert res.returncode == 0, res.stderr
    assert _missing(tmp) == [], "a live broker never loses a validator binary it had"
    assert not [s for s in _log(tmp) if s.startswith("step rm") and "/aaa/build" in s], "live slot wiped"
    assert all((root / "aaa" / b).exists() for b in present)
    assert os.path.realpath(root / "current") == os.path.realpath(root / "aaa.build")
    assert _built(root / "current")


def test_validator_repair_with_trailing_slash_root_builds_beside_the_live_prefix(tmp_path):
    root = tmp_path / "validator"
    _repair_under_respelled_root(tmp_path, f"{root}/", root)


def test_validator_repair_with_symlinked_parent_root_builds_beside_the_live_prefix(tmp_path):
    (tmp_path / "real").mkdir()
    (tmp_path / "alias").symlink_to(tmp_path / "real")
    _repair_under_respelled_root(tmp_path, str(tmp_path / "alias" / "validator"), tmp_path / "real" / "validator")


def test_validator_refuses_when_current_resolves_inside_the_build_slot(tmp_path):
    root = tmp_path / "validator"
    _prefix(root, "aaa", bins=_BINS[1:])  # the fabric binary is missing
    os.symlink(root / "aaa" / "build", root / "current")  # not a slot root: the live slot is unknown
    res = _run_validator(tmp_path, "aaa", [str(root / "aaa" / b) for b in _BINS[1:]])
    assert res.returncode != 0 and "refusing" in res.stderr
    assert not [s for s in _log(tmp_path) if s.startswith(("step rm", "step cmake", "step git"))]
    assert all((root / "aaa" / b).exists() for b in _BINS[1:])


def test_host_config_counts_either_build_slot_as_built():
    text = _APPLY.read_text()
    assert '"$ROOT/install-fabric-validator.sh" "$ROOT/fabric-validator.pin" --key' in text
    assert '"/opt/tt-device-broker/validator/$pinned_key/$pinned_bin"' in text
    assert '"/opt/tt-device-broker/validator/$pinned_key.build/$pinned_bin"' in text
    # Every patch the shipped pin names is staged beside it.
    pin = (_APPLY.parent / "fabric-validator.pin").read_text()
    for name in re.search(r'^TTDEV_VALIDATOR_PATCHES="([^"]*)"', pin, re.M).group(1).split():
        assert f'install -m 0644 "$DEPLOY/{name}"' in text, name


# I30: the pin's patches. The stub checkout leaves cmake/tc.cmake empty; real `git apply` patches it.
_ADD_LINE = "--- a/cmake/tc.cmake\n+++ b/cmake/tc.cmake\n@@ -0,0 +1 @@\n+# patched\n"
_ADD_SECOND = "--- a/cmake/tc.cmake\n+++ b/cmake/tc.cmake\n@@ -1 +1,2 @@\n # patched\n+# second\n"
_BAD_CONTEXT = "--- a/cmake/tc.cmake\n+++ b/cmake/tc.cmake\n@@ -1 +1 @@\n-not in the file\n+# patched\n"


def _patch(tmp: Path, name: str, text: str) -> str:
    (tmp / name).write_text(text)
    return name


def _key(sha: str, *texts: str) -> str:
    return f"{sha}-{hashlib.sha256(''.join(texts).encode()).hexdigest()[:12]}"


@pytest.mark.parametrize("relative", [False, True], ids=["absolute-pin", "relative-pin"])
def test_validator_build_applies_the_pins_patches_under_a_patch_keyed_prefix(tmp_path, relative):
    names = f"{_patch(tmp_path, 'one.patch', _ADD_LINE)} {_patch(tmp_path, 'two.patch', _ADD_SECOND)}"
    res = _run_validator(tmp_path, "aaa", [], patches=names, relative=relative)
    assert res.returncode == 0, res.stderr
    root = tmp_path / "validator"
    key = _key("aaa", _ADD_LINE, _ADD_SECOND)
    assert os.readlink(root / "current") == str(root / key) and _built(root / "current")
    assert (root / key / "cmake/tc.cmake").read_text() == "# patched\n# second\n", "both, in order"
    printed = _run_validator(tmp_path, "aaa", [], patches=names, key=True)
    assert printed.returncode == 0 and printed.stdout.strip() == key
    assert _run_validator(tmp_path, "aaa", [], key=True).stdout.strip() == "aaa", "no patches: the bare SHA"


@pytest.mark.parametrize("text", [_BAD_CONTEXT, None], ids=["context-mismatch", "patch-file-missing"])
def test_validator_patch_that_does_not_apply_fails_the_build(tmp_path, text):
    name = _patch(tmp_path, "bad.patch", text) if text is not None else "absent.patch"
    res = _run_validator(tmp_path, "aaa", [], patches=name)
    assert res.returncode != 0
    assert ("does not apply" if text is not None else "missing") in res.stderr, res.stderr
    assert not [s for s in _log(tmp_path) if s.startswith("step cmake")], "nothing built"
    assert not os.path.lexists(tmp_path / "validator" / "current")


def _real_git(cwd: Path, *args: str) -> str:
    env = dict(
        os.environ, GIT_AUTHOR_NAME="t", GIT_AUTHOR_EMAIL="t@t", GIT_COMMITTER_NAME="t", GIT_COMMITTER_EMAIL="t@t"
    )
    cfg = ["-c", "protocol.file.allow=always"]
    return subprocess.run(["git", *cfg, *args], cwd=cwd, env=env, check=True, capture_output=True, text=True).stdout


def test_validator_retry_after_an_interrupted_build_applies_the_patches_again(tmp_path):
    """A build that died after its patches applied leaves a patched submodule file and a patch-added
    directory; the retry must reset both, or `git apply` refuses the patches."""
    sub, up = tmp_path / "umd-src", tmp_path / "metal-src"
    for d in (sub, up):
        d.mkdir()
        _real_git(d, "init", "-q")
    (sub / "cluster.cpp").write_text("int a;\n")
    _real_git(sub, "add", ".")
    _real_git(sub, "commit", "-qm", "umd")
    (up / "cmake").mkdir()
    (up / "cmake/tc.cmake").write_text("# stock\n")
    (up / "tt_metal/hw").mkdir(parents=True)
    (up / "tt_metal/hw/CMakeLists.txt").write_text("set(ARCHS\n    blackhole\n)\n")
    _real_git(up, "submodule", "add", "-q", f"file://{sub}", "umd")
    _real_git(up, "add", ".")
    _real_git(up, "commit", "-qm", "metal")
    sha = _real_git(up, "rev-parse", "HEAD").strip()
    patch = (
        "--- a/cmake/tc.cmake\n+++ b/cmake/tc.cmake\n@@ -1 +1,2 @@\n # stock\n+# patched\n"
        "diff --git a/probe/main.cpp b/probe/main.cpp\nnew file mode 100644\n--- /dev/null\n+++ b/probe/main.cpp\n"
        "@@ -0,0 +1 @@\n+int main;\n"
    )
    name = _patch(tmp_path, "p.patch", patch)

    bindir = tmp_path / "rstubs"
    bindir.mkdir()
    _stub(bindir, "ninja", "#!/bin/sh\n")
    bins = " ".join(_BINS)
    _stub(
        bindir,
        "cmake",
        "#!/bin/bash\n"
        'if [ "$1" = --build ]; then\n'
        '  [ -e "$FAIL_BUILD" ] && exit 1\n'
        '  p="${2%/*}"\n'
        f'  for b in {bins}; do mkdir -p "$p/${{b%/*}}"; printf "#!/bin/sh\\n" >"$p/$b"; chmod 755 "$p/$b"; done\n'
        "else\n"
        '  while [ $# -gt 0 ]; do [ "$1" = -B ] && mkdir -p "$2"; shift; done\n'
        "fi\n",
    )
    env = _env(tmp_path, bindir, [])
    env.update(
        TTDEV_VALIDATOR_ROOT=str(tmp_path / "validator"),
        FAIL_BUILD=str(tmp_path / "fail-build"),
        GIT_CONFIG_COUNT="1",
        GIT_CONFIG_KEY_0="protocol.file.allow",
        GIT_CONFIG_VALUE_0="always",
    )
    pin = tmp_path / "pin"
    pin.write_text(
        _pin(tmp_path, sha, name).read_text().replace("https://example.invalid/tt-metal.git", f"file://{up}")
    )

    def run():
        return subprocess.run(["bash", str(_VALIDATOR), str(pin)], env=env, capture_output=True, text=True, timeout=120)

    (tmp_path / "fail-build").touch()
    first = run()
    assert first.returncode != 0 and "applied" in first.stderr, first.stderr
    build = tmp_path / "validator" / _key(sha, patch)
    # What the interrupted attempt left: a patched file in the submodule and the patch-added directory.
    (build / "umd" / "cluster.cpp").write_text("int a;\nint patched;\n")
    (build / "probe").mkdir(exist_ok=True)
    (build / "probe" / "main.cpp").write_text("int main;\n")
    (build / "tt_metal" / "left-over").mkdir()
    (build / "tt_metal" / "left-over" / "f").write_text("x\n")

    (tmp_path / "fail-build").unlink()
    retry = run()
    assert retry.returncode == 0, retry.stderr
    assert _built(tmp_path / "validator" / "current")
    assert (build / "cmake/tc.cmake").read_text() == "# stock\n# patched\n"
    assert (build / "umd" / "cluster.cpp").read_text() == "int a;\n", "the submodule is reset to its pinned file"
    assert not (build / "tt_metal" / "left-over").exists()


def test_validator_changed_patch_builds_a_new_prefix_beside_the_live_one(tmp_path):
    root = tmp_path / "validator"
    _prefix(root, "aaa")  # the stock build of the same pin, live
    os.symlink(root / "aaa", root / "current")
    res = _run_validator(tmp_path, "aaa", _live_bins(root), patches=_patch(tmp_path, "r.patch", _ADD_LINE))
    assert res.returncode == 0, res.stderr
    assert _missing(tmp_path) == [], "a live broker never loses a validator binary it had"
    key = _key("aaa", _ADD_LINE)
    assert os.readlink(root / "current") == str(root / key) and _built(root / key)
    assert _built(root / "aaa"), "the stock build stays for a one-line revert"
