# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Spec 08 I36: the broker's venv gets one exact tt-smi commit, from the installer and the updater alike;
TTDEV_TT_SMI_PINNED=0 puts a released one there. The scripts' own lines run against a fake pip that writes the
direct_url.json a real one records for a git install; no network, no real venv."""

import re
import shlex
import subprocess
from pathlib import Path

import pytest

from tests.test_deploy_autoupdate_no_restart import (  # noqa: F401
    _base_clone,
    _commit,
    _installed,
    _lap,
    _push,
    _restarts,
    box,
)
from tests.test_install_modes import _env_file_block

pytestmark = pytest.mark.xdist_group("forks")

_DEPLOY = Path(__file__).resolve().parent.parent / "deploy"
_PIN_SH = (_DEPLOY / "tt-smi-pin.sh").read_text()
_PIN = re.search(r"^TT_SMI_PIN=([0-9a-f]{40})$", _PIN_SH, re.M).group(1)
_ON = "TTDEV_TT_SMI_PINNED=1\n"
_OFF = "TTDEV_TT_SMI_PINNED=0\n"

# Like pip: the first plain install of a git tt-smi whose version is the installed one changes nothing, --force-reinstall
# does. FAIL (a word in the arguments) makes that call fail.
_PIP = """#!/bin/bash
v="${{0%/bin/pip}}"; args="$*"; echo "pip $*" >> {trace}
[ ! -e "$v/fail" ] || ! grep -qF -- "$(cat "$v/fail")" <<<"$*" || exit 1
d="$v/lib/python3.10/site-packages/tt_smi-6.8.2.dist-info"
case "$*" in
    *--force-reinstall*tt-smi\\ @*) mkdir -p "$d"
        printf '{{"url": "u", "vcs_info": {{"commit_id": "%s", "vcs": "git"}}}}' "${{args##*@}}" > "$d/direct_url.json" ;;
    *--force-reinstall*tt-smi) rm -f "$d/direct_url.json" ;;
esac
"""


def _exe(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    path.chmod(0o755)


def _venv(tmp, *, commit="", help_rc=0):
    """A venv at tmp/venv with the fake pip; ``commit``: the git tt-smi it has, "" for a release."""
    v = tmp / "venv"
    _exe(v / "bin" / "pip", _PIP.format(trace=tmp / "trace"))
    _exe(v / "bin" / "tt-smi", f"#!/bin/sh\nexit {help_rc}\n")
    info = v / "lib" / "python3.10" / "site-packages" / "tt_smi-6.8.2.dist-info"
    info.mkdir(parents=True)
    if commit:
        (info / "direct_url.json").write_text(f'{{"vcs_info": {{"commit_id": "{commit}"}}}}')
    return v


def _commit_in(venv):
    found = list(venv.glob("lib/python*/site-packages/tt_smi-*.dist-info/direct_url.json"))
    return re.search(r'"commit_id": "([^"]+)"', found[0].read_text()).group(1) if found else ""


def _apply(tmp, setting):
    done = subprocess.run(
        ["bash", "-c", f'set -euo pipefail\n. "{_DEPLOY}/tt-smi-pin.sh"\n{setting}tt_smi_apply "{tmp}/venv"'],
        capture_output=True,
        text=True,
        timeout=60,
    )
    trace = tmp / "trace"
    return done, trace.read_text().splitlines() if trace.exists() else []


@pytest.mark.parametrize(
    "setting, has, want",
    [
        (_ON, "", _PIN),
        (_ON, "0" * 40, _PIN),  # an older pin
        ("", "", _PIN),
        (_OFF, _PIN, ""),
    ],
    ids=["on", "on-older-pin", "unset", "off"],
)
def test_the_setting_decides_which_tt_smi_is_installed(tmp_path, setting, has, want):
    venv = _venv(tmp_path, commit=has)
    done, _ = _apply(tmp_path, setting)
    assert done.returncode == 0, done.stderr
    assert _commit_in(venv) == want
    (tmp_path / "trace").unlink()
    done, ran = _apply(tmp_path, setting)
    assert done.returncode == 0 and ran == [], "a venv that has it already is left alone"


def test_the_released_setting_on_a_released_tt_smi_runs_no_pip(tmp_path):
    _venv(tmp_path)
    done, ran = _apply(tmp_path, _OFF)
    assert done.returncode == 0 and ran == []


@pytest.mark.parametrize("fails", ["tt-smi @ git", "--no-deps"], ids=["fetch", "swap"])
def test_a_pin_that_cannot_be_installed_leaves_the_installed_tt_smi(tmp_path, fails):
    venv = _venv(tmp_path)
    (venv / "fail").write_text(fails)
    done, ran = _apply(tmp_path, _ON)
    assert done.returncode != 0 and _commit_in(venv) == ""
    assert not any("uninstall" in line for line in ran)


def test_a_pin_that_does_not_run_is_replaced_by_the_release(tmp_path):
    venv = _venv(tmp_path, help_rc=1)
    done, _ = _apply(tmp_path, _ON)
    assert done.returncode != 0 and _commit_in(venv) == ""
    assert "putting the released tt-smi back" in done.stderr


@pytest.fixture
def pin_box(box):  # noqa: F811
    """The updater test's box, its installed tree one that has the pin file."""
    box["installed"] = _commit(box["clone"], {"deploy/tt-smi-pin.sh": _PIN_SH})
    (box["tmp"] / "root" / "installed.sha").write_text(box["installed"] + "\n")
    box["venv"] = _venv(box["tmp"])
    return box


@pytest.mark.parametrize("setting", ["", _ON], ids=["unset", "on"])
def test_a_released_tt_smi_at_the_installed_sha_gets_the_pin_and_a_restart(pin_box, setting):
    done, lines, _ = _lap(pin_box, pin_box["installed"], stand_ins=setting)
    assert done.returncode == 0, done.stderr
    assert _commit_in(pin_box["venv"]) == _PIN
    assert _restarts(lines), lines
    done, lines, _ = _lap(pin_box, pin_box["installed"], stand_ins=setting)
    assert done.returncode == 0 and lines == [], "the next lap is current"


def test_turning_it_off_at_the_installed_sha_puts_the_release_back(pin_box):
    _lap(pin_box, pin_box["installed"], stand_ins=_ON)
    done, lines, _ = _lap(pin_box, pin_box["installed"], now=100_000, stand_ins=_OFF)
    assert done.returncode == 0, done.stderr
    assert _commit_in(pin_box["venv"]) == "" and _restarts(lines), lines


def test_off_on_a_released_tt_smi_is_current(pin_box):
    done, lines, _ = _lap(pin_box, pin_box["installed"], stand_ins=_OFF)
    assert done.returncode == 0 and lines == [], (done.stderr, lines)


def test_a_change_of_the_setting_waits_for_a_running_job(pin_box):
    done, lines, _ = _lap(pin_box, pin_box["installed"], stand_ins=_ON, job_polls=10_000)
    assert not any(x.startswith("pip") for x in lines) and not _restarts(lines), lines
    assert _commit_in(pin_box["venv"]) == ""


def test_an_update_keeps_the_pin(pin_box):
    _lap(pin_box, pin_box["installed"], stand_ins=_ON)
    new = _push(pin_box, {"src/tt_device_mcp/server.py": "x = 2\n"})
    done, lines, _ = _lap(pin_box, new, now=100_000, stand_ins=_ON)
    assert done.returncode == 0, done.stderr
    assert _installed(pin_box) == new and _commit_in(pin_box["venv"]) == _PIN
    assert not any("tt-smi" in x for x in lines), lines


@pytest.mark.parametrize("installed", ["this-build", "an-older-one"])
def test_an_update_whose_pin_cannot_be_fetched_changes_nothing(pin_box, installed):
    """Also on a box with no setting whose installed build still took a released tt-smi by default."""
    if installed == "an-older-one":
        old = _PIN_SH.replace('"${TTDEV_TT_SMI_PINNED:-1}" = 0', '"${TTDEV_TT_SMI_PINNED:-0}" = 0')
        assert old != _PIN_SH
        pin_box["installed"] = _commit(pin_box["clone"], {"deploy/tt-smi-pin.sh": old})
        (pin_box["tmp"] / "root" / "installed.sha").write_text(pin_box["installed"] + "\n")
    (pin_box["venv"] / "fail").write_text("tt-smi @ git")
    new = _push(pin_box, {"src/tt_device_mcp/server.py": "x = 2\n", "deploy/tt-smi-pin.sh": _PIN_SH})
    done, lines, _ = _lap(pin_box, new)
    assert done.returncode == 1 and "not marking current" in done.stderr
    assert _installed(pin_box) == pin_box["installed"] and not _restarts(lines)
    assert [x for x in lines if x.startswith("pip")] == [
        f"pip install -q tt-smi @ git+https://github.com/tenstorrent/tt-smi@{_PIN}"
    ]


def test_a_tree_from_before_the_pin_gets_the_released_tt_smi(box):  # noqa: F811
    venv = _venv(box["tmp"], commit=_PIN)
    new = _push(box, {"src/tt_device_mcp/server.py": "x = 2\n"})
    done, _, _ = _lap(box, new, stand_ins=_ON)
    assert done.returncode == 0, done.stderr
    assert _commit_in(venv) == "" and _installed(box) == new


def test_a_lap_that_ends_between_the_swap_and_the_restart_is_run_again(pin_box):
    stop = _ON + 'bash() { log "host-config"; return 1; }\n'
    done, lines, _ = _lap(pin_box, pin_box["installed"], stand_ins=stop)
    assert done.returncode == 1 and not _restarts(lines) and _commit_in(pin_box["venv"]) == _PIN
    done, lines, _ = _lap(pin_box, pin_box["installed"], stand_ins=_ON)
    assert done.returncode == 0 and _restarts(lines), lines
    done, lines, _ = _lap(pin_box, pin_box["installed"], stand_ins=_ON)
    assert done.returncode == 0 and lines == []


def test_a_change_of_the_setting_keeps_the_build_to_roll_back_to(pin_box):
    previous = pin_box["tmp"] / "root" / "previous.sha"
    previous.write_text("a" * 40 + "\n")
    _, lines, _ = _lap(pin_box, pin_box["installed"], stand_ins=_ON)
    assert _restarts(lines) and previous.read_text() == "a" * 40 + "\n"


def test_turning_it_off_after_a_rollback_changes_the_tt_smi_of_the_running_build(pin_box):
    bad = _push(pin_box, {"src/tt_device_mcp/server.py": "x = 2\n"})
    (pin_box["tmp"] / "root" / "bad-head").write_text(bad + "\n")
    info = next((pin_box["venv"] / "lib").glob("python*/site-packages/tt_smi-*.dist-info"))
    (info / "direct_url.json").write_text(f'{{"vcs_info": {{"commit_id": "{_PIN}"}}}}')
    done, lines, _ = _lap(pin_box, bad, stand_ins=_OFF)
    assert done.returncode == 0 and _restarts(lines), (done.stderr, lines)
    assert _commit_in(pin_box["venv"]) == "" and _installed(pin_box) == pin_box["installed"]
    done, lines, _ = _lap(pin_box, bad, stand_ins=_OFF)
    assert done.returncode == 0 and lines == [], "still waiting for the branch to move past it"


@pytest.mark.parametrize("caller, kept", [("", "1"), ("0", "0")], ids=["kept", "caller-wins"])
def test_an_installer_run_keeps_the_setting(tmp_path, caller, kept):
    block, target = _env_file_block(tmp_path)
    target.write_text(_ON)
    setup = "R=/opt/x RESET_MODE=m FABRIC_CHECK_CMD= AUTOUPDATE=1 TTDEV_BRANCH=main\n"
    subprocess.run(["bash", "-ec", f"{setup}TTDEV_TT_SMI_PINNED={caller}\n{block}"], check=True)
    read = f'. {shlex.quote(str(target))}; printf %s "$TTDEV_TT_SMI_PINNED"'
    assert subprocess.run(["bash", "-ec", read], capture_output=True, text=True).stdout == kept


@pytest.mark.parametrize(
    "config, want",
    [(_ON, "1"), ('TTDEV_TT_SMI_PINNED="1"\n', "1"), (_OFF, "0"), ("TTDEV_BRANCH=main\n", ""), (None, "")],
)
def test_the_installer_builds_the_new_venv_with_the_boxs_setting(tmp_path, config, want):
    text = (_DEPLOY / "install-tt-device-broker.sh").read_text()
    start, end = text.index('[ -n "${TTDEV_TT_SMI_PINNED:-}" ]'), text.index("NEW_VENV=")
    line = text[start:end]
    default = tmp_path / "default"
    if config is not None:
        default.write_text(config)
    script = f"set -euo pipefail\nunset TTDEV_TT_SMI_PINNED\n{line}\n".replace(
        "/etc/default/tt-device-broker", str(default)
    )
    done = subprocess.run(
        ["bash", "-c", script + 'printf %s "${TTDEV_TT_SMI_PINNED:-}"'], capture_output=True, text=True
    )
    assert done.returncode == 0 and done.stdout == want
    lib = (_DEPLOY / "broker-venv.sh").read_text()
    build = lib[lib.index("venv_build()") :]
    assert build.index('install -q "$repo"') < build.index("tt_smi_apply") < build.index("venv_verify")
