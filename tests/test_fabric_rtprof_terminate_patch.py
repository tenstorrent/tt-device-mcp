# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""The fabric validator's dispatch_s RT-profiler terminate fix (deploy/fabric-validator-rtprof-terminate.patch,
spec 08 I30).

The pinned tt-metal source is not in the test environment, so the patch is checked against the pre-image
its own hunk requires, with a real `git apply`. Set TTDEV_RAMP_PATCH_TT_METAL to a tt-metal checkout at the
pinned SHA to also check it against that."""

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

_DEPLOY = Path(__file__).resolve().parent.parent / "deploy"
_PATCH = _DEPLOY / "fabric-validator-rtprof-terminate.patch"
_FILE = "tt_metal/impl/dispatch/kernels/cq_dispatch_subordinate.cpp"
_GIT = shutil.which("git", path=os.defpath)


def _hunks(text: str) -> list[list[str]]:
    hunks: list[list[str]] = []
    for line in text[text.index("--- a/") :].splitlines():
        if line.startswith("@@"):
            hunks.append([])
        elif hunks and line[:1] in (" ", "-", "+"):
            hunks[-1].append(line)
    return hunks


def _pre_image(text: str) -> str:
    """A file holding exactly what each hunk needs, at the line numbers its header names."""
    lines: list[str] = []
    for header, body in zip(re.findall(r"^@@ -(\d+)", text, re.M), _hunks(text)):
        start = int(header) - 1
        lines += ["// filler"] * (start - len(lines))
        lines += [ln[1:] for ln in body if ln[0] in " -"]
    return "\n".join(lines + ["// end"]) + "\n"


def _added(text: str) -> str:
    return "\n".join(ln[1:] for h in _hunks(text) for ln in h if ln[0] == "+")


def _pin_patches() -> list[str]:
    pin = (_DEPLOY / "fabric-validator.pin").read_text()
    return re.search(r'^TTDEV_VALIDATOR_PATCHES="([^"]*)"', pin, re.M).group(1).split()


def _apply_check(tree: Path) -> subprocess.CompletedProcess:
    return subprocess.run([_GIT, "-C", str(tree), "apply", "--check", str(_PATCH)], capture_output=True, text=True)


def _key(pin_dir: Path) -> str:
    res = subprocess.run(
        ["bash", str(_DEPLOY / "install-fabric-validator.sh"), str(pin_dir / "fabric-validator.pin"), "--key"],
        capture_output=True,
        text=True,
        env={"PATH": os.defpath},
    )
    assert res.returncode == 0, res.stderr
    return res.stdout.strip()


def test_rtprof_terminate_patch_is_built_and_installed_with_the_validator():
    assert _PATCH.name in _pin_patches()
    installer = (_DEPLOY / "apply-host-config.sh").read_text()
    assert f'"$DEPLOY/{_PATCH.name}" "$ROOT/{_PATCH.name}"' in installer


def test_rtprof_terminate_patch_changes_the_build_key(tmp_path):
    for name in [*_pin_patches(), "fabric-validator.pin"]:
        shutil.copy(_DEPLOY / name, tmp_path / name)
    with_patch = _key(tmp_path)
    pin = tmp_path / "fabric-validator.pin"
    pin.write_text(pin.read_text().replace(f" {_PATCH.name}", ""))
    without = _key(tmp_path)
    assert re.fullmatch(r"[0-9a-f]{40}-[0-9a-f]{12}", with_patch), with_patch
    assert with_patch != without, "a build with the fix must land in a new prefix beside the live one"
    assert with_patch.split("-")[0] == without.split("-")[0], "same pinned SHA, only the patch set differs"


def test_rtprof_terminate_patch_applies_to_the_source_lines_it_needs(tmp_path):
    text = _PATCH.read_text()
    assert re.findall(r"^--- a/(\S+)$", text, re.M) == [_FILE], "one file, dispatch_s"
    (tmp_path / _FILE).parent.mkdir(parents=True)
    (tmp_path / _FILE).write_text(_pre_image(text))
    res = _apply_check(tmp_path)
    assert res.returncode == 0, res.stderr
    # And it really needs them: one changed context line and it no longer applies.
    changed = _pre_image(text).replace("REALTIME_PROFILER_STATE_TERMINATE;", "REALTIME_PROFILER_STATE_STOP;")
    assert changed != _pre_image(text)
    (tmp_path / _FILE).write_text(changed)
    assert _apply_check(tmp_path).returncode != 0


@pytest.mark.skipif(not os.environ.get("TTDEV_RAMP_PATCH_TT_METAL"), reason="no tt-metal checkout at the pin")
def test_rtprof_terminate_patch_applies_to_the_pinned_tt_metal():
    res = _apply_check(Path(os.environ["TTDEV_RAMP_PATCH_TT_METAL"]))
    assert res.returncode == 0, res.stderr


def test_rtprof_terminate_rereads_the_mailbox_before_the_terminate_write():
    text = _PATCH.read_text()
    removed = [ln[1:].strip() for h in _hunks(text) for ln in h if ln[0] == "-"]
    assert removed == ["if (rt_profiler_enabled) {"], "only the stale-flag test changes"
    code = [ln.strip() for ln in _added(text).splitlines() if not ln.strip().startswith("//")]
    # The L1 cache is invalidated, then the host-written mailbox is read, before the profiler core is told.
    assert code == [
        "invalidate_l1_cache();",
        "if (rt_profiler_enabled || rt_profiler_msg->realtime_profiler_core_noc_xy != 0) {",
    ]
    # The terminate write that follows is the existing one, inside the (wider) condition.
    context = [ln[1:].strip() for h in _hunks(text) for ln in h if ln[0] == " "]
    assert "rt_profiler_msg->realtime_profiler_state = REALTIME_PROFILER_STATE_TERMINATE;" in context
    assert "rt_profiler_msg->realtime_profiler_remote_state_addr);" in context
