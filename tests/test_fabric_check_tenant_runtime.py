# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""The fabric-check wrapper run as a user who cannot write the pinned validator tree (spec 03 I114).

A stand-in tool writes ``generated/fabric`` under its runtime root as tt-metal does, and a stand-in
``id`` stands for root. No device is opened.
"""

import os
import signal
import subprocess
import time
from pathlib import Path

import pytest

from tt_device_mcp.constants import FABRIC_CHECK_CANNOT_CHECK_RC

_SCRIPT = Path(__file__).resolve().parent.parent / "deploy" / "tt-device-fabric-check.sh"

# Wrapper runs are fork-heavy: one xdist worker runs them all (conftest: --dist loadgroup).
pytestmark = [
    pytest.mark.xdist_group("forks"),
    pytest.mark.skipif(os.geteuid() == 0, reason="root can write any directory"),
]

_TOOL = """#!/bin/bash
{ echo "home=$TT_METAL_HOME"; echo "logs=${TT_METAL_LOGS_PATH-unset}"; echo "cache=$TT_METAL_CACHE"; } >"%(seen)s"
%(body)s
"""
_WRITE = 'mkdir -p "$TT_METAL_HOME/generated/fabric" && touch "$TT_METAL_HOME/generated/fabric/m.yaml" || exit 1'


def _setup(tmp_path, body=_WRITE, locked=("generated",)):
    """A pinned tree (kernel dir, dotfile, ``generated/``) with ``locked`` made read-only, and the tool."""
    root = tmp_path / "pinned"
    (root / "tt_metal").mkdir(parents=True)
    (root / "generated").mkdir()
    (root / ".hidden").write_text("x")
    for name in locked:
        (root / name).chmod(0o555)
    tool = tmp_path / "tool"
    tool.write_text(_TOOL % {"seen": tmp_path / "seen", "body": body})
    tool.chmod(0o755)
    (tmp_path / "tmp").mkdir()
    return root, tool


def _env(tmp_path, root, tool, as_root=False, **extra):
    path = "/usr/local/bin:/usr/bin:/bin"
    if as_root:
        stub = tmp_path / "stub"
        stub.mkdir()
        (stub / "id").write_text("#!/bin/sh\necho 0\n")
        (stub / "id").chmod(0o755)
        path = f"{stub}:{path}"
    return {
        "PATH": path,
        "TTDEV_FABRIC_BIN": str(tool),
        "TTDEV_FABRIC_RUNTIME_ROOT": str(root),
        "TTDEV_FABRIC_CACHE": str(tmp_path / "cache"),
        "TTDEV_PCI_DEVICES_DIR": str(tmp_path / "no-pci"),
        "TMPDIR": str(tmp_path / "tmp"),
        **extra,
    }


def _trees(tmp_path):
    """What the wrapper itself left under TMPDIR: its private trees and any bare mktemp file (another tool's
    scratch there, such as a stdbuf directory, is not its)."""
    return sorted([*(tmp_path / "tmp").glob("fabric-check.*"), *(tmp_path / "tmp").glob("tmp.*")])


def _run(tmp_path, root, tool, **kw):
    r = subprocess.run(
        ["bash", str(_SCRIPT)], env=_env(tmp_path, root, tool, **kw), capture_output=True, text=True, timeout=60
    )
    seen = tmp_path / "seen"
    return r, dict(x.split("=", 1) for x in seen.read_text().splitlines()) if seen.exists() else None


@pytest.fixture(autouse=True)
def _unlock(tmp_path):
    """Let pytest remove the read-only dirs."""
    yield
    for p in [tmp_path / "cache", tmp_path / "pinned", *(tmp_path / "pinned").rglob("*")]:
        if p.is_dir() and not p.is_symlink():
            p.chmod(0o755)


def test_a_tenant_run_writes_under_a_private_tree_removed_at_exit(tmp_path):
    root, tool = _setup(tmp_path)
    r, seen = _run(tmp_path, root, tool)
    assert r.returncode == 0, r.stderr
    private = Path(seen["home"])
    assert private != root and private.parent.parent == tmp_path / "tmp"
    assert seen["logs"] == seen["home"]
    assert not (root / "generated" / "fabric").exists(), "nothing is written to the pinned tree"
    assert _trees(tmp_path) == [], "the private tree is gone"


def test_the_private_tree_links_every_pinned_entry_but_generated(tmp_path):
    root, tool = _setup(
        tmp_path, body='ls -A "$TT_METAL_HOME" >"%s"; test -L "$TT_METAL_HOME/tt_metal"' % (tmp_path / "ls")
    )
    r, _ = _run(tmp_path, root, tool)
    assert r.returncode == 0, r.stderr
    assert sorted((tmp_path / "ls").read_text().split()) == [".hidden", "generated", "tt_metal"]


def test_a_failing_tool_still_removes_the_private_tree(tmp_path):
    root, tool = _setup(tmp_path, body="exit 1")
    r, _ = _run(tmp_path, root, tool)
    assert r.returncode == 1
    assert _trees(tmp_path) == []


def test_a_terminated_run_removes_the_private_tree(tmp_path):
    root, tool = _setup(tmp_path, body="sleep 60")
    p = subprocess.Popen(
        ["bash", str(_SCRIPT)], env=_env(tmp_path, root, tool), stderr=subprocess.DEVNULL, start_new_session=True
    )
    deadline = time.time() + 30
    while not (tmp_path / "seen").exists() and time.time() < deadline:
        time.sleep(0.05)
    assert (tmp_path / "seen").exists(), "the tool never started"
    os.killpg(p.pid, signal.SIGTERM)
    p.wait(timeout=30)
    assert _trees(tmp_path) == []


def test_an_unwritable_kernel_cache_moves_into_the_private_tree(tmp_path):
    root, tool = _setup(tmp_path)
    (tmp_path / "cache").mkdir(mode=0o555)
    r, seen = _run(tmp_path, root, tool)
    assert r.returncode == 0, r.stderr
    assert seen["cache"] == f"{Path(seen['home']).parent}/cache"


def test_a_tenants_failed_run_keeps_its_log_beside_the_configured_cache(tmp_path):
    root, tool = _setup(tmp_path, body="echo tool-said-this; exit 1")
    logs = tmp_path / "cache" / "cluster_validation_logs"
    logs.mkdir(parents=True)
    (tmp_path / "cache").chmod(0o555)
    r, seen = _run(tmp_path, root, tool)
    assert r.returncode == 1
    assert seen["cache"] != str(tmp_path / "cache"), "the kernel cache moved"
    (kept,) = logs.glob("fabric-fail-*.log")
    assert "run exit 1" in kept.read_text()
    assert _trees(tmp_path) == []


def test_no_private_tree_is_cannot_check_before_the_tool_starts(tmp_path):
    root, tool = _setup(tmp_path)
    r, seen = _run(tmp_path, root, tool, TMPDIR=str(tmp_path / "missing"))
    assert r.returncode == FABRIC_CHECK_CANNOT_CHECK_RC, r.stderr
    assert "CANNOT CHECK" in r.stderr
    assert seen is None, "the tool was never started"


def test_a_root_run_that_cannot_write_its_tree_gets_a_private_one(tmp_path):
    root, tool = _setup(tmp_path, locked=("generated", "."))
    r, seen = _run(tmp_path, root, tool, as_root=True)
    assert r.returncode == 0, r.stderr
    assert seen["home"] != str(root)


def test_a_root_run_with_a_writable_tree_uses_it_as_it_is(tmp_path):
    root, tool = _setup(tmp_path, locked=())
    r, seen = _run(tmp_path, root, tool, as_root=True)
    assert r.returncode == 0, r.stderr
    assert seen["home"] == str(root) and seen["logs"] == "unset"
    assert (root / "generated" / "fabric" / "m.yaml").exists()
    assert _trees(tmp_path) == []
