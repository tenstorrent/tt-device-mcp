# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""The fabric-check wrapper run as a user who cannot write the pinned validator tree.

tt-metal writes ``generated/{fabric,inspector,watcher}`` under its runtime root. A tenant's job runs
the wrapper under its own uid against the root-owned pinned tree, so the wrapper runs the validator
against a private per-run tree instead (removed at exit), or refuses before opening the device with the
cannot-check code. A root run that can write the pinned tree keeps it (a stand-in ``id`` stands for root).
Stand-in validator: no device is opened.
"""

import os
import subprocess
from pathlib import Path

import pytest

from tt_device_mcp.constants import FABRIC_CHECK_CANNOT_CHECK_RC

_SCRIPT = Path(__file__).resolve().parent.parent / "deploy" / "tt-device-fabric-check.sh"

_not_root = pytest.mark.skipif(os.geteuid() == 0, reason="root can write any directory")


def _tree(tmp_path, locked=("generated",), generated=True):
    """A runtime root with a kernel dir, a dotfile and (optionally) ``generated/{fabric,watcher}``; the
    paths named in ``locked`` are made read-only. The stand-in validator records where tt-metal would
    write, then writes a mapping file there as tt-metal does."""
    root = tmp_path / "pinned"
    (root / "tt_metal" / "kernels").mkdir(parents=True)
    (root / ".hidden").write_text("x")
    if generated:
        for sub in ("fabric", "watcher"):
            (root / "generated" / sub).mkdir(parents=True)
    for name in locked:
        (root / name).chmod(0o555)
    seen = tmp_path / "seen"
    fake = tmp_path / "run_cluster_validation"
    fake.write_text(
        "#!/bin/bash\n"
        f'{{ echo "home=$TT_METAL_HOME"; echo "runtime=$TT_METAL_RUNTIME_ROOT"; echo "logs=${{TT_METAL_LOGS_PATH-unset}}";'
        f' echo "cache=$TT_METAL_CACHE"; echo "cwd=$PWD"; echo "args=$*"; }} >"{seen}"\n'
        'touch "$TT_METAL_HOME/generated/fabric/mapping.yaml" || { echo "TT_THROW: Failed to open output file"; exit 1; }\n'
        f'ls -A "$TT_METAL_HOME" >>"{seen}"\n'
        "exit 0\n"
    )
    fake.chmod(0o755)
    return root, fake, seen


def _run(tmp_path, root, fake, as_root=False, **env_extra):
    """The wrapper; ``as_root`` puts an ``id`` that says uid 0 first on PATH."""
    tmpdir = tmp_path / "tmp"
    tmpdir.mkdir(exist_ok=True)
    path = "/usr/local/bin:/usr/bin:/bin"
    if as_root:
        stub = tmp_path / "stub"
        stub.mkdir(exist_ok=True)
        (stub / "id").write_text("#!/bin/sh\necho 0\n")
        (stub / "id").chmod(0o755)
        path = f"{stub}:{path}"
    env = {
        "PATH": path,
        "TTDEV_FABRIC_BIN": str(fake),
        "TTDEV_FABRIC_RUNTIME_ROOT": str(root),
        "TTDEV_FABRIC_CACHE": str(tmp_path / "cache"),
        "TTDEV_DISPATCH_BIN": str(tmp_path / "no-probe"),
        "TTDEV_PCI_DEVICES_DIR": str(tmp_path / "no-pci"),
        "TTDEV_HUGEPAGES_1G_NR": str(tmp_path / "no-pool"),
        "TMPDIR": str(tmpdir),
        **env_extra,
    }
    r = subprocess.run(["bash", str(_SCRIPT)], env=env, capture_output=True, text=True, timeout=30)
    return r, tmpdir


def _seen(path):
    lines = path.read_text().splitlines()
    return dict(line.split("=", 1) for line in lines if "=" in line), [x for x in lines if "=" not in x]


@pytest.fixture(autouse=True)
def _unlock(tmp_path):
    """Let pytest remove the read-only dirs."""
    yield
    for p in [tmp_path / "pinned", tmp_path / "cache", *(tmp_path / "pinned").rglob("*")]:
        if p.is_dir() and not p.is_symlink():
            p.chmod(0o755)


@_not_root
def test_an_unwritable_generated_dir_runs_against_a_private_tree_removed_at_exit(tmp_path):
    root, fake, seen = _tree(tmp_path)
    r, tmpdir = _run(tmp_path, root, fake)
    assert r.returncode == 0, r.stderr
    got, listing = _seen(seen)
    private = Path(got["home"])
    assert private != root and private.parent.parent == tmpdir
    assert got["runtime"] == got["home"] == got["logs"] == got["cwd"] == str(private)
    assert {"generated", "tt_metal", ".hidden"} <= set(
        listing
    ), "every pinned entry is linked, generated is its own dir"
    assert list(tmpdir.iterdir()) == [], "the private tree is gone"
    assert not (root / "generated" / "fabric" / "mapping.yaml").exists(), "nothing is written to the pinned tree"


@_not_root
def test_a_non_root_run_with_a_writable_tree_still_gets_a_private_one(tmp_path):
    root, fake, seen = _tree(tmp_path, locked=())
    r, tmpdir = _run(tmp_path, root, fake)
    assert r.returncode == 0, r.stderr
    assert _seen(seen)[0]["home"] != str(root)
    assert not (root / "generated" / "fabric" / "mapping.yaml").exists()


@_not_root
def test_a_root_run_that_cannot_write_its_tree_gets_a_private_one(tmp_path):
    root, fake, seen = _tree(tmp_path, locked=(), generated=False)
    root.chmod(0o555)
    r, _ = _run(tmp_path, root, fake, as_root=True)
    assert r.returncode == 0, r.stderr
    assert _seen(seen)[0]["home"] != str(root)


@_not_root
def test_an_unwritable_kernel_cache_moves_into_the_private_tree(tmp_path):
    root, fake, seen = _tree(tmp_path)
    cache = tmp_path / "cache"
    cache.mkdir()
    cache.chmod(0o555)
    r, _ = _run(tmp_path, root, fake)
    assert r.returncode == 0, r.stderr
    got, _listing = _seen(seen)
    assert got["cache"] == f"{Path(got['home']).parent}/cache"


@_not_root
def test_an_unwritable_output_dir_moves_into_the_private_tree(tmp_path):
    root, fake, seen = _tree(tmp_path)
    out = tmp_path / "out"
    out.mkdir()
    out.chmod(0o555)
    r, _ = _run(tmp_path, root, fake, TTDEV_FABRIC_OUTPUT=str(out))
    assert r.returncode == 0, r.stderr
    got, _listing = _seen(seen)
    assert f"--output-path {Path(got['home']).parent}/out " in got["args"] + " "


@_not_root
def test_a_failing_validator_still_removes_the_private_tree(tmp_path):
    root, fake, _seen_file = _tree(tmp_path)
    fake.write_text("#!/bin/bash\necho validator-failed\nexit 1\n")
    r, tmpdir = _run(tmp_path, root, fake)
    assert r.returncode == FABRIC_CHECK_CANNOT_CHECK_RC
    assert list(tmpdir.iterdir()) == []


@_not_root
def test_no_private_tree_refuses_before_the_validator_runs(tmp_path):
    root, fake, seen = _tree(tmp_path)
    r, _ = _run(tmp_path, root, fake, TMPDIR=str(tmp_path / "missing"))
    assert r.returncode == FABRIC_CHECK_CANNOT_CHECK_RC, r.stderr
    assert "cannot run without a writable output dir" in r.stderr
    assert not seen.exists(), "the validator was never started"


def test_a_root_run_with_a_writable_tree_uses_it_as_it_is(tmp_path):
    root, fake, seen = _tree(tmp_path, locked=())
    r, tmpdir = _run(tmp_path, root, fake, as_root=True)
    assert r.returncode == 0, r.stderr
    got, _listing = _seen(seen)
    assert got["home"] == got["runtime"] == got["cwd"] == str(root)
    assert got["logs"] == "unset"
    assert (root / "generated" / "fabric" / "mapping.yaml").exists()
    assert list(tmpdir.iterdir()) == []
