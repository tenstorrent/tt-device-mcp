# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""The fabric-check wrapper's dispatch stage runs the probe tray by tray.

On a machine of 2 or more PCI host bridges of 8 chips (the tray probe's 2x4 mesh) the tray probe runs
once per bridge with only that bridge's chips visible, one after another, so at most 8 chips come up at
once instead of the whole galaxy. It must still give every chip a program and fail on any one of them,
and the link stage before it is unchanged. Any other machine runs the whole-mesh gtest probe once.
Runs the wrapper against a stand-in validator, probe and PCI tree: no device is opened.
"""

import subprocess
from pathlib import Path

import pytest

from tt_device_mcp.constants import FABRIC_CHECK_CANNOT_CHECK_RC
from tt_device_mcp.health.monitors.fabric import names_dispatch_cap, names_dispatch_failure

_SCRIPT = Path(__file__).resolve().parent.parent / "deploy" / "tt-device-fabric-check.sh"


def _pci_tree(tmp_path, per_bridge):
    """A sysfs stand-in: ``per_bridge`` Tenstorrent functions under each host bridge (pci0000:00,
    pci0000:40, ...), linked from a bus directory as /sys/bus/pci/devices is, plus one foreign
    function. Returns the bus directory and every Tenstorrent BDF by bridge."""
    devices = tmp_path / "sys-devices"
    bus = tmp_path / "pci-bus"
    bus.mkdir()
    bdfs = {}
    for b, count in enumerate(per_bridge):
        root = f"pci0000:{b * 0x40:02x}"
        bdfs[root] = []
        for i in range(count):
            bdf = f"0000:{b * 0x40 + i + 1:02x}:00.0"
            fn = devices / root / f"0000:{b * 0x40:02x}:01.{i}" / bdf
            fn.mkdir(parents=True)
            (fn / "vendor").write_text("0x1e52\n")
            (bus / bdf).symlink_to(fn)
            bdfs[root].append(bdf)
    other = devices / "pci0000:00" / "0000:ff:00.0"
    other.mkdir(parents=True)
    (other / "vendor").write_text("0x8086\n")
    (bus / "0000:ff:00.0").symlink_to(other)
    return bus, bdfs


_TEST = "MeshWorkloadTestSuite.MeshWorkloadCBUpdate"


def _run(tmp_path, bus, fail_on="", probe_rc=1, probe_sleep=0, skipped=False, **env_extra):
    """The wrapper with a validator that passes and one stand-in for both dispatch probes. It records
    the TT_VISIBLE_DEVICES and arguments of each call, takes ``probe_sleep`` seconds, exits ``probe_rc``
    when that list contains ``fail_on``, and otherwise exits 0 with the gtest's OK line (or, when
    ``skipped``, with gtest's SKIPPED line instead). Tray runs must get no arguments and whole-mesh
    runs the gtest's."""
    root = tmp_path / "root"
    root.mkdir()
    fake = tmp_path / "run_cluster_validation"
    fake.write_text("#!/bin/sh\necho validator-ran\n")
    fake.chmod(0o755)
    calls = tmp_path / "dispatch-calls"
    args = tmp_path / "dispatch-args"
    probe = tmp_path / "distributed_unit_tests"
    probe.write_text(
        "#!/bin/bash\n"
        f'echo "${{TT_VISIBLE_DEVICES-UNSET}}" >>"{calls}"\n'
        f'echo "${{TT_VISIBLE_DEVICES-UNSET}}|$*|slow=${{TT_METAL_SLOW_DISPATCH_MODE-unset}}" >>"{args}"\n'
        'echo "probe opened ${TT_VISIBLE_DEVICES-the whole mesh}"\n'
        f"sleep {probe_sleep}\n"
        f'if [ -n "{fail_on}" ] && [[ "${{TT_VISIBLE_DEVICES-}}" == *"{fail_on}"* ]]; then\n'
        f"  [ {probe_rc} -eq 137 ] && kill -9 $$\n"
        '  echo "  what():  TT_THROW: chip did not run the program"\n'
        f"  exit {probe_rc}\n"
        "fi\n"
        + (f'echo "[  SKIPPED ] {_TEST} (0 ms)"\n' if skipped else f'echo "[       OK ] {_TEST} (581 ms)"\n')
        + "exit 0\n"
    )
    probe.chmod(0o755)
    env = {
        "PATH": "/usr/local/bin:/usr/bin:/bin",
        "TTDEV_FABRIC_BIN": str(fake),
        "TTDEV_FABRIC_RUNTIME_ROOT": str(root),
        "TTDEV_FABRIC_CACHE": str(tmp_path / "cache"),
        "TTDEV_DISPATCH_BIN": str(probe),
        "TTDEV_MESH_DISPATCH_BIN": str(probe),
        "TTDEV_PCI_DEVICES_DIR": str(bus),
        "TTDEV_HUGEPAGES_1G_NR": str(tmp_path / "no-pool"),
        **env_extra,
    }
    r = subprocess.run(["bash", str(_SCRIPT)], env=env, capture_output=True, text=True, timeout=30)
    seen = calls.read_text().splitlines() if calls.exists() else []
    gtest = f"--gtest_filter={_TEST} --gtest_catch_exceptions=0 --gtest_brief=0 --gtest_color=no"
    for line in args.read_text().splitlines() if args.exists() else []:
        visible, argv, slow = line.split("|")
        if visible == "UNSET":
            assert (argv, slow) == (gtest, "slow=unset"), line
        else:
            assert argv == "", line
    return r, seen


def test_a_galaxy_gives_every_chip_a_program_one_bridge_at_a_time(tmp_path):
    bus, bdfs = _pci_tree(tmp_path, [8, 8, 8, 8])
    r, seen = _run(tmp_path, bus)
    assert r.returncode == 0, r.stderr
    assert seen == [",".join(bdfs[root]) for root in sorted(bdfs)]
    covered = [bdf for call in seen for bdf in call.split(",")]
    assert sorted(covered) == sorted(b for group in bdfs.values() for b in group)
    assert len(covered) == len(set(covered)) == 32
    assert "0000:ff:00.0" not in covered
    assert "validator-ran" in r.stderr, "the link stage runs before the dispatch"
    assert "dispatch OK: every chip ran a program (4 trays one at a time)" in r.stderr


def test_one_trays_dispatch_failure_fails_the_check_and_names_the_tray(tmp_path):
    bus, bdfs = _pci_tree(tmp_path, [8, 8, 8, 8])
    bad = sorted(bdfs)[1]
    r, seen = _run(tmp_path, bus, fail_on=bdfs[bad][3])
    assert r.returncode == 1, r.stderr
    assert len(seen) == 2, "stops at the first tray that fails"
    assert names_dispatch_failure(r.stderr)
    assert f"dispatch FAILED on a green fabric on tray {bad} (rc=1): what():  TT_THROW" in r.stderr


@pytest.mark.parametrize("cap_rc", [137, 124], ids=["gnu-timeout", "uutils-timeout"])
def test_a_trays_cap_is_cannot_check_and_names_the_tray(tmp_path, cap_rc):
    bus, bdfs = _pci_tree(tmp_path, [8, 8, 8, 8])
    bad = sorted(bdfs)[2]
    r, seen = _run(tmp_path, bus, fail_on=bdfs[bad][0], probe_rc=cap_rc)
    assert r.returncode == FABRIC_CHECK_CANNOT_CHECK_RC, r.stderr
    assert len(seen) == 3
    assert names_dispatch_cap(r.stderr)
    assert f"without a verdict on tray {bad}" in r.stderr


@pytest.mark.parametrize("split", [[8, 8, 8, 7], [8], [6, 6], []], ids=["chip-missing", "one-bridge", "not-8", "none"])
def test_a_machine_that_does_not_split_into_8_chip_bridges_dispatches_to_the_whole_mesh(tmp_path, split):
    bus, _ = _pci_tree(tmp_path, split)
    r, seen = _run(tmp_path, bus)
    assert r.returncode == 0, r.stderr
    assert seen == ["UNSET"]
    assert "tray-by-tray dispatch needs >= 2 PCI host bridges of 8 chips each" in r.stderr
    assert "dispatch OK: every chip ran a program" in r.stderr
    assert "one at a time" not in r.stderr


def test_the_trays_share_one_cap(tmp_path):
    """The cap bounds the whole stage, not each tray: a slow late tray runs out of the time left and
    is cannot_check, so the stage never outlasts the cap however many trays run."""
    bus, bdfs = _pci_tree(tmp_path, [8, 8, 8, 8])
    r, seen = _run(tmp_path, bus, probe_sleep=5, TTDEV_DISPATCH_TIMEOUT="8")
    assert r.returncode == FABRIC_CHECK_CANNOT_CHECK_RC, r.stderr
    assert len(seen) == 2, "the second tray gets only what the first left of the cap"
    assert names_dispatch_cap(r.stderr)
    assert f"without a verdict on tray {sorted(bdfs)[1]}" in r.stderr


@pytest.mark.parametrize(
    "split", [[1, 1, 1, 1], [4], [2]], ids=["4-bridges-of-1", "one-bridge-of-4", "one-bridge-of-2"]
)
def test_any_machine_size_gets_one_whole_mesh_run(tmp_path, split):
    """The probe test opens whatever mesh the machine has, so a box of any size gets one run over
    every chip, with the probe's own test named, and passes on its OK line."""
    bus, _ = _pci_tree(tmp_path, split)
    r, seen = _run(tmp_path, bus, TT_METAL_SLOW_DISPATCH_MODE="1")
    assert r.returncode == 0, r.stderr
    assert seen == ["UNSET"]
    assert "dispatch OK: every chip ran a program" in r.stderr


def test_a_probe_that_exits_0_without_running_its_test_is_cannot_check(tmp_path):
    """gtest exits 0 when its test skips itself; that measured nothing, so it is neither a pass nor a
    dispatch failure."""
    bus, _ = _pci_tree(tmp_path, [4])
    r, seen = _run(tmp_path, bus, skipped=True)
    assert r.returncode == FABRIC_CHECK_CANNOT_CHECK_RC, r.stderr
    assert seen == ["UNSET"]
    assert "dispatch probe ran no test" in r.stderr
    assert not names_dispatch_failure(r.stderr)
    assert "dispatch OK" not in r.stderr
