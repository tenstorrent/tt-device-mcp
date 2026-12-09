# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""The fabric check's dispatch probe is reachable by the broker's AER guard (spec 03 I118).

The guard pauses and, on a second rise, kills the check's whole process group. A dispatch probe the
cap's `timeout` moved into a group of its own ran outside that: it could bring a tray's chips up while
the guard watched nothing it could stop. These tests start the wrapper as the broker does (its own
session, so its own group), park a stand-in probe and signal the group. No device is opened.
"""

import os
import signal
import subprocess
import time
from pathlib import Path

import pytest

from tests.test_fabric_tray_dispatch import _pci_tree
from tt_device_mcp import telemetry

_SCRIPT = Path(__file__).resolve().parent.parent / "deploy" / "tt-device-fabric-check.sh"


def _start(tmp_path, corrected=0):
    """The wrapper in its own session with a probe that records its pid and waits for release or a signal:
    whole-mesh dispatch, or, with ``corrected``, two bridges of 8 chips whose first chip the probe gives that
    many Advisory Non-Fatal records."""
    bus, bdfs = _pci_tree(tmp_path, [8, 8] if corrected else [])
    root = tmp_path / "root"
    root.mkdir()
    validator = tmp_path / "run_cluster_validation"
    validator.write_text("#!/bin/sh\necho validator-ran\n")
    validator.chmod(0o755)
    pidfile = tmp_path / "probe-pid"
    release = tmp_path / "release-probe"
    os.mkfifo(release)
    release_write = release.open("r+b", buffering=0)
    probe = tmp_path / "distributed_program_dispatch"
    rise = ""
    if corrected:
        rise = f'printf "NonFatalErr {corrected}\\n" >"{bus / bdfs[sorted(bdfs)[0]][0]}/aer_dev_correctable"\n'
    probe.write_text(
        f'#!/bin/bash\necho $$ >"{pidfile}.tmp"\nmv "{pidfile}.tmp" "{pidfile}"\n{rise}[ ! -e "{release}" ] || read -r <"{release}"\nexit 0\n'
    )
    probe.chmod(0o755)
    env = {
        "PATH": "/usr/local/bin:/usr/bin:/bin",
        "TTDEV_FABRIC_STAGE_GAP_SEC": "0",
        "TTDEV_FABRIC_TRAY_GAP_SEC": "0",
        "TTDEV_FABRIC_BIN": str(validator),
        "TTDEV_FABRIC_RUNTIME_ROOT": str(root),
        "TTDEV_FABRIC_CACHE": str(tmp_path / "cache"),
        "TTDEV_DISPATCH_BIN": str(probe),
        "TTDEV_PCI_DEVICES_DIR": str(bus),
        "TTDEV_HUGEPAGES_1G_NR": str(tmp_path / "no-pool"),
    }
    proc = subprocess.Popen(
        ["bash", str(_SCRIPT)],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    deadline = time.monotonic() + 20
    while not pidfile.exists():
        assert proc.poll() is None and time.monotonic() < deadline, "the probe never started"
        time.sleep(0.05)
    return proc, int(pidfile.read_text()), release_write


def _state(pid):
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0]
    except FileNotFoundError:
        return None


def _wait_state(pid, states, seconds=5):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if _state(pid) in states:
            return True
        time.sleep(0.02)
    return False


@pytest.fixture
def cleanup():
    started = []
    yield started.append
    for proc, release_write in started:
        release_write.close()
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        try:
            proc.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, signal.SIGCONT)
            os.killpg(proc.pid, signal.SIGKILL)
            proc.communicate(timeout=5)


def test_the_dispatch_probe_stays_in_the_checks_process_group(tmp_path, cleanup):
    proc, probe, release_write = _start(tmp_path)
    cleanup((proc, release_write))
    assert os.getpgid(probe) == proc.pid, "a probe in a group of its own is out of the AER guard's reach"


def _switch_tree(tmp_path):
    """One chip behind a PCIe switch: root port 0000:00:01.0, switch ports 01:00.0 and 02:00.0, chip 03:00.0."""
    top = tmp_path / "sys-devices" / "pci0000:00" / "0000:00:01.0"
    chip_dir = top / "0000:01:00.0" / "0000:02:00.0" / "0000:03:00.0"
    chip_dir.mkdir(parents=True)
    (chip_dir / "vendor").write_text("0x1e52\n")
    bus = tmp_path / "pci-bus"
    bus.mkdir()
    (bus / "0000:03:00.0").symlink_to(chip_dir)
    return bus, {"pci0000:00": ["0000:03:00.0"]}


_UNCORRECTABLE = ("aer_dev_nonfatal", "UncorMalfTLP 1\\nTOTAL_ERR_NONFATAL 1\\n")


def _corrected(row, n):
    return ("aer_dev_correctable", f"{row} {n}\\nTOTAL_ERR_COR {n}\\n")


def _aer_run(
    tmp_path, bump=None, bump_after=0.3, gap_ms=100, preset=None, probe_sleep=30, switch=False, rows=_UNCORRECTABLE
):
    """The wrapper on a 2 x 8 chip tree whose probe, ``bump_after`` seconds in, raises an AER counter
    (``bump``: "chip" or "port", of the first chip of the first bridge; ``rows``: the counter file and its
    text, by default one uncorrectable non-fatal record) and then sleeps ``probe_sleep``.
    Returns the result, the seconds it took, the chip and port BDFs, and the probe's pid file."""
    bus, bdfs = _switch_tree(tmp_path) if switch else _pci_tree(tmp_path, [8, 8])
    chip = bdfs[sorted(bdfs)[0]][0]
    chip_dir = bus / chip
    port_dir = (bus / chip).resolve().parent
    if switch:
        port_dir = port_dir.parent.parent
    port = port_dir.name
    if preset:
        (chip_dir / "aer_dev_correctable").write_text(f"RxErr {preset}\nNonFatalErr {preset}\nTOTAL_ERR_COR {preset}\n")
        (chip_dir / "aer_dev_nonfatal").write_text(f"UncorMalfTLP {preset}\nTOTAL_ERR_NONFATAL {preset}\n")
    other_chip = bus / bdfs[sorted(bdfs)[-1]][0]
    target = {"chip": chip_dir, "port": port_dir, "other_tray": other_chip}.get(bump)
    root = tmp_path / "root"
    root.mkdir()
    validator = tmp_path / "run_cluster_validation"
    validator.write_text("#!/bin/sh\necho validator-ran\n")
    validator.chmod(0o755)
    pidfile = tmp_path / "probe-pid"
    probe = tmp_path / "distributed_program_dispatch"
    lines = ["#!/bin/bash", f'echo $$ >>"{pidfile}"']
    if target:
        lines.append(f'sleep {bump_after}; printf "{rows[1]}" >"{target}/{rows[0]}"')
    lines += [f"sleep {probe_sleep}", "exit 0", ""]
    probe.write_text("\n".join(lines))
    probe.chmod(0o755)
    env = {
        "PATH": "/usr/local/bin:/usr/bin:/bin",
        "TTDEV_FABRIC_STAGE_GAP_SEC": "0",
        "TTDEV_FABRIC_TRAY_GAP_SEC": "0",
        "TTDEV_FABRIC_BIN": str(validator),
        "TTDEV_FABRIC_RUNTIME_ROOT": str(root),
        "TTDEV_FABRIC_CACHE": str(tmp_path / "cache"),
        "TTDEV_DISPATCH_BIN": str(probe),
        "TTDEV_PCI_DEVICES_DIR": str(bus),
        "TTDEV_HUGEPAGES_1G_NR": str(tmp_path / "no-pool"),
        "TTDEV_FABRIC_RAMP_GAP_MS": str(gap_ms),
    }
    start = time.monotonic()
    r = subprocess.run(["bash", str(_SCRIPT)], env=env, capture_output=True, text=True, timeout=60)
    return r, time.monotonic() - start, chip, port, pidfile


def _assert_stopped(r, took, chip, port, pidfile):
    assert r.returncode == 1, "an AER stop mid-dispatch is an unhealthy check, never a pass or a cannot-check"
    assert "dispatch STOPPED on tray" in r.stderr
    assert f"chip {chip} (root port {port})" in r.stderr, r.stderr
    assert "dispatch OK" not in r.stderr
    assert took < 10, "the probe is killed, not waited out"
    pids = [int(p) for p in pidfile.read_text().split()]
    assert len(pids) == 1, "the remaining trays are not dispatched"
    assert _wait_state(pids[0], {None, "Z"}), "no probe is left running on the chips"


@pytest.mark.parametrize(
    "where, counter, text",
    [
        ("chip", "aer_dev_nonfatal", "UncorMalfTLP 1\\nTOTAL_ERR_NONFATAL 1\\n"),
        ("chip", "aer_dev_fatal", "DLP 1\\nTOTAL_ERR_FATAL 1\\n"),
        ("port", "aer_dev_nonfatal", "UncorMalfTLP 1\\nTOTAL_ERR_NONFATAL 1\\n"),
        ("port", "aer_dev_fatal", "DLP 1\\nTOTAL_ERR_FATAL 1\\n"),
        ("port", "aer_rootport_total_err_nonfatal", "1\\n"),
    ],
)
def test_an_uncorrectable_record_during_the_dispatch_stops_it_and_fails_the_check(tmp_path, where, counter, text):
    rows = (counter, text)
    _assert_stopped(*_aer_run(tmp_path, bump=where, rows=rows))


@pytest.mark.parametrize("n", [1, 3])
def test_a_few_corrected_records_on_a_chip_do_not_fail_the_dispatch(tmp_path, n):
    r, took, chip, port, pidfile = _aer_run(tmp_path, bump="chip", rows=_corrected("NonFatalErr", n), probe_sleep=1)
    assert r.returncode == 0, r.stderr
    assert "dispatch OK: every chip ran a program (2 trays one at a time)" in r.stderr
    assert len(pidfile.read_text().split()) == 2, "every tray still gets its dispatch"


@pytest.mark.parametrize("n", [1, 3, 40])
def test_routine_link_noise_on_a_root_port_does_not_fail_the_dispatch(tmp_path, n):
    r, took, chip, port, pidfile = _aer_run(tmp_path, bump="port", rows=_corrected("BadTLP", n), probe_sleep=1)
    assert r.returncode == 0, r.stderr
    assert "dispatch OK" in r.stderr


def test_corrected_records_on_a_chip_at_the_stop_count_stop_the_dispatch(tmp_path):
    script = _SCRIPT.read_text()
    assert f"AER_STOP_COUNT={telemetry.AER_STOP_COUNT}\n" in script, "the script's stop count mirrors the broker's"
    assert telemetry.AER_CHECK_ROOT_STOP_COUNT == 1, "the script stops a root port on one counted record"
    _assert_stopped(*_aer_run(tmp_path, bump="chip", rows=_corrected("NonFatalErr", telemetry.AER_STOP_COUNT)))


def test_one_corrected_record_the_broker_counts_on_a_root_port_stops_the_dispatch(tmp_path):
    _assert_stopped(*_aer_run(tmp_path, bump="port", rows=_corrected("NonFatalErr", 1)))


def test_the_root_port_behind_a_pcie_switch_is_the_one_watched_and_named(tmp_path):
    r, took, chip, port, pidfile = _aer_run(tmp_path, bump="port", switch=True)
    assert port == "0000:00:01.0"
    assert r.returncode == 1, r.stderr
    assert f"chip {chip} (root port {port})" in r.stderr, r.stderr


def test_errors_on_a_tray_not_yet_dispatched_are_not_forgotten(tmp_path):
    """A counter that rises on tray 2 while tray 1 runs is compared with its value before tray 1 began."""
    r, took, chip, port, pidfile = _aer_run(tmp_path, bump="other_tray", bump_after=0, probe_sleep=0)
    assert r.returncode == 1, r.stderr
    assert "dispatch STOPPED" in r.stderr
    assert len(pidfile.read_text().split()) == 1, "tray 2 is not dispatched"


def test_counters_that_do_not_move_during_the_dispatch_pass(tmp_path):
    r, took, chip, port, pidfile = _aer_run(tmp_path, bump=None, preset=5, probe_sleep=0)
    assert r.returncode == 0, r.stderr
    assert "dispatch OK: every chip ran a program (2 trays one at a time)" in r.stderr
    assert len(pidfile.read_text().split()) == 2, "every tray still gets its dispatch"


def test_the_watch_polls_once_per_ramp_gap(tmp_path):
    (tmp_path / "a").mkdir()
    (tmp_path / "b").mkdir()
    fast = _aer_run(tmp_path / "a", bump="chip", bump_after=0.1, gap_ms=100)
    slow = _aer_run(tmp_path / "b", bump="chip", bump_after=0.1, gap_ms=1500)
    assert fast[0].returncode == slow[0].returncode == 1
    assert slow[1] >= 1.4, "no look before the first gap has passed"
    assert fast[1] < slow[1] - 0.5, "a short gap sees the rise sooner"


@pytest.mark.parametrize("corrected", [0, 3])
def test_a_paused_dispatch_resumes_and_passes(tmp_path, cleanup, corrected):
    """What the guard does on a corrected rise below its stop count: stop the group, then continue it."""
    proc, probe, release_write = _start(tmp_path, corrected=corrected)
    cleanup((proc, release_write))
    os.killpg(proc.pid, signal.SIGSTOP)
    assert _wait_state(probe, {"T"}), "the group's stop must reach the probe"
    assert proc.poll() is None
    os.killpg(proc.pid, signal.SIGCONT)
    release_write.write(b"release\n")
    (tmp_path / "release-probe").unlink()
    out, err = proc.communicate(timeout=30)
    assert proc.returncode == 0, err
    assert "dispatch OK" in err


def test_an_abort_kills_the_dispatch_probe_and_the_check(tmp_path, cleanup):
    proc, probe, release_write = _start(tmp_path)
    cleanup((proc, release_write))
    os.killpg(proc.pid, signal.SIGKILL)
    proc.communicate(timeout=30)
    assert proc.returncode == -signal.SIGKILL, "the check does not end as a pass"
    assert _wait_state(probe, {None, "Z"}), "no probe is left running on the chips"
