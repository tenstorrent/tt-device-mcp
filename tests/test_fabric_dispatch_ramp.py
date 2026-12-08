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

_SCRIPT = Path(__file__).resolve().parent.parent / "deploy" / "tt-device-fabric-check.sh"


def _start(tmp_path, probe_sleep):
    """The wrapper in its own session, whole-mesh dispatch, with a probe that records its pid and sleeps."""
    bus, _ = _pci_tree(tmp_path, [])
    root = tmp_path / "root"
    root.mkdir()
    validator = tmp_path / "run_cluster_validation"
    validator.write_text("#!/bin/sh\necho validator-ran\n")
    validator.chmod(0o755)
    pidfile = tmp_path / "probe-pid"
    probe = tmp_path / "distributed_program_dispatch"
    probe.write_text(f'#!/bin/bash\necho $$ >"{pidfile}.tmp"\nmv "{pidfile}.tmp" "{pidfile}"\nsleep {probe_sleep}\nexit 0\n')
    probe.chmod(0o755)
    env = {
        "PATH": "/usr/local/bin:/usr/bin:/bin",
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
    return proc, int(pidfile.read_text())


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
    procs = []
    yield procs.append
    for proc in procs:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        proc.communicate()


def test_the_dispatch_probe_stays_in_the_checks_process_group(tmp_path, cleanup):
    proc, probe = _start(tmp_path, probe_sleep=30)
    cleanup(proc)
    assert os.getpgid(probe) == proc.pid, "a probe in a group of its own is out of the AER guard's reach"


def test_a_paused_dispatch_resumes_and_passes(tmp_path, cleanup):
    proc, probe = _start(tmp_path, probe_sleep=2)
    cleanup(proc)
    os.killpg(proc.pid, signal.SIGSTOP)
    assert _wait_state(probe, {"T"}), "the group's stop must reach the probe"
    assert proc.poll() is None
    os.killpg(proc.pid, signal.SIGCONT)
    out, err = proc.communicate(timeout=30)
    assert proc.returncode == 0, err
    assert "dispatch OK" in err


def test_an_abort_kills_the_dispatch_probe_and_the_check(tmp_path, cleanup):
    proc, probe = _start(tmp_path, probe_sleep=30)
    cleanup(proc)
    os.killpg(proc.pid, signal.SIGKILL)
    proc.communicate(timeout=30)
    assert proc.returncode == -signal.SIGKILL, "the check does not end as a pass"
    assert _wait_state(probe, {None, "Z"}), "no probe is left running on the chips"
