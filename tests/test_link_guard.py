# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Spec 03 I132: the link guard on a fake sysfs and a fake process table."""

import os
import re
import stat
import subprocess
import threading
import time

import pytest

from tt_device_mcp import device_holders, job_reap, link_guard
from tt_device_mcp.health.monitors import pci

ROOT_PORT, CHIP = "0000:80:01.6", "0000:86:00.0"
OTHER_PORT, OTHER = "0000:80:01.7", "0000:87:00.0"


def _port_config(link_up: bool) -> bytes:
    """256 bytes of a port's config space: one PCI Express capability at 0x40 that reports DLLLA."""
    cfg = bytearray(256)
    cfg[0x06] = 0x10  # capability list
    cfg[0x34] = 0x40
    cfg[0x40] = 0x10  # PCI Express capability, the last
    cfg[0x40 + 0x0C : 0x40 + 0x10] = (1 << 20).to_bytes(4, "little")  # DLLLA reporting capable
    cfg[0x40 + 0x12 : 0x40 + 0x14] = (0x2000 if link_up else 0).to_bytes(2, "little")
    return bytes(cfg)


@pytest.fixture
def host(tmp_path, monkeypatch):
    """A fake host with no reset running and an empty kernel log: ``add(idx, chip, port, link_up, speed)`` puts a chip
    below a root port; ``add.kmd`` is the kernel log's text."""
    tree, bus = tmp_path / "devices" / "pci0000:80", tmp_path / "bus"
    bus.mkdir()
    proc = tmp_path / "proc"
    proc.mkdir()
    monkeypatch.setattr(pci, "PCI_DEVICES_DIR", bus)
    monkeypatch.setattr(job_reap, "PROC_DIR", str(proc))
    monkeypatch.setattr(link_guard, "kernel_log_since", lambda since: add.kmd)

    def add(idx="0", chip=CHIP, port=ROOT_PORT, link_up=True, speed="16.0 GT/s PCIe"):
        pdir = tree / port
        pdir.mkdir(parents=True, exist_ok=True)
        (pdir / "config").write_bytes(_port_config(link_up))
        (pdir / "current_link_speed").write_text(f"{speed}\n")
        (pdir / "current_link_width").write_text("16\n")
        cdir = pdir / chip
        cdir.mkdir()
        (cdir / "remove").write_text("")
        (cdir / "device").write_text("0xb140\n")
        for bdf, d in ((port, pdir), (chip, cdir)):
            if not (bus / bdf).exists():
                (bus / bdf).symlink_to(d)
        node = pci.SYSFS_CLASS_DIR / f"tenstorrent!{idx}"
        node.mkdir()
        (node / "device").symlink_to(cdir)
        return cdir

    def reset(pid, *argv):
        (proc / str(pid)).mkdir()
        (proc / str(pid) / "cmdline").write_bytes(b"\0".join(a.encode() for a in argv) + b"\0")
        return proc / str(pid)

    add.reset = reset
    add.kmd = ""
    return add


@pytest.fixture
def pair(host):
    """The chip under test beside a healthy one, so it is never every chip: ``pair(link_up, speed)`` -> its dir."""

    def make(link_up=True, speed="16.0 GT/s PCIe"):
        host("1", chip=OTHER, port=OTHER_PORT)
        return host("0", link_up=link_up, speed=speed)

    make.reset = host.reset
    make.host = host
    return make


@pytest.fixture
def guard(tmp_path):
    return link_guard.LinkGuard(link_guard.removal_logger(str(tmp_path / "log" / "removals.log")))


def _log(tmp_path) -> str:
    return (tmp_path / "log" / "removals.log").read_text()


def test_a_chip_whose_link_dropped_on_two_ticks_is_removed_and_logged_in_utc_and_pacific_with_its_port_link_and_trigger(
    pair, guard, tmp_path
):
    cdir = pair(link_up=False)
    assert guard.tick() == []
    assert (cdir / "remove").read_text() == ""
    assert guard.tick() == [CHIP]
    assert (cdir / "remove").read_text() == "1"
    line = _log(tmp_path)
    assert re.match(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d UTC / \d\d:\d\d:\d\d P[SD]T \| removed 0000:86:00.0 ", line)
    assert f"root port {ROOT_PORT}" in line and "link 16.0 GT/s PCIe x16" in line and "link down" in line
    assert line.count("\n") == 1
    assert stat.S_IMODE(os.stat(tmp_path / "log" / "removals.log").st_mode) == 0o644


def test_a_link_down_on_one_tick_then_up_is_never_removed(pair, guard):
    cdir = pair(link_up=False)
    assert guard.tick() == []
    (cdir.parent / "config").write_bytes(_port_config(True))
    assert guard.tick() == []
    (cdir.parent / "config").write_bytes(_port_config(False))
    assert guard.tick() == []
    assert (cdir / "remove").read_text() == ""


def test_every_chip_down_in_one_tick_removes_none_and_logs_one_line(host, guard, tmp_path):
    dirs = [host(str(i), chip=f"0000:{0x86 + i:02x}:00.0", port=f"0000:80:01.{i}", link_up=False) for i in range(4)]
    for _ in range(3):
        assert guard.tick() == []
    assert all((d / "remove").read_text() == "" for d in dirs)
    assert _log(tmp_path).count("none removed: every watched chip read dead in one tick") == 1


def test_a_chip_down_on_a_tick_when_every_chip_was_down_waits_for_a_second_tick_of_its_own(pair, guard):
    cdir = pair(link_up=False)
    other = cdir.parent.parent / OTHER_PORT
    (other / "config").write_bytes(_port_config(False))
    assert guard.tick() == []
    (other / "config").write_bytes(_port_config(True))
    assert guard.tick() == []
    assert guard.tick() == [CHIP]


def test_a_port_that_does_not_report_link_state_is_never_removed(pair, guard):
    cdir = pair(link_up=False)
    (cdir.parent / "config").write_bytes(b"")
    for _ in range(3):
        assert guard.tick() == []
    assert (cdir / "remove").read_text() == ""


def test_a_link_at_2_5_gts_with_a_kmd_arc_failure_line_is_removed_on_the_second_tick(pair, guard, tmp_path):
    pair(speed="2.5 GT/s PCIe")
    pair.host.kmd = "Dec 14 09:00:00 h kernel: tenstorrent 0000:86:00.0: Failed to send ARC message\n"
    assert guard.tick() == []
    assert guard.tick() == [CHIP]
    assert "link 2.5 GT/s with tt-kmd logging 'Failed to send ARC message' for it" in _log(tmp_path)


@pytest.mark.parametrize(
    "speed, kmd",
    [
        ("2.5 GT/s PCIe", ""),  # slow, but no ARC failure logged
        ("2.5 GT/s PCIe", "tenstorrent 0000:87:00.0: Failed to send ARC message"),  # another chip's line
        ("5.0 GT/s PCIe", "tenstorrent 0000:86:00.0: Failed to set initial power state"),  # above 2.5 GT/s
        ("Unknown", "tenstorrent 0000:86:00.0: Failed to set initial power state"),  # speed unreadable
    ],
)
def test_a_slow_link_is_removed_only_at_2_5_gts_with_its_own_kmd_line(pair, guard, speed, kmd):
    cdir = pair(speed=speed)
    pair.host.kmd = kmd
    for _ in range(3):
        assert guard.tick() == []
    assert (cdir / "remove").read_text() == ""


def _kmd_line_at(at: float):
    """A kernel log whose one ARC failure line for the chip was logged at ``at`` (epoch s): read only from before it."""
    line = f"tenstorrent {CHIP}: Failed to send ARC message\n"
    return lambda since: line if since <= at else ""


def test_kernel_lines_before_a_reset_the_guard_saw_do_not_count(pair, guard, monkeypatch):
    cdir = pair(speed="2.5 GT/s PCIe")
    guard._reset_seen -= 100  # a guard started 100 s ago; its line came 50 s ago, before the reset below
    monkeypatch.setattr(link_guard, "kernel_log_since", _kmd_line_at(time.time() - 50))
    pdir = pair.reset(4242, "tt-smi", "-r")
    guard.tick()
    (pdir / "cmdline").unlink()
    pdir.rmdir()
    for _ in range(4):
        assert guard.tick() == []
    assert (cdir / "remove").read_text() == ""


def test_kernel_lines_before_the_guard_started_do_not_count(pair, monkeypatch, tmp_path):
    cdir = pair(speed="2.5 GT/s PCIe")
    monkeypatch.setattr(link_guard, "kernel_log_since", _kmd_line_at(time.time() - 60))
    guard = link_guard.LinkGuard(link_guard.removal_logger(str(tmp_path / "log" / "removals.log")))
    for _ in range(4):
        assert guard.tick() == []
    assert (cdir / "remove").read_text() == ""


def test_a_kernel_line_after_the_guard_started_removes_on_the_second_tick(pair, guard, monkeypatch):
    pair(speed="2.5 GT/s PCIe")
    monkeypatch.setattr(link_guard, "kernel_log_since", _kmd_line_at(guard._reset_seen + 1))
    assert guard.tick() == []
    assert guard.tick() == [CHIP]


def test_a_kernel_log_read_that_blocks_never_delays_a_dropped_link_removal(host, guard, monkeypatch):
    host("2", chip="0000:88:00.0", port="0000:80:01.5")  # healthy, so neither is every chip
    host("1", chip=OTHER, port=OTHER_PORT, speed="2.5 GT/s PCIe")  # slow: the guard reads the kernel log for it
    cdir = host("0", link_up=False)
    release = threading.Event()
    monkeypatch.setattr(link_guard, "kernel_log_since", lambda since: release.wait(30) and "")
    try:
        start = time.monotonic()
        assert guard.tick() == [] and guard.tick() == [CHIP]
        assert time.monotonic() - start < 2
        assert (cdir / "remove").read_text() == "1"
    finally:
        release.set()


def test_a_healthy_chip_is_left_alone_and_nothing_is_logged(pair, guard, tmp_path):
    cdir = pair(link_up=True)
    assert guard.tick() == []
    assert guard.tick() == []
    assert (cdir / "remove").read_text() == ""
    assert _log(tmp_path) == ""


def test_a_chip_already_off_the_kernels_bus_is_absent_and_the_others_are_still_watched(host, guard):
    host("0", link_up=True)
    gone = host("1", chip=OTHER, port=OTHER_PORT, link_up=False)
    (pci.SYSFS_CLASS_DIR / "tenstorrent!1" / "device").unlink()
    (pci.SYSFS_CLASS_DIR / "tenstorrent!1").rmdir()
    assert set(link_guard.chip_links()) == {"0"}
    assert guard.tick() == [] and guard.tick() == []
    assert (gone / "remove").read_text() == ""


@pytest.mark.parametrize(
    "argv",
    [
        ("tt-smi", "-glx_reset"),
        ("sudo", "tt-smi", "-r", "0"),
        ("python3", "-m", "tt_smi", "--reset", "1"),
        ("tt-smi", "--reset=0,1"),
        ("tt-smi", "-r0"),
        ("sudo", "-E", "env", "A=1", "tt-smi", "-r"),
        ("/opt/lab/run-reset.sh", "-glx_reset"),
    ],
)
def test_it_stands_down_while_any_chip_reset_runs_and_counts_on_two_ticks_after_it_exits(pair, guard, argv):
    cdir = pair(link_up=False)
    guard.tick()
    pdir = pair.reset(4242, *argv)
    assert guard.tick() == [] and guard.tick() == []
    assert (cdir / "remove").read_text() == ""
    (pdir / "cmdline").unlink()
    pdir.rmdir()
    assert guard.tick() == []
    assert guard.tick() == [CHIP]


@pytest.mark.parametrize(
    "argv",
    [
        ("ipmitool", "-I", "lanplus", "raw", "0x30", "0x8b", "0xff", "0xff", "0x1"),
        ("sudo", "/usr/bin/ipmitool", "raw", "48", "139", "0", "0", "0"),
    ],
)
def test_after_a_ubb_reset_exits_nothing_is_removed_until_its_settle_ends(pair, guard, monkeypatch, argv):
    clock = [1000.0]
    monkeypatch.setattr(link_guard.time, "monotonic", lambda: clock[0])
    cdir = pair(link_up=False)
    guard.tick()
    pdir = pair.reset(4242, *argv)
    assert guard.tick() == []
    (pdir / "cmdline").unlink()
    pdir.rmdir()
    clock[0] += link_guard.UBB_RESET_SETTLE_SEC - 1
    assert guard.tick() == [] and guard.tick() == []
    assert (cdir / "remove").read_text() == ""
    clock[0] += 1
    assert guard.tick() == []
    assert guard.tick() == [CHIP]


def test_a_tt_smi_galaxy_reset_and_its_ipmitool_child_add_no_settle(pair, guard):
    cdir = pair(link_up=False)
    guard.tick()
    smi = pair.reset(4242, "tt-smi", "-glx_reset")
    ipmi = pair.reset(4243, "ipmitool", "raw", "0x30", "0x8b", "0xff", "0xff", "0x1")
    assert guard.tick() == []
    for pdir in (ipmi, smi):
        (pdir / "cmdline").unlink()
        pdir.rmdir()
    assert guard.tick() == []
    assert guard.tick() == [CHIP]
    assert (cdir / "remove").read_text() == "1"


@pytest.fixture
def chip_node(tmp_path, monkeypatch):
    """A fake /dev/tenstorrent node (the suite points DEVICE_DIR away from the real one)."""
    dev = tmp_path / "dev"
    dev.mkdir()
    (dev / "0").write_text("")
    monkeypatch.setattr(device_holders, "DEVICE_DIR", str(dev))
    return dev / "0"


def _stub_run(pair, guard, argv, device_fd=None):
    """Two ticks with the chip's link down, a process running ``argv`` (holding a chip device if ``device_fd``)
    from the second: the addresses removed."""
    pair(link_up=False)
    guard.tick()
    pdir = pair.reset(4242, *argv)
    if device_fd:
        (pdir / "fd").mkdir()
        (pdir / "fd" / "3").symlink_to(device_fd)
    return guard.tick() + guard.tick()


def test_a_real_tt_smi_reset_with_no_device_open_stands_the_guard_down(pair, guard):
    assert _stub_run(pair, guard, ("/usr/local/bin/tt-smi", "-glx_reset")) == []
    assert "/usr/local/bin/tt-smi" in guard._resets[4242]


@pytest.mark.parametrize(
    "argv",
    [
        ("/dev/shm/shard3/bin/tt-smi", "-glx_reset"),
        ("python3", "/tmp/stub/tt-smi", "-r", "0"),
        ("sudo", "-E", "env", "A=1", "/dev/shm/x/tt-smi", "-glx_reset"),
        ("bash", "/dev/shm/x/reset.sh", "-glx_reset"),
        ("/dev/shm/x/../x/reset.sh", "-glx_reset"),
    ],
)
def test_a_scratch_stub_with_no_device_open_does_not_stand_the_guard_down(pair, guard, chip_node, argv):
    assert CHIP in _stub_run(pair, guard, argv)


@pytest.mark.parametrize("argv", [("/dev/shm/shard3/bin/tt-smi", "-glx_reset"), ("python3", "/dev/shm/x/tt-smi", "-r")])
def test_a_scratch_stub_holding_a_device_stands_the_guard_down(pair, guard, chip_node, argv):
    assert _stub_run(pair, guard, argv, device_fd=chip_node) == []


def test_a_relative_stub_path_is_read_against_the_processs_cwd(pair, guard, chip_node):
    pair(link_up=False)
    guard.tick()
    pdir = pair.reset(4242, "./tt-smi", "-glx_reset")
    (pdir / "cwd").symlink_to("/dev/shm/shard3")
    assert CHIP in guard.tick() + guard.tick()
    (pdir / "cwd").unlink()
    (pdir / "cwd").symlink_to("/opt/lab")
    assert guard.tick() + guard.tick() == []


def test_inline_code_runs_the_interpreter_not_a_path_inside_the_code(pair, guard):
    argv = ("/usr/bin/python3", "-c", "open('/dev/shm/x')", "-glx_reset")
    assert _stub_run(pair, guard, argv) == []


def test_a_launchers_option_value_is_no_program_so_the_process_counts(pair, guard):
    assert _stub_run(pair, guard, ("timeout", "600", "/dev/shm/x/reset.sh", "-glx_reset")) == []


def test_a_fd_directory_that_cannot_be_read_counts_as_holding_a_chip(pair, guard, monkeypatch):
    def denied(fd_dir):
        raise PermissionError(fd_dir)

    monkeypatch.setattr(device_holders, "_fd_dir_holds_device", denied)
    assert _stub_run(pair, guard, ("/dev/shm/x/tt-smi", "-glx_reset")) == []


def test_a_path_outside_the_scratch_trees_is_never_resolved(pair, guard, monkeypatch):
    def hung(path):
        raise AssertionError(f"resolved {path}")

    monkeypatch.setattr(link_guard.os.path, "realpath", hung)
    assert _stub_run(pair, guard, ("/mnt/nfs/venv/bin/tt-smi", "-glx_reset")) == []


def test_a_scratch_stub_whose_descendant_holds_a_device_stands_the_guard_down(pair, guard, chip_node, monkeypatch):
    pair(link_up=False)
    guard.tick()
    pair.reset(4242, "/dev/shm/x/tt-smi", "-glx_reset")
    child = pair.reset(4243, "tt-metal-child")
    (child / "fd").mkdir()
    (child / "fd" / "3").symlink_to(chip_node)
    monkeypatch.setattr(link_guard.job_reap, "job_processes", lambda pid: {4243: None})
    assert guard.tick() + guard.tick() == []


@pytest.mark.parametrize(
    "argv",
    [
        ("/opt/lab/run-reset.sh", "/tmp/out", "-glx_reset"),
        ("bash", "/opt/lab/reset.sh", "/dev/shm/log", "-glx_reset"),
        ("tt-smi", "-glx_reset"),
        ("/usr/bin/ipmitool", "raw", "0x30", "0x8b", "0xff", "0xff", "0x1"),
    ],
)
def test_a_reset_whose_program_is_outside_the_scratch_trees_stands_down_whatever_its_other_words(pair, guard, argv):
    assert _stub_run(pair, guard, argv) == []


@pytest.mark.parametrize(
    "argv",
    [
        ("tt-smi", "-s"),
        ("bash", "-c", "tt-smi -r"),
        ("ipmitool", "raw", "0x30", "0x8c", "0"),
        ("ipmitool", "sel"),
        ("tail", "-f", "/var/log/glx_reset.log"),
    ],
)
def test_a_process_that_resets_nothing_is_no_reset(pair, guard, argv):
    pair(link_up=False)
    pair.reset(4242, *argv)
    guard.tick()
    assert guard.tick() == [CHIP]


def test_a_reset_that_starts_between_the_scan_and_the_remove_stops_the_remove(pair, guard, monkeypatch):
    cdir = pair(link_up=False)
    guard.tick()
    real = link_guard.link_state

    def state_then_reset(bdf, port):
        if not (job_reap.PROC_DIR and os.path.exists(os.path.join(job_reap.PROC_DIR, "4242"))):
            pair.reset(4242, "tt-smi", "-glx_reset")
        return real(bdf, port)

    monkeypatch.setattr(link_guard, "link_state", state_then_reset)
    assert guard.tick() == []
    assert (cdir / "remove").read_text() == ""
    monkeypatch.setattr(link_guard, "link_state", real)
    pdir = os.path.join(job_reap.PROC_DIR, "4242")
    os.unlink(os.path.join(pdir, "cmdline"))
    os.rmdir(pdir)
    assert guard.tick() == []  # neither tick around the reset counts
    assert guard.tick() == [CHIP]


def test_a_failed_remove_is_logged_as_failed(pair, guard, tmp_path):
    cdir = pair(link_up=False)
    (cdir / "remove").unlink()
    (cdir / "remove").mkdir()
    guard.tick()
    guard.tick()
    assert "| remove failed (" in _log(tmp_path)


def test_a_remove_blocked_in_the_kernel_is_logged_after_its_wait_and_never_started_twice(
    pair, guard, tmp_path, monkeypatch
):
    cdir = pair(link_up=False)
    (cdir / "remove").unlink()
    os.mkfifo(cdir / "remove")  # a write blocks until a reader opens it
    monkeypatch.setattr(link_guard, "REMOVE_WAIT_SEC", 0.1)
    for _ in range(4):
        guard.tick()
    assert _log(tmp_path).count("remove still running after 0.1 s 0000:86:00.0") == 1
    with open(cdir / "remove") as f:  # let the writer go
        assert f.read() == "1"


def test_it_refuses_to_start_while_the_broker_is_active(monkeypatch, tmp_path):
    calls = []

    def run(argv, **kw):
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 0)

    monkeypatch.setattr(link_guard.subprocess, "run", run)
    monkeypatch.setattr(link_guard, "LinkGuard", lambda *a: pytest.fail("the guard started beside the broker"))
    assert link_guard.main(removals=object()) == link_guard.EXIT_BROKER_ACTIVE
    assert calls == [["systemctl", "is-active", "--quiet", "tt-device-broker.service"]]


@pytest.mark.parametrize(
    "answer, active",
    [(3, False), (FileNotFoundError(), False), (subprocess.TimeoutExpired("systemctl", 10), True)],
)
def test_the_broker_is_active_only_when_systemctl_says_so_or_does_not_answer(monkeypatch, answer, active):
    def run(argv, **kw):
        if isinstance(answer, BaseException):
            raise answer
        return subprocess.CompletedProcess(argv, answer)

    monkeypatch.setattr(link_guard.subprocess, "run", run)
    assert link_guard.broker_active() is active


def test_a_stop_during_a_tick_ends_the_run_after_that_tick(monkeypatch, guard):
    ticks = []

    def tick():
        ticks.append(1)
        guard.stop.set()

    monkeypatch.setattr(guard, "tick", tick)
    t = threading.Thread(target=guard.run)
    t.start()
    t.join(5)
    assert not t.is_alive() and ticks == [1]


def test_the_cli_verb_runs_the_guard_and_returns_its_exit_code(monkeypatch):
    import sys

    from tt_device_mcp import cli

    monkeypatch.setattr(sys, "argv", ["tt-device-mcp", "link-guard"])
    monkeypatch.setattr(link_guard, "main", lambda: 7)
    assert cli.main() == 7


def test_a_remove_that_keeps_failing_is_logged_once(pair, guard, tmp_path):
    cdir = pair(link_up=False)
    (cdir / "remove").unlink()
    (cdir / "remove").mkdir()
    for _ in range(4):
        guard.tick()
    assert _log(tmp_path).count("| remove failed (") == 1


def test_a_running_guard_stops_when_a_broker_becomes_active_beside_it(monkeypatch, guard):
    monkeypatch.setattr(link_guard, "BROKER_RECHECK_SEC", 0.0)
    monkeypatch.setattr(link_guard, "LINK_WATCH_SEC", 0.0)
    monkeypatch.setattr(guard, "tick", lambda: [])
    answers = iter([False, True])
    monkeypatch.setattr(link_guard, "broker_active", lambda: next(answers))
    assert guard.run() == link_guard.EXIT_BROKER_ACTIVE


def test_the_guards_own_modules_never_load_the_broker():
    import subprocess as sp
    import sys

    code = "import sys, tt_device_mcp.link_guard; sys.exit('tt_device_mcp.server' in sys.modules)"
    assert sp.run([sys.executable, "-c", code]).returncode == 0
