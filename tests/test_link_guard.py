# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Spec 03 I132: the link guard on a fake sysfs and a fake process table."""

import os
import re
import stat
import subprocess
import threading

import pytest

from tt_device_mcp import job_reap, link_guard
from tt_device_mcp.health.monitors import pci

ROOT_PORT, CHIP = "0000:80:01.6", "0000:86:00.0"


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
    """A fake host with no reset running: ``add(idx, chip, port, link_up)`` puts a chip below a root port."""
    tree, bus = tmp_path / "devices" / "pci0000:80", tmp_path / "bus"
    bus.mkdir()
    proc = tmp_path / "proc"
    proc.mkdir()
    monkeypatch.setattr(pci, "PCI_DEVICES_DIR", bus)
    monkeypatch.setattr(job_reap, "PROC_DIR", str(proc))

    def add(idx="0", chip=CHIP, port=ROOT_PORT, link_up=True):
        pdir = tree / port
        pdir.mkdir(parents=True, exist_ok=True)
        (pdir / "config").write_bytes(_port_config(link_up))
        (pdir / "current_link_speed").write_text("2.5 GT/s PCIe\n")
        (pdir / "current_link_width").write_text("16\n")
        cdir = pdir / chip
        cdir.mkdir()
        (cdir / "remove").write_text("")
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
    return add


@pytest.fixture
def guard(tmp_path):
    return link_guard.LinkGuard(link_guard.removal_logger(str(tmp_path / "log" / "removals.log")))


def _log(tmp_path) -> str:
    return (tmp_path / "log" / "removals.log").read_text()


def test_a_chip_whose_link_dropped_is_removed_and_logged_in_utc_and_pacific_with_its_port_link_and_trigger(
    host, guard, tmp_path
):
    cdir = host(link_up=False)
    assert guard.tick() == [CHIP]
    assert (cdir / "remove").read_text() == "1"
    line = _log(tmp_path)
    assert re.match(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d UTC / \d\d:\d\d:\d\d P[SD]T \| removed 0000:86:00.0 ", line)
    assert f"root port {ROOT_PORT}" in line and "link 2.5 GT/s PCIe x16" in line and "link down" in line
    assert line.count("\n") == 1
    assert stat.S_IMODE(os.stat(tmp_path / "log" / "removals.log").st_mode) == 0o644


def test_a_healthy_chip_is_left_alone_and_nothing_is_logged(host, guard, tmp_path):
    cdir = host(link_up=True)
    assert guard.tick() == []
    assert (cdir / "remove").read_text() == ""
    assert _log(tmp_path) == ""


def test_a_chip_already_off_the_kernels_bus_is_absent_and_the_others_are_still_watched(host, guard):
    host("0", link_up=True)
    gone = host("1", chip="0000:87:00.0", port="0000:80:01.7", link_up=False)
    (pci.SYSFS_CLASS_DIR / "tenstorrent!1" / "device").unlink()
    (pci.SYSFS_CLASS_DIR / "tenstorrent!1").rmdir()
    assert set(link_guard.chip_links()) == {"0"}
    assert guard.tick() == []
    assert (gone / "remove").read_text() == ""


@pytest.mark.parametrize(
    "argv", [("tt-smi", "-glx_reset"), ("sudo", "tt-smi", "-r", "0"), ("python3", "-m", "tt_smi", "--reset", "1")]
)
def test_it_stands_down_while_any_chip_reset_runs_and_acts_on_the_next_tick_after_it_exits(host, guard, argv):
    cdir = host(link_up=False)
    pdir = host.reset(4242, *argv)
    assert guard.tick() == []
    assert (cdir / "remove").read_text() == ""
    (pdir / "cmdline").unlink()
    pdir.rmdir()
    assert guard.tick() == [CHIP]


def test_a_process_that_only_reads_the_chips_is_no_reset(host, guard):
    host(link_up=False)
    host.reset(4242, "tt-smi", "-s")
    assert guard.tick() == [CHIP]


def test_a_reset_that_starts_between_the_scan_and_the_remove_stops_the_remove(host, guard, monkeypatch):
    cdir = host(link_up=False)
    real = link_guard.link_trigger

    def trigger_then_reset(bdf, port):
        host.reset(4242, "tt-smi", "-glx_reset")
        return real(bdf, port)

    monkeypatch.setattr(link_guard, "link_trigger", trigger_then_reset)
    assert guard.tick() == []
    assert (cdir / "remove").read_text() == ""


def test_a_failed_remove_is_logged_as_failed(host, guard, tmp_path):
    cdir = host(link_up=False)
    (cdir / "remove").unlink()
    (cdir / "remove").mkdir()
    guard.tick()
    assert "| remove failed (" in _log(tmp_path)


def test_a_remove_blocked_in_the_kernel_is_logged_after_its_wait_and_never_started_twice(
    host, guard, tmp_path, monkeypatch
):
    cdir = host(link_up=False)
    (cdir / "remove").unlink()
    os.mkfifo(cdir / "remove")  # a write blocks until a reader opens it
    monkeypatch.setattr(link_guard, "REMOVE_WAIT_SEC", 0.1)
    guard.tick()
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


def test_a_remove_that_keeps_failing_is_logged_once(host, guard, tmp_path):
    cdir = host(link_up=False)
    (cdir / "remove").unlink()
    (cdir / "remove").mkdir()
    for _ in range(3):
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
