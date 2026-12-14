# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Spec 03 I132: the link guard, the dead-chip containment alone, for a host whose device the broker must not own.

Every LINK_WATCH_SEC it reads, for each chip the kernel lists, the port directly above it (the port's own config space
and link speed, never the chip) and PCI-removes a chip that read dead on two ticks in a row, so no reader on the host
reaches a dead chip: its link dropped, or it trained down to WATCH_SLOW_LINK_GTS and tt-kmd logged an ARC failure for
it (I131's trigger, with the kernel log as its only heartbeat). Every chip dead in one tick is logged and none removed.
Each removal is one line in REMOVAL_LOG. It holds no device lock, opens no chip and runs no job, health or fabric check, reset, ladder
rung or power cycle: the host's own team owns recovery. While any chip reset runs on the host (a process
``is_reset_argv`` names, whoever started it, and ``is_real_reset`` keeps) it reads and removes nothing, and it resumes
on the next tick after the last one exits. It refuses to start while the broker is active on the host, and stops when one becomes active.
"""

from __future__ import annotations

import logging
import os
import signal
import subprocess
import threading
import time
from datetime import datetime, timezone
from typing import Optional
from zoneinfo import ZoneInfo

from tt_device_mcp import device_holders, job_reap
from tt_device_mcp.health import pcie_quiet
from tt_device_mcp.health.monitors import pci
from tt_device_mcp.health.monitors.hostpci import WATCH_SLOW_LINK_GTS, link_below_speed
from tt_device_mcp.health.recovery import ipmi_guard
from tt_device_mcp.telemetry import (
    KMD_LOG_LOOKBACK_SEC,
    LINK_WATCH_SEC,
    KmdArcReads,
    kernel_log_since,
)

REMOVAL_LOG = "/var/log/tt-device-link-guard/removals.log"
# A bare ipmitool UBB reset returns while the BMC still holds the tray's links down: no removal until this long after
# it (a tt-smi or wrapper that sent it waits for the links itself).
UBB_RESET_SETTLE_SEC = 90.0
# Where a sandboxed test's stand-in reset runs from. A reset-looking process whose program lives under one of these and
# that holds no chip device is a stub, not a reset.
SCRATCH_DIRS = ("/dev/shm", "/tmp", "/run/user")
_LAUNCHERS = frozenset({"sudo", "env", "nice", "ionice", "timeout", "nohup", "setsid", "stdbuf", "bash", "sh", "dash"})
# How long a removal's log line waits for its remove: one behind a hung endpoint can block in the kernel for good.
REMOVE_WAIT_SEC = 5.0
BROKER_UNIT = "tt-device-broker.service"
SYSTEMCTL_TIMEOUT_SEC = 10
# How often a running guard checks that no broker has started beside it since.
BROKER_RECHECK_SEC = 10.0
# The refusal's exit code; the unit does not restart on it.
EXIT_BROKER_ACTIVE = 2


def chip_links() -> dict:
    """``{chip: (address, port above it)}`` for every chip the kernel lists. A chip already off the kernel's bus is
    absent: nothing to guard."""
    out = {}
    for idx in pci.sysfs_chip_ids():
        bdf = pci.chip_pci_bdf(idx)
        port = pci.parent_bridge(bdf)
        if bdf and port:
            out[idx] = (bdf, port)
    return out


def is_reset_argv(argv: list) -> bool:
    """Whether ``argv`` resets chips: a tt-smi chip reset, a Galaxy tray reset (a wrapper given the flag too; only an
    option counts, so a file named for it does not), or an ipmitool BMC UBB reset."""
    options = [a for a in argv if str(a).startswith("-")]
    return job_reap.is_chip_reset_argv(argv) or ipmi_guard.is_mesh_reset(options) or ipmi_guard.is_ubb_reset(argv)


def _program(argv: list) -> str:
    """The word that names what runs: argv[0], or the script after a launcher or interpreter (``sudo -E env A=1
    /opt/x/tt-smi -r``, ``bash /opt/x/reset.sh``), skipping options and env assignments; inline code (``python -c``)
    runs argv[0]. A launcher's option value (``timeout 600 ...``) is not parsed: it reads as the program, a bare name.
    """
    for word in argv:
        if word == "-c":
            return argv[0]
        if not word.startswith("-") and not job_reap._ENV_ASSIGNMENT.match(word) and not _is_launcher(word):
            return word
    return ""


def _is_launcher(word: str) -> bool:
    name = os.path.basename(word)
    return name in _LAUNCHERS or name.startswith(("python", "perl"))


def _in_scratch(pid: int, word: str) -> bool:
    """Whether ``word`` is a path (a relative one to the process's cwd) under SCRATCH_DIRS. A bare name (looked up on
    PATH) or an unreadable cwd is not. Symlinks are resolved only for a path already under them, so a path elsewhere
    (a hung network mount) is never touched."""
    if "/" not in word:
        return False
    try:
        base = "" if word.startswith("/") else os.readlink(f"{job_reap.PROC_DIR}/{pid}/cwd")
    except OSError:
        return False
    path = os.path.normpath(os.path.join(base, word))
    return _under_scratch(path) and _under_scratch(os.path.realpath(path))


def _under_scratch(path: str) -> bool:
    return any(path == d or path.startswith(d + "/") for d in SCRATCH_DIRS)


def _holds_chip(pid: int) -> bool:
    """Whether the process or any of ``job_reap.job_processes`` of it (its descendants, and what shares its process
    group or session) has a /dev/tenstorrent fd open, from the /proc fd links alone. An fd directory that cannot be
    read counts as holding."""
    for p in {pid, *job_reap.job_processes(pid)}:
        try:
            if device_holders._fd_dir_holds_device(f"{job_reap.PROC_DIR}/{p}/fd"):
                return True
        except PermissionError:
            return True
        except OSError:
            continue
    return False


def is_real_reset(pid: int, argv: list) -> bool:
    """Whether a process ``is_reset_argv`` names resets chips. One that runs from a scratch tree (a sandboxed test's
    stub) is one only while it or a descendant holds a chip device; any other (the installed tt-smi, even waiting on
    the BMC with no device open) always is."""
    return not _in_scratch(pid, _program(argv)) or _holds_chip(pid)


def resets_running() -> dict:
    """``{pid: argv}`` of every chip reset running on the host, from the process table alone."""
    try:
        names = os.listdir(job_reap.PROC_DIR)
    except OSError:
        return {0: ["process table unreadable"]}
    out = {}
    for name in names:
        if name.isdigit():
            argv = job_reap._proc_argv(int(name))
            if is_reset_argv(argv) and is_real_reset(int(name), argv):
                out[int(name)] = argv
    return out


def link_state(bdf: str, port: str) -> tuple:
    """``(link active, speed in GT/s)`` of the chip at ``bdf``'s link, read at the port above it alone; None where the
    port does not tell."""
    active = pcie_quiet.port_link_active(pci.PCI_DEVICES_DIR / port)
    speed = link_below_speed(bdf, port)[0] if active else None
    return active, speed


def _attr(bdf: str, name: str) -> str:
    try:
        return (pci.PCI_DEVICES_DIR / bdf / name).read_text().strip()
    except OSError:
        return "?"


def _root_port(bdf: str) -> str:
    top = bdf
    while (up := pci.parent_bridge(top)) is not None:
        top = up
    return top


def broker_active() -> bool:
    """Whether the broker's unit is active here. A systemctl that does not answer counts as active."""
    try:
        r = subprocess.run(
            ["systemctl", "is-active", "--quiet", BROKER_UNIT], timeout=SYSTEMCTL_TIMEOUT_SEC, stdin=subprocess.DEVNULL
        )
    except FileNotFoundError:
        return False
    except (OSError, subprocess.SubprocessError):
        return True
    return r.returncode == 0


class _UtcPacific(logging.Formatter):
    """``2026-06-11 15:25:04 UTC / 08:25:04 PDT``, as the broker's own log stamps a line (without importing it)."""

    def formatTime(self, record, datefmt=None):  # noqa: ARG002 - datefmt unused by design
        dt = datetime.fromtimestamp(record.created, tz=timezone.utc)
        try:
            pacific = dt.astimezone(ZoneInfo("America/Los_Angeles")).strftime(" / %H:%M:%S %Z")
        except Exception:  # noqa: BLE001 - no tz database: UTC alone
            pacific = ""
        return f"{dt:%Y-%m-%d %H:%M:%S} UTC{pacific}"


def removal_logger(path: str = REMOVAL_LOG) -> logging.Logger:
    """A logger writing world-readable lines stamped in UTC and Pacific time to ``path``."""
    os.makedirs(os.path.dirname(path), mode=0o755, exist_ok=True)
    handler = logging.FileHandler(path)
    os.chmod(path, 0o644)
    handler.setFormatter(_UtcPacific(fmt="%(asctime)s | %(message)s"))
    log = logging.getLogger("tt-device-link-guard")
    log.handlers[:] = [handler]
    log.setLevel(logging.INFO)
    log.propagate = False
    return log


class LinkGuard:
    def __init__(self, removals: logging.Logger) -> None:
        self._removals = removals
        self._removing: dict = {}  # address -> the thread of its remove
        self._failed: set = set()  # addresses whose last remove failed: retried each tick, logged once
        self._resets: dict = {}
        self._dead: dict = {}  # address -> its trigger, on the last tick
        self._all_logged = False
        self._slow_since: dict = {}  # address -> wall time its link was first seen at WATCH_SLOW_LINK_GTS
        # Wall time of the guard's start or the last tick that saw a reset: kernel lines before it do not count.
        self._reset_seen = time.time()
        self._kmd = KmdArcReads(lambda since: kernel_log_since(since))
        self._settle_until = 0.0  # monotonic time before which nothing is removed, after a bare UBB reset
        self.stop = threading.Event()

    def tick(self) -> list:
        """One read. Returns the addresses it removed."""
        resets = resets_running()
        if resets:
            self._stand_down(resets)
            return []
        if self._resets:
            print("link-guard: no chip reset runs; watching again", flush=True)
            self._resets = {}
        if time.monotonic() < self._settle_until:
            return []
        watched, dead, slow = {}, {}, {}
        for idx, (bdf, port) in sorted(chip_links().items(), key=lambda kv: int(kv[0])):
            busy = self._removing.get(bdf)
            if busy is not None and busy.is_alive():
                continue
            active, speed = link_state(bdf, port)
            if active is None:
                continue
            watched[bdf] = port
            if active is False:
                dead[bdf] = "link down (Data Link Layer Link Active clear at the port above it)"
            elif speed is not None and speed <= WATCH_SLOW_LINK_GTS:
                slow[bdf] = speed
        wall = time.time()
        self._slow_since = {b: self._slow_since.get(b, wall) for b in slow}
        for bdf, line in self._kmd_arc_failed().items():
            dead[bdf] = f"link {slow[bdf]:g} GT/s with tt-kmd logging '{line}' for it"
        if dead and set(dead) >= set(watched):
            # Every chip at once is no one chip's link (a host or tray event): the host's own team owns it.
            if not self._all_logged:
                self._removals.info(f"none removed: every watched chip read dead in one tick: {dead}")
            self._all_logged = True
            self._dead = {}
            return []
        self._all_logged = False
        removed = []
        for bdf, trigger in dead.items():
            if bdf not in self._dead:  # dead on the last tick too
                continue
            # A reset that started since this tick's scan takes links down itself: neither tick counts.
            late = resets_running()
            if late:
                self._stand_down(late)
                return removed
            self._contain(bdf, watched[bdf], trigger)
            removed.append(bdf)
        self._dead = dead
        return removed

    def _stand_down(self, resets: dict) -> None:
        """A chip reset runs: forget every chip's last reading. When only UBB resets run (a bare ipmitool, with no
        tt-smi or wrapper waiting on the BMC), remove nothing for a while after the last is seen."""
        if not self._resets:
            shown = {pid: " ".join(argv)[:200] for pid, argv in resets.items()}
            print(f"link-guard: standing down while a chip reset runs: {shown}", flush=True)
        self._resets = resets
        self._dead, self._slow_since = {}, {}
        self._reset_seen = time.time()
        if all(ipmi_guard.is_ubb_reset(argv) for argv in resets.values()):
            self._settle_until = time.monotonic() + UBB_RESET_SETTLE_SEC

    def _kmd_arc_failed(self) -> dict:
        """``{address: line}`` for each chip at WATCH_SLOW_LINK_GTS that a tt-kmd ARC failure line names, from the
        newest kernel-log read (KmdArcReads) back to KMD_LOG_LOOKBACK_SEC before it was first seen so, never before
        the guard started or the last reset it saw."""
        if not self._slow_since:
            return {}
        since = float(int(max(self._reset_seen, min(self._slow_since.values()) - KMD_LOG_LOOKBACK_SEC)))
        failed = self._kmd.failures(since, time.monotonic())
        return {b: failed[b.lower()] for b in self._slow_since if b.lower() in failed}

    def _contain(self, bdf: str, port: str, trigger: str) -> None:
        link = f"{_attr(port, 'current_link_speed')} x{_attr(port, 'current_link_width')}"
        outcome: list = []

        def remove() -> None:
            try:
                (pci.PCI_DEVICES_DIR / bdf / "remove").write_text("1")
                outcome.append("removed")
            except OSError as e:
                outcome.append(f"remove failed ({e})")

        t = threading.Thread(target=remove, name=f"link-guard-remove-{bdf}", daemon=True)
        self._removing[bdf] = t
        t.start()
        t.join(REMOVE_WAIT_SEC)
        result = outcome[0] if outcome else f"remove still running after {REMOVE_WAIT_SEC:g} s"
        if result.startswith("remove failed"):
            if bdf in self._failed:
                return
            self._failed.add(bdf)
        else:
            self._failed.discard(bdf)
        self._removals.info(f"{result} {bdf} (root port {_root_port(port)}, link {link}): {trigger}")

    def run(self) -> int:
        """Ticks until stopped (0), or until a broker is found active here (EXIT_BROKER_ACTIVE): the broker then owns
        the device's containment, and a removal under it would leave it a chip it never saw go."""
        checked = time.monotonic()
        while not self.stop.is_set():
            if time.monotonic() - checked >= BROKER_RECHECK_SEC:
                checked = time.monotonic()
                if broker_active():
                    print(f"link-guard: {BROKER_UNIT} is active on this host; stopping", flush=True)
                    return EXIT_BROKER_ACTIVE
            try:
                self.tick()
            except Exception as e:  # noqa: BLE001 - the guard must outlive any one bad read
                print(f"link-guard: read failed: {e!r}", flush=True)
            self.stop.wait(LINK_WATCH_SEC)
        return 0


def main(removals: Optional[logging.Logger] = None) -> int:
    if broker_active():
        print(f"link-guard: refusing to start: {BROKER_UNIT} is active on this host", flush=True)
        return EXIT_BROKER_ACTIVE
    guard = LinkGuard(removals or removal_logger())
    signal.signal(signal.SIGTERM, lambda *_: guard.stop.set())
    links = chip_links()
    blind = sorted(bdf for bdf, port in links.values() if link_state(bdf, port)[0] is None)
    print(f"link-guard: watching {len(links)} chip(s); removals go to {REMOVAL_LOG}", flush=True)
    if blind:
        print(f"link-guard: the port above {', '.join(blind)} does not report link state; never removed", flush=True)
    return guard.run()
