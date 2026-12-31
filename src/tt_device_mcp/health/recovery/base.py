# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Shared, platform-invariant recovery machinery: the failed-reset ledger, the auto-recovery
rate-limit ledger, and scoped reset execution. Every reset in the broker — the health gate and
the reset tool alike — goes through :class:`RecoveryMechanism` so they cannot drift apart on
what "safe" means."""

from __future__ import annotations

import asyncio
import contextlib
import fcntl
import importlib.metadata
import json
import logging
import math
import os
import re
import subprocess
import time
from collections import deque
from datetime import datetime
from pathlib import Path
from typing import Awaitable, Callable, Optional

from tt_device_mcp import aio, metrics, pre_reset_scan, privileges
from tt_device_mcp.constants import DEVICE_RESET_OVERRUN_SEC, DEVICE_RESET_TIMEOUT_SEC
from tt_device_mcp.health import chip_state, cpld_dump, hardware_fault, iommu_mode, pcie_quiet
from tt_device_mcp.health import pci_writer as _pci_writer_mod
from tt_device_mcp.health.evidence import health_dir, health_event
from tt_device_mcp.health.monitors import pci
from tt_device_mcp.health.monitors.heartbeat import returned_chips
from tt_device_mcp.health.pci_writer import PCI_WRITER, PciWedged
from tt_device_mcp.health.post_reset import FABRIC_DEBT, LAST_ENDED
from tt_device_mcp.health.recovery import ipmi_guard, power_cycle_reason
from tt_device_mcp.health.recovery.power_cycle_reason import PowerCycleReason

# System-broker resets run as transient scopes under this prefix so PID 1 owns them.
# A daemon without systemd uses the local lock below for the same restart-adoption contract.
RESET_SCOPE_PREFIX = "ttdev-reset-"
LOCAL_RESET_NAME = "ttdev-local-reset"
LOCAL_RESET_LOCK = "local-reset.lock"

# `tt-smi -glx_reset` re-powers every tray, counts a 30 s settle, then waits up to 100 s for every chip
# to show up in /dev/tenstorrent. Either line marks the start of that wait (spec 04 I81).
# The pinned tt-smi (I123) prints GLX_RECOUNT instead, right after the re-power and with no settle.
GLX_RECOUNT = r"Recount after reset: \d+/\d+ chips present"
GLX_DRIVER_WAIT = re.compile(rf"Waiting for all \d+ chips to show up|Waiting for (\d+) seconds: \1\b|{GLX_RECOUNT}")

# Spec 04 I97: tt-smi's last line when a chip never showed up in that wait. It then exits 1 with no
# POST_RESET and no board re-init, so every chip it did find is left ARC-not-ready: the reset FAILED.
# The pinned tt-smi (I123) says GLX_CHIPS_MISSING there and exits 4: it ran POST_RESET on the chips that are back,
# but no board re-init.
GLX_CHIPS_MISSING = r"Only \d+/\d+ chips back\."
GLX_DRIVER_WAIT_GAVE_UP = re.compile(rf"Didn't find all \d+ chips\b[^\n]*giving up|{GLX_CHIPS_MISSING}")

# Spec 04 I123: the pinned tt-smi exits 1 with this when every chip is back, took POST_RESET and has its ARC running,
# and only Ethernet links inside the box are down (it looks at the links in no other case).
GLX_ONLY_LINKS_DOWN = re.compile(
    r"Error: chip \S+ \(tray \S+\) has Ethernet port\(s\) \[[\d, ]+\] down\b.* after reset\."
)
# The same for a chip left with another IOMMU type than the others: it prints this only when all else passed.
GLX_ONLY_IOMMU_TYPE = re.compile(r"Error: chip \S+ does not have the IOMMU type \S+ of the others\b")

# Spec 04 I97 (c): tt-smi's tray re-power, the IPMI UBB reset it runs before the 30 s settle (tt-smi's only
# raw IPMI call in a mesh reset; the bytes are not spelled out here, spec 04 I23), or the settle or driver
# wait that follow it. A failed mesh reset whose output has neither never re-powered the trays: the reset
# did not run, as opposed to a re-power that ran and left a chip off the bus.
GLX_TRAY_REPOWER = re.compile(
    rf"ipmitool raw\b|Waiting for \d+ seconds: \d+|Waiting for all \d+ chips to show up|{GLX_RECOUNT}", re.IGNORECASE
)
# The settle and the driver wait start only once that IPMI call returned. tt-smi raises this when the call
# failed in both of its modes and exits before the settle: its command line alone then re-powered nothing.
GLX_TRAY_REPOWER_FOLLOWED = re.compile(
    rf"Waiting for \d+ seconds: \d+|Waiting for all \d+ chips to show up|{GLX_RECOUNT}", re.IGNORECASE
)
GLX_TRAY_REPOWER_FAILED = re.compile(r"IPMI command failed\b", re.IGNORECASE)


def glx_tray_repower_ran(text: str) -> bool:
    """Spec 04 I97 (c): whether a `tt-smi -glx_reset`'s output shows the tray re-power ran."""
    text = str(text or "")
    if GLX_TRAY_REPOWER_FOLLOWED.search(text):
        return True
    return bool(GLX_TRAY_REPOWER.search(text)) and not GLX_TRAY_REPOWER_FAILED.search(text)


def tt_smi_installed() -> tuple[str, bool]:
    """Spec 04 I123: the tt-smi in the broker's venv, read from disk on each call (an update may swap it), as
    (its version, plus ``+g<commit>`` for one installed from git, whether that git one has ``--glx_reset_tries``).
    A release carries no commit and never gets the flag. ("", False) when it cannot be read. Never raises."""
    try:
        dist = importlib.metadata.distribution("tt-smi")
        origin = json.loads(dist.read_text("direct_url.json") or "{}")
        commit = (origin.get("vcs_info") or {}).get("commit_id")
        if not commit:
            return dist.version, False
        main = Path(str(dist.locate_file("tt_smi/tt_smi.py"))).read_text(encoding="utf-8")
        return f"{dist.version}+g{commit}", '"--glx_reset_tries"' in main
    except Exception:  # noqa: BLE001 - a reset never waits on its label
        return "", False


def _reset_facts(argv: list, text: str) -> dict:
    """What ``reset_done`` says about the tool and the reset: which tt-smi ran and, for a mesh reset, whether the tray
    re-power ran (spec 04 I97 (c)) and, when tt-smi printed it, how many tries it took (I123)."""
    facts: dict = {"tt_smi": tt_smi_installed()[0]}
    if "-glx_reset" in argv:
        facts["tray_repower"] = glx_tray_repower_ran(text)
        again = re.findall(r"Resetting again \(try (\d+) of \d+\)", text)
        if again or re.search(GLX_RECOUNT, text):
            facts["tries"] = int(again[-1]) if again else 1
    return facts


# Spec 03 I83. tt-smi prints this when the driver's POST_RESET on a chip fails after a mesh reset's
# re-power: the reset marker did not read back zero, and the driver has just cleared the chip's
# needs_hw_init, so from here every read of that chip is a real bus read again.
GLX_POST_RESET_FAILED = re.compile(r"POST_RESET failed for device /dev/tenstorrent/(\d+)\.")

# Spec 04 I123: the pinned tt-smi gave up on a PCI write of its own (its rescan, or a chip's unbind, IOMMU type or
# bind) and left that process blocked in the kernel.
GLX_PCI_WRITE_STUCK = re.compile(r"Warning: (?:PCI rescan|IOMMU type change)[^\n]* not done after \d+ s")

# A PCI rescan write or a chip's `remove` waits on the kernel's PCI rescan/remove lock and
# on the device it walks; behind a hung endpoint it can block for good. Every such write goes through
# the one in-flight writer (health.pci_writer): the first that does not return in this long latches
# PCI-wedged, and its thread may stay blocked in the kernel until the power cycle.
PCI_SYSFS_WRITE_TIMEOUT_SEC = _pci_writer_mod.PCI_SYSFS_WRITE_TIMEOUT_SEC


def _scoped_rescan() -> None:
    """The bare rescan write: only the Tenstorrent root ports' buses (pcie_guard.rescan_tt_root_ports),
    never /sys/bus/pci/rescan. Raises OSError when there is no such port to rescan."""
    from tt_device_mcp.health.recovery import pcie_guard  # the package imports this module

    pcie_guard.rescan_tt_root_ports()


async def pci_rescan(context: str = "", write: Optional[Callable[[], object]] = None) -> None:
    """One PCI rescan of the Tenstorrent root ports through the one in-flight PCI writer, bounded by
    PCI_SYSFS_WRITE_TIMEOUT_SEC. Raises OSError, or PciWedged (an asyncio.TimeoutError) on a timeout or when the writer
    refuses it (PCI-wedged, or an earlier write still blocked): either way the calling rung failed. A timeout is
    journaled (pci_rescan_timeout) and latches PCI-wedged, which requests the power cycle. ``write`` replaces the bare
    sysfs write (a module's own stubbable rescan function); ``context`` names the rung in the journal.

    A chip it added back gets the others' IOMMU mode at once, before a process opens it (spec 03 I134); not while a
    reset step runs, as tt-smi counts the chips then. A failure there fails no rung; a hang there is a hang of this call.
    """
    fn = write if write is not None else _scoped_rescan
    refused = PCI_WRITER.latched or bool(PCI_WRITER.pending())
    try:
        await PCI_WRITER.write(context or "PCI rescan", fn, timeout=PCI_SYSFS_WRITE_TIMEOUT_SEC)
    except PciWedged:
        if not refused:
            health_event("pci_rescan_timeout", context=context, timeout_s=PCI_SYSFS_WRITE_TIMEOUT_SEC)
        raise
    if not chip_state.recovering():
        _, hung = await iommu_mode.restore(log.info)
        if hung:
            raise PciWedged(hung)


def pci_wedged_refusal(context: str, log) -> str:
    """Why a PCI-dependent rung may not run now (the PCI-wedged latch is set), or "". Journaled and
    logged: the rung is skipped and counts as failed at once."""
    if not PCI_WRITER.latched:
        return ""
    why = f"PCI-wedged ({PCI_WRITER.reason}); the power cycle is requested"
    log(f"{context} skipped: {why}")
    health_event("pci_wedged_rung_skipped", context=context, reason=PCI_WRITER.reason)
    return why


# A reset that did not fix the device will not fix it on the next attempt either,
# and each extra reset is another chance to trip the root complex into the fatal
# path that resets the host. After a failed reset+verify we stop resetting for
# this long. The device stays flagged throughout, so no tenant job reaches it.
RESET_COOLDOWN_SEC = 600

# Spec 04 I78. The I81 rescan at tt-smi's driver wait repeats this often while an isolated chip is
# still missing, at most this many rescans in all: 20 x 5 s spans tt-smi's 100 s driver wait.
DRIVER_WAIT_RESCAN_EVERY_SEC = 5
DRIVER_WAIT_RESCAN_TRIES = 20
# Spec 04 I123: the pinned tt-smi counts chips right after the re-power, so the first rescan waits this long by
# itself: the 30 s the released one settles first. That tt-smi can end sooner than this; the reset then waits out the
# rest, so the broker touches no chip earlier after a re-power than with the released one.
RECOUNT_SETTLE_SEC = 30
# Spec 04 I69: the settle after the rescan of removed chips' bridges that runs before a mesh reset.
BRIDGE_RESCAN_SETTLE_SEC = 3
# Spec 04 I97: once this many rescans in the driver wait have not brought an isolated chip back, its
# bridge gets one Secondary Bus Reset (the rescans then go on): a re-powered chip whose link did not
# retrain on its own trains after an SBR, and the wait still has most of its 100 s left.
DRIVER_WAIT_SBR_AFTER_TRIES = 4

# The escalation latch stops an episode climbing twice, but "does not repeat" must never mean
# "never again": keyed on the episode alone, a recovery that failed left the ladder with nothing to
# do and the device HELD until a human noticed — measured at 25 minutes with a tenant queued behind
# it, and unbounded by construction, because the latch clears only on a recovery that by definition
# never came. So the latch EXPIRES: after this long the episode may climb again. Long enough that a
# rung is never hammered, finite so the ladder always continues.
HOLD_ESCALATION_REARM_SEC = int(os.environ.get("TT_DEVICE_MCP_HOLD_REARM_SEC", "1800"))

# The last recovery rung, and the highest-risk change in this repo: the host power cycle. A
# reset recovers an idle device cheaply; a power cycle takes EVERY tenant's work down with the box.
# It is armed by default because without it a dropped ASIC holds the device forever, but it is
# opt-OUT per host (TT_DEVICE_MCP_AUTO_POWER_CYCLE=0) and rate-limited, and the rate limit is durable on
# disk (see read_auto_recovery_ledger) because a reboot the ledger did not record is a reboot the
# next boot repeats: a loop. The min interval is wall-clock and so spans the reboot itself, which
# is what makes it the loop guard; the per-boot cap tightens it within a single long-lived boot.
AUTO_RECOVERY_MAX_PER_BOOT = 1
AUTO_RECOVERY_LEDGER = "auto_recovery.jsonl"
# Spec 04 I99: a shutdown this close to its fallback bound is logged, as the fallback may have cut the
# power before the filesystems were read-only.
SHUTDOWN_BOUND_WARN_HEADROOM_SEC = 15
# This boot's failed mesh resets (spec 04 I58): which off-bus set each one ran on and left, and its exit
# code. On disk, so a broker restart in the middle of an episode does not forget a reset that already
# failed and run it again; keyed by the kernel boot id, so the boot a power cycle brings starts empty.
RESET_RECORD_FILE = "reset_record.json"
RESET_RECORD_MAX = 64


def _chip_key(chip: str) -> tuple:
    return (0, int(chip), "") if chip.isdigit() else (1, 0, chip)


# The power cycle's own spacing guard: at least this long between two power cycles. It is
# wall-clock and durable on disk (the same ledger the boot-loop guard reads), so it spans the
# power cycle itself. This is the ONLY spacing guard on the power cycle — for that action it
# REPLACES the general per-severity interval above (a chassis power cycle recovers a box a human
# would otherwise have to; 30 min is enough to keep it from cycling on a wedge no rung can fix,
# and the user asked for no heavier per-box rate limit than this). The per-boot cap and the
# unreadable-ledger fail-closed below are untouched — they remain the boot-loop denial. Default
# 1800s (30 min); TT_DEVICE_MCP_POWER_CYCLE_MIN_INTERVAL_SEC overrides.
POWER_CYCLE_MIN_INTERVAL_SEC = int(os.environ.get("TT_DEVICE_MCP_POWER_CYCLE_MIN_INTERVAL_SEC", "1800"))
# Spec 04 I65: that interval is a cooldown counted from the LATEST power cycle or boot of this host, whoever caused it —
# the broker's own reboot or power cycle (the ledger), the host's current boot (a manual, datacenter or external cycle
# shows only there), and an external cycler's history file when one is named and readable. After two consecutive broker
# power cycles no heal followed, it doubles for each further one, capped here; a verified release (a passing full health
# check) resets the streak.
log = logging.getLogger(__name__)
POWER_CYCLE_BACKOFF_CAP_SEC = 4 * 3600
# A JSON-lines file an external power cycler appends to (``at_epoch``, optional ``cause``); read only.
POWER_CYCLE_HISTORY_FILE_ENV = "TT_DEVICE_MCP_POWER_CYCLE_HISTORY_FILE"
POWER_CYCLE_HEALED_FILE = "power_cycle_healed.json"
# Used when the env var is unset: this file in the broker's state dir (the parent of the health dir,
# /var/lib/tt-device-broker on a system broker).
POWER_CYCLE_HISTORY_DEFAULT_FILE = "power_cycle_history.jsonl"
# Spec 04 I65: one hold episode's power-cycle deadline, fixed at its first cooldown denial and kept on disk across
# broker restarts and boots. A boot after it (an operator's, an external one, the broker's warm reboot: none of them
# heals a whole tray or a partial off-bus) never re-arms the full interval; it moves the deadline at most to its own
# start plus the settle below. The broker's next power cycle spends it, and a verified release ends the episode.
POWER_CYCLE_DEADLINE_FILE = "power_cycle_deadline.json"
# The most a boot inside that episode adds past its own start: the startup gate's own bound, its 120 s
# hugepage wait plus one 180 s fabric pass, so the gate sees the fault before the cycle fires.
POWER_CYCLE_POST_BOOT_SETTLE_SEC = 300


def power_cycle_history_path() -> Path:
    """The out-of-band power-cycle log: the env var when set, else ``power_cycle_history.jsonl`` in the
    broker's state dir (spec 04 I65)."""
    name = os.environ.get(POWER_CYCLE_HISTORY_FILE_ENV, "").strip()
    return Path(name) if name else health_dir().parent / POWER_CYCLE_HISTORY_DEFAULT_FILE


def power_cycle_interval_sec(failed_cycles: int) -> int:
    """The cooldown after ``failed_cycles`` consecutive broker power cycles no heal followed: the
    base interval for 0 or 1, then doubled for each further one, never above the cap (spec 04 I65)."""
    base = POWER_CYCLE_MIN_INTERVAL_SEC
    if failed_cycles < 2:
        return base
    return max(base, min(base * 2 ** (failed_cycles - 1), POWER_CYCLE_BACKOFF_CAP_SEC))


def _reset_wait_sec(wait_until: Optional[float]) -> float:
    """How long to wait for one reset: DEVICE_RESET_TIMEOUT_SEC, or less when the caller's own bound
    (a ``time.monotonic()`` instant) ends sooner. The reset itself is never killed."""
    if wait_until is None:
        return DEVICE_RESET_TIMEOUT_SEC
    return max(1.0, min(DEVICE_RESET_TIMEOUT_SEC, wait_until - time.monotonic()))


def _local_time(epoch: float) -> str:
    return datetime.fromtimestamp(epoch).isoformat(sep=" ", timespec="seconds")


def _epoch(value) -> Optional[float]:
    """``value`` as a finite epoch, or None (missing, garbage, NaN or infinite)."""
    try:
        at = float(value)
    except (TypeError, ValueError):
        return None
    return at if math.isfinite(at) else None


def _past_epoch(value, now: float) -> Optional[float]:
    """``value`` as a finite epoch no later than ``now``, or None. A stamp later than now (a clock that
    disagrees) anchors nothing in the I65 cooldown: taken as is it would hold a cycle past the stated
    gaps, and as the max it would hide every valid record before it."""
    at = _epoch(value)
    return at if at is not None and at <= now else None


def _epoch_after(value, than: float, now: float) -> bool:
    """A record stamped after ``than`` and not later than ``now``; an unreadable stamp counts."""
    at = _epoch(value)
    return True if at is None else than < at <= now


POWER_CYCLE_FAILED_SUFFIX = " (cycle failed)"


def _last_external_power_cycle(now_epoch: float) -> Optional[tuple[float, str]]:
    """The latest ``at_epoch`` in the external cycler's history file no later than ``now_epoch``, and
    its cause, or None when the file (env var, else the state dir default) is missing or cannot be read (the host's boot time still covers
    any cycle that took the box down). Malformed, non-finite and future lines are skipped."""
    path = power_cycle_history_path()
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return None
    recs: list[tuple[float, str]] = []
    warned = False
    for ln in lines:
        if not ln.strip():
            continue
        try:
            rec = json.loads(ln)
            at = _past_epoch(rec.get("at_epoch"), now_epoch)
        except (ValueError, TypeError, AttributeError):
            if not warned:
                warned = True
                log.warning("power-cycle history %s: skipping malformed line(s)", path)
            continue
        if at is not None:
            recs.append((at, str(rec.get("cause") or "external power cycle")))
    # A failed cycle is logged as a second line with the same at_epoch and the attempt's cause plus
    # POWER_CYCLE_FAILED_SUFFIX. It never counts, and it cancels the attempt line it matches; an
    # unmatched failure line is ignored, and an attempt with no failure line still counts.
    failed = {(at, c[: -len(POWER_CYCLE_FAILED_SUFFIX)]) for at, c in recs if c.endswith(POWER_CYCLE_FAILED_SUFFIX)}
    best: Optional[tuple[float, str]] = None
    for at, c in recs:
        if c.endswith(POWER_CYCLE_FAILED_SUFFIX) or (at, c) in failed:
            continue
        if best is None or at > best[0]:
            best = (at, c)
    return best


# A host reboot or power cycle the broker has requested takes the box down, and an external cycler (a POWER_CYCLE_CMD
# wrapper) may run it some time after the request returns. A device reset the hold watchdog starts in between only races
# the cycle. So once one is requested the forced ladder starts no reset — but only this long: a request the host has not
# acted on by then reads as failed and the ladder resumes, so a cycle that is not coming never leaves the hold
# open-ended. TT_DEVICE_MCP_HOST_ACTION_PENDING_SEC overrides; garbage or non-positive reads as the default, and it is
# capped so no setting means "wait forever".
HOST_ACTION_PENDING_DEFAULT_SEC = 900.0
HOST_ACTION_PENDING_MAX_SEC = 3600.0


def host_action_pending_sec() -> float:
    """How long a requested host reboot or power cycle suppresses the forced ladder. Read per call."""
    raw = os.environ.get("TT_DEVICE_MCP_HOST_ACTION_PENDING_SEC", "").strip()
    try:
        v = float(raw)
    except ValueError:
        return HOST_ACTION_PENDING_DEFAULT_SEC
    if not 0 < v < float("inf"):
        return HOST_ACTION_PENDING_DEFAULT_SEC
    return min(v, HOST_ACTION_PENDING_MAX_SEC)


# Spec 04 I72: a power-cycle request whose pending window ran out on the same boot never took the host down (an
# unreachable BMC, a cycler that failed after it detached). It is a missed attempt, not a cycle: it neither anchors the
# I65 cooldown, nor counts toward its doubling, the per-boot cap or the backstop. The cycle is asked again this long
# after each miss's window (the last value repeats): at once for the first, since the window already gave the cycler its
# time, so the next request goes out at most the window plus 5 min after one the BMC missed. From the second miss on an
# operator is paged, about once an hour, while the retries go on.
POWER_CYCLE_MISS_RETRY_SEC = (0, 300)
POWER_CYCLE_MISS_PAGE_AFTER = 2
# Spec 04 I88: written the first time the BMC reports a real restart cause, so a later "unknown" from
# the same BMC can refute a power cycle; a BMC never seen to report one only leaves it unconfirmed.
POWER_CYCLE_CAUSE_CAPABLE_FILE = "power_cycle_restart_cause_capable.json"

# Spec 04 I73: a whole tray (class A) still off the bus after this many broker power cycles that took
# the host down, with no verified release since, may need AC removal (no in-band cycle healed some such
# drops on this hardware). The broker says so on /health, journals it once per episode, and keeps
# recovering: a cycle at the end of each cooldown (I65), and the full ladder in the 10-min hold bound's
# run (I76) once per cycle or boot. Nothing stops the cycles but the cooldown.
POWER_CYCLE_AC_NEEDED_AFTER = 2
# Spec 04 I71: a power cycle that does not launch pages once per hold episode, then at most this often
# while it keeps failing; every failure is still journaled and the cycle asked again each pass.
CYCLE_LAUNCH_REPAGE_SEC = 3600


def _power_cycle_missed(rec: dict, boot_id: str, now: float) -> bool:
    """Whether ledger row ``rec`` is a power-cycle request that never took the host down: marked so,
    or recorded on the current boot more than the pending window ago (had it acted, this would be a
    new boot). An unknown boot id or an unreadable stamp reads False: the row still counts as a cycle."""
    if rec.get("action") != "power-cycle":
        return False
    if rec.get("took_host_down") is False:
        return True
    at = _past_epoch(rec.get("at_epoch"), now)
    return bool(boot_id) and rec.get("boot_id") == boot_id and at is not None and now - at >= host_action_pending_sec()


def _missed_power_cycle_before_boot(
    ledger: list[dict], boot_id: str, btime: Optional[float], now: float
) -> Optional[dict]:
    """The power-cycle row marked missed that this boot may have come up from: the last escalation row before this boot
    started, from an earlier boot, and this boot started within the pending window plus the attribution window of it.
    None otherwise, or when this boot or its start is unknown."""
    if not boot_id or btime is None:
        return None
    last: Optional[tuple[float, dict]] = None
    for rec in ledger:
        at = _past_epoch(rec.get("at_epoch"), now)
        if rec.get("action") in AUTO_RECOVERY_RANK and at is not None and at <= btime:
            if last is None or at >= last[0]:
                last = (at, rec)
    if last is None:
        return None
    at, rec = last
    if rec.get("action") != "power-cycle" or rec.get("took_host_down") is not False:
        return None
    if not rec.get("boot_id") or rec.get("boot_id") == boot_id:
        return None
    return rec if btime - at <= host_action_pending_sec() + BOOT_ESCALATION_ATTRIBUTION_WINDOW_SEC else None


def _late_power_cycle(ledger: list[dict], boot_id: str, btime: Optional[float], now: float) -> Optional[dict]:
    """Spec 04 I72: the power-cycle row marked missed that brought this boot up after all (a cycler
    that acted after its pending window). A cycle that ran counts (the boot-loop-safe side). None
    otherwise, or when this boot or its start is unknown."""
    rec = _missed_power_cycle_before_boot(ledger, boot_id, btime, now)
    if rec is None or rec.get("cycle_refuted"):
        return None  # the BMC said this boot was no power cycle (spec 04 I88): never late
    return rec


def _refuted_power_cycle(ledger: list[dict], boot_id: str, btime: Optional[float], now: float) -> Optional[dict]:
    """Spec 04 I88: the refuted power-cycle row this boot came up from: the hook's command failed and the host rebooted
    warm. That boot is the broker's missed attempt (I72), not a cycle: it anchors no I65 cooldown. None otherwise."""
    rec = _missed_power_cycle_before_boot(ledger, boot_id, btime, now)
    return rec if rec is not None and rec.get("cycle_refuted") else None


class HostActionTimedOut(RuntimeError):
    """A host reboot / power-cycle command that timed out rather than exited non-zero. It may have
    launched its detached cycler before it stopped answering, so the request stays pending (with its
    normal bound) instead of reading as "never launched"."""


# The host-level recovery actions a ledger row can name, ordered by severity. The power cycle is the only host rung the
# broker fires (spec 04 I71); "reboot" stays so a row an older broker wrote still reads as a broker recovery (boot
# attribution, the loop guard). The min-interval loop guard is PER SEVERITY: no action may re-fire itself inside the
# interval, and a stronger one that fired blocks a weaker one.
AUTO_RECOVERY_RANK = {"reboot": 1, "power-cycle": 2}

# A power cycle whose following boot reached a VERIFIED-healthy release (a gate pass whose fabric check ran and passed)
# recovered the box: a new fault after it is a new episode, not a boot loop, so that cycle gates no later rung — neither
# the next cycle nor a reboot (spec 04 I9, I10). The stamp is durable beside the ledger. Only a cycle no later boot ever
# verified still gates — the true loop. The hard backstop below counts every power cycle, verified or not: past it the
# broker pages instead of cycling a flapping tray on a serving host forever, and every cycle in the window gates the
# reboot again as an unverified one would.
AUTO_RECOVERY_VERIFIED = "auto_recovery_verified.json"
POWER_CYCLE_BACKSTOP_MAX = 3
POWER_CYCLE_BACKSTOP_WINDOW_SEC = 7200

# The metrics.STAGES name for each auto-recovery action _fire_recovery_escalation ever fires. An
# explicit table, not a ternary: a third action added here later must fail loud (KeyError) rather
# than silently mislabel itself onto whichever branch a two-way ternary happened to default to.
_ACTION_TO_STAGE = {"power-cycle": "power_cycle"}

# How long after a broker escalation records itself the resulting boot must appear for the boot to be
# ATTRIBUTED to that escalation. An escalation is recorded seconds-to-minutes before the reboot/power
# cycle it fires completes; a boot that comes up long after is a DIFFERENT reboot (an external one, or
# KMD remediation), and attributing it to a stale ledger entry mis-stamps it as a broker auto-recovery
# it never fired. Generous enough for a slow cold BMC power cycle + POST, tight enough to reject a
# stale entry hours old.
BOOT_ESCALATION_ATTRIBUTION_WINDOW_SEC = int(
    os.environ.get("TT_DEVICE_MCP_BOOT_ATTRIBUTION_WINDOW_SEC", "900").strip() or "900"
)


def drop_returned_isolated(isolated: set, context: str, log=None) -> list:
    """Re-read sysfs and take every chip of ``isolated`` that is back on the bus out of it, in place. Run after every
    mesh reset and PCI rescan, whatever the verify that follows says: a chip left in the set after it returned keeps
    /health and the gate reading it as isolated and arms a needless bridge reset on the next pass. Never releases
    anything: only the full health check, fabric included, does that (spec 03 I52)."""
    if not isolated:
        return []
    back = returned_chips(isolated)
    for c in back:
        isolated.discard(c)
        pci.forget_removed_chip(c)
    if back:
        health_event("isolated_chips_returned", chips=back, context=context, still_isolated=sorted(isolated, key=int))
        if log:
            log(f"chip(s) {back} back on the bus after the {context}: no longer isolated")
    return back


# The last reason journaled per context by reenumerate_withheld: a ladder pass that meets the same
# fence again logs, but journals only when the reason changes (spec 04 I77).
_reenumerate_withheld_journaled: dict[str, str] = {}


def reenumerate_withheld(mechanism, context: str, log) -> str:
    """Why a rung that re-enumerates PCI (a rescan, a bridge/secondary bus reset, a tray re-power, a re-bind) may not
    run now -- '' when it may (spec 04 I77). The broker sets ``mechanism.reenumerate_fence`` to name a killed holder
    still stuck in the kernel (state D) with a removed chip's node or BAR mapped: re-enumerating under it can hang the
    host. Logged on every refusal, journaled host_at_risk when the reason changes. Never raises."""
    fence = getattr(mechanism, "reenumerate_fence", None)
    try:
        reason = fence() if callable(fence) else ""
    except Exception as e:  # noqa: BLE001 - as the reset fence: a check bug must not hold the ladder
        log(f"{context}: stuck-holder check failed ({e}); not withheld")
        reason = ""
    if not isinstance(reason, str) or not reason:
        _reenumerate_withheld_journaled.pop(context, None)
        return ""
    log(f"{context} withheld: {reason}")
    if _reenumerate_withheld_journaled.get(context) != reason:
        _reenumerate_withheld_journaled[context] = reason
        health_event("reenumerate_withheld", context=context, reason=reason, host_at_risk=True)
    return reason


def _later_boot_verified(boot_id, at: Optional[float], verified: Optional[dict], now: float) -> bool:
    """Whether the verified-healthy release ``verified`` came on a boot other than ``boot_id`` and
    after ``at``: the box came up from that event and proved itself healthy. Any unknown boot id, or
    a missing, non-finite or future stamp, reads False: the event still gates."""
    if not verified or at is None:
        return False
    ver_boot = verified.get("boot_id")
    ver_at = _past_epoch(verified.get("at_epoch"), now)
    if not boot_id or not ver_boot or boot_id == ver_boot or ver_at is None:
        return False
    return ver_at > at


def _verified_since(rec: dict, verified: dict, now: float) -> bool:
    """Whether power-cycle ledger row ``rec`` was followed, on a LATER boot, by the verified-healthy
    release ``verified``. Any unknown boot id or unreadable stamp reads False: the row still gates."""
    if rec.get("action") != "power-cycle":
        return False
    return _later_boot_verified(rec.get("boot_id"), _epoch(rec.get("at_epoch")), verified, now)


def _power_cycle_backstop_stamps(ledger: list[dict], now_epoch: float) -> list[float]:
    """The times of every power cycle, verified or not, inside the backstop window. A row with no
    readable stamp, or one later than now, is left out here; the interval loop fails closed on it."""
    stamps = []
    for rec in ledger:
        if rec.get("action") != "power-cycle":
            continue
        at = _past_epoch(rec.get("at_epoch"), now_epoch)
        if at is not None and now_epoch - at < POWER_CYCLE_BACKSTOP_WINDOW_SEC:
            stamps.append(at)
    return sorted(stamps)


def _power_cycle_backstop_until(ledger: list[dict], now_epoch: float) -> Optional[float]:
    """The epoch at which the backstop allows a power cycle again, or None when it is under the cap.
    That is when enough of the oldest cycles left the window to bring the count below the cap, and never
    later than one cooldown interval (I65) after the newest cycle (spec 04 I117)."""
    stamps = _power_cycle_backstop_stamps(ledger, now_epoch)
    if len(stamps) < POWER_CYCLE_BACKSTOP_MAX:
        return None
    leaves_window = stamps[-POWER_CYCLE_BACKSTOP_MAX] + POWER_CYCLE_BACKSTOP_WINDOW_SEC
    until = min(leaves_window, stamps[-1] + POWER_CYCLE_MIN_INTERVAL_SEC)
    return until if until > now_epoch else None


class RecoveryMechanism:
    """Shared, platform-invariant machinery. ``Recovery`` (recovery/__init__.py) holds this by
    composition as ``self.mechanism`` — never by inheritance — because this object's state
    (``reset_in_flight``, the failed-reset cooldown, the durable ledger) must outlive any one
    ``Recovery`` instance: the telemetry sampler and the gate read/write it across calls and
    across whichever platform ``Recovery`` subclass is selected for a given pass."""

    # Spec 04 I98: called with the chips a bridge write reached outside the SBR rung (the driver-wait
    # SBR), so the Galaxy ladder's per-hold SBR record counts them. Set by GalaxyRecovery.
    sbr_fired_hook: Optional[Callable[[list], None]] = None
    # Spec 04 I101: the broker's startup chip-index-to-PCI-address map, so the driver-wait SBR can name the bridge of a
    # chip with no removal record from the banked link baseline. Set by GalaxyRecovery.
    chip_pci_map: Optional[Callable[[], dict]] = None

    def __init__(
        self,
        *,
        current_boot_id: Callable[[], str],
        boot_btime_id: Callable[[], str],
        scoped_reset_backend: Callable[[], bool],
        set_device_pollers: Callable[[bool, Callable], Awaitable[list[str]]],
        set_device_op_detail: Callable[[str], None],
        begin_action_row: Callable[[str, str], None],
        write_action_log: Callable[[str, str, float, str, Optional[int]], None],
        device_hold_episode_since: Callable[[], str],
        local_reset_dir: Optional[Callable[[], Path]] = None,
        isolated_chips: Optional[Callable[[], set]] = None,
    ) -> None:
        # Server-state accessors this mechanism cannot own without importing server (a cycle):
        # the broker's boot-id/boot-time readers, its systemd-availability predicate, the poller
        # quiesce/restore pair, the jobs-list detail line and action-log row pair, and the live hold
        # episode clock. Late-bound by the caller (server.py wraps each in a lambda over its own
        # module globals) so a test that monkeypatches the underlying server function still takes
        # effect here.
        self._current_boot_id = current_boot_id
        self._boot_btime_id = boot_btime_id
        self._scoped_reset_backend = scoped_reset_backend
        self._set_device_pollers = set_device_pollers
        self._set_device_op_detail = set_device_op_detail
        self._begin_action_row = begin_action_row
        # Spec 04 I113: every reset command the broker logs is also listed, so a power cycle's record names the
        # rungs the hold ran. The newest are kept.
        self.rung_history: deque = deque(maxlen=64)
        self._write_action_log = self._listing_action_log(write_action_log)
        self._device_hold_episode_since = device_hold_episode_since
        self._local_reset_dir = local_reset_dir or health_dir
        # The broker's isolated-chip set, re-read after every reset's rescan (drop_returned_isolated).
        self._isolated_chips = isolated_chips
        # Why no reset may run now — '' when one may. The broker sets it to its leftover fence (spec
        # 01 I16): a reaped job's process still holding the device, which a reset cannot free.
        # Checked here, where every reset passes, so no caller can reset over one.
        self.reset_fence: Optional[Callable[[], str]] = None
        # Why no rung may re-enumerate PCI now -- '' when one may (spec 04 I77): a killed holder stuck
        # in state D with a removed chip's BAR mapped. Read through reenumerate_withheld.
        self.reenumerate_fence: Optional[Callable[[], str]] = None
        # Clears the device of readers right before a reset (spec 04 I92): scans the holders, SIGTERMs then SIGKILLs
        # every one that is not a tenant, and returns why the reset must not run ('' when it may): a tenant under an
        # automatic reset, or a reader that would not let go. The broker sets it; called with (argv, owner, log).
        self.pre_reset_scan: Optional[Callable[[list, str, Callable[[str], None]], Awaitable[str]]] = None
        # Spec 04 I103: names the device holders outside every broker scope with each power-cycle request,
        # whatever road requests it. Bounded by its owner, never raises, never holds the cycle.
        self.power_cycle_journal: Optional[Callable[[str], Awaitable[None]]] = None
        # Spec 04 I122: the fault signature each power-cycle record carries; the broker sets it. Bounded by its owner,
        # never raises; None (no read) leaves the record unsigned, which never counts toward the hardware-fault rule.
        self.fault_signature: Optional[Callable[[], Awaitable[Optional[str]]]] = None
        # Owes the pollers a step left stopped to the broker's next close to HEALTHY (spec 03 I66,
        # 04 I12); the broker sets it. Called with what the step was.
        self.owe_device_pollers: Optional[Callable[[str], None]] = None
        # Spec 04 I91: the last mesh reset's BMC preflight refusal or legacy-retimer-reset finding,
        # shown in /health as mesh_reset_bmc_guard; None when the last mesh reset showed neither.
        self.bmc_guard_state: Optional[dict] = None

        # Two callers (the auto-recovery reset launcher and the operator-run reset tool) need this
        # sequence and they must build it identically, because the scope name is what every other
        # protection keys on.
        self.reset_scope_seq = 0
        self.ended_scopes: set[str] = set()  # reset scopes whose tt-smi ended but left a blocked process (spec 04 I123)
        self._power_cycle_backstop_logged: float = 0.0
        # Spec 04 I73: the chips of the whole tray(s) the last class check saw off the bus (None when
        # the off-bus set is not class A), the AC-needed page's monotonic stamp (0.0 = never) and the
        # ledger stamps already journaled as cycles that did not heal.
        self.whole_tray_off: Optional[list] = None
        self._ac_power_paged: float = 0.0
        self._ac_power_logged: set = set()
        # The AC-needed state the last power-cycle ask found (None: not reached); a cooldown denial
        # carries it to /health. And the anchor (last cycle, boot or hold start) the class-A ladder at
        # the 10-min hold bound last ran for: once per anchor.
        self._ac_power_info: Optional[dict] = None
        self._class_a_ladder_anchor: Optional[float] = None

        # True while a reset is actually executing. A reset TAKES THE CHIPS OFF THE BUS — that is
        # what a reset is — so during one they read all-ones exactly like a dead chip, and isolating
        # them then tears the endpoints out of the kernel mid-reset and destroys it. This flag is the
        # only thing that separates "the chip died" from "we are resetting the chip". It guards
        # nothing else: during a fabric check or a health probe, chips going all-ones IS a failure and
        # must still be acted on — that is precisely how a host was lost.
        self._reset_in_flight = False
        # Spec 03 I83: the chips tt-smi said failed POST_RESET in the current mesh reset (cleared at
        # every reset's start; filled by _driver_wait_rescan_hook's watch), and the cut the broker
        # runs on them once tt-smi has exited (the sampler's cut_post_reset_failed; returns False when
        # a chip's remove is still blocked in the kernel). None: no cut.
        self.post_reset_failed: set = set()
        # Spec 04 I97: the last mesh reset's tt-smi gave up at its driver wait (a failed reset).
        self.last_reset_driver_wait_failed: bool = False
        # Spec 04 I102: that give-up came after the tray re-power ran, and the rescan after that reset
        # was withheld (I69). The late-chip retry reads both.
        self.last_reset_tray_repower: bool = False
        self.last_reset_rescan_withheld: bool = False
        self.post_reset_cut: Optional[Callable[[list], Awaitable[bool]]] = None
        # Any reset_with_quiesce (the ladder's or a manual one) since the mesh was last released:
        # an off-bus set first seen after it is the reset's doing, never a tray-down onset (04 I19).
        self.reset_since_release = False
        # Spec 04 I124: chips whose bridge reset ran and failed since the last mesh reset. However they come back
        # (a bare rescan), the mesh owes one mesh reset before release.
        self.failed_sbr_chips: set = set()
        # A mesh reset ran to an exit and left the mesh unhealthy since the mesh was last released.
        # With every chip still off the bus after it, a second one is futile (spec 04 I37): the
        # episode goes straight to the power-cycle rung.
        self.mesh_reset_failed_since_release = False
        # Spec 04 I65: when a power cycle the cooldown denied may be asked again, and the hold episode
        # it was denied in — the hold watchdog forces one escalation at that time. None when nothing waits.
        self.power_cycle_retry: Optional[tuple[float, str]] = None
        # Whether that retry waits out the boot / post-power-cycle cooldown (spec 04 I65, or a cycle that
        # fired and is still pending or spaced), not a missed request's backoff, the backstop or the
        # per-boot cap. Only the former defers the 10-min bound's ladder (spec 04 I76/I83).
        self.power_cycle_retry_cooldown: bool = False
        # Spec 04 I72/I88: the hold episode a missed or refuted request's retry was last looked up for.
        self._missed_retry_episode = ""
        # The cooldown in force at the last power-cycle decision (until, last, cause, interval), for /health.
        self.power_cycle_cooldown_state: Optional[dict] = None

        # The full transcript of the last reset, not the 3-line tail the journal carries: when a
        # mesh is left half-alive, the interesting line is usually somewhere in the middle.
        self.last_reset_output = ""

        self.last_reset_monotonic: float = 0.0
        self.last_reset_failed: bool = False
        # The hold episode (its ``since``) whose reset already came back UNKNOWN — enum+ARC healthy, the
        # fabric a persistent 77. A second identical reset on that episode measures nothing new, so the
        # idle escalation goes to the last-chance sweep instead (spec 04 I29).
        self.unverified_reset_since: Optional[str] = None
        # The episode whose last-chance sweep that path already ran; the next escalation climbs.
        self.unverified_sweep_since: Optional[str] = None
        # The episode whose sweep verify still read a fabric 77. With no known no-reset cause it climbs to
        # the host rung once (unverified_77_host_rung_since), then hands the hold to an operator.
        self.unverified_sweep_77_since: Optional[str] = None
        # The episode whose 77 already climbed to a host reboot or power cycle (spec 04 I29).
        self.unverified_77_host_rung_since: Optional[str] = None
        # The hold episode (its ``since``) whose galaxy reset REGRESSED an off-bus mesh (more chips off
        # the bus after it than before). Another mesh reset on that episode repeats the action that just
        # made the drop worse — one Galaxy host went 4 -> 31 -> 32 off-bus across three — so the episode
        # goes straight to the host rung, or pages when none is opted in (spec 04 I31).
        self.regressed_reset_since: Optional[str] = None
        # This boot's reset rungs that ran and failed, with the off-bus set before and after each.
        # Firing one again on a set it left unchanged measures nothing new (one Galaxy host ran six
        # identical 263 s mesh resets in one hold, one per forced window), so the next window takes the
        # next stronger rung instead (spec 04 I36). Loaded from RESET_RECORD_FILE on first use and
        # written back before the next rung runs, so a broker restart keeps it (spec 04 I58).
        self._reset_record_cache: Optional[tuple[Path, dict]] = None
        # The exit code of the last reset this process launched; None when it was refused, never
        # launched or timed out still cycling. Only a launched reset that failed is recorded.
        self.last_reset_rc: Optional[int] = None
        # The hold episode whose one mesh reset already ran and failed (set with
        # mesh_reset_failed_since_release); None when unknown. No path runs another in it (spec 04 I87).
        self.mesh_reset_failed_episode: Optional[str] = None
        # (episode, at_bound) of the last full last-chance sweep that ran and did not verify: the sweep
        # runs once below the 10-min bound and once as the bound's own ladder, never more (spec 04 I87).
        self.sweep_spent: Optional[tuple] = None
        # The episode whose unforced escalation already climbed past its spent mesh reset (I87).
        self.spent_climb_since: Optional[str] = None
        # The last Galaxy mesh reset this process launched: {"episode", "started", "ended"} (monotonic
        # seconds), plus ``aer_killed``: its post-reset check was killed by an AER burst that lost no chip, so the
        # sweep does not space from it (spec 04 I119). The last-chance sweep spaces the episode's second from it
        # (spec 04 I93); None until one ran.
        self.last_mesh_reset_run: Optional[dict] = None
        # Whether the last post-reset verify ended as a fabric check the AER stop killed with no chip lost (I119).
        self.verify_aer_killed: bool = False
        # The ``last_reset_monotonic`` of the last reset whose own post-reset check read every expected
        # chip present (enum+ARC passed); None until one did. A chip off the bus after that check dropped
        # later (under the fabric check): a new drop, not a regression of that reset (spec 04 I31).
        self.verified_present_reset_at: Optional[float] = None
        # Monotonic time the last reset command this process launched returned (its check not included).
        self.last_reset_ended_monotonic: float = 0.0
        # Whether the last reset command EXITED non-zero (a real `reset_done rc=1`, not a timeout
        # still cycling nor a verify that failed after a clean exit). A reset that could not even run
        # leaves the mesh in whatever off-bus state it was, and a warm reboot cannot re-enumerate a
        # dropped Galaxy ASIC — so this routes the escalation to the cold rung rather than a reboot
        # that cannot work.
        self.last_reset_exit_nonzero: bool = False

        # Latched when tt-smi's own output says `-r` cannot recover this host: the banner it prints
        # on a Galaxy whose CPLD firmware predates v1.16 (see `_journal_cpld_too_old`). It is proof
        # of the board class, not a guess about it — tt-smi only prints it on a Galaxy — so it
        # answers the reset-mode question that `_is_galaxy` returns None for on exactly this
        # hardware, since a degraded Galaxy is where tt-smi reports "N/A" board types.
        #
        # Process lifetime, deliberately not durable. Persisting it would need a new state file
        # for a signal whose real fix is an operator declaring TT_DEVICE_MCP_RESET_MODE=galaxy,
        # which the same event tells them to do. The cost of forgetting is bounded and known: one
        # more `-r` after a broker restart, where before it was one per recovery episode.
        self.cpld_forces_galaxy: bool = False

        # The hold episode we last journaled an auto-recovery denial for — dedups the loud "the
        # ladder is blocked / exhausted" event to once per episode instead of every gate pass on a
        # held box.
        self._auto_recovery_denied_episode = ""

        # The vendor CPLD DIAG dump owed before recovery (spec 04 I109). ``cpld_episode`` names the
        # open fault episode (fsm.boot binds it to the FSM record's ``since``); "" means none is
        # open and no dump is owed. One dump task per episode, shared by every rung that awaits it.
        self.cpld_episode: Callable[[], str] = lambda: ""
        # Whether the open episode's fault is a degraded one (fsm ``CPLD_DUMP_FAULTS``). A plain
        # reset of an episode that is not (a killed job's mesh reset) takes no dump, so the dump
        # stays owed to the drop that follows; the rungs only a lost chip reaches always take it.
        self.cpld_degraded: Callable[[], bool] = lambda: True
        self._cpld_task: Optional[asyncio.Task] = None
        self._cpld_task_episode = ""

        # The host-level action (the power cycle) last requested and when (monotonic). Set once
        # its record is on disk, cleared if it fails to launch; read by the hold watchdog, which
        # starts no device reset while one is pending (see host_action_pending).
        self.host_action_requested: Optional[tuple[str, float]] = None
        # The hold episode a power cycle that could not launch was last paged for (spec 04 I88).
        self._power_cycle_not_launched_paged: Optional[str] = None
        # The request a device reset was last refused for (one log line per request, spec 04 I34).
        self._host_action_reset_refused: Optional[tuple[str, float]] = None

    def host_action_pending(self, now: Optional[float] = None) -> Optional[tuple[str, float]]:
        """``(action, age_sec)`` while a requested host reboot or power cycle is still inside its
        pending window, else None. Past the window the request is dropped — the host never acted on
        it — and the caller sees None, so the ladder resumes instead of waiting on it for good."""
        req = self.host_action_requested
        if req is None:
            return None
        action, at = req
        age = (time.monotonic() if now is None else now) - at
        if age >= host_action_pending_sec():
            self.host_action_requested = None
            health_event("host_action_request_expired", action=action, bound_sec=int(host_action_pending_sec()))
            if action == "power-cycle":
                self.note_missed_power_cycles()
            return None
        return action, age

    def host_action_blocks_reset(self, log: Callable[[str], None], *, context: str) -> bool:
        """True while a requested host reboot or power cycle is pending: no device reset (bridge, galaxy/SMI reset) may
        start under it, whichever path asks (spec 04 I34). One log line and one event per request; the device stays
        held, and the full health check runs after the host comes back. Bounded by host_action_pending()'s window."""
        pending = self.host_action_pending()
        if pending is None:
            return False
        action, age = pending
        req = self.host_action_requested
        if self._host_action_reset_refused != req:
            self._host_action_reset_refused = req
            bound = int(host_action_pending_sec())
            health_event(
                "reset_suppressed_host_action", action=action, age_sec=int(age), bound_sec=bound, context=context
            )
            log(
                f"{context}: no device reset — a host {action} was requested {int(age)}s ago and is pending "
                f"(up to {bound}s); the device stays held until the host comes back and passes the full check"
            )
        return True

    def cpld_dump_start(self, trigger: str, log) -> Optional[asyncio.Task]:
        """Start the episode's CPLD dump in a worker thread if it has not been taken yet; return its
        task (None: no episode, already dumped, switched off, or no running loop). Never raises."""
        try:
            episode = self.cpld_episode()
            if not episode or os.environ.get("TT_DEVICE_MCP_CPLD_DUMP", "1") == "0":
                return None
            if self._cpld_task_episode == episode:
                return self._cpld_task
            if cpld_dump.dumped_episode() == episode:
                return None
            loop = asyncio.get_running_loop()
        except Exception:  # noqa: BLE001 - no loop (a sampler thread) or a broken accessor: the reset site retries
            return None
        cpld_dump.mark_episode(episode)
        self._cpld_task_episode = episode
        self._cpld_task = loop.create_task(asyncio.to_thread(cpld_dump.take_dump, trigger, episode, log))
        return self._cpld_task

    async def cpld_dump_before_recovery(self, trigger: str, log) -> None:
        """Await the episode's CPLD dump before a rung resets or re-powers anything (spec 04 I109).
        Bounded by :func:`cpld_dump.total_bound_sec`; a dump that fails, raises or overruns is
        logged and recovery proceeds. Never raises."""
        try:
            if trigger == "reset" and not self.cpld_degraded():
                return
            task = self.cpld_dump_start(trigger, log)
            if task is None or task.done():
                return
            await asyncio.wait_for(asyncio.shield(task), cpld_dump.total_bound_sec())
        except asyncio.TimeoutError:
            log(f"cpld dump still running after {cpld_dump.total_bound_sec():.0f}s; recovery proceeds without it")
            health_event(
                "cpld_dump_skipped", trigger=trigger, episode=self._cpld_task_episode, skipped="overran the cap"
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - the dump must never stop recovery
            log(f"cpld dump failed: {exc!r}; recovery proceeds")

    def cooling(self) -> bool:
        """True while a reset that already failed is still inside its cooldown window.

        The exact predicate the health gate and the idle-hold escalators each re-derive before
        trying another reset: a reset we already tried and that already failed to revive the mesh
        will not revive it now, and hammering a dead endpoint is precisely what escalates a PCIe
        error to fatal and reboots the host."""
        return self.last_reset_failed and (time.monotonic() - self.last_reset_monotonic) < RESET_COOLDOWN_SEC

    def note_reset_regressed(self, hold_since: str) -> None:
        """Latch that this hold episode's galaxy reset regressed an off-bus mesh (spec 04 I31). A
        regression seen before any hold opened (a gate's first reset) latches the episode about to
        open; the release transition clears the latch either way."""
        self.regressed_reset_since = hold_since or "*"

    def last_reset_verified_present(self) -> bool:
        """True when the last reset's own post-reset check read every expected chip present: a chip off
        the bus now dropped after that check, so it is a new drop, not a reset regression (spec 04 I31)."""
        at = self.verified_present_reset_at
        return at is not None and at == self.last_reset_monotonic

    def reset_regressed_in(self, hold_since: str) -> bool:
        """True when this hold episode's galaxy reset already regressed the mesh: another mesh
        reset on it is not tried (spec 04 I31)."""
        latched = self.regressed_reset_since
        return latched is not None and (latched == "*" or latched == hold_since)

    def _reset_record(self) -> dict:
        """This boot's failed-reset record, read from the health dir once per process (spec 04 I58).
        A file from another boot, or with no boot id to match, starts a fresh record."""
        path = health_dir() / RESET_RECORD_FILE
        cached = self._reset_record_cache
        if cached is not None and cached[0] == path:
            return cached[1]
        boot = self._current_boot_id() or ""
        rec: dict = {"boot_id": boot, "failed": []}
        raw = None
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            pass
        except (OSError, ValueError) as exc:
            health_event("reset_record_unreadable", path=str(path), error=repr(exc))
        if isinstance(raw, dict) and boot and raw.get("boot_id") == boot and isinstance(raw.get("failed"), list):
            rec["failed"] = [e for e in raw["failed"] if isinstance(e, dict)][-RESET_RECORD_MAX:]
            if rec["failed"]:
                health_event("reset_record_restored", boot_id=boot, failed=rec["failed"])
        self._reset_record_cache = (path, rec)
        return rec

    def _save_reset_record(self, rec: dict) -> None:
        path = health_dir() / RESET_RECORD_FILE
        tmp = path.with_name(path.name + ".tmp")
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            with open(tmp, "w", encoding="utf-8") as f:
                f.write(json.dumps(rec))
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, path)
        except OSError as exc:
            # Kept in memory either way; only a broker restart before the next write forgets it.
            health_event("reset_record_unwritable", path=str(path), error=repr(exc))

    def note_rung_failed(
        self,
        hold_since: str,
        rung: str,
        off_before,
        off_after,
        rc: Optional[int] = None,
        present_after: Optional[bool] = None,
    ) -> None:
        """Record that ``rung`` ran and failed this boot (spec 04 I36, I58), on disk before the caller
        goes on to any other rung. Every launched failure counts toward class C (I37); only one that
        left the off-bus set exactly as it found it stops a repeat: a set that grew is a regression
        (I31) and one that shrank is progress another try may finish. ``present_after``: the reset's own
        post-reset check read every chip present, so a chip in ``off_after`` dropped later (I108)."""
        rec = self._reset_record()
        entry = {
            "rung": rung,
            "rc": rc,
            "off_before": None if off_before is None else sorted(map(str, off_before), key=_chip_key),
            "off_after": None if off_after is None else sorted(map(str, off_after), key=_chip_key),
            "episode": hold_since or "",
            "at_epoch": time.time(),
        }
        if present_after is not None:
            entry["present_after"] = bool(present_after)
        rec["failed"].append(entry)
        del rec["failed"][:-RESET_RECORD_MAX]
        self._save_reset_record(rec)

    def failed_unchanged_entry(self, hold_since: str, rung: str, off_now) -> Optional[dict]:
        """The record of ``rung`` failing this boot on exactly the off-bus set seen now, or None. A
        non-empty set matches across hold episodes and broker restarts (I58); an empty set (a present
        mesh) only within its own hold episode, as before (I36)."""
        if off_now is None:
            return None
        now = set(map(str, off_now))
        for entry in reversed(self._reset_record()["failed"]):
            before, after = entry.get("off_before"), entry.get("off_after")
            if entry.get("rung") != rung or before is None or after is None:
                continue
            if set(before) != now or set(after) != now:
                continue
            if not now and (not hold_since or entry.get("episode") != hold_since):
                continue
            return entry
        return None

    def mark_mesh_reset_failed(self) -> None:
        """A mesh reset ran and left the mesh unhealthy in the open hold episode (spec 04 I37, I87)."""
        self.mesh_reset_failed_since_release = True
        self.mesh_reset_failed_episode = self._device_hold_episode_since() or None

    def mesh_reset_spent(self, hold_since: str, off_now=None) -> bool:
        """True once this hold episode's one mesh reset ran and failed: in this process, or in this boot's record across
        a broker restart. No path fires the mesh reset again in the episode except the last-chance sweep in front of the
        power cycle (spec 04 I87).

        With chips off the bus now (``off_now``), only a failed reset that already faced every one of them spends the
        rung (spec 04 I108): each was off before it ran, or its own post-reset check found it off (it failed on it). A
        reset that ran while a chip was still present and passed its own enum+ARC check never saw that chip's later
        drop, so the off-bus ladder runs its mesh reset. A reset that regressed the mesh (I31) stays spent, and so does
        one with no record of its sets (an operator reset): the in-memory latch decides as before."""
        now = {str(c) for c in off_now or ()}
        if now and hold_since:
            if self.reset_regressed_in(hold_since):
                return True
            entries = [
                e
                for e in self._reset_record()["failed"]
                if e.get("rung") == "mesh_reset" and e.get("episode") == hold_since and e.get("off_before") is not None
            ]
            if entries:
                for e in entries:
                    faced = set(e["off_before"])
                    if not e.get("present_after", False):
                        faced |= set(e.get("off_after") or ())
                    if now <= faced:
                        return True
                return False
        if self.mesh_reset_failed_since_release and (
            not hold_since or self.mesh_reset_failed_episode in (None, hold_since)
        ):
            return True
        if not hold_since:
            return False
        return any(
            e.get("rung") == "mesh_reset" and e.get("episode") == hold_since for e in self._reset_record()["failed"]
        )

    def rung_failed_unchanged(self, hold_since: str, rung: str, off_now) -> bool:
        """True when ``rung`` already failed this boot on exactly the off-bus set seen now: no path
        fires it again on that set (spec 04 I36, I58)."""
        return self.failed_unchanged_entry(hold_since, rung, off_now) is not None

    def mesh_reset_failed_this_boot(self, off_now=None) -> bool:
        """A mesh reset already ran and failed on this mesh: in this process since the last release, or
        in this boot's record (a broker restart included) leaving exactly the chips off now. Class C
        reads it (spec 04 I37, I58); a reset that failed on some other set and was later healed does
        not make a new whole-bus drop skip its one reset."""
        if self.mesh_reset_failed_since_release:
            return True
        if off_now is None:
            return False
        now = set(map(str, off_now))
        return any(
            e.get("rung") == "mesh_reset" and e.get("off_after") is not None and set(e["off_after"]) == now
            for e in self._reset_record()["failed"]
        )

    def broker_cycled_this_episode(self) -> bool:
        """The broker started a host reboot or power cycle for this fault: the boot now running is its
        result (:meth:`boot_from_broker_escalation`), or one was requested this boot since the hold
        episode began. Class C reads it with :meth:`mesh_reset_failed_this_boot` (spec 04 I37): a
        whole bus still off after the broker's own cycle gets no mesh reset first."""
        boot = self._current_boot_id() or ""
        if self.boot_from_broker_escalation(boot) is not None:
            return True
        since = self._device_hold_episode_since()
        try:
            start = datetime.fromisoformat(since).timestamp() if since else None
        except ValueError:
            start = None
        if not boot or start is None:
            return False
        for rec in self.read_auto_recovery_ledger() or []:
            if rec.get("boot_id") != boot or rec.get("action") not in AUTO_RECOVERY_RANK:
                continue
            try:
                if float(rec.get("at_epoch")) >= start:
                    return True
            except (TypeError, ValueError):
                continue
        return False

    def _local_reset_lock_path(self) -> Path:
        return self._local_reset_dir() / LOCAL_RESET_LOCK

    def local_reset_active(self) -> bool:
        """Whether a detached local reset child still owns the cross-process lock.

        Only the local backend takes that lock, so where a PID-1 scope is used this is always
        free — answered by the lock itself rather than by a predicate that could disagree with it.
        """
        path = self._local_reset_lock_path()
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
        except OSError:
            return False
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        except OSError:
            return False
        finally:
            os.close(fd)
        return False

    @staticmethod
    def _listed_reset_scopes() -> Optional[list[str]]:
        """The reset scopes systemd lists as running, or None when it did not answer."""
        try:
            out = subprocess.run(
                [
                    "systemctl",
                    "list-units",
                    "--type=scope",
                    "--state=running",
                    "--no-legend",
                    "--no-pager",
                    f"{RESET_SCOPE_PREFIX}*",
                ],
                capture_output=True,
                text=True,
                timeout=15,
            )
        except (OSError, subprocess.SubprocessError):
            return None
        units = [line.strip().lstrip("*• ").split(" ", 1)[0] for line in out.stdout.splitlines()]
        return [u for u in units if u.startswith(RESET_SCOPE_PREFIX)]

    def scope_active(self) -> Optional[str]:
        """Name of a restart-safe reset still running, including one started by a
        previous broker process — or by a different user's broker on this host.

        Keyed on systemd being present, NOT on this process being able to start a scope. Listing
        units needs no privilege, and the two questions come apart on exactly the host where the
        answer matters: an unprivileged daemon beside a root broker must still see the root
        broker's reset, or I5's adopt-never-race is lost and it fires its own into a mesh already
        cycling. The dead-chip sampler reads this for the same reason — mid-reset all-ones is not
        a dead chip.
        """
        if privileges.has_systemd():
            for unit in self._listed_reset_scopes() or []:
                if unit.removesuffix(".scope") not in self.ended_scopes:
                    return unit
        if self.local_reset_active():
            return LOCAL_RESET_NAME
        return None

    async def await_foreign_scope(self, log) -> bool:
        """Wait out a restart-safe reset we did not start (ours, from before a restart).

        Returns True if one was found. Starting a second -glx_reset at
        32 ASICs while one is already in flight is the concurrent-reset failure this
        whole module exists to prevent, and a broker restart is exactly when we are
        blind to the reset we ourselves launched.
        """
        unit = await asyncio.to_thread(self.scope_active)
        if not unit:
            return False
        log(f"a reset is already in flight ({unit}); waiting for it rather than starting another")
        health_event("reset_scope_adopted", unit=unit)
        FABRIC_DEBT.note_reset(f"adopted {unit}")
        deadline = time.monotonic() + DEVICE_RESET_TIMEOUT_SEC
        while time.monotonic() < deadline:
            await asyncio.sleep(2)
            if not await asyncio.to_thread(self.scope_active):
                log(f"in-flight reset {unit} finished")
                return True
        log(f"in-flight reset {unit} still running after {DEVICE_RESET_TIMEOUT_SEC}s; not starting another")
        return True

    def _reset_scope_argv(self, argv: list[str]) -> tuple[str, list[str]]:
        """``(unit, argv)`` that runs one reset inside its own transient systemd scope.

        Two callers need this and they must build it identically, because the scope is what
        every other protection keys on. Its name is how the dead-chip sampler knows a reset is
        in flight: 32 chips reading all-ones IS a reset, and a sampler that cannot tell the
        difference declares the box a catastrophe and holds it — against the operator whose
        reset it was watching. Its ownership by PID 1 is how a reset survives our restart
        rather than stopping halfway through 32 ASICs.
        """
        self.reset_scope_seq += 1
        unit = f"{RESET_SCOPE_PREFIX}{os.getpid()}-{self.reset_scope_seq}"
        return unit, [
            "systemd-run",
            "--scope",
            "--quiet",
            "--collect",
            f"--unit={unit}",
            # Outlive the broker: without this the scope inherits our death signal.
            "--property=KillMode=mixed",
            "--",
            *self._launch_argv(argv),
        ]

    @staticmethod
    def _launch_argv(argv: list[str]) -> list[str]:
        """What a reset backend executes for ``argv``: a mesh reset runs under the spec 04 I91 ipmitool
        guard, so tt-smi's op_mode 0x0 fallback can never reach the BMC; anything else runs as is."""
        return ipmi_guard.guarded_argv(argv) if ipmi_guard.is_mesh_reset(argv) else list(argv)

    async def _run_local_reset(
        self,
        argv: list[str],
        log,
        owner: str = "[broker]health-gate",
        on_output: Optional[Callable[[str], None]] = None,
        wait_until: Optional[float] = None,
    ) -> tuple[Optional[int], str]:
        """Run a detached no-systemd reset whose inherited flock survives the daemon."""
        self.reset_scope_seq += 1
        unit = LOCAL_RESET_NAME
        started = datetime.now()
        command = " ".join(argv)
        self._begin_action_row(owner, command)
        base = self._local_reset_dir()
        lock_fd = None
        output_file = None
        proc = None
        output_path = base / f"{LOCAL_RESET_NAME}-{os.getpid()}-{self.reset_scope_seq}.log"
        try:
            base.mkdir(parents=True, exist_ok=True)
            lock_fd = os.open(self._local_reset_lock_path(), os.O_CREAT | os.O_RDWR, 0o600)
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                dt = (datetime.now() - started).total_seconds()
                text = "a local reset is already in flight; reset not attempted"
                health_event("reset_launch_deferred", unit=unit, argv=argv, reason=text)
                self._write_action_log(owner, command, dt, "deferred", None)
                return None, text
            output_file = open(output_path, "w+b")
            proc = await asyncio.create_subprocess_exec(
                *self._launch_argv(argv),
                stdout=output_file,
                stderr=asyncio.subprocess.STDOUT,
                start_new_session=True,
                pass_fds=(lock_fd,),
                env={**os.environ, "PYTHONUNBUFFERED": "1"},
            )
            # The child now owns the inherited lock for exactly its lifetime.
            os.close(lock_fd)
            lock_fd = None
            # Outside a reset scope: the pre-reset scan knows it as a reset by this pid (04 I92).
            pre_reset_scan.note_reset_pid(proc.pid)

            async def wait_and_stream() -> int:
                with open(output_path, "rb") as reader:
                    while proc.returncode is None:
                        chunk = reader.read()
                        if chunk and on_output is not None:
                            try:
                                on_output(chunk.decode("utf-8", "replace"))
                            except Exception:
                                pass
                        await asyncio.sleep(0.05)
                    await proc.wait()
                    chunk = reader.read()
                    if chunk and on_output is not None:
                        try:
                            on_output(chunk.decode("utf-8", "replace"))
                        except Exception:
                            pass
                return proc.returncode

            wait_task = asyncio.create_task(wait_and_stream())
            limit = _reset_wait_sec(wait_until)
            try:
                await aio.wait_for(asyncio.shield(wait_task), timeout=min(DEVICE_RESET_OVERRUN_SEC, limit))
            except asyncio.TimeoutError:
                if limit <= DEVICE_RESET_OVERRUN_SEC:
                    raise
                over = (datetime.now() - started).total_seconds()
                log(
                    f"reset still running after {int(over)}s ({unit}); waiting — it is not "
                    f"killed, and only a reset that never ends is a failure"
                )
                health_event("reset_overran", unit=unit, seconds=over, argv=argv)
                await aio.wait_for(asyncio.shield(wait_task), timeout=max(1, limit - DEVICE_RESET_OVERRUN_SEC))
        except asyncio.CancelledError:
            raise
        except asyncio.TimeoutError:
            dt = (datetime.now() - started).total_seconds()
            log(f"reset never finished after {int(dt)}s ({unit} left running, not killed mid-reset)")
            health_event("reset_timeout", unit=unit, seconds=dt, argv=argv)
            self._write_action_log(owner, command, dt, "timeout", None)
            return None, f"reset never finished after {int(dt)}s"
        except (OSError, ValueError) as exc:
            dt = (datetime.now() - started).total_seconds()
            log(f"reset could not be launched: {exc}")
            health_event("reset_launch_failed", unit=unit, error=str(exc), argv=argv)
            self._write_action_log(owner, command, dt, "error", None)
            return None, f"reset could not be launched: {exc}"
        finally:
            # One still running (never finished in time) stays registered, as it keeps the local lock.
            if proc is not None and proc.returncode is not None:
                pre_reset_scan.forget_reset_pid(proc.pid)
            if lock_fd is not None:
                os.close(lock_fd)
            if output_file is not None:
                output_file.close()

        dt = (datetime.now() - started).total_seconds()
        try:
            text = output_path.read_text(encoding="utf-8", errors="replace").strip()
        except OSError:
            text = ""
        self.last_reset_output = text
        tail = text.splitlines()
        rc = proc.returncode
        health_event(
            "reset_done",
            unit=unit,
            rc=rc,
            seconds=dt,
            argv=argv,
            tail=tail[-3:] if tail else [],
            **_reset_facts(argv, text),
        )
        self._write_action_log(owner, command, dt, "completed" if rc == 0 else "failed", rc)
        output_path.unlink(missing_ok=True)
        return rc, text

    async def run_scoped(
        self,
        argv: list[str],
        log,
        owner: str = "[broker]health-gate",
        on_output: Optional[Callable[[str], None]] = None,
        wait_until: Optional[float] = None,
    ) -> tuple[Optional[int], str]:
        """Run one device reset through the available restart-safe backend.

        Root on a systemd host uses a PID-1 scope. Otherwise the reset uses a
        new-session child that inherits an exclusive local lock. Both backends survive
        broker restart and let the next process adopt the in-flight reset.

        ``owner`` names the jobs-list row this reset leaves. It defaults to the gate — the
        broker resetting on its own — because that is who calls this for recovery; the reset
        tool passes the human who asked, so an operator-run reset is one row attributed to
        them, not the gate's row plus a duplicate.

        ``wait_until`` (a ``time.monotonic()`` instant) ends the wait for the reset sooner than
        DEVICE_RESET_TIMEOUT_SEC; the reset is still never killed (spec 04 I102).

        Returns (exit code, combined output). The code is None if the reset timed out or could not be launched."""
        if not self._scoped_reset_backend():
            # `tt-smi -r` is an ioctl on a device node the submitter already holds (spec 04
            # I17), so lacking a PID-1 scope selects the other backend, it does not cancel the
            # reset.
            return await self._run_local_reset(argv, log, owner, on_output, wait_until)
        unit, scoped = self._reset_scope_argv(argv)
        _t0 = datetime.now()
        # Open the jobs-list row now, not on completion: a reset that overruns or never returns is
        # exactly the one an operator goes looking for, and a row written only at the end gives it
        # no id to find until it is over. The terminal _write_action_log calls below settle it.
        self._begin_action_row(owner, " ".join(argv))
        proc = None
        try:
            proc = await asyncio.create_subprocess_exec(
                *scoped,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
                env={**os.environ, "PYTHONUNBUFFERED": "1"},
            )

            async def collect_output() -> tuple[bytes, None]:
                chunks = []
                async for raw in proc.stdout:
                    chunks.append(raw)
                    if on_output is not None:
                        try:
                            on_output(raw.decode("utf-8", "replace"))
                        except Exception:
                            pass
                await proc.wait()
                return b"".join(chunks), None

            output_task = asyncio.create_task(collect_output()) if on_output is not None else None

            async def communicate():
                if output_task is not None:
                    return await asyncio.shield(output_task)
                return await proc.communicate()

            try:
                limit = _reset_wait_sec(wait_until)
                out, _ = await aio.wait_for(communicate(), timeout=min(DEVICE_RESET_OVERRUN_SEC, limit))
            except asyncio.TimeoutError:
                if limit <= DEVICE_RESET_OVERRUN_SEC:
                    raise
                # Our timer is not the reset's deadline. The scope is deliberately never killed —
                # a reset stopped partway through 32 ASICs is far worse than one that overran —
                # so it is still going, and calling it failed here reports only that we stopped
                # watching. That verdict is expensive: it arms the failed-reset cooldown, which
                # suppresses the NEXT reset, and holds the device on a finding about a reset that
                # went on to work. Measured on this box, resets pass this line and succeed. So
                # say it is slow and keep waiting for the answer.
                over = (datetime.now() - _t0).total_seconds()
                log(
                    f"reset still running after {int(over)}s (scope {unit}); waiting — it is not "
                    f"killed, and only a scope that never ends is a failure"
                )
                health_event("reset_overran", unit=unit, seconds=over, argv=argv)
                out, _ = await aio.wait_for(communicate(), timeout=max(1, limit - DEVICE_RESET_OVERRUN_SEC))
            rc = proc.returncode
        except asyncio.TimeoutError:
            dt = (datetime.now() - _t0).total_seconds()
            # It never ended. Still not killed, for the same reason; the next caller waits on the
            # scope rather than starting a second reset (see await_foreign_scope).
            log(f"reset never finished after {int(dt)}s (scope {unit} left running, not killed mid-reset)")
            health_event("reset_timeout", unit=unit, seconds=dt, argv=argv)
            self._write_action_log(owner, " ".join(argv), dt, "timeout", None)
            return None, f"reset never finished after {int(dt)}s"
        except (OSError, ValueError) as e:
            dt = (datetime.now() - _t0).total_seconds()
            log(f"reset could not be launched: {e}")
            health_event("reset_launch_failed", unit=unit, error=str(e), argv=argv)
            # A reset that never launched is still a reset attempt, and the one an operator most
            # needs to find later: the recovery ladder tried and could not even start. Record it
            # like the timeout path does, or that attempt leaves no trace in the jobs list.
            self._write_action_log(owner, " ".join(argv), dt, "error", None)
            return None, f"reset could not be launched: {e}"
        dt = (datetime.now() - _t0).total_seconds()
        text = (out.decode("utf-8", "replace") if out else "").strip()
        # The full transcript, not the 3-line tail the journal carries: when a reset leaves a
        # mesh half-alive, the interesting line is usually somewhere in the middle.
        self.last_reset_output = text
        tail = text.splitlines()
        health_event(
            "reset_done",
            unit=unit,
            rc=rc,
            seconds=dt,
            argv=argv,
            tail=tail[-3:] if tail else [],
            **_reset_facts(argv, text),
        )
        self._write_action_log(owner, " ".join(argv), dt, "completed" if rc == 0 else "failed", rc)
        if GLX_PCI_WRITE_STUCK.search(text):
            await self._adopt_stuck_pci_write(unit, log)
        return rc, text

    async def _adopt_stuck_pci_write(self, unit: str, log) -> None:
        """Spec 04 I123: tt-smi has ended but the PCI write it left in scope ``unit`` may still hold a kernel lock. Treat
        it as the broker's own PCI write in flight, so it latches PCI-wedged on the same bound and no hold lifts over it.
        The scope is no reset any more: it must not defer the power cycle, which alone frees that lock."""
        self.ended_scopes.add(unit)

        def wait_gone() -> None:
            while (units := self._listed_reset_scopes()) is None or f"{unit}.scope" in units:
                time.sleep(1)

        try:
            await PCI_WRITER.write("tt-smi's PCI write", wait_gone, timeout=PCI_SYSFS_WRITE_TIMEOUT_SEC)
        except PciWedged as e:
            log(f"tt-smi's PCI write is still blocked in the kernel: {e}")

    async def bmc_preflight(self) -> str:
        """Spec 04 I91: '' when the BMC may take a mesh reset, else why not (read-only, bounded)."""
        return await asyncio.to_thread(ipmi_guard.bmc_preflight)

    async def _mesh_reset_preflight(self, argv: list[str], owner: str, log) -> str:
        """Run the BMC preflight before a mesh reset. A refusal is a reset that did not fire: journaled,
        shown in /health, and returned as the reset's text; the caller climbs to its next rung."""
        try:
            why = await self.bmc_preflight()
        except Exception as exc:  # noqa: BLE001 - a preflight that cannot decide does not let the reset run
            why = f"the BMC preflight raised {exc!r}"
        if not why:
            if self.bmc_guard_state and self.bmc_guard_state.get("kind") == "preflight_refused":
                self.bmc_guard_state = None
            return ""
        message = f"mesh reset NOT run: {why} (spec 04 I91: no BMC tray reset without a BMC that can take op_mode 0x3)"
        log(message)
        health_event("mesh_reset_bmc_preflight_refused", argv=argv, owner=owner, reason=why)
        metrics.stage_fired("smi_reset", "blocked")
        self.bmc_guard_state = {
            "kind": "preflight_refused",
            "reason": why,
            "at": datetime.now().isoformat(timespec="seconds"),
        }
        return message

    def _override_unclassified(self, argv: list[str], owner: str, log) -> str:
        """Spec 04 I91: a ``TT_DEVICE_MCP_RESET_ARGS`` argv the guard cannot classify does not run.

        Returns the refusal text ('' to go ahead). Like a preflight refusal it is a reset that did not
        fire: journaled, shown in /health, rc None, and the caller climbs to its next rung."""
        override = os.environ.get("TT_DEVICE_MCP_RESET_ARGS", "").strip().split()
        if not override or [str(a) for a in argv] != override:
            return ""
        why = ipmi_guard.override_unclassified(argv)
        if not why:
            return ""
        message = f"reset NOT run: {why} (spec 04 I91)"
        log(message)
        health_event("reset_override_unclassified", argv=argv, owner=owner, reason=why)
        metrics.stage_fired("smi_reset", "blocked")
        self.bmc_guard_state = {
            "kind": "override_unclassified",
            "reason": why,
            "at": datetime.now().isoformat(timespec="seconds"),
        }
        return message

    def _note_bmc_guard_output(self, argv: list[str], owner: str, rc: Optional[int], text: str, log) -> Optional[int]:
        """Read a mesh reset's output for the guard (spec 04 I91) and return the rc to report.

        A wrapper that could not arm the guard ran no reset: rc None (not fired, no cooldown). A refused 0x0, or tt-smi
        announcing its 0x0 retry, is journaled host_at_risk, shown in /health, and never reads as a passing reset."""
        found = ipmi_guard.scan_reset_output(text)
        if found is None:
            if rc == 0:
                self.bmc_guard_state = None
            return rc
        now = datetime.now().isoformat(timespec="seconds")
        if found["not_armed"] and not (found["refused"] or found["fallback"]):
            log("mesh reset NOT run: the ipmitool guard could not be armed (spec 04 I91)")
            health_event("mesh_reset_guard_not_armed", argv=argv, owner=owner, rc=rc)
            self.bmc_guard_state = {
                "kind": "guard_not_armed",
                "reason": "the ipmitool guard could not be armed",
                "at": now,
            }
            return None
        sent = found["sent"]
        message = (
            "tt-smi fell back to the BMC legacy retimer reset (op_mode 0x0) and it may have reached the BMC"
            if sent
            else "tt-smi tried the BMC legacy retimer reset (op_mode 0x0) and the guard refused it"
        )
        log(f"{message}; the mesh reset did not recover the device (spec 04 I91)")
        health_event("bmc_legacy_reset_attempted", argv=argv, owner=owner, rc=rc, sent=sent, host_at_risk=True)
        self.bmc_guard_state = {
            "kind": "legacy_reset_sent" if sent else "legacy_reset_refused",
            "reason": message,
            "at": now,
        }
        return 1 if rc == 0 else rc

    async def reset_with_quiesce(
        self,
        argv: list[str],
        log,
        owner: str = "[broker]health-gate",
        on_output: Optional[Callable[[str], None]] = None,
        wait_until: Optional[float] = None,
    ) -> tuple[Optional[int], str]:
        """One reset, done safely: quiet the bus, run it where nothing can interrupt it,
        put the pollers back. Every reset in the broker goes through here — the health
        gate and the reset tool must not be able to drift apart on what "safe" means.

        Caller MUST hold ``_device_op`` (this does not take the lock itself, because the
        caller's critical section usually spans the verification too).

        ``owner`` is passed straight to the jobs-list row (see ``run_scoped``).

        ``wait_until``: see ``run_scoped``.

        Returns (exit code, combined output); the code is None on timeout/launch failure."""
        fenced = self.reset_fence() if self.reset_fence else ""
        if fenced:
            log(f"reset refused: {fenced}")
            health_event("reset_fenced", argv=argv, owner=owner, reason=fenced)
            return None, f"reset refused: {fenced}"
        # Spec 04 I76: a reset re-enumerates its chips through the kernel's PCI lock, which a blocked
        # PCI write holds; while PCI-wedged it cannot run and counts as failed at once.
        wedged = pci_wedged_refusal(f"reset ({' '.join(argv)})", log)
        if wedged:
            return None, f"reset refused: {wedged}"
        unclassified = self._override_unclassified(argv, owner, log)
        if unclassified:
            return None, unclassified
        # Before the mesh preflight, so the preflight's verdict is not up to a dump's length old.
        await self.cpld_dump_before_recovery("reset", log)
        mesh = ipmi_guard.is_mesh_reset(argv)
        if mesh:
            refused = await self._mesh_reset_preflight(argv, owner, log)
            if refused:
                return None, refused
        # Name the command we are actually running. This was hardcoded to the galaxy's -glx_reset, so on
        # every other machine the queue told operators a command that was not the one executing.
        self._set_device_op_detail(f"device reset: {' '.join(argv)} (~60s)")
        # A reset leaves the fabric unproven: no release until a fabric pass passes (post_reset).
        FABRIC_DEBT.note_reset(" ".join(argv), stamp=False)
        quiesced = await self._set_device_pollers(False, log)
        # With our own pollers stopped, nothing else may map the device either (spec 04 I92).
        refused = await self.clear_readers_before_reset(argv, owner, log)
        if refused:
            log(f"reset refused: {refused}")
            await self.restore_pollers(quiesced, log, ok=False, after="reset refused: pre-reset holder scan")
            return None, f"reset refused: {refused}"
        # A reset takes the chips off the bus — that is what it does — so for its duration they
        # read all-ones exactly like a dead chip. Without this flag the sampler isolates them
        # mid-reset and tears the endpoints out of the kernel, which is how a healthy host ended
        # up with no devices at all.
        self.reset_in_flight = True
        self.reset_since_release = True
        self.post_reset_failed = set()
        if mesh:
            try:
                refused = await self._rescan_removed_chip_bridges(log)
            except BaseException:  # a cancel in the rescan: no reset started, so the sampler must not stay blind
                self.reset_in_flight = False
                raise
            if refused:
                self.reset_in_flight = False
                log(f"reset refused: {refused}")
                await self.restore_pollers(quiesced, log, ok=False, after="reset refused: PCI-wedged")
                return None, f"reset refused: {refused}"
        LAST_ENDED.note_reset_started(" ".join(argv), time.monotonic())  # the reset starts here, not at the debt
        stream, driver_wait = self._driver_wait_rescan_hook(argv, on_output, log)
        cancelled_mid = False
        late_cancel = False
        rc = None
        text = ""
        try:
            bound = {} if wait_until is None else {"wait_until": wait_until}
            if stream is None:
                rc, text = await self.run_scoped(argv, log, owner, **bound)
            else:
                rc, text = await self.run_scoped(argv, log, owner, stream, **bound)
            if mesh:
                rc = self._note_bmc_guard_output(argv, owner, rc, text, log)
            if rc is not None:
                self.failed_sbr_chips.clear()
            return rc, text
        except asyncio.CancelledError:
            cancelled_mid = True  # abandoned mid-reset; the detached backend keeps cycling the chips
            raise
        finally:
            # Disarm the driver-wait watcher first: after a mid-reset cancel the backend's shielded
            # output reader still feeds it, and a rescan it started now would be nobody's to cancel.
            driver_wait["disarmed"] = True
            if "stop" in driver_wait:
                driver_wait["stop"].set()  # ends an I78 repeat's wait at once
            rescan_task = driver_wait.get("task")
            if rescan_task is not None:
                if cancelled_mid:
                    rescan_task.cancel()
                else:
                    try:
                        # Shielded: tt-smi has exited, so a cancel that lands while the sysfs write
                        # finishes must not cut the cleanup below short (the flag, the rescan, the
                        # pollers). It is re-raised once that cleanup is done.
                        await asyncio.shield(rescan_task)
                    except asyncio.CancelledError:
                        late_cancel = not rescan_task.cancelled()
                    except Exception:  # noqa: BLE001 - the rescan below still runs
                        pass
            # Clear on every exit, including a mid-reset cancel. The flag gates the dead-chip sampler
            # (it returns early while set), so leaving it set on a now-healthy box blinds the sampler to
            # a real chip drop until the next completed reset. Once clear the sampler still defers on
            # scope_active() while the detached scope keeps cycling, so clearing here cannot
            # amputate a chip mid-reset.
            self.reset_in_flight = False
            LAST_ENDED.note_reset_ended()
            # Restore the pollers only when no reset scope is still cycling the chips off the bus.
            # Restarting the tt-telemetry / metrics pollers to read MMIO at off-bus endpoints drives the
            # root complex past its RAS threshold and reboots the whole host — the reboot this quiesce
            # exists to prevent. Two ways a scope is still cycling here: a mid-reset cancel, and a reset
            # TIMEOUT — run_scoped returns rc None with its scope deliberately never killed, so
            # the caller sees a normal return and cancelled_mid stays False. A launch failure also
            # returns rc None but started no reset, so ask the backend whether one is genuinely still running
            # (only on the rc-None path, so the cancel path keeps its exact no-extra-await behavior).
            restore = not cancelled_mid
            if restore and rc is None:
                restore = not await asyncio.to_thread(self.scope_active)
            if restore:
                cut_done = False
                try:
                    # Inside the try: the cut can take up to about 45 s, and a cancel that lands in it
                    # must still reach the finally below, or the pollers stay stopped and owed to nobody.
                    rescan_ok = await self._post_reset_cut(argv, log, rc=rc, text=text)
                    cut_done = True
                    # Spec 04 I69 on the mesh path, decided after the cut so a chip the I83 cut just
                    # removed is also kept out when the BMC re-power did not reach it.
                    withheld = mesh and self._withhold_failed_mesh_rescan(rc, text, log)
                    self.last_reset_rescan_withheld = bool(withheld)
                    if rc is not None and "recount_at" in driver_wait:
                        # After a late cancel the first rescan may still be writing: no second round then.
                        more = rescan_ok and not withheld and not late_cancel
                        if await self._finish_driver_wait(driver_wait, log, rescan=more):
                            late_cancel = True
                    if not withheld:
                        # A reset can leave endpoints un-enumerated — and any chip we isolated earlier is
                        # still out of the kernel, because `remove` is not undone by a reset. Rescan, or the
                        # device comes back short and nobody knows why. This also re-adds a chip the I83
                        # cut just removed, if it answers now. Skipped while a remove is still blocked in
                        # the kernel: the rescan would queue behind it on the same lock.
                        if rescan_ok:
                            await pci_rescan()
                            await asyncio.sleep(3)
                        else:
                            log("PCI rescan after the reset skipped: a chip remove is still blocked in the kernel")
                        isolated = self._isolated_chips() if self._isolated_chips is not None else None
                        if isolated:
                            await asyncio.to_thread(drop_returned_isolated, isolated, "reset", log)
                except (OSError, asyncio.TimeoutError) as e:
                    log(f"PCI rescan after the reset did not complete ({type(e).__name__}: {e})")
                finally:
                    # Only a completed reset brings the chips back, so only then is restoring safe; put it in the
                    # rescan's finally under shield so a cancellation during the rescan still restores rather than
                    # leaving a telemetry gap. A reset that ran and failed (rc != 0) leaves the device held with chips
                    # that may still be off the bus or hung: pollers stay down. rc None here is a launch failure or a
                    # raise with no scope left running. A cancel inside the I83 cut leaves its chips undecided (a remove
                    # may be under way): the pollers stay down too, owed to the next close to HEALTHY.
                    restored = cut_done and rc in (0, None)
                    await self.restore_pollers(
                        quiesced,
                        log,
                        ok=restored,
                        after=f"reset rc={rc}" if cut_done else f"reset rc={rc}, cut cancelled",
                    )

            if late_cancel:
                raise asyncio.CancelledError()

    async def _finish_driver_wait(self, driver_wait: dict, log, *, rescan: bool) -> bool:
        """Spec 04 I123: the pinned tt-smi can end within seconds of the tray re-power. Wait out the rest of
        RECOUNT_SETTLE_SEC, then (``rescan``) give a chip still isolated the rescans and the SBR of I78 and I97 that
        tt-smi's short wait left no time for. The sampler stays off meanwhile. A cancel ends the rescans, not the
        settle: the caller's cleanup must not read the chips earlier. Returns whether one came; never raises."""

        async def finish() -> None:
            left = driver_wait["recount_at"] + RECOUNT_SETTLE_SEC - time.monotonic()
            if left > 0:
                log(f"tt-smi ended early; the chips settle {left:.0f}s more after the tray re-power")
                await asyncio.sleep(left)
            if not rescan or "rescan" not in driver_wait or driver_wait.get("sbr_done") or driver_wait["stop"].is_set():
                return
            if self._isolated_chips():
                driver_wait["disarmed"] = False
                await driver_wait["rescan"](0)

        cancelled = False
        if rescan:
            driver_wait["stop"].clear()
        self.reset_in_flight = True
        task = asyncio.create_task(finish())
        while not task.done():
            try:
                await asyncio.wait({task})
            except asyncio.CancelledError:
                cancelled = True
                driver_wait["stop"].set()
                driver_wait["disarmed"] = True  # no SBR after it either
        driver_wait["disarmed"] = True
        self.reset_in_flight = False
        if not task.cancelled() and task.exception():
            log(f"the wait after the reset did not complete ({task.exception()!r})")
        return cancelled

    async def _rescan_removed_chip_bridges(self, log) -> str:
        """Spec 04 I69: before a mesh reset, rescan the bus below the recorded bridge of every chip the broker removed.

        A removed chip has no node, so tt-smi's wait for every chip cannot see it until a rescan lists it again, and the
        rescans that follow the reset are withheld when the BMC re-power did not show. Listing it first lets the reset
        count and re-init it with the others. The write is aimed at the recorded bridge only (one that no longer proves
        out -- gone, renumbered, bus occupied -- is skipped), waits behind the I77 fence and runs through the in-flight
        PCI writer, so a blocked remove or a wedged writer refuses it. Whatever happens the reset still runs and the
        rescans after it stand; the full check, fabric included, still decides the release. Returns the refusal text only
        when the rescan wedged the PCI writer (spec 04 I76: no reset runs then), else "". Raises only CancelledError."""
        # Lazy imports: the recovery package and its stages import this module.
        from tt_device_mcp.health.recovery import pcie_guard
        from tt_device_mcp.health.recovery.stages.bridge_reset import recorded_bridge

        removed = pci.removed_chip_ids()
        if not removed:
            return ""
        bridges = sorted({b for b in (recorded_bridge(i) for i in removed) if b})
        if not bridges:
            log(f"no PCI rescan before the mesh reset: removed chip(s) {removed} have no usable recorded bridge")
            health_event("pci_rescan_before_reset_skipped", chips=removed, reason="no_usable_bridge")
            return ""
        if reenumerate_withheld(self, "pre-reset rescan of removed chips", log):
            health_event("pci_rescan_before_reset_skipped", chips=removed, reason="reenumerate_fence")
            return ""
        try:
            await pci_rescan("pre-reset rescan of removed chips", lambda: pcie_guard.rescan_bridge_buses(bridges))
            await asyncio.sleep(BRIDGE_RESCAN_SETTLE_SEC)
        except (OSError, asyncio.TimeoutError) as e:
            e = e if str(e) else f"no answer in {PCI_SYSFS_WRITE_TIMEOUT_SEC} s"
            health_event("pci_rescan_before_reset", chips=removed, bridges=bridges, ok=False, error=str(e))
            wedged = pci_wedged_refusal("reset after the pre-reset rescan", log)
            log(
                f"PCI rescan of bridge(s) {bridges} before the mesh reset could not run ({e}); the reset {'is refused' if wedged else 'goes on'}"
            )
            return wedged
        still = pci.removed_chip_ids()
        isolated = self._isolated_chips() if self._isolated_chips is not None else None
        if isolated:
            await asyncio.to_thread(drop_returned_isolated, isolated, "pre-reset rescan", log)
        back = [i for i in removed if i not in still]
        log(
            f"PCI rescan of bridge(s) {bridges} before the mesh reset: chip(s) {back or 'none'} back, {still or 'none'} still off"
        )
        health_event("pci_rescan_before_reset", chips=removed, bridges=bridges, ok=True, back=back, still_off=still)
        return ""

    def _withhold_failed_mesh_rescan(self, rc: Optional[int], text: str, log) -> bool:
        """Spec 04 I69 on the mesh path: True when the rescan after this mesh reset must not run.

        A chip the broker removed is reached by a mesh reset only through the BMC tray re-power. When the output does
        not show that re-power went out on op_mode 0x3 (no settle count, a 0x0 fallback, a guard refusal, or no reset at
        all) and tt-smi did not exit 0, a global rescan would re-enumerate the removed chip un-reset. Journals
        pci_rescan_withheld (mesh_reset_failed); the chips stay isolated, and the failed reset sends the hold on to its
        next rung at once. Chips the broker never removed keep the bare rescan, and a mesh reset that exited 0 always
        rescans: tt-smi exits 0 only after its own wait found every chip, which it reaches only past the re-power."""
        if rc == 0 or ipmi_guard.bmc_step_ok(text):
            return False
        removed = pci.removed_chip_ids()
        if not removed:
            return False
        fallback = ipmi_guard.scan_reset_output(text) is not None
        health_event(
            "pci_rescan_withheld", chips=removed, unreset=removed, reason="mesh_reset_failed", rc=rc, fallback=fallback
        )
        log(
            f"PCI rescan withheld (mesh_reset_failed, rc={rc}) for removed chip(s) {removed}: the BMC re-power "
            f"did not reach them; they stay isolated, escalating to the next rung"
        )
        return True

    @property
    def reset_in_flight(self) -> bool:
        return self._reset_in_flight

    @reset_in_flight.setter
    def reset_in_flight(self, on: bool) -> None:
        # Published as the chips' ``recovering`` state (spec 03 I66): while it is set the pollers
        # (sampler, /health) read no chip, and only this step's own reads reach them.
        if bool(on) != self._reset_in_flight:  # the step's own reads stay live in the PCIe quiet window (03 I101)
            pcie_quiet.own_reads(bool(on))
        self._reset_in_flight = bool(on)
        chip_state.set_recovering(f"op:{id(self)}", bool(on))

    async def clear_readers_before_reset(self, argv: list, owner: str, log) -> str:
        """Run the broker's pre-reset holder scan (spec 04 I92); why the reset must not run, or ''.

        ``reset_with_quiesce`` calls it with the device pollers already stopped, so the mesh reset, the
        sweep and the operator reset all pass it. (The bridge rung only resets chips already cut out
        of the kernel, and journals that instead.) A scan that raises lets the reset run, as it did before the scan existed: recovery
        must not stop on a scan bug, and the reset's own gates still apply."""
        if self.pre_reset_scan is None:
            return ""
        try:
            return await self.pre_reset_scan(list(argv), owner, log) or ""
        except Exception as e:  # noqa: BLE001 - see above
            log(f"pre-reset holder scan failed, reset proceeds: {e!r}")
            health_event("pre_reset_holder_scan", argv=list(argv), owner=owner, outcome="scan_error", error=repr(e))
            return ""

    async def restore_pollers(self, quiesced: list, log, *, ok: bool, after: str) -> None:
        """Start the device pollers a reset step stopped, but only after a step that completed
        (spec 03 I66). After a failed, timed-out or unrecovered step the chips may still be off the
        bus or hung and the device stays held, so the pollers stay stopped, owed to the next close to
        HEALTHY (reached only through a passing full check, fabric included; spec 04 I12)."""
        if not quiesced:
            return
        if not ok:
            log(f"device pollers left stopped after {after}: the step did not complete, the device stays held")
            health_event("pollers_left_quiesced", after=after, services=list(quiesced))
            self.owe_pollers(after)
            return
        await asyncio.shield(self._set_device_pollers(True, log))

    def owe_pollers(self, after: str) -> None:
        """Hand the pollers a step left stopped to the broker's close-to-HEALTHY restart. Never raises."""
        owe = self.owe_device_pollers
        if owe is None:
            return
        try:
            owe(after)
        except Exception:  # noqa: BLE001 - a missed restart leaves them for the health probe
            pass

    async def _post_reset_cut(self, argv: list[str], log, *, rc=None, text: str = "") -> bool:
        """Spec 03 I83: after a mesh reset, hand the chips tt-smi said failed POST_RESET to the cut (detach, then kill
        their foreign readers). Runs once tt-smi has exited, before the rescan that ends the reset. Logs one line per
        mesh reset either way, so every reset's journal shows what the cut saw. Returns False only when a chip's remove
        is still blocked in the kernel, so the caller skips its rescan. Never raises.

        Spec 04 I97: a reset whose tt-smi gave up at its driver wait (``rc`` non-zero with the give-up line, or the line
        alone) ran no POST_RESET and no re-init, so no POST_RESET failure is not a clean end: it is logged and
        journalled as a FAILED reset (``last_reset_driver_wait_failed``)."""
        if "-glx_reset" not in argv:
            return True
        failed = sorted(self.post_reset_failed, key=int)
        gave_up = GLX_DRIVER_WAIT_GAVE_UP.search(str(text or "")) or (
            rc not in (None, 0) and self.last_reset_driver_wait_failed
        )
        repowered = glx_tray_repower_ran(text)
        if gave_up:
            self.last_reset_driver_wait_failed = True
            self.last_reset_tray_repower = repowered
            ran = "the tray re-power ran, but" if repowered else "no tray re-power in tt-smi's output, and"
            left = (
                "POST_RESET ran on the chips that are back, no board re-init"
                if re.search(GLX_CHIPS_MISSING, str(text or ""))
                else "so no POST_RESET and no board re-init ran; the chips it found are left ARC-not-ready"
            )
            log(
                f"mesh reset FAILED (rc {rc}): {ran} tt-smi gave up at its driver wait — not every chip showed "
                f"up, {left}"
            )
            health_event("reset_driver_wait_gave_up", rc=rc, tray_repower=repowered)
            if not failed:
                return True
            # The pinned tt-smi (spec 04 I123) ran POST_RESET on the chips that are back: a failed one is cut below.
        if not failed and rc not in (None, 0) and not repowered:
            ipmi_failed = bool(GLX_TRAY_REPOWER_FAILED.search(str(text or "")))
            why = "tt-smi's IPMI tray re-power failed" if ipmi_failed else "tt-smi exited before the tray re-power"
            log(f"mesh reset FAILED (rc {rc}): reset did not run — {why}")
            health_event("reset_did_not_run", rc=rc, **({"ipmi_failed": True} if ipmi_failed else {}))
            return True
        if not failed:
            log("mesh reset ended: tt-smi reported no POST_RESET failure; no in-flight cut")
            return True
        if self.post_reset_cut is None:
            log(f"mesh reset ended: POST_RESET failed on chip(s) {failed}; no in-flight cut is wired")
            return True
        log(f"mesh reset ended: POST_RESET failed on chip(s) {failed}; checking them for the in-flight cut")
        try:
            return bool(await self.post_reset_cut(failed))
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001 - the hold and its bounded recovery still decide
            log(f"in-flight cut could not run ({e})")
            return True

    def _driver_wait_rescan_hook(self, argv: list[str], on_output, log):
        """Spec 04 I81: let a mesh reset bring back the chips this broker isolated, in the same reset.

        `tt-smi -glx_reset` re-powers every tray, waits 30 s, then waits up to 100 s for every chip to
        show up in /dev/tenstorrent; when one never does it exits 1 with no POST_RESET and no re-init.
        A chip isolated here (its endpoint `remove`d) cannot show up on its own: only a PCI rescan adds
        it back, and the one in reset_with_quiesce runs after tt-smi has exited. So every mesh reset
        over an isolated chip failed after about 260 s, even when the re-power had healed the chip,
        and a second reset had to finish the job. One global rescan as that wait starts adds the
        re-powered endpoint in time. It is the same rescan the reset already ends with, moved to the
        point where tt-smi itself expects every chip back; a chip still dead stays off the bus, as
        before. Releases nothing: the full health check, fabric included, still decides.

        Spec 04 I78: a chip whose link trains later in that wait misses one rescan, so while an isolated
        chip is still missing the rescan repeats every DRIVER_WAIT_RESCAN_EVERY_SEC, at most
        DRIVER_WAIT_RESCAN_TRIES in all, and stops as soon as every chip is back or the reset ends.
        The trigger is the settle's last count, which both backends deliver only once the settle is
        over; the pinned tt-smi (I123) starts its count with no settle, so there the first rescan waits
        RECOUNT_SETTLE_SEC of its own (tt-smi prints the count with end='' and \\r, so a line reader gets it at the newline and a
        file reader sees `seconds: 30` only then): never before the re-power has had its 30 s.

        Spec 03 I83: on every mesh reset the watch also records each chip tt-smi reports as failing
        POST_RESET (post_reset_failed), for the cut reset_with_quiesce runs once tt-smi has exited.

        Returns (the output callback to run the reset with, a dict that holds the rescan task once it
        starts). Not a mesh reset: the callback is the caller's own."""
        if "-glx_reset" not in argv:
            return on_output, {}
        self.last_reset_driver_wait_failed = False
        self.last_reset_tray_repower = False
        self.last_reset_rescan_withheld = False
        isolated = self._isolated_chips() if self._isolated_chips is not None else None
        chips = sorted(isolated, key=int) if isolated else []
        state: dict = {"tail": "", "ptail": "", "task": None, "stop": asyncio.Event()}

        async def rescan(settle: float) -> None:
            if settle:
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(state["stop"].wait(), timeout=settle)
                    return
            for attempt in range(1, DRIVER_WAIT_RESCAN_TRIES + 1):
                try:
                    await pci_rescan()
                except (OSError, asyncio.TimeoutError) as e:
                    e = e if str(e) else f"no answer in {PCI_SYSFS_WRITE_TIMEOUT_SEC} s"
                    log(
                        f"PCI rescan at tt-smi's driver wait could not run ({e}); the rescan after the reset still runs"
                    )
                    if attempt == 1:
                        health_event("reset_driver_wait_rescan", chips=chips, ok=False, error=str(e))
                    return
                if attempt == 1:
                    log(f"tt-smi is waiting for every chip: PCI rescan to add back isolated chip(s) {chips}")
                    health_event("reset_driver_wait_rescan", chips=chips, ok=True)
                if state.get("disarmed"):
                    return  # the reset ended: the rescan after it takes over
                still = self._isolated_chips()
                if still:
                    await asyncio.to_thread(drop_returned_isolated, still, "mesh reset driver wait", log)
                if not still:
                    return
                if attempt == DRIVER_WAIT_SBR_AFTER_TRIES and await self._driver_wait_sbr(still, state, log):
                    if state.get("disarmed"):
                        return  # the reset ended: the rescan after it takes over
                    continue  # the SBR's retrain settle stands in for this period's wait
                if attempt == DRIVER_WAIT_RESCAN_TRIES:
                    log(
                        f"chip(s) {sorted(still, key=int)} still missing after {attempt} rescans in tt-smi's driver wait"
                    )
                    health_event("reset_driver_wait_rescan_spent", tries=attempt, still_isolated=sorted(still, key=int))
                    return
                try:
                    await asyncio.wait_for(state["stop"].wait(), timeout=DRIVER_WAIT_RESCAN_EVERY_SEC)
                    return
                except asyncio.TimeoutError:
                    pass

        def watch(chunk: str) -> None:
            if not state.get("disarmed"):
                text = state["ptail"] + chunk
                self.post_reset_failed.update(m.group(1) for m in GLX_POST_RESET_FAILED.finditer(text))
                if GLX_DRIVER_WAIT_GAVE_UP.search(text):
                    self.last_reset_driver_wait_failed = True
                state["ptail"] = text[-200:]  # a line split across two reads still matches
            if not state.get("seen") and not state.get("disarmed"):
                seen = state["tail"] + chunk
                # Spec 04 I69 on the mesh path: the rescan re-adds removed chips, so it runs only once
                # the output shows the BMC re-power went out on op_mode 0x3. A 0x0 fallback, a guard
                # refusal or an unarmed guard before the wait withholds it for this reset.
                if ipmi_guard.scan_reset_output(seen) is not None:
                    state["bmc_failed"] = True
                started = GLX_DRIVER_WAIT.search(seen)
                if started:
                    state["seen"] = True
                    if started.group().startswith("Recount"):
                        state["recount_at"] = time.monotonic()
                    if chips and state.get("bmc_failed"):
                        state["withheld"] = True
                        removed = pci.removed_chip_ids()
                        log(
                            f"PCI rescan at tt-smi's driver wait withheld (mesh_reset_failed) for isolated chip(s) "
                            f"{chips}: the output does not show the BMC re-power went out on op_mode 0x3"
                        )
                        health_event(
                            "pci_rescan_withheld",
                            chips=chips,
                            unreset=removed,
                            reason="mesh_reset_failed",
                            at="driver_wait",
                        )
                    elif chips:
                        state["rescan"] = rescan
                        state["task"] = asyncio.get_running_loop().create_task(
                            rescan(RECOUNT_SETTLE_SEC if "recount_at" in state else 0)
                        )
                else:
                    state["tail"] = seen[-200:]  # a marker split across two reads still matches
            if on_output is not None:
                on_output(chunk)

        return watch, state

    async def _driver_wait_sbr(self, still, state: dict, log) -> bool:
        """Spec 04 I97: DRIVER_WAIT_SBR_AFTER_TRIES rescans in tt-smi's driver wait have not brought isolated chip(s)
        ``still`` back. Fire one Secondary Bus Reset through each one's recorded bridge, or for a chip with no usable
        record the bridge the banked link baseline names for its startup address (I101). No rescan: the next rescan of
        the loop adds them (I69). Then wait for the link to retrain. Once per reset. Nothing fires without the SBR
        capability, after the reset ended, or for a chip with no usable bridge. True when at least one SBR fired. Never
        raises: the rescans and the full check still decide."""
        if state.get("sbr_done") or state.get("disarmed"):
            return False
        state["sbr_done"] = True
        # Lazy imports: the recovery package and its stages import this module.
        from tt_device_mcp.health.recovery import bridge_reset_call_timeout
        from tt_device_mcp.health.recovery.stages.bridge_reset import (
            SBR_RETRAIN_SETTLE_SEC,
            bridge_reset_enabled,
            reset_removed_chip,
        )

        chips = sorted(still, key=int)
        if not bridge_reset_enabled():
            log(f"chip(s) {chips} still missing in tt-smi's driver wait; no SBR capability here")
            return False
        try:
            pci_map = (self.chip_pci_map() if self.chip_pci_map is not None else None) or {}
        except Exception:  # noqa: BLE001 - no map only loses the I101 fallback; the record path still runs
            pci_map = {}
        log(
            f"chip(s) {chips} still missing after {DRIVER_WAIT_SBR_AFTER_TRIES} rescans in tt-smi's driver wait: SBR of each one's bridge"
        )
        fired: list = []
        for idx in chips:
            if state.get("disarmed"):
                break
            FABRIC_DEBT.note_reset(f"bridge reset of chip {idx}")
            try:
                ok = await PCI_WRITER.write(
                    f"bridge reset of isolated chip {idx} in the driver wait",
                    reset_removed_chip,
                    idx,
                    pci_map.get(str(idx)),
                    timeout=bridge_reset_call_timeout(),
                )
            except (PciWedged, OSError, asyncio.TimeoutError) as e:
                log(f"SBR of chip {idx} in tt-smi's driver wait could not run ({e})")
                health_event("reset_driver_wait_sbr", chip=idx, ok=False, error=str(e))
                break
            health_event("reset_driver_wait_sbr", chip=idx, ok=bool(ok))
            if ok:
                fired.append(idx)
        if fired:
            if self.sbr_fired_hook is not None:
                self.sbr_fired_hook(fired)
            await asyncio.sleep(SBR_RETRAIN_SETTLE_SEC)
        return bool(fired)

    def read_auto_recovery_ledger(self) -> Optional[list[dict]]:
        """Every auto-recovery escalation this host has taken, oldest first — the rate limiter's
        durable record. ``[]`` means none (file absent/empty); ``None`` means the file exists but
        could not be read, which the governor treats as "deny": guessing "never rebooted" from an
        unreadable ledger is exactly how a boot loop starts. A single malformed line is skipped,
        not fatal — losing the rest of the record to one bad line would blind the limiter too."""
        path = health_dir() / AUTO_RECOVERY_LEDGER
        try:
            if not path.exists():
                return []
            lines = path.read_text().splitlines()
        except OSError:
            return None
        recs = []
        for ln in lines:
            ln = ln.strip()
            if not ln:
                continue
            try:
                recs.append(json.loads(ln))
            except ValueError:
                continue
        return recs

    def boot_from_broker_escalation(self, current_boot_id: str) -> Optional[dict]:
        """The auto-recovery escalation that brought this boot up, or None if the reboot was not
        broker-initiated.

        A host reboot or BMC power cycle the broker fires records its ledger entry — stamped with the
        boot that is ending — BEFORE the box goes down. So on the next boot, a ledger whose most recent
        escalation carries a boot id OTHER than the one now running is one the box has rebooted since:
        this boot is that escalation's result, and its back-filled row should read as the action it
        actually was. None when nothing attributes this boot — an external/manual reboot or a firmware
        crash (ledger empty), an unreadable ledger, or an unknown current boot id (no 'since' to judge,
        so do not guess)."""
        if not current_boot_id:
            return None
        ledger = self.read_auto_recovery_ledger()
        if not ledger:
            return None
        last = ledger[-1]
        if last.get("action") not in AUTO_RECOVERY_RANK:
            return None
        rec_boot = last.get("boot_id")
        if not rec_boot or rec_boot == current_boot_id:
            return None
        # A different boot_id proves the box rebooted SINCE that escalation — NOT that this boot is its
        # result. Between then and now the box may have rebooted many times (external reboots, KMD
        # remediation); a stale entry would then mis-stamp every later boot as a broker auto-recovery it
        # never fired (the phantom "power cycle — broker auto-recovery (post-reboot verify…)" rows an
        # ansible-driven reboot got, 16 h after the last real escalation). The escalation is recorded just
        # before the reboot it causes completes, so require it to fall within a reboot window before THIS
        # boot started. Fail closed (no attribution) when the timestamps are unreadable — a missing
        # back-fill row is honest; a phantom one lies to triage.
        at = last.get("at_epoch")
        btime = self._boot_btime_id()
        if at is None or not btime:
            return None
        try:
            gap = float(btime) - float(at)
        except (TypeError, ValueError):
            return None
        # Spec 04 I72: a request marked missed brought nothing up, unless it is the late cycle that
        # brought this boot up; a late one (marked so, or found now) gets its pending window too.
        late = last.get("late") is True
        if last.get("cycle_refuted"):
            # Spec 04 I88: the request brought this boot up as a warm reboot, not a cycle — still the
            # broker's own action, attributed within the same window as a request marked missed.
            late = True
        elif last.get("took_host_down") is False:
            late = _late_power_cycle(ledger, current_boot_id, float(btime), time.time()) is last
            if not late:
                return None
        if not (0 <= gap <= BOOT_ESCALATION_ATTRIBUTION_WINDOW_SEC + (host_action_pending_sec() if late else 0)):
            return None
        return last

    def _journal_auto_recovery_denied(self, action: str, why: str) -> None:
        """Make a blocked escalation VISIBLE, not a log line that scrolls past. When the ladder's host
        rung is opted in but the governor denies it, the device stays held; if the denial is a rate
        limit / exhausted cascade (not a tenant deferral), the ladder has climbed as far as it can and a
        human must look. Deduped per hold episode so a held box does not re-journal it every gate pass.
        A tenant deferral is expected (waiting for the job), so it is not flagged host_at_risk."""
        since = self._device_hold_episode_since()
        if since and since == self._auto_recovery_denied_episode:
            return
        self._auto_recovery_denied_episode = since
        tenant = why.startswith("a tenant holds")
        health_event("auto_recovery_denied", action=action, reason=why, host_at_risk=not tenant)

    def auto_recovery_allowed(
        self, action: str, *, tenant_active: bool, now_epoch: Optional[float] = None
    ) -> tuple[bool, str]:
        """Whether the automatic power cycle (the only host rung, spec 04 I71) MAY fire now; any other
        ``action`` is refused.

        Enforces the three limits the highest-risk rung must never be without, independent of the
        per-host env opt-in the caller checks separately:
          * a tenant on the device is absolute — never take a box down from under a running job;
          * the power cycle's cooldown and backstop (spec 04 I65), which span the cycle itself and so
            guard against a wedge no rung can fix turning into a loop. A power cycle a later boot
            verified healthy gates nothing, below the backstop (spec 04 I10);
          * a per-boot cap, so several wedges within one long-lived boot cannot escalate repeatedly.
        Returns ``(allowed, reason)``. Fails CLOSED: any doubt about the durable record denies."""
        if action != "power-cycle":
            # The power cycle is the only host rung (spec 04 I71); anything else is refused, fail closed.
            return False, f"{action} is not an automatic recovery action; only the power cycle is"
        if tenant_active:
            return False, "a tenant holds the device; a reboot would destroy a running job"
        ledger = self.read_auto_recovery_ledger()
        if ledger is None:
            return False, "auto-recovery ledger unreadable; refusing to reboot without its rate-limit record"
        now_epoch = time.time() if now_epoch is None else now_epoch
        # A cycle a later boot verified healthy gates no rung, the reboot included: the fault after
        # it is a new episode, and the reboot the chooser picks for it is the shortest path, not a
        # de-escalation inside a loop (spec 04 I9/I10). Past the backstop no cycle counts as proof.
        verified = self.last_verified_release()
        # Spec 04 I72: a request that never took the host down is a missed attempt, not a cycle.
        # It gates only by its own short retry backoff (below), nothing else here.
        self._mark_missed_power_cycles(ledger, now_epoch)
        requests, ledger = ledger, self._cycles_that_ran(ledger, now_epoch)
        # Spec 04 I73: past the attempts the AC-needed state pages and shows on /health; it never
        # refuses the cycle. The cooldown below spaces the cycles, as for any class A.
        self._ac_power_info = self._ac_power_needed(ledger, now_epoch, requests)
        # A refuted cycle (I88) restarted the host warm: it counts toward the backstop, so a hook
        # that keeps failing restarts the host at most POWER_CYCLE_BACKSTOP_MAX times per window.
        restarts = ledger + [r for r in requests if r.get("cycle_refuted")]
        backstop = self._power_cycle_backstop(restarts, now_epoch)
        if backstop is not None:
            return self._deny_power_cycle(backstop, cooldown=False)
        rank = AUTO_RECOVERY_RANK.get(action, max(AUTO_RECOVERY_RANK.values()))
        # Spec 04 I65: the power cycle's spacing is its cooldown, counted from the latest cycle or
        # boot of any cause that no verified release followed (power_cycle_cooldown); the loop below
        # keeps only its fail-closed read of the ledger.
        boot_start = _past_epoch(self._boot_btime_id() or None, now_epoch)
        for rec in ledger:
            # A weaker prior rung does not gate a stronger escalation — that is what lets a failed
            # reboot hand off to the power cycle without waiting out the interval. Equal-or-stronger
            # rungs do gate it: that is each rung's own loop guard, and the ban on de-escalation. An
            # unrecognised record counts as strongest (gates everything), symmetric with ``rank``:
            # a record we cannot classify must never fail OPEN and wave a repeat action through.
            if AUTO_RECOVERY_RANK.get(rec.get("action"), max(AUTO_RECOVERY_RANK.values())) < rank:
                continue
            if verified and _verified_since(rec, verified, now_epoch):
                continue  # a later boot proved that cycle healed the box: not a loop
            # A gating record we cannot read a timestamp from is treated as "just now": a missing or
            # garbled stamp must block, never wave the action through. With the boot's start known
            # (spec 04 I65), such a record is bounded without it, by the host-boot anchor (a cycle
            # that went down) or the per-boot cap below (one this boot), so it never refuses the rung for good.
            if boot_start is not None:
                continue
            try:
                float(rec.get("at_epoch"))
            except (TypeError, ValueError):
                return False, (
                    f"an auto-recovery record of equal-or-greater severity carries no "
                    f"usable timestamp; refusing {action} rather than risk a boot loop "
                    f"(fail closed)"
                )
        cooldown = self.power_cycle_cooldown(now_epoch=now_epoch, ledger=ledger, requests=requests)
        if cooldown is not None:
            self._fix_episode_power_cycle_deadline(cooldown, now_epoch, ledger)
            return self._deny_power_cycle(cooldown)
        pending = self._power_cycle_still_pending(now_epoch)
        if pending is not None:
            return self._deny_power_cycle(pending)
        missed = self.power_cycle_miss_state(requests, now_epoch=now_epoch)
        if missed is not None and now_epoch < missed["until"]:
            return self._deny_power_cycle(missed, cooldown=False)
        boot_id = self._current_boot_id()
        if boot_id:
            # The per-boot cap counts this boot's requests within the action's interval only: a request recorded this
            # boot never took the box down (else this would be a new boot), and holding on it for the rest of the boot
            # was an open-ended hold (spec 04 I65). Past the interval it is asked again. An unreadable stamp counts as
            # the boot's start, a fixed end (as now only when that is unknown, fail closed). For the power cycle a stamp
            # later than now counts as nothing: the cooldown already runs from the host boot (I65).
            interval = self.power_cycle_interval(ledger, now_epoch=now_epoch)
            stamps = []
            for r in ledger:
                if r.get("boot_id") != boot_id:
                    continue
                at = _epoch(r.get("at_epoch"))
                if at is None:
                    at = boot_start if boot_start is not None else now_epoch
                elif at > now_epoch:
                    continue
                stamps.append(at)
            recent = [t for t in stamps if now_epoch - t < interval]
            if len(recent) >= AUTO_RECOVERY_MAX_PER_BOOT:
                until = max(recent) + interval
                why = (
                    f"already auto-escalated {len(recent)}x this boot "
                    f"(cap {AUTO_RECOVERY_MAX_PER_BOOT}); holding {action} until {_local_time(until)}"
                )
                return self._deny_power_cycle(
                    {
                        "until": until,
                        "last": max(recent),
                        "cause": "broker request this boot",
                        "interval_sec": interval,
                        "why": why,
                    },
                    cooldown=False,
                )
        self.power_cycle_retry = None
        self.power_cycle_cooldown_state = None
        return True, ""

    def _cycles_that_ran(self, ledger: list[dict], now_epoch: float) -> list[dict]:
        """``ledger`` without the power-cycle requests that never took the host down (spec 04 I72). A
        missed one that brought this boot up late is a cycle that ran and stays."""
        boot_id = self._current_boot_id()
        late = _late_power_cycle(ledger, boot_id, self._btime(now_epoch), now_epoch)
        return [r for r in ledger if r is late or not _power_cycle_missed(r, boot_id, now_epoch)]

    def _btime(self, now_epoch: float) -> Optional[float]:
        return _past_epoch(self._boot_btime_id() or None, now_epoch)

    def _power_cycle_still_pending(self, now_epoch: float) -> Optional[dict]:
        """Spec 04 I72: the stated wait while the last power-cycle request is still inside its pending
        window in memory (it counts from the hand-off, after the pre-fire hook, so it can end after the
        ledger row's window). No retry goes out on top of a cycle that may still come. None otherwise."""
        req = self.host_action_requested
        if req is None or req[0] != "power-cycle":
            return None
        window = host_action_pending_sec()
        age = max(0.0, time.monotonic() - req[1])
        if age >= window:
            return None
        until = now_epoch + window - age
        return {
            "until": until,
            "last": now_epoch - age,
            "cause": "power-cycle request still pending",
            "interval_sec": int(window),
            "why": (
                f"a power cycle requested {int(age)}s ago is still pending (window {int(window)}s): not "
                f"asking again before {_local_time(until)}, {int(window - age) + 1}s more"
            ),
        }

    def _unhealed_tray_cycles(
        self, ledger: list[dict], chips: list, now_epoch: float, requests: Optional[list[dict]] = None
    ) -> list[dict]:
        """Spec 04 I73: the broker power cycles since the streak last ended that took the host down (recorded before
        this boot) for the whole tray(s) ``chips`` names, oldest first. A row with no ``off_bus`` (one written before
        rows carried it) counts; one naming other chips does not. Only the broker's own ledger counts: an external
        cycle's kind and off-time are unknown. So the last counted cycle needs proof that it took the host down: a later
        request (``requests``, the unfiltered ledger) under another boot, or this boot beginning within its pending
        window (host_action_pending_sec). A boot long after it was some other cycle, never this attempt."""
        streak = self._streak_start(now_epoch)
        boot_start = _past_epoch(self._boot_btime_id() or None, now_epoch)
        boot_id = self._current_boot_id()
        want = {str(c) for c in chips}
        rows = []
        for rec in ledger:
            if rec.get("action") != "power-cycle":
                continue
            at = _past_epoch(rec.get("at_epoch"), now_epoch)
            if at is None or at <= streak:
                continue
            if boot_start is not None:
                if at >= boot_start:
                    continue  # this boot's own request: it has not taken the host down yet
            elif not boot_id or not rec.get("boot_id") or rec.get("boot_id") == boot_id:
                continue
            off = rec.get("off_bus")
            if isinstance(off, list) and not want & {str(c) for c in off}:
                continue
            rows.append(rec)
        rows.sort(key=lambda r: _epoch(r.get("at_epoch")) or 0.0)
        if rows and boot_start is not None:
            last = rows[-1]
            at = _epoch(last.get("at_epoch"))
            later_boot = any(
                (_epoch(r.get("at_epoch")) or 0.0) > at and r.get("boot_id") not in (None, last.get("boot_id"), boot_id)
                for r in (requests if requests is not None else ledger)
            )
            if not later_boot and boot_start - at > host_action_pending_sec():
                rows.pop()
        return rows

    def _ac_power_needed(
        self, ledger: list[dict], now_epoch: float, requests: Optional[list[dict]] = None
    ) -> Optional[dict]:
        """Spec 04 I73: the AC-needed state once a whole tray is still off the bus after POWER_CYCLE_AC_NEEDED_AFTER
        broker power cycles with no verified release since, or None. Some such drops on this hardware came back only
        after AC removal, so a human is told; the broker refuses nothing for it and keeps cycling at the cooldown's
        spacing (I65), with the class-A 10-min ladder in between. A cooldown denial carries it to /health. Journals once
        per counted cycle and per episode."""
        chips = self.whole_tray_off
        if not chips:
            return None
        rows = self._unhealed_tray_cycles(ledger, chips, now_epoch, requests)
        if len(rows) < POWER_CYCLE_AC_NEEDED_AFTER:
            return None
        last = max(_epoch(r.get("at_epoch")) or 0.0 for r in rows)
        why = (
            f"AC power removal may be needed: chips {','.join(str(c) for c in chips)} (whole tray) still off the "
            f"bus after {len(rows)} broker power cycle(s) (last {_local_time(last)}). The broker keeps "
            f"recovering: the full ladder at the 10-min hold bound after each cycle or boot, then the next "
            f"power cycle as soon as its cooldown ends; the device is released only after the full health "
            f"check passes"
        )
        info = {
            "chips": list(chips),
            "attempts": len(rows),
            "last_cycle": _local_time(last),
            "last_cycle_epoch": last,
            "why": why,
        }
        for r in rows:
            key = r.get("at_epoch")
            if key not in self._ac_power_logged:
                self._ac_power_logged.add(key)
                health_event("power_cycle_did_not_heal", fault_class="A", off_bus=list(chips), cycled_at=r.get("at"))
        if not self._ac_power_paged:
            health_event(
                "power_cycle_ac_power_needed",
                off_bus=list(chips),
                attempts=len(rows),
                last_cycle_epoch=last,
                host_at_risk=False,
            )
            self._ac_power_paged = time.monotonic()
        return info

    def _class_a_ladder_anchor_now(self, now: float) -> Optional[float]:
        """The anchor of the class-A ladder (spec 04 I73): the later of the last cycle or boot the
        cooldown counts from and this hold's start, while a whole tray is off and the cooldown refuses
        its cycle; None otherwise (no cooldown, or its end has come and the cycle is due)."""
        state = self.power_cycle_cooldown_state
        if state is None or not self.whole_tray_off or now >= state["until"]:
            return None
        anchor = _epoch(state.get("last")) or 0.0
        since = self._device_hold_episode_since()
        try:
            return max(anchor, datetime.fromisoformat(since).timestamp() if since else 0.0)
        except ValueError:
            return anchor

    def class_a_ladder_due(
        self, now_epoch: Optional[float] = None, *, hold_bound: bool = False, consume: bool = True
    ) -> bool:
        """Spec 04 I73 with I76: a class-A hold whose power cycle the cooldown refused gets the full ladder in the
        10-min hold bound's forced run (``hold_bound``), once per anchor (the later of the last cycle or boot and the
        hold's start). That run's reset is followed by the full health check (fabric included) and, if it fails, by the
        bound's host rung, which the cooldown releases at its end. The I76 watchdog is the one trigger; this only lets
        its run reach the ladder. False below the bound, past the cooldown (the cycle itself is due) and with no
        cooldown. ``consume=False`` only asks: the caller takes the anchor once its guards (tenant, scope) let the sweep
        run."""
        if not hold_bound:
            return False
        now = time.time() if now_epoch is None else now_epoch
        anchor = self._class_a_ladder_anchor_now(now)
        if anchor is None or self._class_a_ladder_anchor == anchor:
            return False
        if consume:
            self._class_a_ladder_anchor = anchor
        return True

    def power_cycle_miss_state(
        self, ledger: Optional[list[dict]] = None, *, now_epoch: Optional[float] = None
    ) -> Optional[dict]:
        """Spec 04 I72: the retry after the power-cycle requests that never took the host down, or None
        when there is none since this boot (or the last verified release, if later), refuted cycles
        (I88) since the last verified release included. ``missed`` counts them; ``until`` is the last one's pending window plus the backoff for that count. Same keys as
        :meth:`power_cycle_cooldown`, so /health and the watchdog read it the same way."""
        now_epoch = time.time() if now_epoch is None else now_epoch
        ledger = self.read_auto_recovery_ledger() if ledger is None else ledger
        boot_id = self._current_boot_id()
        streak = self._streak_start(now_epoch)
        since = max(self._btime(now_epoch) or 0.0, streak)
        stamps = []
        for rec in ledger or []:
            at = _past_epoch(rec.get("at_epoch"), now_epoch)
            # A refuted cycle (spec 04 I88) restarted the host warm, so it is from an earlier boot; it
            # still counts until a verified release ends the streak.
            after = at is not None and (at > since or (bool(rec.get("cycle_refuted")) and at > streak))
            if after and _power_cycle_missed(rec, boot_id, now_epoch):
                stamps.append(at)
        if not stamps:
            return None
        count, last = len(stamps), max(stamps)
        backoff = POWER_CYCLE_MISS_RETRY_SEC[min(count, len(POWER_CYCLE_MISS_RETRY_SEC)) - 1]
        until = last + host_action_pending_sec() + backoff
        page = (
            "; paging an operator: check the BMC and the power-cycle command"
            if count >= POWER_CYCLE_MISS_PAGE_AFTER
            else ""
        )
        return {
            "until": until,
            "last": last,
            "cause": "missed power-cycle request",
            "interval_sec": backoff,
            "missed": count,
            "why": (
                f"{count} power-cycle request(s) never took the host down (last {_local_time(last)}): "
                f"asking again at {_local_time(until)}, {max(0, int(until - now_epoch)) + 1}s more{page}"
            ),
        }

    def _mark_missed_power_cycles(self, ledger: list[dict], now_epoch: float, *, late_only: bool = False) -> None:
        """Mark each power-cycle row this boot whose pending window ran out ``took_host_down: false`` in ``ledger`` and
        on disk, so a later boot still knows it was no cycle (spec 04 I72). A missed row that brought this boot up after
        all is marked ``took_host_down: true, late: true``, so every later boot counts it as the cycle it was. One event
        per row marked; the page from the second miss on. ``late_only`` writes only the late mark. A ledger that cannot
        be rewritten keeps the rows as they were (logged): on this boot they read the same all the same. Never raises.
        """
        boot_id = self._current_boot_id()
        fresh = (
            []
            if late_only
            else [r for r in ledger if "took_host_down" not in r and _power_cycle_missed(r, boot_id, now_epoch)]
        )
        late = _late_power_cycle(ledger, boot_id, self._btime(now_epoch), now_epoch)
        if not fresh and late is None:
            return
        marks = {(r.get("boot_id"), r.get("at_epoch")): {"took_host_down": False} for r in fresh}
        if late is not None:
            marks[(late.get("boot_id"), late.get("at_epoch"))] = {"took_host_down": True, "late": True}
            late.update(took_host_down=True, late=True)
            health_event(
                "power_cycle_request_late",
                requested_at=late.get("at"),
                bound_sec=int(host_action_pending_sec() + BOOT_ESCALATION_ATTRIBUTION_WINDOW_SEC),
            )
        for r in fresh:
            r["took_host_down"] = False
        try:
            self._rewrite_ledger_marks(marks)
        except OSError as e:
            log.warning(f"auto-recovery ledger not rewritten, power-cycle rows left as they were (spec 04 I72): {e}")
        if fresh:
            self._journal_missed_power_cycles(fresh, ledger, now_epoch)

    def _journal_missed_power_cycles(self, rows: list[dict], ledger: list[dict], now_epoch: float, **extra) -> None:
        """One power_cycle_request_missed event per row (I72)."""
        state = self.power_cycle_miss_state(ledger, now_epoch=now_epoch)
        for r in rows:
            health_event(
                "power_cycle_request_missed",
                requested_at=r.get("at"),
                bound_sec=int(host_action_pending_sec()),
                missed=(state or {}).get("missed"),
                retry_at_epoch=(state or {}).get("until"),
                host_at_risk=True,
                **extra,
            )

    def _page_power_cycle_not_launched(self, label: str, reason: str, why: str) -> None:
        """Spec 04 I88: a power cycle that could not start with the OS brought down first fired nothing; the device
        stays held and the I76 bound retries it. Journal every one, page once per hold episode, naming why."""
        episode = self._device_hold_episode_since() or ""
        health_event("power_cycle_not_launched", reason=reason, why=why[-300:], held_since=episode, host_at_risk=True)
        if self._power_cycle_not_launched_paged == episode:
            return
        self._power_cycle_not_launched_paged = episode

    def power_cycle_not_launched_paged_for(self, episode: str) -> bool:
        """Whether the I88 not-launched page already went out for hold ``episode``: the caller's own
        launch-failure page then stays quiet for it, so the episode gets one page (spec 04 I71)."""
        return self._power_cycle_not_launched_paged == (episode or "")

    def _rewrite_ledger_marks(self, marks: dict) -> None:
        """Merge ``marks`` ((boot_id, at_epoch) -> fields) into the matching power-cycle rows on disk
        that are not yet marked as having taken the host down. Raises OSError."""
        path = health_dir() / AUTO_RECOVERY_LEDGER
        out = []
        for ln in path.read_text(encoding="utf-8").splitlines():
            try:
                rec = json.loads(ln)
            except ValueError:
                out.append(ln)
                continue
            mark = marks.get((rec.get("boot_id"), rec.get("at_epoch"))) if isinstance(rec, dict) else None
            if mark and rec.get("action") == "power-cycle" and rec.get("took_host_down") is not True:
                rec.update(mark)
                ln = json.dumps(rec, default=str)
            out.append(ln)
        tmp = path.with_name(path.name + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            f.write("".join(f"{ln}\n" for ln in out))
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)

    def confirm_power_cycle_on_boot(self, *, now_epoch: Optional[float] = None) -> Optional[str]:
        """Run once at broker startup, before :meth:`mark_late_power_cycle` (spec 04 I88). When this
        boot came up from the broker's last power-cycle request (the last escalation before this boot,
        recorded on an earlier boot, this boot starting within its pending plus attribution window),
        ask the BMC, read-only and bounded, why the system restarted:

        - a cycle cause (a chassis power command, a PEF cycle, a power-up): "confirmed"; it counts as
          before;
        - any other cause, or "unknown" from a BMC that has reported a real cause before (a stamp
          beside the ledger): "refuted". The hook's command failed and the host rebooted warm, so the
          row is marked missed (I72: no I65 anchor or doubling, no I73 streak, its retry and page) with
          ``cycle_refuted``;
        - no answer, or "unknown" from a BMC never seen to report one: "confirmed" when the BMC's SEL
          holds a power-off between the request and this boot, else "unconfirmed", journalled; it
          counts as a cycle, the boot-loop-safe side (one I65 cooldown).

        Each row is checked once (``cycle_checked``). Returns the verdict, or None when nothing was
        checked. Never raises."""
        now_epoch = time.time() if now_epoch is None else now_epoch
        try:
            return self._confirm_power_cycle_on_boot(now_epoch)
        except Exception as e:  # noqa: BLE001 - startup must go on; the row then counts as a cycle
            log.warning(f"power-cycle confirmation skipped at startup (spec 04 I88): {e!r}")
            return None

    def _confirm_power_cycle_on_boot(self, now_epoch: float) -> Optional[str]:
        from tt_device_mcp.health.recovery import offbus_power_cycle
        from tt_device_mcp.health.recovery.stages import power_cycle as power_cycle_stage

        ledger = self.read_auto_recovery_ledger()
        boot_id = self._current_boot_id()
        btime = self._btime(now_epoch)
        if not ledger or not boot_id or btime is None:
            return None
        last: Optional[tuple[float, dict]] = None
        for rec in ledger:
            at = _past_epoch(rec.get("at_epoch"), now_epoch)
            if rec.get("action") in AUTO_RECOVERY_RANK and at is not None and at <= btime:
                if last is None or at >= last[0]:
                    last = (at, rec)
        if last is None:
            return None
        at, rec = last
        if rec.get("action") != "power-cycle" or "took_host_down" in rec or rec.get("cycle_checked"):
            return None
        if not rec.get("boot_id") or rec.get("boot_id") == boot_id:
            return None
        if btime - at > host_action_pending_sec() + BOOT_ESCALATION_ATTRIBUTION_WINDOW_SEC:
            return None
        argv = offbus_power_cycle.power_cycle_argv() or list(power_cycle_stage.DEFAULT_POWER_CYCLE_ARGV)
        cause, cause_why = power_cycle_stage.read_restart_cause_why(argv)
        stamp = health_dir() / POWER_CYCLE_CAUSE_CAPABLE_FILE
        capable = stamp.exists()
        # An unmapped (reserved) code says nothing about how the host restarted: it neither proves the
        # BMC reports real causes nor refutes the cycle.
        mapped = cause is not None and power_cycle_stage.restart_cause_is_mapped(cause)
        if mapped and cause != "unknown" and not capable:
            with contextlib.suppress(OSError):
                stamp.write_text(json.dumps({"at_epoch": now_epoch, "cause": cause}) + "\n", encoding="utf-8")
            capable = True
        if mapped and power_cycle_stage.restart_cause_is_cycle(cause):
            verdict = "confirmed"
        elif mapped and (cause != "unknown" or capable):
            verdict = "refuted"
        else:
            verdict = "unconfirmed"
        # A BMC that cannot tell the cause (some answer the query "Unspecified error") may still have
        # logged the power-off in its SEL: one between the request and this boot confirms the cycle.
        # The SEL only confirms; a missing record leaves the row unconfirmed, never refuted.
        sel_off = None
        if verdict == "unconfirmed":
            sel_off = power_cycle_stage.read_sel_power_off(argv, at, btime)
            if sel_off is not None:
                verdict = "confirmed"
        # This boot came up from the request (checked above), so the host rebooted whatever the verdict;
        # whether the power went off and on is the BMC's answer, None when it cannot tell.
        power_cycled = {"confirmed": True, "refuted": False}.get(verdict)
        mark: dict = {
            "cycle_checked": verdict,
            "restart_cause": cause,
            "host_rebooted": True,
            "power_cycled": power_cycled,
        }
        if cause is None:
            mark["restart_cause_unavailable"] = cause_why
        if sel_off is not None:
            mark["sel_power_off"] = _local_time(sel_off)
        if verdict == "refuted":
            mark.update(took_host_down=False, cycle_refuted=cause)
        mark.update(self._os_first_shutdown_marks(argv, verdict, sel_off, at, btime))
        # Spec 04 I113: the record written before the reboot, read back and put on the confirmation.
        kept = power_cycle_reason.record_for_boot(at - 1, btime)
        if kept is not None:
            power_cycle_reason.mark_outcome(verdict, kept["requested_epoch"])
        rec.update(mark)
        try:
            self._rewrite_ledger_marks({(rec.get("boot_id"), rec.get("at_epoch")): mark})
        except OSError as e:
            log.warning(f"auto-recovery ledger not rewritten, power-cycle check kept in memory (spec 04 I88): {e}")
        requested = rec.get("at")
        if verdict == "confirmed":
            extra = {"sel_power_off": mark["sel_power_off"]} if sel_off is not None else {}
            for k in ("shutdown_sec", "shutdown_bound_sec"):
                if mark.get(k) is not None:
                    extra[k] = mark[k]
            if cause is None:
                extra["restart_cause_unavailable"] = cause_why
            health_event(
                "power_cycle_confirmed",
                requested_at=requested,
                restart_cause=cause,
                **extra,
                **self._reason_fields(kept, rec),
            )
        elif verdict == "unconfirmed":
            log.warning(
                f"power cycle requested at {requested} not confirmed by the BMC (restart cause "
                f"{cause or 'unreadable: ' + cause_why}): counted as a cycle (spec 04 I88)"
            )
            extra = {"restart_cause_unavailable": cause_why} if cause is None else {}
            health_event(
                "power_cycle_unconfirmed",
                requested_at=requested,
                restart_cause=cause,
                **extra,
                **self._reason_fields(kept, rec),
            )
        else:
            retry = self.power_cycle_miss_state(ledger, now_epoch=now_epoch)
            retry_at = _local_time(retry["until"]) if retry else "the next escalation"
            log.warning(
                f"power cycle requested at {requested} did not happen: the BMC reports restart cause "
                f"{cause!r}, so the host rebooted warm; marked missed (spec 04 I72, I88). If the startup "
                f"check, fabric included, passes, the warm reboot healed it and no cycle follows; if the "
                f"device is held, the cycle is asked again from {retry_at}"
            )
            self._journal_missed_power_cycles([rec], ledger, now_epoch, refuted=cause)
        return verdict

    @staticmethod
    def _reason_fields(kept: Optional[dict], rec: dict) -> dict:
        """What the cycle's confirmation says about why it was requested (spec 04 I113): the record read back from
        the file written before the reboot, else the ledger row's one-line reason."""
        if kept is not None:
            return {"reason": kept.get("reason"), "power_cycle_reason": kept}
        return {"reason": rec.get("reason")} if rec.get("reason") else {}

    def _os_first_shutdown_marks(
        self, argv: list, verdict: str, sel_off: Optional[float], at: float, btime: float
    ) -> dict:
        """How long the OS-first shutdown took (spec 04 I99): from the reboot request the previous boot
        kept to the BMC's SEL power-off, beside the fallback bound it had. Empty when that request was
        not this row's (no marker, or one from outside the row's window); ``shutdown_sec`` None with the
        reason when the power-off cannot be read. The marker is consumed either way."""
        from tt_device_mcp.health.recovery.stages import power_cycle as power_cycle_stage

        marker = power_cycle_stage.take_os_first_marker()
        if marker is None:
            return {}
        requested = float(marker["requested_epoch"])
        if not at - 1 <= requested <= btime:
            return {}
        bound = marker.get("bound_sec")
        out: dict = {"reboot_requested_at": _local_time(requested), "shutdown_bound_sec": bound}
        if marker.get("unit_timeout_sec") is not None:
            out["host_unit_timeout_sec"] = marker["unit_timeout_sec"]
        if verdict != "confirmed":
            out.update(shutdown_sec=None, shutdown_sec_unavailable=f"power cycle {verdict}")
            return out
        off = sel_off if sel_off is not None and sel_off >= requested else None
        if off is None:
            off = power_cycle_stage.read_sel_power_off(argv, requested, btime)
        if off is None:
            out.update(shutdown_sec=None, shutdown_sec_unavailable="no SEL power-off after the reboot request")
            return out
        took = round(max(0.0, off - requested), 1)
        out["shutdown_sec"] = took
        if isinstance(bound, (int, float)):
            out["shutdown_within_bound"] = took < bound
            if took >= bound - SHUTDOWN_BOUND_WARN_HEADROOM_SEC:
                log.warning(
                    f"power cycle: the OS shutdown took {took:.0f} s of its {bound} s fallback bound; the "
                    f"power may have gone off before the filesystems were read-only (spec 04 I99)"
                )
        return out

    def mark_late_power_cycle(self, *, now_epoch: Optional[float] = None) -> None:
        """Run once at broker startup: if a power-cycle request marked missed brought this boot up after all, write its
        late mark now (spec 04 I72). Otherwise only this boot's power-cycle gate or a window running out writes it, and
        a boot that escalates by reboot, or not at all, leaves the row missed, so later boots drop that cycle from the
        I65 doubling and the backstop. Idempotent: a row already marked is no longer found. An unreadable ledger is left
        as it is and logged. Never raises."""
        now_epoch = time.time() if now_epoch is None else now_epoch
        ledger = self.read_auto_recovery_ledger()
        if ledger is None:
            log.warning("auto-recovery ledger unreadable at startup: no late power-cycle mark written (spec 04 I72)")
            return
        if ledger:
            self._mark_missed_power_cycles(ledger, now_epoch, late_only=True)

    def note_missed_power_cycles(self, *, now_epoch: Optional[float] = None) -> None:
        """Called when a power-cycle request's pending window runs out with the host still up: mark it
        missed and put its retry deadline on /health and the hold watchdog (spec 04 I72). Never raises."""
        now_epoch = time.time() if now_epoch is None else now_epoch
        ledger = self.read_auto_recovery_ledger()
        if not ledger:
            return
        self._mark_missed_power_cycles(ledger, now_epoch)
        state = self.power_cycle_miss_state(ledger, now_epoch=now_epoch)
        if state is not None:
            # A retry due now (the first miss) is still a deadline: the watchdog asks at once.
            self._deny_power_cycle(state, cooldown=False)

    def power_cycle_interval(self, ledger: Optional[list[dict]] = None, *, now_epoch: Optional[float] = None) -> int:
        """The power-cycle cooldown's length now: :func:`power_cycle_interval_sec` of the broker power
        cycles recorded since the last verified release (spec 04 I65). A record stamped later than now
        is not counted, so it cannot outlive a verified release."""
        now_epoch = time.time() if now_epoch is None else now_epoch
        ledger = self.read_auto_recovery_ledger() if ledger is None else ledger
        healed = self._streak_start(now_epoch)
        failed = 0
        for rec in self._cycles_that_ran(ledger or [], now_epoch):
            # An unreadable stamp counts: the longer (still capped) cooldown is the safe side.
            if rec.get("action") == "power-cycle" and _epoch_after(rec.get("at_epoch"), healed, now_epoch):
                failed += 1
        return power_cycle_interval_sec(failed)

    def power_cycle_cooldown(
        self,
        *,
        now_epoch: Optional[float] = None,
        ledger: Optional[list[dict]] = None,
        requests: Optional[list[dict]] = None,
    ) -> Optional[dict]:
        """The power-cycle cooldown in force now, or None when a cycle may fire at once (spec 04 I65).

        Counted from the latest of: the broker's own last reboot or power cycle (its ledger); this host's current boot,
        whatever caused it; and the last record of the external cycler's history file when one is named and readable. A
        stamp later than now (a clock that disagrees) anchors nothing, and neither does a non-finite or unreadable one;
        each source's anchor is its latest valid past record. A boot the broker's refuted power cycle brought up (spec
        04 I88: the host rebooted warm, a missed attempt under I72) anchors nothing; it is found in ``requests``, the
        unfiltered ledger (default ``ledger``). Returns ``until``/``last`` (epochs), ``cause``, ``interval_sec`` and
        ``why``, the line the journal and /health carry."""
        now_epoch = time.time() if now_epoch is None else now_epoch
        ledger = self.read_auto_recovery_ledger() if ledger is None else ledger
        requests = ledger if requests is None else requests
        # A cycle or boot a verified-healthy release (a gate pass whose fabric check ran and passed)
        # followed recovered the box: a new fault after it is a new episode, not a boot loop, so it
        # anchors nothing (spec 04 I9). The backstop still counts every broker cycle.
        verified = self.last_verified_release()
        verified_at = _past_epoch((verified or {}).get("at_epoch"), now_epoch)
        boot_id = self._current_boot_id()
        verified_this_boot = verified_at is not None and bool(boot_id) and (verified or {}).get("boot_id") == boot_id
        anchors: list[tuple[float, str]] = []
        broker_last: Optional[tuple[float, str]] = None
        for rec in self._cycles_that_ran(ledger or [], now_epoch):
            if rec.get("action") not in AUTO_RECOVERY_RANK:
                continue
            at = _past_epoch(rec.get("at_epoch"), now_epoch)
            if at is None or _later_boot_verified(rec.get("boot_id"), at, verified, now_epoch):
                continue
            if broker_last is None or at > broker_last[0]:
                broker_last = (at, str(rec.get("action")))
        if broker_last is not None:
            anchors.append((broker_last[0], f"broker {broker_last[1]}"))
        btime = _past_epoch(self._boot_btime_id() or None, now_epoch)
        refuted_boot = _refuted_power_cycle(requests or [], boot_id, btime, now_epoch) is not None
        if btime is not None and not (verified_this_boot and verified_at > btime) and not refuted_boot:
            by_broker = (
                broker_last is not None and 0 <= btime - broker_last[0] <= BOOT_ESCALATION_ATTRIBUTION_WINDOW_SEC
            )
            anchors.append((btime, f"host boot after the broker {broker_last[1]}" if by_broker else "host boot"))
        external = _last_external_power_cycle(now_epoch)
        if external is not None and not (verified_at is not None and verified_at > external[0]):
            anchors.append(external)
        if not anchors:
            return None
        last, cause = max(anchors, key=lambda a: a[0])
        interval = self.power_cycle_interval(ledger, now_epoch=now_epoch)
        until = last + interval
        fixed = self._episode_power_cycle_deadline(ledger, now_epoch)
        settle = ""
        if fixed is not None:
            # A cycle or boot since the deadline was fixed moves it no later than its own start plus
            # the settle: it never re-arms the interval (a warm or external reboot heals no class A/B1).
            since = [a for a, _ in anchors if a > fixed["set_at"]]
            floor = max(since) + POWER_CYCLE_POST_BOOT_SETTLE_SEC if since else 0.0
            if max(fixed["until"], floor) < until:
                until = max(fixed["until"], floor)
                last, cause, interval = fixed["last"], fixed["cause"], fixed["interval_sec"]
                if floor > fixed["until"]:
                    settle = f", then a boot at {_local_time(max(since))} + {POWER_CYCLE_POST_BOOT_SETTLE_SEC}s settle"
        if now_epoch >= until:
            return None
        state = {
            "until": until,
            "last": last,
            "cause": cause,
            "interval_sec": interval,
            "why": (
                f"power cycle in cooldown until {_local_time(until)}, {int(until - now_epoch) + 1}s more "
                f"(last cycle/boot {_local_time(last)}, {cause}; {interval}s cooldown"
                + (f"; fixed for this hold at {_local_time(fixed['set_at'])}{settle}" if fixed is not None else "")
                + ") — this is the boot-loop guard"
            ),
        }
        if fixed is not None:
            state["fixed_at"] = fixed["set_at"]
        return state

    def _episode_power_cycle_deadline(self, ledger: Optional[list[dict]], now_epoch: float) -> Optional[dict]:
        """The power-cycle deadline this hold episode's first cooldown denial fixed (spec 04 I65: ``until``, ``set_at``,
        ``last``, ``cause``, ``interval_sec``), or None when none stands: no file or an unreadable one, fixed later than
        now, spent by a broker power cycle recorded since (one with an unreadable stamp counts only when the ledger
        holds more such rows than when the deadline was fixed), ended by a verified release since, or more than the
        backoff cap past its own deadline (an episode that ended unrecorded; the plain cooldown applies)."""
        try:
            rec = json.loads((health_dir() / POWER_CYCLE_DEADLINE_FILE).read_text())
            out = {
                "until": float(rec["until"]),
                "set_at": float(rec["set_at"]),
                "last": float(rec["last"]),
                "cause": str(rec["cause"]),
                "interval_sec": int(rec["interval_sec"]),
            }
        except (OSError, ValueError, TypeError, KeyError, AttributeError, OverflowError):
            return None
        if not all(math.isfinite(out[k]) for k in ("until", "set_at", "last")) or out["set_at"] > now_epoch:
            return None
        if now_epoch > out["until"] + POWER_CYCLE_BACKOFF_CAP_SEC:
            return None
        verified_at = _past_epoch((self.last_verified_release() or {}).get("at_epoch"), now_epoch)
        if verified_at is not None and verified_at >= out["set_at"]:
            return None
        unstamped = 0
        for r in ledger or []:
            if r.get("action") == "power-cycle":
                at = _epoch(r.get("at_epoch"))
                if at is None:
                    unstamped += 1
                elif out["set_at"] <= at <= now_epoch:
                    return None
        try:
            if unstamped > int(rec["unstamped_cycles"]):
                return None
        except (KeyError, ValueError, TypeError):
            if unstamped:  # a record from before the count was kept: any unreadable stamp spends it
                return None
        return out

    def _fix_episode_power_cycle_deadline(
        self, state: dict, now_epoch: float, ledger: Optional[list[dict]] = None
    ) -> None:
        """Keep the first cooldown denial's deadline for the rest of the hold episode (spec 04 I65), atomically, with
        the count of power-cycle rows whose stamp cannot be read then. A deadline already fixed stays as it is, and so
        does one fixed later than now (the clock went back): rewriting it would re-arm the interval. Never raises: a
        lost record only leaves the plain cooldown, counted from the latest cycle or boot."""
        if "fixed_at" in state:
            return
        path = health_dir() / POWER_CYCLE_DEADLINE_FILE
        with contextlib.suppress(OSError, ValueError, TypeError, KeyError, AttributeError):
            fixed_at = float(json.loads(path.read_text())["set_at"])
            if math.isfinite(fixed_at) and fixed_at > now_epoch:
                return
        rec = {k: state[k] for k in ("until", "last", "cause", "interval_sec")}
        unstamped = sum(
            1 for r in ledger or [] if r.get("action") == "power-cycle" and _epoch(r.get("at_epoch")) is None
        )
        rec.update(set_at=now_epoch, deadline=_local_time(state["until"]), unstamped_cycles=unstamped)
        tmp = path.with_name(path.name + ".tmp")
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp.write_text(json.dumps(rec))
            os.replace(tmp, path)
        except OSError:
            pass

    def _streak_start(self, now_epoch: float) -> float:
        """When the power-cycle backoff streak last ended: the later of the heal file and the last
        verified release (spec 04 I65). A cycle a later verified release followed healed the box, heal
        file or not (one written before the heal file existed has none). 0.0 when neither is known."""
        verified = _past_epoch((self.last_verified_release() or {}).get("at_epoch"), now_epoch)
        return max(self._power_cycle_healed_at(now_epoch), verified or 0.0)

    def _power_cycle_healed_at(self, now_epoch: float) -> float:
        """When the last verified release ended the streak; 0.0 (no heal: every cycle counts, the
        longer capped cooldown) when unknown, unreadable or later than now."""
        try:
            at = json.loads((health_dir() / POWER_CYCLE_HEALED_FILE).read_text()).get("at_epoch", 0)
        except (OSError, ValueError, TypeError, AttributeError):
            return 0.0
        return _past_epoch(at, now_epoch) or 0.0

    def hardware_fault_cycles(self, now_epoch: Optional[float] = None) -> list[dict]:
        """The broker power cycles that ran in the current streak, oldest first (spec 04 I122): after the last
        verified release (the I65 streak) and after the last operator clear or repair, missed requests left out."""
        now_epoch = time.time() if now_epoch is None else now_epoch
        start = max(self._streak_start(now_epoch), hardware_fault.cleared_at(health_dir() / hardware_fault.RECORD_FILE))
        return [
            r
            for r in self._cycles_that_ran(self.read_auto_recovery_ledger() or [], now_epoch)
            if r.get("action") == "power-cycle" and _epoch_after(r.get("at_epoch"), start, now_epoch)
        ]

    def hardware_fault_candidate(self, now_epoch: Optional[float] = None) -> Optional[str]:
        """The signature a hardware-fault record could open for, else None: the streak ends in at least
        ``HARDWARE_FAULT_CYCLES`` cycles with one signature, and the host has booted since the last of them (a read
        taken before that boot says nothing about whether the cycle healed). Reads the ledger only."""
        cycles = self.hardware_fault_cycles(now_epoch)
        sig, n = hardware_fault.trailing_run([c.get("fault_signature") for c in cycles])
        boot = self._current_boot_id()
        if sig is None or n < hardware_fault.HARDWARE_FAULT_CYCLES or not boot or cycles[-1].get("boot_id") == boot:
            return None
        return sig

    def note_mesh_verified(self, *, now_epoch: Optional[float] = None) -> None:
        """A verified release (a passing full health check, fabric included) ends any power-cycle
        backoff streak (spec 04 I65) and any cooldown retry waiting. Writes only when a broker power
        cycle is recorded after the last heal. Never raises."""
        self.power_cycle_retry = None
        self.power_cycle_cooldown_state = None
        hardware_fault.remove(health_dir() / hardware_fault.RECORD_FILE)  # spec 04 I122: a passing full check closes it
        with contextlib.suppress(OSError):
            (health_dir() / POWER_CYCLE_DEADLINE_FILE).unlink(missing_ok=True)  # the hold episode is over
        self.whole_tray_off = None
        self._ac_power_paged = 0.0
        self._ac_power_logged = set()
        self._ac_power_info = None
        self._class_a_ladder_anchor = None
        now_epoch = time.time() if now_epoch is None else now_epoch
        ledger = self.read_auto_recovery_ledger() or []
        healed = self._power_cycle_healed_at(now_epoch)
        if not any(
            r.get("action") == "power-cycle" and _epoch_after(r.get("at_epoch"), healed, now_epoch) for r in ledger
        ):
            return
        # Spec 04 I72/I88: a missed or refuted request this release follows needs no further cycle: the
        # device healed without one (a warm reboot in its place, or a later rung). Said once, here.
        missed = [
            r
            for r in ledger
            if r.get("action") == "power-cycle"
            and r.get("took_host_down") is False
            and _epoch_after(r.get("at_epoch"), healed, now_epoch)
        ]
        if missed:
            warm = [r for r in missed if r.get("cycle_refuted")]
            how = "a warm reboot in its place" if warm else "a later rung"
            log.info(
                f"{len(missed)} missed power-cycle request(s) (last {missed[-1].get('at')}) need no retry: the "
                f"full check, fabric included, passed after {how} (spec 04 I72)"
            )
            health_event(
                "power_cycle_miss_healed",
                requested_at=missed[-1].get("at"),
                missed=len(missed),
                warm_reboot=bool(warm),
            )
        try:
            path = health_dir() / POWER_CYCLE_HEALED_FILE
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps({"at_epoch": now_epoch, "at": _local_time(now_epoch)}))
        except OSError:
            pass

    def _deny_power_cycle(self, state: dict, *, cooldown: bool = True) -> tuple[bool, str]:
        """Refuse the power cycle for a stated, bounded wait (spec 04 I65): ``state`` (``until``,
        ``last``, ``cause``, ``interval_sec``, ``why``) is what /health shows, and the hold watchdog
        asks again at ``until`` in this hold episode. ``cooldown`` is False for a wait that follows no
        cycle that ran (a missed request's backoff, the backstop, the per-boot cap)."""
        ac = self._ac_power_info
        if ac is not None:
            # Spec 04 I73: the wait is still the cooldown's; /health also says AC removal may be needed.
            state = {**state, "ac_power_needed": {k: v for k, v in ac.items() if k != "why"}}
            state["why"] = f"{ac['why']}. {state['why']}"
        self.power_cycle_cooldown_state = state
        self.power_cycle_retry = (state["until"], self._device_hold_episode_since() or "")
        self.power_cycle_retry_cooldown = cooldown
        return False, state["why"]

    def power_cycle_retry_due(self, now_epoch: Optional[float] = None) -> bool:
        """True once a power cycle the cooldown (or the cap or backstop) refused may be asked again, in the hold episode
        that was refused. The watchdog then forces one ladder pass; the governor still decides."""
        now_epoch = time.time() if now_epoch is None else now_epoch
        self._arm_missed_power_cycle_retry(now_epoch)
        retry = self.power_cycle_retry
        if retry is None:
            return False
        until, episode = retry
        if not episode or episode != (self._device_hold_episode_since() or ""):
            return False
        return now_epoch >= until

    def _arm_missed_power_cycle_retry(self, now_epoch: float) -> None:
        """Spec 04 I72/I88: a missed or refuted power-cycle request no verified release followed is asked again in the
        hold episode open when its retry is due, not only in the one it was missed in. A warm reboot in place of the
        cycle starts a broker with no retry in memory, and the hold its startup check opens is a new episode: without
        this the cycle waited for the next ceiling window. Looked up once per hold episode; the forced pass goes to the
        governor, which still decides. A warm reboot whose full check, fabric included, passed released the device: that
        verified release ends the streak, so nothing is armed and no cycle follows. Never raises."""
        episode = self._device_hold_episode_since() or ""
        if not episode or episode == self._missed_retry_episode:
            return
        retry = self.power_cycle_retry
        if retry is not None and retry[1] == episode:
            return
        self._missed_retry_episode = episode
        try:
            state = self.power_cycle_miss_state(now_epoch=now_epoch)
        except Exception as e:  # noqa: BLE001 - the 10-min bound still escalates the hold
            log.warning(f"missed power-cycle retry not armed (spec 04 I72): {e!r}")
            return
        if state is None:
            return
        self.power_cycle_retry = (state["until"], episode)
        self.power_cycle_retry_cooldown = False
        log.warning(f"device held with a missed power cycle outstanding (spec 04 I72): {state['why']}")

    def clear_power_cycle_retry(self) -> None:
        self.power_cycle_retry = None

    def record_auto_recovery(
        self, action: str, reason: str, *, now_epoch: Optional[float] = None, signature: Optional[str] = None
    ) -> bool:
        """Append one escalation to the durable ledger and fsync it BEFORE the action fires.

        Returns True ONLY if the record reached disk. The caller MUST NOT fire the action on False:
        this record IS the rate limiter, and a reboot the ledger did not capture is one the next
        boot cannot see was already tried — a loop. So an unwritable ledger (full disk, read-only
        rootfs) must abort the reboot, not silently proceed. Never raises."""
        rec = {
            "action": action,
            "reason": reason,
            "boot_id": self._current_boot_id(),
            "at_epoch": time.time() if now_epoch is None else now_epoch,
            "at": datetime.now().isoformat(),
        }
        if action == "power-cycle" and self.whole_tray_off:
            rec["off_bus"] = list(self.whole_tray_off)  # spec 04 I73: which tray this cycle was for
        if action == "power-cycle" and signature:
            rec["fault_signature"] = signature  # spec 04 I122: the fault this cycle was requested for
        path = health_dir() / AUTO_RECOVERY_LEDGER
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            with open(path, "a", encoding="utf-8") as f:
                f.write(json.dumps(rec, default=str) + "\n")
                f.flush()
                os.fsync(f.fileno())
            return True
        except OSError:
            return False

    def retract_last_auto_recovery(self, action: str) -> None:
        """Remove the most recent ledger entry for ``action`` on THIS boot. Used ONLY when the fire it
        rate-limited failed to launch — the record would otherwise count a recovery that never happened
        and block the retry a still-wedged box needs (a power cycle whose ipmitool is missing/errored is
        the case that burned us: recorded, never fired, per-boot cap then spent). Safe: the gate is
        serialized so the entry we just wrote is the last one; if it cannot be rewritten the record
        stands (the conservative side — a spurious block, never a reboot loop). Never raises."""
        path = health_dir() / AUTO_RECOVERY_LEDGER
        boot = self._current_boot_id()
        try:
            lines = path.read_text(encoding="utf-8").splitlines()
        except OSError:
            return
        for i in range(len(lines) - 1, -1, -1):
            try:
                rec = json.loads(lines[i])
            except ValueError:
                continue
            if rec.get("action") == action and rec.get("boot_id") == boot:
                del lines[i]
                try:
                    path.write_text("".join(f"{ln}\n" for ln in lines), encoding="utf-8")
                except OSError:
                    pass
                return

    def power_cycle_gates(self, now_epoch: Optional[float] = None) -> list[tuple[float, str]]:
        """The governor's known waits a power cycle must clear before it may fire, as ``(until, name)``
        each still ahead of ``now_epoch``: the backstop's end and the boot / post-power-cycle cooldown's
        (spec 04 I65), the same reads ``auto_recovery_allowed`` makes. For /health's next-rung time
        (spec 04 I75) only: read-only, it marks, journals and pages nothing, and the governor still
        decides at the rung. Empty when the ledger cannot be read or a read fails."""
        now = time.time() if now_epoch is None else now_epoch
        try:
            requests = self.read_auto_recovery_ledger()
            if requests is None:
                return []
            ran = self._cycles_that_ran(requests, now)
            gates = []
            backstop = _power_cycle_backstop_until(ran + [r for r in requests if r.get("cycle_refuted")], now)
            if backstop is not None:
                gates.append((backstop, "power-cycle backstop"))
            cooldown = self.power_cycle_cooldown(now_epoch=now, ledger=ran, requests=requests)
            if cooldown is not None:
                gates.append((float(cooldown["until"]), f"power-cycle cooldown ({cooldown.get('cause')})"))
        except Exception:  # noqa: BLE001 - a read-only report must never raise
            return []
        return gates

    def _power_cycle_backstop(self, ledger: list[dict], now_epoch: float) -> Optional[dict]:
        """The refusal when POWER_CYCLE_BACKSTOP_MAX power cycles already ran inside the backstop window, verified or
        not (a refuted one, I88, restarted the host warm and counts too); None otherwise. Journals once per cap reached:
        a tray that keeps dropping after cycles is a hardware fault for its owners. The hold is bounded all the same
        (spec 04 I65, I117): ``until`` is when the oldest counted cycle leaves the window or one cooldown interval after
        the newest cycle, whichever is sooner, and the cycle is asked again then.
        A missing, non-finite or future stamp counts as nothing here (the interval loop fails closed on an unreadable
        one), so no corrupt record can hold the cycle for good."""
        until = _power_cycle_backstop_until(ledger, now_epoch)
        if until is None:
            return None
        stamps = _power_cycle_backstop_stamps(ledger, now_epoch)
        why = (
            f"{len(stamps)} power cycles, verified or not, in the last {POWER_CYCLE_BACKSTOP_WINDOW_SEC}s "
            f"(backstop {POWER_CYCLE_BACKSTOP_MAX}): paging an operator and holding the cycle until "
            f"{_local_time(until)} (epoch {int(until)}), {int(until - now_epoch) + 1}s more, one cooldown "
            f"interval after the last cycle at most"
        )
        newest = stamps[-1]
        if newest != self._power_cycle_backstop_logged:
            self._power_cycle_backstop_logged = newest
            health_event(
                "power_cycle_backstop", count=len(stamps), reason=why, allowed_at_epoch=until, host_at_risk=True
            )
        return {
            "until": until,
            "last": newest,
            "cause": "power-cycle backstop",
            "interval_sec": int(until - newest),
            "why": why,
        }

    def last_verified_release(self) -> Optional[dict]:
        """The last verified-healthy release (``boot_id``, ``at_epoch``), or None when none was
        recorded or it cannot be read — read as "never verified", so the guard keeps every cycle."""
        try:
            rec = json.loads((health_dir() / AUTO_RECOVERY_VERIFIED).read_text())
        except (OSError, ValueError):
            return None
        return rec if isinstance(rec, dict) else None

    def power_cycle_healed(self, rec: dict) -> bool:
        """Whether power cycle ``rec`` (``boot_id``, ``at_epoch``) was followed, on a later boot, by
        the verified-healthy release on record: it healed the box, so a fault after it is a new
        episode (spec 04 I9). No stamp, no boot id or an unreadable field reads False."""
        verified = self.last_verified_release()
        return bool(verified) and _verified_since({**rec, "action": "power-cycle"}, verified, time.time())

    def record_verified_release(self, via: str, *, now_epoch: Optional[float] = None) -> None:
        """Stamp a verified-healthy release (a gate pass whose fabric check ran and passed) on this
        boot. Written atomically; never raises. A lost stamp only keeps the boot-loop guard on. The
        first stamp of a boot is the one that counts (every cycle it clears was recorded under an
        earlier boot), so later passes on the same boot write nothing."""
        boot_id = self._current_boot_id()
        if not boot_id or (self.last_verified_release() or {}).get("boot_id") == boot_id:
            return
        rec = {
            "boot_id": boot_id,
            "at_epoch": time.time() if now_epoch is None else now_epoch,
            "via": via,
        }
        path = health_dir() / AUTO_RECOVERY_VERIFIED
        tmp = path.with_name(path.name + ".tmp")
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp.write_text(json.dumps(rec, default=str))
            os.replace(tmp, path)
        except OSError:
            pass

    def _listing_action_log(self, write_action_log):
        """``write_action_log`` that also lists the command in :attr:`rung_history` (spec 04 I113). Never raises."""

        def logged(owner, command, runtime_sec, status, exit_code, *args, **kwargs):
            try:
                ended = status if exit_code in (None, 0) else f"{status} rc {exit_code}"
                self.rung_history.append(power_cycle_reason.rung_row(time.time(), command, ended))
            except Exception:  # noqa: BLE001 - a list for a log record; never stops the action log
                pass
            return write_action_log(owner, command, runtime_sec, status, exit_code, *args, **kwargs)

        return logged

    def rungs_since(self, hold_since: str) -> list:
        """The rungs this hold ran (spec 04 I113): the listed commands from the hold's start; all kept ones when the
        start is unknown."""
        rows = list(self.rung_history)
        try:
            floor = datetime.fromisoformat(hold_since).astimezone().timestamp() if hold_since else None
        except ValueError:
            floor = None
        return [r for r in rows if floor is None or r["epoch"] >= floor]

    async def _fire_recovery_escalation(
        self, action: str, *, row_owner: str, label: str, detail: str, fire, log, reason: PowerCycleReason
    ) -> bool:
        """Shared body of the host-level recovery rung (the BMC power cycle, the only host rung, spec 04 I71). Records
        the escalation durably — the rate limiter — and leaves a visible jobs-list row BEFORE the action takes the box
        down, so both survive it; G6b back-fills the boot when the broker restarts. If the record cannot be persisted
        the action is ABORTED: an unrecorded escalation is one the next boot repeats — a loop. ``fire`` is the isolated
        one-liner that acts, replaced wholesale in tests so no test path can take the box running the suite down.

        Reports the ``stages_fired_total`` metric under the Stage name matching ``action`` ("power-cycle" ->
        "power_cycle" — see ``health.recovery.stages.power_cycle``): "blocked" when the ledger write itself fails
        (nothing fired), "failed" when ``fire`` raised (attempted, did not launch), "ok" when it returned normally (the
        action was issued — a SUCCESSFUL power cycle takes the box down from inside ``fire`` and never reaches here at
        all).

        Returns False when the action certainly did not launch (the record could not be written, or ``fire`` raised
        anything but a timeout): the caller keeps the hold, pages once per episode and asks again on the next pass (spec
        04 I71). True when it was issued or timed out and may still act."""
        reason = PowerCycleReason.require(reason)  # spec 04 I113: no host power cycle without its record
        ev = action.replace("-", "_")
        stage = _ACTION_TO_STAGE[action]
        if action == "power-cycle" and self.power_cycle_journal is not None:
            try:
                await self.power_cycle_journal(reason)
            except Exception as exc:  # noqa: BLE001 - logging only; never holds the cycle
                log(f"{label.upper()}: foreign holder journal failed ({exc!r}); going ahead")
        # The dump comes before the cycle is recorded or announced: while it runs nothing claims a cycle is pending.
        await self.cpld_dump_before_recovery(ev, log)
        signature = None
        if action == "power-cycle" and self.fault_signature is not None:
            try:
                signature = await self.fault_signature()
            except Exception as exc:  # noqa: BLE001 - an unsigned record only never counts toward the rule
                log(f"{label.upper()}: fault signature unread ({exc!r}); the record goes unsigned")
        if not self.record_auto_recovery(action, reason, signature=signature):
            log(
                f"{label.upper()} ABORTED: could not persist the escalation record; refusing to act "
                f"without the rate-limit entry that stops it looping"
            )
            health_event(f"auto_{ev}_aborted", reason=reason, why="ledger write failed")
            metrics.stage_fired(stage, "blocked")
            return False
        # From here the host is going down: no device reset may start under it.
        self.host_action_requested = (action, time.monotonic())
        # The cycle takes every chip off the bus under whatever still polls it: stop the host's device readers first
        # (verified, bounded; one that will not stop is named and the cycle still goes). Restarted only if the cycle
        # certainly did not launch; otherwise owed to the next close to HEALTHY.
        quiesced: list = []
        if action == "power-cycle":
            try:
                quiesced = await self._set_device_pollers(False, log) or []
            except Exception as exc:  # noqa: BLE001 - best-effort: never holds the cycle
                log(f"{label.upper()}: could not stop the device pollers ({exc!r}); going ahead")
        # Our own cycle is not a host hang: the next boot must not latch an off-bus intent (I25).
        from tt_device_mcp.health.recovery import pcie_guard  # the package imports this module

        pcie_guard.close_offbus_reset_before_host_action(action, log)
        self._write_action_log(row_owner, f"{label} — {reason}", 0.0, action, None)
        health_event(f"auto_{ev}_request", reason=str(reason), power_cycle_reason=reason.as_dict())
        log(f"{label.upper()}: {detail} ({reason}); opted in + within limits — requesting it now")
        try:
            await asyncio.to_thread(fire)
        except Exception as exc:  # noqa: BLE001 - a fire that did not launch must not leave a poisoned limiter
            # A SUCCESSFUL fire takes the box down inside asyncio.to_thread, so reaching here means the
            # action never launched — the binary is missing, exited non-zero, or timed out. The ledger
            # entry written above to rate-limit it would now count a recovery that never happened and
            # block the retry the still-wedged box needs, so retract it and surface loudly.
            self.retract_last_auto_recovery(action)
            timed_out = isinstance(exc, (HostActionTimedOut, subprocess.TimeoutExpired))
            if timed_out:
                # It may have launched its detached cycler before it stopped answering: keep the request pending (normal
                # bound) so no device reset starts under a cycle that may still come.
                self.host_action_requested = (action, time.monotonic())
            else:
                self.host_action_requested = None
            log(
                f"{label.upper()} FAILED TO LAUNCH: {exc!r}; retracted the rate-limit entry so the rung "
                f"can retry once the cause is fixed"
                + (
                    f"; it timed out and may still act, so device resets stay off for up to "
                    f"{int(host_action_pending_sec())}s"
                    if timed_out
                    else ""
                )
            )
            health_event(f"auto_{ev}_failed", reason=reason, error=repr(exc), timed_out=timed_out)
            metrics.stage_fired(stage, "failed")
            from tt_device_mcp.health.recovery.stages.power_cycle import PowerCycleNotLaunched

            if isinstance(exc, PowerCycleNotLaunched):
                self._page_power_cycle_not_launched(label, reason, exc.why)
            if timed_out:
                if quiesced:
                    self.owe_pollers(f"{action} request timed out")
            else:
                # Nothing touched the chips: the same fitness rule as after a completed reset step.
                await self.restore_pollers(quiesced, log, ok=True, after=f"{action} that did not launch")
            return timed_out
        if quiesced:
            self.owe_pollers(f"{action} requested")
        # The pending window counts from the hand-off, not from before a slow pre-fire hook.
        self.host_action_requested = (action, time.monotonic())
        metrics.stage_fired(stage, "ok")
        return True
