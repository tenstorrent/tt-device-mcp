# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""TelemetrySampler: the always-on chip sampler and dead-chip tripwire.

Constructed by ``ServerFsm.boot`` and owned by the root. Deliberately NOT a consumer of
``HealthMonitor.status()``: that is the last gate pass, minutes stale, and the gate can itself be
stuck inside a fabric check holding the device lock — which is exactly what happened when a host
was lost (the chip died 17 seconds into a traffic pass, and nothing looked at the device again
until the machine was gone). This loop samples raw sysfs on its own clock and is beholden to
nothing, so it acts on its own. It reads the mechanism (a reset in flight reads all-ones by
design) and the FSM (a held box must not re-journal its loss every sample), and writes its
findings INTO the FSM through the injected dirty-mark.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import os
import re
import subprocess
import threading
import time
from collections import deque
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Optional

from tt_device_mcp import metrics
from tt_device_mcp.health import (
    AER_BURST_REASON,
    AER_KIND_LABELS,
    AER_RISE_REASON,
    ALL_ONES,
    PCI_WRITER,
    SAMPLE_INTERVAL_SEC,
    SAMPLE_RING_SIZE,
    WATCH_SLOW_LINK_GTS,
    PciWedged,
    chip_state,
)

if TYPE_CHECKING:
    from tt_device_mcp.health import HealthMonitor, RecoveryDeps, RecoveryMechanism

# The early off-bus watch (spec 03 I79). Between samples the loop reads the kernel's own PCIe record (pci.link_signals:
# AER counters and the KMD node list, kernel memory only) every LINK_WATCH_SEC. A rise in a counted AER counter
# on a chip's path, or a chip node leaving sysfs, arms a fast cadence: the next sample comes FAST_SAMPLE_SEC after the
# last one (never sooner, except at once when the edge is a counted AER rise pinned to a chip's own path, whose
# all-ones read then proves itself on that sample, I86), and samples stay FAST_SAMPLE_SEC apart for FAST_WINDOW_SEC after the last such signal. One
# storm (signals less than FAST_WINDOW_SEC apart) keeps the fast cadence at most FAST_MAX_SEC from its first signal;
# after that the regular cadence runs until the link has been quiet for FAST_WINDOW_SEC. The signal itself decides
# nothing: the off-bus verdict is still check_for_dead_chips on real samples, with the same two-sample proof, and a bad
# reading that began under the fast cadence must also have lasted FAST_CONFIRM_SEC, even past the window's end, so a
# transient that clears in under 4 s never dirties the device. A lone chip's all-ones reading (the containment, spec 03
# I99's 5 s from first evidence to remove) stands at CONTAIN_CONFIRM_SEC instead: the second fast sample, with margin
# for jitter, so it still takes two reads at least FAST_SAMPLE_SEC apart, never one.
LINK_WATCH_SEC = 1.0
FAST_SAMPLE_SEC = 2.0
FAST_WINDOW_SEC = 30.0
FAST_MAX_SEC = 60.0
FAST_CONFIRM_SEC = 4.0
CONTAIN_CONFIRM_SEC = 1.5
# Spec 03 I86: an AER rise read this soon after a reset or recovery step last owned the chips corroborates no all-ones
# read. The firmware-first (GHES) path can post the step's own errors a poll or two after it ends; such a rise still
# arms the fast cadence, and a real drop in the window is proved by I79's FAST_CONFIRM_SEC instead of the first sample
# (not the shorter CONTAIN_CONFIRM_SEC: the step's own re-init may still be settling).
POST_STEP_AER_QUIET_SEC = 5.0

# Spec 03 I92: an AER burst on a chip's path while the broker's own check runs stops that check's readers. On a
# firmware-first host each uncorrectable (or advisory non-fatal) AER record is a system-management interrupt, and a
# storm of them steals enough CPU time to trip the hardware watchdog within seconds while something keeps reading the
# chip. The count is what link_signals reads (the same counters as I79), per PCI function, over AER_STOP_WINDOW_SEC.
# Basis: in the kernel's per-record AER log over several hundred fabric checks on three galaxy hosts, a storm that went
# on to a chip drop or a host lockup posted 9-14 records on one function in its first firmware flush and repeated every
# 4-5 s; outside a storm no function counted more than 2 in any 2 s. Four is twice that and below the smallest first
# flush, so the first poll after a storm's first flush stops the check. One passing check in about 300 had a storm of
# the same shape that ended with it: that run is stopped too, and a later full pass decides (a stop is never a fail of
# the links).
AER_STOP_COUNT = 4
AER_STOP_WINDOW_SEC = 2.0
# Spec 03 I92, 04 I112: while the broker's own check runs, one uncorrectable record on a chip's root port is a trigger.
# A chip was seen to read all-ones 2.6 s after its root port logged a single uncorrectable record, with no burst on any
# function, and the check went on reading it for 7 s; the port above the chip is the first to count a link that fails.
# Only the root port, only during the broker's own check: an endpoint's isolated record stays under AER_STOP_COUNT.
AER_CHECK_ROOT_STOP_COUNT = 1
# Spec 03 I118: the fabric check's device open pauses when a chip's endpoint counts this many
# corrected-AER records within AER_STOP_WINDOW_SEC while the broker's own fabric check runs — below
# AER_STOP_COUNT, a rise I92 never stopped on. A root-port record I92 counts keeps its stop
# (AER_CHECK_ROOT_STOP_COUNT), whatever its class and count.
AER_RAMP_PAUSE_COUNT = 2
# Spec 03 I118: the root-port side of the pause is the port's routine corrected link-noise rows (RxErr, BadTLP,
# BadDLLP, Rollover, Timeout), which I92 does not count. A healthy link posts the odd one, so one or two prove
# nothing; this many in AER_STOP_WINDOW_SEC is the burst size I92 already stops an endpoint on, here read as a
# link retraining under the open's traffic. Counts on the port above a chip while the broker's check runs.
AER_RAMP_PAUSE_ROOT_NOISE_COUNT = AER_STOP_COUNT
# The AER pause guard's budget: how long the open may stay SIGSTOPped waiting for the endpoint to go
# quiet. A pause past it aborts the check as a FAIL (the hold stays), so the added check time stays
# bounded and small — the normal case (one pause, endpoint settles) costs about 5 s: the rise stays in the
# AER_STOP_WINDOW_SEC watch window, then AER_RAMP_PAUSE_QUIET_SEC without one resumes the open.
AER_RAMP_PAUSE_QUIET_SEC = 2.5
AER_RAMP_PAUSE_MAX_SEC = 10.0
# Spec 03 I95, 04 I112: how long the containment waits for the trigger-and-stop record's fsync before the PCI remove.
# The record is what shows the trigger if the remove takes the host down; a storm has stalled an fsync for tens of
# seconds, so the wait is short and comes out of WATCH_HARD_BOUND_SEC, and a record not on disk by then is still queued.
PRE_REMOVE_RECORD_WAIT_SEC = 1.0
# The watch polls every LINK_WATCH_SEC plus the poll's own time, so the read two polls back is just
# over AER_STOP_WINDOW_SEC old. Half a poll of slack keeps it as the baseline; the read three polls
# back (at least 3 s old) is always out, so a rise spread over three polls never stops a check.
AER_STOP_WINDOW_SLACK_SEC = LINK_WATCH_SEC / 2
# Spec 03 I95: how long the AER watch waits, after its stop, for the stop record's fsync. The record is what shows the
# stop if the host is lost after it; a storm has stalled one fsync for 12 s and another for 48 s, so the wait is bounded
# and only the watch thread waits (the signals are already sent and the event loop never waits on it).
AER_STOP_JOURNAL_WAIT_SEC = 15.0
# Spec 03 I92: the longest an AER stop stays pending (readers SIGSTOPped, a burst chip attached, no proof either way),
# on the watch's clock from the stop. Within a storm's first FAST_MAX_SEC the burst keeps the fast cadence (I79), so
# this is three samples: one that reads a chip all-ones contains it, one that reads every chip answering ends the
# readers; past it a sample may not come in time. With neither by then, the chips still attached that no newer sample
# read answering are contained (stop, PCI remove, then the kill, I96): no kill without the remove, never a chip that
# answered, and no stop left to the readers' own timeouts (180 s and more for a fabric run). Faster per-class paths are
# unchanged.
PENDING_STOP_CAP_SEC = 3 * FAST_SAMPLE_SEC

# Spec 03 I83's cut after a failed POST_RESET: all PCI removes together get at most this long (a
# remove behind a hung endpoint can block in the kernel for good; nobody is killed then), and the
# reader kill (SIGTERM, SIGKILL 10 s later) at most this long.
INFLIGHT_DETACH_TIMEOUT_SEC = 15.0

# Spec 03 I96: the dead-chip watch. The AER watch thread reads link_signals (kernel memory only) every LINK_WATCH_SEC
# whether or not anything runs, and an AER burst on a chip's path or a KMD node that vanished outside any reset is a
# trigger. On a trigger it decides from: the node gone, I94's ring rule (the latest sample read the chip all-ones), and,
# each behind its constant, one config-space vendor-ID read of the chip (0xFFFF) and the Link Status DLLLA bit of its
# root port (0). Both reach config space, so both stay off until a device proof shows them safe on a dying link.
WATCH_CONFIG_CONFIRM = False
WATCH_DLLLA = False
# Spec 03 I131: a chip whose link trained down to WATCH_SLOW_LINK_GTS (read at the port above it, never at the chip) and
# whose ARC heartbeat stopped is dead like a dropped link. The heartbeat is the sampler's (frozen over its last two
# samples since the newest step ended and inside BEAT_FRESH_SEC, or not read on both) or, when the sampler has no two
# such samples, a tt-kmd kernel line naming the chip's address. The kernel log is read on its own thread, at most every
# KMD_LOG_READ_SEC while a link stays slow, from KMD_LOG_LOOKBACK_SEC before it was first seen slow (never before the
# newest reset's start or the broker's start); the watch waits KMD_LOG_WAIT_SEC for it and uses a slower read on a later
# tick.
KMD_ARC_FAILURE = re.compile(
    r"tenstorrent ([0-9a-fA-F:.]+): (Failed to send ARC message|Failed to set initial power state)"
)
KMD_LOG_READ_SEC = 5.0
KMD_LOG_WAIT_SEC = 0.2
KMD_LOG_TIMEOUT_SEC = 10.0
KMD_LOG_LOOKBACK_SEC = 900.0
# The window's start moves by a second at most between ticks (wall against monotonic): within this, the same window.
KMD_WINDOW_SLACK_SEC = 2.0
BEAT_FRESH_SEC = 3 * SAMPLE_INTERVAL_SEC
# Spec 03 I131: how long a slow link or an all-ones read is laid to a chip reset the broker did not start (a job's own
# tt-smi) while one runs, from when it was first excused. A tray reset takes about 62 s, and tt-smi may wait 130 s for
# the chips; a hung one stops counting here.
RESET_EXCUSE_SEC = 180.0
SLOW_LINK_REASON = "link below speed with its ARC heartbeat stopped on chip(s)"
# Latency budget, counted from the trigger read (spec 03 I96, I99): every user of the chip SIGSTOPped within
# WATCH_STOP_BUDGET_SEC, the PCI remove done within WATCH_REMOVE_BUDGET_SEC typically and never later than
# WATCH_HARD_BOUND_SEC after the trigger (a remove still running then latches PCI-wedged and asks for the power cycle).
# A host stall that delays the start past the bound still gets WATCH_REMOVE_BUDGET_SEC for the remove. On the hosts this
# guards, the first SMI stall of a storm came about 4 s after its first AER record. The containment row journals the
# measured times against these.
WATCH_STOP_BUDGET_SEC = 1.0
WATCH_REMOVE_BUDGET_SEC = 5.0
WATCH_HARD_BOUND_SEC = 15.0
INFLIGHT_KILL_TIMEOUT_SEC = 30.0
# Spec 03 I84: the dead-chip valve's PCI removes together get at most this long. A remove drains the
# driver's in-flight ioctls, and a reader wedged on the dead chip can hold that drain open; the write
# runs in a worker thread so the sampler never stalls on it, and a remove still running at the bound
# counts as not detached (no kill, the hold stays). Only that case waits this long.
DETACH_TIMEOUT_SEC = 15.0
# Spec 04 I76: a dead chip's remove still running at its bound gets this much more (at most three times its bound)
# before it latches PCI-wedged. A remove can return late and still have finished: one that returns in the grace with
# the chip's KMD and PCI nodes gone is removed, and the hold keeps its partial off-bus path (the full ladder, then the
# full check with fabric) instead of the power cycle.
REMOVE_LATE_GRACE_SEC = 45.0
# Spec 03 I92: how long a reader an AER stop left SIGSTOPped is held from its own timeout's SIGKILL
# (chip_state.hold_readers): the pending stop's cap, two watch ticks, then the containment's removes and their late
# grace (spec 04 I76: the chip stays attached until a late remove returns). The watch releases it sooner once the stop
# is settled or the remove returned, and a broker reset step at once.
READER_HOLD_SEC = PENDING_STOP_CAP_SEC + 2 * LINK_WATCH_SEC + DETACH_TIMEOUT_SEC + REMOVE_LATE_GRACE_SEC


@dataclass(frozen=True)
class BrokerTelemetry:
    """Everything the broker publishes about itself, in one declaration.

    The point of this type is that it is READABLE: the answer to "what do we track" is this class,
    not four subsystems' internals plus whichever metric objects happen to exist. It is assembled
    from the live subsystems by :meth:`snapshot` and pushed to Prometheus by :meth:`publish`.

    Values only — no metric objects, no registry. ``metrics`` is a leaf module that ``fsm`` and
    ``health`` both import, so it cannot import this one back (see metrics.py's own docstring);
    :meth:`publish` therefore hands it primitives and metrics owns the encoding.
    """

    # ---- orchestration FSM (fsm.ServerFsm): the CURRENT fault, or "" while healthy, plus
    # whether the next gate pass owes this episode a reset attempt. The state itself and the
    # per-state dwell publish from the FSM's own transitions (metrics.state_entered), not here.
    fsm_why: str = ""
    fsm_dirty: bool = False

    # ---- what the last probe pass saw (health.HealthMonitor). chips_expected is the high-water
    # baseline, NOT the survivor count — a mesh that lost a tray must not lower its own bar.
    chips_present: int = 0
    chips_expected: int = 0
    isolated_chips: int = 0
    probe_verdicts: dict = field(default_factory=dict)  # probe -> healthy|unhealthy|skipped
    fabric_ok: Optional[bool] = None  # last REAL verdict; None = never ran

    # ---- the platform the boot flow committed, and the executor's safety state
    platform: str = "unresolved"  # galaxy | per-target | unresolved
    reset_in_flight: bool = False
    reset_cooling: bool = False

    # ---- queue and session accounting (server.Stats). Job counts publish as counters from
    # job_completed() at each job's end; busy/free are the occupancy clock's CUMULATIVE seconds,
    # which metrics turns into counter deltas — utilization is busy/(busy+free), computed by the
    # reader, not shipped as a third number that can disagree with these two.
    device_busy: bool = False
    queue_depth: int = 0
    busy_sec: float = 0.0
    free_sec: float = 0.0
    wait_p50: float = 0.0
    wait_p95: float = 0.0
    wait_max: float = 0.0

    def publish(self) -> None:
        """Push this snapshot into the Prometheus gauges. Never raises: telemetry may not take the
        broker down, and a half-published snapshot is worth more than none."""
        try:
            metrics.publish_snapshot(self)
        except Exception:  # noqa: BLE001 - see docstring
            pass


def snapshot(fsm, monitor, mechanism, stats, *, queue_depth: int = 0, isolated_chips: int = 0) -> BrokerTelemetry:
    """Read the live subsystems into one :class:`BrokerTelemetry`.

    Every read is defensive. This runs on the stats cadence against subsystems that may be
    mid-transition or, before the boot flow has finished, absent entirely — and a snapshot that
    raises would take out the only reporting an operator has at exactly the moment it matters.
    A field that cannot be read keeps its default rather than failing the whole snapshot.
    """
    snap: dict = {}

    record = getattr(fsm, "record", None)
    if record is not None:
        snap.update(fsm_why=record.why or "", fsm_dirty=bool(record.dirty))
    committed = getattr(fsm, "recovery", None)
    if committed is not None:
        # The class name IS the platform: GalaxyRecovery/PerTargetRecovery. Read from the committed
        # instance rather than re-deriving, so this reports what the ladder will actually use.
        snap["platform"] = "galaxy" if "Galaxy" in type(committed).__name__ else "per-target"

    if monitor is not None:
        state = monitor.status()
        if state is not None:
            snap.update(
                chips_expected=int(getattr(state, "expected", 0) or 0),
                probe_verdicts={
                    o.monitor: getattr(o.verdict, "value", str(o.verdict)) for o in getattr(state, "observations", ())
                },
            )
        snap["fabric_ok"] = monitor.last_fabric_ok
        try:
            present = len(monitor._present_chip_indices())
            snap["chips_present"] = present
            # The high-water baseline is knowable before any probe pass has run, and "expected 0"
            # on a host with chips would read as a device-less box rather than an unprobed one.
            snap["chips_expected"] = max(int(snap.get("chips_expected", 0) or 0), int(monitor.expected(present)))
        except Exception:  # noqa: BLE001 - an unreadable /dev is a 0 here, not a dead snapshot
            pass

    if mechanism is not None:
        snap.update(reset_in_flight=bool(mechanism.reset_in_flight), reset_cooling=bool(mechanism.cooling()))

    if stats is not None:
        d = stats.to_dict()
        snap.update(
            device_busy=bool(stats.device_busy),
            busy_sec=d["device"]["busy_sec"],
            free_sec=d["device"]["idle_sec"],
            wait_p50=d["waits"]["p50"],
            wait_p95=d["waits"]["p95"],
            wait_max=d["waits"]["max"],
        )

    snap["queue_depth"] = int(queue_depth)
    snap["isolated_chips"] = int(isolated_chips)
    return BrokerTelemetry(**snap)


def _aer_rise_reason(rose: list, before: dict, now: dict) -> str:
    """The early off-bus watch's reason for AER counters that rose on ``rose`` (spec 03 I79), naming each class that
    rose: an Advisory Non-Fatal record is correctable, never reported as uncorrectable. Without a per-class count it
    says only "AER errors"."""
    by_label: dict = {}
    for bdf in rose:
        was, cur = before.get(bdf) or {}, now.get(bdf) or {}
        kinds = [k for k in AER_KIND_LABELS if k in was and cur.get(k, 0) > was[k]]
        for label in [AER_KIND_LABELS[k] for k in kinds] or [""]:
            by_label.setdefault(label, []).append(bdf)
    return "; ".join(f"{label + ' ' if label else ''}AER errors on {', '.join(b)}" for label, b in by_label.items())


def _first_evidence(chips: list, trigger_ts: float, remove_ts: float) -> dict:
    """The containment record's first-evidence fields (spec 03 I96): the earlier of the first AER burst
    on the chips' paths and the first all-ones read of them, never later than the trigger."""
    ts, kind = chip_state.first_evidence(chips)
    if ts is None or ts > trigger_ts + 1.0:
        ts, kind = trigger_ts, "trigger"
    # A sign noted by the trigger's own read is stamped a moment after it: it is the trigger's time.
    ts = min(ts, trigger_ts)
    return {
        "first_evidence_ts": round(ts, 3),
        "first_evidence": kind,
        "first_evidence_to_remove_s": round(remove_ts - ts, 3),
    }


class TelemetrySampler:
    """Samples every chip's volatile state, forever — and is the tripwire for a dead chip.

    It runs continuously rather than only during jobs because the failure we most need to
    explain — the host rebooting under us — does not wait for a job to be running, and the
    in-memory ring does not survive it. Each sample also goes to disk, so the last lines
    written before the machine died are the run-up to the crash.

    Server-side actions (the holder kill, the dirty mark, the idle-hold ledger, the relift
    spawn) come in through ``deps`` as late-bound callables, the same seam the rest of the
    health subsystem uses, so a test that monkeypatches the server function still governs
    this loop.
    """

    # A stalled sampler means a held device never escalates. The watchdog ping is gated on the
    # tick below so a stall withholds the ping and systemd restarts the broker: the escalation
    # ladder can never sit silently behind a dead sampler.
    STALL_SEC = float(os.environ.get("TT_DEVICE_MCP_SAMPLER_STALL_SEC", "120"))

    def __init__(self, monitor: "HealthMonitor", mechanism: "RecoveryMechanism", deps: "RecoveryDeps") -> None:
        self._monitor = monitor
        self._mechanism = mechanism
        self._deps = deps
        # The telemetry trace: what the chips were doing while the job ran. Snapshots at the
        # gate only ever show the aftermath, so a chip that heated up, throttled, and died
        # slowly is indistinguishable from one that dropped dead instantly. The sample is a
        # sysfs read — ~0.03s for all 32 chips, and it touches nothing — so taking one every
        # few seconds costs effectively nothing and is the only way to see the run-up.
        self.ring: deque = deque(maxlen=SAMPLE_RING_SIZE)
        self.task: Optional[asyncio.Task] = None
        # The dead-chip release waits and endpoint removals running off the loop (spec 03 I19).
        self.isolations: set = set()
        # All-ones on EVERY chip at once is not 32 independent failures. It is the driver, the
        # bus, or a reset — a global event — and removing every device in response leaves a box
        # with nothing to run on and no way back except a rescan. Treat it as a fault to
        # report, not to amputate.
        self.dead_chip_strikes: dict = {}
        # A reset scope seen still cycling the chips after our wait for it ended: no chip read until
        # it is gone (spec 03 I66). Re-checked once per tick only while set.
        self.scope_seen = False
        # The hung chips the pollers were last stopped for, so one episode stops them once.
        self.pollers_stopped_for: frozenset = frozenset()
        # The hung chips a stop was last deferred for (an all-ones chip not yet detached), journalled once.
        self.pollers_deferred_for: frozenset = frozenset()
        self.prev_beats: dict = {}
        # Each chip's last real heartbeat since the broker's own last reset (read after job_beats_reset_at): idle and
        # while a live job holds the device, frozen from the job's end until its post-job gate compares once.
        self.job_beats: dict = {}
        self.job_beats_reset_at: float = 0.0
        self.job_window_open = False
        # Spec 03 I66: consecutive frozen-heartbeat samples per present chip, and the chips already held.
        self.stall_strikes: dict = {}
        self.hung_held: frozenset = frozenset()
        # Spec 03 I84/I94: every chip any valve run in flight, or the latest sample, read all-ones. One
        # not removed keeps every holder alive. Each run adds its own set and takes only that one
        # away, so no run clears or replaces another's.
        self.valve_runs: list = []
        # Spec 03 I96: claims chips for a valve run, on the loop or on the watch thread, so the two
        # never both take one chip.
        self.claim = threading.Lock()
        self.last_sample_all_ones: list = []
        # Chips a valve run is removing now, and chips the valve removed (counted only while they
        # are still isolated: a rescan that brings one back takes it out of isolated_chips).
        self.valve_detaching: set = set()
        self.valve_removed: set = set()
        # Consecutive samples with NO chip nodes in sysfs — every chip off the bus, or the
        # driver wedged. chip_sample() omits an off-bus chip, so an all-gone drop reads as an
        # empty sample the all-ones blackout above never sees. Debounced like that blackout: a
        # lone empty sample from a rescan or a driver re-init settling must not trip it.
        self.all_chips_gone_strikes: int = 0
        # Consecutive samples with FEWER chip nodes than the host's baseline but not none — part of
        # the mesh off the bus. chip_sample() omits a gone node, so 24 of 32 reads as 24 healthy
        # chips; without this count the drop sets no flag until the next gate (spec 03 I31).
        self.short_count_strikes: int = 0
        # Liveness of this loop. Its per-iteration `except Exception` cannot catch a hung
        # `to_thread` device read on a wedged chip, so the loop can stall indefinitely while
        # the event loop keeps serving — see is_stalled() and the watchdog gate in server.py.
        self.last_tick: float = 0.0
        # The early off-bus watch (spec 03 I79): the fast cadence runs until fast_until, the last
        # link_signals read is what the next one is compared with, and bad_since stamps when each
        # off-bus reading began, for the FAST_CONFIRM_SEC proof. _clock is injectable for tests.
        self.fast_until: float = 0.0
        self._link_prev: Optional[dict] = None
        self.bad_since: dict = {}
        # check_for_dead_chips laid the latest all-ones sample to a chip reset the broker did not start (I131).
        self.reset_excused: bool = False
        self._housekeeping_at: float = 0.0
        # The current storm: its first and its latest signal, for the FAST_MAX_SEC cap, and the
        # start of the last loop cycle, so no sample follows another sooner than FAST_SAMPLE_SEC.
        self._storm_start: Optional[float] = None
        self._last_signal: Optional[float] = None
        self._storm_capped: bool = False
        self._cycle_at: float = 0.0
        self._clock = time.monotonic
        # Spec 03 I86: when an AER counter last rose on each chip's own path (chip index -> clock),
        # outside any reset, and the chips the latest link_signals read pinned a rise to.
        self.aer_at: dict = {}
        self._aer_rose_chips: list = []
        self._aer_edge: bool = False
        self._step_seen_at: Optional[float] = None
        # The event loop the sampler runs on: the AER watch thread hands it the containment of an
        # all-ones burst chip (spec 03 I94), since the PCI remove is bound to this loop.
        self.loop: Optional[asyncio.AbstractEventLoop] = None
        # The latest containment handed to that loop, so it can be awaited.
        self.aer_containment: Optional["concurrent.futures.Future"] = None

    def tick(self) -> None:
        self.last_tick = time.monotonic()

    def is_stalled(self) -> bool:
        """True once the loop has ticked at least once and then stopped for longer than the
        stall window. Zero (never ticked — before the first sample at startup) is NOT stalled:
        the watchdog ping must not be withheld before the loop has had its chance to run."""
        return self.last_tick > 0 and (time.monotonic() - self.last_tick) > self.STALL_SEC

    def start(self) -> None:
        if self.task is None or self.task.done():
            self.loop = asyncio.get_running_loop()
            self.task = asyncio.create_task(self.run())

    def mark_job_window(self) -> None:
        """Drop samples from before this job, so an incident's trace is this job's run-up and
        not the idle hour before it."""
        self.ring.clear()
        self.job_window_open = True

    async def run(self) -> None:
        """The sampler loop — see the class docstring for why it is always-on and independent."""
        while True:
            # Stamp liveness at the top of every cycle: it advances only when the previous
            # iteration completed, so a hang inside the cycle freezes it and the watchdog
            # gate trips.
            self.tick()
            self._cycle_at = self._clock()
            try:
                # A reset or recovery step on the chips owns them while it runs: they are off the bus
                # by design, and only the step's own reads may reach them (spec 03 I66).
                if not await self.recovering_now():
                    sample = await asyncio.to_thread(self._deps.chip_sample)
                    read_ts = time.time()
                    self.ring.append({"ts": read_ts, "chips": sample})
                    # Spec 03 I98: the durable trace row is queued for its own writer thread, never
                    # awaited: under an AER storm its fsync stalls for seconds, and the dead-chip
                    # check below (the poller stop, the fast cadence, the remove) must not wait on it.
                    self._deps.append_trace(sample, read_ts)
                    steps = [t for t in (chip_state.step_ended_at(), self._step_seen_at) if t is not None]
                    settled = not steps or self._cycle_at - max(steps) > POST_STEP_AER_QUIET_SEC
                    if settled and any(v and v[0] == ALL_ONES for v in sample.values()):
                        # An AER storm can stall the sample itself for seconds, with no watch read in between: read
                        # the counters now, so a rise during it corroborates this sample, not the next (I86). Not for
                        # a sample begun just after a step, whose own late errors a stall would carry past the quiet time.
                        await self.poll_link()

                    await self.check_for_dead_chips(sample, read_ts)
                else:
                    self.job_beats = {}
                await asyncio.to_thread(chip_state.publish)
                # The rest keeps the regular cadence while the fast one runs (I79): only the
                # off-bus check gets faster, never the ledger, the relift or the holder scan.
                now = self._clock()
                if not self.fast_active() or now - self._housekeeping_at >= SAMPLE_INTERVAL_SEC:
                    self._housekeeping_at = now
                    # The one loop that runs with an empty queue, so the one place an idle-degraded
                    # window can be caught and put on the durable timeline as it happens.
                    self._deps.refresh_idle_hold_ledger()
                    # ...and the one place a self-heal hold gets re-verified with no job flowing to
                    # do it. Spawned as its own task, never awaited here, so this loop keeps
                    # sampling; read-only, rate-limited, inert unless the operator opts in.
                    self._deps.spawn_idle_relift()
                    # ...and the idle-holder detector: names a foreign process that holds the device
                    # without working (spec 03 I44). Its own detached, rate-limited scan.
                    watch = getattr(self._deps, "watch_idle_holders", None)
                    if watch is not None:
                        watch()
            except Exception:  # noqa: BLE001 - a sampler must never take the runner down
                pass
            await self.wait_for_next_sample()

    def fast_active(self) -> bool:
        return self._clock() < self.fast_until

    def arm_fast(self, reason: str) -> bool:
        """Run the fast cadence for FAST_WINDOW_SEC from now, but never past FAST_MAX_SEC from the
        storm's first signal (I79). True only on the arming edge. Journalled once per window, on the
        way in, so an AER storm is one event, not one per second."""
        now = self._clock()
        was = self.fast_active()
        if self._last_signal is None or now - self._last_signal >= FAST_WINDOW_SEC:
            self._storm_start, self._storm_capped = now, False
        self._last_signal = now
        self.fast_until = min(now + FAST_WINDOW_SEC, self._storm_start + FAST_MAX_SEC)
        log = self._deps.logger()
        if not self.fast_active():
            if not self._storm_capped:
                self._storm_capped = True
                if log:
                    log.warning(
                        f"early off-bus watch: signals for {FAST_MAX_SEC:g}s without a pause — back to "
                        f"sampling every {SAMPLE_INTERVAL_SEC:g}s until the link is quiet for {FAST_WINDOW_SEC:g}s"
                    )
            return False
        if was:
            return False
        # The journal's own writer thread does the fsync (I92): a storm can stall it for tens of
        # seconds, and the loop must keep sampling and gating meanwhile.
        write = getattr(self._deps, "health_event_detached", None) or self._deps.health_event
        try:
            write("offbus_watch_armed", reason=reason)
        except Exception:  # noqa: BLE001 - the journal must not stop the watch
            pass
        if log:
            log.warning(f"early off-bus watch: {reason} — sampling every {FAST_SAMPLE_SEC:g}s")
        return True

    def link_signal(self, now: dict) -> Optional[str]:
        """What changed since the last link_signals read, as a reason, or None (I79). An
        AER counter that rose on a chip's path, named by the class that rose (Advisory Non-Fatal is
        correctable), or a chip node that left sysfs. The first read is only a baseline; a counter
        that could not be read compares as nothing."""
        prev, self._link_prev = self._link_prev, now
        self._aer_rose_chips = []
        if prev is None:
            return None
        why = []
        # A node the sampler removed itself (isolate_dead_chips) only moves the baseline.
        isolated = getattr(self._deps, "isolated_chips", None)
        ours = set(isolated() if isolated is not None else ())
        gone = sorted(set(prev.get("chips") or ()) - set(now.get("chips") or ()) - ours, key=int)
        if gone:
            why.append(f"chip node(s) {', '.join(gone)} left sysfs")
        before = prev.get("aer") or {}
        rose = sorted(
            bdf
            for bdf, v in (now.get("aer") or {}).items()
            if v is not None and before.get(bdf) is not None and v > before[bdf]
        )
        if rose:
            why.append(_aer_rise_reason(rose, prev.get("aer_kind") or {}, now.get("aer_kind") or {}))
            # The chips below a port that counted (I86): only their own all-ones read is corroborated.
            hit = set(rose)
            self._aer_rose_chips = sorted(
                (c for c, path in (now.get("paths") or {}).items() if hit & set(path or ())), key=int
            )
        return "; ".join(why) or None

    def aer_recent(self, idx: str) -> bool:
        """An AER counter on chip ``idx``'s own path rose within the last FAST_WINDOW_SEC (I86)."""
        at = self.aer_at.get(idx)
        return at is not None and self._clock() - at <= FAST_WINDOW_SEC

    async def poll_link(self) -> bool:
        """One early-watch read. True on the arming edge of the fast cadence. While a reset or
        recovery step owns the chips (I66) a signal only moves the baseline: taking the chips off
        the bus is what the step does, so it arms nothing."""
        read = getattr(self._deps, "link_signals", None)
        if read is None:
            return False
        try:
            reason = self.link_signal(await asyncio.to_thread(read))
        except Exception:  # noqa: BLE001 - the watch only speeds the sampler up; never stop it
            return False
        if self._mechanism.reset_in_flight or self.scope_seen or chip_state.recovering():
            # A rise from before or during the step corroborates nothing after it (I86).
            self.aer_at.clear()
            self._step_seen_at = self._clock()
            return False
        if reason is None:
            return False
        now = self._clock()
        self._aer_edge = False
        if self._aer_rose_chips and await asyncio.to_thread(_host_resets):
            # A job's own reset raises AER as a broker's step does: it corroborates nothing (I131).
            self.aer_at.clear()
            self._step_seen_at = now
        if self._step_seen_at is None or now - self._step_seen_at > POST_STEP_AER_QUIET_SEC:
            for idx in self._aer_rose_chips:
                self.aer_at[idx] = now
            self._aer_edge = bool(self._aer_rose_chips)
        return self.arm_fast(reason)

    async def wait_for_next_sample(self) -> None:
        """Sleep until the next sample: SAMPLE_INTERVAL_SEC, or FAST_SAMPLE_SEC while the fast
        cadence runs. Only the arming edge of the early watch cuts the wait short (I79), and never
        to less than FAST_SAMPLE_SEC after the last cycle began: a storm's later signals do not. An
        edge that is an uncorrectable AER rise on a chip's own path samples at once: an all-ones
        read of that chip proves itself on that one sample (I86), so waiting out the floor only
        delays its containment."""
        interval = FAST_SAMPLE_SEC if self.fast_active() else SAMPLE_INTERVAL_SEC
        if getattr(self._deps, "link_signals", None) is None:
            await asyncio.sleep(interval)
            return
        deadline = self._clock() + interval
        while True:
            left = deadline - self._clock()
            if left <= 0:
                return
            await asyncio.sleep(min(LINK_WATCH_SEC, left))
            if await self.poll_link():
                deadline = min(deadline, self._clock() if self._aer_edge else self._cycle_at + FAST_SAMPLE_SEC)

    def _lasted(self, key: str, bound: float = FAST_CONFIRM_SEC) -> bool:
        """The second-sample proof may stand (I79). A bad reading that began on the regular cadence is already proved by
        samples SAMPLE_INTERVAL_SEC apart. One that began under the fast cadence must also have lasted ``bound``,
        even once the window has ended: the sample after the last fast one still comes FAST_SAMPLE_SEC later, so the
        bound follows the reading, not the mode, and a faster cadence never shortens the debounce below it."""
        since = self.bad_since.get(key)
        if not self.fast_active() and (since is None or since >= self.fast_until):
            return True
        return since is not None and self._clock() - since >= bound

    def _contain_bound(self, key: str) -> float:
        """How long a lone chip's all-ones reading must last before its containment (I79, I99): CONTAIN_CONFIRM_SEC, the
        second fast sample. One that began this soon after a reset or recovery step owned the chips may be the step's own
        re-init, so it keeps FAST_CONFIRM_SEC, as the step's AER rise corroborates nothing then (I86)."""
        since, step = self.bad_since.get(key), self._step_seen_at
        if since is not None and step is not None and since - step <= POST_STEP_AER_QUIET_SEC:
            return FAST_CONFIRM_SEC
        return CONTAIN_CONFIRM_SEC

    def _mark_bad(self, key: str) -> None:
        self.bad_since.setdefault(key, self._clock())

    async def recovering_now(self) -> bool:
        """Whether a reset or recovery step is running on the chips: this broker's own (the flag),
        or a reset scope we stopped waiting for that is still cycling them."""
        if self._mechanism.reset_in_flight:
            return True
        if self.scope_seen:
            if await asyncio.to_thread(self._mechanism.scope_active):
                return True
            self.scope_seen = False
            chip_state.set_recovering("scope", False)
        return False

    async def cut_post_reset_failed(self, chips: list) -> bool:
        """Spec 03 I83: after a mesh reset whose POST_RESET failed on ``chips``, detach every one of
        them still reading all-ones, then kill their foreign readers. Called by reset_with_quiesce
        once tt-smi has exited, before its rescan; awaited, every step bounded.

        Why here and not earlier: until POST_RESET the driver keeps the chip in needs_hw_init (set by
        USER_RESET), so its telemetry reads fail with ENODATA, mappings are gone and an fd close sends
        the chip nothing; no reader can reach it. A failed POST_RESET clears needs_hw_init: from then
        on a reader's read is a real bus read, and closing its fd sends the chip a power-state message
        unless the device is detached. Only the PCI remove (isolate_chip) marks it detached. So:

        - one heartbeat read per failed chip (the first read possible since USER_RESET); a chip that
          answers is not cut (the failed POST_RESET alone is not proof it is off the bus);
        - no foreign reader: nothing is done, the hold and its bounded recovery decide;
        - else each confirmed chip is removed, all within INFLIGHT_DETACH_TIMEOUT_SEC; a remove that
          fails or does not return in time kills nobody (reset_inflight_cut_refused, host_at_risk);
        - then the pollers stop (owed to the next close to HEALTHY) and the readers get SIGTERM,
          SIGKILL PRE_RESET_TERM_GRACE_SEC later, awaited at most INFLIGHT_KILL_TIMEOUT_SEC.

        Returns False only when a remove is still blocked in the kernel (the caller then skips its
        rescan). Releases nothing and lifts no hold."""
        log = self._deps.logger()
        reader = getattr(self._deps, "read_inflight_heartbeats", None)
        if reader is None or getattr(self._deps, "cut_inflight_readers", None) is None:
            return True
        beats = await asyncio.to_thread(reader, frozenset(chips))
        if log:
            log.info(f"IN-FLIGHT read after failed POST_RESET: { {i: beats.get(i) for i in chips} }")
        confirmed = sorted((i for i in chips if beats.get(i) == ALL_ONES), key=int)
        self._deps.health_event(
            "reset_post_reset_failed", chips=list(chips), off_bus=confirmed, beats={i: beats.get(i) for i in chips}
        )
        if not confirmed:
            return True
        reason = f"chip(s) {confirmed} failed POST_RESET and read all-ones after a mesh reset"
        find = getattr(self._deps, "find_inflight_readers", None)
        try:
            readers, complete = await asyncio.to_thread(find) if find is not None else ([], False)
        except Exception as e:  # noqa: BLE001 - an unread scan counts as a reader
            readers, complete = [], False
            if log:
                log.error(f"IN-FLIGHT holder scan failed ({e}); treating it as a reader")
        if not readers and complete:
            self._deps.health_event(
                "reset_inflight_readers_cut", chips=confirmed, readers=[], detached=[], signalled=[]
            )
            return True
        detached: list = []
        blocked = False

        if self._deps.isolate_chip is not None:
            # Each remove is the one in-flight PCI write (spec 04 I76), all within one budget. The first
            # that times out or is refused (PCI-wedged) ends the cut: nobody is killed.
            deadline = time.monotonic() + INFLIGHT_DETACH_TIMEOUT_SEC
            bdf = getattr(self._deps, "chip_pci_bdf", None)
            pci = {i: bdf(i) for i in confirmed} if bdf is not None else {}
            for idx in confirmed:
                try:
                    ok = await PCI_WRITER.write(
                        f"in-flight cut remove of chip {idx}",
                        self._deps.isolate_chip,
                        idx,
                        timeout=max(0.01, deadline - time.monotonic()),
                        settle=self._remove_settle(idx, pci.get(idx)),
                        grace=min(REMOVE_LATE_GRACE_SEC, 3 * INFLIGHT_DETACH_TIMEOUT_SEC),
                    )
                except PciWedged:
                    blocked = True
                    break
                if ok:
                    detached.append(idx)
        if detached:
            self._deps.isolated_chips().update(detached)
        stuck = [i for i in confirmed if i not in detached]
        if stuck:
            why = (
                f"did not return in {INFLIGHT_DETACH_TIMEOUT_SEC} s (its thread may still be blocked in the kernel)"
                if blocked
                else "failed"
            )
            if log:
                log.error(
                    f"IN-FLIGHT chip(s) {stuck}: PCI remove {why}; their readers {readers} are NOT killed "
                    f"(a kill would make the driver touch the chip). The hold and its bounded recovery decide — {reason}"
                )
            self._deps.health_event(
                "reset_inflight_cut_refused",
                chips=stuck,
                detached=detached,
                readers=readers,
                remove_blocked=blocked,
                host_at_risk=True,
            )
            return not blocked
        await self._deps.set_device_pollers(False, lambda m: log.info(f"IN-FLIGHT {m}") if log else None)
        if self._deps.owe_device_pollers is not None:
            self._deps.owe_device_pollers(reason)
        try:
            await asyncio.wait_for(self._deps.cut_inflight_readers(reason), timeout=INFLIGHT_KILL_TIMEOUT_SEC)
        except asyncio.TimeoutError:
            if log:
                log.error(f"IN-FLIGHT reader cut did not finish in {INFLIGHT_KILL_TIMEOUT_SEC} s — {reason}")
            self._deps.health_event("reset_inflight_cut_timeout", chips=confirmed, readers=readers)
        return True

    async def stop_pollers_for_hung(self, sample: dict, dead: list) -> None:
        """Stop the device pollers at the FIRST sample that shows a present chip hung — reading all-ones, or a heartbeat
        that did not move since the previous sample — not at the second (spec 03 I66). Their reads to it are the MMIO a
        hung endpoint never completes. Isolation still waits for its two-sample proof; the pollers are cheap to bring
        back (the health probe re-arms them once the device is idle and healthy). Every chip at once is the re-init blip
        the blackout path already proves on two samples, so it does not count here.

        A stopped poller closes its fds, and tt-kmd's close path sends each chip it had open a power-state message (an
        ARC queue write, then reads polled for up to 1 s) unless the device is detached. A frozen heartbeat was just
        read back, so that chip completes those reads; an all-ones chip may be off the bus, and only its PCI remove
        marks it detached. So while a chip on the sample reads all-ones and its remove has not been tried yet (its first
        strike, or inside the fast cadence's confirm gate), the stop waits for the dead-chip valve, at most one more
        sample: the valve stops them after its remove, whether the remove worked or not (spec 03 I66, I84). A chip whose
        remove already failed is never retried, so waiting for it would leave the pollers reading it until the hold's
        first reset; it stops them here."""
        stalled = [
            i
            for i, v in sample.items()
            if v and isinstance(v[0], int) and v[0] != ALL_ONES and self.prev_beats.get(i) == v[0]
        ]
        self.prev_beats = {i: v[0] for i, v in sample.items() if v and isinstance(v[0], int)}
        self._watch_tenant_reset(sample)
        self._hold_for_hung(stalled, len(sample))
        hung = frozenset(dead) | frozenset(stalled)
        if not hung or len(hung) >= len(sample):
            if not hung:
                self.pollers_stopped_for = frozenset()
                self.pollers_deferred_for = frozenset()
            return
        if hung <= self.pollers_stopped_for:
            return
        log = self._deps.logger()
        untried = [i for i in dead if i not in self._remove_failed(dead)]
        if untried:
            if hung > self.pollers_deferred_for:
                self.pollers_deferred_for = hung
                # Through the journal's writer thread: this sample may be the containment's trigger, and no fsync
                # sits between first evidence and the remove (I99).
                journal = getattr(self._deps, "health_event_detached", None) or self._deps.health_event
                journal(
                    "pollers_quiesce_deferred",
                    reason="chip_not_detached",
                    all_ones=sorted(untried, key=int),
                    stalled=sorted(stalled, key=int),
                )
                if log:
                    log.warning(
                        f"HUNG-CHIP pollers left running: chip(s) {sorted(untried, key=int)} read all-ones and "
                        f"are not detached, so closing the pollers' fds would make the driver message them; "
                        f"the dead-chip valve stops them after the PCI remove"
                    )
            return
        self.pollers_stopped_for = hung
        self._deps.health_event(
            "pollers_quiesced_hung_chip", all_ones=sorted(dead, key=int), stalled=sorted(stalled, key=int)
        )
        await self._deps.set_device_pollers(False, lambda m: log.info(f"HUNG-CHIP {m}") if log else None)

    def _watch_tenant_reset(self, sample: dict) -> None:
        """A heartbeat that goes back while a live job holds the device is a reset the job ran itself (spec 04 I32).
        The baseline holds only since the broker's own last reset, so a broker reset never counts. It also follows
        the idle device, so a job that resets before its first sample still has one; from the job's end it is frozen
        until the post-job gate compares once (tenant_reset_at_job_end), so a reset that was the job's last act is
        caught there."""
        running = getattr(self._deps, "live_job_running", None)
        note = getattr(self._deps, "note_tenant_reset", None)
        reset_at = getattr(self._mechanism, "last_reset_monotonic", 0.0)
        if note is None or running is None:
            return
        live = running()
        if reset_at != self.job_beats_reset_at:
            self.job_beats, self.job_beats_reset_at = {}, reset_at
        if not live and self.job_window_open:
            return
        back = self._beats_back({i: v[0] if v else None for i, v in sample.items()})
        if back and live:
            note(back)

    def _beats_back(self, beats: dict) -> list:
        """Fold real heartbeats into the baseline; return the chips whose counter went back."""
        back = []
        for i, beat in beats.items():
            if not isinstance(beat, int) or beat == ALL_ONES:
                continue
            last = self.job_beats.get(i)
            # The counter wraps at 2^32: only a step back of under half its range is a restart.
            if last is not None and (beat - last) % 2**32 >= 2**31:
                back.append(i)
            self.job_beats[i] = beat
        return sorted(back, key=int)

    def tenant_reset_at_job_end(self, beats: Optional[dict]) -> list:
        """Spec 04 I32: the post-job gate's one heartbeat read against the frozen baseline: the chips whose counter went
        back since the job's last sample. Closes the job window either way; a broker reset since voids the compare."""
        self.job_window_open = False
        if beats is None or getattr(self._mechanism, "last_reset_monotonic", 0.0) != self.job_beats_reset_at:
            return []
        return self._beats_back(beats)

    def _hold_for_hung(self, stalled: list, total: int) -> None:
        """Spec 03 I66: a hung chip that is still present (its heartbeat frozen, config space still answering) gets no
        PCI remove: tt-kmd's remove runs its MMIO cleanup on any chip whose vendor ID reads, the very access a hung
        endpoint never completes. Its heartbeat frozen on two samples in a row holds the device instead, and the hold's
        ladder heals it (only a full check with fabric lifts it, I78). The pollers already stopped at the first frozen
        sample. Every chip at once is the re-init blip, and a reset step's own stall is excused, as for the pollers."""
        self.stall_strikes = {i: self.stall_strikes.get(i, 0) + 1 for i in stalled}
        self.hung_held = frozenset(i for i in self.hung_held if i in self.stall_strikes)
        if not stalled or len(stalled) >= total:
            return
        if self._mechanism.reset_in_flight or self.scope_seen or chip_state.recovering():
            return
        fresh = sorted((i for i, n in self.stall_strikes.items() if n >= 2 and i not in self.hung_held), key=int)
        if not fresh:
            return
        self.hung_held |= frozenset(fresh)
        self._deps.health_event("chip_hung_held", chips=fresh, removed=False)
        log = self._deps.logger()
        if log:
            log.error(
                f"HUNG CHIP(S) {fresh}: heartbeat frozen on two samples, still on the PCIe bus; holding "
                f"the device for the reset ladder (no PCI remove: the driver's remove would touch the chip)"
            )
        self._deps.mark_device_dirty(f"chip(s) {','.join(fresh)} heartbeat frozen", why="heartbeat")

    def _remove_failed(self, chips) -> list:
        """The chips of ``chips`` the dead-chip valve already tried to remove and could not (spec 03 I84): it adds a
        chip to ``isolated_chips`` before the remove, and a removed chip leaves sysfs, so one still sampled is still
        attached. Nothing retries that remove; only the hold's recovery heals the chip."""
        isolated = getattr(self._deps, "isolated_chips", None)
        ours = set(isolated() if isolated is not None else ())
        return [i for i in chips if i in ours]

    async def check_for_dead_chips(self, sample: dict, read_ts: Optional[float] = None) -> None:
        """Decide whether all-ones means a chip died — or something else entirely.

        All-ones is only evidence of a dead chip when nothing else can explain it, and two
        things can:

        A RESET IN FLIGHT. Taking the chips off the bus is what a reset *is*. During one they
        read all-ones exactly like a dead chip, and isolating them then rips the endpoints out
        of the kernel halfway through and destroys the reset. This is not hypothetical — it
        removed all 32 chips from a healthy host and left it with no devices at all. Only a
        reset is excused; during a fabric check or a probe, chips going all-ones IS a failure
        and is acted on, which is the case that actually killed a host.

        EVERY CHIP AT ONCE. Thirty-two chips do not fail independently in the same 10ms. That
        is the driver, the bus, or a reset we did not start — a global event. Amputating every
        device in response leaves nothing to run on and no way back except a rescan, so it is
        reported loudly and left alone.

        Otherwise, a chip must read all-ones on two consecutive samples before it is cut out. A genuinely dead chip
        stays dead; a transient does not. Twenty seconds is a rounding error against the ~130s a host survives after a
        chip drops, and it buys immunity to a whole class of false positives — the kind that just took a working box
        offline.

        FEWER CHIPS THAN THE BASELINE. A chip whose node left sysfs is simply absent from the sample, so 24 answering
        chips on a 32-chip host look healthy chip by chip. The count is held to the same baseline heartbeat_verdict
        uses, on the same two-sample proof; a host with no baseline yet is never short.

        ``read_ts`` is the sample's read time: an all-ones chip's evidence is stamped with it, not with the time this
        check runs (spec 03 I98)."""
        log = self._deps.logger()
        dead = sorted((i for i, v in sample.items() if v and v[0] == ALL_ONES), key=int)
        self.last_sample_all_ones = dead
        if not self._mechanism.reset_in_flight:
            await self.stop_pollers_for_hung(sample, dead)
        if sample and not dead:
            self.reset_excused = False
            self.dead_chip_strikes = {}
            self.all_chips_gone_strikes = 0
            self.bad_since = {k: v for k, v in self.bad_since.items() if k == "short"}
            # expected(0) reads the baseline without ratcheting it down to a short sample.
            # Health checks off (TT_DEVICE_MCP_HEALTH_CHECK=0) means no count check either (I25).
            expected = self._monitor.expected(0) if self._monitor._health_check_enabled() else 0
            if expected <= 0 or len(sample) >= expected:
                # Every chip is present and answering — genuinely healthy. Re-arm every debouncer.
                self.short_count_strikes = 0
                self.bad_since = {}
                return
            await self._check_short_count(len(sample), expected, log)
            return
        self.short_count_strikes = 0
        self.bad_since.pop("short", None)

        if self._mechanism.reset_in_flight:
            return  # a reset is supposed to do this

        # reset_in_flight only covers the window we are AWAITING the reset. Our wait times out
        # at DEVICE_RESET_TIMEOUT_SEC while the reset itself keeps running — the scope is
        # deliberately never killed mid-reset — so the flag drops while all 32 chips are still
        # legitimately reading all-ones. Isolating on that tears endpoints out of a LIVE reset,
        # and a chip amputated mid-reset does not come back until the host reboots: it is how a
        # healthy box ends up short a tray. The reset scope outlives our timer, so ask the
        # scope, not the timer.
        if await asyncio.to_thread(self._mechanism.scope_active):
            self.scope_seen = True
            chip_state.set_recovering("scope", True)
            return

        if not sample:
            # No tenstorrent nodes in sysfs at all: every chip off the PCIe bus, or the driver
            # wedged. This reads as an EMPTY sample, not 32 all-ones, because chip_sample()
            # omits a chip whose node is gone — so the all-ones blackout below (which needs the
            # nodes present) never catches it. On a fully idle box no job gate or status query
            # runs the fuller liveness probe, so without this the single worst state (absence
            # is never health) would set no dirty flag, write no held event, and never arm the
            # hold-deadline watchdog until a job or a poll finally poked it. A reset is already
            # excused above.
            self.dead_chip_strikes = {}  # no nodes -> the per-chip counter has nothing to track
            self.bad_since = {k: v for k, v in self.bad_since.items() if k == "gone"}
            expected = self._monitor.expected(0)
            if expected <= 0:
                # A host with no TT silicon: an empty class dir is its normal, healthy state,
                # never a drop. (A host that has ever shown chips keeps a nonzero baseline.)
                self.all_chips_gone_strikes = 0
                self.bad_since = {}
                return
            self.all_chips_gone_strikes += 1
            self._mark_bad("gone")
            # Same two-sample proof the all-ones blackout demands, and re-flagged only on the
            # way in (episode already dirty) so a dirty box does not re-journal the loss on
            # every idle sample. The dirty axis, not state-is-HEALTHY: a box under an affirmative
            # hold (eth self-heal, fabric-unverified — placed dirty=False) that then loses every
            # node has ESCALATED, and must still write the host-at-risk event and go dirty so the
            # next gate owes it a real reset.
            if self.all_chips_gone_strikes < 2 or not self._lasted("gone") or self._deps.episode_dirty():
                return
            await asyncio.to_thread(self._deps.note_gone_chips)
            self._deps.health_event("all_chips_off_bus", present=0, expected=expected, host_at_risk=True)
            self._deps.mark_device_dirty(
                "no chips exposed in sysfs — every chip off the PCIe bus or the driver wedged", why="heartbeat"
            )
            if log:
                log.error(
                    f"ALL chips are off the PCIe bus (no tenstorrent nodes in sysfs) on "
                    f"two consecutive samples, on a host that expects {expected} — the "
                    f"driver wedged or every chip dropped. Holding the device: a warm "
                    f"reboot cannot re-enumerate dropped Galaxy ASICs, so a cold power "
                    f"cycle is likely required."
                )
            return

        self.bad_since.pop("gone", None)
        # A job's own tt-smi reset takes the chips off the bus a few at a time (I131): no strike while it runs, for
        # RESET_EXCUSE_SEC at most; only a sample with no all-ones read clears "reset", so resets in a loop run out too.
        if await asyncio.to_thread(_host_resets):
            self._mark_bad("reset")
            if self._clock() - self.bad_since["reset"] < RESET_EXCUSE_SEC:
                self.bad_since = {"reset": self.bad_since["reset"]}
                self.dead_chip_strikes = {}
                self._step_seen_at = (
                    self._clock()
                )  # an AER rise just after it is the reset's own, as after a step (I86)
                self.reset_excused = True
                return
        self.reset_excused = False
        chip_state.note_evidence(dead, "all_ones", read_ts)
        if not (len(dead) == len(sample) and len(sample) > 1):
            # A chip read all-ones is fenced from this sample on (I97): no snapshot or heartbeat poll
            # of the broker's reads it again until a probe read, a reset step or a new node. A
            # whole-mesh blackout is not fenced: one such sample is a re-init blip until a second.
            self._fence(dead, "read all-ones")
        if len(dead) == len(sample) and len(sample) > 1:
            # Every chip at once is the driver, the bus, or a reset — not 32 simultaneous chip
            # failures — so it never isolates. It must not dirty the device on one sample
            # either: anything that re-inits the mesh (a job's teardown, tt-smi, the validator)
            # makes the heartbeat read all-ones for a moment, and with a BLOCKING tenant gate a
            # single untrusted sample takes a healthy box offline. Hold it to the same
            # two-sample proof a single dead chip must pass; a real blackout stays, a re-init
            # blip does not.
            seen_twice = [i for i in dead if self.dead_chip_strikes.get(i, 0) >= 1]
            for i in dead:
                self.dead_chip_strikes[i] = self.dead_chip_strikes.get(i, 0) + 1
                self._mark_bad(f"chip:{i}")
            if len(seen_twice) == len(dead):
                # Lost on the second sample, whatever the cadence: a fast cadence adds no BAR read of
                # a dead chip (spec 03 I66). The FAST_CONFIRM_SEC gate holds back only the verdict.
                chip_state.mark_lost(dead, "all chips all-ones on two samples", self._nodes(dead))
                if not all(self._lasted(f"chip:{i}") for i in dead):
                    # The proof still pending: the next sample reads each heartbeat once for real.
                    chip_state.reprobe_due(dead)
                    return
            if len(seen_twice) != len(dead):
                if log:
                    log.info(
                        f"all {len(dead)} chips read 0xFFFFFFFF on one sample — treating "
                        f"as a re-init blip until a second sample confirms it"
                    )
                return
            if log:
                log.error(
                    f"ALL {len(dead)} chips read 0xFFFFFFFF on two consecutive samples — "
                    f"that is the driver, the bus, or a reset, not {len(dead)} separate "
                    f"chip failures. NOT isolating (removing every device would leave "
                    f"nothing to run on)."
                )
            self._deps.health_event("all_chips_blackout", chips=len(dead))
            self._deps.mark_device_dirty(f"all {len(dead)} chips stopped answering on the PCIe bus", why="heartbeat")
            if self._deps.all_chips_blackout:
                self._deps.all_chips_blackout({str(i) for i in dead}, self._monitor.expected(0))
            return

        # Two strikes: a dead chip stays dead, a blip does not.
        # Under the fast cadence (I79) the reading must also have lasted CONTAIN_CONFIRM_SEC (the second fast sample),
        # or FAST_CONFIRM_SEC right after a step.
        seen_twice = [i for i in dead if self.dead_chip_strikes.get(i, 0) >= 1]
        confirmed = [i for i in seen_twice if self._lasted(f"chip:{i}", self._contain_bound(f"chip:{i}"))]
        # Spec 03 I86: an all-ones read on a chip whose own path just counted an AER error is the
        # chip leaving the bus with reads in flight, not a re-init blip, so one sample proves it: the
        # second sample (SAMPLE_INTERVAL_SEC later) is time every reader of the mesh keeps issuing
        # reads at an endpoint that no longer answers, which is what stalls a core.
        corroborated = [i for i in dead if i not in confirmed and self.aer_recent(i)]
        journal = getattr(self._deps, "health_event_detached", None) or self._deps.health_event
        if corroborated:
            confirmed = sorted(set(confirmed) | set(corroborated), key=int)
            # Through the journal's writer thread: no fsync between first evidence and the remove (I99).
            journal("offbus_aer_confirmed", chips=corroborated)
            if log:
                log.error(
                    f"chip(s) {corroborated} read all-ones right after an AER error on their own PCIe "
                    f"path — off the bus; isolating on this sample"
                )
        # Spec 03 I79: a chip's first all-ones read arms the fast cadence, so its proof stands at CONTAIN_CONFIRM_SEC and
        # its containment follows, not a whole SAMPLE_INTERVAL_SEC on while a tenant still reads it; a drop with only
        # correctable AER on its path arms nothing else. It arms after this sample's verdicts, so it changes only the
        # next sample. A running window that ends before this reading's FAST_CONFIRM_SEC proof can stand is extended too
        # (the storm cap, FAST_MAX_SEC, still bounds it); one with that much left is left alone.
        first = [i for i in dead if not self.dead_chip_strikes.get(i) and i not in confirmed]
        if first and self.fast_until - self._clock() < FAST_CONFIRM_SEC and not chip_state.recovering():
            self.arm_fast(f"chip(s) {', '.join(first)} read all-ones")
        for i in dead:
            self.dead_chip_strikes[i] = self.dead_chip_strikes.get(i, 0) + 1
            self._mark_bad(f"chip:{i}")
        for i in list(self.dead_chip_strikes):
            if i not in dead:
                del self.dead_chip_strikes[i]
                self.bad_since.pop(f"chip:{i}", None)

        lost = sorted(set(seen_twice) | set(corroborated), key=int)
        if lost:
            # Lost on the second sample (or the AER-corroborated first, I86), before the isolation runs and apart from the fast cadence's
            # CONTAIN_CONFIRM_SEC gate: a chip the kernel will not let go of, or one still inside that
            # gate, is never read on the poll clock again (spec 03 I66). One still inside the gate
            # gets its heartbeat read once for real at the next sample, so the proof rests on reads.
            # Before a remove the mark does no blocking I/O; isolate_dead_chips publishes the state after it (I99).
            chip_state.mark_lost(
                lost, "all-ones on two samples or after AER", self._nodes(lost), deferred=bool(confirmed)
            )
            pending = [i for i in lost if i not in confirmed]
            if pending:
                chip_state.reprobe_due(pending)
        if confirmed:
            try:
                with self._valve_run(dead):
                    await self.isolate_dead_chips(confirmed)
            finally:
                # The deferred mark's state file, on every way out of the containment (a skipped or no-op one too).
                chip_state.publish()

    @contextmanager
    def _valve_run(self, all_ones):
        """Count ``all_ones`` in every valve run's kill decision while this run is in flight (spec 03
        I94). Removes only this run's own entry."""
        run = frozenset(all_ones)
        self.valve_runs.append(run)
        try:
            yield
        finally:
            self.valve_runs.remove(run)

    @staticmethod
    def _nodes(ids) -> dict:
        return chip_state.chip_nodes(ids)

    @classmethod
    def _fence(cls, ids, reason: str, *, unread: bool = False) -> None:
        """Spec 03 I97: fence ``ids``; a failure to fence never stops the containment or the sample.
        ``unread``: fenced on a suspicion, not an all-ones read (:func:`chip_state.fence`)."""
        try:
            chip_state.fence(ids, reason, cls._nodes(ids), unread=unread)
        except Exception:  # noqa: BLE001
            pass

    async def _check_short_count(self, present: int, expected: int, log) -> None:
        """Fewer chip nodes than the baseline on two consecutive samples -> dirty (spec 03 I31).

        A reset in flight takes chips off the bus by design and is excused, as for all-ones. Flagged
        only on a HEALTHY box, unlike the all-gone drop: under an open episode (an off-bus hold the
        gate placed dirty=False, an isolated chip) the short count is that same fault, and
        re-dirtying it would turn the gate's hold back into a reset owed on every admission poll."""
        if self._mechanism.reset_in_flight or await asyncio.to_thread(self._mechanism.scope_active):
            return
        if chip_state.recovering():  # a chip unbound for its IOMMU mode (I134) is back in a moment
            return
        self.short_count_strikes += 1
        self._mark_bad("short")
        if self.short_count_strikes < 2 or not self._lasted("short") or self._deps.episode_open():
            return
        await asyncio.to_thread(self._deps.note_gone_chips)
        self._deps.health_event("chips_missing", present=present, expected=expected)
        self._deps.mark_device_dirty(
            f"{present} of {expected} chips in sysfs — chips dropped off the PCIe bus", why="heartbeat"
        )
        if log:
            log.error(
                f"{present} of {expected} chips present in sysfs on two consecutive samples — "
                f"{expected - present} chip(s) dropped off the PCIe bus. Holding the device."
            )

    def _remove_settle(self, idx: str, bdf: Optional[str]):
        """The proof a late remove of chip ``idx`` finished (spec 04 I76): its KMD node and its PCI node are gone."""
        gone = getattr(self._deps, "chip_removed", None)
        return None if gone is None else (lambda: gone(idx, bdf))

    async def _detach_chips(self, chips: list, pci: Optional[dict] = None) -> tuple:
        """PCI-remove each chip, every write the one in-flight PCI write (spec 04 I76) and all of them inside one
        DETACH_TIMEOUT_SEC budget (spec 03 I84). Returns ``(removed, stuck)``. A remove still running at the bound gets
        REMOVE_LATE_GRACE_SEC more, and one that returns in it with the chip's nodes gone is removed. One still running
        then, or refused behind an earlier blocked write, latches PCI-wedged and is stuck, and no further chip is
        tried: a hung remove keeps the kernel's remove path busy, so the next write would hang behind it."""
        removed: list = []
        if self._deps.isolate_chip is None:
            return removed, list(chips)
        deadline = time.monotonic() + DETACH_TIMEOUT_SEC
        grace = min(REMOVE_LATE_GRACE_SEC, 3 * DETACH_TIMEOUT_SEC)
        for idx in chips:
            left = deadline - time.monotonic()
            if left <= 0:
                break
            try:
                ok = await PCI_WRITER.write(
                    f"isolate dead chip {idx}",
                    self._deps.isolate_chip,
                    idx,
                    timeout=left,
                    settle=self._remove_settle(idx, (pci or {}).get(idx)),
                    grace=grace,
                )
            except PciWedged:
                self._deps.health_event(
                    "chip_detach_timeout", chip=idx, timeout_sec=DETACH_TIMEOUT_SEC, host_at_risk=True
                )
                break
            if ok:
                removed.append(idx)
        return removed, [i for i in chips if i not in removed]

    async def _kill_refusal(self, stuck: list, others: list, untried: list) -> Optional[str]:
        """Why the valve must not kill anyone, or None (spec 03 I84). Each case leaves a chip that
        is off the bus and still attached, and a holder's fd close would reach it."""
        failed = "detach_failed" if self._deps.isolate_chip is not None else "detach_unavailable"
        if stuck:
            return failed
        if untried:
            # On its first strike or inside the fast cadence's confirm gate: its own valve run
            # detaches it first and then kills.
            return "chip_not_detached"
        if others:
            return failed  # an earlier remove failed; nothing retries it
        if self._mechanism.reset_in_flight or await asyncio.to_thread(self._mechanism.scope_active):
            return "reset_started"  # the reset owns the chips and their holders now
        return None

    async def _stop_pollers_remove_failed(self, attached: list, removed: list, reason: str, log) -> None:
        """Stop and owe the pollers after a remove that failed, timed out or is not wired (spec 03
        I84). A reset that took the chips meanwhile quiesces them itself."""
        if self._mechanism.reset_in_flight or await asyncio.to_thread(self._mechanism.scope_active):
            return
        self.pollers_stopped_for = frozenset(set(attached).union(*self.valve_runs))
        self._deps.health_event("pollers_quiesced_detach_failed", chips=attached, detached=removed, host_at_risk=True)
        await self._deps.set_device_pollers(False, lambda m: log.info(f"DEAD-CHIP {m}") if log else None)
        if self._deps.owe_device_pollers is not None:
            self._deps.owe_device_pollers(reason)

    def aer_stop_offbus(self, chips) -> tuple:
        """Spec 03 I94: which of an AER burst's ``chips`` the latest sample read all-ones, and every
        chip that sample read all-ones. From the ring only, so no device or config-space read; safe
        on the AER watch thread. A sample older than FAST_WINDOW_SEC proves nothing, and all-ones on
        every chip is the blackout check_for_dead_chips never isolates: both give no chips. So does a sample laid to
        a running reset (I131)."""
        try:
            last = self.ring[-1]
        except IndexError:
            return [], []
        sample = last.get("chips") or {}
        if time.time() - last.get("ts", 0) > FAST_WINDOW_SEC:
            return [], []
        ones = sorted((i for i, v in sample.items() if v and v[0] == ALL_ONES), key=int)
        if not ones or len(ones) == len(sample):
            return [], []
        # The sampler may not have judged this sample yet: look for a reset here too.
        now = self._clock()
        if now - self.bad_since.get("reset", now) < RESET_EXCUSE_SEC and (self.reset_excused or _host_resets()):
            return [], []
        return sorted((str(c) for c in chips if str(c) in ones), key=int), ones

    def _to_loop(self, coro) -> None:
        """Run ``coro`` on the sampler's loop, without waiting; with no running loop, here."""
        loop = self.loop
        if loop is not None and not loop.is_closed() and loop.is_running():
            try:
                self.aer_containment = asyncio.run_coroutine_threadsafe(coro, loop)
                return
            except RuntimeError:
                pass
        fut: concurrent.futures.Future = concurrent.futures.Future()
        try:
            fut.set_result(asyncio.run(coro))
        except Exception as e:  # noqa: BLE001 - handed to whoever awaits it
            fut.set_exception(e)
        self.aer_containment = fut

    def _journal_now(self, kind: str, wait: Optional[float] = None, **fields) -> bool:
        """Queue one record for the journal's writer and wait, bounded, for its fsync (I95)."""
        try:
            flush = getattr(self._deps, "health_event_flushed", None)
            if flush is not None:
                return bool(flush(kind, AER_STOP_JOURNAL_WAIT_SEC if wait is None else wait, **fields))
            self._deps.health_event(kind, **fields)
            return True
        except Exception:  # noqa: BLE001 - the journal must not stop the containment
            return False

    def contain_on_thread(
        self,
        chips: list,
        all_ones: list,
        reason: str,
        trigger_at: Optional[float] = None,
        vanished: tuple = (),
        readers: Optional[list] = None,
        pci: Optional[dict] = None,
    ) -> Optional[dict]:
        """Spec 03 I96: contain dead ``chips`` on the calling thread, with no event loop, in order: SIGSTOP the broker's
        readers and every user of the device (the job's process groups, any other holder); mark the chips lost;
        PCI-remove each through the one PCI writer (``vanished`` chips are already gone), all within
        WATCH_HARD_BOUND_SEC of the trigger (I99); the I84 kill, only once every all-ones chip is detached; the hold,
        the pollers and the incident handed to the loop; then the ``chip_contained`` record, fsynced (I95). A remove
        that times out or fails latches PCI-wedged, which asks for the power cycle (spec 04 I76, I65), and kills nobody:
        the stopped stay stopped. A reset or recovery step that owns the chips refuses it (I66). ``readers``: the broker
        readers the caller already stopped. Returns the record, or None when no chip was fresh."""
        deps = self._deps
        log = deps.logger()
        now = time.monotonic()
        t0 = now if trigger_at is None else trigger_at
        wall0 = time.time() - (now - t0)
        isolated = deps.isolated_chips()
        refuse = self._mechanism.reset_in_flight or self.scope_seen or chip_state.recovering()
        with self.claim:
            fresh = [str(i) for i in chips if str(i) not in isolated]
            if fresh and not refuse:
                isolated.update(fresh)
                run = frozenset(set(all_ones) | set(fresh))
                self.valve_runs.append(run)
                self.valve_detaching.update(fresh)
        if not fresh:
            return None
        why = f"chip(s) {','.join(fresh)} dead ({reason})"
        if refuse:
            # The reset's own fence owns the chips (I66); the hold stays.
            row = {"chips": fresh, "reason": "reset_in_flight", "trigger": reason}
            self._to_loop(self._hold_after_refusal(why))
            self._journal_now("check_aer_contain_refused", **row)
            return row
        # 0. Fence, before the first step: no read of the broker's own (a snapshot mid-chip, a
        # heartbeat poll) reaches the chips again, so none holds up their PCI remove (I97).
        self._fence(fresh, f"containment ({reason})")
        try:
            # 1. Stop, before anything that can block: no further read reaches the chips and no fd
            # closes while they are attached (I84). Budget: WATCH_STOP_BUDGET_SEC from the trigger.
            if readers is None:
                stop = getattr(deps, "stop_check_readers_on_aer", None)
                try:
                    readers = stop(why, kill=False) if stop is not None else []
                except Exception:  # noqa: BLE001 - a failed stop must not stop the remove
                    readers = []
            users_stop = getattr(deps, "stop_device_users", None)
            try:
                users = users_stop(why) if users_stop is not None else []
            except Exception:  # noqa: BLE001
                users = []
            t_stop = time.monotonic()
            # No blocking I/O between the stop and the remove (I99): the mark's journal line goes
            # through the detached writer and the state file is written after the remove.
            chip_state.mark_lost(fresh, f"dead under the watch ({reason})", self._nodes(fresh), deferred=True)
            pci = dict(pci or {})
            for i in fresh:
                if not pci.get(i) and getattr(deps, "chip_pci_bdf", None) is not None:
                    pci[i] = deps.chip_pci_bdf(i)

            # 1b. The trigger and the stop on disk before the remove (04 I112): a remove that takes the host down
            # still leaves them. Bounded by PRE_REMOVE_RECORD_WAIT_SEC, inside the hard bound; past it the record stays
            # queued and the remove goes ahead.
            self._journal_now(
                "chip_contain_trigger",
                wait=PRE_REMOVE_RECORD_WAIT_SEC,
                chips=fresh,
                trigger=reason,
                readers_stopped=readers,
                users_stopped=users,
                trigger_to_sigstop_s=round(t_stop - t0, 3),
            )

            # 2. Remove: the one PCI writer, all chips inside one bound, WATCH_HARD_BOUND_SEC from the
            # trigger (I99; WATCH_REMOVE_BUDGET_SEC from now when a host stall started us past it).
            # Budget: WATCH_REMOVE_BUDGET_SEC typical. A remove still running at the bound latches.
            removed = [i for i in fresh if i in vanished]
            to_remove = [i for i in fresh if i not in vanished]
            stuck: list = []
            skipped = bool(to_remove) and PCI_WRITER.latched
            if to_remove and (getattr(deps, "isolate_chip", None) is None or PCI_WRITER.latched):
                # A write blocked in the kernel (spec 04 I76): a remove would queue behind it. No
                # remove, no kill; the power cycle the latch asked for is the recovery.
                stuck = list(to_remove)
            else:
                deadline = max(t0 + WATCH_HARD_BOUND_SEC, time.monotonic() + WATCH_REMOVE_BUDGET_SEC)
                grace = min(REMOVE_LATE_GRACE_SEC, 3 * (deadline - time.monotonic()))
                for n, idx in enumerate(to_remove):
                    left = deadline - time.monotonic()
                    ok = False
                    if left > 0:
                        try:
                            ok = PCI_WRITER.write_sync(
                                f"isolate dead chip {idx}",
                                deps.isolate_chip,
                                idx,
                                timeout=left,
                                loop=self.loop,
                                settle=self._remove_settle(idx, pci.get(idx)),
                                grace=grace,
                            )
                        except PciWedged:
                            stuck = list(to_remove[n:])
                            break
                        except Exception:  # noqa: BLE001 - a failed remove is a failed remove
                            ok = False
                    if not ok:
                        # The chip stays attached and off the bus: only the power cycle recovers it.
                        PCI_WRITER.latch(
                            f"isolate dead chip {idx}: remove failed", self.loop, context="dead-chip watch"
                        )
                        stuck = list(to_remove[n:])
                        break
                    removed.append(idx)
            t_remove = time.monotonic()
            self.valve_removed.update(removed)
            self.valve_detaching.difference_update(fresh)
            chip_state.publish()

            # 3. The I84 kill: only with every chip any run or the latest sample read all-ones detached.
            seen = set(fresh).union(set(all_ones), *list(self.valve_runs), self.last_sample_all_ones)
            gone = set(removed) | (self.valve_removed & isolated)
            others = sorted((i for i in seen if i not in gone), key=int)
            untried = [i for i in others if i not in isolated or i in self.valve_detaching]
            if stuck:
                refused = "detach_failed" if getattr(deps, "isolate_chip", None) is not None else "detach_unavailable"
            elif untried:
                refused = "chip_not_detached"
            elif others:
                refused = "detach_failed"
            elif self._mechanism.reset_in_flight:
                refused = "reset_started"
            else:
                refused = None
            killed: list = []
            survivors: list = []
            signal_holders = getattr(deps, "signal_device_holders", None)
            if not refused and signal_holders is not None:
                try:
                    killed, survivors = signal_holders(why, users)
                except Exception:  # noqa: BLE001 - the hold below still stands
                    killed, survivors = [], []
            t_kill = time.monotonic()
        finally:
            self.valve_detaching.difference_update(fresh)
            if run in self.valve_runs:
                self.valve_runs.remove(run)

        # 4. Held: the hold, the pollers, the job record and the release wait are the loop's state, so
        # they go to the loop; a blocked loop admits nothing meanwhile, since admission runs on it.
        self._to_loop(
            self._after_thread_containment(
                fresh, removed, stuck, others, untried, refused, killed, survivors, pci, why, skipped
            )
        )
        row = {
            "path": "watch",
            "chips": fresh,
            "trigger": reason,
            "vanished": [i for i in fresh if i in vanished],
            "trigger_ts": round(wall0, 3),
            "sigstop_ts": round(wall0 + (t_stop - t0), 3),
            "remove_ts": round(wall0 + (t_remove - t0), 3),
            "trigger_to_sigstop_s": round(t_stop - t0, 3),
            "trigger_to_remove_s": round(t_remove - t0, 3),
            "trigger_to_kill_s": round(t_kill - t0, 3),
            **_first_evidence(fresh, wall0, wall0 + (t_remove - t0)),
            "removed": not stuck,
            "removed_chips": removed,
            "stuck": stuck,
            "readers_stopped": readers,
            "users_stopped": users,
            "killed": len(killed),
            "kill_refused": refused,
            "pci_wedged": PCI_WRITER.latched,
            "pci": pci,
        }
        # 5. The record, on disk before this returns (I95).
        flushed = self._journal_now("chip_contained", **row)
        if log:
            log.error(
                f"DEAD-CHIP WATCH {why}: stopped in {row['trigger_to_sigstop_s']}s, "
                + (
                    f"removed in {row['trigger_to_remove_s']}s"
                    if not stuck
                    else f"remove of {stuck} failed, PCI-wedged, power cycle requested"
                )
                + (f"; stopped users {users}" if users else "")
                + f"; killed {len(killed)}"
                + (f", kill refused ({refused})" if refused else "")
                + "; hold kept"
            )
            if not flushed:
                log.error(f"DEAD-CHIP WATCH record not on disk within {AER_STOP_JOURNAL_WAIT_SEC:g}s")
        return row

    async def _hold_after_refusal(self, why: str) -> None:
        log = self._deps.logger()
        if log:
            log.error(f"DEAD-CHIP WATCH containment refused, a reset owns the chips — {why}; holding the device")
        self._deps.mark_device_dirty(why, why="heartbeat")

    async def _after_thread_containment(
        self, fresh, removed, stuck, others, untried, refused, killed, survivors, pci, reason, skipped=False
    ) -> None:
        """The loop's half of :meth:`contain_on_thread`: the same hold, poller and incident steps as
        :meth:`isolate_dead_chips` after its kill."""
        log = self._deps.logger()
        if skipped:
            self._deps.health_event("chip_isolation_skipped", chips=stuck, reason=PCI_WRITER.reason, host_at_risk=True)
            chip_state.seal(stuck, "isolation skipped, PCI-wedged")
        elif stuck:
            self._deps.health_event("chip_isolation_incomplete", stuck=stuck, removed=removed, host_at_risk=True)
            chip_state.seal(stuck, "PCI remove failed")
        self._deps.health_event("chip_isolated", chips=removed)
        if refused:
            self._deps.health_event(
                "chip_dead_kill_refused",
                reason=refused,
                chips=stuck or others,
                detached=removed,
                host_at_risk=refused in ("detach_failed", "detach_unavailable"),
            )
        else:
            record = getattr(self._deps, "record_holders_killed", None)
            if record is not None:
                record(reason, killed, survivors)
            await self._deps.set_device_pollers(False, lambda m: log.info(f"DEAD-CHIP {m}") if log else None)
            if self._deps.owe_device_pollers is not None:
                self._deps.owe_device_pollers(reason)
        self._deps.mark_device_dirty(f"chip(s) {','.join(fresh)} fell off the PCIe bus", why="heartbeat")
        if refused and self._deps.note_kill_refused is not None:
            self._deps.note_kill_refused(refused, stuck or others)
        if refused in ("detach_failed", "detach_unavailable") and not untried:
            await self._stop_pollers_remove_failed(stuck or others, removed, reason, log)
        await asyncio.to_thread(
            self._deps.capture_incident,
            "chip_dead",
            job=self._deps.episode_job(),
            trace=list(self.ring),
            evidence={"dead": fresh, "removed": removed},
        )
        pids = [k["pid"] for k in killed if isinstance(k.get("pid"), int)]
        await self._finish_holder_release(fresh, removed, killed, pids if self._deps.wait_device_released else [], pci)

    async def isolate_dead_chips(self, dead: list) -> None:
        """Cut chips that have left the PCIe bus out of the kernel, immediately.

        Every other chip that any valve run in flight or the latest sample read all-ones (``valve_runs``,
        ``last_sample_all_ones``) and that is not removed keeps every holder alive (spec 03 I84, I94).

        This does NOT take the device lock, and that is deliberate. Every other device operation waits its turn because
        two of them at once is dangerous; this one cannot wait, because the danger is the waiting. From the moment a
        chip starts returning all-ones the host has perhaps a couple of minutes before some core stalls on a read that
        never completes and the machine is gone — and the thing holding the lock may be the very fabric check that is
        hung on the dead chip. Removing the endpoint is what makes further MMIO to it impossible; nothing else can, and
        nothing else matters until it is done.

        A job holding the device will fault when its mapping disappears. It was already lost — its chip is gone — and a
        failed job is a far better outcome than a reboot that destroys every other tenant's work as well."""
        log = self._deps.logger()
        t0 = time.monotonic()
        wall0 = time.time()
        isolated_chips = self._deps.isolated_chips()
        with self.claim:
            fresh = [i for i in dead if i not in isolated_chips]
            if not fresh:
                return
            isolated_chips.update(fresh)
        self.valve_removed.difference_update(fresh)
        # Fenced before anything else (I97): none of the broker's own reads holds up the remove.
        self._fence(fresh, "isolating")

        if PCI_WRITER.latched:
            # Spec 04 I76: a PCI write is blocked in the kernel. A remove would only queue behind it on the same lock
            # (or start a second blocked thread), and killing a holder or stopping a poller of a chip that is off the
            # bus but still attached makes the driver touch that chip on the fd close. So skip the chip: no remove, no
            # kill; the device is held and the power cycle, already requested by the latch, is the recovery.
            if log:
                log.error(
                    f"DEAD CHIP(S) {fresh}: isolation skipped, PCI-wedged ({PCI_WRITER.reason}); "
                    f"holding the device for the power cycle"
                )
            self._deps.health_event("chip_isolation_skipped", chips=fresh, reason=PCI_WRITER.reason, host_at_risk=True)
            # Spec 03 I66: still attached, so no decision read reaches it either; the power cycle heals it.
            chip_state.seal(fresh, "isolation skipped, PCI-wedged")
            self._deps.mark_device_dirty(f"chip(s) {','.join(fresh)} fell off the PCIe bus", why="heartbeat")
            return

        # Spec 03 I86: stop the broker's own readers of the mesh (the fabric check)
        # first, before the remove's up to DETACH_TIMEOUT_SEC: a SIGSTOP issues no further read and
        # closes no fd, so it is safe while the chip is still attached; the kill below still ends them.
        freeze = getattr(self._deps, "freeze_device_readers", None)
        # Spec 03 I99: no fsync between the stop and the remove; the journal's writer thread does it.
        journal = getattr(self._deps, "health_event_detached", None) or self._deps.health_event
        stopped: list = []
        if freeze is not None:
            try:
                stopped = freeze(f"chip(s) {','.join(fresh)} fell off the PCIe bus")
            except Exception:  # noqa: BLE001 - a failed stop must not stop the remove
                stopped = []
        t_stop = time.monotonic()
        if stopped:
            journal("device_readers_stopped", chips=fresh, readers=stopped)

        if log:
            log.error(
                f"DEAD CHIP(S) {fresh}: all reads return 0xFFFFFFFF — the chip has left "
                f"the PCIe bus. Isolating NOW; every further access risks a core stall "
                f"that reboots the host."
            )
        # Read the PCI addresses now: once removed, a chip's sysfs link is gone and resolves to none,
        # and the stuck-holder check after the kill matches BAR mappings by them (spec 04 I77).
        pci = {i: self._deps.chip_pci_bdf(i) for i in fresh}
        journal("chip_dead", chips=fresh, pci=pci)

        # Detach first, then kill (spec 03 I84). The PCI remove is the only step that marks the
        # driver's device detached, and tt-kmd's fd-close path sends the chip a power-state message
        # unless it is: killing a holder of a chip still attached makes the kernel itself reach the
        # off-bus chip. A stopped poller closes its fd the same way, so it waits for the detach too.
        self.valve_detaching.update(fresh)
        try:
            removed, stuck = await self._detach_chips(fresh, pci)
        finally:
            self.valve_detaching.difference_update(fresh)
        t_remove = time.monotonic()
        self.valve_removed.update(removed)
        chip_state.publish()
        if stuck:
            # A dead chip that could not be removed is still on the bus and still
            # MMIO-reachable — the host is NOT out of danger, whatever the removed ones did.
            # isolate_chip journals each failure; say so at the decision layer too instead of
            # the blanket "out of danger" below, which claimed a safety the valve did not
            # deliver.
            if log:
                log.error(
                    f"DEAD CHIP(S) {stuck} could NOT be removed from the kernel — they "
                    f"remain on the bus and MMIO-reachable; the host is STILL at risk of "
                    f"a core stall that reboots it. Removed only {removed}."
                )
            self._deps.health_event("chip_isolation_incomplete", stuck=stuck, removed=removed, host_at_risk=True)
            # Spec 03 I66: nothing reads a chip whose remove failed again, not even a decision read; the
            # hold's ladder (or the power cycle a timed-out remove latched) is its recovery.
            chip_state.seal(stuck, "PCI remove failed")
        elif log:
            log.error(
                f"DEAD CHIP(S) {removed} removed from the kernel — the host is out of "
                f"danger; the mesh is short {len(removed)} chip(s) until recovery"
            )
        self._deps.health_event("chip_isolated", chips=removed)

        # Then whoever still has the device open, and the pollers: tt-telemetry reads every chip in
        # a loop, and on a dead one it segfaults and systemd restarts it straight back into the
        # same read. An older driver leaves a userspace mapping of a removed chip in place, so a
        # holder could still read the dead BAR through it; these processes are already lost — the
        # chip under them is gone — and a dead job is a far better outcome than a lost host.
        reason = f"chip(s) {','.join(fresh)} left the PCIe bus"
        # Read after the remove's await: another run may have started or ended meanwhile (I94).
        seen = set(dead).union(*self.valve_runs, self.last_sample_all_ones)
        gone = set(removed) | (self.valve_removed & isolated_chips)
        others = sorted((i for i in seen if i not in gone), key=int)
        # One another run is still removing counts as untried: that run kills after its own remove.
        untried = [i for i in others if i not in isolated_chips or i in self.valve_detaching]
        refused = await self._kill_refusal(stuck, others, untried)
        killed: list = []
        if refused:
            if log:
                log.error(
                    f"DEAD-CHIP holders NOT killed ({refused}): closing their fds would make the "
                    f"driver touch a chip that is not detached. The hold and its bounded recovery "
                    f"decide — {reason}"
                )
            self._deps.health_event(
                "chip_dead_kill_refused",
                reason=refused,
                chips=stuck or others,
                detached=removed,
                host_at_risk=refused in ("detach_failed", "detach_unavailable"),
            )
        else:
            killed = await self._deps.kill_device_holders(reason) or []
            await self._deps.set_device_pollers(False, lambda m: log.info(f"DEAD-CHIP {m}") if log else None)
            # No reset pairs this stop with a restore, and an idle relift may close the episode without one: owe the
            # restart, so the next close to HEALTHY (a passing full check) starts them.
            if self._deps.owe_device_pollers is not None:
                self._deps.owe_device_pollers(reason)
        t_kill = time.monotonic()
        # The same containment record as the watch's (spec 03 I96), from the sampler's path.
        self._deps.health_event(
            "chip_contained",
            path="sampler",
            chips=fresh,
            trigger="all-ones sample",
            trigger_ts=round(wall0, 3),
            sigstop_ts=round(wall0 + (t_stop - t0), 3),
            remove_ts=round(wall0 + (t_remove - t0), 3),
            trigger_to_sigstop_s=round(t_stop - t0, 3),
            trigger_to_remove_s=round(t_remove - t0, 3),
            trigger_to_kill_s=round(t_kill - t0, 3),
            **_first_evidence(fresh, wall0, wall0 + (t_remove - t0)),
            removed=not stuck,
            removed_chips=removed,
            stuck=stuck,
            readers_stopped=stopped,
            killed=len(killed),
            kill_refused=refused,
            pci_wedged=PCI_WRITER.latched,
            pci=pci,
        )

        # Held from here, before any wait (spec 03 I19): the release wait below must not leave the
        # device admissible while a killed holder still sits in the driver.
        self._deps.mark_device_dirty(f"chip(s) {','.join(fresh)} fell off the PCIe bus", why="heartbeat")
        if refused and self._deps.note_kill_refused is not None:
            # After the hold opened: the holders left alive are recorded against it, so the 10-min bound
            # sends them to the host rung rather than reading them as tenants (spec 04 I76).
            self._deps.note_kill_refused(refused, stuck or others)
        if refused in ("detach_failed", "detach_unavailable") and not untried:
            # Every chip on the sample was tried and one stays attached (spec 03 I84). Left running,
            # the pollers read it until the hold's first reset, and each crash-restart closes and
            # reopens their fds on it; stopped now, each fd closes once and systemd does not restart
            # a unit stopped on request. After the hold is marked, so its timing is unchanged.
            await self._stop_pollers_remove_failed(stuck or others, removed, reason, log)
        await asyncio.to_thread(
            self._deps.capture_incident,
            "chip_dead",
            job=self._deps.episode_job(),
            trace=list(self.ring),
            evidence={"dead": fresh, "removed": removed},
        )

        # A SIGKILLed holder can sit in the driver's release for seconds after the signal, its
        # device fds still open. Wait for the killed pids to let go, or the bound to pass (spec 03
        # I19, 01 I67), before any rung re-enumerates PCI under them: the pending wait fences every
        # reset. The wait runs off this loop: the sampler keeps checking the other chips and keeps
        # driving the hold deadline (the 10-min ladder) meanwhile. One already gone costs one scan.
        pids = [k["pid"] for k in killed if isinstance(k.get("pid"), int)]
        if self._deps.wait_device_released is not None and pids:
            task = asyncio.create_task(self._detached_holder_release(fresh, removed, killed, pids, pci))
            self.isolations.add(task)
            task.add_done_callback(self.isolations.discard)
            return
        await self._finish_holder_release(fresh, removed, killed, [], pci)

    async def _detached_holder_release(self, fresh: list, removed: list, killed: list, pids: list, pci: dict) -> None:
        try:
            await self._finish_holder_release(fresh, removed, killed, pids, pci)
        except Exception as e:  # noqa: BLE001 - off the loop, nothing else would log it
            log = self._deps.logger()
            if log:
                log.error(f"DEAD-CHIP holder release wait for chip(s) {fresh} failed: {e}")

    async def _finish_holder_release(self, fresh: list, removed: list, killed: list, pids: list, pci: dict) -> None:
        """The release wait for ``pids`` (none: no wait), then the stuck-holder record (spec 04 I77) with the chips' PCI
        addresses ``pci``, read before the removal. The device is already dirty, so it stays held until recovery's reset
        and full post-reset check, fabric included, pass."""
        log = self._deps.logger()
        if pids:
            lingering = sorted(await self._deps.wait_device_released(pids))
            if lingering:
                if log:
                    log.error(f"DEAD-CHIP killed holder(s) {lingering} still hold the device at the release bound")
                self._deps.health_event("dead_chip_holders_lingering", chips=fresh, pids=lingering)

        # A killed holder that is still alive past the bound is stuck in the kernel, most often reading the dead BAR
        # (state D) — it never acts on its SIGKILL. Name it, page, and fence every rung that would re-enumerate PCI
        # under it (spec 04 I77); the broker's bounded escalation takes the host rung if it outlives its budget.
        note = self._deps.note_stuck_holders
        if note is None or not killed:
            return
        bdfs = tuple(b for b in (pci.get(i) for i in fresh) if isinstance(b, str) and ":" in b)
        stuck_holders = await asyncio.to_thread(note, list(fresh), list(killed), bdfs)
        if stuck_holders and log:
            log.error(
                f"DEAD CHIP(S) {removed} removed from the kernel, but killed holder(s) "
                f"{stuck_holders} are stuck on them in the kernel — the host is STILL at "
                f"risk; no rung re-enumerates PCI until they are gone (spec 04 I77)"
            )


def kernel_log_since(since: float) -> str:
    """The kernel log since ``since`` (epoch seconds), from journald, bounded by KMD_LOG_TIMEOUT_SEC; "" when unread."""
    argv = ["journalctl", "-k", f"--since=@{max(0, int(since))}", "--no-pager", "-q", "-o", "short"]
    try:
        out = subprocess.run(
            argv, capture_output=True, text=True, timeout=KMD_LOG_TIMEOUT_SEC, stdin=subprocess.DEVNULL
        )
    except (OSError, subprocess.SubprocessError):
        return ""
    return (out.stdout or "") if out.returncode == 0 else ""


def _host_resets() -> dict:
    """``{pid: argv}`` of the chip resets running on the host, whoever started them (link_guard imports this module)."""
    from tt_device_mcp.link_guard import resets_running

    return resets_running()


class KmdArcReads:
    """The kernel-log reads for tt-kmd ARC failure lines, each on its own thread so a slow journal never stalls the
    1 s link watch."""

    def __init__(self, read) -> None:
        self._read = read  # since -> the kernel log's text since then
        self._thread: Optional[threading.Thread] = None
        self._started: Optional[float] = None  # caller's clock
        self._result: tuple = (None, "")  # (since, text) of the newest read

    def failures(self, since: float, now: float) -> dict:
        """``{address (lower case): line}`` from the newest read whose window starts at ``since``. Starts a read when
        none runs and the last started KMD_LOG_READ_SEC ago or covered another window, and waits at most
        KMD_LOG_WAIT_SEC for it."""
        running = self._thread is not None and self._thread.is_alive()
        stale = self._started is None or now - self._started >= KMD_LOG_READ_SEC
        same = self._result[0] is not None and abs(self._result[0] - since) <= KMD_WINDOW_SLACK_SEC
        if not running and (stale or not same):
            self._started = now
            self._thread = threading.Thread(target=self._run, args=(since,), name="link-watch-kmd", daemon=True)
            self._thread.start()
            self._thread.join(KMD_LOG_WAIT_SEC)
        read_since, text = self._result
        if read_since is None or abs(read_since - since) > KMD_WINDOW_SLACK_SEC:
            return {}
        failed: dict = {}
        for m in KMD_ARC_FAILURE.finditer(text):
            failed.setdefault(m.group(1).lower(), m.group(2))
        return failed

    def _run(self, since: float) -> None:
        try:
            self._result = (since, self._read(since) or "")
        except Exception:  # noqa: BLE001 - a failed read is no evidence
            self._result = (since, "")


class CheckAerWatch:
    """Spec 03 I92, I94, I96: the always-on dead-chip watch, off the event loop.

    A dedicated thread, not the sampler's loop task: on the hosts this guards, the loop itself was
    seen blocked for 12 s and then 48 s inside a journal fsync during the very storm it had to stop,
    so a watch on the loop would wait on the I/O the storm slows. Every LINK_WATCH_SEC, whatever runs
    (idle, a tenant's job, the broker's own check), it reads link_signals (kernel memory only, no
    device open): the AER counters on every chip's path, kept for the last AER_STOP_WINDOW_SEC (plus
    AER_STOP_WINDOW_SLACK_SEC for the polls' own time), and the KMD node list.

    A trigger is a rise of AER_STOP_COUNT or more on one function on a chip's path, or a chip node
    that vanished outside any reset (a chip the broker removed or marked lost is not one). On a
    trigger the chip is dead when its node is gone, when the sampler's latest sample read it all-ones
    (I94's ring rule), or, each behind its constant, when one config read of its vendor ID answers
    all-ones (WATCH_CONFIG_CONFIRM) or its root port's DLLLA reads 0 (WATCH_DLLLA). Dead chips that
    are not every chip are contained right here, on this thread (``sampler.contain_on_thread``,
    I96): every user stopped, the remove, then the kill. Every chip dead is the blackout that goes
    to the direct power cycle (spec 04 I37 class C): the watch leaves it to the sampler and the gate.
    A burst with no dead chip stops only the broker's own check readers, SIGSTOP then SIGKILL (I92),
    never a tenant. While a reset or recovery step owns the chips (I66), and for
    POST_STEP_AER_QUIET_SEC after, a read only moves the baselines. A stop record is fsynced before
    poll_once returns, within AER_STOP_JOURNAL_WAIT_SEC (I95). Never raises out of its thread."""

    def __init__(self, deps: "RecoveryDeps", mechanism: "RecoveryMechanism", sampler: "TelemetrySampler") -> None:
        self._deps = deps
        self._mechanism = mechanism
        self._sampler = sampler
        self._clock = time.monotonic
        # (clock, {bdf: total AER count}, {bdf: per-class AER counts}) reads, oldest first,
        # at most the window long. Spec 03 I118: the per-class counters split a rise into its
        # corrected and uncorrectable parts.
        self._reads: deque = deque()
        self._step_seen_at: Optional[float] = None
        # The KMD node list and each chip's path at the last read (None before the first).
        self._nodes: Optional[set] = None
        self._paths: dict = {}
        self._halt = threading.Event()
        self.thread: Optional[threading.Thread] = None
        # The chips on whose path the last burst rose, for the stop's containment (I94).
        self.last_chips: list = []
        # Readers an I92 stop left SIGSTOPped, not killed, while a burst chip was still attached:
        # {"chips", "reason", "since" (wall), "at" (watch clock), "readers"}; resolved by a later poll
        # within PENDING_STOP_CAP_SEC, or dropped once its readers are gone or a reset step starts (I92).
        self.pending_stop: Optional[dict] = None
        # Spec 03 I118: the fabric check's AER pause latch, set on a chip endpoint's corrected-AER rise
        # at the AER_RAMP_PAUSE_COUNT threshold (below the I92 stop) or a root port's link-noise rise at
        # AER_RAMP_PAUSE_ROOT_NOISE_COUNT while the check runs. The check's abort closure polls it: the
        # first hit SIGSTOPs the open's process group, a burst past the budget or while already paused aborts
        # the run. {"why": str, "at": clock}
        self.ramp_pause: Optional[dict] = None
        # Spec 03 I131: each chip whose link is below speed, with the wall time it was first seen so (the episode), and
        # the ones of those already logged as not contained, and the kernel-log reads.
        self._slow_since: dict = {}
        # The wall time of the last tick that laid a slow link to a chip reset the broker did not start, and per chip of
        # the first such tick since it was last seen at speed or beating.
        self._reset_seen = 0.0
        self._excused_since: dict = {}
        self._slow_logged: set = set()
        self._all_slow_logged = False
        self._kmd = KmdArcReads(lambda since: self.kernel_log_since(since))
        # The confirm reads, one each per trigger chip (I96), and I131's port speed and kernel-log reads; replaced in tests.
        from tt_device_mcp.health import config_vendor_id, link_active, link_below_speed, load_link_baseline

        self.config_vendor_id = config_vendor_id
        self.link_active = link_active
        self.link_below_speed = link_below_speed
        self.link_baseline = load_link_baseline
        self.kernel_log_since = kernel_log_since

    def start(self) -> None:
        if self.thread is None or not self.thread.is_alive():
            self._halt.clear()
            self.thread = threading.Thread(target=self._run, name="check-aer-watch", daemon=True)
            self.thread.start()

    def stop(self) -> None:
        self._halt.set()

    def armed(self) -> tuple:
        """Spec 03 I96: whether the watch runs, for the broker's startup line. ``(True, fields)`` with
        the chips one link_signals read sees (kernel memory only, as on every tick), else
        ``(False, reason)``: no link_signals read here, a thread that is not running, or a read that
        fails or lists no chip. Only reports: never starts, stops or changes the watch. Never raises."""
        try:
            read = getattr(self._deps, "link_signals", None)
            if read is None:
                return False, "no link_signals read on this broker (unsupported)"
            if self.thread is None or not self.thread.is_alive():
                return False, "its thread is not running"
            chips = (read() or {}).get("chips") or ()
            if not chips:
                return False, "the driver lists no chip to watch"
            return True, {
                "chips": len(chips),
                "interval_sec": LINK_WATCH_SEC,
                "config_confirm": WATCH_CONFIG_CONFIRM,
                "dllla": WATCH_DLLLA,
            }
        except Exception as exc:  # noqa: BLE001 - a report must never stop the broker's start
            return False, f"its first read failed: {exc}"

    def _run(self) -> None:
        while not self._halt.wait(LINK_WATCH_SEC):
            try:
                self.poll_once()
            except Exception:  # noqa: BLE001 - the watch must outlive any one bad read
                continue

    def _owned(self) -> bool:
        """A reset or recovery step owns the chips now (I66)."""
        return bool(self._mechanism.reset_in_flight or self._sampler.scope_seen or chip_state.recovering())

    def _excused(self, now: float) -> bool:
        """A reset or recovery step owns the chips, or ended under POST_STEP_AER_QUIET_SEC ago (I66)."""
        if self._owned():
            self._step_seen_at = now
            return True
        return self._step_seen_at is not None and now - self._step_seen_at <= POST_STEP_AER_QUIET_SEC

    def burst(self, sig: dict, now: float, checking: bool = False) -> Optional[str]:
        """Fold one link_signals read in: the burst on a chip's path it completes, as a reason, or None. While the
        broker's own check runs (``checking``), AER_CHECK_ROOT_STOP_COUNT on a chip's root port is enough."""
        aer = sig.get("aer") or {}
        kinds = sig.get("aer_kind") or {}
        noise = sig.get("aer_noise") or {}
        while self._reads and now - self._reads[0][0] > AER_STOP_WINDOW_SEC + AER_STOP_WINDOW_SLACK_SEC:
            self._reads.popleft()
        paths = sig.get("paths") or {}
        roots = {path[-1] for path in paths.values() if path and len(path) > 1} if checking else set()
        hits = {}
        pause_hits = {}
        first = now
        for bdf in sorted({b for path in paths.values() for b in (path or ())}):
            v = aer.get(bdf)
            # The oldest read in the window that carries the function: both its total and its
            # per-class counters, so a rise splits into corrected and uncorrectable parts.
            base = kbase = nbase = None
            for _, r, k, nz in self._reads:
                if r.get(bdf) is not None:
                    base, kbase, nbase = r[bdf], (k or {}).get(bdf), (nz or {}).get(bdf)
                    break
            if v is None or base is None:
                continue
            need = AER_CHECK_ROOT_STOP_COUNT if bdf in roots else AER_STOP_COUNT
            if v - base < need:
                # Spec 03 I118: an endpoint's corrected-only rise below the stop count is the only
                # counted rise the AER pause guard acts on; every rise I92 stopped on before still stops.
                now_k = kinds.get(bdf)
                if (
                    checking
                    and bdf not in roots
                    and v - base >= AER_RAMP_PAUSE_COUNT
                    and isinstance(kbase, dict)
                    and isinstance(now_k, dict)
                    and (now_k.get("nonfatal", 0) + now_k.get("fatal", 0))
                    - (kbase.get("nonfatal", 0) + kbase.get("fatal", 0))
                    == 0
                ):
                    pause_hits[bdf] = v - base
                elif (
                    checking
                    and bdf in roots
                    and nbase is not None
                    and noise.get(bdf) is not None
                    and noise[bdf] - nbase >= AER_RAMP_PAUSE_ROOT_NOISE_COUNT
                ):
                    # No counted record on this root port (I92 would have stopped): its link-noise rows rose.
                    pause_hits[bdf] = noise[bdf] - nbase
                continue
            hits[bdf] = v - base
            # The first read in the window that counted the rise: the burst's first evidence.
            rose = next((t for t, r, _, _ in self._reads if (r.get(bdf) or base) > base), now)
            first = min(first, rose)
        self._reads.append((now, aer, kinds, noise))
        if not hits:
            if not pause_hits:
                # Spec 03 I118: the rise stopped — the AER pause latch clears with it.
                self.ramp_pause = None
            elif self.ramp_pause is None:
                # The latch keeps its first "at" while the same burst continues: the check's
                # abort closure reads a moved "at" as a *new* burst (an abort), so a burst
                # still inside its window must not look like one.
                rose = ", ".join(f"{b} +{n}" for b, n in pause_hits.items())
                if pause_hits.keys() & roots:
                    what = "link-noise rise on a chip's root port"
                else:
                    what = "corrected-AER rise on a chip endpoint"
                self.ramp_pause = {
                    "why": f"{what} ({rose} in {AER_STOP_WINDOW_SEC:g}s)",
                    "at": now,
                }
            return None
        self.ramp_pause = None
        chips = sorted((c for c, path in paths.items() if set(path or ()) & set(hits)), key=int)
        self.last_chips = chips
        chip_state.note_evidence(chips, "aer_burst", time.time() - (now - first))
        rose = ", ".join(f"{b} +{n}" for b, n in hits.items())
        if not any(n >= AER_STOP_COUNT for n in hits.values()):
            return f"{AER_RISE_REASON} {', '.join(chips)} ({rose}) during the broker's check"
        return f"{AER_BURST_REASON} {', '.join(chips)} ({rose} in {AER_STOP_WINDOW_SEC:g}s)"

    def _vanished(self, nodes: set) -> list:
        """Chip nodes gone since the last read that the broker did not take out itself."""
        if self._nodes is None:
            return []
        try:
            isolated = set(self._deps.isolated_chips())
        except Exception:  # noqa: BLE001
            isolated = set()
        return sorted((c for c in self._nodes - nodes if c not in isolated and not chip_state.is_lost(c)), key=int)

    def _confirmed(self, chips: list) -> list:
        """The trigger chips the opt-in config reads prove off the bus (I96): one vendor-ID read of the
        chip, and its root port's DLLLA, each only behind its constant."""
        dead = []
        for c in chips:
            path = self._paths.get(c) or []
            if WATCH_CONFIG_CONFIRM and path and self.config_vendor_id(path[0]) == 0xFFFF:
                dead.append(c)
            elif WATCH_DLLLA and len(path) > 1 and self.link_active(path[-1]) is False:
                dead.append(c)
        return dead

    def poll_once(self) -> Optional[str]:
        """One watch read. Returns the reason when it stopped readers or contained a chip, else None."""
        read = getattr(self._deps, "link_signals", None)
        # Every tick notes a step: no sysfs read is needed for that.
        self._excused(self._clock())
        if read is None:
            return None
        sig = read() or {}
        # The trigger read's time for the latency budget, on the clock contain_on_thread measures with;
        # ``now`` is the burst window's clock.
        read_at = time.monotonic()
        now = self._clock()
        nodes = {str(c) for c in sig.get("chips") or ()}
        if self._excused(now):
            if self.pending_stop is not None:
                # A reset or recovery step owns the chips: it ends their readers itself. The stop's
                # pids are not kept past it, so no later check run is ever killed for it (I92).
                self._drop_pending("a reset or recovery step owns the chips")
            # The step's own errors and node churn: the read after it is the baseline (I66).
            self._reads.clear()
            self._reads.append((now, sig.get("aer") or {}, sig.get("aer_kind") or {}, sig.get("aer_noise") or {}))
            self._nodes = nodes
            self._paths.update(sig.get("paths") or {})
            if self._owned():
                return None
            # The step has ended: its first tick is I131's read right after the reset, before the settle.
            slow = self._slow_silent(nodes, self._clock())
            if not slow or self._scope_running():
                return None
            trigger = self._slow_trigger(slow)
            readers_fn = getattr(self._deps, "broker_check_readers", None)
            stop = getattr(self._deps, "stop_check_readers_on_aer", None)
            checking = bool(readers_fn is not None and stop is not None and readers_fn())
            self._contain(sorted(slow, key=int), [], trigger, read_at, checking, stop)
            return trigger
        vanished = self._vanished(nodes)
        known = (self._nodes or set()) | nodes
        self._nodes = nodes
        vanished_pend: list = []
        if self.pending_stop is not None:
            if vanished:
                # A chip node that vanished is contained below (I96), its kill after the remove; a
                # pending stop left on other chips still attached resolves on a later poll. Its readers
                # stay held until that containment is done.
                if set(self.pending_stop.get("chips") or ()) <= set(vanished):
                    vanished_pend = list(self.pending_stop.get("readers") or [])
                    self.pending_stop = None
            else:
                done = self._resolve_pending(nodes, read_at, now)
                if done is not None:
                    return done
        readers_fn = getattr(self._deps, "broker_check_readers", None)
        stop = getattr(self._deps, "stop_check_readers_on_aer", None)
        checking = bool(readers_fn is not None and stop is not None and readers_fn())
        if not checking:
            # Spec 03 I118: no broker check is running; a latch from a finished check must not
            # leak into the next one.
            self.ramp_pause = None
        reason = self.burst(sig, now, checking=checking)
        # A vanished chip's path is read from before it went (its sysfs link is gone with it).
        pci = {c: (self._paths.get(c) or [None])[0] for c in vanished}
        self._paths.update(sig.get("paths") or {})
        # Spec 03 I131: the port speed reads, on every tick outside a step.
        slow = self._slow_silent(nodes, now)
        # A burst or a vanished chip is handled first, with no wait on a scope listing; a slow chip waits a tick.
        if slow and (reason or vanished or self._scope_running()):
            slow = {}
        if reason is None and not vanished and not slow:
            return None
        if reason:
            trigger = reason
        elif vanished:
            trigger = f"chip node(s) {', '.join(vanished)} vanished from the driver"
        else:
            trigger = self._slow_trigger(slow)
        chips = list(self.last_chips) if reason else []
        offbus, all_ones = self._sampler.aer_stop_offbus(chips)
        dead = set(offbus) | set(vanished) | set(self._confirmed([c for c in chips if c not in offbus]))
        # Every chip off the bus is the blackout for the direct power cycle (I131 never names every chip).
        blackout = bool(dead) and dead >= known
        dead |= set(slow)
        if dead and not blackout:
            # Contained here, on this thread (I96): stop, remove, kill, hold, record.
            stopped, contained = self._contain(
                sorted(dead, key=int), all_ones, trigger, read_at, checking, stop, vanished, pci, vanished_pend
            )
        elif checking and reason:
            # No dead chip (or the blackout the gate takes to the power cycle): the broker's own check readers only
            # (I92); no tenant is touched. SIGSTOP, and SIGKILL only once no burst chip is attached: a killed reader's
            # fd close makes the driver reach a chip that may be off the bus (I84). Without that proof the readers stay
            # stopped until a later poll shows the chips detached, proven off the bus (contained) or answering again.
            attached = self._attached(chips, nodes)
            stopped = stop(reason, kill=not offbus and not attached)
            if attached:
                # Fenced after the stop (04 I112): the sampler's own reads stay off the chips under the port that
                # counted until a probe read answers, the chip is contained or a reset step ends (I97).
                self._sampler._fence(attached, f"AER on their path during the broker's check ({reason})", unread=True)
            if attached and not offbus:
                self.pending_stop = {
                    "chips": attached,
                    "reason": reason,
                    "since": time.time(),
                    "at": now,
                    "readers": stopped,
                }
                self._hold(stopped)
            contained = []
        else:
            # Idle or a tenant's job, no dead chip: nothing to stop; I79 on the sampler arms the fast
            # cadence on the same counters.
            if vanished or blackout:
                self._journal_flushed(
                    "chip_watch_trigger", trigger=trigger, chips=sorted(dead or vanished, key=int), blackout=blackout
                )
            self._reads.clear()
            return None
        self._reads.clear()
        if not checking:
            return trigger
        fields = {"reason": trigger, "chips": chips, "stopped": stopped, "offbus": offbus, "contained": contained}
        # The record is on disk before the stop returns (I95), bounded: a host lost right after the stop still shows it.
        flushed = self._journal_flushed("check_aer_stop", **fields)
        log = self._deps.logger()
        if log:
            then = f"contained dead chip(s) {contained} before any kill" if contained else "no verdict"
            log.error(f"AER WATCH {trigger} during the broker's own check — stopped {stopped}; {then}, hold kept")
            if not flushed:
                log.error(f"AER WATCH stop record not on disk within {AER_STOP_JOURNAL_WAIT_SEC:g}s")
        return trigger

    def _contain(
        self,
        dead: list,
        all_ones: list,
        trigger: str,
        read_at: float,
        checking: bool,
        stop,
        vanished: tuple = (),
        pci: Optional[dict] = None,
        vanished_pend: Optional[list] = None,
    ) -> tuple:
        """Stop, remove, kill, hold, record (I96): the readers stopped and the chips contained."""
        stopped = stop(trigger, kill=False) if checking else None
        self._hold(stopped)
        try:
            row = self._sampler.contain_on_thread(
                dead,
                sorted(set(all_ones) | set(dead), key=int),
                trigger,
                trigger_at=read_at,
                vanished=tuple(vanished),
                readers=stopped,
                pci=pci or {},
            )
        finally:
            self._release(stopped)
            self._release(vanished_pend or [])
        stopped = stopped if stopped is not None else (row or {}).get("readers_stopped") or []
        return stopped, (row or {}).get("chips") or []

    @staticmethod
    def _slow_trigger(slow: dict) -> str:
        chips = sorted(slow, key=int)
        return f"{SLOW_LINK_REASON} {', '.join(chips)} ({'; '.join(f'{c}: {slow[c]}' for c in chips)})"

    def _scope_running(self) -> bool:
        """A reset scope still cycles the chips after the broker stopped waiting for it (``reset_in_flight`` already
        clear, ``scope_seen`` not yet set): no slow chip is contained under it."""
        try:
            return bool(self._mechanism.scope_active())
        except Exception:  # noqa: BLE001 - the next tick asks again
            return True

    def _slow_silent(self, nodes: set, now: float) -> dict:
        """Spec 03 I131: ``{chip: why}`` for every chip whose link trained down to WATCH_SLOW_LINK_GTS and whose ARC
        heartbeat stopped, or {} when that is every chip. Reads only the port above each chip and kernel memory. Any
        other slow link is logged once per episode and never contained. Never raises: a failed read leaves the tick's
        other triggers to run."""
        try:
            return self._judge_slow(nodes, now)
        except Exception:  # noqa: BLE001 - the watch's AER and node triggers must still run this tick
            return {}

    def _judge_slow(self, nodes: set, now: float) -> dict:
        try:
            banked = self.link_baseline()
        except Exception:  # noqa: BLE001 - a missing bank leaves the port's caps to judge
            banked = {}
        slow: dict = {}
        gen1: set = set()
        for c in sorted(nodes, key=int):
            path = self._paths.get(c) or []
            # A fenced chip is unread on purpose (its readings are placeholders, no decision rests on them): the AER
            # stop or the off-bus rule owns it.
            if len(path) < 2 or chip_state.is_lost(c) or chip_state.is_fenced(c):
                continue
            try:
                speed, why = self.link_below_speed(path[0], path[1], banked)
            except Exception:  # noqa: BLE001 - an unreadable port is no evidence
                speed, why = None, ""
            if why:
                slow[c] = why
                if speed <= WATCH_SLOW_LINK_GTS:
                    gen1.add(c)
        for c in [c for c in self._slow_since if c not in slow]:
            del self._slow_since[c]
            self._excused_since.pop(c, None)
            self._slow_logged.discard(c)
        if not slow:
            self._all_slow_logged = False
            return {}
        wall = time.time()
        for c in slow:
            self._slow_since.setdefault(c, wall)
        ended = chip_state.step_ended_at()
        # Only samples inside the window speak: a ring the sampler stopped filling is no evidence either way.
        since = max(wall - BEAT_FRESH_SEC, wall - (time.monotonic() - ended) if ended is not None else 0.0)
        # A chip reset the broker did not start (a job's own tt-smi) takes the links down and brings them back a few at a
        # time: while it runs a slow link is not judged, for RESET_EXCUSE_SEC at most, and after it only samples taken
        # since count.
        excused: set = set()
        if gen1 and _host_resets():
            excused = {c for c in gen1 if wall - self._excused_since.setdefault(c, wall) < RESET_EXCUSE_SEC}
            gen1 -= excused
            if excused:
                self._reset_seen = wall
        else:
            since = max(since, self._reset_seen)
        beats = {c: self._beat_stopped(c, since) for c in gen1}
        for c in gen1:
            if beats[c] == "":
                self._excused_since.pop(c, None)
        # The kernel log speaks only for a chip the sampler has no two fresh samples of: a heartbeat the sampler sees
        # advancing beats any driver line from while the ARC was still starting.
        unsampled = {c: self._paths[c][0] for c in gen1 if beats[c] is None}
        kmd = self._kmd_arc_failed(unsampled, wall, now) if unsampled else {}
        out: dict = {}
        alive: dict = {}
        for c, why in slow.items():
            silent = c in gen1 and (beats[c] or kmd.get(c, ""))
            if silent:
                out[c] = f"link {why}, {silent}"
            elif c not in self._slow_logged:
                alive[c] = why
        log = self._deps.logger()
        if out and set(out) | excused >= nodes:
            # Every chip at once is no one chip's link: the sampler and the gate own it, and a whole-tray or all-chips
            # drop its direct power cycle.
            if not self._all_slow_logged and log:
                log.warning(f"LINK WATCH every chip's link slow with its heartbeat stopped (none contained): {out}")
            self._all_slow_logged = True
            out = {}
        else:
            self._all_slow_logged = False
        if alive:
            self._slow_logged |= set(alive)
            emit = getattr(self._deps, "health_event_detached", None)
            if emit is not None:
                try:
                    emit("chip_link_slow", chips=sorted(alive, key=int), why=alive, contained=False)
                except Exception:  # noqa: BLE001 - a record must not stop the watch
                    pass
            if log:
                log.warning(f"LINK WATCH link below speed, not contained: {alive}")
        return out

    def _beat_stopped(self, chip: str, since: float) -> Optional[str]:
        """What the sampler's last two samples of ``chip`` since ``since`` (wall) show: why its ARC heartbeat stopped
        (not read on both, or the same value on both), "" when it advanced, None with fewer than two samples."""
        beats = []
        for row in list(self._sampler.ring):
            vals = (row.get("chips") or {}).get(chip)
            if (row.get("ts") or 0.0) > since and vals is not None:
                beats.append(vals[0] if vals else None)
        if len(beats) < 2:
            return None
        if all(not isinstance(b, int) or b == ALL_ONES for b in beats[-2:]):
            return "its heartbeat not read on the sampler's last two samples"
        if beats[-2] == beats[-1]:
            return f"its heartbeat stood at {beats[-1]} on the sampler's last two samples"
        return ""

    def _kmd_arc_failed(self, bdfs: dict, wall: float, now: float) -> dict:
        """``{chip: why}`` for the chips in ``bdfs`` (``{chip: address}``) a tt-kmd ARC failure line names, from the
        newest kernel-log read covering this episode (KmdArcReads)."""
        from tt_device_mcp.health import LAST_ENDED

        mono = time.monotonic()
        anchor = wall - (mono - max(LAST_ENDED.reset_start, LAST_ENDED.broker_start))
        since = float(int(max(anchor, self._reset_seen, min(self._slow_since[c] for c in bdfs) - KMD_LOG_LOOKBACK_SEC)))
        failed = self._kmd.failures(since, now)
        return {c: f"tt-kmd logged '{failed[b.lower()]}' for it" for c, b in bdfs.items() if b.lower() in failed}

    def _journal_flushed(self, kind: str, **fields) -> bool:
        return self._sampler._journal_now(kind, **fields)

    def _attached(self, chips: list, nodes: set) -> list:
        """Of ``chips``, those still attached: a node in the driver the broker did not remove."""
        try:
            isolated = set(self._deps.isolated_chips())
        except Exception:  # noqa: BLE001
            isolated = set()
        removed = self._sampler.valve_removed
        return sorted((str(c) for c in chips if str(c) in nodes and str(c) not in isolated | removed), key=int)

    def _pending_alive(self, pend: dict) -> list:
        """Of the readers ``pend``'s stop left stopped, those still running (same pid and role)."""
        readers_fn = getattr(self._deps, "broker_check_readers", None)
        try:
            running = {(proc.pid, who) for proc, who in (readers_fn() if readers_fn is not None else ())}
        except Exception:  # noqa: BLE001 - unknown: keep the stop
            return list(pend.get("readers") or [])
        return [r for r in pend.get("readers") or [] if (r.get("pid"), r.get("user")) in running]

    def _drop_pending(self, why: str) -> None:
        """Forget a pending stop without signalling anyone, with a ``check_aer_stop_cleared`` record."""
        pend, self.pending_stop = self.pending_stop or {}, None
        self._release(pend.get("readers"))
        self._journal_flushed(
            "check_aer_stop_cleared", reason=pend.get("reason", ""), chips=pend.get("chips") or [], why=why
        )

    @staticmethod
    def _hold(readers) -> None:
        """Keep the readers a stop left SIGSTOPped from their own timeout's SIGKILL (I92)."""
        pids = [r.get("pid") for r in readers or () if isinstance(r, dict)]
        chip_state.hold_readers(pids, time.monotonic() + READER_HOLD_SEC)

    def _release(self, readers) -> None:
        """The stop that held ``readers`` is settled; a reader a stop still pending holds stays held."""
        keep = {r.get("pid") for r in (self.pending_stop or {}).get("readers") or () if isinstance(r, dict)}
        chip_state.release_readers(
            [r.get("pid") for r in readers or () if isinstance(r, dict) and r.get("pid") not in keep]
        )

    def _answered_since(self, chips: list, since: float) -> set:
        """The ``chips`` some sample newer than ``since`` read answering (neither all-ones nor None)."""
        seen = set()
        for row in list(self._sampler.ring):
            if row.get("ts", 0) <= since:
                continue
            sample = row.get("chips") or {}
            seen.update(c for c in chips if (sample.get(c) or [ALL_ONES])[0] not in (ALL_ONES, None))
        return seen

    def _resolve_pending(self, nodes: set, read_at: float, now: float) -> Optional[str]:
        """Spec 03 I92: settle readers an earlier stop left SIGSTOPped. Chips proven off the bus by the latest sample
        are contained (stop, remove, then the kill). Once none of the stopped readers still runs, the stop is dropped:
        no reader started after it is ever signalled for it. Once no burst chip is attached, or a sample newer than the
        stop reads every one of them answering, the stopped readers still running are killed. At PENDING_STOP_CAP_SEC
        with neither proof, the chips still attached that no sample newer than the stop read answering are contained
        (the kill after their remove); a chip that answered is never removed. Returns the reason when it acted."""
        pend = self.pending_stop or {}
        chips = list(pend.get("chips") or [])
        offbus, all_ones = self._sampler.aer_stop_offbus(chips)
        if offbus:
            self.pending_stop = None
            try:
                self._sampler.contain_on_thread(
                    offbus,
                    sorted(set(all_ones) | set(offbus), key=int),
                    pend.get("reason", ""),
                    trigger_at=read_at,
                    readers=pend.get("readers") or [],
                )
            finally:
                self._release(pend.get("readers"))
            return pend.get("reason")
        alive = self._pending_alive(pend)
        if not alive:
            self._drop_pending("the stopped readers ended")
            return None
        attached = self._attached(chips, nodes)
        answering = False
        if attached:
            try:
                last = self._sampler.ring[-1]
            except IndexError:
                last = {}
            sample = last.get("chips") or {}
            answering = last.get("ts", 0) > pend.get("since", 0) and all(
                (sample.get(c) or [ALL_ONES])[0] not in (ALL_ONES, None) for c in attached
            )
        if attached and not answering:
            if now - pend.get("at", now) < PENDING_STOP_CAP_SEC:
                return None
            # No proof either way within the bound, chip by chip: a chip that answered in a sample
            # newer than the stop is never removed (a burst on a shared port lists its siblings too).
            answered = self._answered_since(attached, pend.get("since", 0))
            unproven = [c for c in attached if c not in answered]
            if unproven:
                # The remove comes before any kill (I96).
                self.pending_stop = None
                why = (
                    f"{pend.get('reason', '')}: chip(s) {', '.join(unproven)} unproven after {PENDING_STOP_CAP_SEC:g}s"
                )
                try:
                    self._sampler.contain_on_thread(unproven, unproven, why, trigger_at=read_at, readers=alive)
                finally:
                    self._release(pend.get("readers"))
                return why
            answering = True
        self.pending_stop = None
        why = f"{pend.get('reason', '')}: chip(s) {'answering' if attached else 'detached'}"
        kill = getattr(self._deps, "kill_stopped_check_readers", None)
        killed = kill(alive) if kill is not None else []
        self._release(pend.get("readers"))
        self._journal_flushed("check_aer_stop_kill", reason=why, chips=chips, stopped=killed)
        return why
