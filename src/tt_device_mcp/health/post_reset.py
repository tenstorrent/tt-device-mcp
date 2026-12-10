# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""The post-reset fabric debt: no reset releases the device until a fabric pass has passed since.

Every reset action (a ``tt-smi -r`` or ``glx_reset`` through ``reset_with_quiesce``, a reset this
broker adopted from a foreign scope, a bridge chip reset, a PCI
rescan) and every broker start marks the debt owed. Only a fabric pass that returns a healthy
verdict settles it; a 77 (the pass could not run) or a failure leaves it owed.

``_clear_device_dirty(verified=True)`` — the one release funnel every path goes through — consults
``blocks_release`` and holds fabric-unverified instead of releasing while the debt is open, so a
path that verified only enum+ARC, read a 77 as healthy, or skipped the fabric pass can no longer
release a reset mesh. There is no switch that turns this off. It does not apply where no fabric
pass can run on this host at all (a single chip, or no fabric check configured): nothing there
could ever settle it, and those hosts have no fabric for a reset to leave unproven.

The between-jobs path is unchanged while nothing is owed: no pass is added to a job boundary that
followed no reset.

The debt also keeps when its newest reset happened, so the gate can let a multi-tray Galaxy settle
(``POST_RESET_SETTLE_SEC`` from that reset) before the full check it owes: a full check started
20-40 s after a mesh reset lost chips there, and each loss cost a power cycle.
"""

from __future__ import annotations

import contextlib
import logging
import os
import time
from typing import Callable, Iterator, Optional

from tt_device_mcp.health.evidence import health_event
from tt_device_mcp.health.monitors import fabric

# How long after a reset a multi-tray Galaxy mesh settles before the full check the debt owes runs
# (spec 04 I32). Full checks started 20-40 s after a mesh reset lost a chip (AER burst, ARC dead
# behind a live link) that only a power cycle brought back; no check started 60 s or more after one did.
POST_RESET_SETTLE_SEC = 90.0

# Spec 03 I120: the idle gap the broker's first fabric pass waits for after its start-up reads closed the chips
# (the eth self-test, the ``tt-smi -s`` snapshot, the eth heartbeat read). A chip reopened within seconds of that
# close fell off the bus at the pass's first open; a full open ~2 min after the last close lost none in ~970. The
# gap counts from the last close, so a start already idle that long waits for nothing. ``TT_DEVICE_MCP_FABRIC_START_SETTLE_SEC``
# overrides it (0 turns the wait off).
FABRIC_START_SETTLE_SEC = 60.0
FABRIC_START_SETTLE_ENV = "TT_DEVICE_MCP_FABRIC_START_SETTLE_SEC"


def fabric_start_settle_sec() -> float:
    """The configured start-up idle gap, read at use: the env value when it is a number >= 0, else the default."""
    raw = os.environ.get(FABRIC_START_SETTLE_ENV, "").strip()
    try:
        return max(0.0, float(raw)) if raw else FABRIC_START_SETTLE_SEC
    except ValueError:
        return FABRIC_START_SETTLE_SEC


class FabricDebt:
    """Process-wide record of the newest reset no healthy fabric pass has followed yet."""

    def __init__(self) -> None:
        self.owed: str = ""
        # Whether any fabric pass has passed since this broker started (spec 04 I29: a boot a 77 host
        # rung brought up has spent that rung until one does).
        self.passed_since_start: bool = False
        # When the newest healthy fabric verdict came in (time.monotonic(), 0.0 for none, or after a failed pass): a
        # hold lifts only on one that is fresh and newer than its latest fault (spec 03 I78).
        self.pass_monotonic: float = 0.0
        # When the newest reset behind the open debt happened (time.monotonic()), 0.0 when unknown or
        # when the debt is no reset (a killed pass): the start of the settle (POST_RESET_SETTLE_SEC).
        self.reset_monotonic: float = 0.0
        # The reset_monotonic whose settle a gate already waited out: one reset is waited for once.
        self.settle_served: float = 0.0
        # The job whose own reset is the only reset behind the open debt ("" when a broker reset is in it
        # too, or nothing is owed), and the wall-clock time of the newest such reset: what a job's
        # fabric-ok marker is judged against (spec 04 I32).
        self.tenant_job: str = ""
        self.tenant_wall: float = 0.0
        self._carry_kept: bool = False
        # Run on every settle (owed -> clear): see add_settle_listener.
        self._settle_listeners: "list[Callable[[], None]]" = []

    def add_settle_listener(self, callback: "Callable[[], None]") -> None:
        """Run ``callback()`` every time a healthy fabric pass settles an owed debt, for the life of
        the process. An operator reset never leaves HEALTHY, so this is the moment its verify passed.
        Must be cheap and thread-safe; a raise is logged and dropped."""
        if callback not in self._settle_listeners:
            self._settle_listeners.append(callback)

    def note_reset(
        self,
        what: str,
        journal: Optional[Callable[..., None]] = None,
        at: Optional[float] = None,
        tenant_job: str = "",
        stamp: bool = True,
    ) -> None:
        """A reset (or a broker start) happened: the fabric is unproven until a pass clears it.
        Journaled on the transition only; a newer reset while owed just renames it. ``journal``
        replaces the synchronous append (spec 03 I92 passes the detached writer). ``at`` is when the
        reset happened (time.monotonic(); default now, 0.0 unknown); the latest one is kept. ``tenant_job`` names
        the running job that reset its own chips: the debt stays that job's only while every reset behind it is. ``stamp`` False leaves the checks' context log
        alone: the funnel stamps the reset where it actually starts, after its refusals."""
        at = time.monotonic() if at is None else at
        if at > 0.0:
            DEVICE_CLOSE_CLOCK.spend()  # a real reset has its own settle (I32): the start-up gap is not added to it
            if stamp:
                LAST_ENDED.note_reset_started(what, at)
        was, self.owed = self.owed, what
        if tenant_job and (not was or self.tenant_job == tenant_job):
            self.tenant_job, self.tenant_wall = tenant_job, time.time()
        else:
            self.tenant_job, self.tenant_wall = "", 0.0
        self.reset_monotonic = max(self.reset_monotonic, at) if was else at
        if not was:
            (journal or health_event)("post_reset_fabric_owed", reset=what)

    def note_reset_ended(self) -> None:
        """The newest reset behind the open debt has just finished: its settle counts from now, not from its start
        (a mesh reset runs ~30-60s). A debt with no reset time (a broker start, a killed pass) stays without one."""
        if self.owed and self.reset_monotonic > 0.0:
            self.reset_monotonic = time.monotonic()

    def settle_left(self, settle_sec: float, now: Optional[float] = None) -> float:
        """Seconds the newest owed reset still has to settle before the full check runs: 0 when
        nothing is owed, its time is unknown, it is older than ``settle_sec``, or a gate already
        waited for it. Never more than ``settle_sec``."""
        if not self.owed or self.reset_monotonic <= 0.0 or self.settle_served == self.reset_monotonic:
            return 0.0
        age = (time.monotonic() if now is None else now) - self.reset_monotonic
        return max(0.0, min(settle_sec, settle_sec - age))

    def note_settle_served(self) -> None:
        """A gate waits out the newest reset's settle now: no later pass waits for it again."""
        self.settle_served = self.reset_monotonic

    def note_fabric_killed(self, what: str, journal: Optional[Callable[..., None]] = None) -> None:
        """A fabric pass was cut short before its verdict (spec 03 I82): no earlier pass vouches for
        the fabric any more, and a fresh pass is owed before a release."""
        self.pass_monotonic = 0.0
        self.note_reset(what, journal, at=0.0)

    def note_fabric(self, ok: Optional[bool], *, light: bool = False) -> None:
        """Fold a fabric verdict in: a light success settles the debt without stamping full-pass freshness."""
        if ok is True:
            self.passed_since_start = True
            if not light:
                self.pass_monotonic = time.monotonic()
        elif ok is False:
            self.pass_monotonic = 0.0
        if ok is True and self.owed:
            health_event("post_reset_fabric_settled", reset=self.owed)
            self.owed = self.tenant_job = ""
            self.tenant_wall = 0.0
            for listener in list(self._settle_listeners):
                try:
                    listener()
                except Exception:  # noqa: BLE001 - a settle hook must never break the verdict
                    logging.getLogger(__name__).exception("fabric settle listener failed")

    @contextlib.contextmanager
    def carried_pass(self) -> Iterator[bool]:
        """Spec 03 I127: stand the last full pass in for the one a start would run, for one hold lift.

        Yields whether the open debt is only the broker start's own (any other owed reset keeps its
        debt, the pass clock stays as it is, and the caller must not lift). While the block runs the
        debt is clear and the pass clock reads fresh. The caller calls ``keep_carry`` once the lift
        happened: only then does the debt stay settled (one ``carried`` row); otherwise it is owed
        again. The pass clock is cleared on the way out, so the freshness rule of every later lift is
        unchanged."""
        only_start = self.owed == "broker start"
        saved = (self.owed, self.tenant_job, self.tenant_wall)
        self._carry_kept = False
        if only_start:
            self.owed = self.tenant_job = ""
            self.tenant_wall = 0.0
            self.pass_monotonic = time.monotonic()
        try:
            yield only_start
        finally:
            if only_start:
                self.pass_monotonic = 0.0
            if only_start and self._carry_kept:
                health_event("post_reset_fabric_settled", reset=saved[0], carried=True)
            elif only_start and not self.owed:
                self.owed, self.tenant_job, self.tenant_wall = saved

    def keep_carry(self) -> None:
        """The lift inside ``carried_pass`` happened: the start's debt stays settled."""
        self._carry_kept = True

    def note_evidence(self, evidence: Optional[dict]) -> None:
        """Fold the fabric verdict of a verify pass's evidence in, when that pass ran one."""
        fab = (evidence or {}).get("fabric")
        if isinstance(fab, dict):
            self.note_fabric(fab.get("ok"), light=bool(fab.get("light", False)))

    def blocks_release(self, expected: int) -> str:
        """The reset that still owes a fabric pass, or "" when a release may proceed."""
        if not self.owed or not self.runs_here(expected):
            return ""
        return self.owed

    @staticmethod
    def runs_here(expected: int) -> bool:
        """Whether a fabric pass can run on this host at all: a mesh (more than one chip) with a fabric
        check configured, and the automatic pass not switched off (spec 03 I119)."""
        return expected > 1 and fabric.auto_enabled() and fabric_check_configured()


def fabric_check_configured() -> bool:
    """Whether a fabric pass can run here at all: ``fabric.build_command`` is not None, read without
    the cache directories that builds as a side effect."""
    return bool(os.environ.get("TT_DEVICE_MCP_FABRIC_CHECK_CMD", "").strip()) or fabric.validator_missing() is None


FABRIC_DEBT = FabricDebt()


class DeviceCloseClock:
    """When the broker last closed the chips, and whether the first fabric pass of this start still waits on it.

    ``note_close`` stamps every close of a broker-side device reader (the eth self-test, the ``tt-smi -s`` snapshot, the
    eth heartbeat read). ``arm`` (once, at broker start) makes the next fabric pass wait out ``startup_wait_left``;
    ``spend`` ends that for the rest of the process, so a pass after a job or a reset never waits here (a reset has its
    own settle, ``POST_RESET_SETTLE_SEC``)."""

    def __init__(self) -> None:
        self.last_close: float = 0.0
        self.armed: bool = False

    def note_close(self) -> None:
        self.last_close = time.monotonic()

    def arm(self) -> None:
        self.armed = True

    def spend(self) -> None:
        self.armed = False

    def startup_wait_left(self, gap_sec: float, now: Optional[float] = None) -> float:
        """Seconds still to wait before the first fabric pass: ``gap_sec`` since the last close, 0 when disarmed, when
        nothing closed yet, or when the box has been idle that long."""
        if not self.armed or self.last_close <= 0.0 or gap_sec <= 0.0:
            return 0.0
        now = time.monotonic() if now is None else now
        return max(0.0, gap_sec - (now - self.last_close))


DEVICE_CLOSE_CLOCK = DeviceCloseClock()


class LastEnded:
    """What ended last before a fabric check, for the context every check logs (spec 03 I126): the newest job and the
    newest reset with the moment each ended, and when this broker started. Read-only bookkeeping: nothing decides on it.

    All times are ``time.monotonic()``. A reset's start is stamped where the reset funnel starts it (``note_reset`` with
    ``stamp=False`` only marks the debt) and its end where the funnel returns; a reset with a start and no later end (a bridge reset, a PCI rescan)
    reports no end, never a guessed one, and still counts as what ran last from its start. ``FABRIC_DEBT`` cannot serve
    here: it clears ``owed`` when a pass settles it and keeps only the newest reset's start, never a job's end."""

    def __init__(self) -> None:
        self.broker_start: float = time.monotonic()
        self.job: str = ""
        self.job_chips: Optional[int] = None
        self.job_end: float = 0.0
        self.reset: str = ""
        self.reset_start: float = 0.0
        self.reset_end: float = 0.0

    def note_job_ended(self, job: str, chips: Optional[int] = None, at: Optional[float] = None) -> None:
        """The job's process stopped (before the gate's check): ``chips`` is how many chips were enumerated then."""
        self.job, self.job_chips = job, chips
        self.job_end = time.monotonic() if at is None else at

    def note_reset_started(self, what: str, at: float) -> None:
        self.reset, self.reset_start = what, at

    def note_reset_ended(self, at: Optional[float] = None) -> None:
        """The newest reset has just finished (its funnel returned); a funnel exit that started none ends nothing."""
        if self.reset_start > self.reset_end:
            self.reset_end = time.monotonic() if at is None else at

    def snapshot(self, now: Optional[float] = None) -> dict:
        """``last`` ("job", "reset" or "broker start": whichever ended last), the job and the reset with the seconds since
        each ended (None when unknown), and the seconds since the chips were last closed (None before any close)."""
        now = time.monotonic() if now is None else now

        def ago(then: float) -> Optional[float]:
            return round(now - then, 1) if then > 0.0 else None

        reset_end = self.reset_end if self.reset_end >= self.reset_start else 0.0
        newest = max(
            (self.job_end, "job"), (reset_end or self.reset_start, "reset"), (self.broker_start, "broker start")
        )
        return {
            "last": newest[1],
            "job": self.job or None,
            "job_chips": self.job_chips,
            "since_job_end_s": ago(self.job_end),
            "reset": self.reset or None,
            "since_reset_end_s": ago(reset_end),
            "since_reset_start_s": ago(self.reset_start),
            "since_broker_start_s": ago(self.broker_start),
            "since_close_s": ago(DEVICE_CLOSE_CLOCK.last_close),
        }


LAST_ENDED = LastEnded()
