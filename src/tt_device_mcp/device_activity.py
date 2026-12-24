# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Whether a held device is doing any work, sampled once a second while a job runs (spec 03 I54).

A job owns the whole device for as long as it runs, so time it spends building, editing or sleeping
is time nobody else can use the device. The status surfaces say so: while the job's processes do no
device work for longer than the threshold, the job's row reads ``DEVICE IDLE for <n>``.

The signals are host-side reads that never touch the device:

* tt-kmd's own list of the pids holding each device (``/proc/driver/tenstorrent/<n>/pids``), or,
  where the driver does not publish it, the open fds of the job's own processes. No job process
  holding a device node means the device is doing no work for this job.
* The CPU time of the job processes that do hold it (``/proc/<pid>/stat``). The runtime drives the
  device from the host and polls for completion, so a holder whose CPU time has not moved is not
  driving it.

AI clock is not used: the runtime raises it when it opens the device and drops it on close, so it
reads "open", not "working". Nothing here opens the device, takes a lock or sends an ioctl.

A read that cannot answer (an unreadable driver record, a holder whose fds cannot be read) is
``unknown``, never idle: an IDLE shown on a device that is working would accuse the wrong person.
"""

from __future__ import annotations

import asyncio
import os
import threading
import time
from datetime import datetime
from typing import Callable, Iterable, Optional

from tt_device_mcp import device_holders, job_reap
from tt_device_mcp.health.monitors import eth

IDLE_LABEL = "DEVICE IDLE"
ACTIVE = "active"
IDLE = "idle"
UNKNOWN = "unknown"

INTERVAL_DEFAULT_SEC = 1.0
IDLE_AFTER_DEFAULT_SEC = 1.0
# A view older than this many intervals means the sampler stopped answering: unknown, not the
# last state it saw, so a stalled read never keeps an IDLE (or an active) on screen.
STALE_INTERVALS = 5


def fmt_dur(seconds: float) -> str:
    """4s, 4m12s, 1h03m: the same shape the CLI's runtime column uses."""
    seconds = max(0, int(seconds))
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m{seconds % 60:02d}s"
    return f"{seconds // 3600}h{(seconds % 3600) // 60:02d}m"


def label(view: dict) -> str:
    """The one line every surface shows: ``DEVICE IDLE for 4m12s``, ``active`` or ``activity unknown``."""
    state = view.get("activity")
    if state == IDLE:
        return f"{IDLE_LABEL} for {fmt_dur(view.get('idle_seconds') or 0)}"
    if state == ACTIVE:
        return ACTIVE
    return "activity unknown"


class ActivityTracker:
    """The idle/active/unknown state machine. No I/O and no clock of its own: each sample is fed
    in with the time it was taken, so the transitions are testable to the millisecond.

    Fed ``True`` (work seen), ``False`` (no work seen) or ``None`` (could not tell). IDLE needs no
    work on every sample for MORE than ``idle_after`` seconds, measured from the first quiet
    sample; one sample with work, or one that could not tell, starts the count over. A gap shorter
    than the threshold therefore reads active, never IDLE.
    """

    def __init__(self, idle_after: float) -> None:
        self.idle_after = idle_after
        self.state = UNKNOWN
        self.why = "not sampled yet"
        self.samples = 0
        self.last_sample_mono: Optional[float] = None
        self._quiet_since_mono: Optional[float] = None
        self._quiet_since_wall: Optional[float] = None
        self._last_quiet_mono: Optional[float] = None
        # Idle time of the episodes already closed; the open one is added on read.
        self._closed_idle_sec = 0.0

    def _close_episode(self) -> None:
        if self.state == IDLE and self._quiet_since_mono is not None and self._last_quiet_mono is not None:
            self._closed_idle_sec += self._last_quiet_mono - self._quiet_since_mono
        self._quiet_since_mono = self._quiet_since_wall = self._last_quiet_mono = None

    def observe(self, working: Optional[bool], now_mono: float, now_wall: float, why: str = "") -> str:
        """Fold in one sample; returns the new state."""
        self.samples += 1
        self.last_sample_mono = now_mono
        self.why = why
        if working is None or working:
            self._close_episode()
            self.state = UNKNOWN if working is None else ACTIVE
            return self.state
        if self._quiet_since_mono is None:
            self._quiet_since_mono, self._quiet_since_wall = now_mono, now_wall
        self._last_quiet_mono = now_mono
        self.state = IDLE if now_mono - self._quiet_since_mono > self.idle_after else ACTIVE
        return self.state

    def idle_seconds(self) -> Optional[float]:
        """How long the current IDLE has lasted, by the last sample (None unless IDLE)."""
        if self.state != IDLE or self._quiet_since_mono is None or self._last_quiet_mono is None:
            return None
        return self._last_quiet_mono - self._quiet_since_mono

    def idle_total_sec(self) -> float:
        """Every IDLE episode so far, the open one included."""
        return self._closed_idle_sec + (self.idle_seconds() or 0.0)

    def view(self, now_mono: float, interval: float) -> dict:
        """The machine-readable status. Stale (no sample for STALE_INTERVALS intervals) reads
        unknown: the sampler is not answering, so the last state is no longer evidence."""
        state, why = self.state, self.why
        if self.last_sample_mono is None or now_mono - self.last_sample_mono > STALE_INTERVALS * interval:
            state = UNKNOWN
            why = why if self.last_sample_mono is None else "sampler has not answered"
        idle_seconds = self.idle_seconds() if state == IDLE else None
        idle_since = None
        if idle_seconds is not None and self._quiet_since_wall is not None:
            idle_since = datetime.fromtimestamp(self._quiet_since_wall).isoformat()
        view = {
            "activity": state,
            "activity_why": why,
            "idle_since": idle_since,
            "idle_seconds": round(idle_seconds, 1) if idle_seconds is not None else None,
            "idle_total_sec": round(self.idle_total_sec(), 1),
            "idle_after_sec": self.idle_after,
        }
        view["activity_label"] = label(view)
        return view


TT_METAL_LIB = "libtt_metal.so"


def _layout_at(root: str, tree: str) -> Optional[str]:
    """The go_messages layout class of ``tree`` as the process whose root is ``root`` (``/proc/<pid>/root``) names it. A
    symlink resolves from the broker's own root and mounts, so for a process with others (a container) a path with one in
    it is refused; so is any path with ``..``, which can leave that root."""
    if ".." in tree.split("/"):
        return None
    own_view = os.path.samestat(os.stat(root), os.stat("/")) and (
        os.readlink(f"{os.path.dirname(root)}/ns/mnt") == os.readlink("/proc/self/ns/mnt")
    )
    if not own_view:
        at = root
        for part in os.path.join(tree, eth.DEV_MSGS_HEADER).strip("/").split("/"):
            at = f"{at}/{part}"
            if os.path.islink(at):
                return None
    return eth.classify_core_state_layout(root + tree)


def _process_layout(pid: int) -> tuple[bool, Optional[str]]:
    """Whether ``pid`` runs tt-metal (it maps ``libtt_metal.so``, or its maps cannot be read), and the go_messages layout
    class of the tree it runs from: the tree around the mapped library, else the one the process's own environment
    names, as tt-metal reads it (a build kept outside its tree)."""
    maps = job_reap._read_leftover(pid, "maps")
    if not maps:  # an exiting process reads empty: it may have run tt-metal
        return True, None
    paths = {parts[5] for parts in (line.split(None, 5) for line in maps.splitlines()) if len(parts) == 6}
    libs = [p for p in paths if os.path.basename(p).startswith(TT_METAL_LIB)]
    if not libs:
        return False, None
    root = f"{job_reap.LEFTOVER_PROC_DIR}/{pid}/root"
    try:
        # <tree>/build*/lib/ or <tree>/build*/tt_metal/ holds the library; no further up, where another tree may be.
        layouts = {_layout_at(root, os.path.dirname(os.path.dirname(os.path.dirname(p)))) for p in libs}
        if layouts == {None}:
            environ = (job_reap._read_leftover(pid, "environ") or "").split("\0")
            env = dict(e.split("=", 1) for e in environ if "=" in e)
            home = env.get("TT_METAL_RUNTIME_ROOT") or env.get("TT_METAL_HOME") or ""
            layouts = {_layout_at(root, home) if home.startswith("/") else None}
    except OSError:  # the process is gone, or its root may not be read
        return True, None
    return True, layouts.pop() if len(layouts) == 1 else None


class JobActivitySource:
    """One read per call: is the job rooted at ``pid`` / ``scope`` / ``tag`` driving the device?

    Returns ``(working, why)`` with working True, False or None (could not tell). Read-only: it
    reads /proc and the driver's pid record, and never opens the device. Membership is the same
    rule the end-of-job sweep uses (``job_reap.job_processes``): the job's process group, session,
    scope or tag, and their descendants.
    """

    def __init__(self, pid: Optional[int], scope: Optional[str] = None, tag: Optional[str] = None) -> None:
        self.pid = pid
        self.scope = scope
        self.tag = tag
        self._prev_cpu: Optional[dict] = None
        # The chips the job's processes were seen holding, over every sample so far; the record is only
        # usable (``opened_chips()``) when every sample that saw a holder could say which chips it held.
        self._opened: set = set()
        self._opened_blind = False
        # Per holder (pid, start time) that runs tt-metal: the layout class of its tree, None while not known.
        self._layouts: dict = {}
        self._layout_reads: dict = {}
        # A sample that could not see every holder: one of them may have run from another tree.
        self._layout_blind = False
        self._sampled_at: Optional[float] = None  # when the last sample began

    def _is_member(self, p: int) -> bool:
        if p in (os.getpid(), 0, 1):
            return False
        info = job_reap._read_stat(p)
        if info is None:
            return False
        if self.pid and (p == self.pid or info.pgid == self.pid or info.sid == self.pid):
            return True
        if self.pid and device_holders.descends_from(p, self.pid):
            return True
        if self.scope and job_reap._in_scope(p, self.scope):
            return True
        return bool(self.tag and job_reap._has_tag(p, self.tag))

    def job_holders(self) -> Optional[list]:
        """The job's pids that hold a device node; None when that cannot be known."""
        driver = device_holders._driver_holder_pids()
        if driver is not None:
            pids, complete = driver
            self._layout_blind |= not complete
            members = sorted(p for p in pids if self._is_member(p))
            if members or complete:
                return members
            return None  # a device's record was unreadable: a job holder may hide there
        held, blind = [], False
        for p in job_reap.job_processes(self.pid, self.scope, self.tag):
            holds = job_reap._holds_device(p)
            if holds is None:
                blind = True
                info = job_reap._read_stat(p)
                # One that has exited since the listing is no unseen holder: any job that forks has those.
                self._layout_blind |= info is not None and info.state != "Z"
            elif holds:
                held.append(p)
        if held:
            return sorted(held)
        return None if blind else []

    def _note_chips(self, holders: list) -> None:
        """Fold the chips ``holders`` hold into the job's opened set, from the driver's own per-chip record (a host
        read, no device access); a record that is missing or incomplete makes the set unknown."""
        held = device_holders._driver_holder_map()
        if held is None or not held[1]:
            self._opened_blind = True
            return
        mine = set(holders)
        self._opened.update(idx for idx, pids in held[0].items() if mine & pids)

    def opened_chips(self) -> Optional[frozenset]:
        """The kernel chip indices the job was seen holding, or None when that cannot be told: no sample saw a holder,
        or one saw a holder it could not place on a chip. A job that held a chip for less than one sample interval
        may be missing from it."""
        if self._opened_blind or not self._opened:
            return None
        return frozenset(self._opened)

    def _note_layouts(self, holders: Iterable[tuple]) -> None:
        """Read the tt-metal tree of each holder whose layout is not known yet, each on its own daemon thread: a maps read
        can wait on the process's mm lock and a header on a dead mount, and neither may delay a sample."""

        def read(key: tuple) -> None:
            runs_tt_metal, layout = _process_layout(key[0])
            if runs_tt_metal:
                self._layouts[key] = layout
            else:
                self._layouts.pop(key, None)  # it may still load the library: the next sample looks again

        for key in holders:
            running = self._layout_reads.get(key)
            if self._layouts.get(key) or (running is not None and running.is_alive()):
                continue
            self._layouts[key] = None
            self._layout_reads[key] = t = threading.Thread(target=read, args=(key,), daemon=True)
            t.start()

    def _sampling_stalled(self) -> bool:
        limit = STALE_INTERVALS * INTERVAL_DEFAULT_SEC
        return self._sampled_at is not None and time.monotonic() - self._sampled_at > limit

    def core_layout(self) -> Optional[str]:
        """The one go_messages layout class (spec 03 I123) of the trees the job's device-holding processes ran from, or
        None when none was seen, one could not be told, two differ or the samples stalled."""
        if self._layout_blind or self._sampling_stalled():
            return None
        layouts = set(self._layouts.copy().values())
        return layouts.pop() if len(layouts) == 1 else None

    def __call__(self) -> tuple:
        self._layout_blind |= self._sampling_stalled()
        self._sampled_at = time.monotonic()
        holders = self.job_holders()
        if holders:
            self._note_chips(holders)
        if holders is None:
            self._prev_cpu = None
            return None, "device holders unreadable"
        if not holders:
            self._prev_cpu = None
            return False, "no job process holds the device"
        cpu = {}
        for p in holders:
            read = device_holders.read_proc_cpu(p)
            if read is not None:
                ticks, start = read
                cpu[(p, start)] = ticks
        # A holder gone before its start time was read: known only if an earlier sample saw it.
        self._layout_blind |= bool(set(holders) - {p for p, _ in (*cpu, *self._layouts.copy())})
        self._note_layouts(cpu)
        prev, self._prev_cpu = self._prev_cpu, cpu
        if not cpu:
            return None, "device holders exited mid-read"
        n = len(cpu)
        # The first sight of a holder has nothing to compare against: it counts as work.
        if prev is None or any(prev.get(k) != v for k, v in cpu.items()):
            return True, f"{n} job process(es) hold the device and are running"
        return False, f"{n} job process(es) hold the device with no CPU time"


class DeviceActivitySampler:
    """Runs ``source`` every ``interval`` seconds into an :class:`ActivityTracker` until stopped.

    One per running job: started when the job's process is live, stopped (cancelled, never
    awaited) when it exits, so it neither outlives the job nor adds a second to the between-jobs
    path. Each read runs off the event loop; a read that raises counts as unknown.
    """

    def __init__(
        self,
        source: Callable[[], tuple],
        *,
        interval: Optional[float] = None,
        idle_after: Optional[float] = None,
        clock: Callable[[], float] = time.monotonic,
        wall: Callable[[], float] = time.time,
        sleep: Callable = asyncio.sleep,
    ) -> None:
        self.source = source
        self.interval = INTERVAL_DEFAULT_SEC if interval is None else interval
        self.tracker = ActivityTracker(IDLE_AFTER_DEFAULT_SEC if idle_after is None else idle_after)
        self._clock = clock
        self._wall = wall
        self._sleep = sleep
        self.task: Optional[asyncio.Task] = None

    def start(self) -> None:
        if self.task is None or self.task.done():
            self.task = asyncio.create_task(self.run())

    def sample_once(self, working: Optional[bool], why: str) -> str:
        return self.tracker.observe(working, self._clock(), self._wall(), why)

    async def run(self) -> None:
        while True:
            began = self._clock()
            try:
                working, why = await asyncio.to_thread(self.source)
            except Exception as e:  # noqa: BLE001 - a status read must never end the job's sampler
                working, why = None, f"sample failed: {type(e).__name__}"
            self.sample_once(working, why)
            await self._sleep(max(0.0, self.interval - (self._clock() - began)))

    def view(self) -> dict:
        return self.tracker.view(self._clock(), self.interval)

    def stop(self) -> dict:
        """Cancel the loop (it is not awaited) and return the final view."""
        if self.task is not None and not self.task.done():
            self.task.cancel()
        return self.view()
