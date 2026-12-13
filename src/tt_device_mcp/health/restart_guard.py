# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Whether a broker start follows a device that was healthy or in use, so a failed start check is the broker's
own fault and no reset or power cycle answers it (spec 03 I129).

Pure decision over the health journal and the record the last broker left: no I/O but the marker file helpers, no
device read, no clock of its own. It skips no check (I127 does that): it only says that the chips were fine before
this start, so a check this start fails is a fault of the new broker process, and a reset of chips nothing has
touched cannot heal it. The caller adds the live reads (every expected chip on the bus, every ARC heartbeat
advancing) before it acts on the answer, and drops the guard for good when one fails.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from . import start_skip

# Written when a guarded start's check fails and holds the device; read by the next start on the same boot, so a
# second restart during that hold (the fix arriving, a hand restart) keeps the guard. Cleared when the device is
# released or the guard drops.
MARKER_FILE = "restart-guard.json"

# Written by the broker when its stop signal (SIGTERM from a unit stop or an update restart, SIGINT) arrives, read and
# cleared by the next start. A start that finds none for this boot and was no update restart follows a crash.
CLEAN_STOP_FILE = "clean-stop.json"


@dataclass(frozen=True)
class Guard:
    active: bool
    reason: str
    update: bool = False  # this start follows the updater's own restart (its stamp is fresh and unspent)
    anchor: Optional[float] = None  # the full pass the record rests on

    def line(self) -> str:
        return f"restart guard {'on' if self.active else 'off'}: {self.reason}"


def read_marker(path: Path, boot_id: str) -> Optional[dict]:
    """The marker ``path`` holds when it was written on this boot, else None."""
    try:
        data = json.loads(path.read_text())
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) and boot_id and data.get("boot_id") == boot_id else None


def _write_atomic(path: Path, payload: dict) -> None:
    tmp = path.with_name(path.name + ".tmp")
    try:
        tmp.write_text(json.dumps(payload))
        os.replace(tmp, path)
    except OSError:
        pass


def write_marker(path: Path, boot_id: str, *, build: str, since: float, rollback: bool = False) -> None:
    """Atomic; a failed write only loses the carry-over, never the hold. ``build`` is the build whose check failed;
    ``rollback`` says the updater was asked to replace it."""
    _write_atomic(path, {"boot_id": boot_id, "build": build, "since": since, "rollback": rollback})


def write_clean_stop(path: Path, boot_id: str) -> None:
    """The broker's orderly stop. Atomic; a failed write reads as a crash at the next start, which keeps normal
    recovery."""
    _write_atomic(path, {"boot_id": boot_id})


def clear_marker(path: Path) -> None:
    try:
        path.unlink()
    except OSError:
        pass


def _started_since(rows: list[dict], since: object, pid: int) -> bool:
    """Whether another broker process started after ``since``, so a marker written before it is spent."""
    return not isinstance(since, (int, float)) or any(
        r.get("kind") == "broker_start"
        and r.get("pid") != pid
        and isinstance(r.get("ts"), (int, float))
        and r["ts"] > since
        for r in rows
    )


def decide(
    rows: list[dict],
    *,
    now: float,
    boot_wall: float,
    pid: int,
    stamp: Optional[float],
    same_boot: bool,
    record_healthy: bool,
    clean_stop: bool,
    check_cut_off: bool,
    carried: Optional[dict],
    build: str,
) -> Guard:
    """The guard decision. ``rows`` are the journal rows, oldest first, read strictly; ``now`` (this broker
    process's start) and ``boot_wall`` (the host's boot time) are wall-clock epochs; ``stamp`` is the updater's
    last-apply epoch if readable; ``record_healthy`` is the fsm record the last broker left (healthy and clean);
    ``clean_stop`` says it left its orderly-stop row on this boot (the updater's own restart counts without one); ``check_cut_off`` is an in-flight fabric-check mark
    the last broker left; ``carried`` is the marker a guarded start on this boot left (it outranks the record and the
    row: the device is already held), ``build`` the build now running. Doubt means no guard: every other start keeps
    normal recovery."""
    if not same_boot:
        return Guard(False, "the host rebooted since the last broker ran")
    if carried is not None:
        rolled_back = carried.get("rollback") and carried.get("build") != build
        if rolled_back and not _started_since(rows, carried.get("since"), pid):
            # The updater replaced the build whose check failed: this start is the previous build's own check, and a
            # fail there is no new-build fault any more.
            return Guard(False, "the previous build runs after a rollback")
        if not rolled_back:
            # A second start while the same bad build still runs keeps the rollback request the first one made.
            return Guard(
                True,
                "an earlier start on this boot left the device held under the guard",
                update=bool(carried.get("rollback")),
            )
        # A start of the rolled-back build already followed the marker, and a build from before the guard never clears
        # it: the marker is stale, and this start is judged from the record like any other.
    if not record_healthy:
        return Guard(False, "the last broker left the record unhealthy or dirty")
    update = (
        stamp is not None
        and 0.0 <= now - stamp <= start_skip.STAMP_WINDOW_SEC
        and not any(
            r.get("kind") == "broker_start"
            and r.get("pid") != pid
            and isinstance(r.get("ts"), (int, float))
            and r["ts"] >= stamp
            for r in rows
        )
    )
    if not clean_stop and not update:
        return Guard(False, "the last broker left no orderly-stop row and no update restart is on record (a crash)")
    if check_cut_off:
        return Guard(False, "the last broker was cut off mid fabric check")
    passed_at = start_skip.last_full_pass(rows)
    if passed_at is None:
        return Guard(False, "no full check pass on record")
    if passed_at < boot_wall:
        return Guard(False, "the last full pass is from before this boot")
    doubt = start_skip.doubt_since(rows, passed_at, pid)
    if doubt:
        return Guard(False, doubt, anchor=passed_at)
    return Guard(
        True,
        "the record shows the last full check passed and nothing opened the chips since",
        update=update,
        anchor=passed_at,
    )
