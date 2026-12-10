# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Whether a broker start may skip its startup fabric check (spec 03 I127).

Pure decision over the health journal: no I/O, no device read, no clock of its own. The broker
restarts itself to apply an update on a running host, usually with an idle device, and the startup
check that follows is a fabric traffic pass on chips nothing has touched since the last pass. When
every fact below holds the broker may release on the cheap reads alone; any fact missing, unreadable
or unexpected is doubt, and doubt runs the full check.

The record is read from rows every build already writes (``gate``, and ``fabric_check_context`` /
``fabric_check_outcome`` where the build writes them), so the install that ships this can use it.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable, Optional

# A pass older than this is not "the last check" any more: aging chips and drift get a full look.
PASS_MAX_AGE_SEC = 24 * 3600.0
# The updater writes its stamp right before it restarts the service; a start further out is no
# update restart (a crash, a hand restart, a boot).
STAMP_WINDOW_SEC = 120.0

# Rows that may sit between the last full pass and this start. Anything else is doubt: a reset, a
# hold, a power cycle, a killed or failed job, a chip fault all write a row outside this list.
_BENIGN = frozenset(
    {
        "device_op_begin",
        "device_op_end",
        "pollers_quiesced",
        "pollers_restarted",
        "dispatch_recheck",
        "fabric_check_context",
        "fabric_check_aer",
        "fabric_start_settle",
        "kill_reset_not_needed",
        "broker_start",
        "startup_hugepages",
        "startup_fabric_hold",
        "startup_fabric_released",
        "startup_check_skipped",
        "queue_restored",
        "queue_restore_expired",
        "dead_chip_watch_armed",
        "offbus_watch_armed",
        "autoupdate_apply",
        "autoupdate_applied_no_restart",
        "post_reset_fabric_settled",
        "device_dirty_cleared",
        "device_released",
        "pcie_aer_delta",
        "post_job_pre_pass_reset",
        "update_job_end_hold_start",
        "update_job_end_hold_end",
        "gate",
        "startup_health",
        "fabric_check_outcome",
        "post_reset_fabric_owed",
    }
)


@dataclass(frozen=True)
class Decision:
    skip: bool
    reason: str
    passed_at: Optional[float] = None
    age_s: Optional[float] = None
    events: dict = field(default_factory=dict)

    def line(self) -> str:
        rec = ""
        if self.passed_at is not None:
            rec = f"; last full pass at {self.passed_at:.0f} ({self.age_s:.0f}s ago), events since: " + (
                ", ".join(f"{k}={v}" for k, v in sorted(self.events.items())) or "none"
            )
        return f"startup check {'skipped' if self.skip else 'ran'}: {self.reason}{rec}"


def load_rows(paths: Iterable[Path]) -> tuple[list[dict], int]:
    """``(rows, unreadable)`` over the journal files, oldest first: the roll, then the current file. A file
    that is missing contributes nothing; a line that is not a JSON object counts as unreadable, because the
    row it hid may be the one that forbids a skip."""
    rows: list[dict] = []
    bad = 0
    for path in paths:
        try:
            with open(path, errors="replace") as fh:
                for line in fh:
                    if not line.strip():
                        continue
                    try:
                        rec = json.loads(line)
                    except ValueError:
                        rec = None
                    if isinstance(rec, dict):
                        rows.append(rec)
                    else:
                        bad += 1
        except OSError:
            continue
    return rows, bad


def read_stamp(path: Path) -> Optional[float]:
    """The updater's last-apply epoch (decimal digits only), or None when missing or not a number."""
    try:
        text = path.read_text().strip()
    except OSError:
        return None
    return float(int(text, 10)) if text.isdigit() else None


def _doubt(reason: str, **kw: Any) -> Decision:
    return Decision(False, reason, **kw)


def _fabric_pass(row: dict) -> bool:
    f = row.get("fabric")
    return (
        isinstance(f, dict)
        and f.get("result") == "pass"
        and not f.get("links_short")
        and not f.get("missing_vs_cabling")
        and not f.get("extra_vs_cabling")
    )


def _gate_green(row: dict) -> bool:
    """A healthy gate row. A non-startup gate that ran no fabric check says so (`result` "none") and is no doubt."""
    f = row.get("fabric")
    ran_none = row.get("phase") != "startup" and isinstance(f, dict) and f.get("result") in ("none", "skipped")
    return row.get("healthy") is True and not row.get("unverified") and (f is None or ran_none or _fabric_pass(row))


def _last_full_pass(rows: list[dict]) -> Optional[tuple[float, float]]:
    """``(passed_at, row_ts)`` of the newest full fabric pass the journal shows: a startup-phase gate
    row (always the forced full check) or a ``fabric_check_outcome`` pass whose context says full."""
    best: Optional[tuple[float, float]] = None
    light: dict[str, bool] = {}
    for r in rows:
        k = r.get("kind")
        if k == "fabric_check_context":
            light[str(r.get("check"))] = bool(r.get("light"))
            continue
        ts = r.get("ts")
        if not isinstance(ts, (int, float)):
            continue
        at: Optional[float] = None
        if k == "gate" and r.get("phase") == "startup" and _gate_green(r) and _fabric_pass(r):
            age = (r.get("fabric") or {}).get("age_s")
            at = ts - (age if isinstance(age, (int, float)) and age >= 0 else 0.0)
        elif k == "fabric_check_outcome" and r.get("outcome") == "pass" and light.get(str(r.get("check"))) is False:
            at = ts
        if at is not None and (best is None or at >= best[0]):
            best = (at, ts)
    return best


def _row_is_benign(r: dict) -> bool:
    k = r.get("kind")
    if k not in _BENIGN:
        return False
    if k == "gate":
        return _gate_green(r)
    if k == "fabric_check_outcome":
        return r.get("outcome") == "pass"
    if k == "pcie_aer_delta":
        return not r.get("chips")
    if k == "post_job_pre_pass_reset":
        return r.get("ran") is False and r.get("job_exit") in (0, None)
    if k == "startup_health":
        return r.get("healthy") is True
    if k == "fabric_check_aer":
        return not r.get("chips") and not r.get("interrupted")
    if k == "post_reset_fabric_owed":
        # Only a start's own debt; a row that names no reset is doubt, not a start.
        return "broker start" in str(r.get("reset", ""))
    if k == "device_released":
        # The release that closes a carried-over hold after the startup gate's own passing check; any other
        # release closes a hold that opened since the pass.
        return str(r.get("why", "")).startswith("carried-over hold released after the startup gate")
    return True


def decide(
    rows: Iterable[dict],
    *,
    now: float,
    boot_wall: float,
    start_wall: float,
    pid: int,
    stamp: Optional[float],
    same_boot: bool,
    expected: int,
    present: int,
    unreadable: int = 0,
) -> Decision:
    """The start-skip decision. ``rows`` are the journal rows, oldest first; ``now`` and ``boot_wall``
    (the host's boot time) and ``start_wall`` (this broker process's start) are wall-clock epochs;
    ``stamp`` is the updater's last-apply epoch, if it is readable."""
    if stamp is None or not (0.0 <= start_wall - stamp <= STAMP_WINDOW_SEC):
        return _doubt("no update restart mark within the last %ds" % STAMP_WINDOW_SEC)
    if not same_boot:
        return _doubt("the host rebooted since the last check")
    if expected <= 0 or present != expected:
        return _doubt(f"chip count {present} of {expected} expected")
    if unreadable:
        return _doubt(f"{unreadable} unreadable line(s) in the health record")
    rows = [r for r in rows if isinstance(r, dict)]
    if any(
        r.get("kind") == "broker_start"
        and r.get("pid") != pid
        and isinstance(r.get("ts"), (int, float))
        and r["ts"] >= stamp
        for r in rows
    ):
        return _doubt("the update mark was already used by an earlier start")
    last = _last_full_pass(rows)
    if last is None:
        return _doubt("no full check pass on record")
    passed_at, row_ts = last
    age = now - passed_at
    ctx = {"passed_at": passed_at, "age_s": age}
    if passed_at < boot_wall:
        return _doubt("the last full pass is from before this boot", **ctx)
    if age < 0 or age > PASS_MAX_AGE_SEC:
        return _doubt("the last full pass is too old", **ctx)
    since = [
        r
        for r in rows
        if isinstance(r.get("ts"), (int, float))
        and r["ts"] > passed_at
        and not (r.get("kind") == "broker_start" and r.get("pid") == pid)
    ]
    for r in since:
        if not _row_is_benign(r):
            return _doubt(f"{r.get('kind')} since the last full pass", **ctx)
    return Decision(True, "update restart on a running host, last full check green, nothing since", passed_at, age)
