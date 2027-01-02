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

from dataclasses import dataclass
from pathlib import Path
from typing import Optional

# A pass older than this is not "the last check" any more: aging chips and drift get a full look.
PASS_MAX_AGE_SEC = 24 * 3600.0
# The reason the broker writes on the ``device_released`` row that closes a carried-over hold after the
# startup gate's own passing check; the one release that is no doubt (see ``_row_is_benign``).
CARRIED_HOLD_RELEASED_WHY = "carried-over hold released after the startup gate"
# The updater writes its stamp right before it restarts the service; a start further out is no
# update restart (a crash, a hand restart, a boot).
STAMP_WINDOW_SEC = 120.0

# Rows that may sit between the last full pass and this start. Anything else is doubt: a reset, a
# hold, a power cycle, a killed or failed job, a chip fault all write a row outside this list.
_BENIGN = frozenset(
    {
        "device_op_begin",
        "device_op_end",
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
        # A job end quiesces the host's device pollers for the post-job gate and starts them again, and a
        # job queued behind the updater's dispatch hold says it waits. Neither opens a chip. The fault
        # paths that also stop pollers (a dead or hung chip, a cut in-flight reader) write their own rows.
        "pollers_quiesced",
        "pollers_restarted",
        "dispatch_hold_wait",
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

    def line(self) -> str:
        rec = ""
        if self.passed_at is not None:
            rec = f"; last full pass at {self.passed_at:.0f} ({self.age_s:.0f}s ago)"
        return f"startup check {'skipped' if self.skip else 'ran'}: {self.reason}{rec}"


def read_stamp(path: Path) -> Optional[float]:
    """The updater's last-apply epoch (decimal digits only), or None when missing or not a number."""
    try:
        text = path.read_text().strip()
    except OSError:
        return None
    return float(int(text, 10)) if text.isdigit() else None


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


def last_full_pass(rows: list[dict]) -> Optional[float]:
    """When the newest full fabric pass the journal shows passed (the I127 record, shared with the restart guard of
    spec 03 I129): a startup-phase gate
    row (always the forced full check) or a ``fabric_check_outcome`` pass. A check whose ``fabric_check_context``
    says ``light`` (journals of an earlier build that ran a reduced pass) is no full pass."""
    best: Optional[float] = None
    light: set[str] = set()
    for r in rows:
        k = r.get("kind")
        if k == "fabric_check_context":
            if r.get("light") is True:
                light.add(str(r.get("check")))
            continue
        ts = r.get("ts")
        if not isinstance(ts, (int, float)):
            continue
        at: Optional[float] = None
        if k == "gate" and r.get("phase") == "startup" and _gate_green(r) and _fabric_pass(r):
            age = (r.get("fabric") or {}).get("age_s")
            at = ts - (age if isinstance(age, (int, float)) and age >= 0 else 0.0)
        elif k == "fabric_check_outcome" and r.get("outcome") == "pass" and str(r.get("check")) not in light:
            at = ts
        if at is not None and (best is None or at >= best):
            best = at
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
        return str(r.get("why", "")).startswith(CARRIED_HOLD_RELEASED_WHY)
    return True


def started_since(rows: list[dict], t: float, pid: int, *, inclusive: bool = False) -> bool:
    """Whether a broker_start row from a process other than ``pid`` carries a time after ``t`` (at ``t`` too when
    ``inclusive``): another start followed it."""
    return any(
        r.get("kind") == "broker_start"
        and r.get("pid") != pid
        and isinstance(r.get("ts"), (int, float))
        and (r["ts"] >= t if inclusive else r["ts"] > t)
        for r in rows
    )


def doubt_since(rows: list[dict], passed_at: float, pid: int) -> str:
    """Why the journal rows after ``passed_at`` cast doubt on the chips ("" when every one opens no chip): a row
    without a readable time, or the first row kind that is not on the allow-list. ``pid`` is this broker's own
    start row, which is no doubt."""
    for r in rows:
        ts = r.get("ts")
        if not isinstance(ts, (int, float)):
            return f"{r.get('kind')} row without a readable time"
        if ts <= passed_at or (r.get("kind") == "broker_start" and r.get("pid") == pid):
            continue
        if not _row_is_benign(r):
            return f"{r.get('kind')} since the last full pass"
    return ""


def decide(
    rows: list[dict],
    *,
    now: float,
    boot_wall: float,
    pid: int,
    stamp: Optional[float],
    same_boot: bool,
    expected: int,
    present: int,
) -> Decision:
    """The start-skip decision. ``rows`` are the journal rows, oldest first, read strictly; ``now`` (this
    broker process's start) and ``boot_wall`` (the host's boot time) are wall-clock epochs; ``stamp`` is the
    updater's last-apply epoch, if it is readable."""
    if stamp is None or not (0.0 <= now - stamp <= STAMP_WINDOW_SEC):
        return Decision(False, "no update restart mark within the last %ds" % STAMP_WINDOW_SEC)
    if not same_boot:
        return Decision(False, "the host rebooted since the last check")
    if expected <= 0 or present != expected:
        return Decision(False, f"chip count {present} of {expected} expected")
    if started_since(rows, stamp, pid, inclusive=True):
        return Decision(False, "the update mark was already used by an earlier start")
    passed_at = last_full_pass(rows)
    if passed_at is None:
        return Decision(False, "no full check pass on record")
    age = now - passed_at
    ctx = {"passed_at": passed_at, "age_s": age}
    if passed_at < boot_wall:
        return Decision(False, "the last full pass is from before this boot", **ctx)
    if age < 0 or age > PASS_MAX_AGE_SEC:
        return Decision(False, "the last full pass is too old", **ctx)
    doubt = doubt_since(rows, passed_at, pid)
    if doubt:
        return Decision(False, doubt, **ctx)
    return Decision(True, "update restart on a running host, last full check green, nothing since", passed_at, age)
