# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""A fault that three broker power cycles in a row did not heal is a hardware fault: the broker stops cycling it
(spec 04 I122).

The record is one small file in the health dir, beside the I9 ledger, read on each decision and at startup, so it
survives a broker restart and a host boot. Pure helpers plus that file's atomic read, write and clear; no device
read and no clock of its own. The caller supplies the live signature (the cheap sysfs and heartbeat read the gate
already makes) and the ledger rows, and acts on the answer. Nothing here lifts a hold or runs a check.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Iterable, Optional

# The one count: no env var or option raises it or switches the rule off.
HARDWARE_FAULT_CYCLES = 3

RECORD_FILE = "hardware_fault.json"

STATE_OPEN = "open"
STATE_CLEARED = "cleared"

HOLD_CLASS = "hardware_fault"


def signature(family: str, chips: Iterable) -> str:
    """The fault: its class family and the chips off the bus, not answering or not ready, sorted so one read and
    the next compare equal. ``present_mesh:`` is a fault with every chip on the bus."""
    ids = sorted({int(c) for c in chips if str(c).lstrip("-").isdigit()})
    return f"{family}:{','.join(str(i) for i in ids)}"


def chips_of(sig: str) -> frozenset:
    """The chip set a signature names."""
    _, _, rest = str(sig).partition(":")
    return frozenset(int(x) for x in rest.split(",") if x.strip().isdigit())


def trailing_run(sigs: list) -> tuple:
    """``(signature, n)``: the last signature and how many records at the end of ``sigs`` carry it, (None, 0) when
    the last is unknown. A record with no signature never counts."""
    if not sigs or not sigs[-1]:
        return None, 0
    n = 0
    for s in reversed(sigs):
        if s != sigs[-1]:
            break
        n += 1
    return sigs[-1], n


def open_decision(cycles: list, live: Optional[str]) -> Optional[dict]:
    """The record to open, or None. ``cycles`` are the broker power cycles that ran since the streak began, oldest
    first (ledger rows with ``fault_signature``, ``at_epoch``); ``live`` the signature read now. It opens when at least
    ``HARDWARE_FAULT_CYCLES`` at the end carry one signature and the live one is that signature."""
    sig, n = trailing_run([c.get("fault_signature") for c in cycles])
    if sig is None or n < HARDWARE_FAULT_CYCLES or live != sig:
        return None
    run = cycles[-n:]
    return {
        "signature": sig,
        "cycles": n,
        "first_at": run[0].get("at_epoch"),
        "last_at": run[-1].get("at_epoch"),
    }


def read(path: Path) -> Optional[dict]:
    """The file's content when it is a readable object with a known state, else None."""
    try:
        data = json.loads(path.read_text())
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) and data.get("state") in (STATE_OPEN, STATE_CLEARED) else None


def read_open(path: Path) -> Optional[dict]:
    """The open record, or None (no file, a clear stamp, unreadable)."""
    rec = read(path)
    return rec if rec and rec.get("state") == STATE_OPEN and rec.get("signature") else None


def cleared_at(path: Path) -> float:
    """When the streak last restarted for this rule (an operator clear or a repair), 0.0 when never."""
    rec = read(path) or {}
    try:
        return float(rec.get("cleared_at") or 0.0)
    except (TypeError, ValueError):
        return 0.0


def _write_atomic(path: Path, payload: dict) -> bool:
    tmp = path.with_name(path.name + ".tmp")
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp.write_text(json.dumps(payload))
        os.replace(tmp, path)
        return True
    except OSError:
        return False


def write_open(path: Path, decision: dict, *, since: float, boot_id: str) -> bool:
    """Open the record. A failed write returns False and the caller holds this decision anyway: the next one opens it."""
    return _write_atomic(path, {"state": STATE_OPEN, **decision, "since": since, "boot_id": boot_id})


def write_cleared(path: Path, now: float) -> bool:
    """Close the record and restart the streak at ``now``: the cycles tried so far no longer count."""
    return _write_atomic(path, {"state": STATE_CLEARED, "cleared_at": now})


def remove(path: Path) -> None:
    """Close the record after a verified release (the streak already restarted there). Keeps a clear stamp."""
    if read_open(path) is not None:
        try:
            path.unlink()
        except OSError:
            pass
