# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""The passive active-eth-core heartbeat pre-read: argv/env resolution + exit-code
classification for ``deploy/tt-device-eth-heartbeat-probe.py``, which stays a subprocess
(it imports ``ttexalens``, a native package tt-metal builds, never the broker's own venv).

This used to be a bash wrapper (``tt-device-eth-heartbeat-check.sh``) with the same job
``health.monitors.fabric`` does for the traffic pass: resolve a runnable command, then fold
its exit into a verdict the gate can act on. It is retired in favor of this module, following
the same split ``fabric`` already established — ``build()`` resolves argv/env (or ``None``
when nothing is runnable), ``classify_exit()`` turns a raw exit code into ``(ok, detail)``,
and ``monitor.HealthMonitor.verify_eth_heartbeat`` is the orchestrator that runs one through
``subproc.run_probe`` and applies the other, exactly mirroring ``verify_fabric_health``.

Two things this module must get exactly right, because getting them wrong strands a healthy
mesh or, worse, hides a wedge:

* The probe signals FROZEN with a distinct exit (3), not 1, because a Python process that
  dies on an unhandled exception also exits 1 — a crash and a verdict must not share a code.
  ``classify_exit`` maps ONLY exit 3 to unhealthy; every other non-zero code (a bare crash,
  the probe's own 77, a segfault, an OOM kill) is "the read did not complete", never frozen.
* The rung is ARMED PER HOST, AUTOMATICALLY: the broker times the attach once at startup and
  sets ``TTDEV_ETH_CHECK_ARMED=1`` for the process when it answers inside budget; otherwise the
  rung stays off and says so in the journal. Until then ``build()`` refuses to hand back a
  runnable built-in command at all — wiring ``TT_DEVICE_MCP_ETH_HEARTBEAT_CMD`` alone, or simply
  upgrading this package, must never turn on a probe that has never run on this hardware.
  ``TTDEV_ETH_CHECK_ALLOW_KNOWN_BROKEN`` is the pre-rename spelling and is still honoured, so a
  host armed by hand under the old name does not silently disarm on upgrade.
"""

from __future__ import annotations

import os
import re
import stat
import subprocess
import threading
import time
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from pathlib import Path
from typing import Optional

from tt_device_mcp.health.monitors.subproc import Track, run_probe

# The probe's deliberate frozen sentinel (see tt-device-eth-heartbeat-probe.py). A crash exits
# 1, which must never be mistaken for this.
_PROBE_FROZEN = 3

# The hardcoded last-resort python candidate. Not overridable by env — TTDEV_ETH_CHECK_PYTHON
# is the portable, operator-controlled mechanism — so it is a module attribute (not inlined)
# purely so tests can point it at a path that cannot exist, rather than relying on this box
# never happening to have a real eth-venv staged at this exact path.
DEFAULT_ETH_VENV_PYTHON = "/opt/tt-device-broker/eth-venv/bin/python"

# This package's own checkout, for the dev-checkout probe fallback in `_probe_path()` — a
# module attribute (not inlined) for the same reason DEFAULT_ETH_VENV_PYTHON is one: an
# editable install (this repo's own test suite) genuinely has `deploy/` alongside this file, so
# an unsandboxed test would resolve to the real probe script instead of a scripted stand-in.
_REPO_ROOT = Path(__file__).resolve().parents[4]

# resolve_python() spawns up to three `python -c "import ttexalens"` checks (10s each), and on an armed host build()
# calls it on every clean post-job gate — outside the read's own bound. So the answer is cached per process, keyed on
# the candidate list and where the validator's `current` symlink points: re-pointing `current`, or changing any
# candidate env var, re-resolves. A hit is re-checked with cheap stat calls only (the python still executable, its tree
# still there). A miss (None) is cached for NEGATIVE_TTL_SEC only, and not at all when an import check timed out, so a
# venv provisioned later is picked up without a restart. forget_python() drops the entry when a read crashes. One slot:
# (key, answer, monotonic time it was stored), or None.
NEGATIVE_TTL_SEC = 60.0
_python_cache: Optional[tuple[tuple, Optional[tuple[str, str]], float]] = None
_python_cache_lock = threading.Lock()


def _tree_for(python: str, current: str) -> str:
    """The tt-metal checkout ``python`` was built from — THAT tree, not the validator's,
    because ttexalens reads registers against the build its python came from.

    Only a ``.../python_env/bin/python`` layout carries its own checkout root in its path (two
    levels up from ``bin/python``), and only when it is not the validator's OWN python_env
    (which already resolves to ``current``). Every other candidate — the validator's own, an
    eth-venv, an arbitrary operator pin — has no such tree encoded in its path, so it falls
    back to the validator's ``current/``.
    """
    if python != f"{current}/python_env/bin/python" and python.endswith("/python_env/bin/python"):
        return str(Path(python).parent.parent.parent)
    return current


def _python_candidates() -> tuple[list[str], str]:
    """``(candidate pythons in resolve_python() order, the validator's current dir)``."""
    vroot = os.environ.get("TTDEV_VALIDATOR_ROOT", "/opt/tt-device-broker/validator").strip()
    current = f"{vroot}/current"
    eth_venv = os.environ.get("TTDEV_ETH_VENV", "").strip()
    candidates = [
        c
        for c in (
            os.environ.get("TTDEV_ETH_CHECK_PYTHON", "").strip(),
            f"{current}/python_env/bin/python",
            f"{eth_venv}/bin/python" if eth_venv else DEFAULT_ETH_VENV_PYTHON,
        )
        if c
    ]
    return candidates, current


def reader_installed() -> bool:
    """Whether the built-in reader is installed at all: its probe script is readable and some
    candidate python is executable. Spawns nothing (``os.access`` only), so the startup preflight
    can ask it without delaying the broker start. Whether that python imports ttexalens, and
    whether the read is fast enough to arm, is the startup self-test's call, not this one's."""
    return _probe_path() is not None and any(os.access(c, os.X_OK) for c in _python_candidates()[0])


def resolve_python(*, import_timeout_sec: float = 10.0) -> Optional[tuple[str, str]]:
    """The first candidate python that can ``import ttexalens``, as ``(python, tt_metal_tree)``.

    Candidates, in order — deterministic and controlled, never a glob into a user's home (that
    would make the reader depend on some random dev's tree):
      1. ``TTDEV_ETH_CHECK_PYTHON`` — the portable, operator-pinned mechanism.
      2. ``$TTDEV_VALIDATOR_ROOT/current/python_env/bin/python`` — the pinned validator's own env.
      3. a broker-owned eth-venv, if one was provisioned — at ``TTDEV_ETH_VENV`` (the retired
         wrapper honoured it, so a host that relocated its venv must not lose its python to the
         in-package move) or the default install path.
    ``None`` if no candidate both exists and can import it — a check that cannot read must
    never guess.

    Cached per process (see ``_python_cache``): only the first call, or the first after
    ``current`` is re-pointed, a candidate env var changes, a cached python or tree disappears,
    a ``None`` ages past ``NEGATIVE_TTL_SEC`` or ``forget_python()`` runs, spawns anything. A
    candidate that starts importing ttexalens in place, ahead of the cached one, is picked up only
    after one of those (or a broker restart).
    """
    candidates, current = _python_candidates()
    key = (tuple(candidates), os.path.realpath(current))
    with _python_cache_lock:
        cached = _python_cache
    if cached is not None and cached[0] == key:
        _, resolved, at = cached
        if resolved is None:
            if time.monotonic() - at < NEGATIVE_TTL_SEC:
                return None
        elif os.access(resolved[0], os.X_OK) and os.path.isdir(resolved[1]):
            return resolved
    # Spawned outside the lock, so forget_python() (called on the event loop) never waits on it.
    resolved, timed_out = _resolve_python_uncached(candidates, current, import_timeout_sec)
    with _python_cache_lock:
        _set_python_cache(None if resolved is None and timed_out else (key, resolved, time.monotonic()))
    return resolved


def _set_python_cache(value: Optional[tuple[tuple, Optional[tuple[str, str]], float]]) -> None:
    global _python_cache
    _python_cache = value


def forget_python() -> None:
    """Drop the cached ``resolve_python()`` answer, so the next ``build()`` re-runs the import
    checks — called when the built-in read crashes or cannot spawn, which a python that lost
    ttexalens in place (``current`` unchanged) would cause."""
    with _python_cache_lock:
        _set_python_cache(None)


def _resolve_python_uncached(
    candidates: list[str], current: str, import_timeout_sec: float
) -> tuple[Optional[tuple[str, str]], bool]:
    """``(answer, whether any import check timed out)`` — a timeout is not proof of absence."""
    timed_out = False
    for python in candidates:
        if not os.access(python, os.X_OK):
            continue
        try:
            imported = (
                subprocess.run(
                    [python, "-c", "import ttexalens"],
                    capture_output=True,
                    timeout=import_timeout_sec,
                ).returncode
                == 0
            )
        except subprocess.TimeoutExpired:
            timed_out = True
            continue
        except OSError:
            continue
        if not imported:
            continue
        tree = _tree_for(python, current)
        if os.path.isdir(tree):
            return (python, tree), timed_out
    return None, timed_out


def _probe_path() -> Optional[str]:
    """The probe script to run, in order:
      1. ``TTDEV_ETH_CHECK_PROBE`` — an explicit override.
      2. ``$TTDEV_ROOT/eth-heartbeat-probe.py`` — where ``install-tt-device-broker.sh`` actually
         stages it. ``TTDEV_ROOT`` (not ``TTDEV_VALIDATOR_ROOT``, a different, independently
         overridable root) is the broker's own install root — the same variable
         ``apply-host-config.sh`` reads for it.
      3. this package's own checked-out ``deploy/tt-device-eth-heartbeat-probe.py`` — a dev
         running straight out of a repo checkout has no ``$TTDEV_ROOT`` install at all. Mirrors
         the retired wrapper's own two-candidate search next to itself (the installed name and
         the repo's un-renamed one).
    Readable, not merely present (``-r``, matching the wrapper's own test) — a file that exists
    but cannot be read could not have been run either.
    """
    override = os.environ.get("TTDEV_ETH_CHECK_PROBE", "").strip()
    if override:
        return override if os.access(override, os.R_OK) else None
    root = os.environ.get("TTDEV_ROOT", "/opt/tt-device-broker").strip()
    installed = Path(root) / "eth-heartbeat-probe.py"
    if os.access(installed, os.R_OK):
        return str(installed)
    checkout = _REPO_ROOT / "deploy" / "tt-device-eth-heartbeat-probe.py"
    return str(checkout) if os.access(checkout, os.R_OK) else None


def probe_timeout_sec(default: float = 45.0) -> float:
    """The bound on the probe run itself, ``TTDEV_ETH_CHECK_TIMEOUT`` or ``default``. Kept
    below the caller's own timeout (see ``monitor.verify_eth_heartbeat``) so a merely slow
    read still exits on its own — and folds through ``classify_exit`` — instead of being
    caught by the caller's outer bound, whose timeout is FROZEN evidence, not a skip."""
    raw = os.environ.get("TTDEV_ETH_CHECK_TIMEOUT", "").strip()
    try:
        return float(raw) if raw else default
    except ValueError:
        return default


def armed() -> bool:
    """Whether the eth-heartbeat rung is armed on this host.

    ``TTDEV_ETH_CHECK_ALLOW_KNOWN_BROKEN`` is the pre-rename spelling, still honoured so a host
    an operator armed by hand does not silently disarm on upgrade."""
    for var in ("TTDEV_ETH_CHECK_ARMED", "TTDEV_ETH_CHECK_ALLOW_KNOWN_BROKEN"):
        value = os.environ.get(var, "").strip()
        if value:
            return value == "1"
    return False


def build() -> Optional[tuple[list[str], dict[str, str]]]:
    """The argv + env to run the eth-heartbeat read with, or ``None`` when nothing is
    configured/available at all. Mirrors ``fabric.build_command()``: an operator's
    ``TT_DEVICE_MCP_ETH_HEARTBEAT_CMD`` wins over the built-in probe, run through
    ``/bin/bash -c`` exactly as before; unset, this resolves the built-in probe.

    The armed gate applies to BOTH paths, exactly as the retired inline check did: the startup
    self-test times the OVERRIDE too, and its disarm (a read too slow to tell apart from a
    frozen core — whose gate-time timeout is a HOLD verdict, not a skip) must keep that reader
    from delivering verdicts, or an untimed reader that runs slow strands a healthy mesh on a
    frozen-core hold. The self-test itself arms provisionally around its one measured run, so
    this gate never starves it. (The retired wrapper enforced this for itself by reading
    ``TTDEV_ETH_CHECK_ARMED`` and exiting 77; a custom override has no such self-check, which
    is why the gate lives here and not in the command.)

    Warning for that override: point it at a real verdict-producing command, never at the raw
    ``tt-device-eth-heartbeat-probe.py`` directly. The retired wrapper was the launderer between
    the probe's exit codes and this one; without it, the override contract (exit 0 = healthy,
    anything else = unhealthy) would read the probe's own crash (exit 1) as a frozen verdict —
    exactly the forgery the sentinel exists to prevent. Use
    ``TTDEV_ETH_CHECK_ALLOW_KNOWN_BROKEN=1`` (below) to run the probe itself, laundered.

    Spawns nothing and does no I/O beyond ``os.access`` checks EXCEPT ``resolve_python()``, which can shell out up to
    three candidate pythons on a cache miss — callers on an event loop should run this off it (e.g.
    ``asyncio.to_thread``), see ``monitor.verify_eth_heartbeat``.

    The built-in path is ``None`` — unavailable, same as no override and no validator
    installed for fabric — until ALL of: the rung is armed on this host (the broker's startup
    self-test timed the attach and set ``TTDEV_ETH_CHECK_ARMED=1``, or an operator armed it by
    hand under either spelling), a python that can ``import ttexalens`` resolves, and the probe
    script itself is found. Any one of those unmet collapses to the same "nothing to check with"
    signal callers already treat as a skip — wiring the override env var, or shipping this
    module, can never by itself turn on a read that has never run on this hardware. See
    ``build_reason()`` for WHICH of those it was.
    """
    override = os.environ.get("TT_DEVICE_MCP_ETH_HEARTBEAT_CMD", "").strip()
    if override:
        if not armed():
            return None
        return ["/bin/bash", "-c", override], {**os.environ, "PYTHONUNBUFFERED": "1"}

    if not armed():
        return None
    resolved = resolve_python()
    if resolved is None:
        return None
    python, tree = resolved
    probe = _probe_path()
    if probe is None:
        return None

    # Dedicated so the (root-run) check never depends on $HOME and never pollutes a user's
    # own firmware/kernel cache — same rationale as the fabric check's TTDEV_FABRIC_CACHE.
    cache = (
        os.environ.get("TTDEV_ETH_CHECK_CACHE", "").strip()
        or "/var/cache/tt-device-broker/eth-heartbeat-tt-metal-cache"
    )
    try:
        Path(cache).mkdir(parents=True, exist_ok=True)
    except OSError:
        pass

    argv = [python, probe]
    env = {
        **os.environ,
        "PYTHONUNBUFFERED": "1",
        "TT_METAL_HOME": tree,
        "TT_METAL_RUNTIME_ROOT": tree,
        "TT_METAL_CACHE": cache,
    }
    return argv, env


def unavailable() -> tuple[str, str]:
    """``(journal_key, detail)`` for why ``build()`` returned ``None`` — the wrapper this module
    replaces failed loud with the exact cause AND a fix command, and callers still need that
    (the causes collapse to the same skip, but not to the same operator action).

    The key keeps the pre-split call sites' closed vocabulary: ``not_configured`` when no reader
    is wired on this host (the built-in probe's python or script is missing, and no override is
    set), ``not_armed`` when a wired reader exists but the startup self-test has not cleared the
    device-attach. The cause an operator acts on rides in the detail. Distinct keys across that
    wired/armed boundary also keep the skip journal honest when the cause flips over the process
    lifetime: each side reaches the durable record under its own dedup key.

    Wiring is judged before arming so an unwired host reads ``not_configured`` exactly as the
    pre-split code said it (arming can never fix a host with nothing to run). That means the
    ``resolve_python()`` spawn happens on unarmed gate passes too — acceptable because callers
    invoke this exclusively to explain a ``None`` from ``build()``, off the hot path, and callers
    on an event loop should still run it off-loop.
    """
    if os.environ.get("TT_DEVICE_MCP_ETH_HEARTBEAT_CMD", "").strip():
        # An override builds unconditionally once armed, so reaching here means disarmed.
        return "not_armed", (
            "eth-heartbeat rung not armed on this host: the broker's startup "
            "self-test has not cleared the device-attach"
        )
    if resolve_python() is None:
        return "not_configured", (
            "no python can 'import ttexalens'. FIX: set TTDEV_ETH_CHECK_PYTHON="
            "/path/to/tt-metal/python_env/bin/python (a python that imports "
            "ttexalens), or provision a broker-owned eth-venv (TTDEV_ETH_VENV)"
        )
    if not armed():
        return "not_armed", (
            "eth-heartbeat rung not armed on this host: the broker's startup "
            "self-test has not cleared the device-attach"
        )
    if _probe_path() is None:
        return "not_configured", (
            "eth-heartbeat probe not found (set TTDEV_ETH_CHECK_PROBE, or " "stage the installed sibling)"
        )
    return "not_configured", "not available"


def build_reason() -> str:
    """The human half of :func:`unavailable`, kept for callers that only want the detail."""
    return unavailable()[1]


# classify_exit's reason for a read that hit run_probe's own timeout. The post-job gate tells this
# stuck read apart from a crash or the probe's own 77, and retries only the stuck read (spec 03 I61).
READ_TIMED_OUT = "eth-heartbeat read timed out without reaching a verdict"


def classify_exit(rc: Optional[int]) -> tuple[Optional[bool], str]:
    """The probe's own exit-code contract: ``True`` healthy, ``False`` unhealthy (a reset can
    act on this — well, HOLD can; the gate never resets a frozen core; the idle relift does), ``None`` skipped (nothing was
    measured).

    ``rc is None`` means ``run_probe``'s own timeout fired — the read never got to exit on its
    own within its bound — which is CANNOT_CHECK, exactly like the probe's own 77, not a
    verdict the caller invents. (The caller's OUTER timeout, wrapping this whole check, is a
    separate and deliberately different case — see ``monitor.verify_eth_heartbeat``.)

    Only the probe's deliberate frozen sentinel (3) may become ``False``. Every other
    non-zero code — a bare 1 (an unhandled python crash), a timeout SIGKILL (124), an OOM
    (137), a segfault (139), the probe's own cannot-check (77) — is "the read did not
    complete or measure", which must launder to a skip; mapping any of those to a hold would
    strand a healthy mesh on a reader bug.
    """
    if rc == 0:
        return True, "all active-eth cores advancing"
    if rc == _PROBE_FROZEN:
        return False, "a frozen active-eth core: heartbeat not advancing"
    if rc is None:
        return None, READ_TIMED_OUT
    return None, f"probe exited {rc} (not a frozen verdict)"


_LINK_COUNT = re.compile(r"^eth-links: measured=(\d+)\b", re.MULTILINE)


def parse_link_count(text: str) -> Optional[int]:
    """How many up-link cores the built-in probe measured, from its ``eth-links: measured=<n>``
    line, or ``None`` when the output has no such line (an older probe, an attach failure, or an
    operator override, whose output is never parsed)."""
    m = _LINK_COUNT.search(text or "")
    return int(m.group(1)) if m else None


_CORE_STATE = re.compile(
    r"^core_state chips=(\d+) cores=(\d+) not_done=(\d+) ms=(\d+) verdict=(ok|hit|error|unknown)"
    r"(?: chips_not_done=(\S+))?(?: (incomplete)=1)?\s*$",
    re.MULTILINE,
)

# The probe's per-core line for a core whose run signal was not done on two reads: ``<chip>:<core> go_msg signal not done
# (<value>)``. The broker keeps the first CORE_NOT_DONE_LINES_MAX of them, for its log and the incident record only.
_CORE_NOT_DONE = re.compile(r"^core-state-probe: (.+ go_msg signal not done \(0x[0-9a-f]+\))\s*$", re.MULTILINE)
CORE_NOT_DONE_LINES_MAX = 64


def _chips_not_done(field: Optional[str], not_done: int) -> Optional[dict]:
    """The probe's ``chips_not_done=<chip>=<n>,...`` field as ``{chip: n}``, or ``None`` when it is absent, malformed or
    its counts do not add up to the line's ``not_done``: a count that cannot be trusted is never used."""
    if not field:
        return None
    by_chip: dict = {}
    for item in field.split(","):
        chip, sep, n = item.rpartition("=")
        if not sep or not chip or not n.isdigit() or chip in by_chip:
            return None
        by_chip[chip] = int(n)
    return by_chip if sum(by_chip.values()) == not_done else None


def parse_core_state(text: str) -> Optional[dict]:
    """The built-in probe's ``core_state chips=<n> cores=<m> not_done=<k> ms=<t> verdict=<v>`` line as a dict, or ``None``
    when the output has none (an older probe, a probe that never reached the core pass, an operator override)."""
    m = _CORE_STATE.search(text or "")
    if not m:
        return None
    chips, cores, not_done, ms = (int(g) for g in m.groups()[:4])
    core = {"state": m.group(5), "chips": chips, "cores": cores, "not_done": not_done, "ms": ms}
    by_chip = _chips_not_done(m.group(6), not_done)
    if by_chip:
        core["not_done_by_chip"] = by_chip
        core["incomplete"] = m.group(7) is not None
    lines = [g.group(1) for g in _CORE_NOT_DONE.finditer(text)]
    if lines:
        if len(lines) > CORE_NOT_DONE_LINES_MAX:
            lines = lines[:CORE_NOT_DONE_LINES_MAX] + [f"+{len(lines) - CORE_NOT_DONE_LINES_MAX} more"]
        core["not_done_cores"] = lines
    return core


# The three go_messages layouts a finished job's tt-metal tree can have (``ring``, ``flat144``, ``flat112``), told apart
# by plain text in its ``tt_metal/hw/inc/hostdev/dev_msgs.h``: a ring of launch slots (``struct go_ring_t``), a flat
# 144-byte launch message (it adds ``cross_node_dfb_offset``) or the older flat 112-byte one. The probe turns the class
# into an address (deploy/tt-device-eth-heartbeat-probe.py).
_DEV_MSGS_HEADER = Path("tt_metal/hw/inc/hostdev/dev_msgs.h")
_DEV_MSGS_MAX_BYTES = 1 << 20


def classify_core_state_layout(tt_metal_home) -> Optional[str]:
    """The go_messages layout class of the tt-metal tree at ``tt_metal_home`` (``ring``, ``flat144`` or ``flat112``),
    or ``None`` when there is no tree, no readable header or it has no go_messages: a plain file read, nothing else."""
    return core_state_layout_and_why(tt_metal_home)[0]


def core_state_layout_and_why(tt_metal_home) -> tuple[Optional[str], str]:
    """:func:`classify_core_state_layout`'s class and, when it is ``None``, why (for the log only; empty otherwise)."""
    if not tt_metal_home:
        return None, "no TT_METAL_HOME"
    header = Path(str(tt_metal_home)) / _DEV_MSGS_HEADER
    try:
        # The path is the submitter's and the broker may be root: O_NOFOLLOW refuses a symlinked header (ELOOP) before
        # anything is opened, O_NONBLOCK keeps a named pipe from blocking, and only a regular file is read. A symlinked
        # parent directory is still followed; the last component must then be a regular dev_msgs.h, never a device node.
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
        fd = os.open(header, flags)
        with os.fdopen(fd, encoding="utf-8", errors="replace") as fh:
            if not stat.S_ISREG(os.fstat(fh.fileno()).st_mode):
                return None, f"{_DEV_MSGS_HEADER.name} refused at {header} (not a regular file)"
            text = fh.read(_DEV_MSGS_MAX_BYTES)
    except FileNotFoundError:
        return None, f"{_DEV_MSGS_HEADER.name} missing at {header}"
    except OSError as e:
        return None, f"{_DEV_MSGS_HEADER.name} refused at {header} ({e.strerror or e})"
    if "go_messages" not in text or "go_msg_t" not in text:
        return None, f"unknown layout version ({header} has no go_messages)"
    if "struct go_ring_t" in text:
        return "ring", ""
    return ("flat144" if "cross_node_dfb_offset" in text else "flat112"), ""


@dataclass(frozen=True)
class CoreStateJob:
    """What the post-job core read needs of the finished job: its go_messages layout class (``None`` when unknown) and
    whether it was a guest job on a serving box, which owes the post-job mesh reset when the layout is unknown. ``failed``
    marks a job that ended in a clean software exit with a nonzero code, other than a clean self-yield, whose unknown core
    read owes that reset too.
    ``opened`` is the PCI addresses of the chips the job held open (``None`` when that is not known). ``layout_why``
    says why the layout is unknown, for the log line only: it decides nothing."""

    layout: Optional[str] = None
    guest: bool = False
    failed: bool = False
    opened: Optional[frozenset] = None
    layout_why: str = dataclass_field(default="", compare=False)


# A chip key is excused only in the full ``<domain>:<bus>:<slot>.<function>`` form sysfs gives, so a differently written
# address never matches the job's set by accident of format: it stays counted.
_FULL_BDF = re.compile(r"[0-9a-f]{4}:[0-9a-f]{2}:[0-9a-f]{2}\.[0-7]")


def excuse_unopened_chips(core: dict, job: Optional[CoreStateJob]) -> tuple[dict, int]:
    """``core`` without the not-done cores on chips the finished job did not open, and how many chips that excused.

    Only for a read taken when the broker's own fabric check was the last code to run on those chips: the caller decides
    that. A chip is excused only when the probe named it by PCI address and the job's open set is known and lacks it; a
    chip the probe named without a full one (a remote chip) or any count that does not add up stays counted, as does every
    core on a chip the job opened. A hit whose cores are all excused reads ``ok``, or ``error`` when the pass did not
    read every core."""
    by_chip = core.get("not_done_by_chip")
    if core["state"] != "hit" or not by_chip or job is None or job.opened is None:
        return core, 0
    opened = {b.lower() for b in job.opened}
    kept = {c: n for c, n in by_chip.items() if not _FULL_BDF.fullmatch(c.lower()) or c.lower() in opened}
    excused = len(by_chip) - len(kept)
    if not excused:
        return core, 0
    left = sum(kept.values())
    # A pass that could not read every core may have missed one on a chip the job opened: no all-clear from it.
    state = "hit" if left else "error" if core.get("incomplete") else "ok"
    return {**core, "state": state, "not_done": left, "not_done_by_chip": kept}, excused


def core_owes_reset(core: dict, job: Optional[CoreStateJob]) -> bool:
    """Whether a post-job ``core_state`` verdict (``parse_core_state``) owes the mesh its present-mesh reset: a hit, an
    error, a read that could not tell (unknown) after a failed job other than a clean self-yield, or a layout the broker
    could not classify after a guest job on a serving box. Any other job with an unknown layout owes none."""
    unknown = core["state"] == "unknown" and job is not None
    unclassified_guest = unknown and job.guest and job.layout is None
    return core["state"] in ("hit", "error") or unclassified_guest or (unknown and job.failed)


_FROZEN_CORES = re.compile(r"^No heartbeat detected on .*$", re.MULTILINE)
_FROZEN_CORES_MAX = 300


def frozen_cores(text: str) -> str:
    """The built-in probe's own ``No heartbeat detected on N/M active-eth core(s): dev<i>@<pci address>:<core>, ...``
    line, bounded, or ``""`` when the output has none (an older probe, a crash, an operator override)."""
    m = _FROZEN_CORES.search(text or "")
    line = m.group(0).strip() if m else ""
    if len(line) <= _FROZEN_CORES_MAX:
        return line
    return line[:_FROZEN_CORES_MAX].rsplit(", ", 1)[0] + ", ..."  # cut between entries, never mid-address


async def check(
    argv: list[str],
    env: dict[str, str],
    *,
    timeout_sec: float,
    track: Track,
    cwd: Optional[str] = None,
    reap_sec: float = 0.0,
) -> tuple[Optional[int], str]:
    """Run an already-built eth-heartbeat command (see ``build()``) and return ``(rc, output)``.

    ``terminate`` is deliberately left at ``run_probe``'s own default (a hard ``killpg``): a hung register read has no
    graceful unwind worth waiting for, unlike the fabric traffic pass's own escalation ladder — it is either measuring
    or already wedged. ``reap_sec`` is ``run_probe``'s bounded wait for the killed reader to finish exiting."""
    rc, raw = await run_probe(
        argv,
        timeout_sec=timeout_sec,
        track=track,
        stream=False,
        env=env,
        cwd=cwd,
        reap_sec=reap_sec,
        name="eth-heartbeat",
    )
    return rc, raw.decode("utf-8", "replace").strip()
