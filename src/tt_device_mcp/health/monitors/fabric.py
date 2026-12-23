# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""The fabric check: one open of the whole mesh's fabric, the same steps a tray test runs: count the
devices, set ``FABRIC_1D``, open the mesh (4x8 on a 32-chip galaxy; on any other host the system mesh, which
must hold exactly the expected chip count), synchronize, close, set the fabric config back to disabled.
Unlike tt-smi (which only enumerates) and the eth-heartbeat probe (one passive counter), the open
fails when a cabled link is down or untrained, because the fabric init counts the links it finds against the
mesh it expects. It moves no data and runs no program: ~20-40s on a healthy mesh.

``TT_DEVICE_MCP_FABRIC_CHECK_CMD``, when set, names an operator's own wrapper and runs
unconditionally in its place — ``deploy/tt-device-fabric-check.sh`` stays a supported target
for it. Unset, ``build_command()`` resolves the pinned open tool published under
``TTDEV_VALIDATOR_ROOT`` by ``install-fabric-validator.sh`` directly, no shell in between, so
every host without an operator override still gets the check.

The decision table in ``classify()`` interprets the built-in tool's OWN (exit code, output)
pair and answers one question: could a board reset possibly fix this? A failed open, yes. A
permission error creating a log file, never — routing those to a reset resets after every job,
forever, and converges on nothing. So a measured-bad verdict is UNHEALTHY; a run that never reached a
measurement is SKIPPED; and the two must never share a signal, because a mesh reported healthy without
having been looked at is worse than not checking it at all. This table only ever applies to the built-in
path: an operator's override command owes the tool's output no resemblance, so it is judged on its exit
code alone (see ``monitor.verify_fabric_health``).
"""

from __future__ import annotations

import os
import re
import resource
from pathlib import Path
from typing import Optional

from tt_device_mcp import privileges
from tt_device_mcp.constants import user_state_dir
from tt_device_mcp.health.monitors.subproc import Abort, Terminate, Track, run_probe

# A wedged eth core stalls the validator's OWN device init before it can reach a measurement, so
# without this it would fall to SKIPPED — but the firmware's own message says the core is
# resettable, and the check that would trigger recovery is exactly the one the wedge blocks.
_WEDGED_ETH_INIT = re.compile(r"waiting for active ethernet core|Try resetting the board")

# The detail prefix of a missing-cable verdict (spec 03 I47): the same prefix a known fabric fault
# (I46) carries, because it is held the same way.
CABLE_FAULT = "known fabric fault"


# The wrapper's timestamped step lines (spec 03 I120): `fabric-check: step <UTC time> <what>`.
_STEP_LINE = re.compile(r"^fabric-check: step (\S+) (.+)$", re.MULTILINE)


def last_step(text: str) -> str:
    """The last timestamped wrapper step in ``text`` (``<UTC time> <what>``), "" when it has none: where a killed
    pass was (spec 03 I120)."""
    found = _STEP_LINE.findall(text or "")
    return f"{found[-1][1].strip()} at {found[-1][0]}" if found else ""


_STEP_STAGE = re.compile(r"^(open) stage: ")


def step_stage(step: str) -> str:
    """The stage ("open") a ``last_step`` text names, "" for a step that names none (spec 03 I126)."""
    stage = _STEP_STAGE.match(step or "")
    return stage.group(1) if stage else ""


# What a job's log says when it dies on the fabric's routing or a wedged eth core.
_JOB_FABRIC_ERRORS = re.compile(
    r"could not find any forwarding direction|fabric router sync: timeout|waiting for active ethernet core",
    re.IGNORECASE,
)


def job_fabric_error(log_tail: str) -> Optional[str]:
    m = _JOB_FABRIC_ERRORS.search(log_tail or "")
    return m.group(0) if m else None


# The lines naming why the validator never reached a verdict, most specific first, for a SKIPPED detail that says more
# than a bare exit code. Order matters: an uncaught exception prints "terminate called after throwing an instance of
# '<type>'" on the line ABOVE "  what():  <cause>", so a first-match-in-line-order search kept the exception type and
# dropped the cause (a missing 1G hugepage pool read as a bare UmdException). A logged error/TT_THROW line is next: some
# aborts print their cause only there.
_REASON_PATTERNS = (
    # The open tool's own one-line verdict on a failed open.
    re.compile(r"fabric-open: FAILED:.*"),
    re.compile(r"what\(\):.*"),
    re.compile(r"filesystem error:.*"),
    re.compile(r"(?:\|\s*(?:critical|fatal|error)\s*\||\[(?:critical|error)\]|TT_THROW|TT_FATAL).*", re.IGNORECASE),
    re.compile(r"terminate called.*"),
)

# metal's TT_FATAL/TT_THROW header names only the source line and the failed condition
# ("TT_FATAL @ fabric.cpp:173: forwarding_direction.has_value()"); the message itself is on the
# line after a bare "info:" right below it, so the header alone said where it failed and not why.
_ASSERT_HEADER = re.compile(r"TT_(?:FATAL|THROW) @ ")
_ASSERT_INFO = re.compile(r"[^\n]*\n[ \t]*info:[ \t]*\n[ \t]*(\S[^\n]*)")


# A validator that died on the host's own filesystem (it could not create or open a file) measured
# nothing on the device: its abort says the check cannot run here, never that the fabric is bad.
_HOST_SIDE_ERROR = re.compile(
    r"Permission denied|Read-only file system|Operation not permitted"
    r"|[Ff]ailed to (?:create|open|write)\b[^\n]*\b(?:file|directory|dir)\b"
)
HOST_SIDE_UNAVAILABLE = "fabric check unavailable on this host (a host-side file error, not a device fault)"

# The validator's device library refuses to open chips that run different firmware bundles (spec 03 I133). It takes
# the first chip it finds as the reference ("expected") and stops at the first chip that differs ("got"), before it
# touches the fabric: nothing was measured, and no reset or power cycle changes a chip's firmware.
_FW_VERSION_MISMATCH = re.compile(
    r"[Ff]irmware bundle version mismatch(?: for device\s*([^\s:,]*))?[:,]?[^\n]*?expected:?\s*v?([0-9][\w.+-]*?),?\s+"
    r"got:?\s*v?([0-9][\w.+-]*)"
)
VERSION_MISMATCH = "fabric check cannot run: the chips run different firmware bundles"


def version_mismatch(output: str) -> Optional[tuple[str, str, str]]:
    """``(device, first, other)`` when the validator refused a mesh of mixed firmware bundles, else ``None``: the bundle
    of the first chip it found and that of ``device``, the first chip that differs."""
    m = _FW_VERSION_MISMATCH.search(output or "")
    return (m.group(1) or "?", m.group(2), m.group(3)) if m else None


def version_mismatch_detail(device: str, first: str, other: str) -> str:
    return (
        f"{VERSION_MISMATCH} (the first chip found runs {first}, device {device} runs {other}); the validator stops "
        "before it tests any link, so this is no measured fault, and no reset or power cycle changes firmware: "
        "flash every chip to one bundle"
    )


def first_reason(output: str) -> Optional[str]:
    """The open tool's first error line, by :data:`_REASON_PATTERNS` priority, or ``None``.
    A TT_FATAL/TT_THROW header line gets its "info:" message appended."""
    for pat in _REASON_PATTERNS:
        m = pat.search(output)
        if m:
            reason = m.group(0).strip()
            info = _ASSERT_INFO.match(output, m.end()) if _ASSERT_HEADER.search(reason) else None
            if info:
                return f"{reason[:200]} -- {info.group(1).strip()[:200]}"
            return reason[:300]
    return None


def classify(rc: Optional[int], output: str) -> tuple[Optional[bool], str]:
    """Turn one (exit code, captured output) pair into ``(ok, detail)``: ``True`` healthy,
    ``False`` unhealthy (a reset can act on this), ``None`` skipped (nothing was measured).

    ``rc is None`` means the broker's own timeout fired, not the validator — a run that never
    gets to finish printing its verdict is exactly the wedge this check exists to catch, so it
    is UNHEALTHY, never a skip; there is no bash-side equivalent of this case, since the
    wrapper script always runs to some exit code and it is the broker's ``asyncio.wait_for``
    that can cut it off first.
    """
    if rc == 0:
        return True, "fabric healthy"
    if rc is None:
        return False, "fabric check timed out before reaching a verdict"
    mismatch = version_mismatch(output)
    if mismatch:
        return None, f"{version_mismatch_detail(*mismatch)} (rc={rc})"
    if _WEDGED_ETH_INIT.search(output):
        return False, (
            "a wedged ethernet core stalled the fabric open's device init before it finished "
            "(resettable — the firmware says so)"
        )
    reason = first_reason(output)
    if reason and _HOST_SIDE_ERROR.search(reason):
        return None, f"{HOST_SIDE_UNAVAILABLE} (rc={rc}): {reason}"
    if reason and reason.startswith("fabric-open: FAILED"):
        return False, f"the fabric open failed (rc={rc}): {reason}"
    detail = f"the fabric open did not complete (rc={rc})"
    if reason:
        detail += f": {reason}"
    return None, detail


def _validator_paths() -> tuple[str, str]:
    """``(binary, runtime root)`` of the pinned open tool, from the same env the wrapper script reads."""
    vroot = os.environ.get("TTDEV_VALIDATOR_ROOT", "/opt/tt-device-broker/validator").strip()
    current = f"{vroot}/current"
    binpath = (
        os.environ.get("TTDEV_FABRIC_BIN", "").strip()
        or f"{current}/build/programming_examples/distributed/fabric_open_probe"
    )
    runtime_root = os.environ.get("TTDEV_FABRIC_RUNTIME_ROOT", "").strip() or current
    return binpath, runtime_root


AUTO_FABRIC_ENV = "TT_DEVICE_MCP_AUTO_FABRIC"
AUTO_FABRIC_SKIP_LINE = "fabric: SKIPPED (automatic fabric pass off by setting)"


def auto_enabled() -> bool:
    """Whether the checks the broker starts on its own run the fabric pass (spec 03 I119).

    On unless ``TT_DEVICE_MCP_AUTO_FABRIC=0``: a site that wants the fabric pass only on request turns it off, and every
    automatic check (startup, post-job, ladder and lift verifies, periodic and idle) then reads PCI, ARC heartbeat and the
    telemetry snapshot only. An explicitly requested pass is no automatic check and never reads this."""
    return os.environ.get(AUTO_FABRIC_ENV, "").strip() != "0"


def validator_missing() -> Optional[str]:
    """What of the pinned validator is not on disk yet, or ``None`` once all of it is.

    The same two things the wrapper script exits 77 on: the open tool and its runtime root. ``install-fabric-validator.sh`` publishes them together by flipping the ``current`` link, which
    on a fresh boot can land minutes after the broker's startup pass ran. Stat calls only, so a caller may poll it."""
    binpath, runtime_root = _validator_paths()
    if not os.access(binpath, os.X_OK):
        return f"pinned validator not installed yet ('{binpath}')"
    if not os.path.isdir(runtime_root):
        return f"validator runtime root '{runtime_root}' missing"
    return None


# The systemd unit that builds the pinned validator (deploy/tt-device-fabric-validator.service).
VALIDATOR_BUILD_UNIT = "tt-device-fabric-validator.service"
# The shipped wrapper: an override naming it runs the same pinned validator, so it 77s on the same paths.
_SHIPPED_WRAPPER = "tt-device-fabric-check.sh"


def validator_not_built() -> Optional[str]:
    """``validator_missing()`` when the fabric check runs the pinned validator, else ``None`` (spec 03 I81). That is
    with no ``TT_DEVICE_MCP_FABRIC_CHECK_CMD``, or one naming the shipped wrapper. An operator's own command needs none
    of these paths, so their absence says nothing about it. Stat calls only."""
    override = os.environ.get("TT_DEVICE_MCP_FABRIC_CHECK_CMD", "").strip()
    if override and _SHIPPED_WRAPPER not in override:
        return None
    return validator_missing()


# Set in a built command's env when a non-root server has no writable scratch for the validator:
# check() then refuses to start it rather than run it into a file it cannot create.
NOT_WRITABLE_ENV = "TTDEV_FABRIC_NOT_WRITABLE"
NOT_WRITABLE = "check cannot run (not writable)"


def _scratch_runtime_root(scratch: Path, source: str) -> str:
    """A writable stand-in for the validator's runtime root, for a server that is not root.

    The pinned validator tree is root-owned, and metal writes under its runtime root and logs dir as
    it runs (``generated/watcher`` kernel names, ``generated/inspector``, ``generated/fabric``
    exports): as another user the Watcher aborts on the first of them. ``scratch/root`` links every
    top-level entry of ``source`` except ``generated``, which is a real directory of its own, so the
    kernels, firmware and toolchain still come from the pinned tree and nothing is written there.
    Re-synced on every call, so a ``current`` flip that adds or drops an entry is followed.
    Raises ``OSError`` when the scratch cannot be made or written."""
    root = scratch / "root"
    (root / "generated").mkdir(parents=True, exist_ok=True)
    want = {name for name in os.listdir(source) if name != "generated"}
    for name in want:
        link, target = root / name, os.path.join(source, name)
        if link.is_symlink() and os.readlink(link) == target:
            continue
        if link.is_symlink():
            link.unlink()
        os.symlink(target, link)
    for name in os.listdir(root):
        if name not in want and name != "generated" and (root / name).is_symlink():
            (root / name).unlink()
    if not os.access(root / "generated", os.W_OK | os.X_OK):
        raise PermissionError(f"'{root / 'generated'}' is not writable")
    return str(root)


def _no_core_dump() -> None:
    """Child-side, before exec: a crashing validator must not sit for minutes writing a core (and
    run the check into its timeout, which reads as a device fault)."""
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))


def build_command() -> Optional[tuple[list[str], dict[str, str]]]:
    """The argv + env to run the fabric check with, or ``None`` when nothing is configured/available to run at all.

    ``TT_DEVICE_MCP_FABRIC_CHECK_CMD`` set names an operator's own wrapper, run through ``/bin/bash -c`` exactly as
    before — unchanged semantics for anyone pointed at ``deploy/tt-device-fabric-check.sh`` or an equivalent.

    Unset, this resolves the pinned open tool under ``TTDEV_VALIDATOR_ROOT`` (default
    ``/opt/tt-device-broker/validator``): ``current/build/programming_examples/distributed/fabric_open_probe``, run
    directly against the checkout it was built from (``TT_METAL_RUNTIME_ROOT``/``TT_METAL_HOME``) with its own
    dedicated firmware/kernel cache. It takes no arguments and has no option for traffic or any other work on the
    chips: one fabric open, synchronize, close. A tool that has not been published yet is exactly as unavailable as no
    override at all, so both collapse to the same ``None``.

    Run by a non-root server, the cache and runtime root move to ``fabric-check/`` under its own
    state dir (``_scratch_runtime_root``), with ``TT_METAL_LOGS_PATH`` there too. If that cannot be made
    writable the command is still returned, marked ``NOT_WRITABLE_ENV``: the check is configured but
    cannot run, which ``check()`` reports without starting the tool (a skip, never a pass)."""

    override = os.environ.get("TT_DEVICE_MCP_FABRIC_CHECK_CMD", "").strip()
    if override:
        return ["/bin/bash", "-c", override], {**os.environ, "PYTHONUNBUFFERED": "1"}

    if validator_missing() is not None:
        return None
    binpath, runtime_root = _validator_paths()

    scratch = None if privileges.is_root() else user_state_dir() / "fabric-check"
    # Dedicated so the (root-run) check never depends on $HOME and never pollutes a
    # user's own firmware/kernel cache.
    default_cache = str(scratch / "cache") if scratch else "/var/cache/tt-device-broker/fabric-tt-metal-cache"
    cache = os.environ.get("TTDEV_FABRIC_CACHE", "").strip() or default_cache
    try:
        Path(cache).mkdir(parents=True, exist_ok=True)
    except OSError:
        pass
    argv = [binpath]
    env = {
        **os.environ,
        "PYTHONUNBUFFERED": "1",
        "TT_METAL_CACHE": cache,
        "TT_METAL_RUNTIME_ROOT": runtime_root,
        "TT_METAL_HOME": runtime_root,
    }
    if scratch is not None:
        try:
            root = _scratch_runtime_root(scratch, runtime_root)
            if not os.access(cache, os.W_OK | os.X_OK):
                raise PermissionError(f"'{cache}' is not writable")
        except OSError as e:
            env[NOT_WRITABLE_ENV] = f"{NOT_WRITABLE}: {e}"
        else:
            env.update(TT_METAL_RUNTIME_ROOT=root, TT_METAL_HOME=root, TT_METAL_LOGS_PATH=root)
    return argv, env


async def check(
    argv: list[str],
    env: dict[str, str],
    *,
    timeout_sec: float,
    track: Track,
    terminate: Terminate,
    cwd: Optional[str] = None,
    abort: Optional[Abort] = None,
) -> tuple[Optional[int], str]:
    """Run an already-built fabric command (see ``build_command()``) and return ``(rc, output)``.

    Split from ``classify()`` on purpose: that decision table means something only when applied
    to the built-in validator's OWN output signatures. An operator's ``TT_DEVICE_MCP_FABRIC_CHECK_CMD``
    wrapper has already done its own interpretation and reports it purely through its exit code
    (see ``monitor.verify_fabric_health``), so its stdout must never be run back through this
    table — it owes the validator's output no resemblance.

    Split from ``build_command()`` so a caller that already knows nothing is configured never
    spawns a process just to learn that again.

    ``cwd`` is the caller's to set, not derived from ``env`` here: the fabric open tool
    resolves its kernels from its own runtime root and needs to run from that directory, but an
    operator's override command gets none — it runs from wherever the broker itself runs, exactly
    as before this module existed. Deriving ``cwd`` from an ambient ``TT_METAL_RUNTIME_ROOT`` in
    ``env`` would silently relocate an override's cwd too, since ``env`` for that path is just
    ``os.environ`` and the broker's own process may already have that variable set.
    """
    if env.get(NOT_WRITABLE_ENV):
        raise PermissionError(env[NOT_WRITABLE_ENV])
    rc, raw = await run_probe(
        argv,
        timeout_sec=timeout_sec,
        track=track,
        stream=True,
        env=env,
        cwd=cwd,
        terminate=terminate,
        name="fabric",
        preexec_fn=_no_core_dump,
        abort=abort,
    )
    return rc, raw.decode("utf-8", "replace").strip()
