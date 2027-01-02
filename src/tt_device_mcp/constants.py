# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Shared constants for tt-device-mcp."""

import math
import os
from pathlib import Path

DEFAULT_PORT = 8333  # default --port for the legacy HTTP transport; the socket-based broker never binds it
SERVICE_NAME = "tt-device-mcp"

# Canonical host broker socket (root, multi-tenant). Present → clients use it
# automatically; override with TT_DEVICE_MCP_SOCKET.
DEFAULT_SOCKET = "/run/tt-device-broker/broker.sock"
BROKER_UNIT_PATH = "/etc/systemd/system/tt-device-broker.service"
JOB_RETENTION_SEC = 300  # 5 minutes - grace period before removing finished jobs from memory
STATS_UPDATE_SEC = 30  # How often to persist stats to disk

# Graceful termination: killing a device job without letting it release the chip
# is how the mesh gets wedged. The escalation ladder is SIGINT -> SIGTERM -> SIGKILL.
#
# SIGINT first, and this is the load-bearing part: a ttnn job only releases the
# device from its teardown path (pytest fixture teardown, ttnn's atexit), and that
# path runs only if the interpreter UNWINDS. SIGINT is the one signal that unwinds
# it -- Python raises KeyboardInterrupt. SIGTERM does not: Python installs no
# handler for it, so its default action terminates the process outright, atexit
# never runs, the mesh is never closed, and the eth cores are left mid-transaction.
# For a Python job SIGTERM is therefore no gentler than SIGKILL; only SIGINT is.
#
# The SIGINT window has to cover a real mesh teardown, not a process exit: closing
# a 32-chip 4x8 galaxy drains dispatch queues and shuts eth links down, and a job
# interrupted mid-CCL must first return from the device op it is blocked in. At 10s
# every timeout escalated to SIGKILL and wedged eth cores.
GRACEFUL_KILL_GRACE_SEC = 60

# Window after SIGINT before the SIGKILL of last resort. A job that ignored an
# interrupt for a full minute is not unwinding; SIGTERM is a formality on the way
# to the reap, and reaching SIGKILL means the device was NOT released.
SIGTERM_GRACE_SEC = 15

# SIGINT window for a job the hung reaper stops for silence (spec 01 I10), in place of GRACEFUL_KILL_GRACE_SEC. A job
# that printed nothing for HUNG_SILENCE_SEC is blocked, most often inside a device op, and does not unwind on SIGINT: on
# a Galaxy host every silence reap observed ran the full 60 s and ended at SIGTERM. A HUNG job owes the mesh the reset
# and the full check either way (spec 03 I69), so the long window only delayed recovery. The SIGINT still goes first,
# and SIGTERM (SIGTERM_GRACE_SEC) and SIGKILL follow as on every ladder.
HUNG_SIGINT_GRACE_SEC = 10

# After a job is finalized, any of its processes still alive (a child that left the process group, or one the ladder
# never reached) gets SIGTERM, then SIGKILL after this window. The job itself is already gone, so this is a sweep of
# leftovers, not a teardown: it is kept short because the next job waits on it, but never shorter than 10 s between
# SIGTERM and SIGKILL, so a handler can release the device.
SURVIVOR_TERM_GRACE_SEC = 10

# How long to wait after the survivors' SIGKILL before naming whoever is still alive. A process that outlives SIGKILL is
# stuck in the kernel (state D, most often inside the driver), and no signal will move it.
SURVIVOR_KILL_WAIT_SEC = 2

# How long, counted from a SIGKILL, to keep polling the /dev/tenstorrent holders for the killed processes to let go
# before naming one a holder that will not (spec 01 I67). An exit can sit in the driver's release for seconds; reading
# that as a leftover skipped the post-job gate and left the device held until the next job or the hold ceiling.
HOLDER_RELEASE_WAIT_SEC = 30

# A preemptable job's grace minute. Contention (the job past its time limit AND another job
# waiting) must last this long, unbroken, before the broker does anything to the job: the job
# is expected to see the waiter in the queue and end itself. No signal is sent inside it.
PREEMPT_GRACE_SEC = 60

# A job's queue class, lowest first (spec 01 I75). A yield-at-once job ranks below all of them.
JOB_CLASSES = ("low", "normal", "high", "serving")
DEFAULT_JOB_CLASS = "normal"

# A job may ask for its own silence limit at submit (hung_silence_sec), within these bounds. The
# upper one keeps a wedged job that asked for a long limit from holding the device for more than
# an hour; the lower one keeps a job from being reaped (and the device reset) on a normal pause.
HUNG_SILENCE_MIN_SEC = 60
HUNG_SILENCE_MAX_SEC = 3600
# Storage IO by the job's processes (read_bytes/write_bytes in /proc/<pid>/io) counts as liveness: a silent job still
# reading a model or writing a cache is working. CPU time does not count: a tt-metal host process busy-polls a hung
# device, and counting it would keep exactly the jobs this reaper exists for. IO without output is believed only this
# long (or the job's own limit, if longer): a job that loops on IO without ever printing is still reaped.
HUNG_IO_CAP_SEC = 1800

# Once the grace minute is spent, the job's whole process tree gets SIGTERM and, at most this much later, SIGKILL: 20 s
# for its handlers to release the device. A model worker can close its mesh some 8 s after the SIGTERM and then still
# run the runtime's own exit; a SIGKILL in that exit costs a mesh reset. The job already had its minute to end itself. A tree that all exits through
# its own code on SIGTERM inside it gets the fast post-job check; a SIGKILL, any signal death or an unwitnessed exit
# gets a reset and the full check.
PREEMPT_KILL_GRACE_SEC = 20

# A cut waits at most this long for a chip reset already running in the job's own tree (tt-smi -r, --reset or -glx_reset,
# tt_smi_rescan.sh) to finish before it sends SIGTERM: a reset cut half-way leaves the mesh needing the broker's own reset
# (about 2.5 min), and a healthy one ends well inside a minute. At the bound the job is killed as before (spec 01 I76).
PREEMPT_RESET_WAIT_SEC = 60

# After a blackout of every chip ends a running job (spec 04 I121), how long the broker waits for the job to leave
# RUNNING before it asks for the power cycle anyway. SIGKILL has landed by then, so this only covers the runner's own
# bookkeeping; a tree stuck in the kernel is left to the leftover-holder rung.
CLASS_C_PREEMPT_EXIT_WAIT_SEC = 30

# Before any reset, a process other than a tenant that still maps the device gets SIGTERM and
# this long to let go before SIGKILL (spec 04 I92). The cut of in-flight readers (spec 03 I83) and of a
# job whose every chip is off the bus (spec 04 I121) use it too: neither has a mesh left to close.
# A reader that keeps its mapping through a reset reads chips that are off the bus.
PRE_RESET_TERM_GRACE_SEC = 10

# The longest the pre-reset scan waits for the off-bus chips' detach (a sysfs PCI remove, spec 04
# I92) before it gives up: a remove that does not return in this time counts as not detached, the
# reset is refused and the hold stays for the bounded recovery. One deadline for all the chips.
PRE_RESET_DETACH_TIMEOUT_SEC = 30

# A pre-reset scan that cannot see a holder it knows of (the driver names a pid it could not read,
# often one mid-exit) scans once more after this long before it refuses the reset (spec 04 I92).
PRE_RESET_RESCAN_SETTLE_SEC = 1.0

# A zombie the driver still names whose live threads cannot show whether they hold the device (its
# release may be running in one of them) is rescanned until that settles, once per zombie (spec 04
# I92). An automatic reset under a hold waits until pre_reset_zombie_ladder_reserve_sec() before the
# hold's 10-min ladder mark; any other reset (an operator's, or one with no hold clock) waits up to
# this long: the driver-release bound. A zombie whose whole thread group exited costs no wait at all.
PRE_RESET_ZOMBIE_WAIT_SEC = HOLDER_RELEASE_WAIT_SEC

# A healthy Galaxy mesh reset (~30-60 s), and what a full check takes per chip beside its fabric pass
# (enumeration, ARC, eth and clock reads; generous): the parts of the zombie wait's reserve below.
PRE_RESET_ZOMBIE_MESH_RESET_SEC = 60
FULL_CHECK_PER_CHIP_SEC = 3.0
# The chip count the reserve assumes when the host's own is not known yet: a full Galaxy.
PRE_RESET_ZOMBIE_DEFAULT_CHIPS = 32

# Spec 03 I89: on a multi-tray mesh the reset a job the broker stopped mid-run owes (I69) first waits,
# at most this long, for every process of the job to be gone and for no process to hold a device node.
# A mesh reset issued 1-2 s after the SIGKILL, while the job's teardown was still running, left a chip
# off the bus or failing its post-reset check far more often than an abnormal end with no reset.
POST_KILL_REAP_WAIT_SEC = 30

# Spec 03 I89: once the job is gone, the mesh settles this long before the chips are read and the reset
# runs. Both waits count inside the hold's 10-min ladder bound (spec 04 I76).
POST_KILL_SETTLE_SEC = 10

POST_KILL_POLL_SEC = 0.5

# When a device reset has run long enough to be worth saying so (a 6U Galaxy reset is
# ~30-60s). This is a WARNING line, not a verdict: the reset owns its own systemd scope and
# is deliberately never killed, because one stopped partway through 32 ASICs is far worse
# than one that overran. Our timer expiring therefore says nothing whatsoever about the
# reset — it says we got bored.
DEVICE_RESET_OVERRUN_SEC = 180

# When we give up and call a reset failed. Only a scope that never ends earns that: reaching
# this means the reset is genuinely stuck, not merely slow. Measured on a real box, resets
# routinely pass 180s and go on to succeed — reporting those as failures set the failed-reset
# cooldown, which suppresses the NEXT reset, and left the device held on a verdict about a
# reset that had worked.
DEVICE_RESET_TIMEOUT_SEC = 600

# The CLI reads the streaming reset with a per-read socket timeout, and a reset can sit silent far longer than that
# (quiesce, an overrun tt-smi, the post-reset check): the overrun warning goes to the broker log, not the stream. A
# client that asks for it gets this sentinel line after every quiet interval, so silence never reads as a dead broker.
RESET_STREAM_KEEPALIVE_SEC = 15
RESET_STREAM_KEEPALIVE_LINE = "::keepalive::"

# Upper bound on the post-job fabric traffic check (TT_DEVICE_MCP_FABRIC_CHECK_CMD).
# The check runs a pinned, prebuilt validator — it never compiles — so a healthy pass is
# 45-75s, and anything far past that is a wedged fabric, not a slow one. This bound is what
# a wedge COSTS: the queue is dead until it expires, and only then does recovery start. A
# generous margin here is not caution, it is the wedge's dwell time.
FABRIC_CHECK_TIMEOUT_SEC = 180


def pre_reset_zombie_ladder_reserve_sec(chips: int) -> float:
    """How long before the hold's 10-min ladder mark an automatic reset's zombie wait ends (spec 04
    I76/I92): all that a zombie which clears on the wait's last poll still lets run, under the device
    lock the ladder needs, before the device is back. The last poll, the reader phases the scan may
    still run (detach, grace, release wait), the mesh reset, and its full check with fabric: the fabric
    pass's own bound plus a per-chip read. 407 s on a 32-chip Galaxy, so the ladder is never late."""
    scan = (
        PRE_RESET_RESCAN_SETTLE_SEC + PRE_RESET_DETACH_TIMEOUT_SEC + PRE_RESET_TERM_GRACE_SEC + HOLDER_RELEASE_WAIT_SEC
    )
    full_check = FABRIC_CHECK_TIMEOUT_SEC + FULL_CHECK_PER_CHIP_SEC * max(1, int(chips))
    return scan + PRE_RESET_ZOMBIE_MESH_RESET_SEC + full_check


# The caller's bound on the passive eth-heartbeat read a CLEAN post-job gate runs (spec 03 I30); a healthy read answers
# in ~1s. Matches the self-test's arming budget (server.ETH_CHECK_SELFTEST_BUDGET_SEC): a read this slow could not have
# armed the rung. The built-in probe's own bound sits at most at 90% of this, and its expiry is "no verdict", so the
# gate runs the full pass; this bound expiring is frozen evidence (I16) and holds. An operator override's inner bound is
# this same bound, so its timeout is frozen evidence here as on every other path.
ETH_POST_JOB_TIMEOUT_SEC = 10.0
# The wait before the post-job read is tried once more after it timed out with no verdict (spec 03 I61). The timeouts
# cluster on the first job after a mesh reset and the same device reads in ~1s a moment later, so a short settle is
# enough; the budget between jobs (~10s) rules out more. A retry that is still unmeasured runs the fabric pass.
ETH_POST_JOB_RETRY_SETTLE_SEC = 2.0
# The most the eth-heartbeat read waits for its own reader to finish exiting after killing it on
# a timeout (see monitor._verify_eth_heartbeat_body): a SIGKILLed reader is normally gone in
# milliseconds, and until it is, a holder scan still sees its pid through the driver.
ETH_REAP_SEC = 2.0
# The core-state pass the built-in probe runs after the eth sweep on a post-job read (spec 03 I123). Measured on a
# 32-chip galaxy, one read per core, 130 cores per chip: 12.4 s one chip after another while ttexalens built every
# core's memory map to check the address; 1.0 s since only each chip's first core is checked. Reading several chips at
# once was measured slower (2-26 s), so the pass reads one chip after another (CORE_STATE_WORKERS 1). The deadline
# stays sized for the old serial pass: CORE_STATE_POST_JOB_TIMEOUT_SEC is 20 s, so a healthy pass never reaches it. The
# 1 s re-read of a core that looked not done comes on top. What the pass really gets is the smaller of this and what is
# left of the probe's own bound (ETH_POST_JOB_CORE_TIMEOUT_SEC x 0.9 less the attach, the eth sweep and the re-read). A
# pass that runs past it is an error, never a release and never a hit: the gate treats it like a hit (reset when
# allowed, else not healthy).
CORE_STATE_POST_JOB_TIMEOUT_SEC = 20.0
CORE_STATE_WORKERS = 1
# The post-job read that also reads the cores gets this bound instead of ETH_POST_JOB_TIMEOUT_SEC: the attach (~6 s on
# 32 chips) and the core pass do not fit in 10 s; the probe still ends itself inside 90% of it. 0.9 x 32 less the
# attach (~6 s) and the re-read wait plus margin (2 s) leaves 20.8 s, which holds CORE_STATE_POST_JOB_TIMEOUT_SEC.
ETH_POST_JOB_CORE_TIMEOUT_SEC = 32.0

# The fabric check exits with this when it could not run at all (validator or
# descriptor absent). It means "nothing was learned about the fabric" and must stay
# distinct from exit 0: a check that reports a mesh it never looked at as healthy is
# worse than no check, and one that reports it as broken resets the device for no
# reason. The broker skips on this code and warns.
FABRIC_CHECK_CANNOT_CHECK_RC = 77

# The fabric check exits with this when the validator listed cabling-descriptor links that are
# missing and none extra: a cable that is absent or dead. A hardware verdict, not a skip and not
# a reset: no reset or rung can fix a cable, so the broker holds as a known fabric fault and pages
# once (spec 03 I47).
FABRIC_CHECK_HARDWARE_FAULT_RC = 78

# The recovery ladder's three named rungs, in severity order (0..2) — the one place that names
# them. Lives here, not in health/recovery/stages/ (the package these actually name), so
# metrics.py can import it directly: importing a package submodule always runs that package's
# __init__.py first, and health/recovery/__init__.py imports metrics — a cycle metrics.py's own
# docstring already avoids for fsm.FAULTS by not importing it. constants.py has no import of
# anything under tt_device_mcp, so it carries no such risk for any importer.
STAGE_BRIDGE_RESET = "bridge_reset"
STAGE_SMI_RESET = "smi_reset"
STAGE_POWER_CYCLE = "power_cycle"
STAGE_NAMES = (STAGE_BRIDGE_RESET, STAGE_SMI_RESET, STAGE_POWER_CYCLE)
# Spec 04 I90: every reset step (bridge, glx_reset, the AICLK re-apply) narrates its device-op
# detail with this prefix, and /status reads it as a reset in progress.
DEVICE_RESET_DETAIL_PREFIX = "device reset:"

# A Slurm prologue/epilogue must always return a verdict rather than hang until the site's
# PrologEpilogTimeout kills the script — a kill drains the node with nothing said about what was
# slow. Deadlines are ours, and shorter than any site's, so a step times out into an
# "inconclusive" answer first. Lives here, not server.py, so the CLI can derive its client
# timeout from the same env vars and defaults without importing server.py's heavier dependency
# chain (the mcp package) just to read two numbers.
PRE_STEP_DEADLINE_ENV = "TT_DEVICE_MCP_PRE_STEP_DEADLINE_SEC"
POST_STEP_DEADLINE_ENV = "TT_DEVICE_MCP_POST_STEP_DEADLINE_SEC"
PRE_STEP_DEADLINE_DEFAULT_SEC = 120
POST_STEP_DEADLINE_DEFAULT_SEC = 600

# Margin the CLIENT timeout carries over the server's own step deadline. A fixed client timeout
# independent of the server's would report a transport failure for a step the broker is still
# resolving the instant a site raises its deadline env var past the client's hardcoded number —
# exactly the failure mode this margin exists to prevent. Tying the two together means raising
# the server deadline raises the client timeout with it, automatically.
STEP_CLIENT_TIMEOUT_MARGIN_SEC = 60


def step_deadline_sec(var: str, default: int) -> float:
    """The step deadline honored by the server side of a pre-step/post-step route: how long the
    gate call is allowed before the route reports "inconclusive" instead of hanging. Any value
    that cannot be read as a positive, finite float falls back to ``default`` -- "inf" would
    disable the deadline outright, defeating the guarantee that a step always returns a verdict."""
    raw = os.environ.get(var, "").strip()
    try:
        val = float(raw) if raw else float(default)
    except ValueError:
        val = float(default)
    return val if math.isfinite(val) and val > 0 else float(default)


def step_client_timeout_sec(var: str, default: int) -> float:
    """The CLI's HTTP client timeout for a step route: the server's own deadline (read from the
    same env var, same default) plus STEP_CLIENT_TIMEOUT_MARGIN_SEC, so it always outlasts the
    pass it is waiting on even when a site has raised the server-side deadline."""
    return step_deadline_sec(var, default) + STEP_CLIENT_TIMEOUT_MARGIN_SEC


def user_install_dir() -> Path:
    """The per-user base: venv, CLI symlink, and — under `state/` — everything the
    daemon writes while it runs. One base, so there is one thing to find and one to delete.

    Machine-local, never $HOME: $HOME is a network share on many cluster hosts, and a venv of
    compiled wheels is machine- and arch-specific, so sharing it collides across hosts.

    Boot-cleared on purpose: **nothing here is meant to outlive a reboot.** This shape has no
    boot recovery to protect — it is not a systemd unit, and the container it usually runs in has
    no cron — so a base that survived would only hand the next install a stale venv to write over.
    Re-run the installer after a reboot; that is the supported path, not a fallback.
    """
    override = os.environ.get("TT_DEVICE_MCP_INSTALL_DIR", "").strip()
    return Path(override) if override else Path(f"/tmp/tt-device-mcp-{os.getuid()}")


def user_state_dir() -> Path:
    """Every per-user daemon's runtime state: socket, pid, logs, stats, health journal, job exit
    status. A subdirectory of the install base (above), so the whole per-user footprint is one
    tree — and it inherits that base's guarantee that nothing survives a boot: a job cannot, a
    socket must not, and the one durable reader is the reboot-rung rate limiter that only the
    system broker has a ladder to drive.

    Per-uid because /tmp is only private inside a container; on a reserved bare-metal box two users
    can each run a daemon, and a shared base would hand the second an EACCES it cannot explain.

    Overridable via TT_DEVICE_MCP_STATE_DIR *independently* of the install base, so a test can
    repoint state alone and never touch the live daemon's.
    """
    override = os.environ.get("TT_DEVICE_MCP_STATE_DIR", "").strip()
    return Path(override) if override else user_install_dir() / "state"


def user_socket_path() -> str:
    """Socket for a per-user standalone daemon (no broker, no root). Machine-local, so a detached
    daemon stays reachable for the life of the boot. Everything is socket-based; no TCP port."""
    return str(user_state_dir() / "daemon.sock")


def system_broker_installed() -> bool:
    """True on a broker host: the system unit is installed, whether or not it is running."""
    return os.path.exists(BROKER_UNIT_PATH)


def resolve_socket(explicit=None) -> str:
    """The socket to reach a server, in priority order: explicit/env override,
    the host broker, then this user's standalone daemon (never on a broker host,
    where jobs go to the system broker only). None if nothing's up."""
    cand = explicit or os.environ.get("TT_DEVICE_MCP_SOCKET")
    if cand:
        return cand
    for p in (DEFAULT_SOCKET,) if system_broker_installed() else (DEFAULT_SOCKET, user_socket_path()):
        if os.path.exists(p):
            return p
    return None
