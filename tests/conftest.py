# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Pytest fixtures for tt-device-mcp tests."""

import asyncio
import errno
import fnmatch
import functools
import os
import resource
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from datetime import datetime
from pathlib import Path

import pytest

# Add src directory to path for tests
src_path = Path(__file__).parent.parent / "src"
if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))

import tt_device_mcp.device_holders as device_holders
import tt_device_mcp.job_reap as job_reap
import tt_device_mcp.server as srv
from tt_device_mcp import pre_reset_scan, privileges, privsep, telemetry
from tt_device_mcp.fsm import ServerFsm
from tt_device_mcp.health import bmc_capture, post_reset
from tt_device_mcp.health import evidence as health
from tt_device_mcp.health import recovery as recovery_pkg
from tt_device_mcp.health import shutdown as health_shutdown
from tt_device_mcp.health.core import HealthState
from tt_device_mcp.health.monitor import HealthMonitor
from tt_device_mcp.health.monitors import eth, heartbeat, pci
from tt_device_mcp.health.recovery import RecoveryDeps, offbus_power_cycle, pcie_guard
from tt_device_mcp.health.recovery import base as recovery_base
from tt_device_mcp.health.recovery import galaxy as recovery_galaxy
from tt_device_mcp.health.recovery.power_cycle_reason import PowerCycleReason
from tt_device_mcp.health.recovery.stages import power_cycle as power_cycle_stage
from tt_device_mcp.server import (
    _ensure_async_primitives,
    _reset_for_testing,
    get_job_queue,
    jobs,
)

# The broker's boot flow, construction only. It moved off import so that importing the module can
# never touch the device (resolving the platform means a tt-smi snapshot); the suite still needs
# the subsystem it builds, because srv.health_monitor / srv.recovery_mechanism / the two platform
# aliases are the seams almost every test monkeypatches. probe_platform stays off: a test that
# cares about the platform declares TT_DEVICE_MCP_RESET_MODE or drives resolve_platform itself.
# Boot latches the privilege probes; the sudoers listing (`sudo -n -l ipmitool`) never reaches the host
# from the suite, not even at import. test_privileges drives the real probe against a stub.
_real_sudo_probe = privileges._ipmi_sudo_allowed
privileges._ipmi_sudo_allowed = lambda: False
srv.boot_broker()
privileges._ipmi_sudo_allowed = _real_sudo_probe


def power_cycle_reason(text="test power cycle", **fields):
    """A host power-cycle reason record (spec 04 I113): every path that requests a cycle must pass one."""
    fields.setdefault("trigger", "test")
    fields.setdefault("fault_class", "test")
    return PowerCycleReason(text, **fields)


@pytest.fixture(autouse=True)
def old_host_boot(monkeypatch):
    """Pin this host's boot time to a day ago around every test: the power-cycle cooldown counts from the host's boot
    (spec 04 I65), and a suite run soon after the runner's own reboot must not see every power cycle in cooldown."""
    monkeypatch.setattr(srv, "_boot_btime_id", lambda: str(int(time.time()) - 86400))


@pytest.fixture(autouse=True)
def no_host_reset(monkeypatch):
    """The dead-chip watch looks for a chip reset in the host's process table (spec 03 I131): a test never sees the
    host's own. A test of that scan puts the real one back."""
    monkeypatch.setattr(telemetry, "_host_resets", dict)


@pytest.fixture(autouse=True)
def umd_lock_dir_is_private(monkeypatch, tmp_path_factory):
    """Every job a test runs passes the runner's UMD lock step (spec 05 I14): point it at an empty temp dir so the
    suite never changes the modes of the host's real lock files."""
    monkeypatch.setattr(privsep, "UMD_LOCK_DIR", str(tmp_path_factory.mktemp("umd-locks")))


@pytest.fixture(autouse=True, scope="session")
def jobs_can_trap_sigint():
    """A suite started in the background of a script (a detached or CI run) inherits SIGINT ignored, and every job it
    spawns inherits that too: a shell cannot trap a signal ignored on entry, so the kill ladder's SIGINT never reaches
    a test job's trap. Run the tests as the broker runs under systemd, with SIGINT at its default."""
    prev = signal.getsignal(signal.SIGINT)
    if prev is signal.SIG_IGN:
        signal.signal(signal.SIGINT, signal.default_int_handler)
    yield
    signal.signal(signal.SIGINT, prev)


@pytest.fixture(autouse=True)
def sse_exit_flag_clear(monkeypatch):
    """sse-starlette ends every open SSE stream once its process-wide ``AppStatus.should_exit`` is set, and nothing in
    the process clears it. A test that drives a server's ``handle_exit`` sets it, so each test starts with it clear."""
    from sse_starlette.sse import AppStatus

    monkeypatch.setattr(AppStatus, "should_exit", False)


@pytest.fixture(autouse=True)
def host_not_shutting_down(monkeypatch):
    """A probe that exits by SIGTERM/SIGKILL asks systemd whether the host is going down (spec 03 I63). Tests never ask
    the host's systemd: its answer depends on the runner (a boot still settling, a guard that refuses the call). A test
    of that read stubs ``_systemctl`` itself."""
    monkeypatch.setattr(health_shutdown, "_systemctl", lambda *args: "")


@pytest.fixture(autouse=True)
def quick_post_kill_settle(monkeypatch):
    """The post-kill wait and settle (spec 03 I89) take no wall time unless a test sets them: a 32-chip kill test would
    otherwise sleep the settle, and wait out a real holder on a device host."""
    monkeypatch.setattr(srv, "POST_KILL_REAP_WAIT_SEC", 0)
    monkeypatch.setattr(srv, "POST_KILL_SETTLE_SEC", 0)
    monkeypatch.setattr(srv, "POST_KILL_POLL_SEC", 0.01)
    monkeypatch.setattr(srv, "_kill_reset_job", {})


@pytest.fixture(autouse=True)
def reset_post_reset_fabric_debt():
    """Clear the process-wide post-reset fabric debt (spec 04 I32) around every test: a reset one
    test drove must not hold a release in the next."""
    from tt_device_mcp.health.post_reset import DEVICE_CLOSE_CLOCK, FABRIC_DEBT, LAST_ENDED

    LAST_ENDED.__init__()
    DEVICE_CLOSE_CLOCK.__init__()  # a start-up test arms it: the next fabric pass must not wait its 60 s (03 I120)
    FABRIC_DEBT.owed = ""
    FABRIC_DEBT.pass_monotonic = 0.0
    FABRIC_DEBT.reset_monotonic = FABRIC_DEBT.settle_served = 0.0
    yield
    DEVICE_CLOSE_CLOCK.__init__()
    FABRIC_DEBT.owed = ""
    FABRIC_DEBT.pass_monotonic = 0.0
    FABRIC_DEBT.reset_monotonic = FABRIC_DEBT.settle_served = 0.0


@pytest.fixture(autouse=True)
def no_wall_settle_sleep(monkeypatch):
    """The post-reset settle (spec 04 I32, 90 s) and the fabric start settle (03 I120, 60 s) take no wall time: the
    same slices, chip checks and seconds returned. A ladder test that resets a 32-chip mesh otherwise sleeps the whole
    settle. The settle's own tests ask for ``wall_settle_sleep`` and run the real ``_settle_sleep``."""
    real_sleep = asyncio.sleep

    async def zero_wait(_step):
        await real_sleep(0)

    monkeypatch.setattr(srv, "_settle_sleep", functools.partial(srv._settle_sleep, sleep=zero_wait))


@pytest.fixture
def wall_settle_sleep(monkeypatch, no_wall_settle_sleep):
    """Undo ``no_wall_settle_sleep``: the test stubs ``asyncio.sleep`` and counts the settle's slices."""
    monkeypatch.setattr(srv, "_settle_sleep", srv._settle_sleep.func)


@pytest.fixture(autouse=True)
def reset_removed_chip_records():
    """Clear the record of chips the broker removed (spec 04 I69) around every test: a chip one test
    isolated must not read as removed, and so withhold the rescan, in the next."""
    from tt_device_mcp.health.monitors import pci

    pci.REMOVED_CHIPS.clear()
    yield
    pci.REMOVED_CHIPS.clear()


@pytest.fixture(autouse=True)
def reset_pci_writer():
    """Clear the one in-flight PCI writer and its PCI-wedged latch (spec 04 I76) around every test."""
    try:
        from tt_device_mcp.health.pci_writer import PCI_WRITER
    except ImportError:
        yield
        return
    PCI_WRITER.reset_for_tests()
    yield
    PCI_WRITER.reset_for_tests()


@pytest.fixture(autouse=True)
def reset_foreign_holders_seen():
    """Forget the foreign holders a gate recorded: one test's must not reach the next test's
    foreign-holder verify event. Only when the server module is already loaded."""
    yield
    srv = sys.modules.get("tt_device_mcp.server")
    if srv is not None:
        srv._foreign_holders_seen = ("", [])
        srv._foreign_holders_logged.clear()


@pytest.fixture(autouse=True)
def reset_broker_internal_pids():
    """Clear the broker-internal pid registry (spec 04 I59) around every test: a probe one test
    spawned through run_probe must not discount a holder in the next."""
    from tt_device_mcp import device_holders

    device_holders._broker_internal.clear()
    yield
    device_holders._broker_internal.clear()


@pytest.fixture(autouse=True)
def reset_host_action_state():
    """Clear the process-wide mechanism's pending host action (spec 04 I34) around every test: escalate() refuses every
    rung under it, so one a test left behind would stop the next test's ladder."""

    def clear():
        m = srv.recovery_mechanism
        if m is None:
            return
        m.host_action_requested = None
        m._host_action_reset_refused = None
        # The last mesh reset's per-process record (spec 04 I93): one test's reset does not space the next's sweep.
        m.last_mesh_reset_run = None

    clear()
    yield
    clear()


@pytest.fixture(autouse=True)
def isolate_process_globals():
    """Restore os.environ and sys.argv around every test.

    Several commands write these themselves — `cmd_daemon_start` assigns
    os.environ["TT_DEVICE_MCP_SOCKET"] directly and `start-fg` reassigns sys.argv — and monkeypatch
    cannot undo a write to a name it did not set. Leaked, they steer later tests: a socket path in
    a deleted tmp dir, or an argv the next parser reads. Closed here rather than per test, because
    the leak is a property of the code under test, not of any one caller.
    """
    env, argv = dict(os.environ), list(sys.argv)
    yield
    os.environ.clear()
    os.environ.update(env)
    sys.argv[:] = argv


# Spec 09 I9: a test may signal only processes this pytest process spawned. The broker's kill paths (the dead-chip
# valve's holder kill, the survivor reap's pgid backstop, foreign-holder reclaim) act on whatever the host's /proc
# shows, and a test that reached one unstubbed on a device host SIGKILLed real jobs holding the real device. Every child
# inherits this token, so a child that left the session or was re-parented still reads as ours; each process (an xdist
# worker included) gets its own value.
_SPAWN_TOKEN_ENV = "TT_DEVICE_MCP_TEST_SPAWN_TOKEN"
_SPAWN_TOKEN = f"{os.getpid()}-{time.time_ns()}"
os.environ[_SPAWN_TOKEN_ENV] = _SPAWN_TOKEN
_real_kill, _real_killpg = os.kill, os.killpg


def _proc_stat_fields(pid: int) -> "list[str] | None":
    try:
        with open(f"/proc/{pid}/stat") as f:
            data = f.read()
    except OSError:
        return None
    return data[data.rindex(")") + 2 :].split()


# A live process's environ reads empty while it execs: the new image's environment is not set up
# yet. A setsid child that is exec'ing its command, with its shell gone, then shows neither ancestry
# nor token (seen under load in a PID namespace). Such a read is taken again, for at most this long.
_TOKEN_REREAD_SEC = 2.0
_PF_KTHREAD = 0x00200000


def _carries_spawn_token(pid: int) -> bool:
    """pid's environ holds this run's token. An empty read of a live user process cannot tell and
    is read again until the bound; one still empty then, a zombie or a kernel thread is not ours."""
    deadline = time.monotonic() + _TOKEN_REREAD_SEC
    while True:
        try:
            with open(f"/proc/{pid}/environ", "rb") as f:
                raw = f.read()
        except OSError:
            return False
        if raw:
            return f"{_SPAWN_TOKEN_ENV}={_SPAWN_TOKEN}".encode() in raw.split(b"\0")
        fields = _proc_stat_fields(pid)
        if fields is None or fields[0] in ("Z", "X") or int(fields[6]) & _PF_KTHREAD:
            return False
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.005)


def _spawned_by_this_run(pid: int) -> bool:
    """pid is this process, one of its descendants, or a process that inherited its token."""
    me, cur = os.getpid(), pid
    for _ in range(4096):
        if cur == me:
            return True
        fields = _proc_stat_fields(cur) if cur and cur > 1 else None
        if fields is None:
            break
        cur = int(fields[1])
    return _carries_spawn_token(pid)


# include/linux/sched.h: do_exit sets it on each thread before it drops the mm (empty environ).
_PF_EXITING = 0x4


def _thread_stat_fields(pid: int, tid: str) -> "list[str] | None":
    try:
        with open(f"/proc/{pid}/task/{tid}/stat") as f:
            data = f.read()
    except OSError:
        return None
    return data[data.rindex(")") + 2 :].split()


def _exited(pid: int) -> bool:
    """pid has exited or is exiting (no thread of it can act on a signal any more), or is gone."""
    try:
        tids = os.listdir(f"/proc/{pid}/task")
        for tid in tids:
            fields = _thread_stat_fields(pid, tid)
            if fields is not None and fields[0] not in ("Z", "X") and not int(fields[6]) & _PF_EXITING:
                return False
        return bool(tids) and set(os.listdir(f"/proc/{pid}/task")) <= set(tids)
    except FileNotFoundError:
        return True
    except (OSError, ValueError, IndexError):
        return False


def _group_members(pgid: int) -> list:
    members = []
    for name in os.listdir("/proc"):
        if name.isdigit():
            fields = _proc_stat_fields(int(name))
            if fields is not None and int(fields[2]) == pgid:
                members.append(int(name))
    return members


class _SignalGuard:
    """Refuses (EPERM, nothing delivered) a signal aimed at a process this run did not spawn, and records it so the test
    fails."""

    def __init__(self):
        self.refused: list = []
        self.owned = _spawned_by_this_run

    def _foreign(self, pids: list) -> list:
        """The pids that exist and are not this run's. A process (or an ancestor) that exits during the ppid walk breaks
        it, so a miss is read again; one that is gone, exiting or exited by then is skipped."""
        return [
            p
            for p in pids
            if not self.owned(p) and os.path.exists(f"/proc/{p}") and not self.owned(p) and not _exited(p)
        ]

    def _refuse(self, what: str, sig: int, members: list):
        self.refused.append(f"{what}(signal {int(sig)}) reaches pid(s) {members[:8]} this test did not spawn")
        raise PermissionError(errno.EPERM, f"spec 09 I9: refused {what}: not spawned by this test run")

    def kill(self, pid: int, sig: int):
        if sig == 0:
            return _real_kill(pid, sig)
        if pid == -1:
            return self._refuse(f"os.kill({pid})", sig, ["every process"])
        if pid <= 0:
            return self.killpg(os.getpgid(0) if pid == 0 else -pid, sig, what=f"os.kill({pid})")
        if self._foreign([pid]):
            return self._refuse(f"os.kill({pid})", sig, [pid])
        return _real_kill(pid, sig)

    def killpg(self, pgid: int, sig: int, what: str = ""):
        what = what or f"os.killpg({pgid})"
        if sig == 0:
            return _real_killpg(pgid, sig)
        members = _group_members(os.getpgid(0) if pgid == 0 else pgid)
        foreign = self._foreign(members)
        if foreign:
            return self._refuse(what, sig, foreign)
        return _real_killpg(pgid, sig)


@pytest.fixture(autouse=True)
def signal_guard(monkeypatch):
    """Spec 09 I9: no test signals a process it did not spawn. A refused signal fails the test."""
    guard = _SignalGuard()
    monkeypatch.setattr(os, "kill", guard.kill)
    monkeypatch.setattr(os, "killpg", guard.killpg)
    yield guard
    if guard.refused:
        pytest.fail("spec 09 I9: this test signalled processes it did not spawn: " + "; ".join(guard.refused))


def pytest_addoption(parser):
    parser.addoption(
        "--no-device-tests",
        action="store_true",
        default=False,
        help="skip every @pytest.mark.device test even on a host that has /dev/tenstorrent",
    )


def pytest_configure(config):
    config.addinivalue_line(
        "markers",
        "device: needs real Tenstorrent hardware; skipped without /dev/tenstorrent (spec 09 I8)",
    )
    config.addinivalue_line("markers", "xdist_group(name): under -n, tests of one group run on one worker")
    config.addinivalue_line(
        "markers", "post_land: slower CLI or transport coverage that runs with the full suite after landing"
    )
    # Under -n, the short fork-heavy deploy-script tests (marked xdist_group("forks")) share one
    # worker, so they no longer start their shell processes on every worker at once. Set here, not in
    # addopts: a run without xdist (-p no:xdist) would refuse --dist. An explicit --dist is kept.
    passed = list(config.invocation_params.args) + os.environ.get("PYTEST_ADDOPTS", "").split()
    if getattr(config.option, "dist", None) == "load" and not any(a.startswith("--dist") for a in passed):
        config.option.dist = "loadgroup"
    # A worker re-reads the command line, so it never sees the switch above and would not tag its
    # tests with their group: without the tag the controller schedules each test on its own.
    if getattr(config, "workerinput", {}).get("loadgroup"):
        config.option.loadgroup = True


@pytest.hookimpl(optionalhook=True)
def pytest_configure_node(node):
    node.workerinput["loadgroup"] = node.config.getvalue("dist") == "loadgroup"


# One worker running the fork-heavy group back to back starts ~400 processes/s while a test runs. Under
# -n, each of these tests is followed by a pause of FORKS_PACE times its own run time, so the group starts
# about 400 / (1 + FORKS_PACE) processes/s, which leaves room for the other workers' share of the
# under-100/s budget while they keep running the rest of the suite. A serial run (no xdist, or
# -p no:xdist) has no other workers to make room for and does not pause.
# The run time paced is the CPU time the test and its finished child processes used, capped at its wall
# time. The processes a test starts follow the work it does, not the time it waits for a busy host: on an
# idle host the two are close, and on a loaded one a wall-time pause would grow with the load while
# the test starts no more processes, which made this one worker the longest part of a parallel run.
# Measured on a 32-core host at load ~100 under -n 8: the group starts about 3,800 processes, and paced
# this way it took about 200 s on its worker, about 19 processes/s.
FORKS_PACE = 6


def cpu_seconds():
    kids = resource.getrusage(resource.RUSAGE_CHILDREN)
    return time.process_time() + kids.ru_utime + kids.ru_stime


def fork_pace_pause(wall, cpu):
    return FORKS_PACE * max(0.0, min(wall, cpu))


@pytest.fixture(autouse=True)
def pace_fork_heavy_tests(request):
    mark = request.node.get_closest_marker("xdist_group")
    paced = getattr(request.config, "workerinput", None) is not None and getattr(
        request.config.option, "loadgroup", False
    )
    if not paced or mark is None or "forks" not in (*mark.args, mark.kwargs.get("name")):
        yield
        return
    start, cpu_start = time.monotonic(), cpu_seconds()
    yield
    time.sleep(fork_pace_pause(time.monotonic() - start, cpu_seconds() - cpu_start))


# The real /dev/tenstorrent, hardcoded here rather than read from srv.TT_DEV_DIR, because the
# fixture below sandboxes that module attribute out from under every unmarked test — asking the
# module would make the marker's own gate answer "no device" on a box that has one.
_REAL_TT_DEV_DIR = "/dev/tenstorrent"


def _real_device_present() -> bool:
    """Whether this host has chips a device-marked test could actually run against.

    Numeric entries only, matching `_present_chip_indices()`. A live host's /dev/tenstorrent
    also holds `by-id`, a directory — counting it would unseal and run every device-marked test
    on a box whose chips are all off the bus, where the broker itself sees none.
    """
    try:
        return any(e.name.isdigit() for e in os.scandir(_REAL_TT_DEV_DIR))
    except OSError:
        return False


@pytest.fixture(autouse=True)
def device_marked(request) -> bool:
    """Whether this test declared `@pytest.mark.device` — and may therefore reach real silicon.

    Autouse and requested by name from `isolate_device_state`, so the skip decision is made
    before any seal is lifted: a marked test on a device-free host must skip, not run unsealed.
    """
    if request.node.get_closest_marker("device") is None:
        return False
    if request.config.getoption("--no-device-tests"):
        pytest.skip("device tests disabled by --no-device-tests")
    if not _real_device_present():
        pytest.skip(f"no chips at {_REAL_TT_DEV_DIR} on this host")
    return True


class _FlatTmpDirs:
    """A fresh empty dir per call, made in one session dir without listing it."""

    def __init__(self, root: Path):
        self._root = root

    def mktemp(self, basename: str) -> Path:
        return Path(tempfile.mkdtemp(prefix=f"{basename}-", dir=self._root))


@pytest.fixture(scope="session")
def isolation_tmp_root(tmp_path_factory):
    """The one dir every test's isolation dirs go in; pytest's basetemp retention cleans it."""
    return tmp_path_factory.mktemp("isolation")


@pytest.fixture(scope="session")
def device_probe_cache_root(tmp_path_factory):
    """One tt-metal cache dir for every device test in the run — see _redirect_probe_caches."""
    return tmp_path_factory.mktemp("device-probe-cache")


def _seal_real_hardware(monkeypatch, tmp_dirs):
    """Hide the host's real hardware from a test that did not declare it needs hardware.

    Every patch here answers the same question — can this test see or reach real silicon —
    so they lift together under the `device` marker and nowhere else. Split out from the
    fixture body for exactly that reason: the seals that remain there are about durable
    broker state and the destructive rungs, which no marker ever lifts.
    """
    monkeypatch.setattr(pci, "SYSFS_CLASS_DIR", tmp_dirs.mktemp("sysfs"))
    # A host running this suite may have the real pinned fabric validator installed at the
    # default TTDEV_VALIDATOR_ROOT (see health.monitors.fabric.build_command) — point it at an
    # empty dir so an unset TT_DEVICE_MCP_FABRIC_CHECK_CMD reliably resolves to "no built-in
    # validator either", never to a real binary that would open a live mesh.
    # TTDEV_FABRIC_BIN/_RUNTIME_ROOT each override VROOT-derived resolution outright,
    # so clearing VROOT alone is not a real sandbox while any of them could be ambient (a leaked
    # setenv from another test, a host-level env file) — clear both, and the override
    # command itself, so every test starts from the same "nothing configured or installed" floor.
    monkeypatch.setenv("TTDEV_VALIDATOR_ROOT", str(tmp_dirs.mktemp("no-fabric-validator")))
    # A fabric check stops the host's device readers first (a real `systemctl stop`, which the spawn
    # tripwire refuses off the marker). A test of that quiesce sets its own.
    monkeypatch.setattr(srv._recovery_deps, "quiesce_readers", None)
    monkeypatch.delenv("TTDEV_FABRIC_BIN", raising=False)
    monkeypatch.delenv("TTDEV_FABRIC_RUNTIME_ROOT", raising=False)
    monkeypatch.delenv("TT_DEVICE_MCP_FABRIC_CHECK_CMD", raising=False)
    # Same sandboxing for the eth-heartbeat probe (health.monitors.eth) — a host running this
    # suite may have a REAL tt-metal python_env somewhere that can `import ttexalens` (this box
    # does, at a dev checkout entirely outside the broker's own candidate paths); the point isn't
    # that today's candidates happen to miss it, it's that no test may ever spawn the real probe
    # or touch a device. TTDEV_VALIDATOR_ROOT is already sandboxed above, which also clears the
    # validator's own python_env candidate; TT_DEVICE_MCP_ETH_HEARTBEAT_CMD, TTDEV_ETH_CHECK_PYTHON,
    # TTDEV_ETH_VENV and TTDEV_ETH_CHECK_PROBE are the other ways a real, working command could
    # reach eth.build(), so every one of them starts unset. The self-block (TTDEV_ETH_CHECK_ALLOW_KNOWN_BROKEN) is the
    # primary gate — unset, eth.build() returns None before ever resolving a python — but it is
    # cleared too, both for a clean default and so a test that DOES set it starts from a known
    # floor. The last candidate, DEFAULT_ETH_VENV_PYTHON, is a hardcoded path with no env override,
    # so it is patched to a path that cannot exist rather than trusted to stay absent on every box
    # this suite ever runs on.
    monkeypatch.delenv("TT_DEVICE_MCP_ETH_HEARTBEAT_CMD", raising=False)
    monkeypatch.delenv("TTDEV_ETH_CHECK_PYTHON", raising=False)
    monkeypatch.delenv("TTDEV_ETH_VENV", raising=False)
    monkeypatch.delenv("TTDEV_ETH_CHECK_PROBE", raising=False)
    monkeypatch.delenv("TTDEV_ETH_CHECK_TIMEOUT", raising=False)
    # BOTH arming spellings start unset, not just the legacy one: a host whose broker self-test
    # armed the rung exports TTDEV_ETH_CHECK_ARMED=1 into every child — including this suite —
    # and a leaked armed flag flips every disarmed-skip test into the armed path.
    monkeypatch.delenv("TTDEV_ETH_CHECK_ARMED", raising=False)
    monkeypatch.delenv("TTDEV_ETH_CHECK_ALLOW_KNOWN_BROKEN", raising=False)
    monkeypatch.setattr(eth, "DEFAULT_ETH_VENV_PYTHON", str(tmp_dirs.mktemp("no-eth-venv") / "bin" / "python"))
    # eth._probe_path()'s two remaining candidates, same rationale: TTDEV_ROOT defaults to
    # /opt/tt-device-broker, and this box's real broker install genuinely has a real
    # eth-heartbeat-probe.py staged there — sandboxed to an empty dir so that candidate misses.
    # eth._REPO_ROOT defaults to THIS repo's own checkout (an editable install), which genuinely
    # has deploy/tt-device-eth-heartbeat-probe.py too — patched to an empty dir for the same
    # reason DEFAULT_ETH_VENV_PYTHON is: a test must never resolve a real, executable probe path
    # by construction, not by this box happening not to have one where a candidate looks.
    monkeypatch.setenv("TTDEV_ROOT", str(tmp_dirs.mktemp("no-eth-install-root")))
    monkeypatch.setattr(eth, "_REPO_ROOT", tmp_dirs.mktemp("no-eth-repo-checkout"))
    # PCI_DEVICES_DIR defaults to the REAL /sys/bus/pci/devices, read at import time (so an env
    # var set here would arrive too late) — every test that reaches chip_node_present() without
    # patching this itself would otherwise read this box's own live PCI topology. A default here
    # does not disturb the ~14 tests that already patch it to their own scenario-specific dir:
    # their own monkeypatch.setattr runs later, in the test body, and simply overrides this one.
    monkeypatch.setattr(pci, "PCI_DEVICES_DIR", tmp_dirs.mktemp("no-pci-devices"))
    # pcie_guard reads sysfs under SYS_ROOT (the between-jobs check records the PCI topology):
    # an empty root, for the same reason.
    monkeypatch.setattr(pcie_guard, "SYS_ROOT", tmp_dirs.mktemp("no-sys-root"))
    # TT_DEV_DIR defaults to the REAL /dev/tenstorrent and is read fresh by _present_chip_indices()
    # on every call — on a build host with actual hardware (unlike CI, which has none) a test that
    # never sets this itself silently probes the real device count instead of the scenario it
    # declares, and its assertions then depend on which machine happens to run them. Sandboxed to
    # an empty dir here for the same reason PCI_DEVICES_DIR is above; the ~40+ tests that already
    # patch it to their own scenario-specific dir are unaffected — their own monkeypatch.setattr
    # runs later, in the test body, and simply overrides this default.
    monkeypatch.setattr(srv, "TT_DEV_DIR", str(tmp_dirs.mktemp("no-dev-tenstorrent")))
    # reclaim_foreign_holders' default identity check reads the REAL /proc/<pid>/stat for
    # whatever pid a test's fake HolderScan names — a fake pid that happens to exist as a real
    # process on the host running the suite (kernel threads like 100/200 are common, and 4242 has
    # shown up too) makes a test that forgot to inject its own `read_starttime` signal for a
    # reason unrelated to what it asserts, exactly like TT_DEV_DIR above. Pinned to a function
    # that returns None — "unreadable identity" is reclaim's own fail-safe meaning "never signal
    # this pid" — rather than a fixed non-None value, so a test that omits the seam doesn't
    # silently keep working with a deterministic-but-wrong identity: it gets an empty `signalled`
    # list and fails its own assertions immediately, on every host, the same way every time. A
    # test that means to exercise real signalling injects `read_starttime` itself, the same as
    # `kill`/`sleep`/`rescan`.
    monkeypatch.setattr(device_holders, "_read_proc_starttime", lambda pid: None)
    # tt-kmd's holder record defaults to the REAL /proc/driver/tenstorrent, which exists on a
    # broker host and not on CI — unsandboxed, enumerate_device_holders() would take the driver
    # branch on one and the fd-walk branch on the other, so a test's verdict would depend on which
    # machine ran it. Pointed at a path that cannot exist, which makes _driver_holder_pids decline
    # and every unmarked test exercise the walk, exactly as before this route existed. A test about
    # the driver route stages its own directory and points this at it.
    monkeypatch.setattr(device_holders, "DRIVER_PROC_DIR", str(tmp_dirs.mktemp("no-tt-driver-proc") / "absent"))
    # The leftover fence (01 I16) reads the REAL /proc/<pid>/cgroup of whatever holder a scan names
    # — on a broker host a live job's pid sits in a real ttdev-job-<id>.scope this suite never
    # started, and would read as a reaped job's leftover that refuses the test's reset. Pointed at
    # an empty dir; a test about the fence stages its own. Its per-process state starts empty.
    monkeypatch.setattr(job_reap, "LEFTOVER_PROC_DIR", str(tmp_dirs.mktemp("no-leftover-proc")))
    # The tenant rule reads a holder's REAL /proc/<pid>/cgroup at scan time for the same reason: on a
    # broker host a live job's pid would read as scoped. Empty dir; a test about scopes stages its own.
    monkeypatch.setattr(device_holders, "SCOPE_PROC_DIR", str(tmp_dirs.mktemp("no-scope-proc")))
    monkeypatch.delenv(device_holders.TENANT_UIDS_ENV, raising=False)
    # The fd walk reads the REAL /proc and matches each fd against DEVICE_DIR, which defaults to the
    # REAL /dev/tenstorrent: on a device host, any real job or service of a uid >= 1000 that has the
    # device open reads as a live tenant, so a test that runs a job, a rung or a hold through the
    # holder gate waits on it or sees its rung blocked, depending on what the host runs right then.
    # Pointed at a path that cannot exist, like DRIVER_PROC_DIR; a test about holders stages its own.
    monkeypatch.setattr(device_holders, "DEVICE_DIR", "/nonexistent/tt-device-mcp-test/dev-tenstorrent")
    monkeypatch.setattr(srv, "reaped_survivors", {})
    monkeypatch.setattr(srv, "_leftover_fence_detail", "")
    monkeypatch.setattr(srv, "_leftover_unkillable_since", None)
    monkeypatch.setattr(srv, "_leftover_unkillable_mono", None)
    monkeypatch.setattr(srv, "_leftover_deadline_paged", False)
    monkeypatch.setattr(srv, "_leftover_rung_last_try", 0.0)
    monkeypatch.setattr(srv, "_leftover_rung_stage", "")
    monkeypatch.setattr(srv, "_leftover_rung_detail", "")
    monkeypatch.setattr(srv, "_leftover_rung_task", None)
    monkeypatch.setattr(srv, "_dead_chip_stuck", {})
    monkeypatch.setattr(srv, "_dead_chip_stuck_seen", None)
    monkeypatch.setattr(job_reap, "_outstanding_reads", {})
    monkeypatch.setattr(srv, "_leftover_dead_chip", False)
    monkeypatch.setattr(recovery_base, "_reenumerate_withheld_journaled", {})
    # The pollers a quiesce stopped and owes a restore. None: read again from the per-test health dir.
    monkeypatch.setattr(srv, "_pollers_to_restore", None)
    # A stop is confirmed by re-reading the unit's state; fakes that always read "active" read it once.
    monkeypatch.setattr(srv, "POLLER_STOP_VERIFY_SEC", 0.0)
    # The reset argv/mode env vars are read live (never cached), so an operator's own shell/CI
    # environment leaks straight into whatever argv a test builds — cleared here for a
    # deterministic floor; a test exercising a declared mode/override sets it itself afterward.
    monkeypatch.delenv("TT_DEVICE_MCP_RESET_ARGS", raising=False)
    monkeypatch.delenv("TT_DEVICE_MCP_RESET_MODE", raising=False)
    # Read live too: a broker host declares its chip count here (this box says 8), which would
    # override every test's own /dev-enumeration fixture and drag multi-chip requirements into
    # tests that construct single-chip hosts.
    monkeypatch.delenv("TT_DEVICE_MCP_EXPECTED_CHIPS", raising=False)

    # The cold rung needs ipmitool AND an openable /dev/ipmi*, so without this the rung's state
    # would depend on what the machine running the suite happens to have — green on a box with a
    # BMC, red on CI without one. Pinned present: the default-armed shape the ladder tests assert.
    # A test about a host WITHOUT it latches its own record.
    # tt-smi is a device tool, so an unmarked test must not see one: whether it is on PATH is a
    # property of the machine running the suite, and preflight verdicts keyed on it answered one
    # way on a developer box and another in CI. Sealed absent here and lifted under the marker,
    # like every other hardware seal. A test that needs it present patches `srv.shutil.which`.
    _host_which = shutil.which

    def _sealed_which(name, *args, **kwargs):
        return None if name == "tt-smi" else _host_which(name, *args, **kwargs)

    monkeypatch.setattr(srv.shutil, "which", _sealed_which)
    # The privilege half of the ladder's arming (spec 04 I17). Unpinned, every rung's state would
    # follow whether the suite happened to run as root on a host with setpci and a reachable BMC.
    # Pinned by latching a fully privileged record rather than by patching the accessors, so the
    # derived capabilities and the boot line both read it and cannot describe different hosts. A
    # test about an unprivileged daemon latches its own.
    monkeypatch.setattr(privileges, "_LATCHED", dict.fromkeys(privileges._PROBES, True))
    # The dead-chip sampler asks systemd whether a reset scope is live, and returns early
    # when one is — isolating chips out of a running reset is what leaves a box short a
    # tray. Unstubbed, that question reaches the real host: the sampler tests then pass or
    # fail on whether this machine happened to be resetting a device while they ran, which
    # is how three of them failed on a developer box mid-incident and nowhere else. A test
    # that means to exercise the guard patches this itself.
    monkeypatch.setattr(srv.recovery_mechanism, "scope_active", lambda: False)
    # Same hole for a job's own scope: _terminate_job asks systemd whether ttdev-job-<id>.scope
    # is active. On a broker host whose live job shares a test job's id, the real answer is yes
    # and the kill path goes to `systemctl kill` on the host's job. A test about scopes patches it.
    monkeypatch.setattr(srv, "_scope_active", lambda scope: False)

    # The pre-reset holder scan (spec 04 I92) walks /proc and signals the readers it finds. Unstubbed,
    # a unit test's reset would scan this machine's real processes. Every reset here sees a clear
    # scan; the scan's own tests drive it through its seams.
    async def _clear_scan(**_kw):
        return pre_reset_scan.PreResetScan()

    monkeypatch.setattr(srv, "clear_device_readers", _clear_scan)


def _redirect_probe_caches(monkeypatch, tmp_dirs, device_marked, session_root):
    """Keep the fabric and eth probes off the real /var/cache, marker or not.

    Both default to a hardcoded real /var/cache/tt-device-broker path and mkdir it, so this is
    a redirect rather than a delenv. A device test gets one session-scoped dir instead of a
    fresh per-test one: these hold a compiled tt-metal cache, and a per-test dir would make
    every device test pay the build again.
    """
    if device_marked:
        fabric, eth_cache = session_root / "fabric", session_root / "eth"
    else:
        fabric = tmp_dirs.mktemp("no-fabric-cache")
        eth_cache = tmp_dirs.mktemp("no-eth-cache")
    monkeypatch.setenv("TTDEV_FABRIC_CACHE", str(fabric))
    monkeypatch.setenv("TTDEV_ETH_CHECK_CACHE", str(eth_cache))


@pytest.fixture(autouse=True)
def isolate_device_state(monkeypatch, isolation_tmp_root, device_marked, device_probe_cache_root):
    """Point the health probe and journal at empty temp dirs for every test.

    Without this the suite reads the host's real /sys/class/tenstorrent, so on a
    Galaxy the tests see 32 live chips while their fixtures declare 2, the chip
    counts disagree, and the gate correctly calls it unhealthy — a pass/fail that
    depends on which machine CI lands on. An empty sysfs also means
    heartbeat_supported() is False, so the probe is simply absent unless a test
    populates the dir itself.
    """
    # Everything that exists only to hide the host's real hardware (spec 09 I8): lifted for a
    # device-marked test, which needs the silicon it declared. The durable-state and
    # destructive-rung seals below are NOT part of this and run either way.
    tmp_dirs = _FlatTmpDirs(isolation_tmp_root)
    if not device_marked:
        _seal_real_hardware(monkeypatch, tmp_dirs)
    _redirect_probe_caches(monkeypatch, tmp_dirs, device_marked, device_probe_cache_root)
    health_tmp = tmp_dirs.mktemp("health")
    monkeypatch.setattr(health, "HEALTH_DIR", health_tmp)
    # Spec 04 I91: a mesh reset's BMC preflight runs `ipmitool mc info`; ipmitool is never spawned
    # by the suite, so every test sees a healthy BMC unless it patches its own answer.
    from tt_device_mcp.health.recovery import ipmi_guard

    monkeypatch.setattr(
        ipmi_guard,
        "_run_mc_info",
        lambda timeout: subprocess.CompletedProcess(
            ["ipmitool", "mc", "info"], 0, "Firmware Revision : 0.05\nAux Firmware Rev Info : 0x23 0x00 0x00 0x00\n", ""
        ),
    )
    # Spec 04 I115: the suite runs the root BMC path (plain ipmitool, the unshare guard) whatever uid
    # runs pytest; the non-root sudo path is covered by its own tests.
    monkeypatch.setattr(ipmi_guard, "is_root", lambda: True)
    # A boot re-latches the privilege probes; the sudoers listing (`sudo -n -l ipmitool`) never
    # reaches the host from the suite. test_privileges drives the real probe against a stub.
    monkeypatch.setattr(privileges, "_ipmi_sudo_allowed", lambda: False)
    monkeypatch.setattr(heartbeat, "_heartbeat_supported", None)
    # raising=False so a base tree without the re-arm latch (a fails-on-base stash) still sets up.
    monkeypatch.setattr(heartbeat, "_heartbeat_absent_journaled", False, raising=False)
    # eth.resolve_python() caches its answer per process; every test starts with it empty, so
    # one test's resolved stub python never answers for the next one's.
    monkeypatch.setattr(eth, "_python_cache", None, raising=False)
    # Prometheus's textfile dir defaults to the REAL /var/lib/prometheus/node-exporter and is read
    # fresh on every write_textfile() call (never cached), so any path through the stats
    # persistence loop that reaches it in a test would mkdir a real host path.
    monkeypatch.setenv("TT_DEVICE_MCP_TEXTFILE_DIR", str(tmp_dirs.mktemp("no-textfile-dir")))
    # The CPLD dump (spec 04 I109) runs the host's real vendor DIAG through sudo ipmitool, which the
    # spawn tripwire cannot see behind bash/sudo: off for every test; test_cpld_dump turns it on
    # against its own fake script and fake ipmitool.
    monkeypatch.setenv("TT_DEVICE_MCP_CPLD_DUMP", "0")
    # The device-op flock defaults to /run/tt-device-broker/device-op.flock, the file the host's own
    # broker holds during its resets. A test that took it there would stall that broker's device op.
    monkeypatch.setenv("TT_DEVICE_MCP_DEVICE_OP_FLOCK", str(tmp_dirs.mktemp("flock") / "device-op.flock"))
    monkeypatch.setenv("TT_DEVICE_MCP_DISPATCH_HOLD", str(tmp_dirs.mktemp("hold") / "dispatch-hold"))
    # A natural job end with an update pending starts the host's real update lap (spec 01 I74): off for every
    # test; test_update_job_end_hold turns it on against a fake lap and its own broker root.
    monkeypatch.setenv("TTDEV_UPDATE_JOB_END_HOLD_SEC", "0")
    monkeypatch.setenv("TT_DEVICE_MCP_JOB_SPOOL_DIR", str(tmp_dirs.mktemp("spool") / "spool"))
    # A job's exit file defaults to the host broker's shared /run/tt-device-broker/jobexit, named by job id alone: tests
    # on other xdist workers that run a job of the same id would write and read one file, and the host's own broker reads
    # that dir too.
    monkeypatch.setenv("TT_DEVICE_MCP_JOB_EXIT_DIR", str(tmp_dirs.mktemp("jobexit")))
    # The gate's history lives in module globals — whether a reset just failed, when the
    # fabric was last proved. A test that leaves those set silently changes what the NEXT
    # test's gate decides to do, which is a debugging session nobody wants.
    # A fresh FSM per test, pointed at this test's own empty dir: srv.fsm is a module singleton
    # that loads and persists a durable record, so without this every test would share the one
    # instance (and the one on-disk file) the module created at import time. Reconciled straight
    # to HEALTHY, matching production's own non-privsep startup path (on_readings, not
    # boot_merge — there is no reboot/re-adoption concern here for boot_merge to reconcile) — a
    # test that wants a degraded device says so itself (srv.fsm.on_fault(...) etc.); nothing here
    # defaults to BOOT, which no caller outside boot_merge may ever observe.
    fresh_fsm = ServerFsm(health_tmp / "fsm.json")
    fresh_fsm.on_readings(HealthState(phase="test", at=datetime.now(), expected=0))
    monkeypatch.setattr(srv, "fsm", fresh_fsm)
    # A poller restart one test deferred must not fire on the next test's close to HEALTHY.
    monkeypatch.setattr(srv, "_pollers_owed", None)
    monkeypatch.setattr(srv, "_pollers_owed_loop", None)
    monkeypatch.setattr(srv, "_pollers_not_installed_logged", False)

    # No board types seen yet: the conservative default, and the machine type reads as unknown.
    # Nothing here can shell out — the cache is only ever filled by a health snapshot — so the
    # reset mode cannot depend on which machine CI lands on. Tests that want a machine type set
    # `_board_types` and `_glx_board_types` themselves. Both now live on the health_monitor
    # singleton, not on the server module itself (see health/monitor.py).
    monkeypatch.setattr(srv.health_monitor, "_board_types", None)
    monkeypatch.setattr(srv.health_monitor, "_glx_cache", None)

    monkeypatch.setattr(srv, "device_fault_reported", "", raising=False)
    # Many tests assign srv.isolated_chips directly; a leaked chip makes a later hold not 77-only.
    monkeypatch.setattr(srv, "isolated_chips", set())
    monkeypatch.setattr(srv, "_offbus_hold_chips", set())
    # Spec 03 I66: the lost/recovering registry is process-wide; each test starts with none, and
    # publishes into its own tmp file, never /run.
    monkeypatch.setenv("TT_DEVICE_MCP_CHIP_STATE_FILE", str(tmp_dirs.mktemp("chipstate") / "chip-state.json"))
    from tt_device_mcp.health import chip_state

    chip_state.reset()
    # Spec 03 I134: no remembered IOMMU mode or rebind time leaks from one test into the next.
    from tt_device_mcp.health import iommu_mode

    monkeypatch.setattr(iommu_mode, "_host_mode", "")
    monkeypatch.setattr(iommu_mode, "_last_failure", "")
    monkeypatch.setattr(iommu_mode, "_rebound_at", float("-inf"))
    # Spec 03 I101: no quiet window or cached link value leaks from one test into the next.
    from tt_device_mcp.health import pcie_quiet

    pcie_quiet.reset()
    # Spec 04 I88: the pending power-cycle marker goes to the test's own tmp dir, never /run.
    from tt_device_mcp.health.recovery.stages import power_cycle as _pc

    monkeypatch.setattr(_pc, "PENDING_MARKER_PATH", str(tmp_dirs.mktemp("pcmarker") / "power-cycle-pending.json"))
    monkeypatch.setattr(_pc, "_marker_context", None)
    # The dead-chip valve's per-chip strikes: a strike left by an earlier test on the same worker
    # marks a chip lost on its first all-ones sample in the next one.
    monkeypatch.setattr(srv.sampler, "dead_chip_strikes", {})
    monkeypatch.setattr(srv, "_last_offbus_state", {})
    monkeypatch.setattr(srv.recovery_mechanism, "last_reset_monotonic", 0.0)
    monkeypatch.setattr(srv.recovery_mechanism, "last_reset_failed", False)
    # Whether the last reset EXITED non-zero. Left set it would steer the NEXT test's gate
    # escalation to the cold rung over a reset that never hard-failed. raising=False so a base tree
    # without the flag (a fails-on-base stash) still sets up cleanly.
    monkeypatch.setattr(srv.recovery_mechanism, "last_reset_exit_nonzero", False, raising=False)
    # The exit code of the last launched reset. Left set, a test whose stub reset never sets it would
    # record a failed reset in the boot's record (spec 04 I58) and skip the next test's reset.
    monkeypatch.setattr(srv.recovery_mechanism, "last_reset_rc", None, raising=False)
    # The reset whose own check read every chip present (spec 04 I31). Left set, it would excuse the
    # next test's regressing reset as a drop after a verified reset.
    monkeypatch.setattr(srv.recovery_mechanism, "verified_present_reset_at", None, raising=False)
    for flag in ("last_reset_driver_wait_failed", "last_reset_tray_repower", "last_reset_rescan_withheld"):
        monkeypatch.setattr(srv.recovery_mechanism, flag, False, raising=False)
    # Spec 04 I124: a bridge reset that failed in one test must not make the next test's healed SBR
    # owe a mesh reset.
    monkeypatch.setattr(srv.recovery_mechanism, "failed_sbr_chips", set(), raising=False)
    # A host reboot/power cycle a test requested (with a stub fire) must not suppress the NEXT
    # test's forced escalation. raising=False so a base tree without the marker still sets up.
    monkeypatch.setattr(srv.recovery_mechanism, "host_action_requested", None, raising=False)
    # A failed-launch page a test sent must not leak into the NEXT test.
    if srv.galaxy_recovery is not None:
        monkeypatch.setattr(srv.galaxy_recovery, "_cycle_launch_paged", None, raising=False)
        monkeypatch.setattr(srv.galaxy_recovery, "_sbr_hold", None, raising=False)
    monkeypatch.setattr(srv, "_host_action_suppressed_logged", None, raising=False)
    monkeypatch.setattr(srv, "last_fabric_check_monotonic", 0.0)
    monkeypatch.setattr(srv, "last_relift_monotonic", 0.0)
    # When the last job's device work ended, the anchor the inter-job cooldown measures from.
    # Left set, a prior test's value would make the next runner test wait (or not) unexpectedly.
    # raising=False so a base tree without the cooldown (a fails-on-base stash) still sets up.
    monkeypatch.setattr(srv, "last_job_end_monotonic", 0.0, raising=False)
    # The eth self-test retry's latches. Left set by a test that ran the self-test, any later test
    # that ticks the idle sampler on a HEALTHY device would start a real retry task. raising=False
    # so a base tree without the retry (a fails-on-base stash) still sets up cleanly.
    monkeypatch.setattr(srv, "eth_rearm_retryable", False, raising=False)
    monkeypatch.setattr(srv, "_last_eth_rearm_monotonic", 0.0, raising=False)
    monkeypatch.setattr(srv, "_eth_rearm_task", None, raising=False)
    monkeypatch.setattr(srv, "eth_rearm_no_reader", False, raising=False)
    monkeypatch.setattr(srv, "eth_check_armed_late", None, raising=False)
    monkeypatch.setattr(srv, "_eth_selftest_runs", 0, raising=False)
    monkeypatch.setattr(srv, "_eth_full_check_retry_owed", False, raising=False)
    monkeypatch.setattr(srv, "_eth_selftest_deferred", False, raising=False)
    # The owed startup fabric pass (spec 03 I39): left set, a later test's 77-only hold that
    # happened to share its `since` would arm a relift it never asked for.
    monkeypatch.setattr(srv, "_startup_fabric_owed_since", None, raising=False)
    monkeypatch.setattr(srv, "_startup_prereq_task", None, raising=False)
    # The startup gate task (spec 03 I75): left pending, a later test's startup hold would never escalate.
    monkeypatch.setattr(srv, "_startup_verify_task", None, raising=False)
    monkeypatch.setattr(srv, "_startup_verify_ready_at", None, raising=False)
    monkeypatch.setattr(srv, "_startup_verify_started_wall", None, raising=False)
    monkeypatch.setattr(srv, "_startup_verify_ready_wall", None, raising=False)
    monkeypatch.setattr(srv, "_startup_verify_deferral_logged", None, raising=False)
    # The 10-min hold bound's bookkeeping (spec 04 I76) is keyed by the episode's start stamp: two tests
    # that open a hold at the same fixed stamp would share one ladder record.
    for name, value in (
        ("_hold_bound_episode", ""),
        ("_hold_bound_ladder_age", None),
        ("_hold_bound_ladder_recovered", False),
        # Why the last host-rung request skipped the ladder: left set, a later test's request at the same
        # (empty) episode would name a prior test's skip instead of its own cause.
        ("_hold_bound_skip", ""),
        ("_hold_bound_early", False),
        ("_hold_bound_granted_age", None),
        ("_hold_bound_cycle_age", None),
        ("_hold_bound_check_failed_age", None),
        ("_hold_bound_unarmed_paged", ""),
        ("_hold_bound_rung_pending", False),
        ("_hold_bound_denied_why", ""),
        ("_hold_bound_tenant_paged", ""),
        ("_hold_bound_tenant_blocker", None),
        ("_hold_bound_waiter_seen", None),
        # The holders the dead-chip valve refused to kill (spec 03 I84), which the bound routes.
        ("_kill_refused_pids", {}),
        ("_kill_refused_job_pid", None),
        ("_kill_refused_since", ""),
        ("_pci_wedged_asked", None),
    ):
        monkeypatch.setattr(srv, name, value, raising=False)
    monkeypatch.setattr(srv, "post_job_gate_pending", False, raising=False)
    # The per-owner burst-cap ledger. Left populated, one test's submissions would count against
    # the next test's cap. Fresh dict so state never bleeds; raising=False so a base tree without
    # the cap (a fails-on-base stash) still sets up cleanly.
    monkeypatch.setattr(srv, "owner_submit_times", {}, raising=False)
    # The idle all-gone debouncer: left at 1 from a prior test, the next sampler test would
    # confirm a sysfs blackout on its FIRST empty sample instead of its second. raising=False so
    # a base tree without the counter (a fails-on-base stash) still sets up cleanly.
    monkeypatch.setattr(srv.sampler, "all_chips_gone_strikes", 0)
    # The short-count debouncer and the dispatch recheck's clock (spec 03 I31/I32), for the same
    # reason. raising=False so a base tree without them (a fails-on-base stash) still sets up.
    monkeypatch.setattr(srv.sampler, "short_count_strikes", 0, raising=False)
    # The hung-chip poller stop's per-episode latch and its previous heartbeats, and the reset scope
    # the sampler saw still running (spec 03 I66), for the same reason.
    monkeypatch.setattr(srv.sampler, "pollers_stopped_for", frozenset(), raising=False)
    monkeypatch.setattr(srv.sampler, "pollers_deferred_for", frozenset(), raising=False)
    monkeypatch.setattr(srv.sampler, "prev_beats", {}, raising=False)
    monkeypatch.setattr(srv.sampler, "stall_strikes", {}, raising=False)
    monkeypatch.setattr(srv.sampler, "hung_held", frozenset(), raising=False)
    monkeypatch.setattr(srv.sampler, "scope_seen", False, raising=False)
    # The valve runs in flight and the chips they read all-ones or removed (spec 03 I94).
    monkeypatch.setattr(srv.sampler, "valve_runs", [], raising=False)
    monkeypatch.setattr(srv.sampler, "last_sample_all_ones", [], raising=False)
    monkeypatch.setattr(srv.sampler, "valve_detaching", set(), raising=False)
    monkeypatch.setattr(srv.sampler, "valve_removed", set(), raising=False)
    # The early off-bus watch (spec 03 I79): a chip's first all-ones read arms it on the real clock,
    # and a window left running would hold the next test's second-sample proof to FAST_CONFIRM_SEC.
    monkeypatch.setattr(srv.sampler, "fast_until", 0.0, raising=False)
    monkeypatch.setattr(srv.sampler, "bad_since", {}, raising=False)
    monkeypatch.setattr(srv.sampler, "_storm_start", None, raising=False)
    monkeypatch.setattr(srv.sampler, "_last_signal", None, raising=False)
    monkeypatch.setattr(srv.sampler, "_storm_capped", False, raising=False)
    monkeypatch.setattr(srv, "_last_dispatch_recheck_at", None, raising=False)
    monkeypatch.setattr(srv.health_monitor, "last_fabric_ok", None)
    # The last fabric verdict on the singleton: an AER kill a test noted would make the next test's 77 hold
    # owe an immediate re-check (spec 04 I119).
    monkeypatch.setattr(srv.health_monitor, "_fabric_verdict", {})
    monkeypatch.setattr(srv.health_monitor, "_fabric_outcome", (0.0, ""))
    # A link drop an eth test measured on the singleton would turn the next test's 77 hold into a fault.
    monkeypatch.setattr(srv.health_monitor, "last_eth_link_drop", "", raising=False)
    # A firmware mismatch a test latched would block every reset of the next (spec 03 I133).
    monkeypatch.setattr(srv.health_monitor, "fabric_version_mismatch", "", raising=False)
    monkeypatch.setattr(srv, "_fabric_ok_retire_monotonic", 0.0)
    monkeypatch.setattr(srv, "_fabric_ok_retire_streak", 0)
    monkeypatch.setattr(recovery_pkg, "POST_RESET_FABRIC_RETRY_SLEEP_SEC", 0.0)  # no real eth-training wait in tests
    # Spec 04 I94: a chip a stubbed bridge reset brings back has a live ARC unless the test says not
    # (tests/test_bridge_reset_arc_dead.py reads real fake-sysfs heartbeats).
    monkeypatch.setattr(recovery_pkg, "arc_live_chips", lambda ids: sorted({str(i) for i in ids}, key=int))
    monkeypatch.setattr(
        recovery_galaxy, "_settle_before_host_rung_sec", lambda: 0
    )  # no real pre-host-rung settle in tests
    # Nor the settle after the mesh reset before the host rung (spec 04 I97): about 45 bound-ladder tests slept it, 10 s
    # each. A test of that deadline sets it, or reads it from its own fake clock.
    monkeypatch.setattr(recovery_galaxy, "MESH_RESET_BEFORE_HOST_RUNG_SETTLE_SEC", 0)

    async def _no_gap_sleep(seconds):
        return None

    # No real wait for the spaced second mesh reset (spec 04 I93); its tests move a fake clock instead.
    monkeypatch.setattr(recovery_galaxy, "_mesh_reset_gap_sleep", _no_gap_sleep)
    monkeypatch.setattr(srv, "device_op_active", "")
    monkeypatch.setattr(srv, "device_op_detail", "")
    monkeypatch.setattr(srv, "device_op_owner", "[broker]", raising=False)
    # A runner test cancelled mid-job never reaches the runner's own cleanup, so the dispatched
    # job's id stays current; a re-adopt test can leave its scope behind the same way. Either one
    # makes the next test's device look busy (_broker_work_in_flight refuses every step).
    monkeypatch.setattr(srv, "current_job_id", None)
    monkeypatch.setattr(srv, "current_process", None)
    monkeypatch.setattr(srv, "readopted_scopes", {})
    # The device-op mutex is created once and binds to the creating test's event loop; a later
    # test on its own loop acquiring the stale lock raises "bound to a different event loop".
    # Fresh per test, so anything running under _device_op (the startup probe included) is safe.
    monkeypatch.setattr(srv, "device_op_lock", None)
    # Same rationale, same fix, for the external-step reservation: a leaked "held" flag or an
    # asyncio.Event bound to a prior test's event loop would either wedge job_runner in the next
    # test (awaiting a free event nothing ever sets) or raise the same cross-loop error.
    # raising=False so a base tree without the reservation (a fails-on-base stash) still sets up.
    monkeypatch.setattr(srv, "external_step_active", "", raising=False)
    monkeypatch.setattr(srv, "external_step_free_event", None, raising=False)
    # The refcounted holder map/token counter backing external_step_active — a leaked holder
    # entry from a prior test (its own reservation never released, e.g. an assertion failure
    # before the gate task ever ran) would otherwise make the NEXT test's device look reserved
    # by a step that finished a full test ago. raising=False so a base tree without them (a
    # fails-on-base stash) still sets up cleanly.
    monkeypatch.setattr(srv, "_external_step_holders", {}, raising=False)
    monkeypatch.setattr(srv, "_external_step_token_seq", 0, raising=False)
    # A test that leaves a gate task running (one exercising the no-longer-cancelling deadline)
    # must not leak it into the next test's set — that set is also what a test inspects to find
    # "the" gate task, so a stale entry from a prior test would make that lookup ambiguous.
    monkeypatch.setattr(srv, "_step_background_tasks", set(), raising=False)
    # The tenant-gate hold latch persists across jobs by design; reset it so one runner
    # test tripping it does not silence the next test's expected held event. raising=False
    # so a tree without the attribute yet (a fails-on-base stash) still sets up cleanly.
    monkeypatch.setattr(srv, "device_hold_logged", False, raising=False)
    # A window given back on a tenant deferral keeps the next forced spawn checking for the tenant
    # first; a leaked flag would make the next test's escalation stand down on its own stub scan.
    monkeypatch.setattr(srv, "device_hold_tenant_deferred", False, raising=False)
    monkeypatch.setattr(srv.galaxy_recovery, "tenant_deferred", False, raising=False)
    monkeypatch.setattr(srv, "device_hold_offbus_prior_bucket", None, raising=False)
    # A carried-over hold one startup test armed must not tag the next test's device_held.
    monkeypatch.setattr(srv, "_carried_hold", None, raising=False)
    # The idle escalation's and the per-tray BMC reset's once-per-episode latches are per-episode
    # state on the fresh srv.fsm just constructed above, so they are already unarmed here — no
    # separate reset needed.
    # The reset-in-flight flag gates the dead-chip sampler; the per-tray reset walk holds it across the
    # walk. A test that leaves it set (e.g. a fails-on-base stash without the finally) would blind the
    # next test's sampler, so reset it. raising=False so a base tree still sets up cleanly.
    monkeypatch.setattr(srv.recovery_mechanism, "reset_in_flight", False, raising=False)
    # The once-per-process dedup for no-verdict skip journaling is another persistent global: a
    # test that trips a fabric/eth-heartbeat skip leaves its key set, which would then suppress the
    # NEXT test's expected skip event. raising=False so a fails-on-base tree still sets up cleanly.
    monkeypatch.setattr(srv.health_monitor, "_skip_events_journaled", set(), raising=False)
    # Same shape for the systemd-notify error dedup: a test that trips a broken $NOTIFY_SOCKET
    # leaves its per-kind key set, which would suppress the NEXT test's expected notify warning.
    monkeypatch.setattr(srv, "_sd_notify_errors_logged", set(), raising=False)

    # The suite must never actually power-cycle the box it runs on. The host rung defaults ON (a ladder nobody armed is
    # a ladder that ends in a permanent hold), so this pins it OFF explicitly — deleting the var would select the armed
    # default and point every gate test at the real thing. The fire below stays a loud tripwire so a test that DOES
    # reach it fails instead of taking CI (or a dev box) down. A test exercising that path re-patches the fire itself.
    monkeypatch.setenv("TT_DEVICE_MCP_AUTO_POWER_CYCLE", "0")

    # The bounded off-bus hold (spec 04 I27) runs a host-supplied power-cycle command: unset here, a
    # loud tripwire if reached anyway, and its per-process episode tracking starts empty per test.
    monkeypatch.delenv("TT_DEVICE_MCP_POWER_CYCLE_CMD", raising=False)

    def _no_offbus_power_cycle_in_tests(*a, **k):
        raise AssertionError("a test reached the real off-bus power cycle; fire_command must be mocked")

    monkeypatch.setattr(offbus_power_cycle, "fire_command", _no_offbus_power_cycle_in_tests)
    # The OS-first power cycle (spec 04 I88) reads the installed shutdown hook: on a box that has it,
    # a test reaching the real fire would queue a reboot. Here it reads as not installed, and every
    # step it would spawn is a loud tripwire; the I88 tests re-patch both.
    monkeypatch.setattr(power_cycle_stage, "installed_shutdown_hook", lambda: "")

    def _no_os_first_step_in_tests(*a, **k):
        raise AssertionError("a test reached a real OS-first power-cycle step; _run_step must be mocked")

    monkeypatch.setattr(power_cycle_stage, "_run_step", _no_os_first_step_in_tests)
    monkeypatch.setattr(offbus_power_cycle, "_pending", {})

    # The tray-down prelude (spec 04 I19) rescans the bus and reads the BMC: never the real sysfs or ipmitool from the
    # suite. Its reads answer "not run in tests", so every gate/ladder test still passes through the prelude unchanged.
    # Its onset latch lives on the module-global GalaxyRecovery, so every test starts with none.
    def _no_rescan_in_tests():
        raise OSError("a test reached the real PCI rescan; _pci_rescan must be mocked")

    def _no_bmc_reads_in_tests(argv, **k):
        return subprocess.CompletedProcess(argv, 0, stdout="not run in tests\n", stderr="")

    monkeypatch.setattr(recovery_galaxy, "_pci_rescan", _no_rescan_in_tests)
    monkeypatch.setattr(bmc_capture, "_RUN", _no_bmc_reads_in_tests)
    if getattr(srv, "galaxy_recovery", None) is not None:
        srv.galaxy_recovery.tray_down_episode_end()

    # The full check's tt-smi snapshot runs tracked, in its own session (spec 03 I86). The suite's
    # snapshot fakes stand in for `subprocess.run`, so here the runner delegates to it; the I86 tests
    # of the tracked runner itself restore the real one (REAL_RUN_SNAPSHOT).
    monkeypatch.setattr(
        HealthMonitor,
        "_run_snapshot",
        lambda self, argv, timeout_sec: subprocess.run(argv, capture_output=True, text=True, timeout=timeout_sec),
        raising=False,
    )

    _install_spawn_tripwire(monkeypatch, allow_device_spawns=device_marked, test_root=isolation_tmp_root.parent)
    if not device_marked:
        # Reader quiesce (spec 04 I112) spawns `systemctl` only for a unit the host has installed. Here none is, so a
        # fabric check or reset starts no process for it; a test opts in by putting its own `systemctl` runner in
        # place (asyncio.create_subprocess_exec), and every configured unit then counts as installed.
        guarded = asyncio.create_subprocess_exec
        monkeypatch.setattr(srv, "_poller_unit_installed", lambda svc: asyncio.create_subprocess_exec is not guarded)


# The real installed-unit lookup the fixture above swaps out (spec 04 I112).
REAL_POLLER_UNIT_INSTALLED = srv._poller_unit_installed
# The tracked snapshot runner the fixture above swaps out (spec 03 I86).
REAL_RUN_SNAPSHOT = getattr(HealthMonitor, "_run_snapshot", None)


# Programs no test may ever hand to the kernel, marker or not: they power-cycle the box, reboot
# it, or write PCI config space directly. A test that composes one asserts on the argv instead
# (spec 09 I3).
_NEVER_SPAWN = ("setpci", "ipmitool", "reboot", "shutdown", "poweroff")
# Spawnable only under the `device` marker (spec 09 I2/I8). tt-smi is both the chip enumerator
# and the ladder's warm rung (`tt-smi -r`) — the one destructive step a device test may perform,
# and the ceiling of what a pytest run may do to the box it runs on. systemd-run is how that
# reset is actually issued: a transient `--scope ... --collect` unit, so a broker restart cannot
# kill the reset partway. Permitting the wrapper is safe because the check below is token-wise
# over the whole argv — a systemd-run wrapping anything in _NEVER_SPAWN is still refused, under
# the marker or not — and `--collect` means the unit is reaped when it exits rather than leaked.
_DEVICE_ONLY_SPAWN = ("tt-smi", "systemd-run")
# systemctl is both a read-only query (scope liveness, which several gate paths genuinely need) and
# a way to stop the host's services. Only the mutating verbs are refused.
_FORBIDDEN_SYSTEMCTL_VERBS = ("stop", "start", "restart", "reload", "enable", "disable", "mask", "kill")
# The units a broker runs its jobs and direct execs in (spec 09 I10). On a broker host the live
# broker's ttdev-job-<id>.scope can share its id with a test's job, so no test may reach them:
# a query reads none live, an action or a systemd-run in that namespace is refused, marker or not.
_BROKER_UNIT_SAMPLES = ("ttdev-job-1.scope", "ttdev-exec-1-1.scope")
_READ_ONLY_SYSTEMCTL_VERBS = ("is-active", "is-failed", "is-enabled", "status", "show", "list-units", "cat")


def _names_broker_unit(parts) -> bool:
    """Whether a systemctl/systemd-run argv names a broker job or exec unit, a glob included."""
    if not any(os.path.basename(p) in ("systemctl", "systemd-run") for p in parts):
        return False
    for tok in parts:
        if tok.startswith("-"):
            if "=" not in tok:
                continue
            tok = tok.split("=", 1)[1]
        if "ttdev-job-" in tok or "ttdev-exec-" in tok:
            return True
        if any(ch in tok for ch in "*?[") and any(fnmatch.fnmatchcase(u, tok) for u in _BROKER_UNIT_SAMPLES):
            return True
    return False


def _argv_parts(argv) -> list:
    if isinstance(argv, (str, bytes)):
        return (argv.decode() if isinstance(argv, bytes) else argv).split()
    return [a.decode() if isinstance(a, bytes) else str(a) for a in argv]


def _is_broker_unit_query(argv) -> bool:
    """A read-only systemctl naming a broker unit: it runs, but never against the host (I10)."""
    parts = _argv_parts(argv)
    return _names_broker_unit(parts) and _spawn_is_forbidden(parts, allow_device_spawns=True) is None


def _only_touches_device_pollers(parts, verb_at: int) -> bool:
    """Whether a mutating systemctl names nothing but the broker's own declared poller units.

    A real reset must land on a quiesced bus, and quiescing IS `systemctl stop` against
    DEVICE_POLLER_SERVICES — so a device test that refuses it can only test a reset in a
    configuration production never runs, which on real silicon is the more dangerous one.
    Read from the broker's own constant rather than a literal here, so the exception cannot
    drift wider than the set the broker actually manages: notably it excludes
    tt-device-broker.service, which a test stopping would pull the host out from under itself.
    """
    units = {tok for tok in parts[verb_at + 1 :] if not tok.startswith("-")}
    return bool(units) and units <= set(srv.DEVICE_POLLER_SERVICES)


def _spawn_is_forbidden(argv, allow_device_spawns: bool = False) -> "str | None":
    """The reason this spawn must not reach the kernel, or None when it is harmless."""
    parts = _argv_parts(argv)
    if not parts:
        return None
    broker_unit = _names_broker_unit(parts)
    for tok in parts:
        prog = os.path.basename(tok)
        if prog in _NEVER_SPAWN:
            return f"{prog} would reboot, power-cycle, or escape this test run"
        if prog == "systemd-run" and broker_unit:
            return "systemd-run would start a unit in the host broker's ttdev-job/ttdev-exec namespace"
        if prog in _DEVICE_ONLY_SPAWN and not allow_device_spawns:
            return f"{prog} touches the device; declare @pytest.mark.device or assert on the argv"
        if prog == "systemctl":
            at = parts.index(tok)
            if broker_unit:
                # Fail closed: on a broker unit only a known query verb runs (answered by the
                # stand-in); every other verb, kill/stop or one not listed here, is refused.
                rest = {os.path.basename(p) for p in parts[at + 1 :]}
                if not rest & set(_READ_ONLY_SYSTEMCTL_VERBS) or rest & set(_FORBIDDEN_SYSTEMCTL_VERBS):
                    return "systemctl would act on the host broker's live job or exec unit"
                return None
            for offset, p in enumerate(parts[at + 1 :]):
                v = os.path.basename(p)
                if v in _FORBIDDEN_SYSTEMCTL_VERBS:
                    if allow_device_spawns and _only_touches_device_pollers(parts, at + 1 + offset):
                        return None
                    return f"systemctl {v} would change host service state"
            return None
    return None


def _systemctl_path(argv, env) -> "str | None":
    """The `systemctl` file this spawn would run (its PATH lookup), or None when it names none or none is found."""
    for tok in _argv_parts(argv):
        if os.path.basename(tok) == "systemctl":
            return tok if os.sep in tok else shutil.which(tok, path=(env or os.environ).get("PATH"))
    return None


def _install_spawn_tripwire(monkeypatch, allow_device_spawns: bool = False, test_root=None):
    """Refuse, loudly, any spawn that would reach real hardware or host services.

    The seam is the process-spawn layer rather than each caller, because the callers are spread across the gate, the
    recovery stages, and the pollers, and a new one must not be able to slip past by being written after this fixture. A
    test that means to exercise such a path stubs the function that composes the argv and asserts on the argv itself.

    `allow_device_spawns` moves _DEVICE_ONLY_SPAWN from refused to permitted for a device-marked test. _NEVER_SPAWN and
    the mutating systemctl verbs are unaffected by it.

    A read-only systemctl naming a broker job or exec unit (spec 09 I10) is not refused but answered here, marker or
    not: it runs a stand-in that prints nothing and exits 3 (systemctl's "inactive"), so every caller reads no such unit
    live and never the host broker's. A test that means a live scope stubs the query (`srv._scope_active`,
    `srv.list_active_job_scopes`) or `subprocess.run` itself. asyncio's subprocess transport spawns through Popen, so it
    is answered the same way.

    Outside the device marker every other `systemctl` the host has is answered by that stand-in too: a unit test reads
    no host service state, and on a host whose PATH wraps `systemctl` (a test harness's shim) a suite of such reads is a
    process storm. A test opts in by running its own: a fake `systemctl` written under `test_root` (pytest's basetemp,
    which holds every `tmp_path`) runs as written, and a test that replaces the runner never reaches this layer."""
    test_root = os.path.realpath(test_root) if test_root is not None else None

    def _stand_in(args, k) -> bool:
        if _is_broker_unit_query(args):
            return True
        path = None if allow_device_spawns else _systemctl_path(args, k.get("env"))
        if path is None:
            return False
        return test_root is None or os.path.commonpath([os.path.realpath(path), test_root]) != test_root

    def _refuse(argv, kind):
        reason = _spawn_is_forbidden(argv, allow_device_spawns)
        if reason:
            shown = argv if isinstance(argv, str) else " ".join(str(a) for a in argv)
            raise AssertionError(
                f"a test spawned a forbidden command via {kind}: {shown[:200]}\n"
                f"  {reason}. Stub the function that builds this argv and assert on the argv."
            )

    real_popen_init = subprocess.Popen.__init__

    def guarded_popen_init(self, args, *a, **k):
        _refuse(args, "subprocess.Popen")
        if _stand_in(args, k):
            k.pop("executable", None)
            a = a[:1] + (None,) + a[2:] if len(a) >= 2 else a
            args = "exit 3" if k.get("shell") else ["/bin/sh", "-c", "exit 3"]
        return real_popen_init(self, args, *a, **k)

    real_exec = asyncio.create_subprocess_exec

    async def guarded_exec(program, *args, **k):
        _refuse([program, *args], "asyncio.create_subprocess_exec")
        return await real_exec(program, *args, **k)

    monkeypatch.setattr(subprocess.Popen, "__init__", guarded_popen_init)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", guarded_exec)


def _reset_server_state():
    """Drop the broker's process-wide job and hold state (see init_async_primitives)."""
    _reset_for_testing()
    srv.job_runner_task = None
    srv.stats_task = None
    srv.runner_job_id = None
    jobs.clear()


@pytest.fixture(autouse=True)
def init_async_primitives():
    """Give every test fresh broker job and hold state, and fresh async primitives.

    The queue, lock, runner and stats tasks, the jobs dict and the hold/action rows, hold-episode latches, the
    hold-escalation buckets, latches and kind, the spec 04 I76 hold-bound latches, the shared recovery mechanism's
    class-A ladder anchor and kill-reset debt are module globals. Left over, they steer the next test: a queue bound to
    the previous test's closed loop fails the next lifespan's job runner (which then marks the device dirty and holds
    it), a hold row one test opened shows up in another's recent-jobs list, and a bound host-rung latch one test set
    skips the next test's ladder. Everything _reset_for_testing names is reset around every test (spec 09 I7); a new
    global of this kind goes there too. Tasks a test started die with its own loop."""
    _reset_server_state()
    _ensure_async_primitives()
    yield
    _reset_server_state()


@pytest.fixture
def clear_job_state(init_async_primitives):
    """Drain the job queue before and after a runner test (the autouse reset does the rest)."""
    # Reset global queue and lock to None so they get recreated in current event loop
    _reset_for_testing()

    # Re-initialize async primitives in current event loop
    _ensure_async_primitives()
    queue = get_job_queue()

    # Clear before test
    jobs.clear()
    while not queue.empty():
        try:
            queue.get_nowait()
        except asyncio.QueueEmpty:
            break

    yield

    # Clear after test
    jobs.clear()
    while not queue.empty():
        try:
            queue.get_nowait()
        except asyncio.QueueEmpty:
            break


@pytest.fixture
def health_deps():
    """A RecoveryDeps wired to tt_device_mcp.server's OWN module globals/functions via lambdas — the same late-bound
    pattern server.py uses for its own module-level ``recovery_mechanism`` and ``_recovery_deps`` — so a test that
    monkeypatches e.g. ``srv.health_monitor._board_types`` or ``srv._auto_power_cycle_enabled`` still takes effect
    through a Recovery (or HealthMonitor) built from this fixture."""
    return RecoveryDeps(
        current_boot_id=lambda: srv._current_boot_id(),
        boot_btime_id=lambda: srv._boot_btime_id(),
        scoped_reset_backend=lambda: srv._scoped_reset_backend(),
        set_device_pollers=lambda active, log: srv._set_device_pollers(active, log),
        set_device_op_detail=lambda detail: srv._set_device_op_detail(detail),
        begin_action_row=lambda *a, **k: srv._begin_action_row(*a, **k),
        write_action_log=lambda *a, **k: srv.write_action_log(*a, **k),
        device_hold_episode_since=lambda: srv.device_hold_episode_since,
        auto_power_cycle_enabled=lambda: srv._auto_power_cycle_enabled(),
        board_types_provider=lambda: srv.health_monitor._board_types,
        glx_board_types_provider=lambda: srv.health_monitor._glx_board_types(),
        chip_buses_provider=lambda: srv.health_monitor._chip_buses,
        journal_skip_once=lambda kind, reason, **f: srv.health_monitor._journal_skip_once(kind, reason, **f),
        terminate_process_group=lambda pid: srv._terminate_check_reader(pid),
        logger=lambda: srv.logger,
        present_chip_indices=lambda: srv._present_chip_indices(),
        enumerate_device_holders=lambda: srv.enumerate_device_holders(),
        job_running=lambda: any(j.status == srv.JobStatus.RUNNING for j in srv.jobs.values()),
        isolated_chips=lambda: srv.isolated_chips,
        device_pci_map=lambda: srv.device_pci_map,
        device_hold_episode_reason=lambda: srv.device_hold_episode_reason,
        device_hold_episode_escalated=lambda: srv.fsm.latch("escalated"),
        hold_escalation_latched=lambda: srv._hold_escalation_latched(),
        set_device_hold_episode_escalated=srv._set_hold_escalated,
        clear_device_reported_fault=lambda why: srv._clear_device_reported_fault(why),
        clear_device_dirty=lambda **kw: srv._clear_device_dirty(**kw),
        note_fabric_77_reset_passes=lambda n: srv._note_fabric_77_reset_passes(n),
        device_degraded=lambda: srv._recovery_degraded(),
        auto_power_cycle_host=lambda log, reason: srv._auto_power_cycle_host(log, reason),
        emit_all_off_bus_power_cycle_required=lambda log, off_bus, expected, context: (
            srv._emit_all_off_bus_power_cycle_required(log, off_bus, expected, context=context)
        ),
        host_escalation_kwargs=lambda: srv._host_escalation_kwargs(),
        read_heartbeats=lambda: srv.read_heartbeats(),
        heartbeat_supported=lambda: srv.heartbeat_supported(),
        heartbeat_verdict=lambda expected: srv.heartbeat_verdict(expected),
        gone_chip_confirm_settle_sec=lambda: srv.GONE_CHIP_CONFIRM_SETTLE_SEC,
    )


def fsm_dirty(
    owner, detail: str, *, why: str = "job_killed", job: dict | None = None, dirty: bool | None = None
) -> None:
    """Put ``owner.fsm`` (``srv`` or a test's own server module reference) into a RECOVERING
    episode the way ``_mark_device_dirty`` (a job/probe finding, owing the next gate a reset) or
    ``_hold_device_unverified``/``_hold_device_fabric_unverified`` (the gate's own affirmative
    hold, NOT owing a reset) do in production — the test-side replacement for the old
    ``monkeypatch.setattr(srv, "device_dirty", True)`` + ``device_dirty_reason``/
    ``device_unverified_why`` pair.

    ``dirty`` defaults to inferred from ``why``: the hold-flavored values (self-heal, the fabric
    relift, and the generic-escalate class) are placed by the gate's own hold functions and so
    default to ``False``; every other value is a plain dirty mark and defaults to ``True``. Pass it
    explicitly to override."""
    if dirty is None:
        hold_whys = owner.SELFHEAL_WHYS | {owner.FABRIC_RELIFT_WHY} | owner.GENERIC_ESCALATE_WHYS
        dirty = why not in hold_whys
    owner.fsm.on_fault(why, detail=detail, job=job or {}, dirty=dirty)


def fsm_healthy(owner) -> None:
    """Fold a verified-healthy reading into ``owner.fsm`` — the test-side replacement for
    ``monkeypatch.setattr(srv, "device_dirty", False)`` / ``_clear_device_dirty(verified=True)``."""
    owner.fsm.on_readings(HealthState(phase="test", at=datetime.now(), expected=0))


# The PCI bus ids a 32-chip Blackhole Galaxy reports: four groups of eight, one group per UBB
# tray, the low nibble counting the chips within the group. Tray IDENTITY is derived from these
# (spec 04 I16) and is NOT the chip index divided by eight — bus group 0x80 is tray 4 and 0xc0 is
# tray 3, so the two orderings disagree for half the mesh.
GALAXY_BUS_IDS = [f"0000:{group + n:02x}:00.0" for group in (0x00, 0x40, 0x80, 0xC0) for n in range(1, 9)]


@pytest.fixture
def galaxy_trays(monkeypatch):
    """Put the monitor in the state one healthy Blackhole Galaxy snapshot leaves it in, and hand
    back the resulting tray map.

    Every tray-rung test needs this: the map is read from caches the gate fills on its way past,
    and a broker that has never seen a healthy snapshot declines the rung outright rather than
    derive a tray from the chip index."""
    monkeypatch.setattr(srv.health_monitor, "_bus_ids", list(GALAXY_BUS_IDS), raising=False)
    # The tray map keys on {chip id: bus} (I16). This fixture's host numbers its chips in PCI order;
    # tests/test_ubb_tray_map.py pins the real Blackhole kernel order, where 0xCX comes before 0x8X.
    monkeypatch.setattr(srv.health_monitor, "_chip_buses", dict(enumerate(GALAXY_BUS_IDS)), raising=False)
    monkeypatch.setattr(srv.health_monitor, "_board_types", ["tt-galaxy-bh"] * len(GALAXY_BUS_IDS))
    stub_device_pollers(monkeypatch)
    return srv.galaxy_recovery._tray_map_now()


def stub_device_pollers(monkeypatch, stopped=()) -> list:
    """Replace the poller stop/start (a real `systemctl stop`, which the spawn tripwire refuses) with a recorder: the
    per-tray walk quiesces the pollers across its re-powers."""
    calls: list = []

    async def pollers(active, log):
        calls.append(active)
        return list(stopped)

    monkeypatch.setattr(srv, "_set_device_pollers", pollers)
    return calls


def step_sampler_clock(monkeypatch) -> None:
    """Put the sampler on a clock that also moves FAST_CONFIRM_SEC before each check_for_dead_chips."""
    from tt_device_mcp import telemetry

    skew = [1000.0]
    monkeypatch.setattr(srv.sampler, "_clock", lambda: time.monotonic() + skew[0])
    check = srv.sampler.check_for_dead_chips

    async def stepped(*a, **k):
        skew[0] += telemetry.FAST_CONFIRM_SEC
        return await check(*a, **k)

    monkeypatch.setattr(srv.sampler, "check_for_dead_chips", stepped)


def patch_health_event(monkeypatch, fn) -> None:
    """Patch ``health_event`` everywhere the recovery ladder can call it.

    ``server.py``, ``health.recovery`` (the platform-invariant verify/reset loop), and ``health.recovery.galaxy`` (the
    escalation ladder) each hold their OWN ``from health.evidence import health_event`` binding — an import copies the
    reference, so patching one module's copy never touches another's. A test that wants to see (or silence) an event any
    of these bodies emits has to patch all three, and ``pcie_guard`` (the tray re-power envelope and the tray rung's
    disable, which the walk reaches), and ``base`` (the re-enumeration rungs)."""
    monkeypatch.setattr(srv, "health_event", fn)
    monkeypatch.setattr(srv, "health_event_detached", fn)
    monkeypatch.setattr(srv, "health_event_flushed", lambda kind, timeout, **f: fn(kind, **f) or True)
    monkeypatch.setattr(recovery_pkg, "health_event", fn)
    monkeypatch.setattr(recovery_galaxy, "health_event", fn)
    monkeypatch.setattr(pcie_guard, "health_event", fn)
    monkeypatch.setattr(recovery_base, "health_event", fn)
    monkeypatch.setattr(post_reset, "health_event", fn)


def patch_recovery(monkeypatch, name: str, fn) -> None:
    """Patch a platform-invariant Recovery method (``_verify_device``, ``_reset_and_verify_device``,
    ``_recover_isolated_chips``, ``_verify_device_after_reset``) on BOTH persistent instances
    (``srv.galaxy_recovery`` and ``srv.per_target_recovery``).

    A test cannot know in advance which of the two ``select_recovery`` hands the gate/idle-relift
    for its own env/board-type setup, and these fakes are plain callables with no ``self`` — which
    only run unbound (matching the fake's signature) when the attribute lives on the INSTANCE, not
    the class. Patching both instances the same way is what makes the fake take effect regardless of
    which platform this test's setup resolves to, without changing every fake's signature to accept
    (and ignore) ``self``."""
    monkeypatch.setattr(srv.galaxy_recovery, name, fn)
    monkeypatch.setattr(srv.per_target_recovery, name, fn)


@pytest.fixture
def armed_power_cycle(monkeypatch):
    """The host rung (the BMC power cycle, spec 04 I71) armed with a recording stub fire: the list it
    returns gets one entry per power cycle the broker fires. Nothing real is spawned."""
    from tt_device_mcp import privileges

    fired = []
    monkeypatch.setenv("TT_DEVICE_MCP_AUTO_POWER_CYCLE", "1")
    monkeypatch.setattr(privileges, "can_ipmi", lambda: True)
    monkeypatch.setattr(srv, "_fire_power_cycle", lambda *_: fired.append("power-cycle"))
    return fired


async def settle_isolations(sampler) -> None:
    """Wait for every detached holder release wait to finish."""
    while sampler.isolations:
        await asyncio.gather(*list(sampler.isolations), return_exceptions=True)


@pytest.fixture
def broker_owned_holders(monkeypatch):
    """Count every non-infrastructure holder as the broker's own (spec 05 I15), for tests of the signal mechanics."""
    from tt_device_mcp import device_holders
    from tt_device_mcp import server as srv

    def owned(h, own_pid=None):
        return not h.infra

    monkeypatch.setattr(device_holders, "broker_owned", owned)
    monkeypatch.setattr(srv, "broker_owned", owned)
