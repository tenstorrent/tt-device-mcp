# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Enumerate processes holding /dev/tenstorrent/* and gate device resets.

A reset is a board-level reset of *all* chips: resetting while another tenant
holds the device loses their run mid-op and can wedge the mesh. The reset gate
therefore refuses unless every current device holder belongs to the caller's
uid (resetting your own wedged holders is fine).

Holder enumeration is a best-effort open-fd scan via /proc. Full cross-user
visibility requires CAP_DAC_READ_SEARCH/root; without it we can only see our
own processes' fds. We degrade gracefully and report whether the scan was
complete so the gate can decide how much to trust it.
"""

import asyncio
import logging
import os
import pwd
import re
import signal
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable

from tt_device_mcp.peercred import username_for_uid

logger = logging.getLogger("tt-device-mcp")

DEVICE_DIR = "/dev/tenstorrent"
# tt-kmd's own per-device record of who holds it open. Preferred over the fd walk because it is
# world-readable and complete by construction; see _driver_holder_pids.
DRIVER_PROC_DIR = "/proc/driver/tenstorrent"

# uids below this are system/service accounts (root, and daemons like
# tt_telemetry_server which permanently hold the device). They are infrastructure,
# not competing tenants, and survive a board reset — so the reset gate ignores them.
# Only real logged-in users (uid >= this) count as foreign holders to protect.
MIN_TENANT_UID = 1000

# The uid floor alone misses tenant work run under a service account. Work the broker itself launched runs (under
# privsep) in one of these transient scopes: a queued job in ttdev-job-<id>.scope, a direct exec in
# ttdev-exec-<pid>-<n>.scope. A process cannot leave its scope, so one still holding the device after its job was marked
# killed or finished is that job's straggler, and a reset under it is a reset under the job, whatever its uid.
BROKER_SCOPE_PREFIXES = ("ttdev-job-", "ttdev-exec-")
# In every job's environment with a value unique to that run (``note_job_tag``); children inherit it, and a
# container the job starts carries it when the job passes it in (``docker run -e TT_DEVICE_MCP_JOB_TAG``).
JOB_TAG_ENV = "TT_DEVICE_MCP_JOB_TAG"
# The tags of the job now running or being swept (``note_job_tag``); a finished job's are dropped.
_job_tags: set[str] = set()
# How long one read of a holder's /proc/<pid>/environ may take: the read waits on the process's mmap lock, which one
# stuck in the kernel can hold, so it runs on its own thread and an unanswered read counts as no tag.
JOB_TAG_READ_SEC = 0.5
# A device container (docker, containerd, podman) runs in its own cgroup, outside any broker scope, often as root, and
# outlives the job that started it. Its cgroup alone says it is tenant work, not infrastructure.
CONTAINER_SCOPE_PREFIXES = ("docker-", "cri-containerd-", "libpod-")
# The cgroupfs driver's form: /docker/<id>.
CONTAINER_CGROUP_PARENTS = ("docker",)
# Where a holder's cgroup is read from. A module attribute so tests point it at a staged tree.
SCOPE_PROC_DIR = "/proc"
# Comma-separated uids or user names that count as tenants even below MIN_TENANT_UID: a service
# account that runs device work outside the broker too.
TENANT_UIDS_ENV = "TT_DEVICE_MCP_TENANT_UIDS"
# Executables that are infrastructure even inside a container cgroup: a telemetry server run as a cluster DaemonSet holds
# the device for as long as the node is up, in a container scope the broker did not start. Under a uid below
# MIN_TENANT_UID it is no tenant, holds no gate, reset or job, and no stop, kill or reclaim path ever signals it, nor any
# other process of its pod. Names in INFRA_HOLDERS_ENV add to these; none removes one.
INFRA_HOLDER_EXES = frozenset({"tt_telemetry_server"})
INFRA_HOLDERS_ENV = "TT_DEVICE_MCP_INFRA_HOLDERS"
# /proc/<pid>/comm is cut to 15 characters, so the fallback compares names cut the same way.
_COMM_LEN = 15


@dataclass(frozen=True)
class DeviceHolder:
    """A process holding an open fd to a Tenstorrent device node."""

    pid: int
    uid: int
    # Sits in a broker job or exec scope (BROKER_SCOPE_PREFIXES), or carries a running job's tag
    # (``carries_job_tag``: a container a job started). Read once, at scan time; not part of the holder's identity, so
    # holders from two scans still compare by (pid, uid).
    scoped: bool = field(default=False, compare=False)
    # Sits in a container's cgroup (CONTAINER_SCOPE_PREFIXES); read like ``scoped``.
    contained: bool = field(default=False, compare=False)
    # An infrastructure holder (``make_holder``): never signalled by any kill, stop or reclaim path.
    infra: bool = field(default=False, compare=False)

    @property
    def username(self) -> str:
        return username_for_uid(self.uid)


def in_broker_scope(pid: int, prefixes: tuple = BROKER_SCOPE_PREFIXES) -> bool:
    """True when ``pid`` sits in a broker job or exec scope (or, with ``prefixes``, another broker
    scope such as a reset's). Unreadable reads as False: the uid rule still applies, and
    /proc/<pid>/cgroup is world-readable, so only an exited pid gets here."""
    return any(part.endswith(".scope") and part.startswith(prefixes) for part in _cgroup_parts(pid))


def note_job_tag(tag: str) -> None:
    """Record the tag of a job the broker starts, so a holder that carries it is that job's own (``carries_job_tag``)."""
    _job_tags.add(tag)


def drop_job_tag(tag: str) -> None:
    """Forget a job's tag once its sweep and gate are done."""
    _job_tags.discard(tag)


def carries_job_tag(pid: int) -> bool:
    """Spec 05 I15: True when ``pid``'s environment holds JOB_TAG_ENV set to the tag of a job this broker is running or
    sweeping. This is what ties a container a job started (whose parent is the container runtime, outside the job's
    scope) to that job: the tag is random per run and reaches the job through its environment only, so only a process
    given it by the job carries it. Unreadable (gone, not readable to the broker, or no answer within
    JOB_TAG_READ_SEC) reads as False: the holder stays foreign."""
    if not _job_tags:
        return False
    from tt_device_mcp import job_reap  # job_reap imports this module

    raw = job_reap._bounded_read(pid, "environ", JOB_TAG_READ_SEC)
    prefix = f"{JOB_TAG_ENV}="
    return bool(raw) and any(v.startswith(prefix) and v[len(prefix) :] in _job_tags for v in raw.split("\0"))


def in_container(pid: int) -> bool:
    """True when ``pid`` sits in a container's cgroup. Unreadable reads as False, as in ``in_broker_scope``."""
    return any(
        p in CONTAINER_CGROUP_PARENTS or (p.endswith(".scope") and p.startswith(CONTAINER_SCOPE_PREFIXES))
        for p in _cgroup_parts(pid)
    )


def _infra_names() -> set:
    names = set(INFRA_HOLDER_EXES)
    names.update(n for n in (part.strip() for part in os.environ.get(INFRA_HOLDERS_ENV, "").split(",")) if n)
    return names


def _exe_basename(pid: int) -> str | None:
    """The basename of ``pid``'s exe link without the kernel's `` (deleted)`` suffix; None when unreadable (another uid's
    process without privilege)."""
    try:
        return os.path.basename(os.readlink(f"{SCOPE_PROC_DIR}/{pid}/exe")).removesuffix(" (deleted)")
    except OSError:
        return None


def _comm(pid: int) -> str | None:
    try:
        with open(f"{SCOPE_PROC_DIR}/{pid}/comm") as f:
            return f.read().strip()
    except OSError:
        return None


def holder_exe(pid: int) -> str:
    """The executable name of ``pid`` for a record: its exe basename, else its comm, else ``?``."""
    return _exe_basename(pid) or _comm(pid) or "?"


def _runs_infra_exe(pid: int, names: set) -> bool:
    """The basename of ``pid``'s exe link is in ``names``; only when that is unreadable, its comm, which the kernel cuts
    to 15 characters."""
    base = _exe_basename(pid)
    if base is not None:
        return base in names
    comm = _comm(pid)
    return comm is not None and comm in {n[:_COMM_LEN] for n in names}


# The kubelet's pod cgroup segment: kubepods[-<qos>]-pod<uid>.slice under systemd (the uid's dashes are underscores),
# pod<uid> under cgroupfs; a custom kubelet cgroup root only prefixes the first. Any other "-pod" slice is no pod.
_POD_UNIT_RE = re.compile(r"(?:[a-z0-9_]+-)*kubepods(-[a-z]+)?-pod[0-9a-f][0-9a-f_-]*\.slice|pod[0-9a-f][0-9a-f_-]+")


def _pod_unit(pid: int) -> str | None:
    """The kubelet pod cgroup segment ``pid`` sits in."""
    for part in _cgroup_parts(pid):
        if _POD_UNIT_RE.fullmatch(part):
            return part
    return None


class InfraScan:
    """What one holder scan needs to tell infrastructure: the configured names and, built by one /proc walk on first
    use, which pods run an infrastructure executable (``{pod unit: bool}``). A pod holder's pod is infrastructure as a
    whole, so a helper of the telemetry server that also opens the device is never signalled either. Dropped with the
    scan: a pod's processes change from one scan to the next."""

    def __init__(self) -> None:
        self.names = _infra_names()
        self._pods: dict[str, bool] | None = None

    def _walk(self) -> dict[str, bool]:
        pods: dict[str, bool] = {}
        try:
            pids = [int(n) for n in os.listdir(SCOPE_PROC_DIR) if n.isdigit()]
        except OSError:
            return pods
        for pid in pids:
            pod = _pod_unit(pid)
            if pod is not None and not pods.get(pod):
                pods[pod] = _runs_infra_exe(pid, self.names)
        return pods

    def shares_infra_pod(self, pid: int) -> bool:
        pod = _pod_unit(pid)
        if pod is None:
            return False
        if self._pods is None:
            self._pods = self._walk()
        return self._pods.get(pod, False)


def is_infra_holder(pid: int, scan: InfraScan | None = None) -> bool:
    """True when ``pid`` runs one of INFRA_HOLDER_EXES or a name in INFRA_HOLDERS_ENV, or shares a pod with a process that
    does. The name alone decides nothing: ``make_holder`` also reads the uid and the scope."""
    scan = scan or InfraScan()
    return _runs_infra_exe(pid, scan.names) or scan.shares_infra_pod(pid)


def broker_owned(h: DeviceHolder, own_pid: int | None = None) -> bool:
    """Spec 05 I15: whether the broker may signal holder ``h`` at all. Only its own processes: one in a broker job or
    exec scope or carrying a job's tag (``scoped``), its own device work (:func:`note_broker_internal`), or a descendant of the broker
    (``own_pid``, default this process; a job without privsep runs as its child). Every other holder, a container or
    cluster pod, another user's process or a root tool, is named and left alone by every kill, stop, reclaim and
    pre-reset path, whatever its uid; infrastructure never is either."""
    own_pid = os.getpid() if own_pid is None else own_pid
    return not h.infra and (h.scoped or is_broker_internal(h.pid) or descends_from(h.pid, own_pid))


def step_owned(h: DeviceHolder, own_pid: int | None = None) -> bool:
    """Spec 05 I15: what the root-authenticated post-step reclaim may signal: the broker's own, or a non-container
    holder, which on a step host is the ended allocation's straggler its root caller declared over. Never a container
    or cluster pod, never infrastructure."""
    return broker_owned(h, own_pid) or not (h.infra or h.contained)


def make_holder(pid: int, uid: int, infra_scan: InfraScan | None = None) -> DeviceHolder:
    """The one place a holder is classified: every scan and every direct holder row comes through here. It is
    infrastructure (``infra``) when it is an infrastructure process (``is_infra_holder``) under a uid below
    MIN_TENANT_UID that TENANT_UIDS_ENV does not name, outside a broker job or exec scope: it is then no tenant, container
    or not, and no kill, stop or reclaim path signals it (they all read ``infra``, none re-derives it). A scan passes
    one ``infra_scan`` for all its holders, so the pod match walks /proc once."""
    scoped = in_broker_scope(pid) or carries_job_tag(pid)
    infra = (
        not scoped and uid < MIN_TENANT_UID and uid not in configured_tenant_uids() and is_infra_holder(pid, infra_scan)
    )
    return DeviceHolder(pid=pid, uid=uid, scoped=scoped, contained=not infra and in_container(pid), infra=infra)


def _cgroup_parts(pid: int) -> list[str]:
    """The path segments of every hierarchy in /proc/<pid>/cgroup; empty when unreadable."""
    try:
        with open(f"{SCOPE_PROC_DIR}/{pid}/cgroup") as f:
            raw = f.read()
    except OSError:
        return []
    return [part for line in raw.splitlines() for part in line.rsplit(":", 1)[-1].split("/")]


# Fully resolved TENANT_UIDS_ENV values, keyed by the raw string. A value with a name that did not
# resolve is never stored, so the lookup is retried on the next scan.
_tenant_uid_cache: dict[str, frozenset] = {}
_tenant_uid_warned: set[str] = set()


def _warn_tenant_uids_once(message: str) -> None:
    if message not in _tenant_uid_warned:
        _tenant_uid_warned.add(message)
        logger.warning("%s: %s", TENANT_UIDS_ENV, message)


def _parse_tenant_uids(raw: str) -> frozenset:
    """Resolve TENANT_UIDS_ENV, cached per distinct value: a name lookup can go to a directory service, and the gate
    runs on every scan. Only a value whose names all resolved is cached: a lookup that failed (an unknown name, or the
    directory service down at the first scan) is retried on the next scan rather than leaving a configured tenant
    unprotected until a restart. Root is ignored: its daemons hold the device permanently, so as a tenant it would block
    every gate, reset and reclaim for good."""
    cached = _tenant_uid_cache.get(raw)
    if cached is not None:
        return cached
    uids = set()
    resolved = True
    for item in (part.strip() for part in raw.split(",")):
        if not item:
            continue
        if item.isdigit():
            uid = int(item)
        else:
            try:
                uid = pwd.getpwnam(item).pw_uid
            except (KeyError, OSError):
                resolved = False
                _warn_tenant_uids_once(f"user {item!r} not found; retried on the next scan")
                continue
        if uid == 0:
            _warn_tenant_uids_once(f"{item!r} is root, which is never a tenant; ignored")
            continue
        uids.add(uid)
    result = frozenset(uids)
    if resolved:
        _tenant_uid_cache[raw] = result
    return result


def configured_tenant_uids() -> frozenset:
    """The extra tenant uids named by TENANT_UIDS_ENV (empty when unset)."""
    return _parse_tenant_uids(os.environ.get(TENANT_UIDS_ENV, ""))


def is_tenant(holder: DeviceHolder) -> bool:
    """Whether a holder is a tenant the gates must not act under: a real user (uid at or above
    MIN_TENANT_UID), a process in a broker job or exec scope or in a container, or a uid named in
    TENANT_UIDS_ENV. Everything else below the floor is infrastructure (root, telemetry daemons)."""
    return holder.uid >= MIN_TENANT_UID or holder.scoped or holder.contained or holder.uid in configured_tenant_uids()


@dataclass
class HolderScan:
    """Result of a device-holder enumeration."""

    holders: list[DeviceHolder] = field(default_factory=list)
    # True if every holder that exists was enumerated and attributed. When False,
    # foreign-uid holders may exist that we simply could not see, and every unforced
    # caller must treat that as a tenant (spec 04 I6/I7).
    complete: bool = True
    # Which route answered: "driver" for tt-kmd's own record, "proc" for the fd walk. Recorded
    # because the two fail differently, and "the gate refused" is otherwise indistinguishable
    # between a device that is genuinely busy and a scan that had no privilege to look.
    source: str = "proc"
    # Why ``complete`` is False, one short entry per blind spot (a pid the driver names that we
    # could not attribute, a count of unreadable fd tables). The gates that defer on an
    # incomplete scan quote these, so a deferral says what it could not see.
    gaps: list[str] = field(default_factory=list)
    # The pid each gap is about, or None for a gap no single pid explains; parallel to ``gaps``.
    gap_pids: list = field(default_factory=list)

    def mark_incomplete(self, why: str, pid: int | None = None) -> None:
        self.complete = False
        self.gaps.append(why)
        self.gap_pids.append(pid)

    def foreign_holders(self, caller_uid: int | None) -> list[DeviceHolder]:
        """Other real tenants holding the device — excludes the caller and system
        accounts (root/daemons like tt_telemetry_server, which aren't tenants).

        ``caller_uid=None`` is a caller with no peer identity (an HTTP reset): no
        holder can be claimed as its own, so every real tenant counts as foreign.
        """
        return [h for h in self.holders if h.uid != caller_uid and is_tenant(h)]


def _proc_uid(pid: int) -> int | None:
    """Read the real uid that owns a /proc/<pid> directory."""
    try:
        return os.stat(f"/proc/{pid}").st_uid
    except OSError:
        return None


def _process_holds_device(pid: int) -> bool:
    """Return True if /proc/<pid> has an open fd to a Tenstorrent device node.

    Raises PermissionError when the fd directory cannot be read (other uid,
    no CAP_DAC_READ_SEARCH) so the caller can mark the scan incomplete.
    """
    return _fd_dir_holds_device(f"/proc/{pid}/fd")


def _fd_dir_holds_device(fd_dir: str) -> bool:
    """``_process_holds_device`` for one fd directory (a process's, or one thread's under ``task/``)."""
    for entry in os.listdir(fd_dir):  # may raise PermissionError / FileNotFoundError
        try:
            target = os.readlink(f"{fd_dir}/{entry}")
        except OSError:
            continue
        # A stale fd to a since-recreated node reads as "/dev/tenstorrent/N (deleted)".
        # It no longer touches live hardware, so it must not count as holding the device
        # (else a hung process keeps the reset gate shut forever after a node recreate).
        if target.endswith(" (deleted)"):
            continue
        if target.startswith(DEVICE_DIR + "/") or target == DEVICE_DIR:
            return True
    return False


def _iter_pids() -> list[int]:
    """List numeric pids under /proc."""
    return [int(name) for name in os.listdir("/proc") if name.isdigit()]


def _driver_holder_map() -> "tuple[dict[int, set[int]], bool] | None":
    """The driver's own per-chip record: ``({chip index: pids holding it}, complete)``, or None when it publishes none.

    ``/proc/driver/tenstorrent/<n>/pids`` is the driver's own answer to the question the fd walk
    below can only infer: one pid per line, no header, empty while the device is free. It is
    world-readable, which is the whole point — the walk needs CAP_DAC_READ_SEARCH to read another
    uid's fd table, so an unprivileged scan is blind to exactly the tenants the reset gate exists
    to protect, and fails closed for lack of privilege rather than for anything about the device.

    ``complete`` is False when some device's file could not be read at all: the driver knows of
    holders we could not enumerate, which is a real blind spot. None (rather than an empty
    result) when the directory or its per-device files are absent, so a host whose driver
    predates this interface falls back to the walk instead of reading "no holders".
    """
    try:
        indices = [name for name in os.listdir(DRIVER_PROC_DIR) if name.isdigit()]
    except OSError:
        return None
    if not indices:
        return None

    by_chip: dict[int, set[int]] = {}
    complete = True
    published = False
    for index in indices:
        try:
            with open(f"{DRIVER_PROC_DIR}/{index}/pids") as fh:
                raw = fh.read()
        except OSError:
            complete = False
            continue
        published = True
        by_chip[int(index)] = {int(line) for line in raw.split() if line.isdigit()}

    if not published:
        # Every per-device file was unreadable, so nothing distinguishes "the driver does not
        # publish this" from "we could not read it". Decline rather than report a blind scan the
        # gate would then fail closed on: the walk can still answer, and its blind spots are the
        # ones the gate's rules were written against.
        return None
    return by_chip, complete


def chip_held(index: str) -> str:
    """Why a process holds chip ``index``, or may, by the driver's own record of that one chip, or "" when none does."""
    try:
        pids = Path(DRIVER_PROC_DIR, index, "pids").read_text().split()
    except OSError as e:
        return f"its holders cannot be read ({e})"
    return f"pid(s) {', '.join(sorted(set(pids)))} hold it" if pids else ""


def _driver_holder_pids() -> "tuple[set[int], bool] | None":
    """The pids tt-kmd itself reports holding a device, or None when it publishes no such record.

    Returns ``(pids, complete)`` from ``_driver_holder_map``. A process holding two devices is listed under both, so
    the pids are unioned."""
    held = _driver_holder_map()
    if held is None:
        return None
    by_chip, complete = held
    return set().union(*by_chip.values()), complete


def _scan_from_driver_pids(pids: "set[int]", complete: bool) -> HolderScan:
    """Attribute driver-reported holder pids to uids.

    The driver names the holders; ``/proc/<pid>`` names their owner, and stat on it is
    world-readable even where the fd table is not, so both halves work unprivileged.

    A pid the driver names but that holds no device node in our own view is not attributed. That
    combination means we are reading the driver's pids — always the host's — through a /proc in a
    different pid namespace, where the same number is an unrelated process. Charging its uid with
    holding the device would let the gate mistake a stranger for the caller's own holder, or name
    the wrong tenant in an audit.
    """
    scan = HolderScan(source="driver")
    infra = InfraScan()
    if not complete:
        scan.mark_incomplete("a per-device driver pids file was unreadable")
    for pid in sorted(pids):
        uid = _proc_uid(pid)
        if uid is None:
            # A holder the driver can see and we cannot: another pid namespace, or it exited
            # between the driver's read and ours. Either way it is unattributed, not absent.
            scan.mark_incomplete(f"pid {pid} named by the driver has no /proc entry here", pid)
            continue
        try:
            confirmed = _process_holds_device(pid)
        except PermissionError:
            # The ordinary case for another uid's process: unconfirmable here, but the driver
            # already confirmed it, and the uid from stat is authoritative for this pid.
            confirmed = True
        except OSError:
            scan.mark_incomplete(f"pid {pid} ({holder_comm(pid)}) named by the driver: fd table unreadable", pid)
            continue
        if not confirmed:
            # Also a process mid-exit: its fd table is already gone while the driver's release of
            # the file still runs (a probe just killed on its timeout, before it is reaped).
            scan.mark_incomplete(
                f"pid {pid} ({holder_comm(pid)}, state {holder_state(pid)}) named by the driver holds no device fd here",
                pid,
            )
            continue
        scan.holders.append(make_holder(pid, uid, infra))
    return scan


def enumerate_device_holders() -> HolderScan:
    """Who currently holds a Tenstorrent device, by whichever route can actually answer.

    The driver's own record first (`_driver_holder_pids`); the /proc fd walk only when the driver
    publishes nothing. The two differ in what a blind spot means: the driver's list is complete by
    construction, while the walk is complete only for a caller privileged enough to read every
    process's fd table.
    """
    driver = _driver_holder_pids()
    if driver is not None:
        return _scan_from_driver_pids(*driver)
    return _scan_by_walking_proc()


RELEASE_POLL_SEC = 0.25


async def wait_device_released(
    pids: Iterable[int], timeout_sec: float, *, poll_sec: float = RELEASE_POLL_SEC
) -> set[int]:
    """Poll the holder scan until none of ``pids`` holds a device node, for at most ``timeout_sec``.

    Returns the pids still listed as holders when it stopped: empty once all let go. For a caller that just SIGKILLed
    device holders and must know they let go before it acts on the device (spec 01 I67): an exit can sit in the driver's
    release for seconds after the signal. Bounded and polling, so a set already gone costs one scan. A scan that raises
    leaves the set as it was (it may still hold), so the caller's own check decides. Never raises."""
    waiting = set(pids)
    if not waiting:
        return waiting
    deadline = time.monotonic() + max(0.0, timeout_sec)
    while True:
        try:
            scan = await asyncio.to_thread(enumerate_device_holders)
            waiting &= {h.pid for h in scan.holders}
        except Exception as e:  # noqa: BLE001 - a scan bug must not end the caller's teardown
            logger.warning(f"holder scan failed while waiting for {sorted(waiting)} to release the device: {e}")
        left = deadline - time.monotonic()
        if not waiting or left <= 0:
            return waiting
        await asyncio.sleep(min(poll_sec, left))


def _scan_by_walking_proc() -> HolderScan:
    """Infer holders by walking every process's fd table.

    Best-effort: if we cannot read another process's fd table (it belongs to a
    different uid and we lack CAP_DAC_READ_SEARCH) we skip it and mark the scan
    incomplete rather than failing.
    """
    scan = HolderScan(source="proc")
    infra = InfraScan()

    try:
        pids = _iter_pids()
    except OSError as exc:
        logger.warning("device-holder scan: cannot list /proc: %s", exc)
        scan.mark_incomplete(f"cannot list /proc: {exc}")
        return scan

    blocked = 0
    for pid in pids:
        try:
            holds = _process_holds_device(pid)
        except PermissionError:
            # Another uid's process we cannot inspect -> visibility gap.
            blocked += 1
            continue
        except FileNotFoundError:
            # Process exited mid-scan; ignore.
            continue
        except OSError:
            continue

        if holds:
            uid = _proc_uid(pid)
            if uid is None:
                scan.mark_incomplete(f"holder pid {pid} exited before its owner was read", pid)
                continue
            scan.holders.append(make_holder(pid, uid, infra))

    if blocked:
        scan.mark_incomplete(f"{blocked} processes' fd tables unreadable")
        logger.warning(
            "device-holder scan incomplete: %d processes unreadable "
            "(need CAP_DAC_READ_SEARCH/root for full cross-user visibility, or a tt-kmd that "
            "publishes %s)",
            blocked,
            DRIVER_PROC_DIR,
        )

    return scan


@dataclass
class ResetDecision:
    """Outcome of the reset gate."""

    allowed: bool
    reason: str
    foreign_holders: list[DeviceHolder] = field(default_factory=list)
    scan_complete: bool = True


def evaluate_reset_gate(
    caller_uid: int | None,
    scan: HolderScan,
    force: bool = False,
) -> ResetDecision:
    """Decide whether ``caller_uid`` may reset, given a holder scan.

    Allow iff no holder has a uid != caller AND the scan was complete. An
    incomplete scan (a cross-uid holder was unreadable) fails closed: it cannot
    prove the device is free of foreign holders, so it is denied unless
    ``force``. ``force=True`` overrides both foreign holders and a blind spot,
    but the decision still carries the foreign holders so the caller can log
    what it is about to nuke. Queued jobs are irrelevant here (not on the device).

    ``caller_uid=None`` is an anonymous caller with no peer identity (an HTTP
    reset on a privsep host): it owns no holder, so every real tenant is foreign
    and the same fail-closed rules apply — a reset over an unruled-out foreign
    holder is refused, not run un-scoped.
    """
    foreign = scan.foreign_holders(caller_uid)

    if force:
        return ResetDecision(
            allowed=True,
            reason=(
                "forced reset"
                + (f" over {len(foreign)} foreign holder(s)" if foreign else "")
                + ("; scan incomplete (foreign holders may be invisible)" if not scan.complete else "")
            ),
            foreign_holders=foreign,
            scan_complete=scan.complete,
        )

    if foreign:
        return ResetDecision(
            allowed=False,
            reason=f"{len(foreign)} foreign-uid holder(s) on device",
            foreign_holders=foreign,
            scan_complete=scan.complete,
        )

    if not scan.complete:
        # Fail closed: an unreadable cross-uid holder means we cannot rule out a
        # foreign tenant on the device. Refuse rather than reset over an
        # invisible holder; an explicit force still overrides.
        return ResetDecision(
            allowed=False,
            reason="holder scan incomplete; cannot rule out foreign holders (pass force to override)",
            foreign_holders=[],
            scan_complete=scan.complete,
        )

    return ResetDecision(
        allowed=True,
        reason="no foreign holders",
        foreign_holders=[],
        scan_complete=scan.complete,
    )


def holder_comm(pid: int) -> str:
    """The process name (``/proc/<pid>/comm``) for a log line; ``?`` when it cannot be read."""
    try:
        with open(f"/proc/{pid}/comm") as f:
            return f.read().strip() or "?"
    except OSError:
        return "?"


def holder_state(pid: int) -> str:
    """The one-letter run state (field 3 of ``/proc/<pid>/stat``: R, S, D, Z...); ``?`` if unreadable."""
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[0]
    except (OSError, IndexError):
        return "?"


def _maps_hold_device(maps_path: str) -> bool:
    """True if a ``/proc/.../maps`` file maps a Tenstorrent device node. Raises OSError when unreadable.

    A mapping holds the device file open with no fd at all (a reader that closed its fd after mmap, or
    a forked child that inherited the mapping), so the fd table alone cannot rule a holder out."""
    with open(maps_path) as f:
        for line in f:
            path = line.rstrip("\n").split(None, 5)[5:] or [""]
            target = path[0]
            if target.endswith(" (deleted)"):
                continue
            if target.startswith(DEVICE_DIR + "/"):
                return True
    return False


@dataclass
class ZombieInfo:
    """What /proc shows of a zombie the driver still names (see ``zombie_info``)."""

    pid: int
    state: str
    threads: int | None  # tasks under /proc/<pid>/task, the zombie leader included; None if unreadable
    live_tids: list  # the group's threads that have not exited
    ppid: int | None
    parent_comm: str
    parent_state: str
    holds: bool | None  # a live thread's fd table or mappings show a device node: True; else None

    @property
    def verdict(self) -> str:
        """``exited``: the whole thread group has exited, so it holds no fd and no mapping. ``holds``: a
        live thread shows a device fd or mapping. ``unknown``: live threads whose holding /proc cannot
        settle (an fd table already gone or unreadable while that thread's release may still run)."""
        if self.threads is not None and not self.live_tids:
            return "exited"
        return "holds" if self.holds else "unknown"

    def row(self) -> dict:
        return {
            "pid": self.pid,
            "state": self.state,
            "threads": self.threads,
            "live_threads": len(self.live_tids),
            "verdict": self.verdict,
            "ppid": self.ppid,
            "parent_comm": self.parent_comm,
            "parent_state": self.parent_state,
        }


def zombie_info(pid: int) -> ZombieInfo | None:
    """Classify ``pid`` when it is a zombie (state Z, or X while being reaped); None for any other state.

    Linux releases a task's files and memory before it becomes a zombie. In do_exit() (kernel/exit.c), exit_mm() and
    exit_files() drop the task's references to its mm and fd table; fput() of a last reference queues the file's release
    as task work (fs/file_table.c), which exit_task_work() runs (the driver's release() included) before exit_notify()
    sets EXIT_ZOMBIE. So a zombie whose whole thread group has exited holds no fd and no mapping. A thread-group leader
    that exits first stays a zombie while its other threads live (delay_group_leader() in kernel/exit.c), and those
    threads share the fd table and mm (CLONE_FILES, CLONE_VM): the leader's exit dropped only its own references, so the
    live threads are where a holder can still be, read through /proc/<pid>/task/<tid>/."""
    state = holder_state(pid)
    if state not in ("Z", "X"):
        return None
    try:
        tids = sorted(int(t) for t in os.listdir(f"/proc/{pid}/task") if t.isdigit())
    except OSError:
        tids = None
    live: list = []
    holds = None
    for tid in tids or []:
        if tid == pid or holder_state_task(pid, tid) in ("Z", "X", "?"):
            continue
        live.append(tid)
        for check, path in ((_fd_dir_holds_device, "fd"), (_maps_hold_device, "maps")):
            try:
                if check(f"/proc/{pid}/task/{tid}/{path}"):
                    holds = True
            except OSError:
                pass
    ppid = _read_proc_ppid(pid)
    return ZombieInfo(
        pid=pid,
        state=state,
        threads=len(tids) if tids is not None else None,
        live_tids=live,
        ppid=ppid,
        parent_comm=holder_comm(ppid) if ppid else "?",
        parent_state=holder_state(ppid) if ppid else "?",
        holds=holds,
    )


def holder_state_task(pid: int, tid: int) -> str:
    """``holder_state`` for one thread of ``pid``; ``?`` if unreadable (a thread already gone)."""
    try:
        with open(f"/proc/{pid}/task/{tid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[0]
    except (OSError, IndexError):
        return "?"


def device_users_outside(named: Iterable[int]) -> "tuple[list[int], bool]":
    """Processes outside ``named`` with a device fd or mapping, by walking /proc; and whether the walk
    saw every process. The driver names only the process that opened a file, so this is how a file a
    zombie opened can be found still open elsewhere (a forked child's inherited fd or mapping)."""
    named = set(int(p) for p in named) | {os.getpid()}
    found: list = []
    complete = True
    try:
        pids = _iter_pids()
    except OSError:
        return [], False
    for pid in pids:
        if pid in named:
            continue
        try:
            if _fd_dir_holds_device(f"/proc/{pid}/fd") or _maps_hold_device(f"/proc/{pid}/maps"):
                found.append(pid)
        except FileNotFoundError:
            continue  # exited mid-walk
        except PermissionError:
            complete = False
        except OSError:
            continue  # a kernel thread's maps read empty; a vanished pid reads ESRCH
    return found, complete


def _read_proc_starttime(pid: int) -> str | None:
    """Read field 22 (starttime, in clock ticks since boot) from /proc/<pid>/stat.

    A pid alone is not a stable process identity across the several-second grace window a
    reclaim waits between rounds: the original holder can exit and the kernel can hand its pid
    to an unrelated new process before the next rescan runs. starttime is fixed for the life of
    a process, so pid+starttime is what actually identifies "the same process" across rounds.

    Field 2 (comm) is parenthesized and may itself contain spaces or a ')' (a process can be
    renamed via prctl to nearly anything), so the line cannot be split on whitespace alone --
    split on the LAST ')' and index the remaining fields from there. Returns None if the field
    cannot be read (process gone, /proc unreadable, unexpected format) so a caller treats
    "unknown" as "not the same process" rather than assuming identity.
    """
    try:
        with open(f"/proc/{pid}/stat") as f:
            raw = f.read()
    except OSError:
        return None
    try:
        # Fields 3.. begin right after the comm field's closing ')'; field N maps to index
        # N-3 in that remainder, so field 22 (starttime) is index 19.
        return raw.rsplit(")", 1)[1].split()[19]
    except (IndexError, ValueError):
        return None


def _read_proc_pgid(pid: int) -> int | None:
    """Read field 5 (pgrp) from /proc/<pid>/stat; None if the process is gone or unreadable."""
    try:
        with open(f"/proc/{pid}/stat") as f:
            raw = f.read()
    except OSError:
        return None
    try:
        return int(raw.rsplit(")", 1)[1].split()[2])
    except (IndexError, ValueError):
        return None


# The broker's own device work: every probe it spawns (the fabric check, the health probes, each in its own session, so
# its pid is its process group) and each non-tenant holder it SIGKILLed when a chip left the bus. Such a process can sit
# for seconds mid-exit, still named by the driver with its fd table already gone, and a holder scan then reads
# incomplete: the host rung was denied as "a tenant holds the device" over the broker's own killed fabric check (spec 04
# I59). pid -> (starttime at registration, monotonic expiry). A pid no longer in /proc matches by number alone, since a
# gone pid cannot have been handed to anyone else yet; a live one must keep its starttime.
BROKER_INTERNAL_TTL_SEC = 600.0
_broker_internal: dict[int, tuple] = {}


def note_broker_internal(pid: int, *, now: float | None = None) -> None:
    """Record ``pid`` (and the process group it leads) as the broker's own device work."""
    now = time.monotonic() if now is None else now
    _broker_internal[pid] = (_read_proc_starttime(pid), now + BROKER_INTERNAL_TTL_SEC)


def is_broker_internal(pid: int, *, now: float | None = None) -> bool:
    """True when ``pid`` is broker-internal device work registered by :func:`note_broker_internal`:
    the pid itself (same starttime, or gone from /proc) or a member of a process group it leads."""
    now = time.monotonic() if now is None else now
    for k in [k for k, (_, exp) in _broker_internal.items() if exp <= now]:
        del _broker_internal[k]
    entry = _broker_internal.get(pid)
    if entry is not None:
        start = _read_proc_starttime(pid)
        if start is None or entry[0] is None or start == entry[0]:
            return True
    # Linux never hands out a pid equal to a live process group's id, so a member of the group a
    # registered probe leads is that probe's child, whether or not the leader is still alive.
    pgid = _read_proc_pgid(pid)
    return pgid is not None and pgid != pid and pgid in _broker_internal


def discount_broker_internal(scan):
    """``scan`` with the broker's own device work taken out: its holders (never one in a broker job
    or exec scope, which is a tenant's job) and the gaps a broker-internal pid caused. A scan that was
    incomplete only because of those reads complete. Every other gap stays, so the scan still fails
    closed on anything it could not see. Returns ``scan`` itself when nothing applies."""
    gap_pids = getattr(scan, "gap_pids", None)
    if not _broker_internal or gap_pids is None or len(gap_pids) != len(scan.gaps):
        return scan
    holders = [h for h in scan.holders if getattr(h, "scoped", False) or not is_broker_internal(h.pid)]
    kept = [(why, pid) for why, pid in zip(scan.gaps, gap_pids) if pid is None or not is_broker_internal(pid)]
    if len(holders) == len(scan.holders) and len(kept) == len(scan.gaps):
        return scan
    out = HolderScan(holders=holders, complete=scan.complete or not kept, source=scan.source)
    out.gaps = [why for why, _ in kept]
    out.gap_pids = [pid for _, pid in kept]
    return out


def _read_proc_ppid(pid: int) -> int | None:
    """Read field 4 (ppid) from /proc/<pid>/stat; None if the process is gone or unreadable.

    Same parsing rule as `_read_proc_starttime`: comm may contain ')' or spaces, so split on the last ')'. Field 4 is
    index 1 of the remainder."""
    try:
        with open(f"/proc/{pid}/stat") as f:
            raw = f.read()
    except OSError:
        return None
    try:
        return int(raw.rsplit(")", 1)[1].split()[1])
    except (IndexError, ValueError):
        return None


def read_proc_cpu(pid: int) -> tuple[int, str] | None:
    """Read ``(cpu_ticks, starttime)`` from one /proc/<pid>/stat read; None if gone or unreadable.

    cpu_ticks is utime+stime+cutime+cstime (fields 14-17): the process's own CPU plus that of the children it has
    reaped, so a parent that farms work out to short-lived children still reads as busy. starttime (field 22) comes from
    the same read, so the pair names one process even if the pid is reused between reads. Same parsing rule as
    `_read_proc_starttime`."""
    try:
        with open(f"/proc/{pid}/stat") as f:
            raw = f.read()
    except OSError:
        return None
    try:
        rest = raw.rsplit(")", 1)[1].split()
        return sum(int(v) for v in rest[11:15]), rest[19]
    except (IndexError, ValueError):
        return None


# Bound on the parent-chain walk: real process trees are a few levels deep, and the bound
# keeps a pathological or racing /proc from looping.
_MAX_PARENT_DEPTH = 64


def descends_from(pid: int, ancestor: int) -> bool:
    """True if ``pid`` is ``ancestor`` or its parent chain reaches ``ancestor``.

    Walks /proc/<pid>/stat ppid links up to pid 1, bounded by _MAX_PARENT_DEPTH. A process that exits mid-walk (or a
    chain that cannot be read) is not a descendant: a leftover that daemonized and was reparented away from ``ancestor``
    does not count as its child."""
    for _ in range(_MAX_PARENT_DEPTH):
        if pid == ancestor:
            return True
        if pid <= 1:
            return False
        ppid = _read_proc_ppid(pid)
        if ppid is None or ppid == pid:
            return False
        pid = ppid
    return False


@dataclass
class ReclaimResult:
    """What a reclaim signalled, and what refused to let go."""

    signalled: list[DeviceHolder] = field(default_factory=list)
    survivors: list[DeviceHolder] = field(default_factory=list)
    scan_complete: bool = True


def reclaim_foreign_holders(
    *,
    grace_sec: float = 10.0,
    kill=os.kill,
    sleep=time.sleep,
    rescan=None,
    getpid=os.getpid,
    getpgid=os.getpgid,
    read_starttime=None,
    select=None,
    owned=None,
) -> ReclaimResult:
    """Signal every tenant process still holding the device, then re-scan.

    ``owned`` (default :func:`broker_owned`, spec 05 I15) decides which selected holders may be signalled at all; the
    rest are logged and left alone. Only the root-authenticated post-step reclaim widens it (05 I15).

    ``select`` replaces the tenant rule for the targets (and the survivors reported): a caller that must also clear
    infrastructure, such as the in-flight cut of spec 03 I83, says so itself. This process and its group stay excluded
    either way.

    This does NOT relax the reset gate: it removes the tenant so the gate's ordinary rule (04 I6/I7) passes on its own.
    A survivor or a blind re-scan leaves the gate's fail-closed refusal exactly where it was — nothing here may be read
    as license to reset over a holder. Only a caller with the authority to declare the allocation over may run it (spec
    05).

    Two exclusions are structural, enforced here regardless of what the scan reports: infrastructure (a holder
    `is_tenant` does not count: it survives a board reset and is not a competing tenant), and this process itself along
    with its own process group (a defensive belt in case a scan or a uid check upstream ever miscounted the broker as a
    holder — the caller already runs as this process, so signalling it would be self-inflicted). Neither the uid floor
    nor self-exclusion has any notion of "a job the broker submitted" — a broker-owned job runs as its submitter's uid
    under privsep and looks like any other tenant holder here. Keeping this reclaim off a live broker job is the
    in-flight guard's job (server.py), not this function's."""
    rescan = rescan or enumerate_device_holders
    # Late-bound the same way `rescan` is, not a direct default-argument reference: a default of
    # `read_starttime=_read_proc_starttime` would bind to that function object once, at import
    # time, and a test's `monkeypatch.setattr(device_holders, "_read_proc_starttime", ...)` would
    # never be seen by a caller that does not pass `read_starttime=` itself. Looking the name up
    # here, at call time, is what lets tests/conftest.py sandbox the default the same way it
    # already sandboxes `rescan`'s default (`enumerate_device_holders`) and `TT_DEV_DIR`.
    read_starttime = read_starttime or _read_proc_starttime
    chosen = select or is_tenant
    owned = owned or broker_owned

    own_pid = getpid()

    def wanted(h: DeviceHolder) -> bool:
        # Only the broker's own processes are ever signalled, whoever selects (spec 05 I15).
        return chosen(h) and owned(h, own_pid)

    try:
        own_pgid = getpgid(own_pid)
    except OSError:
        own_pgid = None

    def _is_self(h: DeviceHolder) -> bool:
        if h.pid == own_pid:
            return True
        if own_pgid is None:
            return False
        try:
            return getpgid(h.pid) == own_pgid
        except OSError:
            return False  # pid already gone; not the broker's group either way

    scan = rescan()
    targets = [h for h in scan.holders if wanted(h) and not _is_self(h)]
    foreign = [h for h in scan.holders if chosen(h) and not h.infra and not owned(h, own_pid)]
    if foreign:
        logger.warning(
            "device-holder reclaim: left alone, not the broker's: %s",
            ", ".join(f"pid {h.pid} uid {h.uid} {holder_exe(h.pid)}" for h in foreign),
        )
    if not targets:
        return ReclaimResult(signalled=[], survivors=[], scan_complete=scan.complete)

    # Captured once, when each target is first selected: the grace window before EVEN THE FIRST
    # signal (let alone between rounds) is long enough for the original process to exit and the
    # kernel to hand its pid to an unrelated new holder before the kill call runs. Every signal —
    # the first one included, see the per-signal revalidation below — must therefore confirm the
    # SAME starttime as this initial read, not just the same pid number. An unreadable starttime
    # here means this target can never be confirmed at all: it is never signalled, on round 1 or
    # any later round (fail-safe: treated as a stranger throughout, never falling back to
    # pid-only tracking).
    target_starttimes = {h.pid: read_starttime(h.pid) for h in targets}

    # `targets` narrows every round (a survivor of round N's signal is the only thing eligible
    # for round N+1's escalation) so that a bystander who opens the device mid-reclaim never
    # gets retargeted onto (see the note below). But that means `targets` at the end of the loop
    # is only the *last* round's residue — anyone who died to an earlier round's signal has
    # already dropped out of it. `signalled_by_pid` is the union: every pid this call actually
    # sent a signal to, across every round, so a pid that died to SIGTERM still shows up in the
    # result even though it is gone by the time SIGKILL's round runs.
    signalled_by_pid: dict[int, DeviceHolder] = {}
    vanished = 0
    for sig in (signal.SIGTERM, signal.SIGKILL):
        for h in targets:
            # Revalidated immediately before EVERY signal, including the first — not just when
            # narrowing `targets` between rounds. The between-round check alone left the FIRST
            # round unguarded: every pid the initial scan selected was signalled unconditionally,
            # including one whose starttime read had already come back None at selection. An
            # unreadable starttime is supposed to be absolute ("never signal this identity again"),
            # not merely a bar to RE-matching after round 1 — reusing a target's OWN captured
            # starttime here (rather than skipping the check on round 1) is what makes it so: a
            # None value can never equal itself, so a target selected with no readable identity is
            # never signalled at all, and one whose pid was reused since selection fails the match
            # right here instead of only at the next round's rescan.
            expected_starttime = target_starttimes.get(h.pid)
            if expected_starttime is None or read_starttime(h.pid) != expected_starttime:
                continue
            try:
                kill(h.pid, sig)
            except ProcessLookupError:
                # A pid read from a scan and signalled later is a normal race, but nothing was
                # actually signalled -- the audit must not claim a kill that never happened.
                vanished += 1
                continue
            except PermissionError:
                logger.warning("device-holder reclaim: no permission to signal pid %d (uid %d)", h.pid, h.uid)
                continue
            # Recorded only once the kill call itself succeeded: an audit that claims a signal
            # was sent to a process that was already gone, or that we lacked permission to
            # touch, is worse than one that under-reports, since it asserts a broker action that
            # never occurred.
            signalled_by_pid[h.pid] = h
        if grace_sec:
            sleep(grace_sec)
        after = rescan()
        still = [h for h in after.holders if wanted(h)]
        if not still:
            return ReclaimResult(signalled=list(signalled_by_pid.values()), survivors=[], scan_complete=after.complete)
        # No `or still` fallback: a pid that shows up here but was never a target is a NEW
        # holder that opened the device after the reclaim began (a different tenant's job, not
        # a straggler of the one that just ended). Retargeting the escalation onto it would
        # SIGKILL a bystander with no SIGTERM and no authority over its allocation. Matching pid
        # alone is not enough either -- the kernel can hand a dead target's pid to exactly such a
        # bystander during the grace window -- so a match also requires the SAME starttime as
        # when this target was first selected. Anything that fails to match (including a target
        # whose starttime could not be read at all) survives this reclaim untouched and is
        # reported as a survivor below.
        targets = [
            h
            for h in still
            if target_starttimes.get(h.pid) is not None and read_starttime(h.pid) == target_starttimes[h.pid]
        ]

    final = rescan()
    if vanished:
        logger.debug("device-holder reclaim: %d signal(s) targeted an already-gone process", vanished)
    return ReclaimResult(
        signalled=list(signalled_by_pid.values()),
        survivors=[h for h in final.holders if wanted(h)],
        scan_complete=final.complete,
    )


def proc_uid(pid: int) -> int | None:
    """``pid``'s real uid, or None when unreadable."""
    return _proc_uid(pid)


def read_proc_starttime(pid: int) -> str | None:
    """``pid``'s starttime (field 22 of /proc/<pid>/stat), or None when unreadable."""
    return _read_proc_starttime(pid)
