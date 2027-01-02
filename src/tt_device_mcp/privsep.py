# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Privilege separation: run each job as its invoking user in a device-admitted
systemd slice.

Phase A authenticates the caller (SO_PEERCRED) but still execs every job as the
daemon's own uid. Phase B closes that: when the daemon runs as root it launches
each job via ``systemd-run --scope --uid=<peer> --slice=<ttdev>`` so the job runs
as the real user, in their workspace, inside a cgroup slice that is granted
``/dev/tenstorrent``. Combined with the udev rule + user-slice DeviceAllow drop-in
shipped under ``deploy/``, a process that is *not* admitted through this path
cannot open the device — bare-metal use is blocked at the kernel rather than
punished after the fact.

Everything here is gated and degrades to today's behavior: privsep is OFF unless
``TT_DEVICE_MCP_PRIVSEP`` is set, the daemon is root, and ``systemd-run`` exists.
The command-construction helpers are pure so they unit-test without root/systemd.
"""

import logging
import os
import pwd
import shutil
import stat
import subprocess
from typing import List, Optional, Sequence

logger = logging.getLogger("tt-device-mcp")

# Bounds on reading a submitter's env file as the submitter (spec 05 I16).
ENV_FILE_MAX_BYTES = 1024 * 1024
ENV_FILE_READ_SEC = 5

# Unix group that owns /dev/tenstorrent (0660 root:<group>) after the udev rule.
# In lockdown mode an admitted job runs with this as its primary gid so DAC lets
# it open the node; interactive shells (other gid) are denied — that's the
# bare-metal block. Set TT_DEVICE_MCP_DEVICE_GROUP to enable.
DEFAULT_DEVICE_GROUP = "ttdev"

_TRUE = {"1", "true", "yes", "on"}

# UMD's cross-process lock files. The first job to open the device creates them with its own
# umask, so under privsep the next job, run as another user, cannot open them (spec 05 I14).
UMD_LOCK_DIR = "/dev/shm"
UMD_LOCK_PREFIX = "TT_UMD_LOCK."
_UMD_LOCK_NAMES_LOGGED = 5


def privsep_enabled(env=None) -> bool:
    """True if the operator opted into privilege separation via env."""
    env = os.environ if env is None else env
    return env.get("TT_DEVICE_MCP_PRIVSEP", "").strip().lower() in _TRUE


def should_privsep(env=None) -> bool:
    """Whether to wrap job exec in ``systemd-run``.

    Requires all of: opt-in flag, the daemon running as root (``--uid`` needs it),
    and ``systemd-run`` on PATH. Any missing → return False and run jobs as today.
    """
    if not privsep_enabled(env):
        return False
    if os.geteuid() != 0:
        logger.warning("TT_DEVICE_MCP_PRIVSEP set but daemon is not root; privsep disabled")
        return False
    if shutil.which("systemd-run") is None:
        logger.warning("TT_DEVICE_MCP_PRIVSEP set but systemd-run not found; privsep disabled")
        return False
    return True


def _passwd(uid: int) -> Optional[pwd.struct_passwd]:
    try:
        return pwd.getpwuid(uid)
    except KeyError:
        return None


def _groups_for(pw: pwd.struct_passwd) -> List[int]:
    """The submitter's group ids: its primary gid plus every supplementary group."""
    return sorted(set(os.getgrouplist(pw.pw_name, pw.pw_gid)))


def read_file_as(uid: int, path: str) -> str:
    """The text of ``path``, read by a child running as ``uid`` so the kernel applies that user's permissions, not
    root's (spec 05 I16). At most ``ENV_FILE_MAX_BYTES`` in ``ENV_FILE_READ_SEC``. Raises ValueError when refused."""
    pw = pwd.getpwuid(uid)
    try:
        done = subprocess.run(
            ["/usr/bin/head", "-c", str(ENV_FILE_MAX_BYTES + 1), "--", path],
            user=uid,
            group=pw.pw_gid,
            extra_groups=_groups_for(pw),
            env={},  # the user can read their own process's environment: the broker's must not be in it
            cwd="/",
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=ENV_FILE_READ_SEC,
        )
    except subprocess.TimeoutExpired:
        raise ValueError(f"env file {path} could not be read as {pw.pw_name} within {ENV_FILE_READ_SEC}s") from None
    if done.returncode:
        raise ValueError(f"env file {path} is missing or not readable by {pw.pw_name}")
    if len(done.stdout) > ENV_FILE_MAX_BYTES:
        raise ValueError(f"env file {path} is larger than {ENV_FILE_MAX_BYTES} bytes")
    return done.stdout.decode()


def systemd_run_prefix(
    *,
    uid: int,
    gid: int,
    device_group: Optional[str] = None,
    unit: Optional[str] = None,
    groups: Optional[Sequence[int]] = None,
    pw: Optional[pwd.struct_passwd] = None,
) -> List[str]:
    """Build the ``systemd-run`` argv that runs a job as ``uid``.

    ``--scope`` keeps the job a child of the daemon so the existing PIPE capture
    still works, but systemd reparents the payload into the scope's own cgroup:
    killpg on the broker-held pid reaches only the systemd-run wrapper. Terminating
    a scoped job must signal the scope itself (see ``server._terminate_job``).

    Cooperative mode (``device_group`` unset, device left world-rw): the job keeps
    the user's primary ``gid``. Lockdown mode (device locked to ``0660 root:<group>``
    by the udev rule): the job runs with ``device_group`` as its **primary gid** so
    DAC lets it open the node, while interactive shells (other gid) are denied.

    A scope rejects ``-p SupplementaryGroups`` (it has no exec context), and
    ``systemd-run --uid/--gid`` clears the supplementary groups. So in lockdown the
    scope runs ``setpriv`` as root, which drops to the submitter with ``device_group``
    as primary gid and the submitter's own ``groups`` kept (default: just ``gid``).
    setpriv changes no variable, so ``env`` then sets the HOME, USER, LOGNAME and SHELL
    that ``--uid`` would have set, from the submitter's passwd entry ``pw``.
    Cooperative mode keeps ``--uid/--gid``.
    """
    argv = [
        "systemd-run",
        "--scope",
        "--quiet",
        "--collect",  # GC the transient unit even if the job exits non-zero
    ]
    if device_group:
        if unit is not None:
            argv.append(f"--unit={unit}")
        kept = ",".join(str(g) for g in (groups or [gid]))
        argv += ["--", "setpriv", f"--reuid={uid}", f"--regid={device_group}", f"--groups={kept}"]
        if pw is not None:
            argv += [
                "env",
                f"HOME={pw.pw_dir}",
                f"USER={pw.pw_name}",
                f"LOGNAME={pw.pw_name}",
                f"SHELL={pw.pw_shell}",
            ]
        return argv
    argv += [f"--uid={uid}", f"--gid={gid}"]
    if unit is not None:
        argv.append(f"--unit={unit}")
    return argv


def privsep_prefix_for(peer_uid: Optional[int], *, env=None, unit: Optional[str] = None) -> Optional[List[str]]:
    """The ``systemd-run`` prefix to run a job for ``peer_uid``, or None to run as today.

    Returns None (no wrapping) when privsep is off, the caller's uid is unknown
    (HTTP transport), the caller is root (nothing to drop to), or the uid has no
    passwd entry. The caller then falls back to the legacy direct-exec path.

    ``unit`` names the transient scope so it survives — and is rediscoverable
    after — a broker restart (the scope is its own systemd unit, not in the
    daemon's cgroup), which is what lets startup re-adopt a still-running job.

    Device admission is opt-in via ``TT_DEVICE_MCP_DEVICE_GROUP`` — set it only
    once the device node is locked to ``0660 root:<group>``; unset (cooperative
    mode) yields a bare per-user scope.
    """
    if not should_privsep(env):
        return None
    if peer_uid is None or peer_uid == 0:
        # No peer identity (HTTP) or already root — don't fabricate a target user.
        return None
    pw = _passwd(peer_uid)
    if pw is None:
        logger.warning("privsep: uid=%s has no passwd entry — no scope built", peer_uid)
        return None
    env = os.environ if env is None else env
    device_group = env.get("TT_DEVICE_MCP_DEVICE_GROUP") or None
    return systemd_run_prefix(
        uid=peer_uid, gid=pw.pw_gid, device_group=device_group, unit=unit, groups=_groups_for(pw), pw=pw
    )


def privsep_refusal(peer_uid: Optional[int], *, env=None) -> Optional[str]:
    """Why a job for ``peer_uid`` must be REFUSED under active privsep, or None to proceed.

    When privsep is active every job must run as its real, non-root submitter via
    ``systemd-run --uid``. If that identity can't be established, refusing is the only safe
    move: the sole fallthrough is direct exec as the broker itself — root — so a
    ``privsep_prefix_for`` that returns None must never be read as "run it anyway". A caller
    who genuinely IS root is not a refusal (it already runs as itself); privsep inactive is
    not a refusal (direct exec is the intended legacy behavior, and the daemon is not root).
    """
    if not should_privsep(env):
        return None
    if peer_uid is None:
        return (
            "privsep is active but this job carries no peer identity (SO_PEERCRED) — "
            "refusing rather than running it as the broker (root)"
        )
    if peer_uid == 0:
        return None
    if _passwd(peer_uid) is None:
        return (
            f"privsep is active but uid={peer_uid} has no passwd entry to run as — "
            f"refusing rather than running it as the broker (root)"
        )
    return None


def make_umd_locks_world_rw(lock_dir: Optional[str] = None) -> List[str]:
    """Make every UMD lock file in ``lock_dir`` (default ``UMD_LOCK_DIR``) mode 0666 before a job
    starts (spec 05 I14).

    Only regular files are touched: a symlink, a directory or a fifo is skipped, and the file is
    opened with O_NOFOLLOW and changed through its descriptor, so a link swapped in after the
    lstat is never followed. A file that vanishes is skipped. A file the broker may not change
    logs one warning. Never raises: the job starts whatever happens here. Returns the names it
    changed.
    """
    lock_dir = UMD_LOCK_DIR if lock_dir is None else lock_dir
    try:
        names = sorted(n for n in os.listdir(lock_dir) if n.startswith(UMD_LOCK_PREFIX))
    except OSError as e:
        logger.warning(f"UMD locks: could not list {lock_dir}: {e}")
        return []
    changed: List[str] = []
    for name in names:
        path = os.path.join(lock_dir, name)
        try:
            st = os.lstat(path)
            if not stat.S_ISREG(st.st_mode) or stat.S_IMODE(st.st_mode) == 0o666:
                continue
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
            try:
                st = os.fstat(fd)
                if not stat.S_ISREG(st.st_mode) or stat.S_IMODE(st.st_mode) == 0o666:
                    continue
                os.fchmod(fd, 0o666)
            finally:
                os.close(fd)
            changed.append(name)
        except FileNotFoundError:
            continue
        except OSError as e:
            # ELOOP is a symlink swapped in after the lstat; anything else (EPERM, EACCES) is a
            # file the broker may not change. Either way the job goes on.
            logger.warning(f"UMD locks: could not make {path} mode 0666: {e}")
    if changed:
        shown = ", ".join(changed[:_UMD_LOCK_NAMES_LOGGED])
        extra = len(changed) - _UMD_LOCK_NAMES_LOGGED
        more = f" and {extra} more" if extra > 0 else ""
        logger.info(f"UMD locks: made {len(changed)} lock file(s) in {lock_dir} mode 0666: {shown}{more}")
    return changed
