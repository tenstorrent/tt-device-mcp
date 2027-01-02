# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Spec 05 I14: before each job the broker makes UMD's lock files mode 0666, so a lock file an
earlier job created under another user's umask never stops the next job opening the device."""

import errno
import logging
import os
import stat

import pytest

import tt_device_mcp.server as srv
from tests.test_device_safety import _run_one_job
from tt_device_mcp import privsep


def _lock(tmp_path, name, mode):
    path = tmp_path / f"TT_UMD_LOCK.{name}"
    path.write_bytes(b"")
    os.chmod(path, mode)
    return path


def _mode(path):
    return stat.S_IMODE(os.lstat(path).st_mode)


def test_a_lock_file_is_made_world_rw_and_one_line_names_it(tmp_path, caplog):
    narrow = _lock(tmp_path, "CHIP_IN_USE_0_PCIe", 0o664)
    already = _lock(tmp_path, "ARC_MSG_1_PCIe", 0o666)
    other = tmp_path / "not_a_umd_lock"
    other.write_bytes(b"")
    os.chmod(other, 0o600)
    with caplog.at_level(logging.INFO, logger="tt-device-mcp"):
        changed = privsep.make_umd_locks_world_rw(str(tmp_path))
    assert changed == [narrow.name]
    assert _mode(narrow) == 0o666
    assert _mode(already) == 0o666
    assert _mode(other) == 0o600, "a file that is no UMD lock was changed"
    lines = [r for r in caplog.records if "UMD locks" in r.getMessage()]
    assert len(lines) == 1 and lines[0].levelno == logging.INFO
    assert "made 1 lock file(s)" in lines[0].getMessage() and narrow.name in lines[0].getMessage()


def test_nothing_to_change_logs_nothing(tmp_path, caplog):
    _lock(tmp_path, "A", 0o666)
    with caplog.at_level(logging.INFO, logger="tt-device-mcp"):
        assert privsep.make_umd_locks_world_rw(str(tmp_path)) == []
    assert not [r for r in caplog.records if "UMD locks" in r.getMessage()]


def test_the_log_line_names_at_most_five_files(tmp_path, caplog):
    for i in range(7):
        _lock(tmp_path, f"L{i}", 0o644)
    with caplog.at_level(logging.INFO, logger="tt-device-mcp"):
        assert len(privsep.make_umd_locks_world_rw(str(tmp_path))) == 7
    (line,) = [r.getMessage() for r in caplog.records if "UMD locks" in r.getMessage()]
    assert "made 7 lock file(s)" in line and "and 2 more" in line
    assert "TT_UMD_LOCK.L4" in line and "TT_UMD_LOCK.L5" not in line


def test_symlinks_directories_and_fifos_are_skipped(tmp_path):
    target = tmp_path / "elsewhere"
    target.write_bytes(b"")
    os.chmod(target, 0o600)
    (tmp_path / "TT_UMD_LOCK.link").symlink_to(target)
    (tmp_path / "TT_UMD_LOCK.dir").mkdir(mode=0o700)
    os.mkfifo(tmp_path / "TT_UMD_LOCK.fifo", 0o600)
    assert privsep.make_umd_locks_world_rw(str(tmp_path)) == []
    assert _mode(target) == 0o600, "a symlink was followed"
    assert _mode(tmp_path / "TT_UMD_LOCK.dir") == 0o700
    assert _mode(tmp_path / "TT_UMD_LOCK.fifo") == 0o600


def test_a_symlink_swapped_in_after_the_lstat_is_not_followed(tmp_path, monkeypatch, caplog):
    """O_NOFOLLOW: the open refuses the link, so its target keeps its mode."""
    target = tmp_path / "elsewhere"
    target.write_bytes(b"")
    os.chmod(target, 0o600)
    link = tmp_path / "TT_UMD_LOCK.swapped"
    link.symlink_to(target)
    regular = os.lstat(target)
    real_lstat = os.lstat
    monkeypatch.setattr(privsep.os, "lstat", lambda p: regular if p == str(link) else real_lstat(p))
    with caplog.at_level(logging.WARNING, logger="tt-device-mcp"):
        assert privsep.make_umd_locks_world_rw(str(tmp_path)) == []
    assert _mode(target) == 0o600
    assert any("UMD locks" in r.getMessage() and r.levelno == logging.WARNING for r in caplog.records)


def test_a_file_that_vanishes_is_skipped_quietly(tmp_path, monkeypatch, caplog):
    kept = _lock(tmp_path, "kept", 0o644)
    real_listdir = os.listdir
    monkeypatch.setattr(privsep.os, "listdir", lambda d: real_listdir(d) + ["TT_UMD_LOCK.gone"])
    with caplog.at_level(logging.WARNING, logger="tt-device-mcp"):
        assert privsep.make_umd_locks_world_rw(str(tmp_path)) == [kept.name]
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


def test_permission_denied_warns_and_goes_on(tmp_path, monkeypatch, caplog):
    first = _lock(tmp_path, "A", 0o644)
    second = _lock(tmp_path, "B", 0o644)
    real_fchmod = os.fchmod
    calls = []

    def _fchmod(fd, mode):
        calls.append(fd)
        if len(calls) == 1:
            raise PermissionError(errno.EPERM, "Operation not permitted")
        real_fchmod(fd, mode)

    monkeypatch.setattr(privsep.os, "fchmod", _fchmod)
    with caplog.at_level(logging.INFO, logger="tt-device-mcp"):
        assert privsep.make_umd_locks_world_rw(str(tmp_path)) == [second.name]
    assert _mode(first) == 0o644 and _mode(second) == 0o666
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1 and first.name in warnings[0]


def test_a_missing_lock_dir_warns_and_returns_nothing(tmp_path, caplog):
    with caplog.at_level(logging.WARNING, logger="tt-device-mcp"):
        assert privsep.make_umd_locks_world_rw(str(tmp_path / "absent")) == []
    assert any("could not list" in r.getMessage() for r in caplog.records)


def test_the_default_dir_is_read_at_call_time(tmp_path, monkeypatch):
    lock = _lock(tmp_path, "A", 0o644)
    monkeypatch.setattr(privsep, "UMD_LOCK_DIR", str(tmp_path))
    assert privsep.make_umd_locks_world_rw() == [lock.name]


@pytest.mark.asyncio
async def test_the_runner_opens_the_lock_files_before_it_spawns_the_job(monkeypatch, clear_job_state):
    seen = []
    monkeypatch.setattr(srv, "make_umd_locks_world_rw", lambda: seen.append(srv.jobs["940"].pid))
    job, _, _, _ = await _run_one_job(monkeypatch, "940", privsep=True, scope_active=False)
    assert job.status is srv.JobStatus.COMPLETED
    assert seen == [None], "the lock files were not checked once, before the job's process existed"


@pytest.mark.asyncio
async def test_a_failure_in_the_lock_step_never_fails_the_job(monkeypatch, clear_job_state):
    def _boom():
        raise RuntimeError("unexpected")

    monkeypatch.setattr(srv, "make_umd_locks_world_rw", _boom)
    job, _, _, _ = await _run_one_job(monkeypatch, "941", privsep=True, scope_active=False)
    assert job.status is srv.JobStatus.COMPLETED
