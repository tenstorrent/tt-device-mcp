# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""The fabric-check wrapper's loss trail (spec 03 I125): the log of every failed run kept as
fabric-fail-<UTC stamp>.log beside last-run.log, the newest 20. No device is opened: the tool is a stand-in."""

import os
import re

import pytest

from tests.test_fabric_open_tool import run_wrapper

pytestmark = pytest.mark.xdist_group("forks")


def _out(tmp_path):
    return tmp_path / "cache" / "cluster_validation_logs"


def _kept(tmp_path):
    return sorted(_out(tmp_path).glob("fabric-fail-????????T??????Z.log"))


def test_a_passing_run_keeps_no_copy_and_ends_its_log_with_its_exit(tmp_path):
    r, _ = run_wrapper(tmp_path, "exit 0")
    assert r.returncode == 0, r.stderr
    assert _kept(tmp_path) == []
    assert (_out(tmp_path) / "last-run.log").read_text().splitlines()[-1].startswith("fabric-check: run exit 0 ")


def test_a_failed_run_copies_its_whole_log_beside_last_run_log(tmp_path):
    r, _ = run_wrapper(tmp_path, "echo tool-said-this\nexit 1")
    assert r.returncode == 1, r.stderr
    kept = _kept(tmp_path)
    assert len(kept) == 1 and re.fullmatch(r"fabric-fail-\d{8}T\d{6}Z\.log", kept[0].name), kept
    text = kept[0].read_text()
    assert text.startswith((_out(tmp_path) / "last-run.log").read_text()), "the whole log, exit line included"
    assert "fabric-check: run exit 1 " in text
    assert "tool-said-this" in text


def test_the_newest_20_copies_stay_and_only_older_files_of_that_pattern_go(tmp_path):
    out = _out(tmp_path)
    out.mkdir(parents=True)
    old = [out / f"fabric-fail-2026010{d}T0000{s:02d}Z.log" for d in range(1, 4) for s in range(10)]  # 30, all older
    for f in old:
        f.write_text("old\n")
    others = [
        out / "fabric-fail-notes.txt",
        out / "fabric-fail-notes.log",
        out / "other.log",
        out / "validator-history.log",
    ]
    for f in others:
        f.write_text("not ours\n")
    r, _ = run_wrapper(tmp_path, "exit 1")
    assert r.returncode == 1, r.stderr
    kept = _kept(tmp_path)
    assert len(kept) == 20
    assert kept == sorted(old)[-19:] + [k for k in kept if k not in old], "the 19 newest old ones and this run's"
    assert all(f.exists() for f in others), "files of any other name are never deleted"


def test_a_run_killed_with_no_exit_line_is_kept_by_the_next_run_with_the_output_it_left(tmp_path):
    out = _out(tmp_path)
    out.mkdir(parents=True)
    last = out / "last-run.log"
    last.write_text(
        "fabric-check: run started x\nfabric-check: step 2026-12-10T08:00:01Z open stage: fabric open started\n"
    )
    os.utime(last, (1796000000, 1796000000))
    (out / "open.out").write_text("BUSY chip 29\n")  # written after its last log line
    os.utime(out / "open.out", (1796000016, 1796000016))
    r, _ = run_wrapper(tmp_path, "exit 0")
    assert r.returncode == 0, r.stderr
    kept = _kept(tmp_path)
    assert [k.name for k in kept] == ["fabric-fail-20261130T005320Z.log"], "stamped with the killed log's own time"
    text = kept[0].read_text()
    assert "fabric open started" in text and "BUSY chip 29" in text
    assert "run exit 0" in last.read_text() and "BUSY chip 29" not in last.read_text(), "this run's log is its own"
