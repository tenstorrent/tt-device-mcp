# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""The fabric-check wrapper's loss trail (spec 03 I125): a 'traffic started' step line when the validator's
traffic round is launched, and the log of every failed run kept as fabric-fail-<UTC stamp>.log beside
last-run.log, the newest 20. No device is opened: the validator, the probe and the PCI tree are stand-ins."""

import os
import re

import pytest

from tests.test_fabric_partial_run import _wrapper
from tests.test_fabric_tray_dispatch import _pci_tree

pytestmark = pytest.mark.xdist_group("forks")

_RAMP = "Traffic start ramp: 32 chips in 4 trays interleaved, 1 per step, 100 ms gap, order 0,8,16,24, all launched after 3100 ms"


@pytest.fixture
def bus(tmp_path):
    return _pci_tree(tmp_path, [8, 8, 8, 8])[0]


def _out(tmp_path):
    return tmp_path / "cache" / "cluster_validation_logs"


def _kept(tmp_path):
    return sorted(_out(tmp_path).glob("fabric-fail-????????T??????Z.log"))


def test_the_traffic_launch_is_a_step_line_between_the_validators_start_and_end(tmp_path, bus):
    r, _, _ = _wrapper(tmp_path, bus, validator_body=f'echo "{_RAMP}"\nsleep 0.6')
    assert r.returncode == 0, r.stderr
    steps = re.findall(r"fabric-check: step \S+ (.*)", r.stderr)
    traffic = "validator stage: traffic started on every tray (32 chips in 4 trays interleaved, 1 per step, 100 ms gap, order 0,8,16,24, all launched after 3100 ms)"
    assert traffic in steps, r.stderr
    i = steps.index(traffic)
    assert steps[i - 1] == "validator stage: run_cluster_validation started on every tray"
    assert steps[i + 1].startswith("validator stage: run_cluster_validation ended")
    assert any(
        s.startswith("dispatch stage: dispatch started on tray") for s in steps
    ), "the per-tray dispatch lines stay"
    assert (
        "step " in (_out(tmp_path) / "last-run.log").read_text()
        and traffic in (_out(tmp_path) / "last-run.log").read_text()
    )


def test_a_run_whose_validator_launched_no_traffic_prints_no_traffic_step(tmp_path, bus):
    r, _, _ = _wrapper(tmp_path, bus)
    assert r.returncode == 0, r.stderr
    assert "traffic started" not in r.stderr


def test_a_passing_run_keeps_no_copy_and_ends_its_log_with_its_exit(tmp_path, bus):
    r, _, _ = _wrapper(tmp_path, bus)
    assert r.returncode == 0, r.stderr
    assert _kept(tmp_path) == []
    assert (_out(tmp_path) / "last-run.log").read_text().splitlines()[-1].startswith("fabric-check: run exit 0 ")


def test_a_partial_run_is_no_failure_and_keeps_no_copy(tmp_path, bus):
    r, _, _ = _wrapper(tmp_path, bus, "--stages", "validator")
    assert r.returncode == 79, r.stderr
    assert _kept(tmp_path) == []


@pytest.mark.parametrize("where", ["validator", "dispatch"])
def test_a_failed_run_copies_its_whole_log_beside_last_run_log(tmp_path, bus, where):
    kw = {"validator_rc": 1, "validator_body": "echo validator-said-this"} if where == "validator" else {"probe_rc": 1}
    r, _, _ = _wrapper(tmp_path, bus, **kw)
    assert r.returncode not in (0, 79), r.stderr
    kept = _kept(tmp_path)
    assert len(kept) == 1 and re.fullmatch(r"fabric-fail-\d{8}T\d{6}Z\.log", kept[0].name), kept
    text = kept[0].read_text()
    assert text.startswith((_out(tmp_path) / "last-run.log").read_text()), "the whole log, exit line included"
    assert f"fabric-check: run exit {r.returncode} " in text
    assert ("validator-said-this" if where == "validator" else "chip did not run the program") in text


def test_the_newest_20_copies_stay_and_only_older_files_of_that_pattern_go(tmp_path, bus):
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
    r, _, _ = _wrapper(tmp_path, bus, validator_rc=1)
    assert r.returncode not in (0, 79), r.stderr
    kept = _kept(tmp_path)
    assert len(kept) == 20
    assert kept == sorted(old)[-19:] + [k for k in kept if k not in old], "the 19 newest old ones and this run's"
    assert all(f.exists() for f in others), "files of any other name are never deleted"


def test_a_run_killed_with_no_exit_line_is_kept_by_the_next_run_with_the_output_it_left(tmp_path, bus):
    out = _out(tmp_path)
    out.mkdir(parents=True)
    last = out / "last-run.log"
    last.write_text(
        "fabric-check: run started x\nfabric-check: step 2026-12-10T08:00:01Z run_cluster_validation started\n"
    )
    os.utime(last, (1796000000, 1796000000))
    (out / "validator.out").write_text(f"{_RAMP}\nBUSY chip 29\n")  # written after its last log line
    os.utime(out / "validator.out", (1796000016, 1796000016))
    r, _, _ = _wrapper(tmp_path, bus)
    assert r.returncode == 0, r.stderr
    kept = _kept(tmp_path)
    assert [k.name for k in kept] == ["fabric-fail-20261130T005320Z.log"], "stamped with the killed log's own time"
    text = kept[0].read_text()
    assert "run_cluster_validation started" in text and "BUSY chip 29" in text
    assert "run exit 0" in last.read_text() and "BUSY chip 29" not in last.read_text(), "this run's log is its own"
