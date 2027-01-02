# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Spec 08 I34: the updater rolls a build back when the broker, after an update restart onto a healthy device,
asks for it (spec 03 I129), and does not apply the failing head again until the branch moves past it.

Each lap runs the script's own lines against a real git clone, as the other autoupdate tests do.
"""

import pytest

from tests.test_deploy_autoupdate_no_restart import (  # noqa: F401 - fixtures
    _HELD,
    _base_clone,
    _git,
    _head,
    _installed,
    _lap,
    _push,
    _restarts,
    _window_only,
    box,
)

pytestmark = pytest.mark.xdist_group("forks")

_SRC = {"src/tt_device_mcp/server.py": "x = 2\n"}


def _root(box):  # noqa: F811
    return box["tmp"] / "root"


def _bad_install(box):  # noqa: F811
    """A box whose broker restarted onto a bad build: `bad` is installed, the build before it is recorded."""
    bad = _push(box, _SRC)
    _git(box["clone"], "reset", "-q", "--hard", bad)
    root = _root(box)
    (root / "installed.sha").write_text(bad + "\n")
    (root / "previous.sha").write_text(box["installed"] + "\n")
    return bad


def test_a_restarting_apply_records_the_build_it_replaces(box):  # noqa: F811
    new = _push(box, _SRC)
    done, lines, _ = _lap(box, new)
    assert done.returncode == 0, done.stderr
    assert len(_restarts(lines)) == 1, lines
    assert (_root(box) / "previous.sha").read_text().strip() == box["installed"]
    assert _installed(box) == new
    assert not (_root(box) / "bad-head").exists()


def test_a_no_restart_apply_leaves_the_recorded_build_alone(box):  # noqa: F811
    (_root(box) / "previous.sha").write_text("a" * 40 + "\n")
    new = _push(box, {"README.md": "docs\n"})
    done, lines, _ = _lap(box, new)
    assert done.returncode == 0, done.stderr
    assert _restarts(lines) == [], lines
    assert (_root(box) / "previous.sha").read_text().strip() == "a" * 40


def test_a_rollback_request_reinstalls_the_previous_build_at_once(box):  # noqa: F811
    bad = _bad_install(box)
    root = _root(box)
    (root / "rollback-request").write_text(bad + "\n")
    # Inside the rate limit and the recovery deferral, with a job queued behind the hold: none of them waits.
    (root / "last-apply").write_text("9990\n")
    (box["tmp"] / "logs" / "queued" / "1.json").write_text("{}")
    done, lines, events = _lap(box, bad, now=10_000, health=_HELD)
    assert done.returncode == 0, done.stderr
    assert len(_restarts(lines)) == 1, lines
    assert "rolling back" in done.stderr, done.stderr
    assert _installed(box) == box["installed"] == _head(box)
    assert (root / "bad-head").read_text().strip() == bad
    assert (root / "previous.sha").read_text().strip() == box["installed"]
    assert not (root / "rollback-request").exists()
    assert (root / "last-apply").read_text().strip() == "10000", "the restart is stamped like any apply"
    assert [e["kind"] for e in events] == ["autoupdate_apply"]
    assert events[0]["from_sha"] == bad and events[0]["to_sha"] == box["installed"]


def test_the_failing_head_is_not_applied_again_until_the_branch_moves_past_it(box):  # noqa: F811
    bad = _bad_install(box)
    root = _root(box)
    (root / "rollback-request").write_text(bad + "\n")
    done, lines, _ = _lap(box, bad, now=10_000, health=_HELD)
    assert len(_restarts(lines)) == 1, done.stderr
    # The branch still sits on the bad head: every later lap leaves it alone.
    for now in (10_060, 20_000, 90_000):
        done, lines, _ = _lap(box, bad, now=now)
        assert done.returncode == 0 and lines == [], (done.stderr, lines)
        assert "waiting for the branch to move past it" in done.stderr
        assert _installed(box) == box["installed"]
        assert (root / "bad-head").read_text().strip() == bad
    # The branch moves on: the mark goes and the new head applies as any update does.
    fixed = _push(box, {"src/tt_device_mcp/server.py": "x = 3\n"})
    done, lines, _ = _lap(box, fixed, now=100_000)
    assert done.returncode == 0, done.stderr
    assert len(_restarts(lines)) == 1, lines
    assert _installed(box) == fixed
    assert not (root / "bad-head").exists()


def test_a_request_that_names_another_build_is_dropped(box):  # noqa: F811
    root = _root(box)
    (root / "previous.sha").write_text("b" * 40 + "\n")
    (root / "rollback-request").write_text("c" * 40 + "\n")
    done, lines, _ = _lap(box, box["installed"])
    assert done.returncode == 0 and lines == [], (done.stderr, lines)
    assert not (root / "rollback-request").exists()
    assert not (root / "bad-head").exists()


@pytest.mark.parametrize("previous", [None, "not-a-sha", "d" * 40])
def test_a_request_with_no_usable_previous_build_restarts_nothing(box, previous):  # noqa: F811
    bad = _push(box, _SRC)
    root = _root(box)
    (root / "installed.sha").write_text(bad + "\n")
    if previous:
        (root / "previous.sha").write_text(previous + "\n")
    (root / "rollback-request").write_text(bad + "\n")
    done, lines, _ = _lap(box, bad, health=_HELD)
    assert done.returncode == 0, done.stderr
    assert _restarts(lines) == [], lines
    assert _installed(box) == bad
    assert not (root / "rollback-request").exists()
    assert "no usable previous build" in done.stderr


def test_a_running_job_still_defers_a_rollback(box):  # noqa: F811
    bad = _bad_install(box)
    (_root(box) / "rollback-request").write_text(bad + "\n")
    done, lines, _ = _lap(box, bad, health=_HELD, job_polls=1000)
    assert _restarts(lines) == [], lines
    assert _installed(box) == bad, "a rollback over a running job would break it"
    assert not (_root(box) / "bad-head").exists()


def test_window_only_a_rollback_waits_for_the_window(box):  # noqa: F811
    """Spec 08 I24: a rollback restarts the broker too. The request stays, and the lap inside the window does it,
    without asking the idle command: the device is held, so nothing works on it."""
    bad = _bad_install(box)
    root = _root(box)
    (root / "rollback-request").write_text(bad + "\n")
    done, lines, _ = _lap(box, bad, health=_HELD, stand_ins=_window_only(box["tmp"], window=False))
    assert done.returncode == 0 and lines == [], (done.stderr, lines)
    assert "outside the owner's update window" in done.stderr, done.stderr
    assert _installed(box) == bad and (root / "rollback-request").exists() and not (root / "bad-head").exists()
    done, lines, _ = _lap(box, bad, health=_HELD, stand_ins=_window_only(box["tmp"], window=True, idle_cmd="false"))
    assert len(_restarts(lines)) == 1 and _installed(box) == box["installed"], (done.stderr, lines)
