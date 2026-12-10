# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""A fabric pass never reopens the chips within seconds of their last close, and a killed pass shows its step (03 I120).

The broker's first pass after a start waits out a gap counted from the last start-up close; the wrapper idles a short
gap between its validator and dispatch stages and between trays, inside the dispatch stage's shared cap; each wrapper
stage prints a UTC-timestamped line and the tt-metal binaries run line-buffered. The wrapper runs against stand-in
binaries and a PCI tree: no device is opened.
"""

import asyncio
import re
import subprocess
import time
from datetime import datetime, timedelta

import pytest

from tests import test_fabric_killed_by_dead_chip as _killed
from tests.conftest import fsm_dirty
from tests.test_fabric_tray_dispatch import _SCRIPT, _pci_tree
from tt_device_mcp import server as srv
from tt_device_mcp.health.monitor import FABRIC_KILLED_BY_ISOLATION
from tt_device_mcp.health.monitors import fabric, pci
from tt_device_mcp.health.post_reset import (
    DEVICE_CLOSE_CLOCK,
    FABRIC_START_SETTLE_ENV,
    DeviceCloseClock,
    FabricDebt,
    fabric_start_settle_sec,
)

fab = _killed.fab  # the killed-pass fixture, shared
_REAL_SLEEP = asyncio.sleep


@pytest.fixture(autouse=True)
def _fresh_clock():
    DEVICE_CLOSE_CLOCK.last_close, DEVICE_CLOSE_CLOCK.armed = 0.0, False
    yield
    DEVICE_CLOSE_CLOCK.last_close, DEVICE_CLOSE_CLOCK.armed = 0.0, False


# ---- the clock: the wait counts from the last close ----


@pytest.mark.parametrize(
    "armed,last_close,gap,now,want",
    [
        (True, 100.0, 60.0, 105.0, 55.0),  # closed 5 s ago: the rest of the gap
        (True, 100.0, 60.0, 130.0, 30.0),
        (True, 100.0, 60.0, 160.0, 0.0),  # idle exactly the gap
        (True, 100.0, 60.0, 400.0, 0.0),  # idle much longer: nothing added
        (True, 100.0, 0.0, 101.0, 0.0),  # gap 0 turns the wait off
        (True, 0.0, 60.0, 101.0, 0.0),  # nothing closed yet: nothing to count from
        (False, 100.0, 60.0, 101.0, 0.0),  # already spent (or never armed)
    ],
)
def test_the_startup_wait_counts_from_the_last_close(armed, last_close, gap, now, want):
    clock = DeviceCloseClock()
    clock.last_close, clock.armed = last_close, armed
    assert clock.startup_wait_left(gap, now=now) == want


def test_a_close_moves_the_wait_and_spend_ends_it():
    clock = DeviceCloseClock()
    clock.arm()
    clock.note_close()
    assert 59.0 < clock.startup_wait_left(60.0) <= 60.0
    clock.spend()
    assert clock.startup_wait_left(60.0) == 0.0


@pytest.mark.parametrize(
    "raw,want",
    [
        (None, 60.0),
        ("", 60.0),
        ("15", 15.0),
        ("0", 0.0),
        ("-3", 0.0),
        ("soon", 60.0),
    ],
)
def test_the_startup_gap_is_60s_and_env_overridable(monkeypatch, raw, want):
    monkeypatch.delenv(FABRIC_START_SETTLE_ENV, raising=False)
    if raw is not None:
        monkeypatch.setenv(FABRIC_START_SETTLE_ENV, raw)
    assert fabric_start_settle_sec() == want


# ---- the broker: the first pass waits, in the check's reader quiesce, then is spent ----


def _rig(monkeypatch, tmp_path, *, chips=32):
    """The real monitor entry (verify_fabric_health) with the pass itself stubbed; records each sleep and the order of
    the wait, the pass and the reader quiesce."""
    for i in range(chips):
        (tmp_path / str(i)).write_text("")
    monkeypatch.setattr(srv, "TT_DEV_DIR", str(tmp_path))
    monkeypatch.setenv("TT_DEVICE_MCP_FABRIC_CHECK_CMD", "true")
    monkeypatch.delenv(FABRIC_START_SETTLE_ENV, raising=False)
    monkeypatch.setattr(srv, "POST_RESET_SETTLE_SLICE_SEC", 5.0)
    seen = {"sleeps": [], "order": [], "events": []}

    def health_event(name, **kw):
        seen["events"].append((name, kw))

    monkeypatch.setattr(srv, "health_event", health_event)

    async def sleep(sec, *a, **k):
        if sec >= 1:
            seen["sleeps"].append(sec)
            return None
        return await _REAL_SLEEP(sec, *a, **k)

    monkeypatch.setattr(srv.asyncio, "sleep", sleep)

    async def timed(timeout_sec, **kw):
        seen["order"].append("pass")
        return True, "links healthy"

    monkeypatch.setattr(srv.health_monitor, "_verify_fabric_health_timed", timed)
    return seen


def _closed_ago(sec):
    DEVICE_CLOSE_CLOCK.last_close = srv.time.monotonic() - sec
    DEVICE_CLOSE_CLOCK.arm()


@pytest.mark.asyncio
async def test_the_first_pass_waits_the_rest_of_the_gap_since_the_last_close(monkeypatch, tmp_path):
    seen = _rig(monkeypatch, tmp_path)
    _closed_ago(20)
    assert await srv.health_monitor.verify_fabric_health(180.0) == (True, "links healthy")
    assert 39.0 <= sum(seen["sleeps"]) <= 40.0, "60 s gap, 20 s already idle"
    assert all(s <= 5.0 for s in seen["sleeps"])
    assert seen["order"] == ["pass"]
    assert [e[0] for e in seen["events"]] == ["fabric_start_settle"]


@pytest.mark.asyncio
@pytest.mark.parametrize("idle", [60, 600])
async def test_a_start_already_idle_the_gap_waits_for_nothing(monkeypatch, tmp_path, idle):
    seen = _rig(monkeypatch, tmp_path)
    _closed_ago(idle)
    assert await srv.health_monitor.verify_fabric_health(180.0) == (True, "links healthy")
    assert seen["sleeps"] == [] and seen["order"] == ["pass"]


@pytest.mark.asyncio
async def test_the_wait_is_spent_by_the_first_pass(monkeypatch, tmp_path):
    seen = _rig(monkeypatch, tmp_path)
    _closed_ago(1)
    await srv.health_monitor.verify_fabric_health(180.0)
    assert sum(seen["sleeps"]) > 50
    seen["sleeps"].clear()
    DEVICE_CLOSE_CLOCK.note_close()  # a later close (a job's snapshot) never owes it again
    await srv.health_monitor.verify_fabric_health(180.0)
    assert seen["sleeps"] == [] and not DEVICE_CLOSE_CLOCK.armed


@pytest.mark.asyncio
async def test_no_wait_where_no_pass_is_to_spawn_and_none_when_off(monkeypatch, tmp_path):
    seen = _rig(monkeypatch, tmp_path)
    monkeypatch.setenv(FABRIC_START_SETTLE_ENV, "0")
    _closed_ago(1)
    await srv.health_monitor.verify_fabric_health(180.0)
    assert seen["sleeps"] == []
    monkeypatch.delenv(FABRIC_START_SETTLE_ENV)
    monkeypatch.delenv("TT_DEVICE_MCP_FABRIC_CHECK_CMD")
    monkeypatch.setattr(fabric, "validator_missing", lambda: "no validator here")
    _closed_ago(1)
    await srv.health_monitor.verify_fabric_health(180.0)
    assert seen["sleeps"] == [], "a host that cannot spawn a pass is not made to wait"


@pytest.mark.asyncio
@pytest.mark.parametrize("hold_age,want", [(0.0, 59.0), (570.0, 30.0)])
async def test_the_wait_never_runs_past_the_hold_bound(monkeypatch, tmp_path, hold_age, want):
    seen = _rig(monkeypatch, tmp_path)
    fsm_dirty(srv, "chip 3 off the bus", why="heartbeat")
    since = (datetime.now() - timedelta(seconds=hold_age)).isoformat()
    monkeypatch.setattr(srv, "device_hold_episode_since", since)
    monkeypatch.setattr(srv, "_hold_bound_sec", lambda: 600.0)
    _closed_ago(1)
    await srv.health_monitor.verify_fabric_health(180.0)
    assert want - 1 <= sum(seen["sleeps"]) <= want + 1


@pytest.mark.asyncio
async def test_a_chip_leaving_the_bus_ends_the_wait(monkeypatch, tmp_path):
    seen = _rig(monkeypatch, tmp_path)
    gate_sleep = srv.asyncio.sleep

    async def sleep(sec, *a, **k):
        if sec >= 1 and len(seen["sleeps"]) == 1:
            (tmp_path / "7").unlink()
        return await gate_sleep(sec, *a, **k)

    monkeypatch.setattr(srv.asyncio, "sleep", sleep)
    _closed_ago(1)
    await srv.health_monitor.verify_fabric_health(180.0)
    assert seen["sleeps"] == [5.0, 5.0]
    assert [e[0] for e in seen["events"]] == ["fabric_start_settle", "fabric_start_settle_ended"]
    assert seen["events"][1][1]["off_bus"] == 1 and seen["order"] == ["pass"]


def test_a_real_reset_spends_the_start_gap_and_a_broker_start_does_not():
    debt = FabricDebt()
    DEVICE_CLOSE_CLOCK.arm()
    debt.note_reset("broker start", at=0.0, journal=lambda *a, **k: None)
    assert DEVICE_CLOSE_CLOCK.armed
    debt.note_reset("tt-smi -r", journal=lambda *a, **k: None)
    assert not DEVICE_CLOSE_CLOCK.armed, "a pass after a reset waits only for the reset's own settle"


@pytest.mark.asyncio
async def test_a_chip_off_the_bus_after_the_wait_refuses_the_pass(monkeypatch, tmp_path):
    seen = _rig(monkeypatch, tmp_path)
    reads = iter([[], ["0000:41:00.0"]])  # on the bus before the wait, gone after it
    monkeypatch.setattr(pci, "chips_off_bus", lambda: next(reads))
    _closed_ago(1)
    ok, detail = await srv.health_monitor.verify_fabric_health(180.0)
    assert ok is False and "off the bus" in detail
    assert sum(seen["sleeps"]) > 50 and seen["order"] == [], "the pass is not run over the chip that left"
    assert not DEVICE_CLOSE_CLOCK.armed


# ---- the wrapper: gaps between stages and trays, step lines, line-buffered runs ----


# Sleeps until ~30 ms before the next whole wall-clock second, where bash's $SECONDS ticks, so the run closes the
# chips just before the wrapper's whole-second clock moves on.
_BEFORE_TICK = "n=$(date +%s%N); n=$(((1970000000 - n % 1000000000) % 1000000000)); sleep 0.$(printf %09d $n)\n"


def _wrapper(tmp_path, bus, *, with_stdbuf=True, close_before_tick=False, scripts=None, **env_extra):
    """The wrapper with stand-in validator and probe that stamp their start and end (epoch ms) into one file.

    close_before_tick: each run ends just before the wrapper's whole-second clock ticks, so a gap counted in whole
    seconds would read a second already idle and come out a second short. scripts: {tag: full script text} replacing a
    stand-in.
    """
    root = tmp_path / "root"
    root.mkdir()
    stamps = tmp_path / "stamps"
    stdbuf_seen = tmp_path / "stdbuf-seen"
    bindir = tmp_path / "bin"
    bindir.mkdir()
    if with_stdbuf:
        stdbuf = bindir / "stdbuf"
        stdbuf.write_text(f'#!/bin/sh\necho "$@" >>"{stdbuf_seen}"\nshift 2\nexec "$@"\n')
        stdbuf.chmod(0o755)
    for name, tag in (("run_cluster_validation", "validator"), ("distributed_program_dispatch", "dispatch")):
        f = tmp_path / name
        f.write_text(
            "#!/bin/bash\n"
            f'echo "{tag} start $(date +%s%3N)" >>"{stamps}"\n'
            f'readlink /proc/$$/fd/1 >>"{stamps}.out"\n'
            "sleep 0.3\n"
            + (_BEFORE_TICK if close_before_tick else "")
            + f'echo "{tag} end $(date +%s%3N)" >>"{stamps}"\n'
        )
        if scripts and tag in scripts:
            f.write_text(scripts[tag].replace("STAMPS", str(stamps)))
        f.chmod(0o755)
    env = {
        "PATH": f"{bindir}:/usr/local/bin:/usr/bin:/bin" if with_stdbuf else "/usr/local/bin:/usr/bin:/bin",
        "TTDEV_FABRIC_BIN": str(tmp_path / "run_cluster_validation"),
        "TTDEV_FABRIC_RUNTIME_ROOT": str(root),
        "TTDEV_FABRIC_CACHE": str(tmp_path / "cache"),
        "TTDEV_DISPATCH_BIN": str(tmp_path / "distributed_program_dispatch"),
        "TTDEV_PCI_DEVICES_DIR": str(bus),
        "TTDEV_HUGEPAGES_1G_NR": str(tmp_path / "no-pool"),
        **env_extra,
    }
    r = subprocess.run(["bash", str(_SCRIPT)], env=env, capture_output=True, text=True, timeout=60)
    rows = [ln.split() for ln in stamps.read_text().splitlines()] if stamps.exists() else []
    return r, [(t, k, int(ms) / 1000.0) for t, k, ms in rows], stdbuf_seen


def _gaps(rows):
    """Seconds from each run's end to the next run's start."""
    return [round(b[2] - a[2], 2) for a, b in zip(rows, rows[1:]) if a[1] == "end" and b[1] == "start"]


def test_the_wrapper_idles_between_the_validator_and_each_tray(tmp_path):
    bus, _ = _pci_tree(tmp_path, [8, 8, 8, 8])
    r, rows, _ = _wrapper(tmp_path, bus, TTDEV_FABRIC_STAGE_GAP_SEC="2", TTDEV_FABRIC_TRAY_GAP_SEC="1")
    assert r.returncode == 0, r.stderr
    gaps = _gaps(rows)
    assert [t for t, k, _ in rows if k == "start"] == ["validator"] + ["dispatch"] * 4
    assert len(gaps) == 4
    assert gaps[0] >= 1.9, "the dispatch stage opens the chips only after the stage gap"
    assert all(g >= 0.9 for g in gaps[1:]), "each tray waits after the one before"


def test_a_gap_is_counted_from_the_close_not_the_whole_second(tmp_path):
    bus, _ = _pci_tree(tmp_path, [8, 8])
    r, rows, _ = _wrapper(
        tmp_path,
        bus,
        close_before_tick=True,
        TTDEV_FABRIC_STAGE_GAP_SEC="2",
        TTDEV_FABRIC_TRAY_GAP_SEC="1",
        TTDEV_FABRIC_RAMP_GAP_MS="20",  # the wrapper sees a tray's close within the margin before the tick
    )
    assert r.returncode == 0, r.stderr
    gaps = _gaps(rows)
    assert len(gaps) == 2 and gaps[0] >= 1.9 and gaps[1] >= 0.9, gaps


def test_a_zero_gap_waits_for_nothing(tmp_path):
    bus, _ = _pci_tree(tmp_path, [8, 8])
    r, rows, _ = _wrapper(tmp_path, bus, TTDEV_FABRIC_STAGE_GAP_SEC="0", TTDEV_FABRIC_TRAY_GAP_SEC="0")
    assert r.returncode == 0, r.stderr
    assert all(g < 0.9 for g in _gaps(rows))
    assert "settling" not in r.stderr


def test_a_non_numeric_gap_reads_as_the_default(tmp_path):
    bus, _ = _pci_tree(tmp_path, [])
    r, rows, _ = _wrapper(tmp_path, bus, TTDEV_FABRIC_STAGE_GAP_SEC="soon")
    assert r.returncode == 0, r.stderr
    assert 0.9 <= _gaps(rows)[0] <= 3.0 and "settling 1s before the dispatch stage" in r.stderr


def test_the_gaps_never_run_past_the_dispatch_cap(tmp_path):
    bus, _ = _pci_tree(tmp_path, [8, 8, 8, 8])
    r, rows, _ = _wrapper(
        tmp_path, bus, TTDEV_FABRIC_STAGE_GAP_SEC="30", TTDEV_FABRIC_TRAY_GAP_SEC="30", TTDEV_DISPATCH_TIMEOUT="3"
    )
    dispatch = [x for x in rows if x[0] == "dispatch"]
    assert dispatch == [] or dispatch[-1][2] - rows[0][2] < 8, "30 s gaps are cut to the 3 s cap"
    assert r.returncode == 77 and "dispatch probe hit its 3s cap" in r.stderr


def test_the_dispatch_cap_is_counted_from_its_start_not_the_whole_second(tmp_path):
    bus, _ = _pci_tree(tmp_path, [8, 8])
    # The cap is set just after a whole second ticks; the first tray ends well before a later tick, so the hanging
    # second tray starts a whole counted second late. A cap counted in whole seconds then runs almost a second over.
    until_tick = "n=$(date +%s%N); n=$(((1000000000 + {} - n % 1000000000) % 1000000000)); sleep 0.$(printf %09d $n)\n"
    scripts = {
        "validator": "#!/bin/bash\n" + until_tick.format(20000000),
        "dispatch": (
            "#!/bin/bash\n"
            'echo "dispatch start $(date +%s%3N)" >>STAMPS\n'
            f'n=$(cat "{tmp_path}/count" 2>/dev/null || echo 0); echo $((n + 1)) >"{tmp_path}/count"\n'
            '[ "$n" -eq 0 ] || exec sleep 30\n'
            "sleep 1\n" + until_tick.format(850000000)
        ),
    }
    r, rows, _ = _wrapper(
        tmp_path,
        bus,
        scripts=scripts,
        TTDEV_FABRIC_STAGE_GAP_SEC="0",
        TTDEV_FABRIC_TRAY_GAP_SEC="0",
        TTDEV_DISPATCH_TIMEOUT="4",
    )
    ended = time.time()
    assert r.returncode == 77 and "dispatch probe hit its 4s cap" in r.stderr, r.stderr
    first_start = next(t for tag, kind, t in rows if tag == "dispatch")
    assert ended - first_start < 4.4, "the cap holds to the fraction of a second"


def test_each_stage_prints_a_utc_timestamped_step_line(tmp_path):
    bus, bdfs = _pci_tree(tmp_path, [8, 8])
    r, _, _ = _wrapper(tmp_path, bus, TTDEV_FABRIC_STAGE_GAP_SEC="0", TTDEV_FABRIC_TRAY_GAP_SEC="0")
    assert r.returncode == 0, r.stderr
    steps = re.findall(r"^fabric-check: step (\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ) (.+)$", r.stderr, re.MULTILINE)
    assert [s[1] for s in steps] == [
        "validator stage: run_cluster_validation started on every tray",
        "validator stage: run_cluster_validation ended on every tray (exit 0)",
        *[
            line
            for root in sorted(bdfs)
            for line in (
                f"dispatch stage: dispatch started on tray {root}",
                f"dispatch stage: dispatch ended on tray {root} (exit 0)",
            )
        ],
    ]
    last = sorted(bdfs)[-1]
    assert fabric.last_step(r.stderr) == f"dispatch stage: dispatch ended on tray {last} (exit 0) at {steps[-1][0]}"
    assert fabric.step_stage_tray(fabric.last_step(r.stderr)) == ("dispatch", last)
    assert "dispatch OK: every chip ran a program (2 trays one at a time)" in r.stderr


def test_the_whole_mesh_path_prints_its_steps_too(tmp_path):
    bus, _ = _pci_tree(tmp_path, [8])
    r, _, _ = _wrapper(tmp_path, bus, TTDEV_FABRIC_STAGE_GAP_SEC="0")
    assert r.returncode == 0, r.stderr
    got = [s[1] for s in re.findall(r"^fabric-check: step (\S+) (.+)$", r.stderr, re.MULTILINE)]
    assert got[-2:] == [
        "dispatch stage: dispatch started (whole mesh)",
        "dispatch stage: dispatch ended (whole mesh, exit 0)",
    ]


def test_the_tt_metal_binaries_run_line_buffered_where_stdbuf_exists(tmp_path):
    bus, _ = _pci_tree(tmp_path, [8, 8])
    r, rows, seen = _wrapper(tmp_path, bus, TTDEV_FABRIC_STAGE_GAP_SEC="0", TTDEV_FABRIC_TRAY_GAP_SEC="0")
    assert r.returncode == 0, r.stderr
    lines = seen.read_text().splitlines()
    ran = [ln.split()[2].rsplit("/", 1)[1] for ln in lines]
    assert ran == ["run_cluster_validation"] + ["distributed_program_dispatch"] * 2
    assert all(ln.startswith("-oL -eL ") for ln in lines)


def test_a_tool_run_writes_its_output_to_a_fixed_file_a_kill_leaves_behind(tmp_path):
    bus, _ = _pci_tree(tmp_path, [8])
    r, _, _ = _wrapper(tmp_path, bus, TTDEV_FABRIC_STAGE_GAP_SEC="0")
    assert r.returncode == 0, r.stderr
    logs = tmp_path / "cache" / "cluster_validation_logs"
    outs = (tmp_path / "stamps.out").read_text().split()
    assert outs == [str(logs / "validator.out"), str(logs / "dispatch.out")]


# ---- a killed pass names its last step ----


def test_last_step_reads_the_newest_step_line_and_nothing_else():
    text = (
        "fabric-check: step 2026-01-02T03:04:05Z run_cluster_validation started\n"
        "noise: step 2026-01-02T03:04:06Z not a wrapper line\n"
        "fabric-check: step 2026-01-02T03:04:09Z dispatch started on tray pci0000:40\n"
        "fabric-check: dispatch on tray pci0000:40: 0000:41:00.0\n"
    )
    assert fabric.last_step(text) == "dispatch started on tray pci0000:40 at 2026-01-02T03:04:09Z"
    assert fabric.last_step("") == fabric.last_step("fabric-check: no steps here") == ""


@pytest.mark.asyncio
@pytest.mark.parametrize("steps", [True, False], ids=["with-steps", "no-steps"])
async def test_the_killed_pass_detail_names_the_last_step_it_saw(fab, steps):
    m, state = fab
    if steps:
        state["text"] = (
            "fabric-check: step 2026-01-02T03:04:05Z run_cluster_validation ended (exit 0)\n"
            "fabric-check: step 2026-01-02T03:04:09Z dispatch started on tray pci0000:40\n"
        )
    ok, detail = await m.verify_fabric_health(60)
    assert ok is None and detail.startswith(FABRIC_KILLED_BY_ISOLATION)
    if steps:
        assert "(last step: dispatch started on tray pci0000:40 at 2026-01-02T03:04:09Z)" in detail
    else:
        assert "last step" not in detail
