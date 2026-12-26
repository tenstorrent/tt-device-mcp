# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Spec 03 I131: outside a reset, a chip whose link trained down to 2.5 GT/s and whose ARC heartbeat stopped is
contained by the dead-chip watch like a dropped link: removed, the device held, the bounded recovery after.

The link speed is read at the port above the chip (a fake sysfs tree), the heartbeat from the sampler's ring, and the
tt-kmd lines from a fake kernel log. No device is touched and no process is spawned: the remove and every signal are
stubbed by the valve fixture.
"""

import time
from collections import deque
from types import SimpleNamespace

import pytest

from tests.test_aer_check_stop import _sig
from tests.test_deadchip_detach_before_kill import valve  # noqa: F401 - the fixture
from tests.test_offbus_early_watch import _Clock
from tt_device_mcp import job_reap, telemetry
from tt_device_mcp import server as srv
from tt_device_mcp.fsm import ServerState
from tt_device_mcp.health import chip_state, read_health_events
from tt_device_mcp.health.monitors import hostpci, pci
from tt_device_mcp.health.post_reset import FABRIC_DEBT
from tt_device_mcp.telemetry import RESET_EXCUSE_SEC, SLOW_LINK_REASON, CheckAerWatch, _host_resets

# Chip 13 sits below root port 00:01.1, chip 14 below 00:01.2 (tests.test_aer_check_stop.PATHS).
EP = {"13": "0000:02:00.0", "14": "0000:03:00.0"}
PORT = {"13": "0000:00:01.1", "14": "0000:00:01.2"}
KMD_LINE = "Dec 14 08:20:01 host kernel: tenstorrent 0000:02:00.0: Failed to send ARC message for A0 state\n"
KMD_POWER = "Dec 14 08:20:01 host kernel: tenstorrent 0000:02:00.0: Failed to set initial power state: -5\n"


def _link(root, chip, speed, port_max="32.0 GT/s PCIe", device="0xb140", chip_speed=None):
    ep, port = root / EP[chip], root / PORT[chip]
    ep.mkdir(exist_ok=True)
    port.mkdir(exist_ok=True)
    (ep / "device").write_text(device + "\n")
    (port / "current_link_speed").write_text(speed + "\n")
    (port / "max_link_speed").write_text(port_max + "\n")
    if chip_speed is not None:
        (ep / "current_link_speed").write_text(chip_speed + "\n")


@pytest.fixture
def rig(valve, monkeypatch, tmp_path):  # noqa: F811
    """A watch on a fake clock over the real server deps and the valve's stubs, both chips at full speed, beats
    advancing, an empty kernel log and no step ended yet."""
    log, _detach_ok = valve
    clock = _Clock()
    w = CheckAerWatch(srv._recovery_deps, srv.recovery_mechanism, srv.sampler)
    w._clock = clock
    monkeypatch.setattr(srv.recovery_mechanism, "reset_in_flight", False)
    monkeypatch.setattr(srv.sampler, "scope_seen", False)
    monkeypatch.setattr(srv.sampler, "ring", deque(maxlen=8))
    monkeypatch.setattr(srv.sampler, "loop", None)
    monkeypatch.setattr(srv.sampler, "aer_containment", None)
    monkeypatch.setattr(FABRIC_DEBT, "owed", "")
    monkeypatch.setattr(FABRIC_DEBT, "runs_here", lambda expected: True)
    monkeypatch.setattr(chip_state, "step_ended_at", lambda: None)
    monkeypatch.setattr(pci, "PCI_DEVICES_DIR", tmp_path)
    monkeypatch.setattr(srv, "link_signals", lambda: _sig(0))
    for chip in EP:
        _link(tmp_path, chip, "32.0 GT/s PCIe")
    klog = [""]
    reads = []
    w.kernel_log_since = lambda since: reads.append(since) or klog[0]
    w.link_baseline = lambda: {}
    w.root, w.klog, w.klog_reads, w.clock = tmp_path, klog, reads, clock
    return w, log


def _beats(chip13, chip14=None, age=0.0):
    """Sampler rows, oldest first: chip 13's heartbeats as given, chip 14's always advancing."""
    for n, beat in enumerate(chip13):
        srv.sampler.ring.append(
            {
                "ts": time.time() - age - len(chip13) + n,
                "chips": {"13": [beat], "14": [500 + n if chip14 is None else chip14]},
            }
        )


def _tick(w):
    w.clock.t += 1
    return w.poll_once()


def _contained(log, chip="13"):
    assert ("detach", chip) in log, f"chip {chip} is removed: {log}"
    assert chip_state.is_lost(chip), "no poll reads the chip again"
    assert srv.fsm.state is not ServerState.HEALTHY, "the whole device is held"
    assert srv._hold_lift_unproven(), "only a later passing full check with fabric lifts the hold"
    assert FABRIC_DEBT.owed, "a full check with fabric is owed"


def _not_contained(log):
    assert not [e for e in log if e[0] == "detach"], f"nothing is removed: {log}"
    assert not chip_state.is_lost("13")


@pytest.mark.parametrize(
    "beats",
    [[100, 101, 101], [100, None, None]],
    ids=["heartbeat_frozen", "heartbeat_not_read"],
)
def test_a_gen1_link_whose_heartbeat_stopped_is_contained(rig, beats):
    w, log = rig
    _link(w.root, "13", "2.5 GT/s PCIe")
    _beats(beats)
    trigger = _tick(w)
    assert trigger and trigger.startswith(SLOW_LINK_REASON) and "13" in trigger and "2.5 GT/s" in trigger, trigger
    _contained(log)
    assert ("detach", "14") not in log, "the full-speed chip stays"
    assert read_health_events(kinds={"chip_contained"})[-1]["chips"] == ["13"]


@pytest.mark.parametrize(
    "speed, bank, why",
    [
        ("16.0 GT/s PCIe", None, "16 GT/s (expected 32 GT/s)"),
        ("8.0 GT/s PCIe", {"speed_cap": 32.0, "speed": 32.0}, "8 GT/s (32 GT/s on an earlier passing check)"),
    ],
    ids=["below_the_ports_cap", "below_its_banked_speed"],
)
def test_a_slow_link_above_gen1_whose_heartbeat_stopped_is_logged_once_and_not_contained(rig, speed, bank, why):
    """Links that train below the port's cap by design would all read slow: only Gen1 is the trigger."""
    w, log = rig
    _link(w.root, "13", speed)
    if bank:
        w.link_baseline = lambda: {EP["13"]: {"port": PORT["13"], "speed_target": None, **bank}}
    _beats([7, 7, 7])
    w.klog[0] = KMD_LINE
    assert _tick(w) is None
    assert _tick(w) is None
    _not_contained(log)
    rows = read_health_events(kinds={"chip_link_slow"})
    assert len(rows) == 1 and rows[0]["why"] == {"13": why} and rows[0]["contained"] is False, rows


def test_a_gen1_link_whose_heartbeat_samples_are_stale_is_not_contained(rig):
    """The sampler stopped filling the ring: two frozen samples from minutes ago say nothing about the ARC now."""
    w, log = rig
    _link(w.root, "13", "2.5 GT/s PCIe")
    _beats([100, 100, None], age=300.0)
    assert _tick(w) is None
    assert w.klog_reads, "with no fresh samples the kernel log is asked"
    _not_contained(log)


def test_every_chip_on_gen1_with_its_heartbeat_stopped_in_one_tick_contains_none(rig, monkeypatch):
    w, log = rig
    warnings: list = []
    monkeypatch.setattr(srv, "logger", SimpleNamespace(warning=warnings.append))
    for chip in EP:
        _link(w.root, chip, "2.5 GT/s PCIe")
    _beats([7, 7], chip14=9)
    assert _tick(w) is None
    assert _tick(w) is None
    assert not [e for e in log if e[0] == "detach"], log
    assert not chip_state.is_lost("13") and not chip_state.is_lost("14")
    assert len([m for m in warnings if "every chip" in m]) == 1, warnings


def test_a_link_at_its_banked_speed_below_the_ports_cap_is_not_slow(rig):
    """The bank knows a chip whose own cap is below the port's; the watch never reads the chip's cap."""
    w, log = rig
    _link(w.root, "13", "16.0 GT/s PCIe")
    w.link_baseline = lambda: {EP["13"]: {"port": PORT["13"], "speed_target": None, "speed_cap": 16.0, "speed": 16.0}}
    _beats([7, 7])
    assert _tick(w) is None
    _not_contained(log)


def test_a_bank_the_port_no_longer_allows_is_not_the_links_mark(rig):
    """An operator capped the port to Gen4 after 32 GT/s was banked: the port's own cap judges."""
    w, log = rig
    _link(w.root, "13", "16.0 GT/s PCIe", port_max="16.0 GT/s PCIe")
    w.link_baseline = lambda: {EP["13"]: {"port": PORT["13"], "speed_target": None, "speed_cap": 32.0, "speed": 32.0}}
    _beats([7, 7])
    assert _tick(w) is None
    _not_contained(log)


@pytest.mark.parametrize("line", [KMD_LINE, KMD_POWER], ids=["arc_message", "initial_power_state"])
def test_a_slow_link_with_a_kmd_arc_failure_line_is_contained_with_no_sample_since_the_step(rig, monkeypatch, line):
    """Right after a reset the sampler has nothing since the step ended: the tt-kmd line is the signal."""
    w, log = rig
    monkeypatch.setattr(chip_state, "step_ended_at", lambda: time.monotonic())
    _beats([100, 100], age=60.0)  # frozen, but before the step ended: no evidence now
    _link(w.root, "13", "2.5 GT/s PCIe")
    w.klog[0] = "Dec 14 08:20:00 host kernel: tenstorrent 0000:03:00.0: probe\n" + line
    trigger = _tick(w)
    assert trigger and "tt-kmd logged" in trigger, trigger
    _contained(log)
    assert w.klog_reads, "the kernel log was read"


def test_a_kmd_line_for_another_chip_is_no_evidence(rig):
    w, log = rig
    _link(w.root, "13", "2.5 GT/s PCIe")
    w.klog[0] = KMD_LINE.replace("0000:02:00.0", "0000:03:00.0")
    assert _tick(w) is None
    assert w.klog_reads, "the log was read: no sample speaks for the chip"
    _not_contained(log)


def test_a_kmd_line_for_a_chip_whose_heartbeat_advances_is_not_contained(rig, monkeypatch):
    """tt-kmd failed an ARC message while the ARC was still starting; the sampler then sees it beat."""
    w, log = rig
    monkeypatch.setattr(chip_state, "step_ended_at", lambda: time.monotonic() - 60.0)
    _link(w.root, "13", "2.5 GT/s PCIe")
    w.klog[0] = KMD_LINE + KMD_POWER
    _beats([100, 101, 102])
    assert _tick(w) is None
    _not_contained(log)
    assert read_health_events(kinds={"chip_link_slow"})[-1]["chips"] == ["13"]


def test_one_unread_sample_is_not_a_stopped_heartbeat(rig):
    w, log = rig
    _link(w.root, "13", "2.5 GT/s PCIe")
    _beats([100, 101, None])
    assert _tick(w) is None
    _not_contained(log)


def test_a_chip_fenced_unread_is_not_judged(rig, monkeypatch):
    """Its None readings are placeholders the sampler wrote without reading it: the AER stop owns it."""
    w, log = rig
    monkeypatch.setattr(chip_state, "is_fenced", lambda idx: str(idx) == "13")
    _link(w.root, "13", "2.5 GT/s PCIe")
    w.klog[0] = KMD_LINE
    _beats([None, None, None])
    assert _tick(w) is None
    _not_contained(log)
    assert not w.klog_reads


def test_a_reset_scope_still_cycling_after_the_wait_ended_holds_the_trigger(rig, monkeypatch):
    w, log = rig
    scope = ["tt-device-reset-1.scope"]
    monkeypatch.setattr(srv.recovery_mechanism, "scope_active", lambda: scope[0])
    _link(w.root, "13", "2.5 GT/s PCIe")
    _beats([7, 7])
    assert _tick(w) is None
    _not_contained(log)
    scope[0] = None
    assert (_tick(w) or "").startswith(SLOW_LINK_REASON)
    _contained(log)


def test_an_aer_burst_during_the_check_keeps_its_own_stop_beside_a_slow_chip(rig, monkeypatch):
    """Chip 13's path bursts while chip 14 is slow and silent: the burst chip is fenced under a pending stop (no kill
    while it is attached, I84); the slow chip is not folded into that tick."""
    w, log = rig
    reads = [_sig(0), _sig(14)]
    monkeypatch.setattr(srv, "link_signals", lambda: reads.pop(0))
    _beats([100, 101, 102], chip14=7)
    assert _tick(w) is None
    _link(w.root, "14", "2.5 GT/s PCIe")  # trains down as the burst lands
    _tick(w)
    assert w.pending_stop and w.pending_stop["chips"] == ["13"], w.pending_stop
    assert not [e for e in log if e[0] in ("detach", "kill")], log


def test_a_slow_link_with_advancing_heartbeats_is_logged_once_and_not_contained(rig):
    w, log = rig
    _link(w.root, "13", "2.5 GT/s PCIe")
    _beats([100, 101, 102])
    assert _tick(w) is None
    assert _tick(w) is None
    _not_contained(log)
    rows = read_health_events(kinds={"chip_link_slow"})
    assert len(rows) == 1 and rows[0]["chips"] == ["13"] and rows[0]["contained"] is False, rows


def test_a_full_speed_chip_is_never_contained_even_with_a_stopped_heartbeat_and_a_kmd_line(rig, monkeypatch):
    """Right after a reset a chip at full speed whose ARC is still starting: no containment."""
    w, log = rig
    monkeypatch.setattr(chip_state, "step_ended_at", lambda: time.monotonic() - 30.0)
    _beats([100, 100, None])
    w.klog[0] = KMD_LINE + KMD_POWER
    assert _tick(w) is None
    _not_contained(log)
    assert not w.klog_reads, "no kernel-log read without a slow link"
    assert not read_health_events(kinds={"chip_link_slow"})


def test_the_speed_is_read_at_the_port_never_at_the_chip(rig):
    w, log = rig
    # The chip's own attribute would say Gen1; the port, which the watch reads, says full speed.
    _link(w.root, "13", "32.0 GT/s PCIe", chip_speed="2.5 GT/s PCIe")
    _beats([100, 100])
    assert _tick(w) is None
    _not_contained(log)


def test_a_device_whose_speed_host_pci_does_not_judge_is_not_judged(rig):
    w, log = rig
    _link(w.root, "13", "2.5 GT/s PCIe", device="0x401e")
    _beats([100, 100])
    assert _tick(w) is None
    _not_contained(log)


@pytest.mark.parametrize("step", ["reset_in_flight", "scope", "recovering"])
def test_a_trigger_mid_reset_waits_for_the_reset_to_end_then_is_contained(rig, monkeypatch, step):
    w, log = rig
    _link(w.root, "13", "2.5 GT/s PCIe")
    w.klog[0] = KMD_LINE
    if step == "reset_in_flight":
        monkeypatch.setattr(srv.recovery_mechanism, "reset_in_flight", True)
    elif step == "scope":
        monkeypatch.setattr(srv.sampler, "scope_seen", True)
    else:
        monkeypatch.setattr(chip_state, "recovering", lambda: True)
    for _ in range(3):
        assert _tick(w) is None
    _not_contained(log)
    assert not w.klog_reads, "nothing is judged while the step owns the chips"
    # The step ends: the first tick after it (inside the post-step quiet, before the settle) runs the trigger.
    if step == "reset_in_flight":
        monkeypatch.setattr(srv.recovery_mechanism, "reset_in_flight", False)
    elif step == "scope":
        monkeypatch.setattr(srv.sampler, "scope_seen", False)
    else:
        monkeypatch.setattr(chip_state, "recovering", lambda: False)
    trigger = _tick(w)
    assert trigger and trigger.startswith(SLOW_LINK_REASON), trigger
    _contained(log)


def test_link_below_speed_reads_only_the_port_and_kernel_memory(monkeypatch, tmp_path):
    monkeypatch.setattr(pci, "PCI_DEVICES_DIR", tmp_path)
    _link(tmp_path, "13", "32.0 GT/s PCIe")
    assert hostpci.link_below_speed(EP["13"], PORT["13"]) == (32.0, "")
    _link(tmp_path, "13", "2.5 GT/s PCIe")
    assert hostpci.link_below_speed(EP["13"], PORT["13"]) == (2.5, "2.5 GT/s")
    # A bank taken on another port is not this link's mark: the port's cap judges.
    _link(tmp_path, "13", "16.0 GT/s PCIe", port_max="16.0 GT/s PCIe")
    other = {EP["13"]: {"port": "0000:00:09.0", "speed_cap": 32.0, "speed": 32.0}}
    assert hostpci.link_below_speed(EP["13"], PORT["13"], other) == (16.0, "")
    # An unreadable port speed is no evidence.
    (tmp_path / PORT["13"] / "current_link_speed").unlink()
    assert hostpci.link_below_speed(EP["13"], PORT["13"]) == (None, "")


@pytest.fixture
def timeline(rig, monkeypatch, tmp_path):
    """The rig on a settable wall clock and a fake process table: ``at(sec, up, sample, reset)`` sets which chips' links
    are at full speed, appends a sampler row ({chip: heartbeat}), starts or ends a job's own reset, and ticks once."""
    w, log = rig
    wall = [time.time()]
    start = wall[0]
    monkeypatch.setattr(time, "time", lambda: wall[0])
    proc = tmp_path / "proc"
    proc.mkdir()
    monkeypatch.setattr(job_reap, "PROC_DIR", str(proc))
    monkeypatch.setattr(telemetry, "_host_resets", _host_resets)

    def at(sec, up=("13", "14"), sample=None, reset=None):
        wall[0] = start + sec
        for chip in EP:
            _link(w.root, chip, "32.0 GT/s PCIe" if chip in up else "2.5 GT/s PCIe")
        if sample is not None:
            srv.sampler.ring.append({"ts": wall[0], "chips": {c: [b] for c, b in sample.items()}})
        if reset is True:
            (proc / "4242").mkdir()
            (proc / "4242" / "cmdline").write_bytes(b"/usr/bin/python3\0/usr/local/bin/tt-smi\0-glx_reset\0")
        elif reset is False:
            (proc / "4242" / "cmdline").unlink()
            (proc / "4242").rmdir()
        return _tick(w)

    return at, log


def test_a_jobs_two_resets_back_to_back_are_no_dead_chip_and_a_real_drop_after_them_is(timeline):
    """The second reset drops chip 13's link before chip 14's while the sampler's last two samples are still the first
    reset's unread ones."""
    at, log = timeline
    unread = {"13": None, "14": None}
    assert at(0, sample={"13": 100, "14": 500}) is None
    assert at(7, reset=True) is None
    assert at(9, up=("14",)) is None
    for sec in (10, 20, 30, 40):
        assert at(sec, up=(), sample=unread) is None
    assert at(41, reset=False) is None
    # Reset 2, before the sampler read the chips again.
    assert at(48, reset=True) is None
    assert at(50, up=("14",)) is None
    for sec in (51, 61, 71):
        assert at(sec, up=(), sample=unread) is None
    assert at(80, up=("14",)) is None, "the links come back a few at a time too"
    assert at(82, reset=False, up=("14",)) is None, "the reset's own samples do not count after it"
    assert at(91, sample={"13": 10, "14": 10}) is None
    assert at(101, sample={"13": 20, "14": 20}) is None
    _not_contained(log)
    # No reset runs: chip 13 drops for real.
    assert at(111, up=("14",), sample={"13": None, "14": 30}) is None
    trigger = at(121, up=("14",), sample={"13": None, "14": 40})
    assert trigger and trigger.startswith(SLOW_LINK_REASON), trigger
    _contained(log)
    assert ("detach", "14") not in log


def test_a_chip_the_jobs_reset_did_not_bring_back_is_contained_after_it(timeline):
    at, log = timeline
    assert at(0, sample={"13": 100, "14": 500}, reset=True) is None
    assert at(10, up=("14",), sample={"13": None, "14": None}) is None
    assert at(20, up=("14",), sample={"13": None, "14": None}) is None
    assert at(30, up=("14",), reset=False) is None
    assert at(31, up=("14",), sample={"13": None, "14": 10}) is None
    _not_contained(log)
    assert (at(41, up=("14",), sample={"13": None, "14": 20}) or "").startswith(SLOW_LINK_REASON)
    _contained(log)


def test_a_chip_slow_but_alive_long_before_the_jobs_reset_is_excused_too(timeline):
    at, log = timeline
    for n in range(30):
        assert at(10 * n, up=("14",), sample={"13": 100 + n, "14": 500 + n}) is None
    assert at(300, up=("14",), reset=True) is None
    for sec in (301, 311, 321):
        assert at(sec, up=("14",), sample={"13": None, "14": None}) is None
    assert at(330, reset=False) is None
    _not_contained(log)


def test_resets_in_a_loop_do_not_hide_a_dead_chip(timeline):
    at, log = timeline
    contained = None
    for n in range(12):  # 30 s of reset, 5 s without, over and over; chip 13 never comes back
        t = 35 * n
        for sec, reset in ((t, True), (t + 10, None), (t + 20, None), (t + 30, False)):
            if at(sec, up=("14",), sample={"13": None, "14": 500 + sec}, reset=reset):
                contained = sec
                break
        if contained is not None:
            break
    assert contained is not None and RESET_EXCUSE_SEC <= contained <= RESET_EXCUSE_SEC + 35, contained
    _contained(log)


def test_a_reset_that_never_ends_does_not_hide_a_dead_chip(timeline):
    at, log = timeline
    assert at(0, sample={"13": 100, "14": 500}, reset=True) is None
    for n in range(int(RESET_EXCUSE_SEC / 10)):
        assert at(1 + 10 * n, up=("14",), sample={"13": None, "14": 501 + n}) is None
    _not_contained(log)
    assert (at(1 + RESET_EXCUSE_SEC, up=("14",)) or "").startswith(SLOW_LINK_REASON)
    _contained(log)
