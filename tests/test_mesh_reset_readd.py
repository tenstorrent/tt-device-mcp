# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Spec 04 I78: the I81 rescan at tt-smi's driver wait repeats until every isolated chip is back.

tt-smi -glx_reset re-powers every tray, settles 30 s and then waits up to 100 s for all 32 chips in
/dev/tenstorrent. A chip removed for dead-chip isolation only comes back on a PCI rescan, and one
whose link trains late in that wait misses I81's single rescan. I78 repeats the rescan, bounded,
from the same trigger: the settle's last count, which both reset backends deliver only once the
settle is over. Nothing here touches a device: fake backends, a fake sysfs, and a fake tt-smi child.
"""

from __future__ import annotations

import asyncio
import sys
import threading
import time

import pytest

from tt_device_mcp import privileges
from tt_device_mcp.health.recovery import base as recovery_base
from tt_device_mcp.health.recovery import pcie_guard
from tt_device_mcp.health.recovery.stages import bridge_reset

_real_sleep = asyncio.sleep
SETTLE_START = "\033[93mWaiting for 30 seconds: 0\033[0m"
SETTLE = SETTLE_START + "".join(f"\r\033[93mWaiting for 30 seconds: {i}\033[0m" for i in range(1, 31)) + "\n"
MESH_RESET = ["tt-smi", "-glx_reset"]


class FakeSysfs:
    """Counts PCI rescans and decides which removed chips each one brings back."""

    def __init__(self, back_after: int = 1):
        self.rescans = 0
        self.at: list[float] = []
        self.back_after = back_after  # rescans needed before the removed chips reappear

    def rescan(self):
        self.rescans += 1
        self.at.append(time.time())
        return ["0000:00:01.0"]

    def returned(self, isolated):
        return sorted(isolated, key=int) if self.rescans >= self.back_after else []


def _mechanism(monkeypatch, isolated: set, sysfs: FakeSysfs, events: list, *, every=0, scoped=False, tmp=None):
    monkeypatch.setitem(privileges._LATCHED, "systemd", False)
    monkeypatch.setattr(pcie_guard, "rescan_tt_root_ports", sysfs.rescan)
    monkeypatch.setattr(recovery_base, "returned_chips", sysfs.returned)
    monkeypatch.setattr(recovery_base, "health_event", lambda name, **kw: events.append((name, kw)))
    monkeypatch.setattr(recovery_base, "DRIVER_WAIT_RESCAN_EVERY_SEC", every)
    monkeypatch.setattr(bridge_reset, "bridge_reset_enabled", lambda: False)  # no SBR unless a test arms it

    async def fast_sleep(sec, *a, **kw):
        await _real_sleep(min(sec, 0.05))  # the 3 s post-reset settle; the file backend's 50 ms poll

    monkeypatch.setattr(recovery_base.asyncio, "sleep", fast_sleep)

    real_to_thread = asyncio.to_thread

    async def to_thread(fn, *a, **kw):
        # The fake rescan runs inline: on a loaded host a worker thread can outlast the few loop turns
        # a test waits after each output chunk, and the rescan count it reads would then lag.
        if fn is recovery_base._scoped_rescan:
            return fn(*a, **kw)
        return await real_to_thread(fn, *a, **kw)

    monkeypatch.setattr(recovery_base.asyncio, "to_thread", to_thread)

    async def pollers(_active, _log):
        return []

    mechanism = recovery_base.RecoveryMechanism(
        current_boot_id=lambda: "boot",
        boot_btime_id=lambda: "0",
        scoped_reset_backend=lambda: scoped,
        set_device_pollers=pollers,
        set_device_op_detail=lambda _detail: None,
        begin_action_row=lambda *_a: None,
        write_action_log=lambda *_a: None,
        device_hold_episode_since=lambda: "",
        local_reset_dir=(lambda: tmp) if tmp is not None else None,
        isolated_chips=lambda: isolated,
    )
    return mechanism


async def _settle(n: int = 10):
    for _ in range(n):
        await _real_sleep(0)


def _fake_glx_reset(mechanism, sysfs: FakeSysfs, isolated: set, chunks: list[str], seen: dict, wait_sec: float = 2.0):
    """A reset backend that streams ``chunks`` and, like tt-smi, succeeds only if every removed chip
    is back by the end of its driver wait (``wait_sec`` of real time here)."""

    async def run_scoped(argv, log, owner, on_output=None):
        for chunk in chunks:
            if on_output is not None:
                on_output(chunk)
            await _settle()
            seen.setdefault("rescans_after_chunk", []).append(sysfs.rescans)
        deadline = time.monotonic() + wait_sec
        while isolated and time.monotonic() < deadline:
            await _real_sleep(0.01)
        await _settle()
        seen["isolated_at_wait_end"] = set(isolated)
        seen["rescans_at_wait_end"] = sysfs.rescans
        return (0, "ok") if not isolated else (1, "Driver not loaded with 32 devices after 100 seconds")

    mechanism.run_scoped = run_scoped


@pytest.mark.asyncio
async def test_the_rescan_repeats_until_the_chip_is_back_and_then_stops(monkeypatch):
    """Two chips whose links train only by the third rescan: the repeat brings both back inside the
    wait, the reset exits 0, and the repeat stops there."""
    isolated, sysfs, events, seen = {"6", "13"}, FakeSysfs(back_after=3), [], {}
    mechanism = _mechanism(monkeypatch, isolated, sysfs, events)
    _fake_glx_reset(mechanism, sysfs, isolated, [SETTLE], seen)

    rc, _ = await mechanism.reset_with_quiesce(MESH_RESET, lambda _m: None)

    assert rc == 0
    assert seen["isolated_at_wait_end"] == set() and seen["rescans_at_wait_end"] == 3
    assert sysfs.rescans == 4  # three in the wait, then the post-reset rescan
    returned = [kw for n, kw in events if n == "isolated_chips_returned"]
    assert returned and returned[0]["context"] == "mesh reset driver wait"
    assert [n for n, _ in events].count("reset_driver_wait_rescan") == 1
    assert mechanism.reset_in_flight is False


@pytest.mark.asyncio
async def test_the_repeat_gives_up_after_its_tries(monkeypatch):
    """A chip that never comes back: at most DRIVER_WAIT_RESCAN_TRIES rescans in the wait, journaled
    as spent; the reset fails as before and keeps its I39/I36 path."""
    isolated, sysfs, events, seen = {"6"}, FakeSysfs(back_after=10_000), [], {}
    mechanism = _mechanism(monkeypatch, isolated, sysfs, events)
    _fake_glx_reset(mechanism, sysfs, isolated, [SETTLE], seen, wait_sec=0.5)

    rc, _ = await mechanism.reset_with_quiesce(MESH_RESET, lambda _m: None)

    assert rc == 1
    assert seen["rescans_at_wait_end"] == recovery_base.DRIVER_WAIT_RESCAN_TRIES
    assert sysfs.rescans == recovery_base.DRIVER_WAIT_RESCAN_TRIES + 1
    spent = [kw for n, kw in events if n == "reset_driver_wait_rescan_spent"]
    assert spent == [{"tries": recovery_base.DRIVER_WAIT_RESCAN_TRIES, "still_isolated": ["6"]}]
    assert isolated == {"6"}


@pytest.mark.asyncio
async def test_the_repeat_ends_with_the_reset_and_never_delays_its_cleanup(monkeypatch):
    """tt-smi exits while the repeat waits out its period: the reset's cleanup runs at once (the wait
    is cut short, no further rescan), then the one post-reset rescan."""
    isolated, sysfs, events, seen = {"6"}, FakeSysfs(back_after=10_000), [], {}
    mechanism = _mechanism(monkeypatch, isolated, sysfs, events, every=3600)
    _fake_glx_reset(mechanism, sysfs, isolated, [SETTLE], seen, wait_sec=0.05)

    t0 = time.monotonic()
    rc, _ = await asyncio.wait_for(mechanism.reset_with_quiesce(MESH_RESET, lambda _m: None), timeout=10)

    assert time.monotonic() - t0 < 5
    assert rc == 1 and sysfs.rescans == 2  # the driver-wait rescan, then the post-reset one
    assert mechanism.reset_in_flight is False
    assert all(t.done() for t in asyncio.all_tasks() if t is not asyncio.current_task())


@pytest.mark.asyncio
async def test_a_cancelled_reset_stops_the_repeats(monkeypatch):
    isolated, sysfs, events = {"6"}, FakeSysfs(back_after=10_000), []
    mechanism = _mechanism(monkeypatch, isolated, sysfs, events, every=0.01)
    hang = asyncio.Event()

    async def run_scoped(argv, log, owner, on_output=None):
        on_output(SETTLE)
        await hang.wait()

    mechanism.run_scoped = run_scoped
    task = asyncio.create_task(mechanism.reset_with_quiesce(MESH_RESET, lambda _m: None))
    # Each repeat hops through the thread pool twice, so a loaded runner can take longer than a
    # fixed few tens of ms to reach the second rescan: wait for it, bounded.
    deadline = time.monotonic() + 5
    while sysfs.rescans < 2 and time.monotonic() < deadline:
        await _real_sleep(0.01)
    assert sysfs.rescans >= 2, "the repeat ran while the reset did"
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    after = sysfs.rescans
    await _real_sleep(0.1)
    assert sysfs.rescans == after
    assert mechanism.reset_in_flight is False


@pytest.mark.asyncio
async def test_no_rescan_while_the_settle_counts(monkeypatch):
    """The settle's first count ('seconds: 0', printed as the re-power returns) and its running counts start nothing;
    only its last count does."""
    isolated, sysfs, events, seen = {"6"}, FakeSysfs(), [], {}
    mechanism = _mechanism(monkeypatch, isolated, sysfs, events)
    counts = [SETTLE_START] + [f"\r\033[93mWaiting for 30 seconds: {i}\033[0m" for i in range(1, 31)] + ["\n"]
    _fake_glx_reset(mechanism, sysfs, isolated, ["Issuing reset to all trays\n", *counts], seen)

    rc, _ = await mechanism.reset_with_quiesce(MESH_RESET, lambda _m: None)

    assert seen["rescans_after_chunk"][:31] == [0] * 31, "no rescan before the settle's last count"
    assert seen["rescans_after_chunk"][31] == 1
    assert rc == 0 and isolated == set()


# tt-smi's timed_wait as it really prints: the first count with end='', each later count after a \r
# with end='', and one newline once the settle is over. Scaled to a 3 s settle at 0.3 s a count.
_FAKE_TT_SMI = r"""
import pathlib, sys, time
d = pathlib.Path(sys.argv[2])
print("Issuing reset to all trays", flush=True)
sys.stdout.write("\033[93mWaiting for 3 seconds: 0\033[0m"); sys.stdout.flush()
for i in range(1, 4):
    time.sleep(0.3)
    if i == 3:
        (d / "settle_end").write_text(repr(time.time()))
    sys.stdout.write("\r\033[93mWaiting for 3 seconds: %d\033[0m" % i); sys.stdout.flush()
print(flush=True)
print("Waiting for driver load ... 0 seconds (found 31 devices)", flush=True)
time.sleep(0.6)
(d / "exit").write_text(repr(time.time()))
"""


@pytest.mark.asyncio
@pytest.mark.parametrize("scoped", [True, False], ids=["scoped-line-reader", "local-file-reader"])
async def test_both_backends_rescan_only_once_the_settle_is_over(monkeypatch, tmp_path, scoped):
    """Review finding: the trigger must be the same moment on both reset backends. The scoped backend
    reads stdout by line, the local one polls a file; with tt-smi's real \\r countdown both deliver the
    settle's last count only at its end, so on both the rescan runs after the settle and inside the
    driver wait, never at the re-power."""
    isolated, sysfs, events = {"6"}, FakeSysfs(), []
    mechanism = _mechanism(monkeypatch, isolated, sysfs, events, scoped=scoped, tmp=tmp_path)
    if scoped:
        mechanism._reset_scope_argv = lambda argv: ("ttdev-reset-test", list(argv))
    # The fake carries -glx_reset, so it is a mesh reset (spec 04 I91); this test times the rescan,
    # not the ipmitool guard, whose unshare a sandboxed suite may not be allowed to run.
    mechanism._launch_argv = list
    argv = [sys.executable, "-c", _FAKE_TT_SMI, "-glx_reset", str(tmp_path)]

    rc, text = await asyncio.wait_for(mechanism.reset_with_quiesce(argv, lambda _m: None), timeout=30)

    assert rc == 0, text
    settle_end = float((tmp_path / "settle_end").read_text())
    child_exit = float((tmp_path / "exit").read_text())
    assert sysfs.at, "a rescan ran"
    assert sysfs.at[0] >= settle_end, f"rescan {settle_end - sysfs.at[0]:.2f}s before the settle ended"
    assert sysfs.at[0] < child_exit, "the rescan ran inside tt-smi's driver wait, not after it"
    assert isolated == set()


# --- spec 04 I97: the SBR in tt-smi's driver wait, and a driver wait that gave up ----------------

GAVE_UP = "Didn't find all 32 chips in /dev/tenstorrent after 100 seconds, giving up\n"


def _arm_sbr(
    monkeypatch, sysfs: FakeSysfs, *, heals: bool, started=None, hold_sec: float = 0.0, bdfs: dict | None = None
) -> list:
    """Give the process the SBR capability. Each SBR is recorded as (chip, rescans so far), and the startup address it
    was handed in ``bdfs``; ``heals``: the next rescan brings the chip back."""
    sbrs: list = []

    def reset_removed_chip(idx, bdf=None):
        if started is not None:
            started.set()
        time.sleep(hold_sec)
        sbrs.append((idx, sysfs.rescans))
        if bdfs is not None:
            bdfs[idx] = bdf
        if heals:
            sysfs.back_after = sysfs.rescans + 1
        return True

    monkeypatch.setattr(bridge_reset, "bridge_reset_enabled", lambda: True)
    monkeypatch.setattr(bridge_reset, "reset_removed_chip", reset_removed_chip)
    monkeypatch.setattr(recovery_base.FABRIC_DEBT, "note_reset", lambda why, **_: None)
    return sbrs


@pytest.mark.asyncio
@pytest.mark.parametrize("heals", [True, False], ids=["sbr-heals", "chip-stays-out"])
async def test_an_sbr_follows_the_rescans_that_left_a_chip_out_in_the_driver_wait(monkeypatch, heals):
    """Four rescans in tt-smi's driver wait leave chip 6 out: one SBR through its recorded bridge, then the rescans go
    on (they add it back, I69)."""
    isolated, sysfs, events, seen = {"6"}, FakeSysfs(back_after=10_000), [], {}
    mechanism = _mechanism(monkeypatch, isolated, sysfs, events)
    sbrs = _arm_sbr(monkeypatch, sysfs, heals=heals)
    _fake_glx_reset(mechanism, sysfs, isolated, [SETTLE], seen, wait_sec=0.5)

    rc, _ = await mechanism.reset_with_quiesce(MESH_RESET, lambda _m: None)

    assert sbrs == [("6", recovery_base.DRIVER_WAIT_SBR_AFTER_TRIES)], "one SBR, after the fourth rescan"
    assert [kw for n, kw in events if n == "reset_driver_wait_sbr"] == [{"chip": "6", "ok": True}]
    if heals:
        assert rc == 0 and isolated == set()
        assert seen["rescans_at_wait_end"] == recovery_base.DRIVER_WAIT_SBR_AFTER_TRIES + 1
    else:
        assert rc == 1 and isolated == {"6"}
        assert seen["rescans_at_wait_end"] == recovery_base.DRIVER_WAIT_RESCAN_TRIES


@pytest.mark.asyncio
@pytest.mark.parametrize("pci_map", ["mapped", "unmapped", "no_map", "map_raises"])
async def test_the_driver_wait_sbr_hands_each_chip_its_startup_address(monkeypatch, pci_map):
    """Spec 04 I101: the SBR gets the chip's address from the startup map, so a chip with no removal record can still
    reach its bridge through the banked baseline."""
    isolated, sysfs, events, seen, bdfs = {"24"}, FakeSysfs(back_after=10_000), [], {}, {}
    mechanism = _mechanism(monkeypatch, isolated, sysfs, events)
    sbrs = _arm_sbr(monkeypatch, sysfs, heals=True, bdfs=bdfs)
    if pci_map == "mapped":
        mechanism.chip_pci_map = lambda: {"7": "0000:07:00.0", "24": "0000:81:00.0"}
    elif pci_map == "unmapped":
        mechanism.chip_pci_map = lambda: {"7": "0000:07:00.0"}
    elif pci_map == "map_raises":
        mechanism.chip_pci_map = lambda: 1 / 0
    fired: list = []
    mechanism.sbr_fired_hook = fired.extend
    _fake_glx_reset(mechanism, sysfs, isolated, [SETTLE], seen, wait_sec=0.5)

    rc, _ = await mechanism.reset_with_quiesce(MESH_RESET, lambda _m: None)

    assert sbrs == [("24", recovery_base.DRIVER_WAIT_SBR_AFTER_TRIES)]
    assert bdfs == {"24": "0000:81:00.0" if pci_map == "mapped" else None}
    assert fired == ["24"] and rc == 0


@pytest.mark.asyncio
async def test_a_chip_with_no_bridge_is_not_reported_fired(monkeypatch):
    """Spec 04 I101 keeps the no_bridge outcome for a chip with no saved mapping: the SBR returns None,
    the I98 record gets nothing, and the rescans run to their tries."""
    isolated, sysfs, events, seen = {"24"}, FakeSysfs(back_after=10_000), [], {}
    mechanism = _mechanism(monkeypatch, isolated, sysfs, events)
    _arm_sbr(monkeypatch, sysfs, heals=False)
    monkeypatch.setattr(bridge_reset, "reset_removed_chip", lambda idx, bdf=None: None)
    mechanism.chip_pci_map = lambda: {}
    fired: list = []
    mechanism.sbr_fired_hook = fired.extend
    _fake_glx_reset(mechanism, sysfs, isolated, [SETTLE], seen, wait_sec=0.5)

    rc, _ = await mechanism.reset_with_quiesce(MESH_RESET, lambda _m: None)

    assert rc == 1 and fired == []
    assert seen["rescans_at_wait_end"] == recovery_base.DRIVER_WAIT_RESCAN_TRIES


@pytest.mark.asyncio
async def test_a_reset_that_ends_during_the_driver_wait_sbr_takes_no_more_rescans_in_it(monkeypatch):
    """tt-smi exits while the SBR's write is in flight: the write finishes (the cleanup waits for it),
    the loop rescans no more, and the one rescan after the reset follows."""
    isolated, sysfs, events = {"6"}, FakeSysfs(back_after=10_000), []
    mechanism = _mechanism(monkeypatch, isolated, sysfs, events)
    started = threading.Event()
    sbrs = _arm_sbr(monkeypatch, sysfs, heals=False, started=started, hold_sec=0.3)

    async def run_scoped(argv, log, owner, on_output=None):
        on_output(SETTLE)
        deadline = time.monotonic() + 5
        while not started.is_set() and time.monotonic() < deadline:
            await _real_sleep(0.01)
        return 1, "Driver not loaded with 32 devices after 100 seconds"

    mechanism.run_scoped = run_scoped
    rc, _ = await asyncio.wait_for(mechanism.reset_with_quiesce(MESH_RESET, lambda _m: None), timeout=10)

    assert rc == 1 and sbrs == [("6", recovery_base.DRIVER_WAIT_SBR_AFTER_TRIES)]
    assert sysfs.rescans == recovery_base.DRIVER_WAIT_SBR_AFTER_TRIES + 1  # none after the SBR in the wait
    assert mechanism.reset_in_flight is False


@pytest.mark.asyncio
async def test_no_sbr_in_the_driver_wait_without_the_capability(monkeypatch):
    isolated, sysfs, events, seen = {"6"}, FakeSysfs(back_after=10_000), [], {}
    mechanism = _mechanism(monkeypatch, isolated, sysfs, events)
    monkeypatch.setattr(bridge_reset, "reset_removed_chip", lambda idx, bdf=None: pytest.fail("SBR without setpci"))
    _fake_glx_reset(mechanism, sysfs, isolated, [SETTLE], seen, wait_sec=0.5)

    rc, _ = await mechanism.reset_with_quiesce(MESH_RESET, lambda _m: None)

    assert rc == 1 and seen["rescans_at_wait_end"] == recovery_base.DRIVER_WAIT_RESCAN_TRIES
    assert "reset_driver_wait_sbr" not in [n for n, _ in events]


@pytest.mark.asyncio
@pytest.mark.parametrize("gave_up", [True, False], ids=["gave-up", "completed"])
async def test_a_reset_whose_tt_smi_gave_up_at_its_driver_wait_is_logged_as_failed(monkeypatch, gave_up):
    """tt-smi gives up when a chip never shows up at its driver wait: no POST_RESET and no board
    re-init ran, so the reset's one line (spec 03 I83) says FAILED rather than "no POST_RESET
    failure", and the mechanism remembers it for the ladder."""
    sysfs, events, logs = FakeSysfs(), [], []
    mechanism = _mechanism(monkeypatch, set(), sysfs, events)

    async def run_scoped(argv, log, owner, on_output=None):
        on_output(SETTLE)
        if gave_up:
            on_output(GAVE_UP)
            return 1, SETTLE + GAVE_UP
        return 0, "ok"

    mechanism.run_scoped = run_scoped
    rc, _ = await mechanism.reset_with_quiesce(MESH_RESET, logs.append)

    failed = [m for m in logs if m.startswith("mesh reset FAILED")]
    if gave_up:
        assert rc == 1 and failed and failed[0].startswith("mesh reset FAILED (rc 1)")
        assert ("reset_driver_wait_gave_up", {"rc": 1, "tray_repower": True}) in events
        assert failed[0].startswith("mesh reset FAILED (rc 1): the tray re-power ran")
        assert not any("no POST_RESET failure" in m for m in logs)
    else:
        assert rc == 0 and not failed and any("no POST_RESET failure" in m for m in logs)
        assert "reset_driver_wait_gave_up" not in [n for n, _ in events]
    assert mechanism.last_reset_driver_wait_failed is gave_up


# What tt-smi 6.7's -glx_reset prints, in order: the PCIe link and user resets, the tray re-power (an
# IPMI UBB reset), the 30 s settle, then the driver wait.
REPOWER = "Executing command: sudo ipmitool raw 0x30 0x8B 0xF 0xFF 0x3 0xF\n"
# When that IPMI call fails, tt-smi retries it in its legacy mode; when that fails too it raises and exits
# before the settle, so no tray was re-powered.
IPMI_FAILED = "WARNING! Galaxy no-retimer IPMI reset (op_mode 0x3) failed:\nUnable to send RAW command\n"
REPOWER_LEGACY = "Executing command: sudo ipmitool raw 0x30 0x8B 0xF 0xFF 0x0 0xF\n"
IPMI_GAVE_UP = "RuntimeError: IPMI command failed: Unable to send RAW command\n"
# tt-smi 6.7's last line when chips never showed up in its driver wait.
PANIC_GAVE_UP = (
    "pyo3_runtime.PanicException: Didn't find all 32 chips in /dev/tenstorrent after 100 seconds... giving up\n"
)


def test_the_tray_repower_is_read_from_tt_smi_output():
    assert recovery_base.glx_tray_repower_ran(REPOWER)
    assert recovery_base.glx_tray_repower_ran(SETTLE)
    assert recovery_base.glx_tray_repower_ran("x\nExecuting command: ipmitool raw 0x30 0x8b 0xF 0xFF 0x3 0xF")
    assert recovery_base.glx_tray_repower_ran(REPOWER + IPMI_FAILED + REPOWER_LEGACY + SETTLE), "the fallback ran"
    assert recovery_base.glx_tray_repower_ran(REPOWER), "tt-smi cut in its IPMI call: the BMC may have re-powered"
    assert not recovery_base.glx_tray_repower_ran(REPOWER + IPMI_FAILED + REPOWER_LEGACY + IPMI_GAVE_UP)
    assert not recovery_base.glx_tray_repower_ran("Issuing RESET_PCIE_LINK on 31 devices\n")
    assert not recovery_base.glx_tray_repower_ran("")
    assert not recovery_base.glx_tray_repower_ran(None)


@pytest.mark.asyncio
async def test_a_driver_wait_give_up_after_the_tray_repower_says_the_repower_ran(monkeypatch):
    """The partial-drop case seen on a Galaxy: the re-power ran, the isolated chip never came back in tt-smi's driver
    wait."""
    sysfs, events, logs = FakeSysfs(), [], []
    mechanism = _mechanism(monkeypatch, set(), sysfs, events)

    async def run_scoped(argv, log, owner, on_output=None):
        out = "Issuing RESET_PCIE_LINK on 31 devices\n" + REPOWER + SETTLE + GAVE_UP
        on_output(out)
        return 1, out

    mechanism.run_scoped = run_scoped
    rc, _ = await mechanism.reset_with_quiesce(MESH_RESET, logs.append)

    assert rc == 1
    assert any(m.startswith("mesh reset FAILED (rc 1): the tray re-power ran, but tt-smi gave up") for m in logs)
    assert ("reset_driver_wait_gave_up", {"rc": 1, "tray_repower": True}) in events
    assert "reset_did_not_run" not in [n for n, _ in events]
    assert mechanism.last_reset_driver_wait_failed is True
    assert mechanism.last_reset_tray_repower is True, "spec 04 I102 reads it"
    assert mechanism.last_reset_rescan_withheld is False


@pytest.mark.asyncio
async def test_a_two_chip_partial_drop_that_stays_out_through_the_repower_is_a_failed_reset_that_ran(monkeypatch):
    """A partial drop of two chips, as replayed from a Galaxy: both stay off the bus through the tray
    re-power, the driver-wait rescans and one SBR of each chip's bridge. tt-smi gives up, so the reset
    ran and FAILED: the line says the re-power ran, both chips stay isolated for the ladder, and it is
    never logged as a reset that did not run or as a clean end."""
    isolated, sysfs, events, seen, logs = {"7", "24"}, FakeSysfs(back_after=10_000), [], {}, []
    mechanism = _mechanism(monkeypatch, isolated, sysfs, events)
    sbrs = _arm_sbr(monkeypatch, sysfs, heals=False)
    _fake_glx_reset(mechanism, sysfs, isolated, [REPOWER, SETTLE], seen, wait_sec=0.5)
    streamed = mechanism.run_scoped

    async def run_scoped(argv, log, owner, on_output=None):
        rc, _ = await streamed(argv, log, owner, on_output)
        on_output(PANIC_GAVE_UP)
        return rc, "Issuing RESET_PCIE_LINK on 30 devices before IPMI reset...\n" + REPOWER + SETTLE + PANIC_GAVE_UP

    mechanism.run_scoped = run_scoped
    rc, _ = await mechanism.reset_with_quiesce(MESH_RESET, logs.append)

    assert rc == 1 and isolated == {"7", "24"}
    assert sbrs == [(c, recovery_base.DRIVER_WAIT_SBR_AFTER_TRIES) for c in ("7", "24")], "one SBR per chip"
    assert seen["rescans_at_wait_end"] == recovery_base.DRIVER_WAIT_RESCAN_TRIES
    assert any(m.startswith("chip(s) ['7', '24'] still missing after") for m in logs)
    assert any(m.startswith("mesh reset FAILED (rc 1): the tray re-power ran, but tt-smi gave up") for m in logs)
    assert ("reset_driver_wait_gave_up", {"rc": 1, "tray_repower": True}) in events
    assert "reset_did_not_run" not in [n for n, _ in events]
    assert not any("no POST_RESET failure" in m for m in logs)
    assert mechanism.last_reset_driver_wait_failed is True
    assert mechanism.last_reset_tray_repower is True


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "out,why,ipmi_failed",
    [
        ("Error: could not open /dev/tenstorrent/0\n", "tt-smi exited before the tray re-power", False),
        (REPOWER + IPMI_FAILED + REPOWER_LEGACY + IPMI_GAVE_UP, "tt-smi's IPMI tray re-power failed", True),
    ],
    ids=["exited-before", "ipmi-failed"],
)
async def test_a_mesh_reset_that_exited_before_the_tray_repower_is_logged_as_not_run(
    monkeypatch, out, why, ipmi_failed
):
    """tt-smi exits non-zero before it re-powers the trays, or its IPMI call to re-power them failed in both modes:
    nothing was reset."""
    sysfs, events, logs = FakeSysfs(), [], []
    mechanism = _mechanism(monkeypatch, set(), sysfs, events)

    async def run_scoped(argv, log, owner, on_output=None):
        on_output(out)
        return 1, out

    mechanism.run_scoped = run_scoped
    rc, _ = await mechanism.reset_with_quiesce(MESH_RESET, logs.append)

    assert rc == 1
    assert f"mesh reset FAILED (rc 1): reset did not run — {why}" in logs
    assert ("reset_did_not_run", {"rc": 1, **({"ipmi_failed": True} if ipmi_failed else {})}) in events
    assert not any("no POST_RESET failure" in m for m in logs)
    assert mechanism.last_reset_driver_wait_failed is False
    assert mechanism.last_reset_tray_repower is False, "no I102 late-chip step after a reset that did not run"


# --- spec 04 I123: the pinned tt-smi, which counts the chips right after the re-power and waits for them itself ------
RECOUNT = "Recount after reset: 30/32 chips present\n"
CHIPS_MISSING = "Only 30/32 chips back. Missing: 0000:07:00.0 (tray 1), 0000:81:00.0 (tray 3)\n"


@pytest.mark.asyncio
async def test_the_pinned_tt_smis_recount_starts_the_rescans_after_a_settle(monkeypatch):
    isolated, sysfs, events, seen = {"6"}, FakeSysfs(back_after=2), [], {}
    mechanism = _mechanism(monkeypatch, isolated, sysfs, events)
    monkeypatch.setattr(recovery_base, "RECOUNT_SETTLE_SEC", 0.3)
    _fake_glx_reset(mechanism, sysfs, isolated, ["Recount after re", "set: 30/32 chips present\n"], seen)
    began = time.time()

    rc, _ = await mechanism.reset_with_quiesce(MESH_RESET, lambda _m: None)

    assert rc == 0 and isolated == set()
    assert seen["rescans_after_chunk"] == [0, 0] and seen["rescans_at_wait_end"] == 2
    assert sysfs.at[0] - began >= 0.3, "no rescan before the re-power had its settle"


def _early_end(mechanism, rc: int = 4):
    async def run_scoped(argv, log, owner, on_output=None):
        on_output(RECOUNT)
        await _settle()
        return rc, RECOUNT + (CHIPS_MISSING if rc else "")

    mechanism.run_scoped = run_scoped


@pytest.mark.asyncio
@pytest.mark.parametrize("heals", [True, False], ids=["sbr-heals", "chip-stays-out"])
async def test_a_chip_missing_after_an_early_end_still_gets_the_rescans_and_the_sbr(monkeypatch, heals):
    isolated, sysfs, events = {"6"}, FakeSysfs(back_after=10_000), []
    mechanism = _mechanism(monkeypatch, isolated, sysfs, events)
    sbrs = _arm_sbr(monkeypatch, sysfs, heals=heals)
    monkeypatch.setattr(recovery_base, "RECOUNT_SETTLE_SEC", 0.3)
    _early_end(mechanism)

    rc, _ = await asyncio.wait_for(mechanism.reset_with_quiesce(MESH_RESET, lambda _m: None), timeout=10)

    assert rc == 4, "a chip that comes back later does not make tt-smi's reset a good one"
    assert sbrs == [("6", recovery_base.DRIVER_WAIT_SBR_AFTER_TRIES)]
    assert isolated == (set() if heals else {"6"})
    tries = recovery_base.DRIVER_WAIT_SBR_AFTER_TRIES + 1 if heals else recovery_base.DRIVER_WAIT_RESCAN_TRIES
    assert sysfs.rescans == tries + 1, "the closing rescan still runs"
    assert mechanism.reset_in_flight is False


@pytest.mark.asyncio
async def test_no_rescan_follows_an_early_end_while_a_remove_is_blocked(monkeypatch):
    sysfs = FakeSysfs(back_after=10_000)
    mechanism = _mechanism(monkeypatch, {"6"}, sysfs, [])
    sbrs = _arm_sbr(monkeypatch, sysfs, heals=False)
    _early_end(mechanism)

    async def cut(*_a, **_k):
        return False

    monkeypatch.setattr(mechanism, "_post_reset_cut", cut)
    await asyncio.wait_for(mechanism.reset_with_quiesce(MESH_RESET, lambda _m: None), timeout=10)

    assert sysfs.rescans == 0 and sbrs == []


@pytest.mark.asyncio
async def test_a_cancel_in_the_settle_after_an_early_end_still_runs_the_whole_cleanup(monkeypatch):
    sysfs, steps, settling, settled = FakeSysfs(back_after=10_000), [], asyncio.Event(), asyncio.Event()
    mechanism = _mechanism(monkeypatch, {"6"}, sysfs, [])
    sbrs = _arm_sbr(monkeypatch, sysfs, heals=False)
    _early_end(mechanism, rc=0)

    async def sleep(sec, *_a):
        if sec > 20:
            settling.set()
            await settled.wait()
            steps.append(("settled", mechanism.reset_in_flight, sysfs.rescans))

    async def restore(_quiesced, _log, *, ok, after):
        steps.append(("pollers", ok, sysfs.rescans))

    monkeypatch.setattr(recovery_base.asyncio, "sleep", sleep)
    monkeypatch.setattr(mechanism, "restore_pollers", restore)
    reset = asyncio.create_task(mechanism.reset_with_quiesce(MESH_RESET, lambda _m: None))
    await asyncio.wait_for(settling.wait(), timeout=10)
    reset.cancel()
    await _settle()
    assert not reset.done() and mechanism.reset_in_flight is True, "the chips keep their settle"
    settled.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(reset, timeout=10)

    assert steps == [("settled", True, 0), ("pollers", True, 1)], "only the closing rescan, then the pollers"
    assert sbrs == [] and mechanism.reset_in_flight is False


@pytest.mark.asyncio
async def test_a_cancel_in_the_rescans_after_an_early_end_fires_no_sbr(monkeypatch):
    sysfs, resets = FakeSysfs(back_after=10_000), []
    mechanism = _mechanism(monkeypatch, {"6"}, sysfs, [])
    sbrs = _arm_sbr(monkeypatch, sysfs, heals=False)
    monkeypatch.setattr(recovery_base, "RECOUNT_SETTLE_SEC", 0.3)
    _early_end(mechanism)
    count = sysfs.rescan

    def rescan():
        ports = count()
        if sysfs.rescans == recovery_base.DRIVER_WAIT_SBR_AFTER_TRIES:
            resets[0].get_loop().call_soon_threadsafe(resets[0].cancel)
        return ports

    monkeypatch.setattr(pcie_guard, "rescan_tt_root_ports", rescan)
    resets.append(asyncio.create_task(mechanism.reset_with_quiesce(MESH_RESET, lambda _m: None)))
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(asyncio.shield(resets[0]), timeout=10)

    assert sbrs == [] and sysfs.rescans == recovery_base.DRIVER_WAIT_SBR_AFTER_TRIES + 1, "then only the closing rescan"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rc, out, took, waits",
    [
        (0, RECOUNT, 0, True),
        (4, RECOUNT, 0, True),
        (0, RECOUNT, 0.2, False),
        (None, RECOUNT, 0, False),
        (0, "", 0, False),
    ],
    ids=["good", "failed", "ran-longer", "did-not-end", "a-released-tt-smi"],
)
async def test_a_pinned_reset_that_ends_early_waits_out_the_settle(monkeypatch, rc, out, took, waits):
    """Spec 04 I123: nothing touches the chips earlier after the re-power than with a released tt-smi."""
    mechanism, steps = _mechanism(monkeypatch, set(), FakeSysfs(), []), []
    settle = 0.1 if took else 30
    monkeypatch.setattr(recovery_base, "RECOUNT_SETTLE_SEC", settle)

    async def run_scoped(argv, log, owner, on_output=None):
        on_output(out)
        await _real_sleep(took)
        steps.append("ended")
        return rc, out

    async def sleep(sec):
        steps.append(round(sec))

    async def cut(*_a, **_k):
        steps.append("cut")
        return True

    mechanism.run_scoped = run_scoped
    monkeypatch.setattr(recovery_base.asyncio, "sleep", sleep)
    monkeypatch.setattr(mechanism, "_post_reset_cut", cut)
    await mechanism.reset_with_quiesce(MESH_RESET, lambda _m: None)

    after = steps[steps.index("ended") + 1 :]
    assert after == (["cut", 30, 3] if waits else ["cut", 3]), "a chip that failed POST_RESET is cut without a wait"


@pytest.mark.asyncio
async def test_the_pinned_tt_smis_missing_chip_exit_is_a_failed_mesh_reset(monkeypatch):
    sysfs, events, logs = FakeSysfs(), [], []
    mechanism = _mechanism(monkeypatch, set(), sysfs, events)

    async def run_scoped(argv, log, owner, on_output=None):
        on_output(RECOUNT + CHIPS_MISSING)
        return 4, RECOUNT + CHIPS_MISSING

    mechanism.run_scoped = run_scoped
    rc, _ = await mechanism.reset_with_quiesce(MESH_RESET, logs.append)

    assert rc == 4 and mechanism.last_reset_driver_wait_failed is True
    assert ("reset_driver_wait_gave_up", {"rc": 4, "tray_repower": True}) in events
    (failed,) = [m for m in logs if m.startswith("mesh reset FAILED (rc 4): the tray re-power ran")]
    assert "POST_RESET ran on the chips that are back" in failed


@pytest.mark.asyncio
async def test_a_missing_chip_beside_a_failed_post_reset_is_both_cut_and_a_failed_driver_wait(monkeypatch):
    """The steps after a failed driver wait (I102, I104) read the two flags; the failed chip still goes to the cut."""
    events, cut = [], []
    mechanism = _mechanism(monkeypatch, set(), FakeSysfs(), events)

    async def post_reset_cut(chips):
        cut.append(chips)
        return True

    mechanism.post_reset_cut = post_reset_cut
    mechanism.post_reset_failed = {"5"}
    assert await mechanism._post_reset_cut(MESH_RESET, lambda _m: None, rc=4, text=RECOUNT + CHIPS_MISSING)
    assert mechanism.last_reset_driver_wait_failed and mechanism.last_reset_tray_repower
    assert cut == [["5"]] and "reset_driver_wait_gave_up" in [n for n, _ in events]


def test_the_recount_proves_the_tray_repower():
    assert recovery_base.glx_tray_repower_ran(RECOUNT)
    assert recovery_base.ipmi_guard.TT_SMI_REPOWERED.search(RECOUNT)


class _FakeDist:
    version = "6.8.2"

    def __init__(self, root, commit, flag):
        self.root, self.commit = root, commit
        (root / "tt_smi").mkdir()
        (root / "tt_smi" / "tt_smi.py").write_text('add_argument("--glx_reset_tries")\n' if flag else "pass\n")

    def read_text(self, _name):
        return f'{{"url": "u", "vcs_info": {{"vcs": "git", "commit_id": "{self.commit}"}}}}' if self.commit else None

    def locate_file(self, rel):
        return self.root / rel


@pytest.mark.parametrize(
    "commit, flag, want",
    [
        (None, False, ("6.8.2", False)),
        (None, True, ("6.8.2", False)),  # a release never gets the flag
        ("abc123", True, ("6.8.2+gabc123", True)),
        ("abc123", False, ("6.8.2+gabc123", False)),
    ],
)
def test_only_a_tt_smi_from_git_with_the_flag_is_told_to_try_once(monkeypatch, tmp_path, commit, flag, want):
    dist = _FakeDist(tmp_path, commit, flag)
    monkeypatch.setattr(recovery_base.importlib.metadata, "distribution", lambda _n: dist)
    assert recovery_base.tt_smi_installed() == want


def test_an_unreadable_tt_smi_install_is_no_error(monkeypatch):
    monkeypatch.setattr(recovery_base.importlib.metadata, "distribution", lambda _n: 1 / 0)
    assert recovery_base.tt_smi_installed() == ("", False)


def test_reset_done_names_the_tt_smi_and_its_tries(monkeypatch):
    monkeypatch.setattr(recovery_base, "tt_smi_installed", lambda: ("6.8.2+gabc", True))
    facts = recovery_base._reset_facts
    assert facts(["tt-smi", "-r"], "") == {"tt_smi": "6.8.2+gabc"}
    assert facts(MESH_RESET, SETTLE) == {"tt_smi": "6.8.2+gabc", "tray_repower": True}
    assert facts(MESH_RESET, RECOUNT)["tries"] == 1
    again = RECOUNT + "Resetting again (try 2 of 3)...\n" + RECOUNT + "Resetting again (try 3 of 3)...\n" + RECOUNT
    assert facts(MESH_RESET, again)["tries"] == 3
