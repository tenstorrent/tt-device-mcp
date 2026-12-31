# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""What the broker does with a mesh reset's output, and the one rescan after it (spec 04 I81, I97, I123).

tt-smi -glx_reset re-powers every tray and waits for every chip by itself. The broker starts nothing while it runs; after
it, one PCI rescan runs only when a chip is still missing. Device-free: fake backends and a fake sysfs.
"""

from __future__ import annotations

import asyncio

import pytest

from tt_device_mcp import privileges
from tt_device_mcp.health.recovery import base as recovery_base
from tt_device_mcp.health.recovery import pcie_guard

_real_sleep = asyncio.sleep
SETTLE_START = "\033[93mWaiting for 30 seconds: 0\033[0m"
SETTLE = SETTLE_START + "".join(f"\r\033[93mWaiting for 30 seconds: {i}\033[0m" for i in range(1, 31)) + "\n"
MESH_RESET = ["tt-smi", "-glx_reset"]


class FakeSysfs:
    """Counts PCI rescans and decides which removed chips each one brings back."""

    def __init__(self, back_after: int = 1):
        self.rescans = 0
        self.back_after = back_after  # rescans needed before the removed chips reappear

    def rescan(self):
        self.rescans += 1
        return ["0000:00:01.0"]

    def returned(self, isolated):
        return sorted(isolated, key=int) if self.rescans >= self.back_after else []


def _mechanism(monkeypatch, isolated: set, sysfs: FakeSysfs, events: list):
    monkeypatch.setitem(privileges._LATCHED, "systemd", False)
    monkeypatch.setattr(pcie_guard, "rescan_tt_root_ports", sysfs.rescan)
    monkeypatch.setattr(recovery_base, "returned_chips", sysfs.returned)
    monkeypatch.setattr(recovery_base, "health_event", lambda name, **kw: events.append((name, kw)))

    async def fast_sleep(sec, *a, **kw):
        await _real_sleep(min(sec, 0.05))  # the 3 s post-reset settle

    monkeypatch.setattr(recovery_base.asyncio, "sleep", fast_sleep)

    async def pollers(_active, _log):
        return []

    mechanism = recovery_base.RecoveryMechanism(
        current_boot_id=lambda: "boot",
        boot_btime_id=lambda: "0",
        scoped_reset_backend=lambda: False,
        set_device_pollers=pollers,
        set_device_op_detail=lambda _detail: None,
        begin_action_row=lambda *_a: None,
        write_action_log=lambda *_a: None,
        device_hold_episode_since=lambda: "",
        isolated_chips=lambda: isolated,
    )
    return mechanism


async def _settle(n: int = 10):
    for _ in range(n):
        await _real_sleep(0)


# --- spec 04 I97: a driver wait that gave up -----------------------------------------------------

GAVE_UP = "Didn't find all 32 chips in /dev/tenstorrent after 100 seconds, giving up\n"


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
    """A partial drop of two chips, as replayed from a Galaxy: both stay off the bus through the tray re-power and the one
    rescan after it. tt-smi gives up, so the reset ran and FAILED: the line says the re-power ran, both chips stay
    isolated for the ladder, and it is never logged as a reset that did not run or as a clean end."""
    isolated, sysfs, events, logs = {"7", "24"}, FakeSysfs(back_after=10_000), [], []
    mechanism = _mechanism(monkeypatch, isolated, sysfs, events)

    async def run_scoped(argv, log, owner, on_output=None):
        out = "Issuing RESET_PCIE_LINK on 30 devices before IPMI reset...\n" + REPOWER + SETTLE + PANIC_GAVE_UP
        on_output(out)
        return 1, out

    mechanism.run_scoped = run_scoped
    rc, _ = await mechanism.reset_with_quiesce(MESH_RESET, logs.append)

    assert rc == 1 and isolated == {"7", "24"}
    assert sysfs.rescans == 1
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


def _early_end(mechanism, rc: int = 4):
    async def run_scoped(argv, log, owner, on_output=None):
        on_output(RECOUNT)
        await _settle()
        return rc, RECOUNT + (CHIPS_MISSING if rc else "")

    mechanism.run_scoped = run_scoped


@pytest.mark.asyncio
@pytest.mark.parametrize("removed_back", [True, False], ids=["back-by-tt-smi", "still-missing"])
@pytest.mark.parametrize("output", [RECOUNT, SETTLE], ids=["pinned", "released"])
async def test_no_rescan_runs_while_tt_smi_does_and_one_after_it_only_for_a_missing_chip(
    monkeypatch, output, removed_back
):
    """Spec 04 I81."""
    isolated, sysfs, seen = {"6"}, FakeSysfs(back_after=0 if removed_back else 1), []
    mechanism = _mechanism(monkeypatch, isolated, sysfs, [])
    rc = 0 if removed_back else 4

    async def run_scoped(argv, log, owner, on_output=None):
        for chunk in (output[:16], output[16:]):
            on_output(chunk)
            await _real_sleep(0.05)
        seen.append(sysfs.rescans)
        return rc, output

    mechanism.run_scoped = run_scoped

    got, _ = await mechanism.reset_with_quiesce(MESH_RESET, lambda _m: None)

    assert got == rc and isolated == set()
    assert seen == [0], "tt-smi waits by itself"
    assert sysfs.rescans == (0 if removed_back else 1)


@pytest.mark.asyncio
async def test_no_rescan_follows_an_early_end_while_a_remove_is_blocked(monkeypatch):
    sysfs = FakeSysfs(back_after=10_000)
    mechanism = _mechanism(monkeypatch, {"6"}, sysfs, [])
    _early_end(mechanism)

    async def cut(*_a, **_k):
        return False

    monkeypatch.setattr(mechanism, "_post_reset_cut", cut)
    await asyncio.wait_for(mechanism.reset_with_quiesce(MESH_RESET, lambda _m: None), timeout=10)

    assert sysfs.rescans == 0


@pytest.mark.asyncio
async def test_a_cancel_in_the_settle_after_an_early_end_still_runs_the_whole_cleanup(monkeypatch):
    sysfs, steps, settling, settled = FakeSysfs(back_after=10_000), [], asyncio.Event(), asyncio.Event()
    mechanism = _mechanism(monkeypatch, {"6"}, sysfs, [])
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
    assert mechanism.reset_in_flight is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rc, out, took, waits",
    [
        (0, RECOUNT, 0, [30]),
        (4, RECOUNT + CHIPS_MISSING, 0, [30, 3]),
        (0, RECOUNT, 0.2, []),
        (None, RECOUNT, 0, [3]),
        (0, "", 0, []),
    ],
    ids=["good", "failed", "ran-longer", "did-not-end", "a-released-tt-smi"],
)
async def test_a_pinned_reset_that_ends_early_waits_out_the_settle(monkeypatch, rc, out, took, waits):
    """Spec 04 I123: nothing touches the chips earlier after the re-power than with a released tt-smi. The 3 s are the
    closing rescan's (I81): a chip is still missing, or the reset did not end."""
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
    assert after == ["cut", *waits], "a chip that failed POST_RESET is cut without a wait"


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
