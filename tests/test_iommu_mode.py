# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Spec 03 I134: a re-added chip gets the IOMMU mode of the others back, after a rescan of ours and before the fabric
check. Fake sysfs only."""

import shutil
import threading
from types import SimpleNamespace

import pytest

import tt_device_mcp.server as srv
from tests.test_eth_timeout_retry import ADVANCING, mesh  # noqa: F401 (fixture)
from tests.test_job_kill_reset import _PRESENT
from tt_device_mcp import device_holders, health
from tt_device_mcp.fsm import ServerState
from tt_device_mcp.health import chip_state, iommu_mode, pci_writer, pcie_quiet
from tt_device_mcp.health import monitor as monitor_mod
from tt_device_mcp.health.monitors import pci
from tt_device_mcp.health.recovery import base, pcie_guard
from tt_device_mcp.health.recovery.galaxy import HOLD_FABRIC_UNVERIFIED, _route

DMA = "DMA-FQ"
MIXED = "the chips' IOMMU modes differ: 0000:04:00.0 identity, the others DMA-FQ"


class Bus:
    """A fake /sys/bus/pci: the driver's unbind and bind files and a group's type file act as the kernel's do."""

    def __init__(self, root):
        self.root, self.devices, self.driver = root, root / "devices", root / "drivers" / "tenstorrent"
        self.proc = root / "proc"
        self.driver.mkdir(parents=True)
        self.devices.mkdir()
        self.writes: list = []
        self.fail: set = set()
        self.recovering: list = []

    def add(self, *modes):
        for n, mode in enumerate(modes, len(list(self.devices.iterdir())) + 1):
            dev = self.devices / f"0000:{n:02x}:00.0"
            (dev / "iommu_group" / "devices" / dev.name).mkdir(parents=True)
            (dev / "vendor").write_text("0x1e52\n")
            (dev / "iommu_group" / "type").write_text(mode + "\n")
            (dev / "config").write_bytes(b"\x52\x1e")
            (self.proc / str(n)).mkdir(parents=True)
            (self.proc / str(n) / "pids").write_text("")
            self.bind(dev)
        return self

    def bind(self, dev):
        (dev / "driver").symlink_to(self.driver)
        (dev / "tenstorrent" / f"tenstorrent!{int(dev.name[5:7], 16)}").mkdir(parents=True)

    def modes(self):
        return [self.mode(d.name) for d in sorted(self.devices.iterdir())]

    def mode(self, bdf):
        return (self.devices / bdf / "iommu_group" / "type").read_text().strip()

    def bound(self, bdf):
        return (self.devices / bdf / "driver").exists()

    def write(self, path, text):
        self.writes.append((path.name, text))
        self.recovering.append(chip_state.recovering())
        if path.name in self.fail:
            raise OSError(16, f"{path.name} refused")
        if path.name == "unbind":
            (self.devices / text / "driver").unlink()
            shutil.rmtree(self.devices / text / "tenstorrent")
        elif path.name == "bind":
            self.bind(self.devices / text)
        else:
            assert not (path.parent.parent / "driver").exists(), "the kernel refuses the mode of a bound device"
            path.write_text(text + "\n")


@pytest.fixture
def bus(tmp_path, monkeypatch):
    b = Bus(tmp_path / "pci")
    monkeypatch.setattr(pci, "PCI_DEVICES_DIR", b.devices)
    monkeypatch.setattr(device_holders, "DRIVER_PROC_DIR", str(b.proc))
    monkeypatch.setattr(iommu_mode, "_write", b.write)
    monkeypatch.setattr(iommu_mode, "REBIND_SETTLE_SEC", 0.0)
    monkeypatch.setattr(iommu_mode, "BIND_RETRY_SEC", 0.0)
    monkeypatch.setattr(monitor_mod, "fabric_check_configured", lambda: True)
    for name in ("last_fabric_skipped", "last_fabric_output", "last_fabric_output_at"):
        monkeypatch.setattr(srv.health_monitor, name, getattr(srv.health_monitor, name))  # put back after the test
    return b


@pytest.fixture
def check(bus, monkeypatch):
    """Run the fabric check; it records the modes it starts on."""
    seen: list = []

    async def body(timeout_sec):
        seen.append(bus.modes())
        return True, "ok"

    monkeypatch.setattr(srv.health_monitor, "_verify_fabric_health_timed", body)

    async def run():
        return await srv.health_monitor.verify_fabric_health()

    return SimpleNamespace(run=run, seen=seen)


def _rows():
    return health.read_health_events(kinds={"iommu_mode_restore"})


@pytest.mark.asyncio
@pytest.mark.parametrize("mode, other", [(DMA, "identity"), ("identity", DMA)])
async def test_the_odd_chip_gets_the_others_mode_before_the_check(bus, check, mode, other):
    bus.add(*[mode] * 7, other)
    assert (await check.run())[0] is True
    odd = "0000:08:00.0"
    assert bus.writes == [("unbind", odd), ("type", mode), ("bind", odd)], "no other chip is touched"
    assert check.seen == [[mode] * 8] and bus.bound(odd)
    assert bus.recovering == [True] * 3 and not chip_state.recovering()
    assert [(r["ok"], r["chips"], r["mode"]) for r in _rows()] == [(True, [odd], mode)]


@pytest.mark.asyncio
async def test_ten_wrong_chips_of_32_are_all_put_right_and_the_next_check_finds_nothing_to_do(bus, check):
    bus.add(*[DMA] * 22, *["identity"] * 10)
    assert (await check.run())[0] is True
    assert (
        check.seen == [[DMA] * 32] and len(bus.writes) == 30 and all(bus.bound(d.name) for d in bus.devices.iterdir())
    )
    assert (await check.run())[0] is True
    assert len(bus.writes) == 30 and len(_rows()) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "modes",
    [[DMA] * 4, ["identity"] * 4, [DMA, "identity"], [DMA] * 5 + ["identity"] * 3, ["blocked"] * 4 + [DMA], []],
)
async def test_one_mode_or_no_clear_majority_writes_nothing(bus, check, modes):
    bus.add(*modes)
    assert (await check.run())[0] is True
    assert bus.writes == [] and len(check.seen) == 1 and _rows() == []


@pytest.mark.asyncio
async def test_a_chip_that_shares_its_group_is_left_alone(bus, check):
    bus.add(DMA, DMA, DMA, "identity")
    (bus.devices / "0000:04:00.0" / "iommu_group" / "devices" / "0000:04:00.1").mkdir()
    assert (await check.run())[0] is True
    assert bus.writes == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "block", ["held", "holders unreadable", "off the bus", "no firmware", "fenced", "step", "wedged"]
)
async def test_a_chip_in_use_or_in_recovery_is_not_unbound_and_the_check_does_not_run(bus, check, monkeypatch, block):
    bus.add(DMA, DMA, DMA, "identity")
    if block == "held":
        (bus.proc / "4" / "pids").write_text("4242\n4242\n")
    elif block == "holders unreadable":
        (bus.proc / "4" / "pids").unlink()
    elif block == "off the bus":
        (bus.devices / "0000:04:00.0" / "config").write_bytes(b"\xff\xff")
    elif block == "no firmware":
        (bus.devices / "0000:04:00.0" / "tenstorrent" / "tenstorrent!4" / "tt_heartbeat").write_text("4294967295\n")
    elif block == "fenced":
        monkeypatch.setattr(chip_state, "_present", lambda: ["4"])
        chip_state.fence(["4"], "test")
    elif block == "step":
        chip_state.set_recovering("scope", True)
    else:
        monkeypatch.setattr(pci_writer.PCI_WRITER, "latched_at", 1.0)
    ok, detail = await check.run()
    assert ok is None and detail == f"{MIXED}; last repair: {_rows()[0]['why']}"
    assert bus.writes == [] and check.seen == [], "a pass by luck would lift the hold"
    assert [r["ok"] for r in _rows()] == [False]


@pytest.mark.asyncio
async def test_the_repair_is_retried_at_each_check_and_the_check_runs_once_it_worked(bus, check):
    bus.add(DMA, DMA, DMA, "identity")
    (bus.proc / "4" / "pids").write_text("4242\n")
    for _ in range(2):
        ok, detail = await check.run()
        assert ok is None and "pid(s) 4242 hold it" in detail
        assert srv._last_77_awaited(), "the hold re-checks every 30 s and spends no retry"
    assert len(_rows()) == 2 and check.seen == []
    (bus.proc / "4" / "pids").write_text("")
    assert (await check.run())[0] is True
    assert check.seen == [[DMA] * 4] and iommu_mode.mismatch() == ""


@pytest.mark.asyncio
async def test_a_holder_of_other_chips_does_not_stop_the_repair_of_a_free_one(bus, check):
    """A telemetry server that opened every chip at its start holds all but the one added back since."""
    bus.add(DMA, DMA, DMA, "identity", "identity", DMA)
    for n in "12356":
        (bus.proc / n / "pids").write_text("4242\n")
    assert (await check.run())[0] is None
    assert bus.modes() == [DMA] * 4 + ["identity", DMA] and {t for _, t in bus.writes} == {"0000:04:00.0", DMA}
    assert "0000:05:00.0 not touched: pid(s) 4242 hold it" in _rows()[0]["why"]


@pytest.mark.asyncio
async def test_the_mode_the_chips_agreed_on_before_the_drop_beats_the_majority_after_it(bus, check):
    bus.add(*[DMA] * 8)
    await check.run()
    for n in range(1, 7):
        (bus.devices / f"0000:{n:02x}:00.0" / "iommu_group" / "type").write_text("identity\n")
    await check.run()
    assert bus.modes() == [DMA] * 8 and len(bus.writes) == 18


@pytest.mark.asyncio
async def test_a_lost_or_fenced_chip_stays_unread_after_the_repair_of_another(bus, check, monkeypatch):
    bus.add(DMA, DMA, DMA, "identity")
    monkeypatch.setattr(chip_state, "_present", lambda: ["1", "2"])
    chip_state.mark_lost(["1"], "test")
    chip_state.fence(["2"], "test")
    await check.run()
    assert bus.modes() == [DMA] * 4
    assert chip_state.read_blocked("1") and chip_state.read_blocked("2")


@pytest.fixture
def rescan(bus, monkeypatch):
    """A rescan of ours that adds one chip back in the boot default."""
    monkeypatch.setattr(pcie_guard, "tt_endpoints", lambda: {"x": SimpleNamespace(root_port="0000:00:01.1")})
    monkeypatch.setattr(pcie_guard, "tt_root_ports", lambda eps: ["0000:00:01.1"])
    monkeypatch.setattr(pcie_guard, "_rescan_below", lambda port: bool(bus.add("identity")))


@pytest.mark.asyncio
async def test_a_rescan_repairs_the_chip_it_added_back_at_once_by_the_mode_seen_before_it(bus, rescan):
    bus.add(DMA)  # one chip left: no majority after the rescan
    chip_state.set_recovering("op:1", True)
    chip_state.set_recovering("op:1", False)
    assert pcie_quiet.active(), "right after a reset step"
    await base.pci_rescan("test")
    assert bus.modes() == [DMA, DMA] and [r["ok"] for r in _rows()] == [True]


@pytest.mark.asyncio
async def test_a_rescan_during_a_reset_step_unbinds_no_chip(bus, rescan):
    bus.add(DMA)
    chip_state.set_recovering("op:1", True)
    await base.pci_rescan("test")
    assert bus.modes() == [DMA, "identity"] and bus.writes == [] and _rows() == []


@pytest.mark.asyncio
async def test_a_failed_repair_does_not_fail_the_rescan(bus, rescan):
    bus.add(DMA)
    bus.fail = {"unbind"}
    await base.pci_rescan("test")
    assert [r["ok"] for r in _rows()] == [False]


@pytest.mark.asyncio
async def test_the_check_waits_out_the_settle_of_a_repair_made_after_a_rescan(bus, check, rescan, monkeypatch):
    monkeypatch.setattr(iommu_mode, "REBIND_SETTLE_SEC", 0.3)
    bus.add(DMA)
    await base.pci_rescan("test")
    assert iommu_mode.settle_left() > 0
    await check.run()
    assert iommu_mode.settle_left() == 0 and len(check.seen) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("when", ["before", "after"])
async def test_a_chip_off_the_bus_stops_the_check(bus, check, monkeypatch, when):
    bus.add(DMA, DMA, DMA, "identity")
    monkeypatch.setattr(pci, "chips_off_bus", lambda: ["2"] if when == "before" or bus.writes else [])
    ok, detail = await check.run()
    assert ok is False and "off the bus" in detail
    assert check.seen == [] and bool(bus.writes) == (when == "after")


@pytest.mark.asyncio
async def test_a_failed_check_after_a_mixed_one_is_a_failure_for_the_10_min_bound(bus, check, monkeypatch):
    bus.add(DMA, DMA, DMA, "identity")
    (bus.proc / "4" / "pids").write_text("4242\n")
    assert (await check.run())[0] is None and srv._last_77_awaited()
    monkeypatch.setattr(pci, "chips_off_bus", lambda: ["2"])
    _, evidence = await quick(monkeypatch, run_fabric=True)
    assert evidence["fabric"]["ok"] is False
    assert not srv._last_77_awaited(), "the power cycle after a failed check would wait for the check window"


@pytest.mark.asyncio
@pytest.mark.parametrize("step", ["unbind", "type"])
async def test_a_failed_step_is_logged_and_the_check_does_not_run(bus, check, step):
    bus.add(*[DMA] * 6, "identity", "identity")
    bus.fail = {step}
    ok, detail = await check.run()
    assert ok is None and "0000:07:00.0 identity, 0000:08:00.0 identity, the others DMA-FQ" in detail
    assert check.seen == [] and not chip_state.recovering()
    assert bus.bound("0000:07:00.0"), "the driver is bound again after a failed mode write"
    assert {t for _, t in bus.writes if t != DMA} == {"0000:07:00.0", "0000:08:00.0"}, "one failure stops no other chip"
    assert [r["ok"] for r in _rows()] == [False] and f"{step} refused" in _rows()[0]["why"]


@pytest.mark.asyncio
@pytest.mark.parametrize("failures", [1, 2])
async def test_a_failed_bind_is_tried_once_more_and_a_chip_without_a_driver_fails_the_check(
    bus, check, monkeypatch, failures
):
    bus.add(DMA, DMA, DMA, "identity")
    left = [failures]

    def write(path, text):
        if path.name == "bind" and left[0]:
            left[0] -= 1
            raise OSError(5, "bind refused")
        bus.write(path, text)

    monkeypatch.setattr(iommu_mode, "_write", write)
    ok, detail = await check.run()
    if failures == 1:
        assert ok is True and bus.bound("0000:04:00.0") and _rows()[0]["ok"] is True
    else:
        assert ok is False and "0000:04:00.0 has no driver" in detail and check.seen == []


@pytest.mark.asyncio
async def test_a_mode_that_did_not_take_is_a_failure(bus, check, monkeypatch):
    bus.add(DMA, DMA, DMA, "identity")
    real = bus.write
    monkeypatch.setattr(iommu_mode, "_write", lambda p, t: None if p.name == "type" else real(p, t))
    assert (await check.run())[0] is None
    assert "shows mode identity, driver bound" in _rows()[0]["why"]


@pytest.mark.asyncio
async def test_a_hanging_unbind_ends_at_the_bound_and_fails_the_check(bus, check, monkeypatch):
    bus.add(DMA, DMA, DMA, "identity")
    go = threading.Event()
    monkeypatch.setattr(iommu_mode, "_write", lambda p, t: go.wait(10))
    monkeypatch.setattr(pci_writer, "PCI_SYSFS_WRITE_TIMEOUT_SEC", 0.1)
    try:
        ok, detail = await check.run()
        assert ok is False and "was not run" in detail and check.seen == []
        assert pci_writer.PCI_WRITER.latched and not chip_state.recovering()
        assert [r["ok"] for r in _rows()] == [False]
    finally:
        go.set()


@pytest.mark.asyncio
async def test_a_hang_after_a_rescan_fails_the_rescan_and_the_check_while_it_is_stuck(bus, check, rescan, monkeypatch):
    bus.add(DMA)
    go = threading.Event()

    def write(path, text):
        bus.write(path, text)
        if path.name == "bind":
            go.wait(10)

    monkeypatch.setattr(iommu_mode, "_write", write)
    monkeypatch.setattr(pci_writer, "PCI_SYSFS_WRITE_TIMEOUT_SEC", 0.1)
    try:
        with pytest.raises(pci_writer.PciWedged):
            await base.pci_rescan("test")
        assert bus.modes() == [DMA, DMA], "no chip is odd any more"
        ok, detail = await check.run()
        assert ok is False and "was not run" in detail and check.seen == []
    finally:
        go.set()


@pytest.mark.asyncio
async def test_a_chip_unbound_for_its_mode_is_not_counted_as_missing(monkeypatch):
    sampler = srv.sampler
    monkeypatch.setattr(sampler, "short_count_strikes", 0)
    chip_state.set_recovering(iommu_mode.RECOVERING_OWNER, True)
    await sampler._check_short_count(3, 4, None)
    assert sampler.short_count_strikes == 0
    chip_state.set_recovering(iommu_mode.RECOVERING_OWNER, False, reset=False)
    await sampler._check_short_count(3, 4, None)
    assert sampler.short_count_strikes == 1


@pytest.mark.asyncio
async def test_no_configured_check_touches_no_chip(bus, check, monkeypatch):
    bus.add(DMA, DMA, DMA, "identity")
    monkeypatch.setattr(monitor_mod, "fabric_check_configured", lambda: False)
    assert (await check.run())[0] is True
    assert bus.writes == []
    healthy, evidence = await quick(monkeypatch)
    assert healthy and "fabric" not in evidence


async def quick(monkeypatch, **ask):
    """The monitor's own pass over chips that answer; no fabric check is asked for."""

    async def answers(expected, log=None):
        return True, "ok"

    monkeypatch.setattr(srv.health_monitor, "_verify_device", answers)
    st = await srv.health_monitor.update("pre-job", expected=4, **{"run_fabric": False, **ask})
    return st.healthy, st.as_evidence()


@pytest.mark.asyncio
async def test_a_quick_check_gives_no_verdict_on_mixed_modes_and_unbinds_nothing(bus, check, monkeypatch):
    bus.add(DMA, DMA, DMA, "identity")
    _, evidence = await quick(monkeypatch)
    assert evidence["fabric"]["ok"] is None and evidence["fabric"]["detail"] == MIXED
    assert bus.writes == [] and check.seen == [] and srv._last_77_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("modes", [[DMA] * 4, [DMA, "identity"]])
async def test_a_quick_check_on_modes_that_agree_or_cannot_be_judged_is_as_before(bus, check, monkeypatch, modes):
    bus.add(*modes)
    healthy, evidence = await quick(monkeypatch)
    assert healthy and "fabric" not in evidence


@pytest.mark.asyncio
@pytest.mark.parametrize("held", [False, True])
async def test_with_the_automatic_pass_off_the_repair_runs_and_opens_no_mesh(bus, check, monkeypatch, held):
    monkeypatch.setenv("TT_DEVICE_MCP_AUTO_FABRIC", "0")
    bus.add(DMA, DMA, DMA, "identity")
    if held:
        (bus.proc / "4" / "pids").write_text("4242\n")
    healthy, evidence = await quick(monkeypatch, run_fabric=True)
    assert check.seen == []
    if held:
        assert evidence["fabric"]["ok"] is None and "pid(s) 4242 hold it" in evidence["fabric"]["detail"]
    else:
        assert healthy and "fabric" not in evidence and bus.modes() == [DMA] * 4


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["pre-job", "post-job"])
async def test_the_gate_holds_a_healthy_box_with_mixed_modes_names_them_and_resets_nothing(
    mesh, bus, check, monkeypatch, phase  # noqa: F811
):
    """No job starts. The idle re-check, which repairs first, is what lifts the hold."""
    monkeypatch.setenv("TT_DEVICE_MCP_FABRIC_CHECK_CMD", "true")
    monkeypatch.setattr(srv, "_hugepages_shortfall", lambda: None)
    mesh["eth"] = ADVANCING
    srv.fsm.on_readings(srv._healthy_reading())
    bus.add(DMA, DMA, DMA, "identity")
    (bus.proc / "4" / "pids").write_text("4242\n")
    await srv._device_health_gate(None, phase=phase, run_fabric=False)
    assert srv.fsm.state is ServerState.RECOVERING and MIXED in srv.fsm.record.detail
    assert srv._device_unavailable_for_tenant() and mesh["resets"] == [] and bus.writes == []
    assert srv._idle_relift_armed() == (False, True, False), "a re-check, never the generic reset"
    assert srv._last_77_awaited() and srv._fabric_77_no_reset_cause()


@pytest.mark.parametrize("auto", [True, False])
def test_a_recorded_no_verdict_holds_a_present_mesh_that_carries_a_hold(auto):
    ev = {**_PRESENT, "healthy": True, "off_bus": 0, "frozen_chips": 0, "fabric_ran": True, "fabric_ok": None}
    assert _route(**ev, fabric_auto=auto) == HOLD_FABRIC_UNVERIFIED


def test_the_settle_outlasts_the_dead_chip_watchs_excuse():
    from tt_device_mcp import telemetry

    assert iommu_mode.REBIND_SETTLE_SEC > telemetry.POST_STEP_AER_QUIET_SEC + 2 * telemetry.LINK_WATCH_SEC
