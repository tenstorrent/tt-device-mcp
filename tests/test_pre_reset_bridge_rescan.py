# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Spec 04 I69: before a mesh reset the ladder rescans the bus below the recorded bridge of every chip it removed.

A chip the broker removed has no node, so the reset's wait for every chip cannot see it until a rescan lists it
again. The rescan is aimed at that chip's recorded bridge only, runs before the reset launches, never blocks the
reset, and releases nothing: the full check, fabric included, still decides the lift. Device-free.
"""

import asyncio

import pytest

from tests.test_ipmi_guard import MESH, ladder  # noqa: F401 - the fixture
from tt_device_mcp import server as srv
from tt_device_mcp.health.monitors import pci
from tt_device_mcp.health.recovery import base as recovery_base
from tt_device_mcp.health.recovery import pcie_guard

REMOVED = "31"
REC = {"bdf": "0000:ff:00.0", "bridge": "0000:fe:01.1"}


def _sysfs(monkeypatch, tmp_path, *, bridge="0000:fe:01.1", occupied=False):
    """A bridge whose secondary bus is the removed chip's bus (0xff), with one bus node to rescan."""
    devs = tmp_path / "pcisys"
    devs.mkdir()
    monkeypatch.setattr(pci, "PCI_DEVICES_DIR", devs)
    monkeypatch.setattr(pcie_guard, "_pci_dir", lambda: devs)
    port = devs / bridge
    (port / "pci_bus" / "0000:ff").mkdir(parents=True)
    (port / "secondary_bus_number").write_text("255\n")
    if occupied:
        (devs / "0000:ff:00.0").mkdir()
    return port / "pci_bus" / "0000:ff" / "rescan"


def _rig(monkeypatch, rig, rescan_file, rc=0, text=""):
    """Journal each launch with whether the bridge rescan had been written by then."""
    order: list = []

    async def run_scoped(argv, log, owner="", on_output=None):
        order.append(("launch", rescan_file.exists()))
        rig["launches"].append(list(argv))
        return rc, text

    async def no_sleep(_):
        return None

    monkeypatch.setattr(rig["m"], "run_scoped", run_scoped)
    monkeypatch.setattr(recovery_base, "BRIDGE_RESCAN_SETTLE_SEC", 0)
    monkeypatch.setattr(recovery_base.pci, "removed_chip_ids", lambda: [REMOVED])

    async def to_thread(fn, *a, **k):
        return fn(*a, **k)

    monkeypatch.setattr(srv.asyncio, "to_thread", to_thread)
    return order


def _events(rig, kind):
    return [f for k, f in rig["events"] if k == kind]


@pytest.mark.asyncio
async def test_the_removed_chips_bridge_is_rescanned_before_the_mesh_reset_launches(
    ladder, monkeypatch, tmp_path  # noqa: F811
):
    """A mesh reset alone cannot bring a removed chip back; the rescan of its root port has to come first."""
    rig = ladder
    rescan = _sysfs(monkeypatch, tmp_path)
    pci.REMOVED_CHIPS[REMOVED] = dict(REC)
    order = _rig(monkeypatch, rig, rescan)
    await rig["m"].reset_with_quiesce(MESH, lambda m: None)
    assert rescan.read_text() == "1"
    assert order == [("launch", True)], "the bridge rescan came after the reset launched"
    done = _events(rig, "pci_rescan_before_reset")
    assert len(done) == 1 and done[0]["bridges"] == [REC["bridge"]] and done[0]["ok"] is True


@pytest.mark.asyncio
async def test_a_bridge_that_no_longer_proves_out_is_not_rescanned_and_the_reset_still_runs(
    ladder, monkeypatch, tmp_path  # noqa: F811
):
    rig = ladder
    rescan = _sysfs(monkeypatch, tmp_path, occupied=True)
    pci.REMOVED_CHIPS[REMOVED] = dict(REC)
    order = _rig(monkeypatch, rig, rescan)
    await rig["m"].reset_with_quiesce(MESH, lambda m: None)
    assert not rescan.exists() and order == [("launch", False)]
    assert _events(rig, "pci_rescan_before_reset_skipped")[0]["reason"] == "no_usable_bridge"


@pytest.mark.asyncio
async def test_a_failed_bridge_rescan_never_blocks_the_reset(ladder, monkeypatch, tmp_path):  # noqa: F811
    rig = ladder
    rescan = _sysfs(monkeypatch, tmp_path)
    pci.REMOVED_CHIPS[REMOVED] = dict(REC)
    order = _rig(monkeypatch, rig, rescan)

    def boom(bridges):
        raise OSError("rescan refused")

    monkeypatch.setattr(pcie_guard, "rescan_bridge_buses", boom)
    await rig["m"].reset_with_quiesce(MESH, lambda m: None)
    assert order == [("launch", False)]
    assert _events(rig, "pci_rescan_before_reset")[0]["ok"] is False


@pytest.mark.asyncio
async def test_a_rescan_that_wedges_the_pci_writer_refuses_the_reset(ladder, monkeypatch, tmp_path):  # noqa: F811
    """I76: a timed-out sysfs write holds the kernel's PCI lock; no reset runs behind it, and the sampler stays armed."""
    rig = ladder
    rescan = _sysfs(monkeypatch, tmp_path)
    pci.REMOVED_CHIPS[REMOVED] = dict(REC)
    order = _rig(monkeypatch, rig, rescan)

    latched = []

    def hang(bridges):
        latched.append(bridges)
        raise asyncio.TimeoutError()

    monkeypatch.setattr(pcie_guard, "rescan_bridge_buses", hang)
    # the writer latches only once the rescan timed out, so the gate ahead of the rescan lets the reset through
    monkeypatch.setattr(recovery_base, "pci_wedged_refusal", lambda ctx, log: "PCI-wedged (test)" if latched else "")
    rc, text = await rig["m"].reset_with_quiesce(MESH, lambda m: None)
    assert rc is None and "PCI-wedged" in text and order == []
    assert rig["m"].reset_in_flight is False


@pytest.mark.asyncio
async def test_a_reset_with_no_removed_chip_rescans_no_bridge(ladder, monkeypatch, tmp_path):  # noqa: F811
    rig = ladder
    rescan = _sysfs(monkeypatch, tmp_path)
    order = _rig(monkeypatch, rig, rescan)
    monkeypatch.setattr(recovery_base.pci, "removed_chip_ids", lambda: [])
    await rig["m"].reset_with_quiesce(MESH, lambda m: None)
    assert not rescan.exists() and order == [("launch", False)]
    assert _events(rig, "pci_rescan_before_reset") == []


@pytest.mark.asyncio
async def test_a_non_mesh_reset_does_not_rescan_a_bridge(ladder, monkeypatch, tmp_path):  # noqa: F811
    rig = ladder
    rescan = _sysfs(monkeypatch, tmp_path)
    pci.REMOVED_CHIPS[REMOVED] = dict(REC)
    order = _rig(monkeypatch, rig, rescan)
    await rig["m"].reset_with_quiesce(["tt-smi", "-r", "0"], lambda m: None)
    assert not rescan.exists() and order == [("launch", False)]


def test_rescan_bridge_buses_writes_only_the_named_bridges_and_raises_when_none_could_be(monkeypatch, tmp_path):
    rescan = _sysfs(monkeypatch, tmp_path)
    other = tmp_path / "pcisys" / "0000:c0:01.1" / "pci_bus" / "0000:c1"
    other.mkdir(parents=True)
    assert pcie_guard.rescan_bridge_buses([REC["bridge"]]) == [REC["bridge"]]
    assert rescan.read_text() == "1" and not (other / "rescan").exists()
    with pytest.raises(OSError):
        pcie_guard.rescan_bridge_buses(["0000:aa:01.1"])


def test_the_two_settle_constants_have_two_names():
    """The bridge rescan's settle and the holder scan's own rescan settle are different knobs: one name each."""
    from tt_device_mcp import constants

    assert not hasattr(recovery_base, "PRE_RESET_RESCAN_SETTLE_SEC")
    assert recovery_base.BRIDGE_RESCAN_SETTLE_SEC == 3 and constants.PRE_RESET_RESCAN_SETTLE_SEC == 1.0


def test_one_rescan_helper_serves_the_root_port_and_the_bridge_rescan(monkeypatch, tmp_path):
    """A port that cannot be written is skipped and journaled the same way on both paths; one good bus is enough."""
    rows = []
    monkeypatch.setattr(pcie_guard, "health_event", lambda kind, **f: rows.append((kind, f)))
    rescan = _sysfs(monkeypatch, tmp_path)
    broken = tmp_path / "pcisys" / "0000:c0:01.1" / "pci_bus" / "0000:c1" / "rescan"
    broken.mkdir(parents=True)  # a directory: the write fails with an OSError
    assert pcie_guard._rescan_below(REC["bridge"]) is True and rescan.read_text() == "1"
    assert pcie_guard._rescan_below("0000:c0:01.1") is False
    assert pcie_guard._rescan_below("0000:aa:01.1") is False
    assert [(k, f["port"]) for k, f in rows] == [
        ("pci_rescan_port_skipped", "0000:c0:01.1"),
        ("pci_rescan_port_skipped", "0000:aa:01.1"),
    ]
    assert pcie_guard.rescan_bridge_buses([REC["bridge"], "0000:c0:01.1"]) == [REC["bridge"]]


@pytest.mark.asyncio
@pytest.mark.parametrize("wedges", [False, True], ids=["reset-goes-on", "reset-refused"])
async def test_the_log_says_the_reset_goes_on_only_when_nothing_refuses_it(
    ladder, monkeypatch, tmp_path, wedges  # noqa: F811
):
    """A rescan that timed out says ``the reset goes on`` only when the PCI writer is not latched wedged."""
    rig = ladder
    rescan = _sysfs(monkeypatch, tmp_path)
    pci.REMOVED_CHIPS[REMOVED] = dict(REC)
    _rig(monkeypatch, rig, rescan)

    latched: list = []

    def hang(bridges):
        latched.append(bridges)
        raise asyncio.TimeoutError()

    monkeypatch.setattr(pcie_guard, "rescan_bridge_buses", hang)
    # the writer latches only once the rescan timed out (the gate ahead of the rescan lets the reset through)
    monkeypatch.setattr(
        recovery_base, "pci_wedged_refusal", lambda ctx, log: "PCI-wedged (test)" if wedges and latched else ""
    )
    lines: list = []
    await rig["m"].reset_with_quiesce(MESH, lines.append)
    said = [line for line in lines if "before the mesh reset could not run" in line]
    assert len(said) == 1
    assert ("is refused" in said[0]) is wedges and ("goes on" in said[0]) is not wedges
