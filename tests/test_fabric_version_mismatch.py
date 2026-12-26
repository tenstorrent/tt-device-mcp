# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0

"""Spec 03 I133: chips that run mixed firmware bundles are a configuration state, never a device fault. A fabric check the validator stopped because the chips run different firmware bundles measured
nothing. It is read as could-not-check (never a measured fault), names both versions and the chip, and no reset, ladder
rung, sweep or power cycle runs while it stands; the device stays held until a fabric pass verifies it."""

import asyncio

import pytest

from tests.test_fabric_check_reason import _run_wrapper
from tests.test_startup_fabric_hugepages import _hold_77
from tt_device_mcp import server as srv
from tt_device_mcp.constants import FABRIC_CHECK_CANNOT_CHECK_RC
from tt_device_mcp.health.monitors import fabric, hostpci, pci

# The validator's device library, when a chip runs another firmware bundle than the first chip it found.
MISMATCH = (
    "2026-12-22 12:13:02.123 | critical | UMD | Firmware bundle version mismatch for device 3: "
    "expected 19.11.0, got 19.17.1 (assert.hpp:104)\n"
)


def test_the_mismatch_names_both_versions_and_is_no_fault():
    assert fabric.version_mismatch(MISMATCH) == ("3", "19.11.0", "19.17.1")
    assert fabric.version_mismatch("fabric open FAILED (rc=1)\n") is None
    ok, detail = fabric.classify(1, MISMATCH)
    assert ok is None, "a version mismatch measured no link: could not check, never unhealthy"
    assert "19.11.0" in detail and "19.17.1" in detail and "device 3" in detail and "flash every chip" in detail


def test_the_wrapper_exits_77_on_the_mismatch(tmp_path):
    r = _run_wrapper(tmp_path, MISMATCH, 1)
    assert r.returncode == FABRIC_CHECK_CANNOT_CHECK_RC, r.stderr
    assert "expected 19.11.0, got 19.17.1" in r.stderr


@pytest.mark.asyncio
async def test_the_override_path_latches_the_mismatch_and_a_clean_run_clears_it(monkeypatch, tmp_path, clear_job_state):
    monkeypatch.setattr(srv, "job_log_dir", tmp_path)
    monkeypatch.setattr(srv, "jobs", {})
    monkeypatch.setattr(srv, "_action_row", None, raising=False)
    events = []
    monkeypatch.setattr("tt_device_mcp.health.monitor.health_event", lambda kind, **f: events.append((kind, f)))
    out = tmp_path / "out.txt"
    out.write_text(MISMATCH)
    monkeypatch.setenv("TT_DEVICE_MCP_FABRIC_CHECK_CMD", f"cat {out}; exit 1")

    ok, detail = await srv.health_monitor.verify_fabric_health(timeout_sec=10)

    assert ok is None and "19.17.1" in detail
    assert "19.11.0" in srv.health_monitor.fabric_version_mismatch
    assert (
        "fabric_version_mismatch",
        {"device": "3", "first": "19.11.0", "other": "19.17.1", "chips": "", "cmd": f"cat {out}; exit 1"},
    ) in events

    monkeypatch.setenv("TT_DEVICE_MCP_FABRIC_CHECK_CMD", "exit 0")
    ok, _ = await srv.health_monitor.verify_fabric_health(timeout_sec=10)
    assert ok is True and srv.health_monitor.fabric_version_mismatch == ""


def _chips(monkeypatch, tmp_path, present):
    for i in range(present):
        (tmp_path / str(i)).write_text("")
    monkeypatch.setattr(srv, "TT_DEV_DIR", str(tmp_path))
    monkeypatch.setattr(srv.health_monitor, "expected", lambda n: 32)


@pytest.mark.asyncio
async def test_no_reset_class_step_runs_while_the_mismatch_stands(monkeypatch, tmp_path):
    _chips(monkeypatch, tmp_path, 32)
    events = []
    monkeypatch.setattr(srv, "health_event", lambda kind, **f: events.append(kind))
    monkeypatch.setattr(srv, "_version_mismatch_logged", "")
    lines = []
    monkeypatch.setattr(srv.health_monitor, "fabric_version_mismatch", "")
    assert not await srv._hold_blocks(lines.append, context="power cycle")
    monkeypatch.setattr(
        srv.health_monitor, "fabric_version_mismatch", fabric.version_mismatch_detail("3", "19.11.0", "19.17.1")
    )
    for _ in range(2):
        assert await srv._hold_blocks(lines.append, context="power cycle")
    assert events.count("reset_suppressed_version_mismatch") == 1 and len(lines) == 1, "logged once per mismatch"
    assert "no reset, ladder or power cycle" in lines[0] and "19.17.1" in lines[0]


@pytest.mark.asyncio
async def test_the_hold_deadline_escalation_climbs_no_rung_on_a_mismatch(monkeypatch, tmp_path, clear_job_state):
    _hold_77(monkeypatch, tmp_path, last_fabric_ok=False)
    monkeypatch.setattr(
        srv.health_monitor, "fabric_version_mismatch", fabric.version_mismatch_detail("3", "19.11.0", "19.17.1")
    )
    climbed = []

    async def rung(*a, **k):
        climbed.append(a)

    monkeypatch.setattr(srv.galaxy_recovery, "_escalate_stuck_hold", rung)
    monkeypatch.setattr(srv.galaxy_recovery, "_escalate_offbus_stuck_hold", rung)

    await srv._force_escalate_stuck_hold()

    assert climbed == []
    await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_a_chip_off_the_bus_is_recovered_as_usual_under_a_mismatch(monkeypatch, tmp_path):
    """The mismatch blocks only while the bus is whole: a chip that left it since is a fault of its own."""
    _chips(monkeypatch, tmp_path, 31)
    monkeypatch.setattr(srv, "health_event", lambda kind, **f: None)
    monkeypatch.setattr(
        srv.health_monitor, "fabric_version_mismatch", fabric.version_mismatch_detail("3", "19.11.0", "19.17.1")
    )
    assert not await srv._hold_blocks(lambda m: None, context="power cycle")


def test_the_mismatch_line_is_read_in_its_variants():
    assert fabric.version_mismatch("firmware bundle version mismatch: expected: 19.11.0 got: 19.17.1") == (
        "?",
        "19.11.0",
        "19.17.1",
    )
    assert fabric.version_mismatch(
        "Firmware bundle version mismatch for device 12, expected v19.11.0, got v19.17.1"
    ) == (
        "12",
        "19.11.0",
        "19.17.1",
    )


def _fw(monkeypatch, tmp_path, versions):
    """A sysfs class dir whose chip i runs versions[i], behind PCI address 0000:{i+1:02x}:00.0."""
    cls, bus = tmp_path / "class", tmp_path / "bus"
    for i, ver in enumerate(versions):
        dev = bus / f"0000:{i + 1:02x}:00.0"
        dev.mkdir(parents=True)
        chip = cls / f"tenstorrent!{i}"
        chip.mkdir(parents=True)
        (chip / "tt_fw_bundle_ver").write_text(ver + "\n")
        (chip / "device").symlink_to(dev)
    monkeypatch.setattr(pci, "SYSFS_CLASS_DIR", cls)


TRAY = ["19.11.0.0"] * 8 + ["19.17.1.0"] * 24  # one tray's board swapped for one on an older bundle
TRAY_SAYS = "mixed firmware: 8 chips 19.11.0.0 (" + ", ".join(f"0000:{i:02x}:00.0" for i in range(1, 9))
TRAY_SAYS += "), 24 chips 19.17.1.0"


def test_mixed_firmware_is_named_with_its_chips(monkeypatch, tmp_path):
    _fw(monkeypatch, tmp_path, TRAY)
    assert hostpci.mixed_fw_bundles() == TRAY_SAYS
    assert any(w.startswith(TRAY_SAYS) and "flash every chip" in w for w in hostpci.version_floor_warnings())


def test_one_bundle_on_every_chip_is_not_mixed(monkeypatch, tmp_path):
    _fw(monkeypatch, tmp_path, ["19.17.1.0"] * 32)
    assert hostpci.mixed_fw_bundles() == ""


@pytest.mark.asyncio
async def test_mixed_firmware_read_off_the_chips_blocks_every_reset_class_step(monkeypatch, tmp_path):
    """No validator run needed: the chips' own bundles hold the reset, ladder, power cycle and holder scan off."""
    _fw(monkeypatch, tmp_path, TRAY)
    devs = tmp_path / "dev"
    devs.mkdir()
    _chips(monkeypatch, devs, 32)
    events, lines = [], []
    monkeypatch.setattr(srv, "health_event", lambda kind, **f: events.append(kind))
    monkeypatch.setattr(srv, "_version_mismatch_logged", "")
    for _ in range(2):
        assert await srv._hold_blocks(lines.append, context="power cycle")
    assert events.count("reset_suppressed_version_mismatch") == 1 and len(lines) == 1
    assert TRAY_SAYS in lines[0] and "not a device fault" in lines[0]


@pytest.mark.asyncio
async def test_the_fabric_verdict_names_the_chips_bundles(monkeypatch, tmp_path, clear_job_state):
    _fw(monkeypatch, tmp_path, TRAY)
    monkeypatch.setattr(srv, "job_log_dir", tmp_path)
    monkeypatch.setattr(srv, "jobs", {})
    monkeypatch.setattr("tt_device_mcp.health.monitor.health_event", lambda kind, **f: None)
    out = tmp_path / "out.txt"
    out.write_text(MISMATCH)
    monkeypatch.setenv("TT_DEVICE_MCP_FABRIC_CHECK_CMD", f"cat {out}; exit 1")

    ok, detail = await srv.health_monitor.verify_fabric_health(timeout_sec=10)

    assert ok is None and TRAY_SAYS in detail, detail


@pytest.mark.asyncio
async def test_the_gate_holds_a_failed_check_under_mixed_firmware_and_resets_nothing(monkeypatch, tmp_path):
    from tests.conftest import fsm_healthy
    from tests.test_boot_fabric_reverify import _broker
    from tt_device_mcp.fsm import ServerFsm

    _fw(monkeypatch, tmp_path, TRAY)
    failed = (False, {"snapshot": {"ok": True}, "fabric": {"ok": None, "detail": "fabric check cannot run"}})
    events, seen = _broker(monkeypatch, tmp_path, ServerFsm(tmp_path / "fsm.json"), verdict=failed)
    fsm_healthy(srv)
    monkeypatch.setattr(srv, "_version_mismatch_logged", "")

    await srv._device_health_gate(None, phase="post-job", run_fabric=True, force_fabric=True)

    assert seen["resets"] == 0 and seen["rungs"] == [], "a reset or rung ran under mixed firmware"
    assert "reset_suppressed_version_mismatch" in [name for name, _ in events]
    assert srv.fsm.state is not srv.ServerState.HEALTHY and TRAY_SAYS in srv._device_unavailable_for_tenant()
