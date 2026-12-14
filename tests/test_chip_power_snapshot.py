# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""The chip snapshot records each chip's power draw, ASIC temperature and the power limits in force,
read from the driver's hwmon files under the same gate as tt_aiclk (spec 03 I66): a file the chip
or driver lacks records null, and a lost or fenced chip is not read. Device-free: sysfs is a tmp tree."""

from __future__ import annotations

from tests.test_chip_state import ALL_ONES, clock, sysfs  # noqa: F401  (fixtures)
from tt_device_mcp.health import chip_state
from tt_device_mcp.health.monitors import pci

FIELDS = ("power_w", "asic_temp_c", "tdp_limit_w", "tdc_limit_a")
HWMON = {"power1_input": "158400000", "temp1_input": "61250", "power1_max": "160000000", "curr1_max": "220000"}


def _hwmon(sysfs, idx, files=HWMON):  # noqa: F811
    d = (sysfs["dir"] / f"tenstorrent!{idx}" / "device").resolve() / "hwmon" / "hwmon3"
    d.mkdir(parents=True, exist_ok=True)
    for name, val in files.items():
        (d / name).write_text(f"{val}\n")


def _spy(monkeypatch):
    reads = []
    real = pci._read_attr

    def read(path):
        reads.append(path)
        return real(path)

    monkeypatch.setattr(pci, "_read_attr", read)
    return reads


def _hwmon_reads(reads, idx):
    return [p.name for p in reads if "hwmon" in p.parts and f"0000:{int(idx) + 1:02x}:00.0" in p.parts]


def test_the_snapshot_records_power_temperature_and_limits_in_their_units(sysfs):  # noqa: F811
    _hwmon(sysfs, 0)
    rec = pci.chip_snapshot(hwmon=True)["0"]
    assert {k: rec[k] for k in FIELDS} == {
        "power_w": 158.4,
        "asic_temp_c": 61.2,
        "tdp_limit_w": 160.0,
        "tdc_limit_a": 220.0,
    }
    assert rec["tt_aiclk"] == 800


def test_a_missing_file_or_hwmon_folder_records_null(sysfs):  # noqa: F811
    _hwmon(sysfs, 0, {"power1_input": "158400000", "temp1_input": "not-a-number"})
    snap = pci.chip_snapshot(hwmon=True)
    assert {k: snap["0"][k] for k in FIELDS} == {
        "power_w": 158.4,
        "asic_temp_c": None,
        "tdp_limit_w": None,
        "tdc_limit_a": None,
    }
    assert {k: snap["1"][k] for k in FIELDS} == dict.fromkeys(FIELDS), "no hwmon folder: all null"
    assert "lost" not in snap["1"]


def test_a_lost_chip_s_hwmon_files_are_never_read(sysfs, monkeypatch):  # noqa: F811
    for i in range(2):
        _hwmon(sysfs, i)
    sysfs["node"](1, ALL_ONES)
    chip_state.mark_lost(["1"], "test", chip_state.chip_nodes(["1"]))
    reads = _spy(monkeypatch)
    snap = pci.chip_snapshot(hwmon=True)
    assert snap["1"].get("lost") is True
    assert not any(k in snap["1"] for k in FIELDS)
    assert _hwmon_reads(reads, 1) == [], "read a lost chip's hwmon"
    assert len(_hwmon_reads(reads, 0)) == 4, "the healthy chip is read"


def test_a_fence_set_mid_hwmon_stops_the_next_read(sysfs, monkeypatch):  # noqa: F811
    _hwmon(sysfs, 0)
    reads = _spy(monkeypatch)
    real = chip_state.read_blocked
    monkeypatch.setattr(
        chip_state, "read_blocked", lambda idx: idx == "0" and len(_hwmon_reads(reads, 0)) >= 2 or real(idx)
    )
    rec = pci.chip_snapshot(hwmon=True)["0"]
    assert _hwmon_reads(reads, 0) == ["power1_input", "temp1_input"], "no read after the fence"
    assert rec["lost"] is True and rec["power_w"] == 158.4 and "tdp_limit_w" not in rec


def test_a_default_snapshot_does_no_hwmon_read(sysfs, monkeypatch):  # noqa: F811
    _hwmon(sysfs, 0)
    reads = _spy(monkeypatch)
    snap = pci.chip_snapshot()
    assert _hwmon_reads(reads, 0) == [], "a default snapshot reads no hwmon file"
    assert not any(k in snap["0"] for k in FIELDS)
    assert not snap["0"].get("lost")
