# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Give a re-added chip the IOMMU mode of the others back (spec 03 I134).

A host may boot with one default mode and move its chips to another once they are up. A chip that leaves the PCI bus and
is added again gets the default, so it alone cannot pin host memory the way the others do."""

from __future__ import annotations

import time
from collections import Counter
from pathlib import Path

from tt_device_mcp.health import chip_state
from tt_device_mcp.health.monitors import hostpci, pci

# The modes the kernel takes in an IOMMU group's ``type`` file.
MODES = ("identity", "DMA", "DMA-FQ")
# From the rebind to the next open of the chips. Longer than the dead-chip watch excuses a finished step
# (telemetry.POST_STEP_AER_QUIET_SEC), so the watch guards the whole fabric check.
REBIND_SETTLE_SEC = 10.0
BIND_RETRY_SEC = 1.0
RECOVERING_OWNER = "iommu"


def odd_chips() -> tuple[list[str], str]:
    """``(PCI addresses, mode)``: the chips whose IOMMU mode is not the one at least two thirds of all chips have,
    and that mode. Empty when all agree, when no mode is that common, or when the odd chip shares its IOMMU group with
    another device. Sysfs reads only."""
    modes = {bdf: hostpci._read(pci.PCI_DEVICES_DIR / bdf / "iommu_group" / "type") for bdf in hostpci.tt_functions()}
    if not modes:
        return [], ""
    mode, count = Counter(modes.values()).most_common(1)[0]
    if mode not in MODES or count * 3 < len(modes) * 2:
        return [], ""
    return [bdf for bdf, m in modes.items() if m != mode and m in MODES and _alone_in_group(bdf)], mode


def _alone_in_group(bdf: str) -> bool:
    try:
        return [p.name for p in (pci.PCI_DEVICES_DIR / bdf / "iommu_group" / "devices").iterdir()] == [bdf]
    except OSError:
        return False


def _write(path: Path, text: str) -> None:
    path.write_text(text)


def bound(bdf: str) -> bool:
    return (pci.PCI_DEVICES_DIR / bdf / "driver").exists()


def set_mode(bdf: str, mode: str) -> None:
    """Unbind the chip from its driver, set its group's mode, bind it again: the kernel changes the mode only of a group
    with no bound device. The bind follows a failed mode write too, and is tried twice. Raises OSError when a step failed or the chip does
    not show the mode and its driver afterwards. Blocking; run it through PCI_WRITER only."""
    dev = pci.PCI_DEVICES_DIR / bdf
    driver = (dev / "driver").resolve()
    if driver.name != "tenstorrent":
        raise OSError(f"{bdf} is not bound to the tenstorrent driver")
    # The chip's node goes and comes back: the pollers and the dead-chip watch must not take that for a drop.
    chip_state.set_recovering(RECOVERING_OWNER, True)
    try:
        _write(driver / "unbind", bdf)
        try:
            _write(dev / "iommu_group" / "type", mode)
        finally:
            try:
                _write(driver / "bind", bdf)
            except OSError:  # nothing later binds it again, so once more
                time.sleep(BIND_RETRY_SEC)
                _write(driver / "bind", bdf)
    finally:
        chip_state.set_recovering(RECOVERING_OWNER, False)
    now = hostpci._read(dev / "iommu_group" / "type")
    if now != mode or not bound(bdf):
        raise OSError(f"{bdf} shows mode {now}, driver {'bound' if bound(bdf) else 'not bound'}")
