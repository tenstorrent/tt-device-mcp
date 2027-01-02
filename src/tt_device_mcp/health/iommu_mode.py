# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Give a re-added chip the IOMMU mode of the others back (spec 03 I134).

A host may boot with one default mode and move its chips to another once they are up. A chip that leaves the PCI bus and
is added again gets the default, so it alone cannot pin host memory the way the others do. The kernel binds a re-added
chip in the rescan itself (``/sys/bus/pci/drivers_autoprobe`` holds back no hot-added PCI device before Linux 6.19), so
the mode can only be set by an unbind; done right after the rescan, no process has opened the chip yet."""

from __future__ import annotations

import asyncio
import time
from collections import Counter
from pathlib import Path

from tt_device_mcp import device_holders
from tt_device_mcp.health import chip_state, pcie_quiet
from tt_device_mcp.health.evidence import health_event
from tt_device_mcp.health.monitors import heartbeat, hostpci, pci
from tt_device_mcp.health.pci_writer import PCI_WRITER, PciWedged

# The modes the kernel takes in an IOMMU group's ``type`` file.
MODES = ("identity", "DMA", "DMA-FQ")
# From the rebind to the next open of the chips. Longer than the dead-chip watch excuses a finished step
# (telemetry.POST_STEP_AER_QUIET_SEC), so the watch guards the whole fabric check.
REBIND_SETTLE_SEC = 10.0
BIND_RETRY_SEC = 1.0
RECOVERING_OWNER = "iommu"
WRITE_CONTEXT = "IOMMU mode of "
DIFFER = "the chips' IOMMU modes differ: "  # how every mismatch() starts

_host_mode = ""  # the mode all chips on the bus had when they last agreed
_rebound_at = float("-inf")  # monotonic time of the last chip bound again
_last_failure = ""  # why the last restore() left a chip as it was


def odd_chips() -> tuple[list[str], str]:
    """``(PCI addresses, mode)``: the chips whose IOMMU mode is not the host's, and the host's mode. That is the one all
    chips had when they last agreed; when this process never saw them agree, the one at least two thirds have. Empty
    when all agree now (that mode is remembered), when the host's mode is not known, and for a chip that shares its
    IOMMU group with another device. Sysfs reads only."""
    global _host_mode
    modes = {bdf: hostpci._read(pci.PCI_DEVICES_DIR / bdf / "iommu_group" / "type") for bdf in hostpci.tt_functions()}
    if not modes:
        return [], ""
    common, count = Counter(modes.values()).most_common(1)[0]
    if count == len(modes):
        _host_mode = common if common in MODES else ""
        return [], ""
    mode = _host_mode or (common if common in MODES and count * 3 >= len(modes) * 2 else "")
    if not mode:
        return [], ""
    return [bdf for bdf, m in modes.items() if m != mode and m in MODES and _alone_in_group(bdf)], mode


def mismatch() -> str:
    """Each odd chip with its mode and the host's, and why the last repair failed; "" when no chip is odd."""
    odd, mode = odd_chips()
    if not odd:
        return ""
    chips = ", ".join(f"{b} {hostpci._read(pci.PCI_DEVICES_DIR / b / 'iommu_group' / 'type')}" for b in odd)
    return f"{DIFFER}{chips}, the others {mode}" + (f"; last repair: {_last_failure}" if _last_failure else "")


def _alone_in_group(bdf: str) -> bool:
    try:
        return [p.name for p in (pci.PCI_DEVICES_DIR / bdf / "iommu_group" / "devices").iterdir()] == [bdf]
    except OSError:
        return False


def _write(path: Path, text: str) -> None:
    path.write_text(text)


def bound(bdf: str) -> bool:
    return (pci.PCI_DEVICES_DIR / bdf / "driver").exists()


def _firmware_up(beat: Path) -> bool:
    """False when the driver's heartbeat of the chip reads no counter: a bind would wait for its firmware past the
    writer's bound, and a chip a mesh reset can still heal would cost the power cycle. A driver without the file: True.
    """
    try:
        return int(beat.read_text()) != heartbeat.ALL_ONES
    except FileNotFoundError:
        return True
    except (OSError, ValueError):
        return False


def set_mode(bdf: str, mode: str) -> None:
    """Unbind the chip from its driver, set its group's mode, bind it again: the kernel changes the mode only of a group
    with no bound device. The bind follows a failed mode write too, and is tried twice. Raises OSError, the chip not
    touched, when it is fenced, it or its firmware does not answer or a process may hold it; also when a step failed or
    the chip does not show the mode and its driver afterwards. Blocking; run it through PCI_WRITER only."""
    global _rebound_at
    dev = pci.PCI_DEVICES_DIR / bdf
    driver = (dev / "driver").resolve()
    if driver.name != "tenstorrent":
        raise OSError(f"{bdf} is not bound to the tenstorrent driver")
    index = next((p.name.rsplit("!", 1)[-1] for p in (dev / "tenstorrent").glob("tenstorrent!*")), "")
    if chip_state.is_fenced(index):
        raise OSError(f"{bdf} not touched: it is fenced")
    # A read of the chip itself also in the PCIe quiet window (I101) a reset or the last rebind left: the bind reads it
    # anyway, and a remembered value says nothing of a chip just added back.
    pcie_quiet.own_reads(True)
    try:
        vendor = pci.config_vendor_id(bdf)
    finally:
        pcie_quiet.own_reads(False)
    if vendor != int(hostpci.TT_VENDOR_ID, 16):
        raise OSError(f"{bdf} not touched: it is off the bus")
    if not _firmware_up(dev / "tenstorrent" / f"tenstorrent!{index}" / "tt_heartbeat"):
        raise OSError(f"{bdf} not touched: its firmware does not run")
    # Last, right before the unbind: never take a chip from under a process.
    held = device_holders.chip_held(index)
    if held:
        raise OSError(f"{bdf} not touched: {held}")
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
        _rebound_at = time.monotonic()
        chip_state.set_recovering(RECOVERING_OWNER, False, reset=False)
    now = hostpci._read(dev / "iommu_group" / "type")
    if now != mode or not bound(bdf):
        raise OSError(f"{bdf} shows mode {now}, driver {'bound' if bound(bdf) else 'not bound'}")


def settle_left() -> float:
    """Seconds until REBIND_SETTLE_SEC after the last rebind."""
    return max(0.0, _rebound_at + REBIND_SETTLE_SEC - time.monotonic())


async def restore(log=None) -> tuple[list[str], str]:
    """Give every odd chip the host's mode, each as one bounded write of the PCI writer. One chip's failure stops no
    other and raises nothing: it is one log line and one ``iommu_mode_restore`` row. Returns the odd chips found and,
    when a write of this repair or an earlier one did not return (the writer is latched now), its error."""
    global _last_failure
    if PCI_WRITER.latched and PCI_WRITER.pending().startswith(WRITE_CONTEXT):
        return [], PCI_WRITER.reason
    try:
        odd, mode = await asyncio.to_thread(odd_chips)
    except Exception as e:  # noqa: BLE001 - no rung and no check ends on this
        if log:
            log(f"the chips' IOMMU modes could not be compared: {e}")
        return [], ""
    _last_failure = ""
    if not odd:
        return [], ""
    failed, hung = [], ""
    if chip_state.recovering():
        failed.append("not tried: a reset step is running")
    elif PCI_WRITER.latched or PCI_WRITER.pending():
        failed.append("not tried: an earlier PCI write is stuck")
    for bdf in [] if failed else list(odd):
        try:
            await PCI_WRITER.write(WRITE_CONTEXT + bdf, set_mode, bdf, mode)
        except PciWedged as e:
            chip_state.set_recovering(RECOVERING_OWNER, False, reset=False)
            hung = str(e)
            failed.append(hung)
            break
        except Exception as e:  # noqa: BLE001 - one chip's failure stops no other
            failed.append(str(e))
    _last_failure = "; ".join(failed)
    health_event("iommu_mode_restore", ok=not failed, chips=odd, mode=mode, why=_last_failure)
    if log:
        what = f"FAILED, {_last_failure}" if failed else "done"
        log(f"IOMMU mode of {', '.join(odd)} back to {mode}, as the other chips have: {what}")
    return odd, hung
