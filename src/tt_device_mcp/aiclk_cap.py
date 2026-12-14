# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""Read, and lift, a leftover AICLK max cap on every chip (spec 03 I130), run by the broker's pre-job clock step.

``python -m tt_device_mcp.aiclk_cap read`` prints one line per chip, ``<index> <bdf> arb <MHz|unread>``: the chip's
AICLK_ARB_MAX telemetry, the ceiling the firmware currently holds. ``restore`` first sends ARC message 0x23
SET_ASIC_HOST_FMAX with args ``[0, 1]`` (arg1 bit 0 set: the stock clock) to every chip, waits for the telemetry to catch up, then reads every chip back as ``read`` does and ends with
``readback <k>/<n>``. That is the call a stage that capped the clock makes at its own end; it lives in firmware RAM
only (a chip reset clears it) and never writes a stored firmware, power-limit or SPI setting. This module never sets a
cap: its only message restores the stock clock.

Exit 0 when the command ran, 3 when ``tt_umd`` or the chips could not be opened, 2 on a usage error. The caller reads
the printed values, not the exit code, to judge the clock.
"""

import argparse
import sys
import time

# ARC message ids (tt-umd arc message types): SET_ASIC_HOST_FMAX.
MSG_SET_ASIC_HOST_FMAX = 0x23
ARC_MSG_TIMEOUT_MS = 1000
# Telemetry lags the message by 1-2 s.
TELEMETRY_SETTLE_SEC = 2.0


def _chip_ids() -> dict:
    """The chip index -> PCI address map the kernel driver exposes (the index tt_umd opens)."""
    from tt_device_mcp.health.monitors.pci import chip_pci_bdfs

    return chip_pci_bdfs()


def read_arb(tt_umd, chips) -> dict:
    """AICLK_ARB_MAX in MHz per chip index, ``None`` for a chip whose telemetry does not carry it."""
    out = {}
    for i in chips:
        dev = tt_umd.TTDevice.create(i)
        dev.init_tt_device()
        tel = dev.get_arc_telemetry_reader()
        tag = tt_umd.TelemetryTag.AICLK_ARB_MAX
        out[i] = tel.read_entry(tag) & 0xFFFF if tel.is_entry_available(tag) else None
        del tel, dev
    return out


def send_restore(tt_umd, chips) -> int:
    """Send the stock-clock message to each chip; the count of chips that acknowledged it."""
    ok = 0
    for i in chips:
        dev = tt_umd.TTDevice.create(i)
        dev.init_tt_device()
        rc = dev.arc_msg(MSG_SET_ASIC_HOST_FMAX, True, [0, 1], ARC_MSG_TIMEOUT_MS)
        ok += rc[0] == 0
        del dev
    return ok


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("action", choices=("read", "restore"))
    a = ap.parse_args(argv)
    try:
        import tt_umd

        bdfs = _chip_ids()
        if not bdfs:
            print("no chips", file=sys.stderr)
            return 3
        if a.action == "restore":
            send_restore(tt_umd, list(bdfs))
            time.sleep(TELEMETRY_SETTLE_SEC)
        per = read_arb(tt_umd, list(bdfs))
    except Exception as e:  # noqa: BLE001 - the caller reads "could not" as unknown, never as a cap
        print(f"aiclk_cap: {type(e).__name__}: {e}", file=sys.stderr)
        return 3
    for i, bdf in bdfs.items():
        print(f"{i} {bdf} arb {per[i] if per[i] is not None else 'unread'}")
    if a.action == "restore":
        print(f"readback {sum(v is not None for v in per.values())}/{len(per)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
