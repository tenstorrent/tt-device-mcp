#!/usr/bin/env python3
# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Passive active-eth-core heartbeat probe for the tt-device-broker health gate.

Reads each active-ethernet core's firmware heartbeat over ttexalens and decides whether any
core is FROZEN — its link is up but the heartbeat counter has stopped advancing — without
pushing a single packet across the fabric. That is the whole point: the traffic pass this runs
before maps every chip's BARs and drives packets across an already-frozen fabric, which is what
knocks the frozen chip off the PCIe bus and turns a recoverable freeze into a bus drop. A
register read touches no fabric, so it names the frozen core without converting the freeze into
a drop.

Exit codes ARE the contract, resolved through the wrapper to the broker (verify_eth_heartbeat,
server.py). A Python process that dies on an unhandled exception exits 1, so FROZEN uses a
distinct sentinel that a crash cannot forge:
    0   every measured active-eth core's heartbeat is advancing.
    3   at least one measured core is FROZEN (link up, heartbeat not advancing) -> broker HOLDS.
   77   nothing could be measured (no device, no up-link core, the attach failed, or any
        unexpected error) -> broker SKIPS and falls through to the traffic pass. "Could not
        measure" is never "a core is frozen".
Only a run that completed and actually measured >=1 up-link core returns 3; every other outcome —
attach failure, no measurable core, a read that raised, an operator env typo, OOM — is caught and
returned as 77, and the wrapper folds a residual crash (exit 1) or a timeout SIGKILL to 77 too.
FROZEN is therefore only ever a deliberate, evidenced verdict.

Every run that got past the attach also prints one count line ahead of the verdict line:
    eth-links: measured=<n> down=<n> unreadable=<n>
``measured`` is the number of up-link cores whose heartbeat was read. The broker keeps a high-water
mark of it, so a link that went down since the last read shows up as a drop in the count instead of
as one core fewer silently skipped. ``down`` counts cores whose link is not up and ``unreadable``
counts cores whose read raised or came back off-bus. The line changes no exit code.

With ``TTDEV_CORE_STATE_CHECK=1`` (set by the broker's post-job read only) the same attach also reads each
Tensix core's go_msg run signal once the eth sweep found no frozen core, and prints one line:
    core_state chips=<n> cores=<m> not_done=<k> ms=<t> verdict=<ok|hit|error|unknown>
A core whose signal is not RUN_MSG_DONE on two reads one second apart is a ``hit``; ``error`` is a core that could not
be read (a failed or off-bus read, a crash) or a pass that ran out of its time (``TTDEV_CORE_STATE_DEADLINE_SEC``, kept
inside ``TTDEV_CORE_STATE_BUDGET_SEC``, the whole probe's own bound) with no hit; ``unknown`` is a layout or architecture
this probe does not read, or no Blackhole chip to read. A chip whose eth reads came back off-bus in this run is never
read, and a chip's cores are no longer read after its first off-bus word. The line changes no exit code: the broker
reads it and owes the mesh its existing post-job reset on a hit or an error. Every read is a plain L1 word read.
``TTDEV_CORE_STATE_WORKERS`` chips are read at once (default 1), each chip by one thread only.
"""

import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Optional

from ttexalens import read_word_from_device
from ttexalens.tt_exalens_init import init_ttexalens

# FROZEN is a sentinel distinct from 1 because a Python process that dies on an unhandled exception
# also exits 1. The wrapper must be able to tell a deliberate frozen verdict from a crash, so it
# maps only this code to frozen and folds bare 1 (and every other non-0/3 code) to CANNOT_CHECK.
EXIT_OK = 0
EXIT_FROZEN = 3
EXIT_CANNOT_CHECK = 77

# A BAR read of a chip that has left the PCIe bus returns all-ones. That is a dropped chip — a
# different fault from a frozen-but-present core — so any register reading this value is treated
# as "not on the bus", not as a heartbeat verdict.
OFF_BUS = 0xFFFFFFFF

# Blackhole port_status encoding (check_eth_status.py, pinned validator). 0xFFFFFFFF and every
# non-Up value fall through this map to a non-"Up" result, so an off-bus or down core is rejected
# by the same gate.
PORT_STATUS_MAP = {0: None, 1: "Up", 2: "Down", 3: "Unused"}


@dataclass
class EthRegs:
    """Arch-specific active-eth register offsets, sourced from check_eth_status.py in the pinned
    validator tree, which is the authority for these addresses."""

    port_status: Optional[int]
    rx_link_up: int
    heartbeat: int


BLACKHOLE = EthRegs(port_status=0x7CC04, rx_link_up=0x7CE04, heartbeat=0x7CC70)
WORMHOLE = EthRegs(port_status=None, rx_link_up=0x1EC0 + 0x20, heartbeat=0x1C)


# go_msg_t run signal of a Blackhole Tensix core, from the tt-metal tree the broker validates against
# (tt_metal/hw/inc/hostdev/dev_msgs.h, tt_metal/hw/inc/internal/tt-1xx/blackhole/dev_mem_map.h): the first
# go_messages entry sits at MEM_MAILBOX_BASE (96) + offsetof(mailboxes_t, go_messages) (912), a packed 4-byte
# union whose byte 3 is the signal (tt-metal 09a878e5419b4c2c8d1465381f04ff6b91300dfc). A different tree may move it,
# so any other architecture reads no verdict.
GO_MSG_ADDR_BLACKHOLE = 96 + 912
RUN_MSG_DONE = 0
GO_SIGNAL_SHIFT = 24
CORE_STATE_RECHECK_SEC = 1.0


def _read(loc, addr, context) -> int:
    return read_word_from_device(loc, addr, context=context)


def go_signal(word: int) -> int:
    return (word >> GO_SIGNAL_SHIFT) & 0xFF


def _go_word(loc, context) -> Optional[int]:
    """The core's go_msg word, or ``None`` when the read failed or came back off-bus."""
    try:
        word = _read(loc, GO_MSG_ADDR_BLACKHOLE, context)
    except Exception:  # noqa: BLE001 - an unreadable core gives no verdict
        return None
    return None if word == OFF_BUS else word


def _chip_cores(device, context, deadline: float) -> tuple:
    """``(cores read, not-done (device, loc) suspects, incomplete)`` for one chip: its cores in order, left at the
    deadline or at its first failed or off-bus word. One thread reads a chip at a time, never two."""
    cores = 0
    suspects: list = []
    for loc in device.get_block_locations(block_type="functional_workers"):
        if time.monotonic() > deadline:
            return cores, suspects, True
        word = _go_word(loc, context)
        if word is None:
            return cores, suspects, True
        cores += 1
        if go_signal(word) != RUN_MSG_DONE:
            suspects.append((device, loc))
    return cores, suspects, False


def core_state_sweep(
    devices, context, deadline_sec: float, recheck_sec: float = CORE_STATE_RECHECK_SEC, skip=frozenset(), workers=1
) -> str:
    """The ``core_state ...`` line for the post-job read of every Blackhole Tensix core's run signal.

    Reads every core once; each one whose signal is not RUN_MSG_DONE is read again after ``recheck_sec`` and is a hit
    only if it is still not done. A chip whose id is in ``skip`` (its eth reads came back off-bus) is never read, and a
    chip is left at its first failed or off-bus read (and not read again), so nothing keeps reading a chip that left
    the bus. A core that cannot be read, a skipped Blackhole chip and a read that runs past ``deadline_sec`` are an
    ``error`` unless another core is a hit; the caller never releases on either. ``workers`` chips are read at once, each by one thread only. Nothing is written to the
    chip."""
    t0 = time.monotonic()
    deadline = t0 + deadline_sec
    todo = [d for d in devices if d.is_blackhole() and d.id not in skip]
    chips = len(todo)
    if workers > 1 and chips > 1:
        with ThreadPoolExecutor(max_workers=min(workers, chips)) as pool:
            reads = list(pool.map(lambda d: _chip_cores(d, context, deadline), todo))
    else:
        reads = [_chip_cores(d, context, deadline) for d in todo]
    cores = sum(r[0] for r in reads)
    # A chip left unfinished is an error already: its not-done cores are not read again, so a chip that dropped off the
    # bus mid-pass is not read a second time.
    suspects = [s for r in reads if not r[2] for s in r[1]]
    # A Blackhole chip in ``skip`` was not read at all: nothing can be said of its cores.
    incomplete = any(r[2] for r in reads) or any(d.is_blackhole() and d.id in skip for d in devices)
    not_done = 0
    if suspects:
        time.sleep(recheck_sec)
        failed: set = set()
        for device, loc in suspects:
            if time.monotonic() > deadline + recheck_sec:
                incomplete = True
                break
            if device.id in failed:
                continue
            word = _go_word(loc, context)
            if word is None:
                incomplete = True
                failed.add(device.id)
            elif go_signal(word) != RUN_MSG_DONE:
                not_done += 1
                print(f"core-state-probe: {chip_label(device)}:{loc} go_msg signal not done ({hex(go_signal(word))})")
    if incomplete:
        print(f"core-state-probe: {cores} core(s) read; the rest could not be read in {deadline_sec:g}s")
    verdict = "hit" if not_done else "error" if incomplete else "unknown" if cores == 0 else "ok"
    ms = round((time.monotonic() - t0) * 1000)
    return f"core_state chips={chips} cores={cores} not_done={not_done} ms={ms} verdict={verdict}"


def core_is_measurable(loc, regs: EthRegs, context, off_bus: Optional[list] = None) -> bool:
    """Whether the core's link is up, so a stalled heartbeat means "frozen" and not "unused". An
    off-bus chip reads 0xFFFFFFFF on these registers too, so this same gate rejects a dropped chip
    — its death is not this probe's verdict to render. A read that came back off-bus is appended to
    ``off_bus`` when given, so the caller can tell a dropped chip from a link that is merely down."""
    if regs.port_status is not None:
        status = _read(loc, regs.port_status, context)
        if status == OFF_BUS and off_bus is not None:
            off_bus.append(loc)
        if PORT_STATUS_MAP.get(status) != "Up":
            return False
    rx = _read(loc, regs.rx_link_up, context)
    if rx == OFF_BUS and off_bus is not None:
        off_bus.append(loc)
    return rx not in (0, OFF_BUS)


def heartbeat_verdict(loc, hb_addr: int, context, window_sec: float, poll_sec: float) -> str:
    """ "advancing" | "frozen" | "offbus".

    Seeds the compare with the FIRST real read — never a fixed 0, the bug that made a counter
    frozen at any nonzero value read as advancing on its first sample — then watches for ANY
    change across a real wall-clock window. A live counter, even a slow one, moves within the
    window; only a truly stopped counter reads identical for the whole window."""
    first = _read(loc, hb_addr, context)
    if first == OFF_BUS:
        return "offbus"
    deadline = time.monotonic() + window_sec
    # At least one compare read must happen before "frozen" — the deadline is checked AFTER the
    # compare so a zero/misconfigured window cannot declare frozen off the seed read alone.
    while True:
        cur = _read(loc, hb_addr, context)
        if cur == OFF_BUS:
            return "offbus"
        if cur != first:
            return "advancing"
        if time.monotonic() >= deadline:
            return "frozen"
        time.sleep(poll_sec)


def chip_label(device) -> str:
    """``dev<id>@<pci address>`` for the frozen-core line, so a hold names the bus a chip sits on, not only UMD's logical
    id (which need not follow the kernel's chip index). The address is the PCI info UMD already holds from the attach: no
    device read. A remote chip has no PCI function of its own, so it shows its gateway's as ``via``. Any failure falls
    back to ``dev<id>``: the label never decides a verdict."""
    try:
        bdf = device._umd_device.get_local_tt_device().get_pci_device().get_device_info().pci_bdf
    except Exception:
        return f"dev{device.id}"
    return f"dev{device.id}@{'' if device.is_local else 'via '}{bdf}"


def main() -> int:
    started = time.monotonic()
    window = float(os.environ.get("TTDEV_ETH_CHECK_HEARTBEAT_WINDOW_SEC", "0.5"))
    poll = float(os.environ.get("TTDEV_ETH_CHECK_POLL_SEC", "0.01"))

    try:
        context = init_ttexalens()
    except Exception as e:  # a failure to reach the cluster is a skip, not a frozen verdict
        print(f"eth-heartbeat-probe: ttexalens attach failed: {e}")
        return EXIT_CANNOT_CHECK

    devices = list(getattr(context, "devices", {}).values())
    if not devices:
        print("eth-heartbeat-probe: no devices attached")
        return EXIT_CANNOT_CHECK

    measured = 0
    down = 0
    unreadable = 0
    frozen: list[str] = []
    lost: set = set()  # ids of the chips whose eth reads came back off-bus or failed: their cores are never read
    for device in devices:
        if device.is_blackhole():
            regs = BLACKHOLE
        elif device.is_wormhole():
            regs = WORMHOLE
        else:
            print(f"eth-heartbeat-probe: dev {device.id}: unsupported arch, skipping")
            continue
        for loc in device.active_eth_block_locations:
            gone: list = []
            try:
                if not core_is_measurable(loc, regs, context, gone):
                    down += 1
                    if gone:
                        lost.add(device.id)
                    continue
                verdict = heartbeat_verdict(loc, regs.heartbeat, context, window, poll)
            except Exception as e:  # one unreadable core must not abort the sweep or fake a verdict
                print(f"eth-heartbeat-probe: dev {device.id} {loc}: read error, skipping: {e}")
                unreadable += 1
                lost.add(device.id)
                continue
            if verdict == "offbus":
                unreadable += 1
                lost.add(device.id)
                continue
            measured += 1
            if verdict == "frozen":
                frozen.append(f"{chip_label(device)}:{loc}")

    print(f"eth-links: measured={measured} down={down} unreadable={unreadable}")
    if os.environ.get("TTDEV_CORE_STATE_CHECK") == "1" and not frozen:
        try:
            # The pass runs inside this process's own bound: what is left of the budget, less the re-read wait and a
            # margin, so a slow attach costs the core pass its verdict and never the eth verdict its exit.
            budget = float(os.environ.get("TTDEV_CORE_STATE_BUDGET_SEC", "0")) or float("inf")
            left = budget - (time.monotonic() - started) - CORE_STATE_RECHECK_SEC - 1.0
            deadline = min(float(os.environ.get("TTDEV_CORE_STATE_DEADLINE_SEC", "4.0")), left)
            workers = max(1, int(os.environ.get("TTDEV_CORE_STATE_WORKERS", "1")))
            print(core_state_sweep(devices, context, deadline, skip=lost, workers=workers))
        except Exception as e:  # noqa: BLE001 - the core pass never changes the eth verdict
            print(f"core-state-probe: crashed, could not read the cores: {e!r}")
            print("core_state chips=0 cores=0 not_done=0 ms=0 verdict=error")
    if measured == 0:
        print("eth-heartbeat-probe: no active-eth core with its link up was measurable")
        return EXIT_CANNOT_CHECK
    if frozen:
        print(f"No heartbeat detected on {len(frozen)}/{measured} active-eth core(s): {', '.join(frozen)}")
        return EXIT_FROZEN
    print(f"all {measured} active-eth core heartbeat(s) advancing")
    return EXIT_OK


def _run() -> int:
    # Any unhandled failure — an operator env typo parsed by float(), a raise while enumerating a
    # degraded chip's cores, OOM — is "the read did not complete", which is CANNOT_CHECK. Without
    # this, such a failure would exit 1 and be indistinguishable from a frozen verdict.
    try:
        return main()
    except SystemExit:
        raise
    except BaseException as e:  # noqa: BLE001 - a crash must skip, never fake a frozen verdict
        print(f"eth-heartbeat-probe: crashed, cannot check: {e!r}")
        return EXIT_CANNOT_CHECK


if __name__ == "__main__":
    sys.exit(_run())
