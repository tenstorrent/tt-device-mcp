# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Device health: vocabulary, evidence journal, probes, and recovery.

This is the package's one public surface. ``server.py`` and ``fsm.py`` must never reach past it
into a submodule directly (``tests/test_health_surface.py`` asserts that with an AST walk, over
both files) — every name either of them needs from here is either:

  * one of the subsystem's construction pieces — :class:`HealthMonitor`,
    :class:`RecoveryMechanism`, :class:`RecoveryDeps`, the two platform classes and
    :func:`_persistent_recovery`/``select_recovery`` — which ``ServerFsm.boot`` (fsm.py, the
    root system) assembles into this process's singletons, once, in the BOOT state; or
  * one of a short, DELIBERATE list of re-exports below, each grouped by why ``server.py``
    needs it for its OWN work — journaling a health event, reading the health dir, capturing an
    incident, sampling telemetry, building the :class:`Evidence` the gate hands
    ``Recovery.next_stage`` and naming the decisions that come back, or reading the escalation
    ladder's own thresholds for the journal around them. This is not a barrel.
"""

from __future__ import annotations

# chip_state: the per-chip lost/recovering gate in front of every poller read of a chip (spec 03 I66). hold_report: the
# /health hold report (spec 03 I72, spec 04 I75): its pure helpers, plus the read-only probes server.py feeds them
# (board-type normalising, off-bus chip ids, PCI bus numbers, the UBB tray tables and the whole-tray classifier the
# power-cycle rung itself uses), so the report names a hold the way the ladder does.
from tt_device_mcp.health import chip_state, hold_report

# The shared health vocabulary: HealthMonitor.status() returns a HealthState, and server.py both
# builds one of its own (_healthy_reading()) and compares a probe's Verdict directly.
from tt_device_mcp.health.core import HealthState, Verdict

# The durable event journal and forensic incident capture — genuinely server-facing: this IS
# how the gate/reset/reset tool record their own decisions and freeze evidence for a post-mortem.
from tt_device_mcp.health.evidence import (
    append_trace,
    capture_incident,
    health_dir,
    health_event,
    health_event_detached,
    health_event_flushed,
    mark_boot,
    previous_boot_bus_locks,
    previous_boot_error,
    read_health_events,
)
from tt_device_mcp.health.monitor import (
    AER_BURST_REASON,
    AER_RISE_REASON,
    FABRIC_INFLIGHT_FILE,
    FABRIC_KILLED_BY_ISOLATION,
    HealthMonitor,
    _normalized_board,
    journal_interrupted_fabric_check,
)

# The fabric probe module itself, not a wrapping function: server.py's own preflight check reads
# fabric.build_command() directly to warn when no fabric check is configured OR installed, and a
# test monkeypatches fabric.build_command on this exact binding (see test_device_safety.py) — a
# wrapper function would leave that patch aimed at a name nothing here reads. pcie_aer is the
# per-chip PCIe AER and link telemetry the job and gate paths in server.py snapshot (spec 03 I91).
from tt_device_mcp.health.monitors import eth, fabric, pcie_aer

# The post-reset fabric debt (spec 04 I32): every reset path and broker start marks it owed, and server.py's release
# funnel and the gate read it to hold fabric-unverified until a pass settles it. The one in-flight PCI sysfs writer and
# its PCI-wedged latch (spec 04 I76): server.py wires the latch to the hold and the power-cycle request, and clears it
# only on a verified lift; telemetry.py's dead-chip valve skips chips while it is set and removes chips only through it.
from tt_device_mcp.health.monitors import pci as _pci_monitor

# Heartbeat probe primitives the gate/telemetry sampler in server.py calls directly (off-bus
# counts, the dead-chip sampler, the startup probe) — not merely bounced into RecoveryDeps.
from tt_device_mcp.health.monitors.heartbeat import (
    ALL_ONES,
    arc_not_ready_chips,
    dead_chips,
    enodata_presence,
    heartbeat_supported,
    heartbeat_verdict,
    offbus_chip_ids,
    offbus_count,
    read_heartbeats,
    returned_chips,
)

# The host-software version floors the startup preflight reports. Sysfs reads only, so the
# preflight can assert them without spawning anything or touching a device.
from tt_device_mcp.health.monitors.hostpci import (
    CONFIG_UNREADABLE,
    WATCH_SLOW_LINK_GTS,
    host_pci_verdict,
    hugepages_counts,
    hugepages_shortfall,
    link_below_speed,
    link_down,
    mixed_fw_bundles,
    version_floor_warnings,
)

# The dead-chip watch's slow-link judge (03 I131) reads the bank the passing checks keep.
from tt_device_mcp.health.monitors.hostpci import _load_link_baseline as load_link_baseline

# The tt-smi/sysfs telemetry-sampler primitives server.py's own polling loop runs directly.
from tt_device_mcp.health.monitors.pci import (
    AER_KIND_LABELS,
    SAMPLE_INTERVAL_SEC,
    SAMPLE_RING_SIZE,
    aer_totals,
    chip_node_present,
    chip_pci_bdf,
    chip_pci_bdfs,
    chip_removed,
    chip_sample,
    chip_snapshot,
    chip_snapshot_event,
    config_vendor_id,
    isolate_chip,
    link_active,
    link_signals,
    load_removed_chips,
    pci_bus_number,
    sysfs_chip_ids,
)
from tt_device_mcp.health.pci_writer import PCI_WRITER, PciWedged
from tt_device_mcp.health.post_reset import (
    DEVICE_CLOSE_CLOCK,
    FABRIC_DEBT,
    LAST_ENDED,
    POST_RESET_SETTLE_SEC,
    fabric_start_settle_sec,
)
from tt_device_mcp.health.recovery import (
    BELOW_FLOOR,
    BLOCKED,
    DEFER,
    HOLD_FABRIC_UNVERIFIED,
    OUTCOME_RECOVERED,
    OUTCOME_TERMINAL,
    OUTCOME_WAITING,
    RELEASE,
    RESET_MODE_GALAXY,
    RESET_MODE_TARGET,
    WAIT,
    Evidence,
    Recovery,
    RecoveryDeps,
    _declared_reset_mode,
    _persistent_recovery,
    offbus_power_cycle,
    power_cycle_reason,
)
from tt_device_mcp.health.recovery import select_recovery as _select_recovery  # noqa: F401
from tt_device_mcp.health.recovery.base import (
    HOLD_ESCALATION_REARM_SEC,
    RESET_COOLDOWN_SEC,
    RESET_SCOPE_PREFIX,
    RecoveryMechanism,
    host_action_pending_sec,
)

# The Galaxy escalation ladder's own thresholds and vocabulary. The gate takes its escalation
# DECISIONS from Recovery.next_stage/escalate now, but it still owns the reads and the journal
# around them: the floors a suppression event reports, the eth-freeze kill switch it folds into the
# evidence, the hold ceiling it names, and the ledger's own word for a host rung the router chose.
from tt_device_mcp.health.recovery.galaxy import (
    _HOST_ESCALATION_ACTION,
    FAULT_CLASS_ALL_OFF,
    UBB_CHIP_COUNT,
    GalaxyRecovery,
    _eth_freeze_holds,
    _galaxy_reset_min_dead_chips,
    _is_galaxy,
    _offbus_fault_class,
    _offbus_hold_ceiling_sec,
    _power_cycle_direct_class,
    _present_mesh_reset_grace_sec,
    _reboot_min_dead_chips,
    _stuck_hold_ceiling_sec,
    _ubb_bus_id_tables,
    _whole_trays_off,
)
from tt_device_mcp.health.recovery.ipmi_guard import SUDO_RULE as IPMI_SUDO_RULE
from tt_device_mcp.health.recovery.pcie_guard import pcie_guard_at_start
from tt_device_mcp.health.recovery.per_target import PerTargetRecovery
from tt_device_mcp.health.recovery.power_cycle_reason import PowerCycleReason
from tt_device_mcp.health.recovery.stages.bridge_reset import (
    bridge_reset_enabled,
    bridge_reset_unavailable_reason,
    gone_chip_bridge_reset_enabled,
)

# Isolated to its own module so every test can replace the one line that actually shells out to
# the BMC (see the stage's own docstring); server.py's host-escalation ladder passes it straight
# through as the `fire` callback, so it needs the name itself, not a wrapper around it. Beside it,
# spec 04 I88's trigger note and pending-cycle marker: server.py names what asked for a cycle from
# memory (with the off-bus fault class the ladder itself uses, above), marks a cycle possible where its
# own hold escalation can end in one, and removes the marker when its hold lifts.
from tt_device_mcp.health.recovery.stages.power_cycle import (
    _fire_power_cycle,
    clear_pending_marker,
    note_cycle_possible,
    note_power_cycle_trigger,
    set_pending_marker_context,
)
from tt_device_mcp.health.shutdown import note_broker_stopping


def chips_reading_all_ones() -> list[str]:
    """Chips whose config vendor ID reads all-ones (off the bus), from config space only, never MMIO (spec 04 I112).

    Read through the module at call time, so a test's patch of ``pci.chips_off_bus`` reaches server.py."""
    return _pci_monitor.chips_off_bus()


__all__ = [
    # the one in-flight PCI sysfs writer and its PCI-wedged latch (spec 04 I76)
    "PCI_WRITER",
    "PciWedged",
    # the /health hold report (spec 03 I72, spec 04 I75) and the read-only probes it is fed
    "hold_report",
    "_normalized_board",
    "offbus_chip_ids",
    "chip_pci_bdfs",
    "config_vendor_id",
    "chips_reading_all_ones",
    "link_active",
    "pci_bus_number",
    "UBB_CHIP_COUNT",
    "_power_cycle_direct_class",
    "_ubb_bus_id_tables",
    # construction pieces ServerFsm.boot assembles into the process singletons
    "HealthMonitor",
    "AER_BURST_REASON",  # spec 04 I119: the reasons the AER stop gives, read back off a killed pass
    "AER_RISE_REASON",
    "FABRIC_KILLED_BY_ISOLATION",  # spec 03 I82: the gate holds a pass the isolation killed dirty
    "FABRIC_INFLIGHT_FILE",
    "journal_interrupted_fabric_check",
    "note_broker_stopping",
    "RecoveryMechanism",
    "RecoveryDeps",
    "GalaxyRecovery",
    "PerTargetRecovery",
    "_persistent_recovery",
    "Recovery",
    # evidence/journal
    "append_trace",
    "capture_incident",
    "health_dir",
    "health_event",
    "health_event_detached",
    "health_event_flushed",
    "mark_boot",
    "previous_boot_bus_locks",
    "previous_boot_error",
    "read_health_events",
    # boot: latch the off-bus reset gate when the last boot died inside one (spec 04 I25), and
    # record the PCI topology (I23)
    "pcie_guard_at_start",
    # vocabulary
    "HealthState",
    "Verdict",
    # probes
    "eth",
    "fabric",
    "pcie_aer",
    "ALL_ONES",
    "chip_state",
    "dead_chips",
    "arc_not_ready_chips",
    "enodata_presence",
    "CONFIG_UNREADABLE",
    "link_down",
    "link_below_speed",  # spec 03 I131: the dead-chip watch's slow-link judge and its bank
    "load_link_baseline",
    "WATCH_SLOW_LINK_GTS",
    "offbus_chip_ids",
    "offbus_count",
    "returned_chips",
    "heartbeat_supported",
    "heartbeat_verdict",
    "read_heartbeats",
    "host_pci_verdict",
    "hugepages_counts",
    "hugepages_shortfall",
    "IPMI_SUDO_RULE",
    "mixed_fw_bundles",
    "version_floor_warnings",
    "SAMPLE_INTERVAL_SEC",
    "SAMPLE_RING_SIZE",
    "AER_KIND_LABELS",
    "aer_totals",
    "chip_node_present",
    "chip_pci_bdf",
    "chip_removed",
    "sysfs_chip_ids",
    "chip_sample",
    "chip_snapshot",
    "chip_snapshot_event",
    "isolate_chip",
    "link_signals",
    "load_removed_chips",
    # recovery selection/state
    "OUTCOME_RECOVERED",
    "OUTCOME_TERMINAL",
    "OUTCOME_WAITING",
    "RESET_MODE_GALAXY",
    "RESET_MODE_TARGET",
    "HOLD_ESCALATION_REARM_SEC",
    "RESET_COOLDOWN_SEC",
    # the reset's own systemd scope prefix: the in-flight reader cut never kills it (spec 03 I83)
    "RESET_SCOPE_PREFIX",
    "_declared_reset_mode",
    # how long a requested host reboot/power cycle keeps the forced ladder from resetting
    "host_action_pending_sec",
    # the escalation decision the gate acts on: the evidence it hands next_stage, and every
    # decision value that comes back which is not itself a stage name
    "Evidence",
    "WAIT",
    "DEFER",
    "RELEASE",
    "HOLD_FABRIC_UNVERIFIED",
    "BELOW_FLOOR",
    "BLOCKED",
    # Galaxy escalation ladder: the thresholds and vocabulary the gate reads around the router's
    # decisions
    "_is_galaxy",
    "_eth_freeze_holds",
    "_galaxy_reset_min_dead_chips",
    "_HOST_ESCALATION_ACTION",
    "FAULT_CLASS_ALL_OFF",
    "_offbus_hold_ceiling_sec",
    "_present_mesh_reset_grace_sec",
    "_reboot_min_dead_chips",
    "_stuck_hold_ceiling_sec",
    "bridge_reset_enabled",
    "bridge_reset_unavailable_reason",
    "gone_chip_bridge_reset_enabled",
    "_fire_power_cycle",
    # what asked for a power cycle and the pending-cycle marker (spec 04 I88)
    "_offbus_fault_class",
    "_whole_trays_off",
    "note_power_cycle_trigger",
    "note_cycle_possible",
    "clear_pending_marker",
    "set_pending_marker_context",
    # the bounded off-bus hold (spec 04 I27): the gate's hold-deadline check asks it when the
    # grace has run out and records the forced pass it spawned for that episode
    "offbus_power_cycle",
    # the reason record every host power cycle carries and the state file it is kept in (spec 04 I113)
    "power_cycle_reason",
    "PowerCycleReason",
    # the post-reset fabric debt (spec 04 I32): no reset releases until a fabric pass settles it
    "DEVICE_CLOSE_CLOCK",
    "FABRIC_DEBT",
    "LAST_ENDED",
    # and the settle a multi-tray mesh gets after a reset before that pass runs
    "POST_RESET_SETTLE_SEC",
    "fabric_start_settle_sec",
]
