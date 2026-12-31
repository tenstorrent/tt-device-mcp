<!--
SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.

SPDX-License-Identifier: Apache-2.0
-->

# Health

Scope: the ServerFsm root system, HealthMonitor and its probes (heartbeat, pci/snapshot, eth,
fabric, subproc), TelemetrySampler, the between-job health gate, the boot flow and platform
resolution, and the degraded-hold / self-heal-relift model. Recovery policy and reset execution
(the ladder, platforms, `RecoveryMechanism`, stages) are spec 04; this spec describes only the
seam into them.

## Purpose

The broker must never dispatch a tenant job onto a wedged mesh, and must never let a wedge it
detected go unrecorded or unresolved. The health subsystem is the one owner of "is the device fit
for a tenant": a durable state machine (`fsm.ServerFsm`) roots a probe aggregate
(`health.monitor.HealthMonitor`), an always-on sampler (`telemetry.TelemetrySampler`), and the
between-job gate (`server._device_health_gate`) that decides hold, release, or escalation at every
job boundary.

## Invariants

No hold is unbounded. Every rule below that keeps a hold without a reset, a rung or a climb (I16,
I34, I40's fallback, I46, I47, spec 04 I29/I30, and a 77-only hold with
`TT_DEVICE_MCP_FABRIC_RELIFT=0`) applies only while the hold is younger than the 10-min bound
(spec 04 I76). At the bound the broker runs its own full reset ladder, then the power cycle when the
full health check after it, fabric included, still fails; only the bounded boot / post-power-cycle
cooldown (spec 04 I65) holds longer.

- **I1 — Singletons are constructed exactly once, at boot, never per gate pass.**
  `server.boot_broker()` calls `ServerFsm.boot(RecoveryDeps)` once (guarded by `server._booted`);
  a fresh `HealthMonitor` would lose the fabric-verdict latch (`last_fabric_ok`) and the in-flight
  fabric-process handle, a fresh `RecoveryMechanism` the reset cooldown and durable ledger state.
  (Unanchored: enforced by `boot_broker`'s `_booted` guard and asserted for the suite in
  tests/conftest.py.)
- **I2 — Importing `server.py` never touches the device.** Boot (and the platform probe) runs at
  broker start, never at import.
- **I3 — Every FSM transition is persisted durably** — the whole record, atomic replace
  (same-directory temp file, `fsync`, `os.replace`), so state/why/since/dirty/latches survive a
  broker restart and a crash never exposes a half-written file. A persist failure degrades to
  in-memory-only, logged once, never a raised exception into the gate.
- **I4 — A restart is never trusted healthy.** `ServerFsm.boot_merge` always closes the door:
  RECOVERING(`startup_unverified`) absent an open episode; an episode still open on disk
  (RECOVERING or DOWN) is adopted unconditionally. There is no "clean boot, skip the verify"
  branch. Only the forced startup gate pass may open the door. A per-user daemon has no
  `boot_merge` and no fabric validator, but its start is not trusted either: it runs one light,
  read-only gate pass (`phase="startup"`, `with_recover=False`: host PCI, ARC heartbeat, tt-smi
  snapshot; no fabric, no ladder) before it serves, and a pass that finds the device unhealthy
  (or raises) leaves it RECOVERING under a self-heal hold (`off_bus`, not dirty), with the `gate`
  row journaled. A restart that loads HEALTHY from `fsm.json` runs the pass too; one that loads an
  open episode keeps it and skips the pass.
  One start path is excepted (I127): the broker's own auto-update restart on a running host, when the
  record on disk shows nothing touched the chips since the last full check passed. A start that follows a healthy or
  in-use device with every chip on the bus is also never answered with a reset when its own check fails (I129).
- **I5 — `why` is a closed vocabulary** (`fsm.FAULTS`). An unknown value asserts at the write
  site and clamps to `gate_error`; an unknown value read from disk clamps silently. The idle
  relift and the escalation routing branch on exact membership, so a value outside the set is a
  routing bug, not free text.
- **I6 — A cross-boot load voids the job context but keeps the device facts.**
  state/why/since/detail/latches/dirty all survive a reboot; only `job` is cleared (it cannot have
  survived), and `dirty` is deliberately NOT cleared — fail closed toward the owed reset attempt.
- **I7 — `OUTCOME_WAITING` never transitions the FSM.** Only `recovered` closes an episode
  (→ HEALTHY) and only `terminal` reaches DOWN; a platform with no ladder (per-target) reports
  waiting forever and must never be read as DOWN.
- **I8 — One UNHEALTHY observation makes the pass unhealthy; SKIPPED never heals.** A probe that
  could not run learned nothing, and a pass is healthy only when no probe that ran said otherwise.
  A crash or hang inside a check is UNHEALTHY, not inconclusive (`health.core.Verdict`).
- **I9 — Probe order is gentlest-first with short-circuit.** `HealthMonitor.update()`: host PCI →
  ARC heartbeat → tt-smi snapshot → passive eth heartbeat → fabric open. A failed host-PCI
  check, a frozen heartbeat, or a failed snapshot skips everything heavier; a frozen eth core MUST
  block the fabric open (the open is what shoves a frozen chip off the PCIe bus); an eth SKIP
  falls through to the open.

  **Host PCI** (`monitors/hostpci.py`) leads because it is the only probe that needs nothing to
  have worked yet: pure sysfs bus reads, no device open, no ioctl, no UMD. It judges two things,
  both of which make the device unusable and neither of which any other probe can see — every
  Tenstorrent function on the bus is bound to tt-kmd, and no implemented BAR is left unassigned.
  A chip whose driver never bound has no `/sys/class/tenstorrent` entry at all, so the heartbeat
  is simply absent for it and the tt-smi snapshot fails for a reason it cannot name. UNHEALTHY
  rather than evidence because both faults are ones the gentlest rung repairs: a PCI rescan
  re-binds a driver that failed to attach, and places a BAR left unassigned after hotplug.

  A third verdict: no function's link reads as down (`hostpci.link_down`: `current_link_speed`
  `Unknown`, or `current_link_width` 63, the six-bit field all ones). A dead link reads all-ones
  from config space while the kernel still lists the node with its driver bound, so it looks
  present to every other sysfs read. An attribute that cannot be read is no evidence of anything. The same read
  keeps such a node out of spec 04's class A presence read (I37) and out of the I25 latch's
  all-back count, so a chip whose link is down never counts as back on the bus. For a chip whose
  heartbeat read fails with ENODATA, the same link read and a live read of the first two bytes of
  its PCI config space decide whether it is on the bus with its ARC not ready (0x1e52, link up)
  or off it (0xffff, or the link down); spec 04 I24 owns that rule and its third, unreadable
  state.

  A fourth verdict: no live link trained below the link it should have (`hostpci._judge_link`).
  Expected is the lower of the two ends' caps, `max_link_width`/`max_link_speed` of the endpoint
  and of its upstream port (the node `..` resolves to). The endpoint's cap alone is wrong: on a
  Galaxy most chips are x8 endpoints behind x1 root ports and train x1 by design. The expected
  speed is also no higher than the speed the upstream port is set to train to: its Link Control 2
  Target Link Speed (`hostpci._port_target_link_speed`), which a host that caps a port to a
  slower generation lowers while `max_link_speed` keeps reading the port's capability. Only a
  target at or above 16 GT/s (`MIN_HONOURED_PORT_TARGET_GTS`, the Gen4 cap) counts as a cap: a
  lower one is what the kernel's failed-link-retrain quirk leaves at 2.5 GT/s, so it is recorded
  in the evidence (`link_speed_port_target`) but leaves the other caps, and a link trained there
  still fails. That field is read from the port's own config space, never the chip's (I101: the
  port answers it itself, so the quiet window does not gate it); a reserved value, a capability
  without Link Control 2, a port that reads all-ones or an unreadable file is no evidence and
  leaves the other caps. It is part of a mark's link, so a changed cap replaces the mark. A link
  below its capped speed still fails: Gen3 under a Gen4 cap is degraded, and a Gen4 link under an
  uncapped port is too. With the 16 GT/s floor, a deliberate Gen3 (8 GT/s) cap would be judged a
  degraded link and held; no box uses one today. A link narrower or slower than expected is
  UNHEALTHY, and so is one below the best that same link showed on an earlier passing check,
  banked per BDF in `pcie_link_baseline.json` (a high-water mark, like the chip baseline). A mark
  belongs to the link it was taken on (upstream port, both caps and the port's target speed):
  when those differ it is replaced, not judged, so re-enumerated chips never inherit another
  link's mark. A failing check banks nothing; an unreadable bank is an empty one (the caps still
  judge) and is rewritten by the next pass. Speed is judged only for device ids in
  `SPEED_JUDGED_DEVICE_IDS` (Blackhole): ASPM changes a link's power state, not its trained
  speed, but a device may retrain slower on its own while idle, which is not a fault. Blackhole
  links read their capped speed on every recorded pass, idle or not; any other device is judged
  on width only and its speed kept as evidence. A link that reads down is reported down, not
  degraded. A degraded link takes the usual host-pci path: held, never released while it fails,
  and the bounded recovery of 04 (ladder, then power cycle) retrains it. The extra reads are two
  sysfs files and one 256-byte config read per upstream port, and one small file: about 2 ms per
  pass on 32 chips.

  The BAR rule is `flags != 0 && start == 0`. `flags` non-zero is what says the BAR exists — an
  unimplemented BAR reads all zeros across start, end and flags, and a 64-bit BAR leaves its
  second slot that way too — so a start of zero only means "unplaced" when there was something to
  place. Judging on the address alone reports every healthy device as broken and holds it.

  Everything else the probe reads is evidence and never alerts: IOMMU grouping and mode
  (a chip whose mode differs from the others' is put right, I134), the speed of a device whose speed is not judged, and AER totals on the endpoints **and their upstream bridges**. A correctable
  count is a trend, not a state — non-zero is ordinary on a healthy link — but the bridge half of
  the documented wedge-to-host-reboot path was not being recorded at all. `Verdict` has no third
  state by design (`health/core.py`), so a fact that must not alert belongs in `evidence`, never
  in a verdict.

  **Host-software floors are reported at boot, never enforced.** The startup preflight warns when
  tt-kmd is below `TT_DEVICE_MCP_KMD_MIN_VERSION` (2.9.0) or any chip's firmware bundle is below
  `TT_DEVICE_MCP_FW_MIN_VERSION` (19.11), both read from sysfs — `/sys/module/tenstorrent/version`
  and `tt_fw_bundle_ver`. Always a warning: an old bundle is a configuration gap, not a missing
  recovery capability, and a broker that refused to start over one would deny service for
  something nobody asked it to enforce. What it buys is the explanation for a probe result above
  — below bundle 19.9 the eth link-status telemetry is unpopulated, so the eth probe SKIPs, and
  without this line that skip reads as a broken probe rather than a host that cannot answer.
  Versions compare element-wise as integers, because `19.7.1.0` is below `19.11` and a string
  comparison says the opposite — wrong in the one direction that matters. tt-smi's own version is
  deliberately not checked: reading it means spawning tt-smi, and a boot-time probe that shells
  the device tool is the one thing a wedged host cannot afford.
- **I10 — `HealthMonitor.status()` never probes and never blocks.** It is the read side of the
  last `update()` pass — `None` before one has run — and may be minutes stale by contract.
  `/health` also carries `last_power_cycle` (time, reason, trigger, fault class, chips, last failed
  check, hold age, outcome), read from the file a power-cycle request writes (spec 04 I113).
- **I11 — `expected()` is a high-water baseline, never the survivor count.** A mesh that lost a
  tray must not lower its own bar. `TT_DEVICE_MCP_EXPECTED_CHIPS` overrides; the baseline only
  ratchets up; an unreadable baseline file fails closed to a nonzero expectation (its existence
  proves the host has shown chips).
- **I12 — The fabric traffic pass never runs on a submitter's clock.** Pre-job the gate never
  runs it, dirty or not — the flag is already the answer — with one stated exception: a held,
  dirty device whose lift I78 would refuse (no passing full check fresher than 300 s and newer
  than the hold's fault) runs one full check, fabric included, in the pre-job gate (~45-100 s),
  and only once the 1G hugepages exist; without it the funnel refuses the gate's release on every
  job and the hold waits for the 10-min bound (spec 04 I76). While a reset backoff stands for the
  hold (the hold's mesh reset exited 0 and failed its own full check, `RESET_COOLDOWN_SEC`), that failed verdict stands too:
  the pre-job gate runs no full check, journals `prejob_full_check_skipped_backoff`, and the job keeps
  waiting; the fabric pass gains no new place to run. A HEALTHY mesh, a clean hold, a dirty
  hold with a fresh pass and a host with no fabric check keep the fast pre-job path. It runs post-job on a failed job
  (forced, unless I36 drops it after a clean software exit), at startup (forced), inside the recovery ladder, after an operator's reset of a mesh
  (spec 04 I13 — the operator's clock, not a submitter's), on a `run_fabric` caller only when
  no pass is fresher than `FABRIC_CHECK_MIN_INTERVAL_SEC` (default 1200s), and post-job on a
  clean exit only when that exit's eth read reached no verdict (I30; a link-count-drop skip only
  when no passing pass is fresher than that interval). Every one of these runs the same check, one device open (I128).
- **I13 — The gate never resets over a tenant.** A foreign holder (uid ≥ `MIN_TENANT_UID`,
  1000, or below it in a broker job/exec scope or named in `TT_DEVICE_MCP_TENANT_UIDS`; 04 I6)
  skips the gate untouched: verification is deferred, an existing hold outlives the skip
  (`why=foreign_holder`), and `fsm.note` names the holder. The host rungs re-scan at fire time,
  and an incomplete scan counts as a tenant. The skipped probes are not waved through: the next
  job waits while a holder it can SEE stays (spec 01 I15). An incomplete scan does not hold
  dispatch.
- **I14 — Absence is never health.** An empty `/dev/tenstorrent` on a host whose baseline expects
  chips is every chip off the bus: mark dirty (`why=heartbeat`), hold, never release. A host that
  has never shown a chip skips with no hold — nothing there will ever verify.
- **I15 — Only proof releases.** A clear that verified (full pass) closes the episode; an
  unverified clear drops only the dirty bit (ends the RESETTING, never the doubt) and leaves the
  door held, with a durable event naming whether it was verified: `device_dirty_cleared` when the
  device leaves the hold, `device_dirty_dropped_held` when only the dirty bit drops and the hold
  stays, so no log line claims a clear the hold did not have.
- **I16 — The gate holds a frozen active-eth-core verdict and never resets it itself**, dirty or not: the freeze is a
  single-chip wedge with every chip on the bus, and the gate's galaxy reset is the measured all-chip drop for a chip that is off
  the bus. The idle relift resets a present-mesh freeze once its own read confirms it frozen (I56); it did not heal by waiting in
  any of 23 holds on one box in 30 days. Falling through to the gate's reset needs both kill switches off: the hold's
  (`TT_DEVICE_MCP_ETH_FREEZE_HOLD=0`) AND the mass-drop floor's
  (`TT_DEVICE_MCP_RESET_MIN_DEAD_FRAC=0`, spec 04).
  A read that hangs past the caller's bound is frozen-core evidence (False), not a skip.
  A built-in reader killed on its own (tighter) timeout is waited on until it has exited, up to
  `ETH_REAP_SEC` (2s) and at most half the slack under the caller's bound, so the wait never turns
  that skip into the caller's frozen verdict (2s at 60s/45s, 0.5s at the 10s post-job bound). A
  holder scan run right after it then does not find the dying reader still listed by the driver
  and defer an escalation as an incomplete scan (spec 04 I7). The override runs at the caller's
  own bound, so it has no slack and does not wait.
- **I17 — A fabric pass that ran but reached no verdict (exit 77) holds fabric-unverified and is
  never a reset trigger.** enum+ARC cannot see a wedged eth core, so "could not check" must not
  read as fit, and 77 is not a fault a reset fixes. Only a real healthy fabric verdict lifts it.
  Its message keeps the validator's first error line, on the built-in path and in the wrapper
  script alike: a `what():` line, else a filesystem error, else a logged critical/error/`TT_THROW`
  line, else the `terminate called` banner (which sits ABOVE `what():` and names only the
  exception type), else the last line. A `TT_FATAL @`/`TT_THROW @` header names only the source
  line and the failed condition, so it carries the message from the line under its `info:`.
  A run that reached no verdict keeps its exit code and the last 64 KiB of its output (stderr
  included) in a `<stamp>_fabric_cannot_check_none` incident bundle (`fabric.log`, `incident.json`
  evidence `rc`/`reason`), rotated with the other incidents, and its detail names the bundle, so
  the cause reads without a rerun. A rerun with the same reason within an hour reuses that bundle.
- **I18 — A healthy device is not reset because a job ended badly.** A timeout or kill is a
  reason to look hard (the full check, fabric included, post-job), then believe the answer. The
  one exception is a runtime-reported device fault, which outranks checks that are blind to it.
- **I19 — `TelemetrySampler` never reads `HealthMonitor.status()`.** It samples raw sysfs on its
  own clock (`SAMPLE_INTERVAL_SEC`) — status() is the last gate pass, minutes stale, and the gate
  can itself be stuck inside a fabric check holding the device lock. Its dead-chip isolation is
  deliberately lock-free, requires two consecutive all-ones samples, is suppressed while a reset
  scope is live (a reset reads all-ones by design), treats an all-chips blackout as a global event
  (report, never amputate), and removes the endpoint BEFORE it kills any device holder or stops a
  poller (I84) — the driver's fd-close path reaches a chip that is not detached, and a read of an
  off-bus chip stalls a CPU core and reboots the host.
  Its raw reads go through the chip-state gate (I66): it skips the sample while a reset step owns
  the chips, a chip it has confirmed lost reads as all-ones without a PCIe read until its re-read
  is due, and it stops the device pollers on the first hung sample, not the second, unless a chip
  on that sample reads all-ones and its remove is not tried yet: that stop waits for I84's
  detach-first valve, which stops them after the remove whether it worked or not.
  It also keeps each chip's last real heartbeat, reset by every broker reset step and frozen from a
  job's end until its post-job gate compares once: one that goes back while a live job holds the
  device, or at that compare, is the job's own reset and owes the full check with fabric at the
  post-job gate (04 I32).
  After the remove and the kill it marks the device dirty at once, before any wait. It then waits
  for the killed pids to drop out of the `/dev/tenstorrent` holder scan, through the spec 01 I67
  helper, for at most `HOLDER_RELEASE_WAIT_SEC` (30 s). The wait runs as its own task, off the
  sampler loop, so the loop keeps checking the other chips and keeps driving the hold deadline
  (I76's 10-min ladder) meanwhile; while it is pending, every reset and every re-enumerating rung is
  fenced (`reset_fence`, `reenumerate_fence`). A pid still listed at the bound is journaled
  (`dead_chip_holders_lingering`); the device stays held until recovery's reset and full post-reset
  check, fabric included, pass. Time to recover (dead chip): zero added when the killed holders are
  already gone (one scan), the release time when one lingers, at most 30 s. A killed holder still
  alive and stuck in the kernel on the chip at the bound is spec 04 I77: no rung re-enumerates PCI
  under it, and the host rung follows within 120 s.
- **I20 — A stalled sampler withholds the systemd watchdog ping.** The escalation ladder must
  never sit silently behind a dead sampler; a stall past `STALL_SEC` gets the broker restarted.
- **I21 — The idle relift lifts a hold only on proof, read-only for self-heal holds.**
  `eth_frozen` lifts only on a positively-advancing eth heartbeat; `off_bus` lifts once enum+ARC
  see the chip back, unless the eth read is affirmatively frozen or the last fabric verdict is
  UNHEALTHY, and only after the full gate, fabric included, passes (I52); a skip (`None`) never
  overwrites the fabric latch. The relift is
  rate-limited (`SELFHEAL_RELIFT_INTERVAL_SEC`, default 120s), single-flight, re-checks every
  guard under the device-op lock, and bails when the hold was re-dirtied or a chip drops
  mid-verify — a dirty device belongs to the pre-job gate, or with nothing queued to I68.
- **I22 — The fabric relift is the only relift path that runs the traffic pass, and it is off by
  default** (`TT_DEVICE_MCP_FABRIC_RELIFT`) except for a 77-only hold (I34) and an off-bus return
  (I52). It lifts only on an
  explicit healthy verdict; a 77 on retry or a failure holds. With it off, a fabric-unverified hold
  with any trace of a fault falls into the generic escalate category rather than standing forever.
- **I23 — Every hold terminates.** The hold-deadline watchdog puts a stuck hold on the durable
  timeline once per window; past the ceiling (`_stuck_hold_ceiling_sec`, default 600s; off-bus
  holds with a chip counted off the bus get one early attempt, the one-shot: an isolated chip, or
  one the below-floor gate counted and that is still off, spec 04 I96) a tenant-free hold is
  force-escalated through the gate's own gentlest-first ladder (spec 04). Both re-arm per episode.
  The one-shot is due one sampler interval into the hold (`_offbus_one_shot_sec`, 10 s, so it runs
  10-20 s after the hold opens): the hold opened on a gate that declined to reset below the
  galaxy-reset floor, and a chip that left the bus never returns by waiting. The early run checks
  for a tenant quietly first; if one holds the device it gives the one-shot back with no device op,
  event or rung, and the one-shot then waits `_offbus_hold_ceiling_sec` (default 120s) from the hold
  start, where the stand-down below and spec 04 I7 apply. A pending host action (spec 04 I34)
  suppresses the early run as it does any forced run. Time to the first rung for an idle partial
  off-bus hold (spec 04 class B1) falls from about 120 s to 10-20 s; with a tenant, the ceiling
  windows, the whole-tray path (spec 04 I37) and the worst case are unchanged.
  A window whose forced run stood down on a live tenant is given back, not spent: the next tick
  with no tenant (checked quietly first) runs it. A one-shot past the ceiling claims that window; a one-shot given back on a
  live tenant gives back the window it claimed too, so a hold whose chips came back meanwhile runs
  that window on the next idle tick instead of waiting one more whole ceiling.
  The windows count from the episode start, kept on disk so a restart while held cannot rewind
  them. A start left by an earlier process is restored only by the first hold of a process that
  has not yet seen the device fit, only within the same boot (kernel boot id), and never for a hold
  opened on a foreign holder; the first fit verdict with no hold open clears it. The start stays a
  bare timestamp that older brokers can read; the boot id lives in a sidecar that only qualifies the
  start it names (otherwise: carries only if newer than btime). An unparseable start is never
  restored. A tenant hold writes nothing until the holder is gone and the device is still held.
- **I24 — `server.py`, `fsm.py`, and `telemetry.py` import health only through the
  `tt_device_mcp.health` facade** — enforced by an AST walk over those files.
- **I25 — `TT_DEVICE_MCP_HEALTH_CHECK=0` skips the gate with no hold.** A host that will never
  verify must not shut the door once and forever. Set by an operator, or by preflight when a
  non-root daemon has no tt-smi; no install shape sets it.
- **I26 — The evidence dict keeps the legacy vocabulary.** `HealthState.as_evidence()` emits
  `{"heartbeat": .., "snapshot": .., "eth_heartbeat": .., "fabric": ..}` (the `pci` observation
  relabels to `snapshot`; heartbeat's verdict key is `verdict`, not `ok`) and
  `from_evidence()` round-trips it — the durable journal and the test fakes are built on it.
- **I27 — Platform resolution commits nothing it cannot prove.** A declared
  `TT_DEVICE_MCP_RESET_MODE` commits without touching the device; otherwise one boot snapshot
  caches board types and decides; an unreadable mesh commits nothing and the per-pass fallback
  stands (pinning per-target on a degraded Galaxy would ship the reset that cannot recover it).
  A probe that raises never stops the broker booting.
- **I28 — The eth-heartbeat rung arms itself per host, and vouches only for the links it has
  seen.** The startup self-test times the read; a fast answer arms (a frozen verdict still counts
  as armed — the read worked), a read that never measured leaves the rung off, loudly, and a
  disarmed reader skips — it never delivers a HOLD. A start that re-adopts a running job (spec 01)
  runs no self-test beside it: the read would hang on the chips the job holds. The rung stays off,
  naming that cause in `/health` (`eth_heartbeat_rung`), until the re-adopted jobs' scopes are
  gone; the self-test then runs, under the device-op lock, before the startup check reads or
  releases anything. A self-test that failed with a reader present
  (could not check, over budget, not runnable) is retried from the idle sampler tick, a full
  `ETH_CHECK_REARM_INTERVAL_SEC` (600 s) after the previous attempt, only on a HEALTHY device
  with no job queued, running or re-adopted and no post-job gate pending, under the device-op
  lock, so a missed startup budget no longer leaves the rung off until the next restart. The same
  retry runs at the head of every full health pass while the rung is off (the startup
  gate, the gates' full passes, every post-reset verify and the idle relift of an `eth_frozen`
  hold), under the device-op lock its caller already holds, so a reset or a gate re-arms the rung
  before it reads the mesh rather than leaving it off for the broker's life. It is unpaced inside a
  fault episode and for the first full pass after any self-test run that left a reader's rung off
  (so a missed startup or idle-retry budget is retried once at the next full pass, before it reads);
  every other full pass keeps the `ETH_CHECK_REARM_INTERVAL_SEC` pace, so a second hang keeps the rung off
  and journals `RUNG OFF eth-heartbeat` again. During an open fault
  episode (the device held or dirty for a fault; the `startup_unverified` hold every broker start
  opens is not one) a self-test that hung past its budget is evidence of a frozen eth core, the
  wedge that hangs the read: that pass records the eth read FROZEN, runs no traffic pass, and the
  device stays held (the gate's `eth_frozen` hold and its bounded escalation; a post-reset verify
  fails). Outside an episode a hung self-test only leaves the rung off, as before. A host
  with no eth reader yet (no python that imports ttexalens, or no probe) is retried too, but only
  at the `ETH_CHECK_REARM_INTERVAL_SEC` pace, inside a fault episode as well: no fault makes a venv
  appear, so an eth-venv provisioned after the broker started arms the rung within one interval
  without a restart, and a box with no ttexalens adds at most one resolve per interval, never one
  per full pass or post-reset check. It states its WARNING once, not at every retry. A rung a
  retry arms journals `RUNG ARMED eth-heartbeat (late)` with the cause it was off for, records an
  `eth_rung_armed_late` health event, and `/health` shows it in `eth_heartbeat_rung` (`armed`,
  `disarm_reason`, `armed_late`: when, and the cause it was off for). The built-in probe reports how many up links it
  measured; the broker keeps a high-water mark of that count (`eth_link_baseline.json` in the
  health dir, seeded by the self-test, written atomically; an unreadable file skips one read and
  is rewritten with the current count). An all-advancing read that measured fewer links than the
  mark is a skip, not a pass: the probe does not read a link that is down, so the count is the
  only place the loss shows. In the gate's own pass that changes the record (SKIPPED, not a
  HEALTHY eth reading) and not the route, since the fabric check runs on a skip as on a pass. It also
  changes the verdict of a pass that came with a down link left out: such a pass, while the last eth read counted
  below the mark, is a FAILED fabric check (`fabric_links_unseen`), never adopted (nor an operator
  verification job's, spec 01 I21) and never settling a post-reset debt (04 I32): the device stays
  held and takes the ladder, the 10-min hold ceiling, then the host rung, like any measured fabric
  fault. A clean exit's read that counts the drop fails the check the same way, without the pass
  and whatever its rate limit (I30). The drop belongs to the read that counted it: every eth read
  (the self-test's included) that prints no count (a crash, its own timeout, a 77, a disarmed
  reader, an override) clears it, so an old drop never fails a pass on a mesh a reset has since
  healed. A new mark (no file, or
  an unreadable one rewritten) is journaled `eth_link_baseline_seeded`: those are the only ways
  the mark comes down. It also changes the idle relift: an `eth_frozen` hold whose frozen core's link went down stays held
  instead of lifting on the cores that are left. A frozen verdict stays frozen. An operator
  override is still judged on its exit code alone.
- **I29 — An externally-driven read-only pass records but never acts.** `with_recover=False`
  journals its verdict, holds an unhealthy device, and freezes an incident bundle, but enters no
  rung of the ladder and never runs the fabric check regardless of `run_fabric`,
  `force_fabric`, or a dirty device. An unhealthy verdict marks the device dirty with
  `why="probe_unhealthy"` (`fsm.FAULTS`) — never `job_killed`, since no job is in play — leaving
  the device dirty for the next gate: the prologue that drives it is on the critical path of every
  node in an allocation; the recovery it declines is the epilogue's work (spec 07 `post-step`).
  The per-user daemon's start pass (I4) is the one internal caller; it then converts that dirty
  mark into a self-heal hold.

  `post-step`'s recovering pass (`with_recover` defaulted True) is bound by
  `TT_DEVICE_MCP_POST_STEP_DEADLINE_SEC` (default 600s), as ONE absolute deadline for the WHOLE
  route — the reclaim and the gate together, not the gate alone. `deadline_at =
  time.monotonic() + deadline_sec` is computed once, before the reclaim starts; the reclaim
  (`_run_step_reclaim`) and the gate (`_run_step_gate`) each get whatever of that budget remains
  when they start, not a fresh allotment apiece. Splitting the deadline this way — rather than
  starting the clock only once the reclaim returns — matters because reclaim itself is not free:
  it can run two rounds (SIGTERM, then SIGKILL) with a real grace sleep between them, and a
  genuine ladder climb after it can exceed the budget on its own — a `tt-smi -r` alone runs ~15s,
  post-reset fabric retries add 45-100s each behind a 60s sleep, and a wedged mesh has measured a
  255s fabric timeout — two or three of those and 600s is gone regardless of the reclaim.

  The deadline bounds the ROUTE'S REPLY, not either phase's device work: both the reclaim and the
  gate run as background tasks and, on the deadline, the route returns `inconclusive` and leaves
  whichever task is still running — never cancelled. Reclaim SIGTERMs/SIGKILLs real processes, so
  cancelling it mid-round is exactly as unsafe as cancelling the gate mid-device-op; the gate's own
  device work happens in `asyncio.to_thread` calls (holder scans, heartbeat reads, snapshots,
  incident capture), and a cancellation cannot stop a thread already running — cancelling the
  coroutine around it only unwound the gate's `async with _device_op(...)`, releasing the lock
  while the thread kept touching the device — exactly the case a hung read produces, since a
  stalled read is *why* the deadline fires in the first place. Never cancelling either phase, and
  holding both `_device_op` and the reservation below until whichever task is running actually
  completes, is what keeps a second gate or a freshly dispatched job from overlapping it. (Spec 07
  I9 covers the CLI/exit-code side of this.)

  A step reserves the device against job dispatch (`_reserve_external_step` /
  `get_external_step_free_event`) from immediately after its in-flight check — before `post-step`'s
  reclaim runs, not just before the gate — until whichever background task the route is waiting on
  finishes, released from that task's own done-callback rather than when the step's reply is sent.
  Because reclaim and the gate run sequentially under the SAME token, only one of them ever owns
  the eventual release at a time: a done-callback is attached to reclaim's task only when reclaim
  itself overruns the deadline (the route then returns without ever calling the gate); on a normal,
  in-budget reclaim, nothing releases yet and the token passes straight to `_run_step_gate`, which
  attaches its own. `job_runner` awaits the reservation before it ever calls
  `_ensure_device_clean_for_next_job` or spawns a job's process, so a job cannot dispatch underneath
  a step's holder scan, its `_device_op`, or (for `post-step`) its straggler reclaim — closing the
  window where the reclaim's own `to_thread` hand-off used to let a freshly dispatched job's
  process be misread as a stale straggler and SIGTERM/SIGKILLed. This is one-directional (the step
  never waits on the runner), so there is no lock and no cycle to deadlock on; `_device_op` itself
  cannot be held across the gate call for the same reason (`device_health_gate` acquires that same
  non-reentrant lock internally).

  **Step routes serialize against each other.** Both wait out any reservation already held
  (`_await_external_steps_clear`) before taking their own, bounded by the route's one absolute
  deadline. Overlapping was the earlier design and it was wrong: an Epilog and the next Prolog
  can each pass the in-flight check during the OTHER's pre-`_device_op` window (for `post-step`
  that window is the reclaim's own grace sleeps, up to ~20s), and a Prolog that answers in that
  window reads the epilogue's stragglers as foreign holders, reports the mesh `unfit`, and drains
  the node plus requeues the job (spec 07 I9) over a device that was seconds from being handed
  over clean. Its probes also run concurrently with the reclaim's signals, and two reclaims would
  interleave SIGTERM/SIGKILL rounds and each audit kills the other may have made.

  Waiting rather than refusing, because a refusal has the identical drained-node outcome.
  `external_step_active` therefore still never joins `_broker_work_in_flight`'s refusal
  predicate. The wait costs nothing in the ordinary case — nothing is reserved, so it returns at
  once — and a step still holding the device when the deadline expires means a recovery genuinely
  is in progress, so `inconclusive` is the true answer there, not a false verdict from a gate that
  never ran. The loop re-checks after every wake rather than trusting one event fire, so a step
  that reserves between the event being set and the waiter resuming is waited on too.

  The reservation is keyed by token (`_external_step_holders: dict[token, phase]`), not a plain
  flag. Two simultaneous holders are no longer reachable through the routes, but the keying is
  what makes relying on that serialization safe: a release clears only its own claim, and a
  double release (a bug, or a caller's own cleanup racing its task's done-callback) is a no-op
  instead of an under-count that would free the device while a still-live token remains.
  `get_external_step_free_event` is `set()` only when the holder map is empty.

  Both step routes ALSO refuse up front while the device is not idle of broker work
  (`_broker_work_in_flight`): a queued or running job, a running job's own teardown window (a job
  that just went `HUNG` is no longer `RUNNING`, but the runner still owns the device until it
  reaps the process and clears its own bookkeeping — read from that bookkeeping directly, not
  `JobStatus`, so this window is covered), or a broker device op already in flight outside any job
  (a reset, a fabric pass). This check is a snapshot, not a lock — the reservation above is what
  actually excludes job dispatch — but it still matters for what the reservation does not cover: an
  operator's own `tt_device_reset` takes `_device_op` directly and answers to nothing the
  reservation gates. `post-step` re-checks it after the reclaim returns and before the gate, so a
  reset that started during the reclaim's `to_thread` yield still stops the gate from running over
  it; a second refusal there still carries whatever the reclaim already found
  (`reclaimed`/`survivors`).

  A gate call that raises (rather than times out) still must produce a verdict, never an unhandled
  500 — both routes catch it via the gate task's outcome. The two routes are asymmetric here
  exactly as their in-broker twins are: `post-step`'s twin (`_verify_device_after_job`) marks the
  device dirty with `why="gate_error"` on a gate exception, so `post-step`'s gate task's
  done-callback does the same; `pre-step`'s twin (`_ensure_device_clean_for_next_job`) only clears
  and retries, taking no destructive action, so the read-only `pre-step` marks nothing and reports
  `inconclusive` — it found nothing it can vouch for, and marking the device dirty on the strength
  of an exception a read-only pass never diagnosed is not this pass's call to make. Marking dirty
  happens in the done-callback, not in the route's reply path, so it still happens even when the
  exception arrives after the deadline already sent an `inconclusive` reply. That same
  done-callback MUST retrieve the task's exception (`task.exception()`) whether or not it acts on
  it — skipping that logs "Task exception was never retrieved" at garbage collection, the asyncio
  warning this project's own history already hit once for the previous `wait_for`-based version of
  this code.

  The done-callback's own body — the log line, `_mark_device_dirty` (sysfs reads via
  `chip_snapshot_event`, `fsm.on_fault`'s durable persist) — does real work and can itself raise;
  asyncio swallows a done-callback's own exception into the loop's exception handler, so it never
  propagates to anything that could notice or retry. The release (`_step_background_tasks.discard` +
  `_release_external_step`) therefore runs in a `finally` around that body, not after it: a plain
  sequential release would skip both on exactly this kind of error and leak the reservation
  permanently, wedging `job_runner`'s dispatch until the broker restarts — a worse outcome than any
  race this whole mechanism exists to close.

  A step's reservation can hold `job_runner`'s dispatch for as long as its own gate call actually
  takes — unbounded past the step's deadline once a `post-step` recovery-ladder climb is under
  way, or forever if a `to_thread` read never returns at all (the wedged-chip read-hang signature).
  That cost is acceptable only because it is visible, not silent: the moment `job_runner` defers on
  the reservation it emits a `job_deferred_for_external_step` health_event and a matching log line
  naming the holder, and `_get_queue_status` (spec 02's `tt_device_queue_status` /
  `tt-device-mcp status`) reports `external_step_active` and a RUNNING row reading "external step
  reserved: `<phase>` (job dispatch deferred)" for exactly as long as the reservation stands.

  A reclaim that signals anyone is the one destructive thing this route can do to a process it
  does not own, so it gets the same durable record as every other privileged device action (the
  reset stream, `exec`): a `straggler_reclaim` `health_event` (signalled pids/uids, survivors, scan
  completeness) plus an action-log row. A reclaim that signals nobody writes neither — there is
  nothing to confess, and a row on every clean post-step would drown the ones that matter.

  "Signals anyone" is judged over every pid the reclaim actually sent a signal to across both
  escalation rounds (SIGTERM, then SIGKILL for whoever ignored it), not just the survivors of the
  last round it ran. A straggler that dies to SIGTERM drops out of the next round's targets by
  design (04's escalation only re-signals what is still there), but it was still signalled — the
  record must include it, or a run that SIGKILLed a tenant can land here with an empty audit.

  **The audit contract has no deadline.** A reclaim that overran its reply — or whose client
  disconnected — still killed real processes, and `inconclusive` going out to the scheduler is
  not a reason for those kills to go unrecorded. Both the in-budget path and the handed-off
  done-callback route their result through one helper (`_audit_straggler_reclaim`), so the record
  is identical either way; a `late` field marks the ones the reply that already went out could
  not mention. The earlier code discarded the eventual `ReclaimResult` on the timed-out path, so
  root SIGKILLing another user's pids appeared in neither the journal nor the action log.
- **I30 — A clean post-job exit reads the eth heartbeat when the rung is armed.** Enumeration,
  ARC and the snapshot cannot see a wedged eth core, so on an armed host (I28) the post-job gate
  on an exit-0 job also runs the passive eth read, bounded by `ETH_POST_JOB_TIMEOUT_SEC` (10s,
  the self-test's arming budget; a healthy read is ~1s). The reader's python import check
  (`eth.resolve_python`, up to three 10s spawns outside that bound) runs once per process, not
  per gate: its answer is cached and re-resolved only when the validator's `current` symlink is
  re-pointed, a candidate env var changes, the cached python or tree disappears, a built-in read
  crashes (exit 1) or cannot spawn, or a "no python" answer is older than 60s (one caused by an
  import check timing out is not cached). A frozen verdict — including
  that bound expiring (I16), and an operator override's own timeout — holds the door through the
  existing eth-frozen hold, with no reset.
  A read that reaches no verdict (the built-in probe's own timeout, a crash, exit 77, no runnable
  reader) runs the full fabric pass inside the same gate, exactly as a failed job's does, so its
  exit 77 holds fabric-unverified on a multi-chip mesh (I17). A read whose cores all advanced
  but whose measured link count is below the host's high-water mark (I28) is a skip of another
  kind: the drop stays until an operator deletes `eth_link_baseline.json`, and the check fails at once
  (`fabric_links_unseen`, no pass run) and the gate holds and takes the ladder, as after a reset. Accepted trade-off: a built-in read
  that armed in 9–10s outlasts its own 9s bound here, so that host pays the fabric pass after
  every clean job — fail-closed, and journaled. Only the startup self-test's arming (I28) turns
  this on; a disarmed host keeps the old clean-exit gate: snapshot only. The Slurm `post-step`
  gate on an exit-0 step gets the same read with the same fallback: its worst case (the 10s read,
  then a fabric check bounded by `FABRIC_CHECK_TIMEOUT_SEC`) is no more than a failed step's
  forced pass already costs inside the same step deadline (spec 07 I9), and an overrun answers
  `inconclusive` while the gate runs on (I29). The read-only `pre-step` pass never runs it.
  Rationale: on the field data behind this rule, 76–87% of post-job passes were this light
  path, and a stuck eth read was followed by a fabric failure 23 times out of 23.
- **I31 — A short chip count is a drop, between gates too.** The live liveness read
  (`_device_liveness_reason`, behind every admission and status query) and the sampler's
  `check_for_dead_chips` compare the sysfs node count with `HealthMonitor.expected()` — the same
  count the gate's heartbeat verdict uses, so the units cannot drift. Fewer nodes than expected
  is a degraded reason at once in the liveness read (one sample, no sleep), and a dirty mark
  (`why=heartbeat`, `chips_missing` event) after two consecutive short samples in the sampler.
  The sampler flags it only on a HEALTHY box: under an open episode (an off-bus hold the gate
  placed `dirty=False`) the short count is that same fault, and re-dirtying it would undo the
  hold. A reset in flight is excused as for all-ones. More nodes than expected is healthy; a host
  with no baseline (expected 0), or with health checks off (I25), is unchanged.
- **I32 — A stale verdict is re-checked before dispatch.** When the device is HEALTHY but the
  last probe pass (`HealthMonitor.status().at`, or the last re-check) is older than
  300 s, `_ensure_device_clean_for_next_job`
  runs a light re-check before admitting the job: the chip count against `expected()`, the
  two-sample ARC heartbeat (where the driver exposes it), and the passive eth heartbeat read only
  when that rung is armed (I28) and no foreign tenant holds the device. It NEVER runs the fabric
  traffic pass (I12) or the tt-smi snapshot. A short count or failed heartbeat marks the device
  dirty (`why=heartbeat`), so the admission loop's next pass runs the pre-job gate and the job
  stays at the door until a verify releases it; a frozen eth read holds as I16. It runs as a
  device op and re-reads the state under it: a hold placed, or a reset scope still active, while
  it waited ends it without a read. A re-check that raises is logged and is not a verdict: the
  device is not marked. A fresh verdict costs nothing, and the re-check never runs inside `_device_liveness_reason`, which answers
  status queries and must not sleep.
- **I33 — The startup fabric pass waits for the 1G hugepage pool.** With
  `TT_DEVICE_MCP_EXPECTED_CHIPS` set, and a Tenstorrent function behind an identity IOMMU domain or
  none, the broker polls `nr_hugepages` (1G pool) for up to `STARTUP_HUGEPAGES_WAIT_SEC` (120 s)
  under the device-op lock before the pass. The count it waits for is one page per such PCI
  function, never the declared chip count: UMD pins one page per function and the vendor setup
  allocates per function, so a card with two chips behind one function (n300, T3K) keyed on chips
  would wait for pages nothing allocates, and its relift would never run. Still short, it runs no pass (one would only exit 77):
  it records could-not-check with the reason `hugepages not yet allocated: N/M` (a
  `fabric_check_unavailable` event and a `skipped` action row) and holds `fabric_unverified`; the
  idle relift re-runs the pass once the count is met. Sysfs reads only. A dirty carried episode
  still runs the gate; an unreadable pool or a translating IOMMU waits for nothing. Every startup
  gate records exactly one `startup_hugepages` event with `need`, `have`, `waited_s` and `outcome`:
  `not_needed` (no wait: the opt-out without `TT_DEVICE_MCP_EXPECTED_CHIPS`, no function needing a
  page, or an unreadable pool, named in `reason`), `ready` (the pool was or became full),
  `short_held` (still short: the could-not-check hold above) or `short_dirty` (still short, and the
  dirty episode goes to the gate). The record changes no wait, hold or release. The shipped
  wrapper (`deploy/tt-device-fabric-check.sh`) makes the same count itself, with or without
  `TT_DEVICE_MCP_EXPECTED_CHIPS`: on a short pool it exits 77 with `hugepage pool not ready: N/M`
  without opening the device, and it names a validator run that died on `Failed to pin pages for
  hugepage` the same way. It keeps each run's whole output in `<output>/last-run.log`, overwritten
  per run (head and tail of each validator run past `TTDEV_FABRIC_LAST_RUN_MAX_BYTES`, default 4 MiB;
  the topology rerun can so leave two); a failed run's copy stays as `fabric-fail-<stamp>.log` (I125). A cap that is not a byte count of at least 1024 is logged
  and read as the default, never turned into a fault.
- **I34 — A hold whose only cause is a fabric 77 is re-checked, not reset below the 10-min bound.** `fabric_unverified`,
  not dirty, no reported fault, no isolated chip, and no pass measured the fabric bad
  (`last_fabric_ok` is not False): a 77 is a missing prerequisite, and a reset cannot produce a
  fabric verdict. Below the 10-min bound (spec 04 I76) neither the idle relift's generic
  escalation, the hold-deadline forced escalation nor the watchdog resets it; the idle relift
  re-runs the read-only fabric pass instead (on by default; `TT_DEVICE_MCP_FABRIC_RELIFT=0` drops
  that re-run, except for the one startup pass I39 owes), after the hugepage pool is full. At the
  bound spec 04 I76 runs the full ladder, then the power cycle, relift or not. Once a pass measures the fabric bad, the hold is no longer 77-only and I23 applies.
- **I35 — Retired** (number reserved).
- **I36 — A failed job that ended in a clean software exit does not force the fabric pass.** A
  FAILED job that exited by itself, inside its time limit, on a nonzero exit code of its own
  (`_clean_software_exit_code`: never a signal death in either convention, -N or 128+N, a
  timeout, kill, cancel, preemption or hang, and never a missing exit code) ended in a clean
  software exit, however long it ran. Its post-job gate drops the forced fabric pass when all of
  these hold: the device is HEALTHY and not dirty (no hold open), the eth rung is armed (I28), the
  last fabric verdict (`HealthMonitor.last_fabric_ok`) is OK, and nothing touched the device's
  health during the job: no nonfatal or fatal AER delta, link change or bus change in the job's
  PCIe record (I91) (correctable AER counts alone, on chips that still read present, do not count;
  `pcie_aer.correctable_only`),
  no contained chip, no runtime-reported device fault, no kill-reset debt (I69, which a runtime
  firmware-init failure in the job's own log owes; the plain debt of I116 for the nonzero exit alone does not count,
  and the shortcut settles it) and no reset
  awaiting its fabric pass (spec 04 I32). The gate then runs the quick checks of a clean exit
  (host-pci, heartbeat, snapshot and the passive eth read, I30) and journals
  `post_job_fabric_skipped` with reason `clean_software_exit` and the exit code. A failed quick
  check ends as it would after the forced pass: a frozen read holds (I16), a failed snapshot or
  heartbeat goes to the recovery ladder, whose reset is followed by the full check, fabric
  included (spec 04 I32), a Tensix core the job left running or a core read that could not finish
  takes the present-mesh reset and then the full check (I123), as does a core read that came back unknown (it could not
  tell) unless the job was a clean self-yield (I123), and a read with no verdict runs the full pass in the same gate, a
  link-count-drop skip included (the interval that rate-limits that skip after a clean exit does
  not apply here). So a failed job whose own code ended it and whose post-job reads all come back clean is
  released with no reset and no full check (I116). Any condition
  missing, the failed job pays the full pass as before. Only the
  in-broker job runner names a clean software exit: a Slurm `post-step`, a re-adopted job and a
  job the runner ended on its own error, before or after the spawn, still force the pass,
  whatever their exit code. Rationale: the pass is the heaviest load the broker puts on the mesh;
  on a box with weak trays every chip drop in two days started inside one, one of them forced by a
  job that failed on a plain Python `PermissionError` with every quick check green.
- **I37, I38 — Retired** (numbers reserved).
- **I39 — A startup pass that a missing prerequisite turned into a 77 is owed again once it lands.**
  The broker can start before `install-fabric-validator.sh` publishes the pinned validator's
  `current` link (its timer runs minutes after boot), and the startup pass then exits 77. When the
  validator (its binary or runtime root) was missing as the
  startup pass began, or the I33 hugepage wait ran out, and the pass leaves a 77-only hold (I34),
  the broker watches for the missing pieces with stat and sysfs reads only, backing off from 5 s to
  60 s, for up to `STARTUP_PREREQ_WAIT_SEC` (2.5 h, past the validator service's own start
  timeout). Once all are present it marks that hold episode as owed one fabric pass. The idle relift
  runs it even with `TT_DEVICE_MCP_FABRIC_RELIFT=0`, under the device-op lock with every guard of
  I22/I34. It lifts only on a healthy verdict and never resets. The pass is owed once: another 77
  leaves the hold standing, and the debt never carries to a later episode. The watch stops as soon
  as the hold is lifted or replaced by any other path, and it never runs the pass itself. With the
  validator present at startup, the only added cost is up to three stat calls.
- **I40 — A 77-only hold is bounded; past the bound it climbs the ladder, never forever.**
  Each idle-relift pass that 77s again on the same 77-only hold episode (I34) counts one retry.
  After 3 retries, or once the episode is
  600 s old with at least one retry behind it (a hugepage 77,
  I48, needs none), or on the first retry of a hold that owes the climb (04 I79: its reset already came
  back UNKNOWN, or this boot is a 77 reboot's result with the cold rung due), the broker
  journals `fabric_check_unrunnable_bound` (on every such pass), and climbs the present-mesh
  rung of the ladder with every guard of the stuck-hold escalation. The startup checks (enum+ARC,
  the eth heartbeat) never release it: no traffic crossed the links, and only a passing full check,
  fabric included, lifts a hold (I78), so the ladder's post-reset check decides, and the 10-min
  bound (spec 04 I76) ends with the power cycle when that check still has no pass. A post-reset
  fabric that is still a 77 after the eth-training retries (spec 04) is UNKNOWN, not a failed
  reset: it never clears the hold, never arms the reset cooldown or the gate's two strikes, and
  drives the idle ladder's host-rung climb only through the bound's climb, by way of spec 04 I29.
  The reset settles as this 77-only hold (not dirty, the reported fault it was the remedy for
  retired), its post-reset passes count toward this bound (so the next relift that 77s climbs
  at once), and this bound ends it. Not while a reset still owes a fabric pass
  (spec 04 I32): the startup checks prove no fabric after a reset, so such a pass climbs the
  present-mesh rung instead of releasing, and the reset's hold ends in a passing fabric pass or the
  ladder's bounded climb (spec 04 I29). That climb also reaches the host rung when the last-chance
  sweep still reads a 77 with no known no-reset cause: once per episode, then an operator hand-off
  (spec 04 I29), the device held until a full check with fabric passes. A 77-only hold that followed
  no reset releases as above.
  Idle path only: no added time between
  jobs. Below the 10-min
  bound the deadline escalation resets neither (spec 04 I30); at the bound it runs the full ladder,
  then the power cycle (spec 04 I76). The validator's `Encountered
  unrecoverable state` (links still missing after its retrains) is a measured fault, never a 77.
- **I42 — Removed (I128).** No cabling descriptor, so no mismatch verdict, marker, lift or latch.
- **I43 — A foreign-holder hold whose holder is gone is verified at once, not reset at the ceiling.**
  A hold placed only because a tenant held the device when the gate wanted to verify
  (`why == "foreign_holder"`) carries no measured fault. When the idle relift reaches it (the generic
  branch, so `TT_DEVICE_MCP_GENERIC_HOLD_ESCALATE` must be on) and a fresh holder scan shows no
  tenant, no RUNNING job, no reaped job's leftover and a complete scan, it runs the full check (I78:
  enum+ARC and a fabric pass on the full cabling, after the 1G hugepage pool is ready; the pre-job
  verify, enum+ARC, on a host where no fabric pass can run) under the device-op lock. It lifts on a
  pass only when no runtime-named fault is pending and the last fabric verdict did not read
  UNHEALTHY, and only if the hold is still the same undirtied foreign-holder hold after the check.
  A fabric pass that fails or finds a link missing keeps the hold. Time to recover (foreign holder):
  the full check (~45-100 s) before the lift, against ~1 s before; a hold that fails it takes the
  ceiling escalation and the 10-min bound (spec 04 I76). Any other outcome falls
  through to the existing ceiling escalation (I23 generic), which is unchanged. A tenant still there
  means no probe at all. It emits `foreign_holder_verify` with `lifted` either way.
  Logging only: the gate that places the hold, and this verify, name each foreign holder
  (`holders`: pid, ppid and parent comm, uid/user, systemd unit and cgroup, start time, and the
  command line with secret-named values and URL userinfo redacted, cut to 256 chars), read from
  /proc at first sighting; one gone mid-read is recorded `gone`. The reads run off the event
  loop under one fixed bound (1.5 s per scan); one still blocked then (a holder stuck in the
  kernel) is recorded `unread` and never waited for, and a pid already being read for another
  caller shares that read. Redaction runs in time linear in the command line and looks at no
  more than 1024 chars of an argument (Python's `re` holds the GIL while it matches). The read
  never raises or signals, and changes no verdict.
- **I44 — An idle foreign holder is named, never signalled.** A tenant process (`is_tenant`) that
  holds a device fd outside every broker job/exec scope and is not a descendant of the broker is
  tracked by its `/proc/<pid>/stat` CPU time (utime+stime+cutime+cstime), keyed on (pid, starttime)
  so a reused pid is a new process. Once that CPU time has not changed for
  900 s the broker emits
  one `idle_foreign_holder` health event naming the user and pid; the event is not repeated.
  The sampler drives one detached scan every 60 s. The broker never kills, signals or otherwise
  touches the holder: this only tells a person who to ask, because nothing bounds a hold beside a
  live tenant (I13).
- **I45 — Removed: the check is one device open (I128).** With no mismatch lift there is no re-baseline of the eth
  link mark and no cached mismatch; the mark stays a plain high-water mark (I28).
- **I46 — Jobs that keep dying on the fabric after passes that could not run are a known fault,
  held without a reset.** A finished job that failed on the fabric's routing (`could not find any
  forwarding direction`, `fabric router sync: timeout`, `waiting for active ethernet core`) right
  after a fabric pass that reached no verdict (a 77) ran on a mesh no pass cleared. After
  2 such jobs in a row, the broker declares a
  known fabric fault: it journals `fabric_known_fault` once, holds
  the device fabric-unverified with that reason and does not mark the job's failure dirty (the
  dirty flag's post-job reset only ends in another 77). The hold is outside the I40 bound (no
  fallback release) and below the 10-min bound the deadline escalation holds it without a reset
  (spec 04 I30) unless a runtime fault is reported; at the bound spec 04 I76 lifts the latch, runs
  the full ladder and then the power cycle. Any other job outcome, or a fabric pass that measured, breaks
  the streak. A healthy fabric verdict ends the fault; otherwise it expires after
  21600 s and the usual 77 path gets one more
  try, with the streak left one short so the next job that dies the same way declares it again.
  Bounds the loop one Galaxy host ran: a 77, a reset, a release on another 77, and the next job
  dead on routing, 24 resets in 2.5 h.
- **I47 — A missing cable reported by an operator's wrapper is a hardware verdict, not a pass that could not run.**
  An operator's own check (`TT_DEVICE_MCP_FABRIC_CHECK_CMD`) that exits 78 (`FABRIC_CHECK_HARDWARE_FAULT_RC`) is a
  HARDWARE FAULT: the broker declares the I46 known fabric fault at once (`fabric_known_fault`, `cause=missing_cable`),
  pages once per distinct reason and holds without a reset as I46 does, with the same expiry. The shipped
  `deploy/tt-device-fabric-check.sh` never returns 78 (I128). No reset, re-power or ladder rung reconnects a cable:
  without this the pass was a 77 and the broker reset and climbed until the 77 bound ran out.
- **I48 — A 77-only hold re-checks on a backoff and is never stranded.** The idle relift re-runs
  the fabric pass of a 77-only hold (I34) only once its next step of
  120, 300, 600, 1200 s is due (the last step repeating; a hold
  that owes the climb, 04 I79, uses the first step only). The
  first step counts from the hold's opening, each later one from the last re-check that read a 77
  again. An owed startup pass (I39) is not held back. The I40 bound's third retry so lands about
  17 min into the episode, and a hold nothing could end gets a fresh pass every 20 min rather than on
  every relift tick. For a hold a reset left owing its fabric pass, the backoff is not the only end:
  the escalation's sweep and host rung (spec 04 I29) bound it, and the backoff keeps re-checking
  meanwhile. A rung that ran and left the fabric still only 77ing measured no fault, so its
  terminal outcome does not take the broker DOWN (a state no idle path re-checks): the hold stays
  RECOVERING and the backoff keeps re-checking. A hold with a measured fabric fault or a named
  runtime fault goes DOWN on a terminal rung as before. A 77 whose output names the hugepage pool
  (`hugepage pool not ready`, or `Failed to pin pages for hugepage`) re-checks every
  `FABRIC_77_HUGEPAGES_RECHECK_SEC` (30 s) instead, below the relift interval too: boot fills the pool
  within a minute or two of the broker's start. A check withheld because the chips' IOMMU modes differ
  (I134) is treated the same. Those re-checks spend none of the I40 retries, which
  at 30 s would release a box no job can open yet; the I40 age bound still applies and ends such a
  hold on its own. The age counts from the episode's `since` as the FSM writes it
  (`%Y-%m-%dT%H:%M:%SZ`, UTC); a stamp in any other form has no age, and every 77 on it, a hugepage
  one too, then counts as a retry, so the retry bound still ends the hold.
  A check killed by the AER stop with no chip lost (04 I119) is no 77 to back off from: its re-check
  is due 30 s after the last tick began, at most `FABRIC_AER_KILL_RETRIES` (2) times per episode; when the
  second is killed too the hold climbs (`_fabric_77_fallback`) rather than idling on the backoff.
- **I49 — A fabric-unverified DOWN carried from an earlier boot is re-verified, never held forever.**
  The FSM record carries state, why, since and latches across a reboot, so a startup fabric pass
  that 77s lands its hold on a DOWN episode a previous boot left, which no idle path re-checks.
  When the record was written under another boot (both boot ids read and differ) and the startup
  77 found every chip present, no runtime-named fault, no isolated chip and no pass that measured
  the fabric bad, the gate reopens it once as RECOVERING. The check reads the record after the
  gate's own 77 hold, which sets `why` to fabric_unverified and clears `dirty`, so a carried DOWN of
  any cause or dirty mark reopens, as a fresh record's 77 hold would open: `why` kept, a fresh
  `since` (so the I40 bound and the hold clock count from this boot), the `escalated` latch dropped
  (a stale `ubb_reset_fired` from an older broker dropped too: the tray rung it
  latched is gone, spec 04 I23), and one startup pass owed as I39 (even with
  `TT_DEVICE_MCP_FABRIC_RELIFT=0`). It journals `boot_fabric_reverify` with the prior `since`. The
  relift, the I48 backoff and the I40 bound then lift it or fall back; a known fabric fault or a
  missing cable (I46/I47) stays held without a reset below the 10-min bound (spec 04 I76). A DOWN written this boot, or any finding
  above, keeps the hold as it was. With `TT_DEVICE_MCP_FABRIC_RELIFT=0` set the reopened hold gets
  only the owed pass; if that pass 77s again the hold stands to the 10-min bound, where spec 04
  I76 runs the full ladder and then the power cycle, as for every 77-only hold (I34). With I33 and I48 this ends the boot race in which the broker
  starts before the 1G hugepage pool is filled: the startup pass waits for the pool, or, when it
  77s on it anyway, the reopened hold re-checks every 30 s and lifts within 30 s and one relift tick
  of the pool filling, with no reset; a missing cable found then stays held.
- **I50 — A fabric check cut off by a broker stop is journaled, never lost.** systemd stops the
  broker by signalling its whole cgroup, the validator with it. While a check runs the broker keeps
  `fabric_check_inflight.json` in the health dir and removes it when the check returns. A
  cancelled check journals `fabric_check_interrupted` (`how=cancelled`) at once; a mark left by a
  SIGTERM or SIGKILL is journaled once by the next startup (`how=broker_stopped`, with when it
  started and whether it was the same boot) and cleared. Nothing is taken from the cut-off run:
  the startup gate runs its own full pass (I4).
- **I51 — Only the broker's main pid notifies systemd.** The unit sets `NotifyAccess=main`. At
  startup, before its first spawn, the broker records its pid and takes `NOTIFY_SOCKET` out of its
  environment, so no job, check or tool it starts inherits the socket. `_sd_notify` refuses a call
  from any other pid (logged once per kind) instead of sending one systemd would drop.
- **I52 — An off-bus return is gated by the full health gate, fabric included.** A chip that left
  the bus came back through a reset of some kind (its own, a tray's, the driver's), so no relift
  reopens the door on it until the full gate passes after its return: the 1G hugepages are allocated
  (a shortfall holds without running anything), enum+ARC read healthy, and the fabric pass returns an
  explicit healthy verdict. A 77 (`ok` None) or a failure holds. This applies to the `off_bus` self-heal
  relift (I21) and to a DOWN episode whose `why` is `off_bus` or `heartbeat`: DOWN is the terminal
  rung, but once every expected device node is back, no chip's ARC heartbeat reads all-ones and none
  is ARC-not-ready (04 I24: the gate would only fail on it, so the re-check holds without running it), the
  idle tick re-checks it on the relift pacing (`SELFHEAL_RELIFT_INTERVAL_SEC`) under the device-op
  lock. That re-check never resets. It lifts only on a passing gate, and only if the episode
  (`since`, `why`, `detail`, `dirty`) is unchanged after it, so a chip that drops mid-verify keeps it
  DOWN. A failed or unverifiable gate leaves it DOWN for the next tick. The pre-job gate runs no
  fabric pass (I12), so it never lifts such a hold either: with every chip back and enum+ARC healthy
  but no explicit healthy fabric verdict in that pass, it keeps the device held as a clean `off_bus`
  hold (`offbus_release_deferred`), even when no broker reset owes the fabric debt (a chip that came
  back with no cached BDF, an external tray re-power, a driver rescan), and the idle relift lifts it
  on the full gate. A drop the gate sees below the reset floor is an `off_bus` hold even when a
  runtime fault was reported with it, never `eth_frozen` (which is kept for a present-mesh wedge), so
  its lift and its DOWN re-check run this gate. An open `eth_frozen` episode whose detail names chips
  off the bus (tagged that way by an earlier build) counts as an off-bus hold for both. This is the
  system broker's rule: a per-user daemon (`should_privsep()` false) has no staged fabric validator, so no pass of
  its could read True. There the `off_bus` hold its start pass places (I4) lifts on the enum+ARC
  re-read, and the DOWN re-check is not armed.
- **I53 — A 77 with eth links measured down is a fault, not a missing verdict.** The validator
  cannot build a mesh with links missing and exits 77 instead of failing them. So when the last eth
  read measured fewer up links than the host's high-water mark, the fabric-unverified hold is not a
  77-only hold (I34) and not a no-reset hold: the idle relift sends it to the present-mesh rung (a
  galaxy reset, then the full post-reset check, fabric included) on its first pass instead of
  re-running the pass on the I48 backoff up to the I40 bound, and the hold deadline may escalate it.
  Only a passing post-reset fabric verdict releases the device; a 77 or a failure keeps it held. A
  read back at the mark clears the drop. Not for a known cable fault (a 78, I46/I47), a topology
  mismatch or fault, or a missing prerequisite (the hugepages, at startup too, or the validator):
  no reset fixes those, so they keep their no-reset hold. With every link up, a 77 keeps I48/I40.
- **I54 — A job that holds the device but does no device work reads `DEVICE IDLE`.** While a job
  runs, a host-side sampler (`device_activity`) reads once a second whether any of the job's
  processes holds a device node (the driver's per-device pid record, or the job's own fds where the
  driver does not publish one) and whether those holders' CPU time moved. No job holder, or holders
  with flat CPU time, is no work. The job's row, `tt_device_job_status`, `/health`, the CLI and
  `watch` show `DEVICE IDLE for <n>` only after no work on every sample for MORE than the threshold
  (1 s); a shorter gap reads active, and one sample
  with work clears it. A read that cannot answer (an unreadable driver record or fd list, a holder
  gone mid-read, a read that raised, a sampler silent for 5 intervals) is unknown, and unknown is
  never shown as idle. The sampler never opens the device, takes a lock or sends an ioctl, and AI
  clock is not used (it reads "open", not "working"). It starts when the job's process is spawned
  and is cancelled, never awaited, when the process is gone, before the end-of-job sweep and the
  post-job gate, so it adds nothing to the between-jobs path. Each sample also notes which chips the job's holders
  held, from the same per-chip driver record (`device_holders._driver_holder_map`, a host read); the union over the
  job is its opened set, kept for the post-job core read (I123). It is unknown (`None`) when no sample saw a job
  holder, or a sample saw one it could not place on a chip (no or incomplete record), and a job that held a chip for
  less than one interval may be missing from it. For the same read it also notes the tt-metal tree each holder runs
  from (I123), on a thread of its own, so a slow read never delays a sample. It is status and evidence only: it never kills,
  signals or holds a job, and the only health path that reads it is the post-job core read (I123). The job keeps its total idle time
  (footer `DEVICE IDLE:`, `idle_total_sec`).
- **I55 — Removed (I128): no gate reset follows a dispatch failure.**
  What stays: The below-floor and frozen-eth hold messages promise an escalation only when
  it is armed, and the off-bus hold message promises the whole-tray power cycle (spec 04 I37) only
  while the auto power cycle is armed; otherwise it says the broker cannot power-cycle the drop.
  With `TT_DEVICE_MCP_FORCE_ESCALATE=0` they say that the ladder still runs at the
  10-min hold bound (spec 04 I76), never that the hold has no automatic exit. An
  unkillable reaped leftover fencing every reset shows as `leftover_fence` with its fault class,
  deadline and escalation stage (spec 04 I70).
- **I56 A proven fault on a present mesh resets on the first idle relift, no grace.**
  When a hold stands for a frozen/unverified eth (`eth_frozen`) on a fully present mesh and the
  fault is already proven, the present-mesh galaxy reset runs on that relift instead of after the
  present-mesh grace. The fault is proven in two cases: (a) the last fabric pass measured a failure
  (`last_fabric_ok is False`, not a 77 skip) and the relift's eth read is not a positive frozen
  reading (`None` or advancing): the job-failed class (a job dies, the post-job gate measures fabric
  rc 1 with every chip present); (b) the relift's own eth heartbeat read is a positive frozen reading
  (`False`): a frozen core has not healed by waiting (all 23 holds in 30 days on one box ended in
  this reset, 0 during the grace). In both, the reset waits only for the episode's CPLD dump (spec
  04 I109), which `Recovery.reset` runs first, and the full check after it, fabric included (04
  I32), decides: a pass releases the device, a failed check keeps the hold and the 10-min ladder
  and power cycle of spec 04 I76. Budget 5 min: hold → first relift → CPLD dump → glx_reset → full
  check, about 3 min instead of about 5. Every other guard stays: the arm switch, retry pacing (one
  grace window between resets), reset scope, and no tenant (I13). An unknown read (`None`) with no
  measured failure keeps the grace.
- **I62 — A 77 from a validator crash gets one reset per hold episode.** When the last fabric pass
  could not run because the validator crashed on `map::at` (`what(): unordered_map::at` or
  `map::at`: it looked up a link or chip the mesh did not have), the fabric-unverified hold is
  treated as I53 treats a measured link drop, even when no eth read recorded one: not a 77-only
  hold and not a no-reset hold, so the idle relift sends it to the present-mesh rung (a galaxy reset,
  then the full post-reset check, fabric included) and only a passing fabric verdict releases the
  device. Only once per hold episode: after that episode's reset came back unverified (a 77 again),
  a persistent crash is a 77-only hold again and keeps I48/I40 and the I40 fallback (whose climb
  after an unverified reset is spec 04 I29), never a second reset from this rule. The I53
  exclusions apply. A relift tick that comes before the present-mesh grace (120 s) gets not-due
  from the rung and makes the next relift due at the grace end, not one relift interval later, so
  the reset starts within one sampler interval (10 s) of the grace; the same holds for an I53
  eth-drop 77. Time-to-recover for this class drops from the I40 bound (about 17 minutes) to the
  grace, one sampler interval and one reset and check: worst case about 4 minutes (120 + 10 + about
  100 s), inside its 5-minute budget. A crash that persists after that reset is a 77-only hold:
  the spec 04 I76 bound runs the full ladder 10 minutes after the hold opened and, if the full
  check after it still fails, requests the power cycle; worst case 10 minutes plus the ladder and
  check, then the power cycle and its boot cooldown. No step of this path lifts the hold without a
  passing full check, fabric included: a post-reset pass that fails keeps the hold, its episode and its clock, and the climb and the spec 04 I76 bound own it (no lift, I78).
- **I63 — A probe killed by a host shutdown or the broker's own stop is not a verdict.** systemd
  stops a unit by signalling its whole cgroup, so a host reboot SIGTERMs a running fabric,
  eth-heartbeat or tt-smi probe in the same instant it SIGTERMs the broker. A probe
  that exits by SIGTERM/SIGKILL (-15, -9, 143, 137) while the host is going down (system state
  `stopping`, or a queued shutdown/reboot/poweroff/halt/kexec/final target job), the broker's unit
  is `deactivating`, or the broker has received its stop signal, raises
  `CheckInterruptedByShutdown` (a `CancelledError`): it is logged `INTERRUPTED BY SHUTDOWN` and
  journaled `check_interrupted_by_shutdown`, and the pass unwinds as a cancellation. No failure is
  counted, no hold escalates, no ladder rung fires, no reboot or power cycle is requested and the
  device is not released: it stays as it was, and after the boot the hugepage-gated startup pass
  decides (I4). Anything else fails as before: the broker's own timeout kill (it reports no exit
  code and is never checked against shutdown), a signal outside a shutdown, and any doubt (a
  systemd read that fails counts as not stopping). Time to recover: unchanged for every fault
  class; the check costs at most three bounded systemd reads, only after a signal death.
- **I66 — No broker poller reads a lost chip, or any chip while a reset step owns them.** Each read
  of a chip's KMD sysfs telemetry (`tt_heartbeat`, `tt_aiclk`, its hwmon power and temperature, ...) is a PCIe read of its BAR; on a
  chip that left the bus or hung it waits for the completion timeout, stalls a CPU core, and enough
  of them escalate to a machine check that resets the host. `health/chip_state.py` gates every
  poller read (`read_heartbeats`, `chip_sample`, `chip_snapshot`, so the sampler, `/health`,
  `device_dirty`/`capture_incident` snapshots and the idle relift's reads). A chip is *lost* once
  the sampler reads it all-ones on two consecutive samples (marked before it is isolated); a gated
  read of a lost chip returns all-ones without touching it, what its last real read said, so every
  count and rung decides as before. A lost chip is read again only when (a) its sysfs node was
  re-created (rescan, external tray re-power, hotplug; a node the mark found none for counts once it
  appears), (b) in the 120 s grace after a broker reset or recovery step ends, at most once a second,
  so the post-reset verify reads the chip for real, or (c) by a decision read, which is not a poll: the gate's heartbeat verdict (between-jobs gate, dispatch
  recheck, idle relift, post-reset verify), the per-host reset gate's off-bus count, the gate's rung
  counts and reboot decision, the DOWN off-bus recheck, the hold-deadline escalation, the recovery
  ladder's reads, and the tenant verdict of job admission, `tt_device_exec` and a Slurm step. A
  decision read reads a lost chip whose last real read is at least 1 s old, so no hold, rung or
  refusal rests on a value nobody read, and back-to-back decisions read a dead chip once. No poll
  clock makes a lost chip due: the sampler, status and `/health` never read it, however long it
  stays attached. A read that is not all-ones clears *lost*. A chip whose PCI remove failed, timed
  out or was skipped (PCI-wedged, I84) is *sealed* (`chip_lost_sealed`): it is still attached, so no
  decision read reaches it either, only (a) and (b), and the hold it leaves heals it. A removed chip
  is not sealed. Readers that map every chip do not run while a chip is lost and still attached
  (outside this broker's own reset step): the eth heartbeat body is `skipped`, never a pass (the
  heartbeat check already fails on that chip); the health probe's device and idle verdicts stand back, as they do while a reset step owns the
  chips. A present chip that hangs (its heartbeat frozen, config space still answering) gets no PCI
  remove: tt-kmd's remove runs its MMIO cleanup on any chip whose vendor ID reads, the access a hung
  endpoint never completes. Its heartbeat frozen on two samples in a row holds the device instead
  (`chip_hung_held`, `removed: false`, hold why `heartbeat`), once per episode (a hung chip on a 2.5 GT/s link is
  removed instead, I131); the hold's ladder
  heals it, and only a full check with fabric on every cabled link lifts it (I78). A whole-mesh
  stall (the re-init blip), a reset step or a reset scope still cycling the chips does not count.
  The sampler still reads a hung chip's heartbeat: that read is the detector. While a reset step owns the chips (`reset_in_flight`, or a reset
  scope still cycling them after the broker stopped waiting) every chip is *recovering*: the
  sampler skips its sample, `/health` serves the last live picture and reads nothing, and only the
  step's own reads run, ungated. The I83 cut is one of those step reads: after a mesh reset whose
  POST_RESET failed, one heartbeat read of each failed chip only, nothing else. The device pollers (telemetry services) stop on the FIRST sample
  that shows a present chip hung, not the second, when every hung chip on it still answers (a
  heartbeat that did not move: the read came back, so the chip completes the driver's fd-close
  messages, a power-state ARC message polled for at most 1 s). While a chip on the
  sample reads all-ones and its remove is not tried yet (a first strike, or inside the fast
  cadence's confirm gate) the sampler does not stop them: a stopped poller closes its fds, and
  tt-kmd's close path (noc cleanup, memory teardown, power-state message) reaches every chip that is
  not detached, and only the PCI remove marks it detached. It journals `pollers_quiesce_deferred`
  (`reason: chip_not_detached`) once per hung set and leaves the stop to the dead-chip valve, at
  most one more sample later (`SAMPLE_INTERVAL_SEC`, 10 s; under the fast cadence a lone chip's
  confirm gate is `CONTAIN_CONFIRM_SEC`, 1.5 s, I79), the window the two-sample proof already accepts. The valve stops them after its
  remove, whether the remove worked or not (I84). A chip whose remove already failed or timed out is
  never retried, so it does not defer the stop: the sampler stops them on that sample. Left running,
  the pollers would not spare that chip the close: they would read it on every sample until the
  hold's first reset (up to spec 04 I76's 10-min ladder), and a crashed poller that systemd restarts
  closes and reopens its fds on it each time (tt-kmd's open path sends the same power-state
  message). Stopped once, each fd closes once and stays closed, and systemd does not restart a unit
  stopped on request. A reset that owns the chips quiesces them itself. A whole-mesh blip or a reset does not count. They are not restored after a failed or timed-out
  reset, even while the FSM still reads HEALTHY: the device stays held and their start is owed to the next close to HEALTHY,
  reached only through a passing full check, fabric included (04 I12's deferred restore). The state is
  published atomically to `chip-state.json` (spec 06) and on `/health`, so other readers on the
  host can stay off a chip the broker knows is lost or under reset. The post-reset full health
  check, fabric included (I4, 04 I32), is unchanged: it runs inside the op or its grace and reads
  every chip. Time to recover: unchanged for whole-tray drop, partial off-bus, ARC not ready,
  fabric/health-check failure, dispatch failure, hold-deadline expiry and dirty boot (their rungs
  re-create the nodes or run in the op or its grace). A chip that returns on its own on the same
  node, outside any broker step, is seen by the next decision at once (the sampler and `/health` see
  it within 30 s instead of 10 s), so it never starts a hold, a rung or a refusal; the DOWN off-bus
  recheck no longer waits another relift interval (up to 120 s) on it, and the hold-deadline
  escalation no longer takes the off-bus ladder for it. A decision on a chip still lost costs at most
  one read of it per second. Pollers left stopped after a failed reset are a telemetry gap
  only. Leaving the hung-sample stop to the valve while a chip reads all-ones changes no class's
  time to recover: the stop neither marks nor lifts a hold, adds no wait, and the valve's two-sample
  proof, its 15 s-bounded remove, the hold and the 04 I76 ladder keep their timing. Lost and recovering state lives in process memory: a reset step clears recovering on every
  exit (return, raise, cancel) and opens the grace, and a fresh broker publishes a clean
  `chip-state.json` at boot, over a file a crashed process left.
- **I65 A release wakes a held job at once; the wake never dispatches.** A tenant job held at the
  door (spec 01 I15) waits on a wake, not only on `TENANT_HOLD_POLL_SEC`. Any close of the device
  episode to HEALTHY (the startup gate, a reset, the idle relift, a forced escalation — every path
  through the FSM), a `device_released`, and a retired runtime fault (`device_fault_cleared`) wake
  every held job, which re-runs its full admission gate at once (at most one gate pass per
  `TENANT_HOLD_WAKE_MIN_GAP_SEC`, 1 s, per hold). Only that gate's own verdict dispatches: a wake
  while the device is still held for any reason keeps the job held. The poll stays as the
  governor for holds no release path ends. Queue-resume latency after any hold is about 1 s, not
  up to 60 s, for every fault class.
- **I61 — A clean exit's timed-out eth read is read once more, then the fabric pass decides.**
  When a post-job gate after a clean job exit reads the passive eth heartbeat and the read times
  out with no verdict (`could not check`: `read timed out`, not a link-drop skip, not a frozen
  verdict, not a probe crash or exit 77) while host-pci is OK, the gate waits
  `ETH_POST_JOB_RETRY_SETTLE_SEC` (2 s) and reads once more, with the same bound. The timeouts
  cluster on the first job after a mesh reset, on a mesh every other check finds healthy, and a
  healthy read answers in about 1 s. The retry's verdict stands: a measured one (advancing, frozen,
  link-drop skip) is handled exactly as a first-try measurement. One still unmeasured runs the full
  fabric traffic pass in the same probe pass, as every other no-verdict read does: a pass releases
  the device, a fail holds it and goes to the bounded recovery (I69 and the ladder, with the
  full check after each reset deciding the release). A timeout never takes a present-mesh reset by
  itself: a reset the mesh did not need costs about 150 s and risks a chip dropping at the next
  all-link traffic start. A read whose host-pci is not OK is not retried. The added time on a
  healthy mesh is the settle plus one read (about 3 s) when the retry measures; when it does not,
  the fabric pass (about 100 s) replaces the reset. Unchanged: only the full check
  with fabric, just passed, releases the device. The device's readers (the telemetry poller)
  are stopped for the reads, as for the fabric check, and restored on every exit, an error included.
  A timed-out read keeps what the built-in probe printed before it was killed: the probe prints a flushed phase
  line before its attach, before each device's eth pass and before each chip's core sweep, and flushes the
  `eth-links` and not-done lines; `run_probe` (not streaming) reads what is left in the pipe after the kill, for at
  most 0.5 s and 64 KiB, and returns it with rc `None`. The detail names the last phase line. The probe watches each
  stopped core for its whole window (0.5 s), so a mesh whose eth cores all stopped outlasts the bound at a chip that
  is no worse than the others. Once a core read as stopped, every later eth phase line therefore ends with
  `(heartbeat stopped on <n> of <m> core(s) read before it)`. The verdict
  stays "no verdict". A first read that
  timed out inside the core sweep (where each `go_msg signal not done` line is printed) is not read again (a second
  ~32 s read of the same mesh learns nothing): the verdict is still unmeasured, so it owes the same fabric pass
  and the reset path that follows, exactly as a retry that stays unmeasured does. A read that stopped in the
  attach or the eth passes, or kept no output, is read once more as before. The kept output feeds only that
  detail and the retry decision: a timed-out read counts no links, so it never moves the link mark (I28).
- **I69 — A job the broker stopped mid-run is followed by a reset, then the full check.** A job
  that hit its timeout, one the hung reaper stopped (HUNG), or a running job stopped by a requested
  kill (`tt_device_job_kill`, the REST kill, or a `tt_device_job_run` whose client went away, spec
  01 I66), owes the mesh one reset. So does a preemption (spec 01 I20) that `_preempt_kill`
  ended by force: a preempted job had its grace minute and did not end itself, and its tree was
  signalled (SIGTERM, then SIGKILL at most `PREEMPT_KILL_GRACE_SEC` later). That is a
  broker-side timeout like any other (`preempt_forced_job_ids`, read and dropped at the job's
  end), whatever its exit status, unless the kernel's exit records witnessed every process of
  the tree exit through its own code on SIGTERM, with no SIGKILL (`Job.preempt_clean`, spec 01
  I20): nothing was cut mid-flight, the mark is dropped, and only the fast post-job check runs
  (a failed one holds the device for the bounded recovery). If that clean end's own exit status
  is a proven 0 (`Job.preempt_exit_status`), no post-job check runs at all, on a HEALTHY device
  with no other debt open (spec 01 I20). A SIGKILL, any signal death or an
  unwitnessed exit (a re-adopted job is never witnessed) keeps the debt. The one exception, where the core-state check runs, is spec 01 I76:
  there a process that died from the cut's own SIGTERM (`Job.cut_sigterm`) and a busy AI clock left by the killed job do
  not keep the debt by themselves; the check's "no core still running" decides. Where it runs, a preempted job whose chip reset was still running at the cut, or that met a debt or hold before its end, keeps the reset first: no full check ahead of it. A job that ends itself
  inside the minute is not preempted and owes none. A kill mid-run is how a mesh is left wedged mid-collective, and
  a fabric pass that happens to pass does not clear what it cannot see. Every submit path (MCP,
  REST `tt_device_job_run_bg`, the CLI) runs through the same runner, so each owes it the same way.
  A job that failed on its own (FAILED, any exit code) because the runtime could not bring the
  device up owes the same reset: its log tail (the job's output, from the end of the runner's header on; a command line that only names a fault text, such as a grep pattern, never counts) names a firmware-init failure
  (`_RUNTIME_INIT_FAULT_SIGNATURES`: `failed to initialize fw`, `waiting for physical cores to
  finish`), or the runtime printed an unrecoverable-device line (`DOOMED_PATTERNS`) and the job
  exited before the reaper's grace ran out. Such a job ends in a plain exit code, so without the
  debt the clean-exit shortcut (I36) handed the same wedged mesh to the next job, and every job
  failed the same way with no reset and no hold. A failed job whose log names neither owes only the
  plain debt of I116, which still yields to I36. A job that exits 0 (COMPLETED) but whose own log shows a
  fatal device error counts as a failed job: the last 64 KB of the log, the file the broker already
  keeps and no device read, is matched against one short constant list of exact strings
  (`_JOB_LOG_FATAL_MARKERS`: `failed to initialize FW`, `potential hang detected, the device is
  unrecoverable`; never a generic word). A hit owes the same debt, with the reason `job log: <marker>`
  in the `kill_reset_owed` row and the gate's hold reason, and the gate runs as for a failed job:
  the full check, fabric included, never the I36 shortcut. A marker only in
  older output or only in the log header (the command line), a clean log, a clean exit-0 job with no marker, and a job with a non-zero exit (whose
  path is as above) are unchanged. Time to recover (the runtime-init class): one reset, then one full check, as below
  (~3-5 min on a Galaxy).
  The runner records the debt when the job ends, and `_monitor_readopted_scope` records it for a
  re-adopted job (spec 01 I7) that its timeout, a requested kill or a preemption
  stopped; that path drops the job's requested-kill and forced-preemption marks at the job's end
  either way. A job a reset or recovery killed (its own
  kill), and one that named a known fabric fault (held without a reset, I46), owe
  none. Every process tree the broker kills logs one INFO line in server.log (`JOB_RUNNER
  job_id=<id> KILLED process tree: reason=<why>; ...`) naming the unit or process group and pids
  it stopped and the ladder step that ended it: the timeout, hung and kill ladders, a preemption
  (`ladder ended at SIGTERM (preempt kill)` or `ladder ended at SIGKILL (preempt kill)`) and a
  reset that stops a re-adopted job's scope (`reason=device reset`). The next post-job gate pays it: it skips the
  pre-reset fabric traffic pass and the passive eth read, captures the incident (`job_killed`),
  logs one line and journals `kill_mesh_reset` (its `cause` field is `kill`, or `plain_exit` for the I116 debt), and fires `STAGE_SMI_RESET` through a per-episode
  latch (`tt-smi -glx_reset` on a Galaxy, `tt-smi -r` per target
  elsewhere). Only when every chip reads present and ARC healthy: anything else is a different
  fault and takes its own rung on the same evidence. A bridge reset covers only the chips it reset, so
  it does not settle the debt. When a chip is off the bus the bridge reset still goes first, with its
  own full check, fabric included, right after it, and no mesh reset before that check. A pass settles
  the debt with no mesh reset. A fabric pass that ran and failed with every chip on the bus and the
  debt open pays the one present-mesh reset at once, in the same gate, on the path above (the latch,
  the cooldown and the pre-reset holder scan apply, and no chip may be off the bus or frozen),
  journaled as `kill_mesh_reset` with why `full check failed after a per-chip recovery: ...`; the full
  check then runs again. It does not wait for the 10-min bound. The below-floor bridge
  reset (spec 04 I89) counts as a bridge reset here. A chip still off the bus gets no mesh reset from the
  debt, and a pass that could not run (a 77) holds fabric-unverified as before: only a later passing
  full check releases it. Only the full post-reset check (fabric
  traffic included, spec 04 I32) releases the device; a failed one keeps it held
  and climbs the bounded ladder, never a release. One case checks before it resets (I89,
  multi-tray mesh only): a job that ended PREEMPTED, or KILLED by a requested kill, whose broker
  stop ladder saw its whole tree gone with no SIGKILL (`Job.stopped_clean`; a `systemctl stop`
  reap counts as a SIGKILL), when the I89 quiesce killed nothing, found no job process or holder
  left and read every chip present. The gate journals `kill_reset_deferred` (job, end, why) and
  runs the full check, fabric over every cabled link included, before any reset. A pass releases
  with no reset (`kill_reset_not_needed`) and settles the debt. A fail (fewer links than cabled,
  a fabric pass that could not run, or any other failed probe) on a mesh whose fast checks are
  healthy journals `kill_mesh_reset` with why `full check failed after a clean stop: ...`, runs
  the one reset, then the full check again, then the bounded ladder; a fast-check failure goes
  straight to the ladder. Timeout and HUNG ends, a SIGKILL at either bound, a FW-init debt, a
  re-adopted job and the startup gate's debt (I74) keep reset-first. A spent latch or a reset
  cooldown journals `kill_reset_skipped`, clears the debt and keeps today's path
  (the dirty exit's fabric pass). Any reset since the job ended also settles the debt. A debt
  still open when the runner takes the next job (a re-adopted job's, which has no post-job gate of
  its own) is paid before that job's door by the same post-job gate (`job_failed`: one reset, then
  the full check), after the foreign-holder wait and the external-step wait and just before the
  pre-job gate, so its holder scan is never taken under a pre-step gate's; never by the pre-job gate, which runs no fabric pass; on an idle queue the I68
  relift pays it. A reaped job's leftover still holding the device (spec 01 I16) makes the gate
  skip before it reads the debt: no reset runs over it, the debt and the dirty flag stay, and no
  wait is added (the leftover's own escalation bounds that hold). The debt lives in memory only:
  a broker restart or host reboot drops it, and the startup gate (I4) re-proves the mesh with the
  full check, fabric included. A debt still open at the startup gate is paid there (I74). Time to
  recover (a timed-out or killed job, the job-kill class): kill ladder (unchanged, at most 75 s),
  then one reset (bounded by `DEVICE_RESET_TIMEOUT_SEC`; ~62 s for a Galaxy `glx_reset`, ~15 s
  for a per-target `tt-smi -r`), then one full check (fabric pass bounded by
  `FABRIC_CHECK_TIMEOUT_SEC`). Against today, a wedged mesh saves the failed pre-reset fabric pass
  (~45-100 s), and a mesh that was fine pays the reset minus that pass (~+0-20 s on a Galaxy,
  ~+15 s per target). No wait is added. A preemption (the preemption class) pays the same: its
  grace minute (`PREEMPT_GRACE_SEC`, 60 s, no signal), its kill (SIGTERM, then SIGKILL at most
  `PREEMPT_KILL_GRACE_SEC`, 20 s, later), then one reset, then the full check; the waiter is
  dispatched at most 20 s later than when the SIGKILL landed at the minute's end, and a job that
  ends itself inside the minute with a non-zero status frees the device with the ordinary
  post-job gate, sooner than any kill; one that returns 0 gets no gate (below). A preemption witnessed to end cleanly on SIGTERM (spec 01 I20) skips the reset and
  the full check: the waiter starts after the fast check, about 45-105 s sooner on a Galaxy;
  one that returns 0 (on SIGTERM, or ending itself under contention) also skips the fast check
  (snapshot plus eth heartbeat), so the waiter starts right after the job's end. That skip also drops the eth heartbeat read,
  the only post-job catch for a frozen eth core after a clean exit (class D, mesh present,
  fabric/eth failure): such a fault left by an exit-0 preemption is found at the next job, at
  most that job's runtime, or `HUNG_SILENCE_SEC` (300 s) for a silent hang, then takes the
  normal class D path, and that job is lost. A fault the sampler or a job-output scan sees
  still holds and gates as before. A killed one, a
  non-zero or unproven status and a normal completion are unchanged. The door payment's move adds no
  wait: the foreign-holder and external-step waits it now follows already ran before the job's
  gate, with their own bounds. A job that did not exit 0 and left any chip above
  `IDLE_AICLK_MAX_MHZ` when it ended (the post-job clock check's read, taken at the job's end,
  before the gate) owes the same reset: the busy clock means it died with the device open, stopped
  mid-run by something the broker did not send (a signal it did not handle, often a child's, so its
  own exit can be a plain 1). Not when our own reset killed it or it named a known fabric or topology
  fault. Time to recover for this class (a job killed from outside the broker mid-run): before, the
  forced fabric pass ran on the open mesh first (up to `FABRIC_CHECK_TIMEOUT_SEC`; seen: 147 s to an
  exit 77), held fabric-unverified, and only the idle relift's next failed pass and the stuck-hold
  escalation reached the reset, ~7 min to the reset and ~9.5 min to release. After: one reset (~33-62 s
  on a Galaxy) and one full check (~91 s seen), ~2-2.5 min, with no added wait. A failed job that
  closed the device (idle clock) or whose clock cannot be read keeps the forced pass, unchanged. An
  off-bus chip's 0xFFFFFFFF read (above `AICLK_READ_MAX_MHZ`) is unreadable, not busy, so it owes no
  I69 reset: an off-bus fault (class A whole-tray drop, class B1 partial off-bus) takes its own path
  instead of the kill reset.
- **I89 — On a multi-tray mesh the owed post-kill reset waits for the job's teardown, then
  settles.** On a mesh of two or more UBB trays (`expected >= 2 * UBB_CHIP_COUNT`), the gate that
  pays an I69 debt first waits until every process of the stopped job is gone and no process
  outside the broker holds a device node. A mesh reset issued 1-2 s after the SIGKILL, while the
  job's teardown still ran, left a chip off the bus or failing its post-reset check in 5 of 20
  cases, against 3 of 49 abnormal ends with no reset; the 8-chip reset showed no such effect.
  The job's processes are found by its scope, by its tag (a child that called setsid or
  double-forked keeps both) and by the exact (pid, starttime) of each process its end's survivor
  sweep left alive; a zombie counts as gone. A device holder counts unless it is the broker's own; the one
  exception is a preempted cut job that may take the quick after-cut check (spec 01 I76), whose wait and settle ignore the
  telemetry reader (an infrastructure holder whose executable basename is `tt_telemetry_server`), while the event's `holders`
  still lists it, flagged `telemetry`.
  A pid the driver names that the scan could not attribute (root reads an exited process's fd
  table as empty, so the pid is a scan gap), and a holder that is a zombie, are ruled on by the
  pre-reset scan's own rules (spec 04 I92, `classify_gap_pids`), not a copy of them: a zombie whose
  whole thread group has exited, its file open in no other process by a complete /proc walk, is
  quiet and ends the wait at once; a zombie with a live holding thread or with threads /proc cannot
  settle, an exited zombie whose file is open elsewhere or whose walk was incomplete, and a live or
  unreadable gap pid each count as holders, logged in the event's `holders` with their verdict
  (`holds`, `unknown`, `open_elsewhere`, `walk_incomplete`, `live`, `unreadable`). A gap no pid
  explains (an unreadable driver pids file) keeps the wait to its bound, is logged in `gaps`, and
  the reset's own holder scan rules on it.
  The wait is bounded by `POST_KILL_REAP_WAIT_SEC` (30 s). At the bound each job process still
  alive gets SIGKILL and is logged with its pid and cmdline, then `SURVIVOR_KILL_WAIT_SEC` is
  allowed for it to go. A holder that is not the job's is never signalled here: the settle is
  skipped and the reset's own pre-reset holder scan rules on it, so the hold stays and the
  bounded ladder decides. Once quiet, the mesh settles `POST_KILL_SETTLE_SEC` (10 s) and every
  chip is read. The probe pass then routes the episode as before: a mesh read whole pays the debt
  with the present-mesh reset (`mesh_reset`); a chip still unreadable is an off-bus fault and
  takes its own rung, bridge reset and rescan first (`sbr`), and the whole-mesh reset follows only if
  every chip came back and the full check after the bridge reset failed on the fabric (I69), never
  while a chip is still off; a whole
  tray or every chip off goes to the broker's own power-cycle path (`power_cycle`). The full
  check, fabric over every cabled link included, must pass before release, and a failed one keeps
  the hold (I69). The wait and the settle count inside the hold's 10-min ladder bound (spec 04
  I76). Each such gate logs one `post_kill_settle` health event and one server.log line
  (`post_kill_settle: route <route>; ...`) with the route, the reap wait, the settle time, the
  seconds since the last job process was seen alive, the processes killed at the bound, the
  holders left (each with its pid, user and redacted command line, so a holder can be named), the per-chip readability before the reset and the chips sent to their bridge
  reset (`sbr_chips`). A clean stop of a preempted or cancelled job takes the
  `no_reset` route when the full check it runs first passes (I69). An 8-chip mesh and a job that
  ended itself are unchanged.
- **I90 — A hold carried into a boot the broker's escalation brought up reads as its pending
  startup check.** The carried episode's detail describes the boot that is gone: after a power cycle
  that brought every chip back, a hold still reading "1/32 chip(s) off the bus" misleads anyone
  reading `device unverified: ...`. On the boot's first broker start, when the boot is attributed to
  a broker-fired escalation (spec 04 I88), the detail becomes `startup check pending (before this
  boot: <old detail>) boot attributed to ...`. The old detail stays inside, so every text match on
  the detail (the foreign-holder prefix through `unwrap_startup_pending`) reads as before, and the
  wrapper never nests across boots or restarts. Only the text changes: the hold, its why, state and
  dirty flag, and the startup full check with fabric that alone lifts it (I4, I32) are unchanged.
- **I74 — The startup gate pays a kill-reset debt it finds open: reset, then the one full check.**
  A re-adopted job (spec 01 I7) that the broker stopped before the startup check ran (its timeout,
  a requested kill, or a preemption kill) leaves an I69 debt open when the startup gate (I4)
  runs. That gate pays it the way the post-job gate does: no fabric pass or eth read before the
  reset, one reset
  (`kill_mesh_reset`, same latch and skips as I69), then the one full check, fabric included,
  before release. A failed post-reset check keeps the device held and climbs the bounded ladder; it
  never releases. The read-only startup probe (`with_recover=False`) leaves the debt open. A debt
  owed after the startup gate is still paid by the post-job gate (I69). Time to recover (the
  job-kill class at broker start): one forced fabric pass (~55-60 s on a Galaxy) less, and no
  release then re-hold between the startup check and the runner's door. The hold clock of any
  off-bus episode the reset starts is not shortened.
- **I57 — An incident bundle never presents another pass's fabric transcript as its own.** The
  monitor stamps `last_fabric_output_at` with the start of the run that produced
  `last_fabric_output`; the gate records when its pass began and hands both to
  `capture_incident`. Output from this pass goes to `fabric.log` under a header naming its run
  start (UTC ISO 8601), and `incident.json` records `fabric_output: {at, stale: false}`. Output
  from an earlier pass, or with no stamp, is left out: no `fabric.log`, and `incident.json`
  records `fabric_output: {at, stale: true, omitted: true}`. A caller that passes no pass start
  keeps the output as given.
- **I68 — A dirty device with nothing queued gets the post-job gate from the idle relift.** The
  relift's other categories bail on a dirty device (I21), and the gate that owns one runs only
  with a job. So a device left dirty with an empty queue (most often a job's leftover that let go
  after the post-job gate skipped over it, spec 01 I16 and I67) waited for the next job or the
  600 s ceiling (I23). The idle relift now runs the post-job gate itself, with the forced fabric
  pass (the full check), on a device that is RECOVERING and dirty with `why` `job_killed` or
  `foreign_holder`, while no job is queued, running, re-adopted or owed its own post-job gate,
  no device op or reset scope runs, no external step holds the device, no chip is off the bus,
  and the holder scan sees no tenant and no reaped leftover. It runs once per hold episode (keyed
  on `since`) and rechecks those conditions every `DIRTY_IDLE_GATE_RECHECK_SEC` (10 s); a
  dropped chip, a different `why` or a held job keeps today's owner. The gate releases only on a
  pass; a failure takes its own ladder (a reset, then the full check after it, fabric
  included) and the hold stays with the bounded escalation of I23 if that does not heal it.
  Time to recover (class J): from the release of the last holder to the gate's start is at most
  one recheck period plus one sampler tick, against waiting up to the 600 s ceiling before.
- **I71 — Removed (I128).** No descriptor or traffic-only rerun; the eth link mark is never lowered (I28).

- **I72 — While the device is held, `/health` says what the hold is and what fires next,
  read-only.** While the FSM is RECOVERING or DOWN, `/health` carries `hold_class`,
  `hold_started_at`, `next_rung`, `next_rung_at`, `next_rung_source`, `next_rung_due` and
  `trays_present`; in any other state none of them is present. `hold_class` is the fault class from
  the live off-bus count: `A` (whole UBB trays off, the rest on the bus, by the spec 04 I37
  classifier), `B1` (1-3 chips off, not whole trays), `B2` (4 or more chips off, not whole trays),
  `C` (every expected chip off), `D` (every expected chip on the bus: a fabric, eth, ARC or
  dirty-job hold), `AC-needed` (in-band power cycles did not heal it) or `hardware_fault` (an open hardware-fault
  record names this fault, spec 04 I122: it then also carries `hardware_fault` with `signature`, `cycles`, `first_at`
  and `since`, and no next rung); it is `null` with no
  baseline chip count. `hold_started_at` is the hold episode's start. The next rung and its time
  come from spec 04 I75; for every class and latch, until the 10-min hold bound's ladder has run,
  that includes the bound's mark (spec 04 I76, source `hold bound (<ceiling>s)`), with the host rung
  it requests after a failed check, and the cooldown's end when that rung must wait for it. `next_rung_due` is true when that time has passed and the rung has not run
  yet. `trays_present` groups the chips on the bus by UBB bus group (spec 04 I16, never by index),
  with the chips that answer their ARC heartbeat and the time of the one read they come from; a chip
  the hold counts off the bus (missing from the read, or reading all-ones though its KMD node is
  still there, or whose link reads down) is in no tray's `chips_present`; it is `null` where tt-smi's tray tables are missing.
  `hold_class` reads the same presence the ladder's class A read does (spec 04 I37): with no tray
  map, a dead tray whose nodes are still enumerated is a whole tray off (`A`), as the ladder sees it.
  It is labelled `verified: false` with the text `not verified: sysfs presence and ARC heartbeat
  only; no health check has passed`. The report uses only the sysfs enumeration and heartbeat reads
  `/health` already makes: it never touches a chip, never calls a chip healthy, never admits a job,
  and never moves or claims a rung clock. Time to recover: unchanged for every class (it only
  reports).
- **I75 — A startup hold behind a re-adopted job is lifted by the startup gate, not reset by the
  ceiling escalation.** A broker restart that re-adopts a running job (an auto-update deploy) opens
  the `startup_unverified` hold, and the startup gate waits for the job's scope to end. A job that
  outlives the 600 s ceiling (I23) left the window re-armed on the job; when the job ended, the
  forced ladder and the idle relift's generic branch raced the startup gate for the device and could
  reset a mesh no check had found at fault, with the gate then running on top. While the startup
  gate task is still to run, the hold's `why` is `startup_unverified`, no broker job is RUNNING and
  no chip is isolated off the bus, both stand down: the forced run gives its window back (as on a
  tenant) and logs once per episode (`stuck_hold_deferred`, blocker `startup_verify`); the relift
  returns. The stand-down is re-read after every await of the forced run's prelude, under the
  device-op lock, and again at the ladder's last tenant check before any rung (as blocker
  `startup_verify`, after `job_running`): a re-adopted job that ends while the forced run or the
  relift is already on its way gets no reset before the startup gate. Only the ceiling window, the off-bus one-shot and spec 04 I83's
  at-start link-short ladder stand down, the kinds whose window is given back; every other forced kind (power-cycle cooldown retry, the off-bus
  hand-off bounds, the spec 04 I76 host rung) runs as before. While the re-adopted job runs, no
  hold episode is open (below), so neither has a hold to act on; a hold opened over it by a fault
  meets it as before: the ladder defers on blocker `job_running`. A chip that drops while the gate is
  pending keeps the off-bus one-shot (I23) and its ladder; it does not wait for the gate. The startup gate runs the
  full check, fabric included (goal: a health check after every reset or start), and releases only
  on a pass. A gate that leaves the hold standing meets the spec 04 I76 bound, whose clock starts
  at the re-adopted jobs' end (below).
  Bounded: `STARTUP_VERIFY_DEFER_MAX_SEC` (hugepage wait + fabric timeout + 120 s, 420 s) after the
  re-adopted jobs end, the escalations act as before. That clock starts when the gate stops
  waiting on their scopes or, while a scope outlives its job (a killed job's scope still exiting),
  at the job's `finished_at`: a scope that lingers never holds the ladder off past it. The finished-job
  cleanup keeps such a job while its scope lingers, and a scope whose job the broker no longer knows
  counts from the gate's start, so the clock is never lost. A dirty or
  faulted job end keeps the gate's own reset + full check. Time to recover (class S, restart over a
  re-adopted job longer than the ceiling): from the job's end, one scope poll plus the startup gate
  (about 1-2 min), against a galaxy reset, its settle and verify, then the gate (about 4-6 min)
  before. A gate that fails
  hands the hold to the spec 04 I76 bound's ladder, then the power cycle if the full check after it
  fails, each once. Other classes, off-bus ones (A, B1, B2, C) on a startup hold included: unchanged.

  **No hold episode opens while every re-adopted job still runs and nothing names a fault.** The
  device is the re-adopted job's, as it was before the restart; a hold whose clock started at the
  restart reached the spec 04 I76 10-min mark while the job ran and met the ladder's `job_running`
  deferral with no bound (a 742 s hold over one job was seen). So the gate verdict records no hold
  episode (no `device_held`, no episode `since`, no hold bound armed) while the hold's `why` is
  `startup_unverified`, the startup gate has not yet begun, every re-adopted job is RUNNING and
  none of these holds: a dirty mark, a reported runtime fault, an owed kill reset, an isolated chip,
  a live liveness finding (a chip off the bus). Any one of them opens the hold at once, with its own
  clock. The FSM stays `RECOVERING`, tenants stay refused and the queue is not idle: nothing
  dispatches onto the device. A startup episode restored from before the restart (spec 04 I82) is
  dropped, since its clock is the restart's; a restored fault episode keeps its clock and opens the
  hold. The first deferral logs `startup_hold_behind_readopted_job` once, naming the jobs. The
  jobs' end opens a fresh episode, so the 10-min bound counts from there: the gate passes within
  about 1-2 min, or a failed gate gets the spec 04 I76 ladder at 600 s after the jobs' end, then one
  power cycle if the full check after it fails. The gate's hugepage wait and full check run as a device
  op that no sampler verdict reads, so the hold opens only at the gate's failing verdict; its episode
  then dates back to the jobs' end (when the gate stopped waiting on them), and the gate's own run
  counts inside the 10-min bound. A fault hold already open over a re-adopted job is
  unchanged: it pages `hold_bound_tenant_blocked` once and runs the ladder when the job ends. A job
  end that pins a spec 04 I82 carry (`startup_pinned`) does so for a deferred startup hold too, so
  the hold opened after it does not take a closed episode's clock. Time to recover (class S over a
  re-adopted job): before, the hold counted from the restart and the ladder deferred on
  `job_running` without bound while the job ran; after, no hold while the job runs, the gate passes
  1-2 min after its end, and a failed gate gets the ladder 600 s after its end, however long the gate
  ran (counted from the gate's failing verdict instead, the ladder came up to the gate's run time
  later, about 17 min after the end). Regression, bounded: a job that outlived the 10-min mark and whose gate then fails
  gets its ladder up to about 8 min later than before (600 s after its end, against the next tick after
  the gate's failing verdict, within its own bound `STARTUP_VERIFY_DEFER_MAX_SEC`, 420 s, of the end); a
  job whose gate passes is unchanged.

  **A re-adopted job's run is service only up to its stated end**: its `started_at` + its
  `timeout_sec` (at most `MAX_TIMEOUT_SEC`, or `YIELD_MAX_TIMEOUT_SEC` for a yield-at-once job, spec 01
  I2) + the stop's grace (`READOPTED_SERVICE_GRACE_SEC`,
  180 s), which covers the broker's whole stop of a job past its timeout: two scope polls
  (`_SCOPE_POLL_SEC`, 5 s), SIGINT and its grace (`GRACEFUL_KILL_GRACE_SEC`, 60 s), then the reap's
  blocking `systemctl stop` (systemd's default stop timeout, `SCOPE_STOP_TIMEOUT_SEC`, 90 s), or a
  preempted job's `PREEMPT_GRACE_SEC` window and its SIGKILL, plus 20 s for the finalize. A job with
  no known start (a placeholder rebuilt without its log) counts from the restart. A job still running
  past its stated end (a placeholder, or a preemptable job past its soft limit with nothing queued,
  which the broker does not stop) outlived the broker's own SIGKILL and is no longer service: the
  deferral ends and the hold opens, dated back to the restart as any startup hold, so the spec 04 I76
  bound pages `hold_bound_tenant_blocked` once with the job named (`job_id`, `service_end`; `/health`
  `hold_bound.blocked_by` names it too), the stuck-hold watchdog counts from the restart, and
  no reset runs under the live job. When it leaves, the startup gate runs its full check first; a
  failed gate gets the ladder on the next tick (the bound is past), then the power cycle if the full
  check after it fails, each once. Once the re-adopted jobs end, `/health` `hold_bound` shows
  `next_step` `startup_check` and a deadline of at least their end + `STARTUP_VERIFY_DEFER_MAX_SEC`.
  Time to recover: class S, a re-adopted job's scope outliving the job: the ladder by the job's end
  + 420 s (or the episode start + 600 s if later), then the power cycle if its full check fails.
  Class S, a re-adopted job running past its stated end: the tenant-blocked page at the stated end + one sampler tick, then the startup gate and the ladder
  within 420 s of the job leaving, then one power-cycle request, bounded only by the tenant as spec
  04 I76 states. Alerts: no stuck-hold event or alert while a re-adopted job serves (no hold is
  open); one deadline after the jobs' end if the hold stands.
- **I76 — A startup hold behind a live re-adopted job is reported as startup verify, not as a fault.**
  After a restart that re-adopts a running job, the `startup_unverified` hold (I4) waits for that job
  and then the startup gate. A client that read the hold as a device in recovery stopped its healthy
  re-adopted job to let the broker verify; the kill then owed the mesh a reset plus the full check
  (I69), so the restart cost a job and made recovery longer. While the startup gate still owns the
  hold (I75: its task is still to run, within `STARTUP_VERIFY_DEFER_MAX_SEC` of the re-adopted jobs'
  end) and nothing says fault, `/health` carries a `startup_verify` object (`phase`:
  `readopted_job_running` or `verifying`, `readopted_job_ids`, `fault: false`, `since`,
  `check_started_at`, `deadline`, `bound_sec`). `since` is the hold episode's start or, while that is
  still unset, the startup gate's start; it is never null while the object shows. `check_started_at`
  is when the gate stopped waiting on re-adopted jobs and began its hugepage wait and full check;
  `deadline` is `check_started_at` plus `bound_sec` (`STARTUP_VERIFY_DEFER_MAX_SEC`: the hugepage
  wait, the fabric check bound and margin, the I75 bound); both are null while a re-adopted job
  still runs. A client with a queued job reads them rather than guess how long the check may take;
  past `deadline` the object is null (I75) and the hold reads as any other hold;
  `tt_device_queue_status` carries the same field and a hold row that says it is no fault; a
  re-adopted job's `tt_device_job_status` carries `readopted: true` and the same object, and a queued
  job's carries `hold_reason` (`held: startup check; dispatches when it passes`) and the same object
  while it shows. The
  persisted `fsm.json` carries `readopted_jobs`, a list of job id strings that matches
  `startup_verify.readopted_job_ids` within one re-adopted scope poll (`_SCOPE_POLL_SEC`: a kill or
  a fault sign while the job runs reaches the file on the next poll; `[]` while the object is null),
  for a client that reads the file rather than `/health`: synced when the startup gate takes the hold, on each re-adopted scope
  poll and when a re-adopted job ends; the FSM itself empties it on a release (HEALTHY) or DOWN and
  never keeps it outside `boot`/`recovering`; a reboot drops it; a file written before the field
  loads with `[]`. Next to it, `startup_check_in_progress` (a plain boolean),
  `startup_check_started_at` and `startup_check_deadline` (the object's `since` and `deadline`, or
  null) tell a client that reads the file that the startup check owns the hold: true from the gate's
  start until the check passes (the release), ends held or errored, or the hold becomes a fault hold
  (any `on_fault` with another `why`, or DOWN); `false`/null otherwise, and on every broker start until
  the gate syncs it. `state`, `why` and `device_resetting` where present keep their values (`recovering`
  with `startup_unverified`, or `boot`), so a client that falls back on them reads the same hold.
  Nothing in the broker reads any of these back. The field
  is null as soon as anything says fault: a dirty mark, a runtime fault report, an owed kill reset, a
  requested kill of a re-adopted job, an isolated chip, a live liveness finding (a chip off the bus),
  or the hold's `why` turning into another class. `status` keeps its two values (`degraded` while
  held): clients, the CLI's own reachability probe among them, read any other value as a broker that
  is down. Reporting only: `fsm_state`/`fsm_why` keep their contract, `held`/`held_since`/
  `held_age_sec` keep counting (from the FSM's record; while I75 opens no hold episode behind a
  live re-adopted job, `since` is the startup gate's start), tenants stay refused, the startup gate still runs the full check,
  fabric included, after the hugepage wait and alone releases the queue, a kill still owes the reset
  plus the full check, and no hold bound, ladder or power-cycle escalation reads either field (nor
  `since`, `check_started_at`, `deadline` or `hold_reason`: their times are kept apart from the
  gate's own monotonic clock). Time to
  recover: no class gets slower and no wait is added; the timing fields change no class's path or
  time. Class S (restart over a live re-adopted job),
  for a client that reads the field instead of killing its job: the startup gate after the job's own
  end (about 1-2 min), against a lost job plus one reset, its settle and the full check (about 4-6
  min) before. A fault that appears during the window (off-bus, ARC/heartbeat, runtime fault,
  fabric) keeps its own class's path: the field drops the moment the fault is visible.
- **I79 The sampler watches the kernel's PCIe error record between samples and samples sooner
  when it moves.** Every `LINK_WATCH_SEC` (1 s) between samples the sampler reads
  `link_signals()`: the KMD chip node list and the uncorrectable AER counters (`aer_dev_nonfatal`,
  `aer_dev_fatal`, `aer_rootport_total_err_nonfatal`/`_fatal`, plus the `NonFatalErr` row of
  `aer_dev_correctable`, an Advisory Non-Fatal error: an uncorrectable error the device downgraded,
  such as a completion timeout, I86) of every chip's endpoint and every port above it up to the
  root port. These are kernel memory: no read reaches a chip, switch or config space. The other
  correctable rows are left out (routine on a healthy link). Each class is also counted apart
  (Advisory Non-Fatal, uncorrectable non-fatal, uncorrectable fatal), and an AER signal's reason
  names the class that rose (`correctable Advisory Non-Fatal AER errors on <bdf>`,
  `uncorrectable non-fatal ...`, `uncorrectable fatal ...`), never "uncorrectable" for an Advisory
  Non-Fatal record. A rise in any
  counter, or a chip node that left sysfs, arms a fast cadence: the next sample comes
  `FAST_SAMPLE_SEC` (2 s) after the last one began (at once if that is already past), and samples
  stay `FAST_SAMPLE_SEC` apart until `FAST_WINDOW_SEC` (30 s) after the last signal. Only the
  arming edge cuts a wait short: later signals in the window never do, so no two samples are ever
  closer than `FAST_SAMPLE_SEC`, with one exception: an arming edge that is an uncorrectable AER rise
  on a chip's own path (outside `POST_STEP_AER_QUIET_SEC` of a step, I86) samples at once, since an
  all-ones read of that chip proves itself on that sample and waiting out the floor only delays its
  containment. A storm (signals less than `FAST_WINDOW_SEC` apart) keeps the
  fast cadence at most `FAST_MAX_SEC` (60 s) from its first signal, so at most about 30 fast
  samples; after that the regular cadence runs (one warning) until the link has been quiet for
  `FAST_WINDOW_SEC`, and the next signal arms a new window. The first arm in a window journals
  `offbus_watch_armed` through the journal's own writer thread (I92), so the sampling loop never
  waits on its fsync. While a reset or recovery step owns the chips (I66: `reset_in_flight`, a
  reset scope still running, or `chip_state.recovering()`), a signal only moves the baseline and
  arms nothing: a reset journals no `offbus_watch_armed`. The signal decides nothing: the existing
  two-sample proof (I19, I31 and the all-gone/blackout checks) still confirms, into the same
  classification and dirty mark, and a bad reading that began under the fast cadence must also have
  lasted a confirm bound: `FAST_CONFIRM_SEC` (4 s, at least three samples) for the whole-mesh
  verdicts (blackout, all-gone, short count) and for any reading that began within
  `POST_STEP_AER_QUIET_SEC` (5 s) of a reset or recovery step (its own re-init may still be
  settling); `CONTAIN_CONFIRM_SEC` (1.5 s) for a lone chip's all-ones reading, so it stands on the
  second fast sample: still two reads at least `FAST_SAMPLE_SEC` apart, never one. A transient AER
  with live heartbeats, or a lone chip that answers again on the next sample, never strikes a
  reset. The bound follows the reading, not the window: it
  still applies on the samples after the window ends (by its natural end or the storm cap), since
  the first of them comes only `FAST_SAMPLE_SEC` after the last fast one. A reading that began after
  the window is proved by the regular cadence as before. A chip node the sampler removed itself
  (isolating a dead chip) moves the baseline and arms nothing. A chip's own first all-ones read
  arms the window too (`chip(s) N read all-ones`), so a lone chip that drops with only correctable
  AER on its path, which arms nothing above, is proved at the second fast sample and contained (I84)
  instead of a whole `SAMPLE_INTERVAL_SEC` later. It arms only for a chip with no strike yet that
  this sample did not confirm, after this sample's verdicts (so it changes only the next sample's
  timing), never on a blackout (every chip all-ones: the all-gone/blackout checks keep their
  cadence), and never while a recovery step owns the chips (`chip_state.recovering()`). A window
  already running is left alone while at least `FAST_CONFIRM_SEC` of it remains; one that would end
  sooner is extended like any signal (inside the storm's `FAST_MAX_SEC` cap), so a first read at a
  window's tail is still proved by the next fast sample, not one
  `SAMPLE_INTERVAL_SEC` after the window lapsed. A chip that answers again
  before the bound clears its strike and is not confirmed. An armed watch therefore lowers the effective debounce
  from about `SAMPLE_INTERVAL_SEC` (10 s, two regular samples) to `FAST_CONFIRM_SEC` (4 s) for a
  whole-mesh verdict and to the second fast sample (`FAST_SAMPLE_SEC`, 2 s) for a lone chip; it
  never goes lower, except under I86, where an all-ones read with an AER rise on the chip's own path
  confirms on that first sample. A chip all-ones on two consecutive samples is marked lost (I66) on the second,
  whatever the cadence; only isolation, the blackout event and the dirty mark wait for
  `FAST_CONFIRM_SEC`. While that proof is pending the next sample reads each such chip's heartbeat
  once for real (`chip_state.reprobe_due`, gated by `PROBE_MIN_SEC`), so the fast cadence adds no
  full poll read of a dead chip and the proof never rests on a value nobody read. The idle hold ledger, the idle relift and the holder scan
  keep `SAMPLE_INTERVAL_SEC`; the watch adds no lift path and no lift attempt, and every hold still
  lifts only on a full health check, fabric included, that has just passed (04 I32);
  the hold-deadline escalation (04 I27: ladder, then power cycle) and the whole-tray power cycle behind the boot
  cooldown are unchanged. TTR effect: detection of class A (whole-tray or whole-mesh drop) and
  class B1 (partial off-bus) moves from 10-20 s after the first off-bus reading to about 4-5 s when
  the kernel counted the fault (AER rise or node removal); about 10 s saved on average, up to 15 s.
  A lone chip's drop with no kernel signal is proved at the second fast sample, about
  `FAST_SAMPLE_SEC` after its first all-ones read, instead of a whole `SAMPLE_INTERVAL_SEC`. A blackout with no kernel signal, or a
  storm past `FAST_MAX_SEC`, keeps the regular cadence and its 10-20 s. No class gets slower.

- **I78 — A fabric hold on a missing or broken link lifts only on a passing full fabric check.** No
  path lifts or clears an open hold, whatever its class or latch, or gives the device back to the
  queue, unless the full health check, fabric included, has just passed (one episode excepted: a preempted job's own cut, once
  its quick after-cut check has passed, spec 01 I76; only while the open record is that job's own `job_killed` episode). One test enforces it for
  every caller, in the release funnel (`_clear_device_dirty(verified=True)`) and in the ladder's
  outcome fold: the gate, the idle relift and its self-heal, foreign-holder (I43) and off-bus (I52)
  lifts, the operator reset's verify (spec 04 I13), the verification job, the I40 bound and the
  10-min bound (spec 04 I76). "Just passed" means the newest healthy fabric verdict is at most
  `HOLD_LIFT_PASS_FRESH_SEC` (300 s) old and newer than the hold's latest fault. A pass that fails
  fails the lift. Every release and refusal
  event carries `fabric`, that verdict: `result` and `age_s`. A refused lift journals
  `hold_lift_refused` (`why`, `hold`, `reason`, `since`) and changes nothing: the hold, its episode
  and its clock stay as they were, so the bounded recovery goes on: the ladder at the 10-min bound
  and, when the full check after it still has no pass, the power cycle (spec 04 I76, after the I65
  cooldown). The idle lifts run the full check themselves (`_full_check_gate`: it waits for the 1G
  hugepage pool, then runs enum+ARC and the fabric pass). Exempt: a HEALTHY device (the light
  between-jobs check is unchanged), the one episode a preempted job's own cut opened when its quick after-cut check
  passed (spec 01 I76: it read every chip, ARC, both heartbeats and the cores, and the record is still that job's own `job_killed` episode; any other hold keeps the full pass), a host where no fabric pass can run (one chip, no fabric check
  configured, a per-user daemon: its own verify is all it can prove) and the config-off clears
  (health checks off, no device nodes). An operator reset whose release the funnel refuses reports
  the reset unverified, never OK. Time to recover: a foreign-holder or eth_frozen hold whose
  cause has gone pays the full check (~45-100 s) before it lifts; a 77-only hold past the I40 bound
  climbs the ladder instead of a release on the startup checks; a missing-link or topology hold
  never lifts on a check that skipped the fabric, so it reaches the power cycle at the 10-min bound
  instead of a lift that fails the next job. No added time between jobs on a healthy mesh. Per
  class (the full check is ~45-100 s; the idle relift paces at `SELFHEAL_RELIFT_INTERVAL_SEC`,
  120 s; any check that ends with no pass hands the hold to the 10-min ladder, then the power cycle,
  spec 04 I76):

  | Class | Before I78 | With I78 |
  |---|---|---|
  | eth_frozen hold, cause gone | lift on enum+ARC+eth read on the next relift (≤120 s + ~2 s) | next relift + one full check (≤120 s + ~45-100 s) |
  | off-bus floor, chip back, privsep host | next relift + one full check (≤120 s + ~45-100 s) | unchanged |
  | off-bus floor, chip back, non-privsep host with a fabric check configured | lift on enum+ARC re-read (≤120 s + ~2 s) | next relift + one full check (≤120 s + ~45-100 s); a pass that cannot run there holds to the 10-min ladder |
  | off-bus floor, chip back, no fabric check (one chip, none configured) | ≤120 s + ~2 s | unchanged: nothing more can be proven there |
  | dirty hold, jobs queued, pre-job gate, no fresh pass | lift on the light pre-job verify, no fabric pass (~2-60 s) | one full check in the gate (~45-100 s), after hugepages (I12 exception), none inside the backoff of the hold's failed mesh reset; without it, a refused lift up to the 10-min bound |
  | dirty hold, post-job gate | one full check (~45-100 s) | unchanged |
  | release whose last pass is older than 300 s or older than the fault | lifted on that pass (+0 s) | one more full check (+~45-100 s) |
  | release whose fresh pass is ≤300 s old and newer than the fault | +0 s | +0 s |
  | foreign holder gone, hugepages still filling (after a boot) | lift on the pre-job verify (~2 s) | waits for the 1G pool (re-read on each relift, 120 s apart), then one full check; bounded by the 10-min ladder and its 300 s check window (spec 04 I76) |
  | foreign holder gone, hugepages ready | ~2 s | one full check (~45-100 s) |
- **I80 — A hold stays held through its own recovery.** A broker op that runs while a hold episode
  is open (a forced ladder rung such as a glx_reset, any reset, the check after it) keeps `/health`
  `held: true` and `status: degraded`, with the hold's own `held_since` and `held_reason` (its
  opening reason, plus I85's escalation line), until
  the full gate, fabric included, passes and closes the episode. Neither the op starting nor the op
  ending lifts it, and `held_since` stays one clock for the whole episode: a hold opened inside the
  op keeps the start `/health` reported during it after the op ends. A closed episode's clock never
  carries into the next: the release that closes the episode clears the latch, so the next hold,
  even one opened inside an op with no status read in between, reports its own start. A hold that
  spec 04 I82 counts as the same episode (a re-hold within `_HOLD_CARRY_SEC` of the release, or
  around the first job after it) is not a next hold: it reports the carried episode start, during
  the op and after it, inside an op or outside one, whether or not a status read landed during the
  op, so a lift/fail cycle never restarts the 10-min clock. A fresh latch takes the logged
  episode's start, not the read's time, and a latch a read took before the hold's gate verdict
  yields to an earlier episode start once that verdict logs it (so the queue's HOLD row, which
  reads the same latch, shows that start too). This is reporting only
  (`server._health_hold_state`, read by `/health` alone):
  the jobs list still shows one row for the device, the op's, and the gate, the release and the
  hold watchdog keep `_device_hold_state`, so it changes no recovery step and no time to recover.
  A routine op on a device no hold was open for (a between-jobs check, a post-job reset) does not
  read as held; `device_degraded` names it.
- **I81 — A missing validator is its own no-verdict class: no reset, no eth-training wait, shown
  on `/health`, build requested.** When the fabric check runs the pinned validator (no
  `TT_DEVICE_MCP_FABRIC_CHECK_CMD`, or one naming the shipped `tt-device-fabric-check.sh`) and its
  binary or runtime root is not on disk
  (`fabric.validator_not_built`, stat calls only), the 77 it gives measured nothing. It is the
  77-only hold of I34, never the generic present-mesh hold, and it owes no reset and counts as no
  link fault (spec 04 I29: no host rung). A post-reset check that hits it takes no eth-training
  wait and no retry: the verdict is UNKNOWN at once (`healthy=None`), never a pass and never a
  failed reset, and the log says `fabric validator not built`, not `no trained link`. `/health`
  carries `fabric_validator: {built, missing}`. The I39 watch asks systemd for the build once per
  hold episode (`systemctl start --no-block tt-device-fabric-validator.service`, bounded at 30 s,
  skipped without systemd or root); the request lifts nothing. Once the build lands, the owed
  full check (fabric included) runs, and only a pass lifts the hold. An operator's own fabric
  command is not judged by these paths and keeps the eth-training wait. Spec 04 I76 is unchanged:
  a validator still missing at the 10-min mark gets the full ladder, then the power cycle. Time
  to recover: a post-reset check on a box with no validator no longer spends 60 s waiting for eth
  training; every other class is unchanged.
- **I82 — A fabric check killed by the broker's dead-chip isolation is no verdict: fabric unknown,
  a full pass owed.** When a chip leaves the bus, `_kill_device_holders` SIGKILLs the in-flight
  fabric pass with every other holder and marks it (`HealthMonitor.note_fabric_check_killed`). That
  run's exit (-9) is the broker's, not the links': on the built-in and the operator-wrapper path
  alike, whatever its output,
  `verify_fabric_health` returns `None` with a detail naming the kill,
  journals `fabric_check_no_verdict` (`cause: killed_by_dead_chip_isolation`) and writes the
  jobs-list row with status `killed`. It is never a
  failed verdict and never a link-fault class (no I47 missing-cable fault,
  `fabric_verdict()` never `fail`), and not a 77 either (`last_fabric_skipped` stays
  false, so no I46 route-fault streak and no `fabric_check_unavailable` page). `last_fabric_ok`
  becomes unknown and the earlier pass stops vouching for anything: the post-reset fabric debt
  (spec 04 I32) is owed and the I78 pass time cleared, so no release and no hold lift happens until
  a later full check, fabric included, passes. The mark is read once; a -9 from anything else is
  judged as before (I63 covers a shutdown). The hold the dead chip opened keeps its own class and
  clock, so spec 04 I76 still runs the full ladder at 10 min and then the power cycle. The gate
  keeps that record true too: while a chip is isolated off the bus, or this pass's fabric detail
  names the isolation's kill, an enum+ARC healthy read is no verdict. The `gate` event logs
  `healthy: false` with `enum_arc_healthy` and the `unverified` reason, and the router's
  fabric-unverified stage neither journals `device_dirty_cleared` nor swaps the dirty hold for a
  clean fabric-unverified one: a clean record is marked dirty (`why: heartbeat`), a dirty one is
  left as it is. A plain 77 with no isolation keeps its clean fabric-unverified hold. Time to
  recover: off-bus classes (whole-tray drop, partial off-bus) are unchanged, as their recovery is
  driven by the off-bus evidence and the I76 bound, not by this verdict; the fabric/health-check
  failure class no longer opens on a run the broker killed; every other class is unchanged. Such a
  hold with no chip still isolated gets its forced ladder at the present-mesh grace (spec 04 I111).
- **I83 — A chip that failed POST_RESET and reads all-ones after a mesh reset is detached before
  any of its readers is killed, and never killed without a detach.** Driver facts (tt-kmd 2.11.0)
  this rests on: `tt-smi -glx_reset` issues USER_RESET on every chip before the BMC re-power; it
  zaps every userspace mapping and sets the chip's `needs_hw_init`. While that is set, telemetry
  reads (the heartbeat included) fail with ENODATA without touching the chip, and an fd close sends
  it nothing. tt-smi then waits for every chip (the I81 driver wait) and issues POST_RESET on each;
  POST_RESET clears `needs_hw_init` whether it succeeds or not, and on failure tt-smi prints
  `POST_RESET failed for device /dev/tenstorrent/N.` and exits 1. So no reader can reach a chip
  between USER_RESET and its POST_RESET, and an all-ones read is possible only after it: a watch
  during the driver wait reads ENODATA on every chip and never sees all-ones. A chip that never
  enumerates fails the driver wait and gets no POST_RESET at all; the kernel has removed its
  endpoint (detached), so it needs no cut. The window where a reader can stall the host is a chip
  that came back far enough to enumerate, failed POST_RESET (`needs_hw_init` now clear) and is off
  the bus: reads are real bus reads again and an fd close sends a power-state message.
  The trigger: the reset's output watch records every chip in that tt-smi line (cleared at each
  reset's start). Once tt-smi has exited, and only if no reset scope is still cycling the chips,
  `reset_with_quiesce` runs the cut before its closing rescan; every mesh reset logs one line saying
  which chips failed POST_RESET, or none. A reset whose tt-smi gave up at its driver wait (a chip
  never showed up, so no POST_RESET and no board re-init ran) logs that line as a FAILED reset
  instead (spec 04 I97). Order: (1) one heartbeat read of each failed chip and no
  other (`reset_post_reset_failed` with the values): the failed POST_RESET is the first, independent
  strike, and this read is the second, the first read possible since USER_RESET; a chip that answers
  is not cut. A second read would only add a read of an off-bus chip and delay the cut, while
  readers keep reading it. (2) The broker scans the device holders that are neither its own
  processes, their children, nor the reset's scope; with none and a complete scan it does nothing
  (no detach, no kill); an incomplete scan counts as a reader. (3) Each confirmed chip is removed
  from the kernel with a PCI remove (`isolate_chip`), the one driver path that marks the device
  detached. All removes together get at most 15 s; one that fails or does not return in time
  (its thread may stay blocked in the kernel) leaves every reader alone
  (`reset_inflight_cut_refused`, `host_at_risk`, `remove_blocked`), and a blocked remove also skips
  the closing rescan, which would queue behind it. (4) Only when every confirmed chip was removed
  are the pollers stopped (and owed, I66) and the readers that are the broker's own (a job or exec
  scope; spec 05 I15) sent SIGTERM, then SIGKILL `PRE_RESET_TERM_GRACE_SEC` (10 s) later (`reset_inflight_readers_cut`), awaited
  at most 30 s; any other reader is logged and left alone, and is reported among the survivors. The reset's closing rescan
  (spec 04 I81) reaches only the Tenstorrent root ports (spec 04 I95) with a 30 s bound through the same one in-flight PCI writer (spec 04 I76): while a remove is still blocked, they are refused at once
  and PCI-wedged latches.
  A removed chip is in `isolated_chips`, so the closing rescan re-adds it if it answers now; one
  still dead stays out for the hold. The cut never lifts a hold or releases the device: no hold
  lifts without a full health check, fabric included, that has just passed (fewer links than
  cabled fails it), and every hold still runs the full ladder at 10 min, then the power cycle
  (spec 04 I76). Known gap: tt-smi's own fd close of the failed chip, as it exits, is outside the
  broker. Time to recover: no change for a healthy reset (no read at all during the reset; one log
  line) or for any class whose reset reports no POST_RESET failure (ARC not ready, fabric/health
  check, dispatch, hold deadline, dirty boot, and a whole-tray or partial off-bus set that never
  enumerates). A reset with a failed POST_RESET adds one read per failed chip, at most 15 s of
  removes and, with a reader, the kill (SIGTERM, SIGKILL 10 s later, awaited at most 30 s) before
  the closing rescan: one read plus 15 s plus 30 s, about 45 s at worst, on a reset that has already
  failed, while the ladder, the I76 bound and the power cycle keep their timing. A remove left
  blocked in the kernel holds the PCI rescan/remove lock; it latches PCI-wedged (spec 04 I76):
  later PCI writes are refused at once and the power cycle is asked at once (cooldown permitting),
  so it adds one timeout before the power-cycle request. A blocked thread cannot be killed and stays
  until the cycle; the latch is lost on a broker restart (one more timeout and thread at most). A cancel
  during the cut still restores the pollers, or owes them to the next healthy close when the reset
  failed (I66).
  The cut runs once tt-smi has exited, so it removes no chip tt-smi still waits for.
- **I84 — The out-of-reset dead-chip valve detaches a chip before it kills anyone; a failed
  detach kills nobody.** The driver's fd-close path sends the chip a power-state message unless
  the device is marked detached, and only the PCI remove marks it; a stopped poller closes its fd
  the same way. So `TelemetrySampler.isolate_dead_chips` first PCI-removes every newly confirmed
  chip, each write the one in-flight PCI writer's (spec 04 I76; a worker thread, so the event loop
  never waits on it) and all of them within one `DETACH_TIMEOUT_SEC` (15 s) bound; a remove still
  running at the bound gets spec 04 I76's grace, and one that returns in it with the chip's nodes
  gone is detached (`pci_write_late`); a remove still blocked at the grace's end, or refused behind
  an earlier blocked write, is not detached, journals
  `chip_detach_timeout`, latches PCI-wedged (the power cycle is asked at once, I65 cooldown
  permitting) and no further chip is tried behind it. Only when every chip is
  removed does it kill the device holders (`_kill_device_holders`, SIGKILL; the chip is gone, so
  no SIGTERM grace applies) and stop and owe the pollers. It kills nobody, logs the reason and
  journals `chip_dead_kill_refused` when: a remove failed or timed out
  (`detach_failed`) or none is wired (`detach_unavailable`); another chip that read all-ones on
  the same sample has not had its remove tried (`chip_not_detached`: on its first strike or inside
  the fast cadence's confirm gate — its own confirmation detaches it, then kills) or had one that
  failed (`detach_failed`: nothing retries a failed remove, so nobody is killed while it stays
  attached); or a reset began meanwhile (`reset_started`: the reset scope owns the chips and their
  holders). After a `detach_failed` or `detach_unavailable` refusal, once every all-ones chip on the
  sample has had its remove tried and no reset owns the chips, it stops and owes the pollers once,
  after the hold is marked, and journals `pollers_quiesced_detach_failed` (`host_at_risk`): each
  poller fd then closes once on the attached chip, a close no wait avoids (I66), and none reads or
  reopens it again before the hold's recovery. A remove that timed out may already have marked the
  chip detached (the remove marks it before it tears the chip down), and then the close skips it. The broker never signals its own pid, and the reset scope and its descendants
  are never signalled from here. The sampler's first-hung-sample poller stop (I66) follows the same
  rule: with a chip on the sample reading all-ones and its remove not yet tried it stops nothing
  and leaves the stop to this valve. Host risk, on every path: the pollers read an all-ones chip
  for at most one extra sample interval (10 s; 4 s under the fast cadence's confirm gate) until its
  remove is tried; after a failed, missing or timed-out remove they stop in that same valve run, or
  on the next sample when another all-ones chip's remove was still untried, never left reading the
  attached chip until the hold's first reset; a stalled chip that still answers stops them on its
  first sample as before. How a reset quiesces the pollers around a chip that is still attached is
  left to the separate reset-path change. Refused or not, the valve still marks the device dirty: it never
  lifts or clears a hold and never returns the device to the queue, so only a just-passed full
  check, fabric included (I78/I82), lifts it, and spec 04 I76 still runs the full ladder at
  10 min and then the power cycle. Whole-tray and all-chips-off drops keep their own path straight
  to the power cycle (I19's blackout rule is unchanged). Time to recover: partial off-bus with a
  working remove is unchanged (the kill and poller stop move after a remove that takes well under
  a second); a remove that hangs adds at most 15 s before the hold is marked, and its PCI-wedged
  latch asks for the power cycle at once (I65 cooldown permitting) instead of at the I76 mark; a failed remove leaves the
  holders to the hold's bounded recovery instead of a kill that can take the host down; whole-tray,
  all-chips-off and every non-off-bus class are unchanged. A refusal records which holders it kept
  (`chip_dead_holders_kept`: pids with their start times, the running job, the hold's start); at the
  spec 04 I76 bound those holders are no tenants, so the broker skips the ladder (whose reset would
  kill them) and asks for the power cycle at the 10-min mark, killing nobody; without the record a
  running job with no waiter held the device with no bound. The record routes the bound only: it
  never lifts a hold, and only a just-passed full check with fabric (fewer links than cabled is a
  fail) lifts the hold and clears it. Time to recover, refused kill: 10 min plus the power cycle.
  The poller stop that follows a failed remove runs after the hold is marked, so it moves no rung.

- **I85 — A held device says where its escalation stands.** While the device is held, `/health`
  `held_reason` is the reason the hold opened with plus one bracketed line, and `hold_escalation`
  carries the same as fields: `stage` (the last step of this episode's forced escalation: each rung
  line the forced pass logs, and the outcome it ended with; after a broker restart, "power cycle
  requested" or the hold bound's ladder age when those are on record; else "held, no forced
  escalation yet") with `stage_at`; `next_step` with `next_deadline` and `next_in_sec`; and
  `power_cycle_requested` with `power_cycle_requested_at`. The next step is the hold watchdog's own
  next rung, the one `/health` `next_rung` reads (`_hold_next_rung`: the spec 04 I76 10-min full
  ladder, then the power cycle, and the boot/post-cycle cooldown end it waits on), else the I76
  bound's deadline (`hold_bound_deadline`); while the forced ladder runs, or a tenant blocks the
  bound, it says so with no deadline. No second clock. The power-cycle request is read from disk,
  so it survives the cycle: this episode's off-bus attempt record, or a power-cycle row of the
  auto-recovery ledger written since the episode began. Reporting only: it opens, lifts, resets,
  power-cycles and releases nothing, moves no escalation clock, and leaves time to recover as it
  was; only a just-passed full check with fabric lifts the hold. The stage clears with the episode
  (a new episode or the release). The jobs-list hold row keeps the name it opened with.

- **I86 — A chip that leaves the bus with reads in flight stops the broker's own readers at once.**
  `link_signals()` also returns each chip's own path (endpoint first, up to the root port), so a
  counter rise is pinned to the chips below the port that counted it; a rise while a reset or
  recovery step owns the chips (I66) records nothing. When a chip reads all-ones on a sample within
  `FAST_WINDOW_SEC` of a rise on its own path, that one sample confirms it (journal
  `offbus_aer_confirmed`): the AER rise is the corroboration the second sample would give, and the
  second sample is up to `SAMPLE_INTERVAL_SEC` more of reads at an endpoint that no longer answers,
  which is what stalls a core. A sample with an all-ones read takes one `link_signals()` read of
  its own before its verdicts: the storm can stall the sample for seconds, and the watch reads the
  counters only between samples, so the rise that came during it would otherwise count only for the
  next one. A sample that began within `POST_STEP_AER_QUIET_SEC` of a step's end, or before it, takes
  no such read: a stall would carry the step's own errors past the quiet time. A rise on another chip's path, a rise older than `FAST_WINDOW_SEC`,
  or a rise with every chip answering confirms nothing; nor does a rise read within
  `POST_STEP_AER_QUIET_SEC` (5 s) of the last poll that saw a reset or recovery step own the chips,
  since the firmware-first path can post the step's own errors a poll or two later (it still arms
  the fast cadence; a real drop in that window is proved by I79's `FAST_CONFIRM_SEC`, not the
  shorter `CONTAIN_CONFIRM_SEC`). Without a
  rise I79's confirm bound and the two-sample proof are unchanged. The valve (I84), before the
  first PCI remove, SIGSTOPs the process groups of the broker's own device readers that are still
  running: the fabric check, the full check's `tt-smi` snapshot and the eth self-test (journal `device_readers_stopped`); each runs in its own session, is tracked
  while it runs and is registered broker-internal (spec 04 I59), and a reader that has already exited is not signalled. A stop issues no further
  read and closes no fd, so it is safe while the chip is still attached; the kill after a
  successful remove SIGKILLs each group, and after a refused kill each stays stopped until its own
  timeout ends it (fabric check: its probe timeout; snapshot: its 90 s bound; eth self-test:
  `ETH_CHECK_SELFTEST_BUDGET_SEC`). The pollers stop as in I84. A stopped or killed reader is no
  verdict: a fabric run is marked killed (I82), owes a full pass and drops the last pass's
  vouching; a snapshot fails its check with no verdict and owes a full pass; an eth self-test arms
  nothing, claims no frozen core and stays retryable. So the hold never lifts on any of them; only a just-passed full
  check with fabric on all cabled links lifts it (I78). A user job is not stopped here: its
  handling is I84's kill, unchanged. Recovery class is unchanged: a partial drop keeps the hold's
  ladder (full ladder at 10 min, then the power cycle, spec 04 I76); a whole-tray or all-chips-off
  drop keeps its path straight to the power cycle after the cooldown (I19, I65). Time to detach,
  first all-ones read with a rise on the chip's path: that sample (was one more sample, 10 s, or
  `CONTAIN_CONFIRM_SEC` under the fast cadence); the stop precedes the remove. A broker check's
  readers are also stopped on an AER burst alone, with every chip still answering (I92).
- **I87 — A slow chip never stalls the broker's event loop.** The status surfaces (`/health`, the
  REST and MCP queue status) read the chips' heartbeats in a worker thread, at most one such read at
  a time, and wait `STATUS_CHIP_READ_WAIT_SEC` (0.5 s) for it; past that they answer from the last
  completed read and add `chip_read_stale_sec`, its age. A read slower than 2 s is logged. Nothing is
  read while a reset step owns the chips (I66). The recent-jobs list builds under the same status
  read. Decision reads (admission, the held job's poll, the job runner, exec, the Slurm pre/post-step
  verdicts, the fabric-only check behind a verification lift) still read fresh, never from the
  status cache, but in a worker thread too: one decision read at a time, a caller waits for the one
  in flight before it starts its own, and none waits past `DECISION_CHIP_READ_TIMEOUT_SEC` (30 s).
  A read not back by then answers as no chip readable: the verdict is `heartbeat unreadable`, which
  refuses the tenant, never counts a hold as fabric-only and never lifts one. A watchdog logs
  `event loop stalled ... blocked in: <stack>` once the loop has not run for `LOOP_LAG_WARN_SEC`
  (2 s), and `event loop was blocked for Ns` when it resumes. Still read on the loop: the dirty-idle
  gate's arm check, startup, the status of an evicted job, the Slurm verdict's holder scan, and the
  `/health` payload's re-reads for an ENODATA or ARC-not-ready chip. When a hold opens, lifts,
  escalates or power-cycles is otherwise unchanged.
- **I88 — A running tenant job's own off-bus reading is not a hold.** While a tenant job is
  RUNNING, no broker op runs and no hold episode is open, a degraded reading that comes only from
  the live probe (`_device_liveness_reason`: a chip reading all-ones, a short chip count, an empty
  sysfs) is reported in `/health` `tenant_job_degraded` (`{job_id, reason, since}`; `since` is when
  this reading was first seen, cleared once it clears, the job ends or an episode opens; `null`
  otherwise). It sets neither `held` nor `held_since`, `status` stays `ok`, and the jobs list shows
  no HOLD row: a job that resets the whole mesh itself takes every chip off the bus for a few
  seconds, and that is the job's own work. `device_degraded` and the live chip fields still show
  the reading. Any in-memory verdict (the FSM off HEALTHY, a reported runtime fault) or an open
  episode reads as held exactly as before. Reporting only (`server._tenant_job_reading`): when a
  hold opens, lifts or escalates is unchanged. A chip still off when the job ends is held as
  before, the post-job gate opens the episode, and only a just-passed full check with fabric on all
  cabled links lifts it (I78); the 10-min ladder and then the power cycle stay its way out
  (spec 04 I76).

- **I91 — Per-chip PCIe errors and link status are recorded over each job and its post-job
  check.** At job start, at job end, just before the post-job (or post-step) check's probe pass
  (fabric included when it runs) and just after it, the broker takes a snapshot of every
  Tenstorrent function the kernel lists (`health/monitors/pcie_aer.py`): its endpoint's and its
  root port's `aer_dev_correctable`/`nonfatal`/`fatal` counts and both ends'
  `current_link_speed`/`current_link_width`, with the chip index, BDF, root port and tray. Three
  deltas follow (job start to end, job end to the check, and across the check). Each is one
  `pcie_aer_delta` health event (`phase` `job`, `job_end_to_check` or `check`) that lists only the
  chips with a non-zero AER delta, a changed link, or that left or joined the bus. The gate's event
  carries the three lists as `pcie`, and so does its `dirty_job` record when there is one. Sysfs
  reads only: no `setpci`, no config-space write, no device open. A chip's own link is not read
  while it is confirmed lost (I66), while a reset step owns the chips, when the sampler's last read
  of it was all-ones, or once its link read came back all-ones (speed `Unknown` or width 63) in the
  same job cycle. The kernel's AER counts and the root port are read in every case. Telemetry only:
  a snapshot that fails or raises is left out and nothing else changes; so is one that has not
  returned within `PCIE_SNAPSHOT_TIMEOUT_SEC` (5 s), which writes a `pcie_snapshot_timeout` event.
  The gate's verdict, its probes and their order, every hold, rung and release are the same with or
  without it, and the full check with fabric still decides every lift and release (I78).
- **I92 — An AER burst stops the broker's own check readers, from its own thread.** On a
  firmware-first host each counted AER record is a system-management interrupt, and a storm of them
  while something keeps reading the chips can trip the hardware watchdog within seconds. While any
  broker check reader runs (the fabric check, the full check's `tt-smi` snapshot, the eth
  self-test; I86), `telemetry.CheckAerWatch` reads `link_signals()` (I79's
  counters, sysfs only) every `LINK_WATCH_SEC` on a dedicated thread, never on the event loop, so
  an event loop stalled on journal I/O cannot delay it. An AER burst, a rise of `AER_STOP_COUNT`
  (4) counted errors on one function of any chip's path within `AER_STOP_WINDOW_SEC` (2 s), stops
  the readers' process groups within one `LINK_WATCH_SEC`. On a chip's root port, while a broker
  check reader runs, a rise of `AER_CHECK_ROOT_STOP_COUNT` (1) is enough, and the chips under that
  port are fenced (I97) right after the stop (spec 04 I112). The window keeps the reads up to
  `AER_STOP_WINDOW_SLACK_SEC` (half a poll) older than 2 s, because each poll also takes its own
  time: the read two polls back stays the baseline, so 4 split over two polls stops the readers,
  and the read three polls back (3 s or more) never does. The stop itself: SIGSTOP each group, mark each run no
  verdict, then SIGKILL each group (`server._stop_check_readers_on_aer`), but only once no burst
  chip is still attached: a killed reader's fd close makes the driver reach the chip, which may be
  off the bus. When the sampler's latest sample read a burst chip all-ones, the groups stay stopped
  and unkilled and the dead-chip valve removes that chip before it kills them (I94). With no such
  proof and a burst chip still attached (its KMD node listed and not removed by the broker), the
  groups stay stopped and the stop is left pending (`CheckAerWatch.pending_stop`). Each later poll
  settles it, and it acts only on the groups that stop stopped (its `stopped` list, matched by
  pid and reader) that still run: never on a reader started after it, such as the next post-job or
  post-reset check. A sample that reads a pending chip all-ones contains it (I94, the kill after the
  remove); a pending chip whose node vanished is contained as any vanished chip is (I96); once no
  pending chip is attached (the broker removed it), or a sample newer than the stop reads every
  attached pending chip answering, the stopped groups still running are SIGKILLed
  (`server._kill_stopped_check_readers`) and a `check_aer_stop_kill` record (`reason`, `chips`,
  `stopped`) is written. The pending stop is dropped, with a `check_aer_stop_cleared` record
  (`reason`, `chips`, `why`), once none of its stopped groups still runs (each ended on its own
  timeout) and when a reset or recovery step starts (I66: the step ends the readers itself). It
  is capped: `PENDING_STOP_CAP_SEC` (3 x `FAST_SAMPLE_SEC`, 6 s) after the stop, on the watch's
  clock. Within the first `FAST_MAX_SEC` (60 s) of a storm the burst keeps the fast cadence (I79),
  so the cap spans about three samples; past it samples come every `SAMPLE_INTERVAL_SEC` (10 s), the
  cap may see no sample newer than the stop, and the cap still fires at 6 s. At the cap it decides
  chip by chip: a still-attached pending chip that no sample newer than the stop read answering (no
  newer sample, a heartbeat that is not ready or unreadable, a chip left out of the samples, or only
  samples from before the stop) is contained (I96: the PCI remove of each before the kill of the
  stopped groups), so no stop waits on a reader's own timeout. A pending chip that some sample
  newer than the stop read answering is never removed, even when a sibling under the same port
  (a burst there lists every chip under it) is: one chip that is not ready never takes its
  answering siblings off the bus with it. When every attached pending chip answered in some newer
  sample, the stopped groups are killed as above, with no remove. The bound for this class (a check
  failed by an AER burst with no chip proven off the bus): the stop within `LINK_WATCH_SEC` of the
  burst's second read, the pending stop settled within `PENDING_STOP_CAP_SEC + LINK_WATCH_SEC` of
  the stop, the remove within `DETACH_TIMEOUT_SEC` (a remove that does not return is the PCI-wedged
  case: the power cycle, I96). The contained chips are then off the bus by the broker's own remove:
  1-3 of them is class B1 (15 min worst-case budget, via the power cycle), 4 or more short of whole
  trays is class B2 (12 min), whole trays class A, and only the unproven chips count. A chip that answered keeps the hold in its
  own class (D when every chip stays on the bus). Throughout, the
  hold stays on its bounded recovery below. No journal, log or fsync comes
  before either signal: the no-verdict mark's journal append goes through the journal's own writer
  thread (`health_event_detached`), and the `check_aer_stop` record is written after the signals
  and fsynced before the stop returns, bounded (I95); the log line follows.
  The run is a failed check: a fabric run is marked killed (I82; `FABRIC_DEBT` owed, the last
  pass's vouching dropped), a snapshot fails with no verdict, an eth self-test arms nothing. The
  hold stays and its bounded recovery follows unchanged (the full ladder at 10 min, then the power
  cycle, spec 04 I76; a failed `_full_check_gate` hands it on as any failed check does); only a
  just-passed full check with fabric on all cabled links lifts it (I78). A reset rung's own AER is
  excused: while a reset or recovery step owns the chips (I66) and for `POST_STEP_AER_QUIET_SEC`
  after, a read only moves the baseline. The watch notes a step on every tick, whether a reader
  runs or not (no read is needed for that): a reset almost never overlaps a check reader, and the
  post-reset check starts inside the quiet window, so its own trailing AER is excused too. With no
  reader running nothing is read. The count's basis
  (in `telemetry.py`): storms that went on to a chip drop or a host lockup posted 9-14 records on
  one function in their first flush, while outside a storm no function counted more than 2 in 2 s.
  Known gaps: in-kernel tt-kmd reads cannot be stopped, including the driver's close path after the
  SIGKILL (I84) for a chip that was not read all-ones when the burst came (the latest sample is up
  to one cadence old) or whose containment was refused (I94); about one passing check in 300 met a benign storm of the same shape and is stopped
  too (a later full pass decides); and that ending the reads ends the storm is a model, not yet
  shown on a device.

  Hold rule: the readers the watch stopped are held (`chip_state.hold_readers`); their own timeout
  kills wait for the watch's release after the remove, at most `READER_HOLD_SEC`, and never wait
  during a broker reset step. `READER_HOLD_SEC` covers the pending stop's cap, two watch ticks, the
  remove's bound and its late grace (spec 04 I76), so a reader is never killed while a late remove
  still runs on its attached chip. Tests:
  `tests/test_own_read_fence.py::test_a_held_reader_s_own_timeout_kills_it_only_once_the_watch_released_it`,
  `::test_a_held_reader_stays_held_through_a_late_remove_s_grace_and_is_released_when_it_returns`,
  `::test_a_held_reader_is_killed_at_its_hold_s_bound_when_no_release_comes`,
  `::test_a_broker_reset_step_never_waits_on_a_held_reader`.
- **I94 — An AER stop on an all-ones or off-bus burst chip contains it through the dead-chip valve
  before any reader is killed.** When the I92 watch stops the check readers, it picks the burst's
  chips (those on whose path the counts rose) that the sampler's latest ring sample read all-ones
  (`TelemetrySampler.aer_stop_offbus`; the ring only, no device or config-space read). A sample
  older than `FAST_WINDOW_SEC` (30 s) picks none, and so does all-ones on every chip, the blackout
  that keeps its direct power cycle (I19, I65). With a pick, the readers' groups get SIGSTOP and
  no SIGKILL, and the watch thread contains the chips itself, with no event loop
  (`TelemetrySampler.contain_on_thread`, I96): it stops every other user of the device, marks the
  chips lost (no poll reads them again), PCI-removes them through the one PCI writer, then runs
  I84's kill and hands the hold to the loop, and journals `chip_contained`. The
  containment and the sampler's own valve runs may overlap: each run adds its
  all-ones chips to `TelemetrySampler.valve_runs` and takes away only its own entry, so no run
  clears or replaces another's. A run decides its kill after its remove, on every chip that a run in
  flight or the latest sample read all-ones and that the valve has not removed: one another run is
  still removing refuses the kill as `chip_not_detached` (that run kills after its own remove), one
  whose remove failed refuses it as `detach_failed`. A
  SIGKILL before the remove would close the readers' fds and the driver's close path would message
  the off-bus chip; after it nothing does. A chip already isolated is contained once. Containment
  can be refused, and each refusal keeps every reader stopped or unkilled as the valve leaves it,
  keeps the hold, journals why and leaves the device to the bounded recovery: a reset in flight or
  its scope active since the stop (`check_aer_contain_refused`, `reset_in_flight`; the reset's own
  fence owns the chips); the PCI-wedged latch (I83, `chip_isolation_skipped`); a remove that failed
  or timed out (the PCI-wedged latch, which asks for the power cycle, I96), or holders that would
  not die (I84, `chip_dead_kill_refused`). A stopped event loop refuses nothing: the remove runs on
  the watch thread and the hold reaches the loop when it runs again, while admission, which runs on
  that loop, admits nobody. None of them, and no contained chip, lifts a hold or releases the device: the
  stopped run is no verdict (I82, `FABRIC_DEBT` owed), the hold runs the full ladder at 10 min and
  then the power cycle (spec 04 I76), and only a just-passed full check with fabric on all cabled
  links lifts it (I78). No reset is chosen here, and I92's burst threshold is unchanged.
- **I95 — The AER stop record is fsynced before the stop returns.** The `check_aer_stop` row
  (`reason`, `chips`, `stopped`, `offbus`, `contained`) goes to the journal's writer thread after
  both signals and the watch thread waits for its fsync (`health_event_flushed`), at most
  `AER_STOP_JOURNAL_WAIT_SEC` (15 s; a storm has stalled one fsync 12 s and another 48 s), so a host
  lost right after a stop still shows it. Records queued before it are written first. Only the watch
  thread waits: the signals are already sent and the event loop never waits on it. The wait reports
  the row on disk only once its fsync returned: past the bound the row stays queued, and a write or
  fsync that failed (the writer never raises) is not a flush; either way the watch logs that the
  stop record is not on disk, and nothing else changes (signals, `FABRIC_DEBT` owed, the hold).
- **I96 — An always-on watch contains a dead chip on its own thread before anything reads it
  again.** (Its slow-link trigger: I131.) A chip that drops off PCIe or stops answering must never become a host machine check
  through a later read of it. `telemetry.CheckAerWatch` runs on its own thread every
  `LINK_WATCH_SEC`, whatever runs (idle, a tenant's job, the broker's own check), never on the event
  loop, and reads kernel memory only (`link_signals()`: the AER counters on every chip's path and
  the KMD node list; no device open). A trigger is a KMD node that vanished outside any reset (a
  chip the broker removed or marked lost is not one), or an AER burst (I92's threshold) on the path
  of a chip the sampler's latest sample read all-ones (I94's ring rule). Two config-space confirms,
  the chip's vendor ID reading `0xFFFF` and its root port's DLLLA reading 0, sit behind
  `WATCH_CONFIG_CONFIRM` and `WATCH_DLLLA`, off until a device run shows them safe on a dying link.
  The dead chips are contained right there (`TelemetrySampler.contain_on_thread`), in this order:
  SIGSTOP the broker's check readers, the running job's process groups and every other holder of
  the device that is the broker's own (spec 05 I15: a foreign holder is never signalled, so it is left
  running across the remove, the accepted risk of not touching another owner's process, and I84's kill
  journals it as `foreign_holder_not_signalled`); mark the chips lost (no poll reads them again); PCI-remove each through the one PCI
  writer, all of them within `DETACH_TIMEOUT_SEC` (15 s; a vanished chip is already gone; a remove
  past it gets spec 04 I76's grace and counts as done if it returns in it with the chip's nodes gone); then
  I84's kill, only once every chip any run or the latest sample read all-ones is detached; the hold,
  the pollers and the incident go to the event loop. A remove that fails or times out latches
  PCI-wedged (I83), which asks for the power cycle (spec 04 I76), and kills nobody: the stopped
  holders stay stopped, so no fd closes and no driver close path reaches the chip while it is
  attached. A reset or recovery step that owns the chips (I66) refuses the containment
  (`check_aer_contain_refused`, `reset_in_flight`) and keeps the hold, and for
  `POST_STEP_AER_QUIET_SEC` after a step a read only moves the baselines. Every chip dead is the
  blackout of classes A and C (spec 04 I37): the watch journals `chip_watch_trigger` and leaves it
  to the sampler and the gate, which take it to the direct power cycle. A burst with no dead chip
  touches no tenant: during the broker's own check it stops only the check readers (I92); idle or
  under a job it does nothing more than I79's fast cadence. Budget, from the trigger read: every
  user SIGSTOPped within `WATCH_STOP_BUDGET_SEC` (1 s); the remove done within
  `WATCH_REMOVE_BUDGET_SEC` (5 s) typically and `DETACH_TIMEOUT_SEC` after the stop at most. The
  `chip_contained` record (`path`, `chips`, `trigger`, `vanished`, `trigger_ts`, `sigstop_ts`,
  `remove_ts`, `trigger_to_sigstop_s`, `trigger_to_remove_s`, `trigger_to_kill_s`,
  `first_evidence_ts`, `first_evidence`, `first_evidence_to_remove_s`, `removed`, `removed_chips`,
  `stuck`, `readers_stopped`, `users_stopped`, `killed`, `kill_refused`, `pci_wedged`, `pci`) is
  fsynced before the containment returns, bounded as in I95; the times are on one monotonic clock
  stamped at the trigger read. `path` is `watch` for this thread's containment and `sampler` for
  the sampler's dead-chip valve (`isolate_dead_chips`, I84), which writes the same record with the
  fields it has (no `vanished` or `users_stopped`). `first_evidence_ts` is the earliest sign of the
  episode on the chips (`first_evidence`: `aer_burst`, the first read of the window that counted a
  burst on their path, or `all_ones`, the first sample that read them all-ones, at its read time
  (I98); `trigger` when
  none came before the trigger read; signs more than `chip_state.EVIDENCE_GAP_SEC` (60 s) apart
  start a new episode), never later than `trigger_ts`, so `first_evidence_to_remove_s` is at least
  `trigger_to_remove_s` and shows the time from the first sign to the remove. No containment lifts a hold or releases the device: the contained
  chip stays held (spec 04 class B0), the hold runs the full ladder at 10 min and then the power
  cycle (spec 04 I76), and only a just-passed full check with fabric on all cabled links lifts it
  (I78). Known gaps: the latest sample can be up to one cadence old, so a burst on a chip not yet
  read all-ones stops only the check readers; in-kernel tt-kmd reads already in flight cannot be
  stopped; and a remove that beats the first machine check is a budget taken from the storms seen,
  not yet shown on a device. At startup, right after its thread starts, the broker states whether
  the watch runs (`CheckAerWatch.armed`, one `link_signals()` read): an INFO line
  `I96 dead-chip watch ARMED: <N> chips, interval <LINK_WATCH_SEC>s (config confirm on|off, DLLLA
  on|off)` and a `dead_chip_watch_armed` row (`chips`, `interval_sec`, `config_confirm`, `dllla`);
  a watch with no `link_signals` read, no running thread, a failed read or no chip listed gets a
  WARNING `I96 dead-chip watch NOT ARMED: <reason>` and a `dead_chip_watch_not_armed` row
  (`reason`) instead. The report never starts, stops or changes the watch and never fails the start.
- **I97 — Fence the broker's own reads of a chip read as dead.** A containment stops other
  processes, but the broker's own threads read the chips too (the chip snapshot behind each health
  decision and incident, the sampler, the link reads), and the kernel's PCI remove of a chip waits
  for every read of its driver attributes still in flight; each telemetry or link-config attribute
  of a dead chip is a PCIe read that stalls. So a chip read as dead is fenced (`chip_state.fence`)
  before anything else: by the containment before its first step (I96), by the sampler's valve
  before its stop (I84), and by every sample that reads it all-ones (a whole-mesh blackout sample
  is not fenced: one such sample is a re-init blip until a second). Every in-process reader checks
  `chip_state.read_blocked` before EACH MMIO-backed attribute, not once per chip (`pci._read_attr`
  in `chip_snapshot` and `chip_sample`; `pcie_aer` skips a fenced chip's link reads), so a reader
  that is mid-chip when the fence lands stops at its next read and lists the chip `lost`; only the
  read already in flight is waited for. The AER counters are kernel memory and stay readable. A
  fenced chip is read again only under `chip_state.may_read`'s probe rules (a decision read, the
  sampler's confirm read), and the fence ends when such a real read answers, when its KMD node is
  re-created, or when a broker reset or recovery step ends (that step's own reads are never
  fenced). The fence writes no journal line and reads no chip (the node identity is a stat), so it
  adds no wait to the containment; a failure to fence never stops the containment. A fence never
  lifts or clears a hold, never skips or shortens a post-reset full health check and never gives
  the device back to the queue: the hold, the full ladder at 10 min, the power cycle and the lift
  only on a just-passed full check with fabric on all cabled links (I78) are unchanged. A reader
  that acts on an all-ones read is a decision read or it is not let act on a fenced chip alone:
  the pre-reset scan's off-bus read (`pre_reset_scan._offbus_bound_chips`) re-reads each
  fenced chip whose probe is due and never PCI-removes a chip only fenced whose read the fence
  gated (`read_heartbeats(unread=)` names it); a chip marked lost still counts. The others, each
  checked: recovery's `bus_back_arc_not_ready` reads through the decision read
  (`_decision_heartbeats`, probes due) during the reset that owns the chips; `returned_chips`
  runs after a reset or rescan step, which ends the fences, and a false all-ones there only keeps
  a chip out; the liveness verdict's second heartbeat read only fails the check (no detach acts
  on it); the in-flight read after a failed POST_RESET (I83) runs after the reset step. The heartbeat
  monitor's class A decision reads (`heartbeat.unreadable_on_bus_chips`,
  `heartbeat.heartbeat_absence_reason`) skip a fenced chip, which counts as off the bus and never as
  answering. Known gaps: in-kernel tt-kmd reads already in flight cannot be fenced; a remove that
  failed (kill refused, I84) releases the held readers, and a dead watch thread ends in the kill at
  `READER_HOLD_SEC` with `check_reader_hold_expired` journaled.
- **I98 — The sampler's dead-chip check never waits on the durable trace write, and an all-ones
  read is evidence from its read time.** Each sample's trace row (`telemetry.jsonl`) is queued for
  the trace's own writer thread (`evidence.append_trace`), apart from the decision journal's (I92),
  and the sampler goes straight on to `check_for_dead_chips`: the poller stop on a hung chip (I66),
  the fast cadence a first all-ones read arms (I79) and the dead-chip valve (I84) never wait on a
  trace fsync, which an AER storm can stall for seconds. The row carries the sample's read time,
  not the write's. A disk stalled past `evidence.TRACE_BACKLOG` (256) queued rows drops the newest
  rows rather than block the sampler. The all-ones evidence for the containment record (I96
  `first_evidence`) is stamped with the read time of the sample that showed it, not the time the
  check ran, so `first_evidence_ts` is the first sampler read of the chip as all-ones. The two-sample
  proof, the `FAST_CONFIRM_SEC` gate and every hold rule are unchanged: nothing here lifts a hold or
  releases the device. Known gap: rows dropped on a full backlog are not on disk.
- **I99 — The dead-chip containment waits on no event loop and no slow I/O, and its remove has one
  hard bound from the trigger.** From a chip's first all-ones read to its PCI remove the sampler
  writes nothing synchronously: `pollers_quiesce_deferred`, `offbus_aer_confirmed`, the lost mark,
  `device_readers_stopped` and `chip_dead` journal through the detached writer, and the state file
  is published after the remove. With I79's second-fast-sample bound this puts the remove's start
  within about `FAST_SAMPLE_SEC` of the first evidence (at once on an own-path AER rise, I86); the
  kernel's sysfs remove of an off-bus endpoint then takes what it takes, under the bound below.
  Between the SIGSTOP and the PCI remove (I96) the watch thread makes
  no blocking file, journal or log write: the stop of the device's users logs nothing (the
  containment's own line names them after the remove); the lost mark (`chip_state.mark_lost(...,
  deferred=True)`) journals through the detached writer and leaves the state file to a `publish`
  after the remove; `isolate_chip` keeps the removed chip's record in memory before the remove write
  and writes its file (`removed_chips.json`) on its own thread beside it. The removes of one
  containment end by `WATCH_HARD_BOUND_SEC` (15 s) after the trigger read, or `WATCH_REMOVE_BUDGET_SEC`
  after the remove started when a host stall started it past that bound; a remove still running then
  gets spec 04 I76's grace (a late completion with the chip's nodes gone stays removed), and one
  still blocked at the grace's end latches PCI-wedged (spec 04 I76), which asks for the power cycle at once, kills nobody, leaves the
  stopped users stopped and keeps the hold. The loop never stalls on a dying chip either: the hold
  report (/health, I72) reads no link of a fenced or lost chip (such a chip is not present) and no
  link at all while the dead-chip watch runs its fast cadence or a containment is removing chips, and
  the periodic stats write runs on a worker thread from a snapshot taken on the loop. Nothing here
  lifts a hold or releases the device: the hold lifts only on a just-passed full check with fabric
  (I78), and the bounded recovery (spec 04) is unchanged.
- **I101 — No chip-side PCIe config-space read while the device is being checked, started or reset.** A link
  status attribute of a chip (`current_link_speed`, `current_link_width`, `max_link_speed`, `max_link_width`), its
  `config` file and an `lspci -vv` of it are configuration requests that cross the link to the chip; kernel-cached
  attributes (`vendor`, `device`, the `aer_dev_*` counters, a node existing, `driver`) are not, and stay free. The
  PCIe quiet window (`health/pcie_quiet.py`) is open during: a probe pass, from its start to its
  end; the fabric traffic pass wherever it runs; a reset or recovery step on the chips (`chip_state.recovering`) and
  `SETTLE_SEC` (15 s) after one ends; and the first `JOB_START_SEC` (30 s) of a job, ended early by the job's end.
  Inside it no broker reader beside the work sends one of those reads: /health's hold report, the host-PCI and pci evidence reads,
  the per-job AER/link snapshot (`link_skipped: "quiet"`), the suspect-chip vendor reads and the tray-down capture
  (bridges only). A link's state is then taken from the chip's upstream port alone (Data Link Layer Link Active in
  the port's own Link Status, only where Link Capabilities bit 20 says the port reports it), so a chip that drops
  inside the window still reads as down at once and every off-bus count and containment step decides as before;
  where the port cannot tell, the last value read outside the window answers, and with none cached nothing is
  claimed. /health's `pcie_quiet` says whether reads are served this way, why, since when and the age of the oldest
  value served. The host-PCI stage is the pass's own read, taken live inside the window (also inside the `SETTLE_SEC` after a
  reset step, so the check that follows a reset sees the links as they retrained, never the values from before it):
  it refreshes the values the window serves to every other reader. The step or pass that opened a scoped window (a reset step and the whole last-chance sweep, a probe
  pass, the fabric pass) keeps its own reads live, in its own task and the threads it hands work to: they run one
  after another and never while its device start runs, as a reset step's own reads always did (I66), and a presence
  decision taken there from a stale cache could read a dead chip or power-cycle a live one. A job's start window has
  no such owner. Nothing here lifts a hold (I78).
- **I114 — A non-root server's fabric check writes only under its own state dir, and a host-side
  file error is no verdict.** A root server runs the pinned validator from its own tree, with argv
  and env unchanged. A server that is not root (`os.geteuid() != 0`; a per-user server) cannot
  write that root-owned tree, and metal writes under its runtime root as it runs (`generated/`:
  watcher kernel names, inspector, fabric exports). So its runtime root is a scratch tree,
  `fabric-check/root` under the server's own state dir: a symlink to each top-level entry of the
  pinned tree except `generated`, which is a real directory of its own, re-synced on every build of
  the command. `TT_METAL_RUNTIME_ROOT`, `TT_METAL_HOME` and `TT_METAL_LOGS_PATH` name it, and the
  kernel cache (`fabric-check/cache`, unless `TTDEV_FABRIC_CACHE` names one) and the output dir
  (`<cache>/cluster_validation_logs`, unless `TTDEV_FABRIC_OUTPUT` names one) live there too. Kernels, firmware and toolchain still come from the pinned tree, and nothing is
  written there. If the scratch, cache or output dir cannot be made writable, the command is still
  built but marked, and the check refuses to start the validator ("check cannot run (not
  writable)"): the gate journals `fabric_check_unavailable` (`not_runnable`) and the result is a
  skip, never a pass, so a hold stays and only a later full check that passes lifts it (I78). A
  validator abort whose first error line (`first_reason`) is a host-side file error (permission
  denied, read-only file system, operation not permitted, failed to create, open or write a file or
  directory) is classed as check unavailable on this host (`healthy=None`, its cause in the
  detail), never a device fault; a timeout, measured bad links, a wedged eth init, the validator's
  own watchdog or links still missing after retrains are matched
  first and keep their own verdict. The check
  child runs with `RLIMIT_CORE=0`, so a crashing validator ends at once rather than run into the
  check's timeout while it writes a core, which would read as a wedge. An operator's own
  `TT_DEVICE_MCP_FABRIC_CHECK_CMD` keeps its argv, env and exit-code verdict (no scratch root, no
  `classify()`); only the core limit applies to it too. The shipped wrapper
  `deploy/tt-device-fabric-check.sh` (a tenant also runs it as a broker job under its own uid) gives the
  tool the same layout, under `$TMPDIR` for the run and removed at exit (also on SIGTERM), when it is not
  root or its runtime root's `generated/` (the root itself where there is none) is not writable, with
  the kernel cache there when the configured one is not writable. Its logs stay under the configured
  cache, not in that tree. If no tree can be made it reports cannot check (77) before the tool starts.
  A root run that can write the tree keeps it. Spec 04 I76 is unchanged: a hold this check
  cannot clear still gets the full ladder at the 10-min mark, then the host rung. Time to recover:
  no class gets a new wait; a validator crash on the fabric check now ends in seconds, not at the
  check's timeout.

- **I115 — Removed (I128).** No light post-job fabric check and no `TT_DEVICE_MCP_FABRIC_LIGHT`.

- **I116 — A job that did not exit 0 is followed by one reset, then the full check.** The I69 debt
  is also owed for a job that ended FAILED or KILLED with a nonzero exit code and no broker stop
  (a plain nonzero exit, or a signal death such as exit 137), where I69 owed it only for a timeout,
  a hang, a requested kill, a forced preemption, a left-busy clock or a runtime-init fault. A
  traffic pass started straight on the mesh such a job left behind is where chips fell off the
  bus. So when the post-job gate would run the full traffic pass, it first resets the mesh with
  the existing present-mesh `glx_reset` rung, then runs the full check, fabric included, and only
  that check releases the device. A failed reset or a failed post-reset check holds the device
  into the bounded ladder, never a release on a partial check. The exclusions are I69's: a job our
  own reset killed, one that named a known fabric or topology fault, and an exit-0 job, whose
  path is unchanged. The debt rides I69's path: the per-episode reset latch (I69), the same
  cooldowns and deferral, the kill-reset settle, and the startup gate pays a debt it finds (I74).
  A nonzero exit does not by itself require the reset. The plain debt below is paid only when the post-job reads
  cannot show the mesh clean: a failed job whose reads are all clean (I36: host-pci, ARC heartbeat, snapshot, eth
  heartbeat, Tensix core state, busy clock) is released with no reset and no full check, the same as an exit-0 job, and the
  gate logs that the debt it announced at the job's end was settled that way. A
  job that left a core running, a core read that could not finish, a core read that came back unknown after a failed
  job (an exit-0 job and a clean self-yield, I123, with an unknown read owe none), a guest job on a serving box with an unknown
  layout (I123), a chip left at the busy AI clock, a missing chip or unhealthy ARC, a hold or a contained chip raised
  during the job, a job that reset the mesh itself (spec 04 I32: a fabric pass is owed), or an exit the shortcut does
  not name (a signal death, or a stop by the broker: timeout, hang, kill, preemption, yield), whose reads cannot be
  trusted, keeps the reset, and then the full check. A failed job never gets the full check without the reset first.
  The debt for the nonzero exit alone (the "plain" debt) gives way to the I36 shortcut, because the
  shortcut runs no traffic pass for a reset to precede: the debt stays open through the eth read,
  and a read with a verdict that ends the gate with no traffic pass settles it with no reset. A
  read with no verdict (a link-drop skip, a read stopped by isolation, a crash, or a timeout the I61 retry
  did not measure) would run the full pass in the same gate, so the gate skips that pass and pays the
  debt with the present-mesh reset, then runs the full check, as above; the log line says `ran`. The
  reset's own guards (a multi-tray mesh, no dirty flag, no fault, no isolated chip, an unspent latch, no
  cooldown) apply; where one refuses it, the full check decides, as in I69. A timeout on an exit-0 job's
  read owes no reset (I61). A debt with any
  broker-stop term (or an I69 runtime-init, clock or preemption term) is never given up for the
  shortcut, and a plain debt never replaces one that is already open. A job the broker re-adopted owes no plain debt (its end is I69's), and a runner
  error with no exit code owes none. Every post-job gate that follows a job logs one `server.log` line
  `HEALTH-GATE[post-job] pre-pass reset: ran|skipped (job exit N, Xs)` and one journal row of
  kind `post_job_pre_pass_reset` (`ran`, `job_exit`, `reset_sec`, `gate_sec`), so drops can be
  counted with vs without the reset. `ran` means a reset started in that gate; `Xs` is the time of
  the reset and its post-reset verify, not the reset alone, and the full-check time is in
  `gate_sec`. The exit-0 path logs `skipped`.

- **I117 — Removed (I128).** No dispatch stage or ramp patch.

- **I118 — The fabric check's open pauses on a corrected-AER rise on a chip endpoint or link noise on its root port.**
  A corrected-AER burst (Advisory Non-Fatal records) on a chip's own PCIe path while the broker's own
  fabric check runs is the signature that preceded every traced single-chip off-bus drop of this class:
  the drop came seconds into the fabric's link traffic, after a ~14-record rise in 2 s. While the check runs, a
  corrected-only rise on a chip endpoint below I92's stop count does not stop the readers: the watch
  latches it (`AER_RAMP_PAUSE_COUNT` (2) to `AER_STOP_COUNT`-1 corrected-only records on one endpoint
  in `AER_STOP_WINDOW_SEC`), and the check's abort closure SIGSTOPs the open — the pause —
  giving the path time to settle so the chip stays on the bus. `AER_RAMP_PAUSE_QUIET_SEC` (2.5 s)
  without a rise, counted from the last poll that still saw one, resumes it (SIGCONT), all within
  `AER_RAMP_PAUSE_MAX_SEC` (10 s) per pause. A second rise while paused, or a pause past the budget,
  aborts the run: the check's process group is killed (never left stopped, and never taken for a PCI-wedged
  reader, I76 and I84: a chip that may be off the bus is not read again, so the kill is the trade of
  the abort), and the check returns a FAIL with its own cause, `aer_ramp_abort` (journal event
  `fabric_check_aborted`), never a pass on fewer links and never a no-verdict. The device stays held
  and the bounded recovery owns it. The root-port side is a signal I92 does not count: the port's
  routine corrected link-noise rows in `aer_dev_correctable` (RxErr, BadTLP, BadDLLP, Rollover,
  Timeout; read apart from the counted `aer`), `AER_RAMP_PAUSE_ROOT_NOISE_COUNT` (4) of them within
  `AER_STOP_WINDOW_SEC` on the port above a chip latch the same pause. I92 is untouched: every stop it
  had stays. A counted record on a root port (advisory, uncorrectable or unclassified) stops the
  readers at one record whatever its class, and so does any uncorrectable record on any port, a rise
  with no class data, and a corrected rise at or above `AER_STOP_COUNT` on an endpoint.
  The guard covers the whole check process group; the wrapper runs the open under `timeout --foreground`, so it stays
  in that group. The wrapper also watches itself (I128): it reads the AER counters of every chip and of each chip's
  root port (the first PCI function above it in its own domain, as the broker's `pcie_guard` reads it) from sysfs
  before the open, every `TTDEV_FABRIC_POLL_MS` (100 ms) while it runs and once after it ends. Its stop rule leaves
  what the guard pauses on to the guard, so a pause the guard owns still resumes: a rise in any uncorrectable counter
  (`aer_dev_nonfatal`, `aer_dev_fatal`, a root port's `aer_rootport_total_err_*`) on a chip or its root port, a
  counted corrected record (the Advisory Non-Fatal row, `NonFatalErr`) on a root port, or `AER_STOP_COUNT` (4) of them
  on a chip, anywhere in the check, kills the open and exits 1 naming the chip and root port; the broker then holds
  and recovers. Routine link-noise rows and fewer corrected records on a chip never stop it: the script leaves those
  to the guard's pause and resume, so a box with steady corrected noise below these counts passes. The script mirrors
  `AER_STOP_COUNT` and a test pins the two equal. Two cases are deliberately stricter than the guard: one uncorrectable
  record on a chip stops the check at once, and the counts accumulate over the whole check, not over
  `AER_STOP_WINDOW_SEC`. It is never a pass on a chip that fell.
  The latch never outlives its check: it clears when the check stops or the burst's window empties.
  Every fabric check logs one `fabric_check_aer` health event — per-chip AER deltas (endpoint and
  root port, `pcie_aer.delta`), the check phase (an interrupted check records against its own
  baseline, with `interrupted=true`), and each chip's `asic_temp_c` at the check's start and at its end
  or abort — pass, fail or abort alike. The temperatures are one hwmon file read per chip off the
  loop, no chip snapshot, and a read-blocked chip is skipped. The pause adds about 5 s in the normal
  case (one pause, path settles: the rise leaves the `AER_STOP_WINDOW_SEC` watch window, then
  `AER_RAMP_PAUSE_QUIET_SEC` without one); the whole check never exceeds its own timeout budget.

- **I119 — An opt-in setting runs every automatic check without the fabric pass.**
  `TT_DEVICE_MCP_AUTO_FABRIC=0` (a site that wants the fabric pass only on request) makes every check
  the broker starts on its own run the quick check only: PCI enumeration, ARC heartbeat and the
  telemetry snapshot, with no link traffic and no fabric pass. That covers the startup check (and an
  install or self-update restart), the post-job check including the verify after a failed job's reset,
  the ladder and hold-lift verifies, the mesh-reset-off recheck, and the periodic and idle fabric
  checks; `HealthMonitor._update`, the only caller of the fabric pass, skips it for all of them, and
  also skips the eth heartbeat read. Unset, or any value but `0`, is the default and changes nothing:
  I12, I78 and every full-check-before-release rule stay as written. With the setting on, the mesh
  reset, every ladder rung, `glx_reset` and its re-init, the last-chance sweep, the power-cycle
  request, the 10-minute escalation, the dead-chip guard and the infra-holder rule are unchanged; a
  fabric debt is not owed (`FabricDebt.runs_here` is false), the router does not hold a present mesh
  as fabric-unverified for lack of a verdict (except on chips whose IOMMU modes differ, I134), and the
  post-reset settle and off-bus release deferral that exist for the fabric pass are not taken. The 1G hugepage pool is still a prerequisite of the
  startup check: it waits for the pool as on the default path (up to `STARTUP_HUGEPAGES_WAIT_SEC`)
  before the quick check, because a device opened before the pool exists fails every early job. A pool
  that stays short holds the device fabric-unverified with no reset for it, and the idle relift's quick
  check releases it once the pool is met; the 10-minute hold bound and its escalation apply as always. A skipped pass records no `fabric` observation (it is not a 77) and logs
  `HEALTH-GATE[<where>] fabric: SKIPPED (automatic fabric pass off by setting)`, never `OK`; broker
  start also logs `STARTUP FABRIC TT_DEVICE_MCP_AUTO_FABRIC=0: the startup check runs without the
  fabric pass`, and `/health` carries `auto_fabric`. An explicit fabric pass (an operator
  verification job asking for `fabric`) still runs, but only on an idle box (spec 01 I72): the
  runner waits out a running job, a re-adopted scope and a foreign device holder, and a request with
  other jobs queued fails with `fabric pass not run` and changes nothing (`fabric_request_refused`
  health event). A hold already latched `fabric_unverified` when the setting flips is left to the
  10-minute ladder (I78). Reason: on a site where the automatic fabric pass itself has cost chips,
  the broker's own start, install and post-job checks must not add traffic, while recovery stays on.

- **I120 — A fabric pass never reopens the chips within seconds of their last close, and a killed pass shows its step.**
  One settle gap, counted from the last close, so time already idle counts: the broker's first fabric
  pass after a start (the startup gate's, once its hugepages are ready) waits until `TT_DEVICE_MCP_FABRIC_START_SETTLE_SEC`
  (default 60 s, 0 turns it off) have passed since the last of the start-up device reads closed the chips: the eth
  self-test, the `tt-smi -s` snapshot and the eth heartbeat read (`DEVICE_CLOSE_CLOCK`, stamped when each ends, armed
  once at start). The wait sits inside the check's reader quiesce (nothing else reopens the chips) and before the
  pass's own clock and timeout, runs only where a pass is about to spawn (a host with no validator and no override
  skips instead, and the opt-in no-fabric setting never reaches it), and is spent by that first pass, or by the first reset with a known time
  (`FABRIC_DEBT.note_reset`): a pass after a job or a reset waits only for its own reset settle (04 I32). It sleeps in 5 s slices, ends as soon as a chip
  leaves the bus (the gate then routes the drop as it does for I32's settle); after any wait the off-bus guard reads
  again, so a pass is never run over a chip that left meanwhile. It shares I32's sliced sleep and hold-bound cut: under
  an open hold it never runs past the 10-min bound (04 I76). It adds at most the gap, less the idle time since the last close. The wrapper (`deploy/tt-device-fabric-check.sh`) prints a UTC-timestamped `fabric-check: step <time> <what>` line at
  the open's start and end and runs the tool line-buffered (`stdbuf -oL -eL`, where installed) into `open.out` under
  the check's output directory (a temp file where it is not writable), so a check killed mid-run shows its last step
  and leaves what the tool had printed; the broker's killed-pass detail (`FABRIC-CHECK KILLED ...`) names the last
  step it saw. The check has one open, so there are no gaps between stages or trays. No other line of the wrapper's output changes, and no
  verdict: the full check with fabric still runs before every lift (I78), and the mesh reset, the ladder and the power
  cycle are untouched.

- **I121 — The fabric check's device open brings the chips to BUSY one at a time.** Stock UMD clocks every chip of
  the cluster up in one loop at the end of its device start (`Cluster::set_power_state(BUSY)`), with no pause between
  one chip's clock-up and the next, so a group of chips (the 32 of a Galaxy, or the 8 of a tray) takes the BUSY
  step's load in quick succession, and chips have dropped off the bus in that window. The pinned build is patched (`deploy/fabric-validator-open-stagger.patch`,
  08 I30) so the loop moves one chip at a time, `TTDEV_FABRIC_OPEN_GAP_MS` apart, with the trays interleaved (the first
  chip of every tray, then the second of every tray, and so on, a tray being a PCI bus group: the high nibble of the
  bus number). The default gap is 25 ms when more than 8 chips open together (the fabric check's open of the whole mesh)
  and 100 ms when 8 or fewer do, so two chips of one tray are 4 gaps (100 ms) apart; 0 keeps the stock loop (no pause, no step lines). A value that is not a whole number up
  to 60000 is ignored. Every chip still gets the same ARC message and the same wait for its clock, and the patch
  decides no verdict. Each chip's step is logged on stderr when its clock is up, in the wrapper's own style
  (`fabric-check: step <UTC time to the millisecond> chip <id> BUSY (tray <bus group>, <n> of <total>, gap <ms> ms)`), so the open's output (`open.out`, and a failing check's `fabric-fail-<stamp>.log`) shows when each chip went BUSY. The added time is the gap times
  (chips - 1) per open: 0.775 s for the 32-chip open. The patch sits in the pinned build, so any binary of it that
  opens the chips pays the same
  per-open cost and prints the same lines. The knob is read from the broker's environment, which the check inherits; it is for measurement and tuning, not a
  recovery switch, and nothing in the broker sets it.

- **I122 — The post-job gate reuses a full check that just passed after the job ended.** A hold's escalation check
  (the last-chance sweep, the ladder's check) can pass while a tenant's job is already stopped; that job's post-job
  gate then has nothing new to learn from a second full check with fabric, which takes a minute and more and keeps
  the hold past its budget. The post-job gate skips the check and takes the pass as its fabric verdict only when it
  meets the hold lift's own rule (I78, one helper `_fresh_full_pass_unproven`): a healthy fabric verdict, no older than `HOLD_LIFT_PASS_FRESH_SEC` (300 s) and newer
  than the hold's latest fault, and in addition newer than the moment the job's process and leftovers were gone
  (`job_stopped_monotonic`, stamped before the post-job gate). A reset since the pass (it voids the pass and owes a
  new one), a debt for a job the broker stopped (I69), a deferred clean stop, an idle gate, a pre-job or startup gate
  and a gate with no job-end stamp run the check as before. The gate logs the reuse (`fabric_pass_reused`: the
  pass's age and how long after the job's end it finished). The reused verdict goes through the same release stage as
  a pass the gate ran, so the lift test (I78) still applies. The mesh reset, the ladder at the 10-minute mark, the
  full ladder and last-chance sweep before a power cycle, and the sweep's timing are untouched. Only a pass of the
  fabric check (I128) stamps the clock this reuse reads, and only such a pass can be reused.

- **I123 — A Tensix core a job left running owes the post-job reset.** A job whose process tree is gone can leave a
  Tensix core still running its kernel: the core's run signal (the top byte of its `go_msg` word in L1) is then not
  `RUN_MSG_DONE`, and the next tenant's dispatch hangs on it. Where that word sits depends on the tt-metal build the
  finished job ran, so the broker reads the layout class from the job's own tree,
  `<tree>/tt_metal/hw/inc/hostdev/dev_msgs.h` (a plain file read of a regular file only, never a device read) and hands it to the
  probe as `TTDEV_CORE_STATE_LAYOUT`: `ring` (the header has `struct go_ring_t`: `go_messages` at mailbox offset +1168,
  9 rows of 8 slots of 4 bytes, read as one 72-word block), `flat144` (no ring, `cross_node_dfb_offset` present: one
  word at +1168) or `flat112` (neither: one word at +912); the mailbox base is 96. The live ring word is
  `go_messages[go_message_index].slot[launch_msg_rd_ptr % 8]`; the firmware writes `RUN_MSG_DONE` to every row and slot
  at init and to the live slot when a program ends, so every slot that is not live reads done and the block read finds
  the live signal without either pointer and without a false hit. Only byte 3 of a word is a signal. A core costs at
  most two reads (the block, and the same block once more after a suspect's wait). A header that is missing, unreadable
  or has no `go_messages` and `go_msg_t`, or a job with no tt-metal tree, has an unknown layout: the probe reads no core
  and prints `verdict=unknown`. The broker's `core-state: UNKNOWN` log line then names why (no `TT_METAL_HOME`, the
  header missing or refused at its path, or an unknown layout version); the reason is log text and decides nothing.
  An unknown layout owes no reset, except for a guest job on a serving box (a job with
  `yield_at_once` where `TTDEV_GUEST_IDLE_CMD` is set), which cannot be shown clean and takes the existing post-job
  present-mesh reset below; every other exit-0 job gets no core verdict and no reset. A failed job (a clean software
  exit with a nonzero code, I36) whose core read is `unknown` is not shown clean either: it owes that reset, then the
  full check (never the check alone), like a hit. One failed job is excused: a clean self-yield, a job that handed the
  device back with its own exit 75 under contention (status `handed_back`, set only when the job itself exited 75; a
  stop by the broker, a timeout, a hang or a death by signal is never one), with no debt open beyond its own plain-exit
  one and a clean eth heartbeat read. Its `unknown` core read owes no reset, as for an exit-0 job; a hit or an error still owes it, as do a
  stronger debt and an eth read that failed or timed out (the I36 shortcut then does not hold). Every other failed job keeps
  the reset. That reset is only a backstop: the
  submit funnel (`_queue_job`, 01 I2) refuses such a guest job before it exists, with one error line telling the
  submitter to set `TT_METAL_HOME` in the job's `env_vars` to the tt-metal tree it runs from. It uses the same bounded
  header read, off the event loop, with the same environment rule (a scoped job gets only its own `env_vars`, a direct
  one the broker's too). A guest job with a readable tree is admitted and read as before. The backstop is reached by a tree that was readable at submit and gone when
  the job ended, and by a queued job restored after a restart (`_restore_queued_jobs`). The refusal adds no check and touches no device. The post-job gate reads that signal for every Tensix core
  on every chip, in the eth-heartbeat probe's own process and device attach (no second probe process, no new place the
  fabric check runs), after the job's process tree and leftovers are gone and before the device is released. A core
  whose signal is not done on two reads `CORE_STATE_RECHECK_SEC` (1 s) apart is a hit; a core that reads done on the
  second read is not. The probe prints one line, `core_state chips=<n> cores=<m> not_done=<k> ms=<t>
  verdict=<ok|hit|error|unknown>`, and its exit codes are unchanged: a hit is not an eth fault. On a hit the
  broker also keeps the probe's per-core not-done lines (chip, core location, signal value), at most 64 with a
  `+N more` line: logged at INFO after the verdict line and listed as `not_done_cores` in the incident's core-state
  evidence; the verdict and the reset decision do not change. On a hit the line also carries
  ` chips_not_done=<chip>=<n>,...`: the not-done cores per chip, keyed by the chip's PCI address (a local chip) or
  `dev<id>` (a remote one), counts adding up to `not_done`. A chip whose eth reads
  in the same run came back off-bus (or failed) is never read, and a chip's cores are no longer read after its first
  failed or off-bus read, its not-done cores included in the re-read: nothing reads a chip that left the bus. A chip
  left unread, a core that cannot be read (on either read), a probe killed or crashed before it printed its line, a read
  that cannot finish inside `CORE_STATE_POST_JOB_TIMEOUT_SEC` (a cap of 20 s, and always inside what is left of the
  probe's own bound after the attach, the eth sweep and the re-read wait) is an `error` unless another core
  is a hit; it never delays the eth read's own. The read that also reads the cores has its own bound,
  `ETH_POST_JOB_CORE_TIMEOUT_SEC` (32 s, the probe ending itself inside 90% of it: 0.9 x 32 - 6 s attach and eth sweep
  - 2 s re-read wait = 20.8 s, at least the core deadline), because the attach and the pass of a 32-chip galaxy
  (measured: 130 cores and 0.2-1.2 s per chip, 12.4 s one chip after another, 18 s with the attach) do not fit the 10 s
  of a read that reads none. Nearly all of those 12.4 s were host time, not reads: ttexalens checks a read's address
  against the core's memory map and builds that map on the core's first read. The go_msg words sit in L1, which every
  Tensix core maps the same way with no condition, so only each chip's first core read is checked and the others read
  the same address unchecked (measured on a 32-chip galaxy: 13.0 s before, 1.0 s after, with the same cores read and
  the same verdict). The probe reads `CORE_STATE_WORKERS` (1) chip at a time: more readers were measured slower (4, 8
  and 32 threads: 22-26 s on a fresh probe, 2-3.4 s warm, against 1 s for one), since the host work holds Python's
  lock. The deadline stays 20 s, far above a healthy pass.
  `unknown` is only a layout or architecture the probe does not read, or no Blackhole chip to read. An error owes what a
  hit owes (below): a read that could not look at the cores proves nothing about them, so it never releases the device. A slow pass is an error, never a pass. The read runs only in the
  post-job phase, only when the gate also runs the eth read (the idle, pre-job and startup gates are untouched; the I36
  shortcut runs it, so a failed job that ended in a clean software exit is read like an exit-0 job), and is off unless the broker's own probe wrapper asks for it (`TTDEV_CORE_STATE_CHECK=1`).
  A hit or an error is recorded as a `core_state` observation with no verdict (`state`, `chips`, `cores`, `not_done`,
  `ms` in its evidence), so the pass stays healthy and the gate decides. When the guards that allow the present-mesh reset hold
  (post-job, more than one chip, not dirty, no device fault or isolated chip, no spent reset latch, no cooldown; the
  reset path itself refuses a tenant),
  the gate takes the existing post-job reset path:
  `kill_mesh_reset` with `cause="core_state"`, one reset on the per-episode reset latch (`_dispatch_reset_spent`), then the full check with
  fabric, which alone decides release (I11, I78); the reset also skips the fabric pass a hit would otherwise run
  before it (only when those guards hold; the monitor is told them, so a bare hit never skips the pass on its own).
  When any guard fails the device is not healthy (`core_state_unhealthy`) and the failed-check ladder
  (I69, goal-10 timing) runs. A hit or an error is never released as it stands, and nothing lifts a hold on it.
  **Cores on chips the job never opened.** The broker's own fabric check opens every chip and can leave cores running
  on the ones a small job never touched; blaming that job for them resets a galaxy the job did not dirty. When the last
  code run on the chips was the broker's own full fabric check, the verdict does not count not-done cores on a chip that
  no job opened since that check (I54; the chip's PCI address). The monitor starts an empty record of opened chips when a
  full check passes, adds each finished job's opened set to it (a job with no core read included), and drops it at the
  first core read that is `ok` with cores and excused none. A job whose opened set is unknown, a Slurm pre-step or a
  Slurm post-step gate, ends the
  record until the next passing check, so a chip any job may have opened is never excused. It needs a line with the per-chip counts, a
  job with a known opened set and an address for every opened chip, and the counts must be well formed (no
  duplicate chip, sum equal to `not_done`); otherwise every core counts, as before. Only a chip keyed by a full PCI
  address (`<domain>:<bus>:<slot>.<function>`, compared without case) is excused. A pass that could not read every core
  ends its hit line with ` incomplete=1`: an unread core may sit on a chip the job opened, so if every counted core is
  excused the verdict is `error`, not `ok`. A remote (`dev<id>`) chip's cores
  always count, and so do cores on a chip the job opened. If chips are excused and none is left the verdict is
  `ok` and the gate logs one INFO line with the number of chips excused instead of a hit (the evidence keeps
  `excused_chips`); no extra device pass runs. A job whose opened set is unknown, or any job since the last passing
  check whose set was, excuses nothing.
  Added cost per job: one read of every core inside the existing eth attach, one chip after another (measured per chip
  0.2-1.2 s on a flat layout, so about 0.4 s on 1 chip, 3 s on 8 and 12.4 s on 32, never more than the 20 s deadline;
  the 72-word ring block per core is not yet measured on hardware), plus the 1 s wait and re-read only when some core
  read not done the first time. A job whose layout is unknown reads no core and adds nothing beyond the eth read.
  **Which tree.** A job may run from another tree than its environment names (its command sets its own), so the tree its
  processes really use comes first. While the job runs, the activity sampler (I54) looks at each of its processes that
  holds the device: the tree is the one around the `libtt_metal.so` the process maps (the directory above its build
  directory), or, when that has no readable header, the process's own
  `TT_METAL_RUNTIME_ROOT`, else its `TT_METAL_HOME`. Paths are read through the process's root, and for a process whose root or
  mounts are not the broker's one with a symlink in it is refused (as is any with `..`), so a path in a container is not taken for the host's. A holder that maps no such library, a tool, says nothing. When every other
  holder gives the same layout class, that is the job's. When none does (no holder seen, one that could not be told,
  a sample that could not see every holder, samples more than `STALE_INTERVALS` intervals apart, or two that differ) the tree is the job's `TT_METAL_HOME`, or the broker's own for a job that runs as the broker, read
  bounded in time after the job; if that is unknown too, the layout is unknown and everything above holds.
  Limit: a process that held the device only between two samples (1 s apart, never more than 5 s), or that replaced itself (`exec`) after it was
  read, may have run from a tree with another layout and is not seen.
- **I124 — Removed (I128).** The fabric check takes no option: no partial run, no exit 79.
- **I125 — A chip lost inside the fabric check leaves a readable trail: where the chip sat, when, and what the check
  was doing.** The `fabric check KILLED by dead-chip isolation` line (I82) keeps its reason first (so the AER
  prefixes still classify it) and adds, per chip the reason names, its PCI address, its root complex and the seconds
  into the check (`; chip 29 0000:86:00.0 (pci0000:80) at 16s`; a chip the broker removed is read from its
  removal record, `?` marks a part sysfs no longer has), then the check's last step line. A run that exits with anything but 0 copies `last-run.log`, with any tt-metal output written
  after its last line, to `fabric-fail-<UTC stamp>.log` beside it; a run SIGKILLed before it could (no `run exit`
  line in its log) is copied the same way by the next run before it overwrites the log. The newest 20 copies stay,
  and only older files of that name pattern are deleted. Log lines and files only: no stagger, link or pass rule changes.
- **I126 — Every fabric check logs what ran before it and how it ended.** At the start of each check the broker runs
  (start-up, post-job, post-reset verify, ladder rung verify, hold lift, operator reset verify, idle
  re-check) it writes one `FABRIC check <id> start` log line and one `fabric_check_context` health event carrying the
  `phase`, what ended last (`last`: the last job with its id and the chips
  enumerated when it stopped, the last reset command or rung, or the broker start; a reset with a start and no end
  counts from its start), the seconds since that job ended
  and since that reset ended (a reset the broker did not run through its reset funnel has a start time only), the
  seconds since the chips were last closed, the chips expected and the reset the fabric debt still owes; a figure the
  broker does not know is `null`. At the end it writes one `FABRIC check <id> end` line and one `fabric_check_outcome`
  event under the same `check` id: `pass`, `fail`, `killed` (I82), `skipped` (the check reached no verdict: a wedged PCI bus stopped it before the
  open), `cancelled` or `error` (the check raised), the seconds the check took
  and, when the wrapper printed a step or a chip loss was named, the stage, the tray (root complex) and each lost
  chip with its PCI address, root complex and seconds into the check, read from the wrapper's step lines and the I125
  loss text, never a second source. Each wrapper step line names its stage (`open stage: ...`); the open is of the whole mesh, so no step names one tray. Log lines and events only: when, where and how often
  a check runs, its pass rule, timeouts and every recovery are unchanged, and a failure to write them never fails
  the check. The reset funnel stamps a reset's start where the reset starts (after its refusals), and a job end is
  stamped only for a real job id.


- **I127 — The startup check may be skipped after the broker's own auto-update restart, and only then.** The broker
  skips the startup full check (fabric included) only when every one of these holds; any one missing, unreadable or
  unexpected runs the full check exactly as I4 says. (a) The updater's `last-apply` stamp, written right before it
  restarts the service, is 0-120 s before the decision runs at this start, and no earlier broker start since the stamp has used
  it (a hand restart, a crash or a unit restart leaves no fresh stamp or a spent one). (b) The host did not reboot:
  the saved boot id is this boot's, and the record the last broker left is healthy and clean (an episode it left
  open is adopted as it was). (c) The health journal (`health_events.jsonl` and its roll, read strictly: one
  unparseable line is doubt) shows a startup-phase gate pass with a clean fabric result, or an I126 `pass` outcome of
  a full check, from this boot and under 24 h old. (d) Every row since that pass is on a short allow-list of rows
  that open no chip (job begin/end markers, clean software exits, a post-job reset not run, an AER delta with no
  chips, green gate rows, the device-poller stop and start a job end writes, a job's wait behind the updater's
  dispatch hold, this broker's start rows); a reset of any kind, a power cycle, a hold, a job that failed,
  was killed, timed out or owes a post-job reset, a chip fault or an unknown row kind is doubt. A job that the
  previous broker still held on re-adoption is doubt too, and so is an in-flight fabric-check mark the last
  broker left (it was stopped or killed mid check). (e) The chips present equal the chips expected. On a skip
  the broker still reads host PCI (every expected chip present) and the ARC heartbeats (every expected chip
  advancing) inside the device op, with no chip opened and no fabric run; a read not green runs the full check.
  Only then does the broker lift the startup hold, through the same verified clear every hold lift uses, carrying
  the last full pass for that one clear (`FabricDebt.carried_pass`): the debt owed for the start is settled only if
  the clear happened (a refused clear leaves it owed), and the carried pass is gone when the clear returns, so every
  later lift and every other start still needs a full check that just passed (I78). The carry vouches for the
  start's own startup hold only: the decision is made before the sampler and the dead-chip and AER watches run, so
  if any other hold has opened since (the record is held for a reason other than `startup_unverified`, or the startup hold
  has been marked dirty), the lift is
  refused, the pass clock stays unset and the full check runs. Each start logs one line, `startup check skipped|ran:
  <why>; last full pass at <t> (<n>s ago)`, and a skip writes a `startup_check_skipped` row; a
  start that ran the check for a doubt writes `startup_check_ran` with the reason. The decision is the pure
  function `health/start_skip.decide`; it reads rows every build already writes, so the install that ships it can
  skip. The previous process's clean exit is not on record in any build before this one: the evidence that it
  stopped between jobs is the fresh unspent stamp (only the updater's path writes it), no in-flight check mark, a healthy clean
  record and no re-adopted job. A host whose last pass is a startup gate older than 24 h, or whose journal shows
  resets or failed jobs since, or any journal row without a readable time, runs the full check; a busy test host mostly does. No
  setting turns it on or off, and it adds no place where a fabric check runs.
- **I128 — The fabric check is one device open.** The full check's only device open is one FABRIC_1D open of the whole
  mesh (4x8 on a 32-chip galaxy), a synchronize and a close: the pinned build's `fabric_open_probe` tool
  (`deploy/fabric-validator-tray-open.patch`, 08 I30) gets the device count, sets the fabric config FABRIC_1D, opens the
  mesh, synchronizes, closes and sets the fabric config back to DISABLED. A host is judged by its own chip count, the
  broker's `TT_DEVICE_MCP_EXPECTED_CHIPS` (unset or not a positive number: 32): a host that shows another number of
  devices fails before the open (exit 2, nothing opened); a 32-chip galaxy opens the 4x8 mesh exactly; any other host
  opens its system mesh, which must hold exactly that many chips. A host of cards has no declared count unless the
  operator gives one (08 I28), so with the variable unset the wrapper runs the tool once more with the count the tool
  itself found, and says so. It keeps the most chips found in `chips-found` beside the run logs, and a run that finds
  fewer fails with nothing opened: the broker's own count (I11) sees PCI devices, and an n300 card is one of those
  with two chips. It never does this on a galaxy (reset mode or DMI product name with "galaxy") or with a count
  declared: fewer chips is then the fault. Cards that are not all linked into one mesh still fail, since that looks
  the same as dead cables. The broker's own
  command, which runs the tool without the wrapper, keeps the 32. Its exit code is the verdict: 0 healthy,
  77 cannot check (tool or runtime root absent, the 1G hugepage pool not ready, or the time cap hit with no verdict),
  anything else unhealthy. One exception, in the wrapper: a tool that printed `fabric-open: OK closed` and was then
  aborted (exit 134) by glibc's own heap check while it exited, with no error printed after that line, passes, and the
  log says that the tool crashed on exit. It does not pass when the tool printed `IOMMU state mismatch for chip N`: the
  host cannot pin memory for that chip (I134), and the failure line names it. The open, the synchronize and
  the close had all worked, and a reset or power cycle does not mend the tool. The AER and PCIe tree checks below come
  first and still fail it, and so does any other signal (a bus error is a chip that stopped answering). The open's own strict link check fails a missing or down link, so no cabling descriptor is
  read and no link count is compared with one. Around the open the wrapper keeps the per-chip PCIe AER watch and kill
  (I118, its stop count the broker's `AER_STOP_COUNT`) and, after the open, reads the PCIe tree once more: a chip there
  before and gone now fails the check. Every failure line names the chip, its PCI address, its tray (PCI root complex)
  and the seconds into the check. No traffic round, per-chip program or per-tray dispatch exists, and no option,
  environment variable or setting turns one on: `deploy/tt-device-fabric-check.sh` and the broker's own command take no
  argument, and an option is refused with exit 77 before any chip opens. The ids I42, I45, I55, I71, I115, I117 and I124
  record what went. Kept: exit 77 (cannot check) and 78 (hardware
  fault, from an operator's own wrapper, I47), the open-stagger patch (I121),
  `TTDEV_FABRIC_BIN` and `TT_DEVICE_MCP_AUTO_FABRIC` (I119). Where an invariant says "fabric traffic pass" or "the
  pass" it means this check. Reason: a check that sends traffic, runs programs on every chip or opens the chips more
  than once adds device load of its own, and the open already proves the links.
- **I129 — A start after an orderly stop or an update restart, that follows a healthy or in-use device, never resets or power cycles it when its own start check fails.**
  A restart is no cause for a reset of chips that were fine before it. At a start the broker decides, once and before
  it writes a row of its own, from the record I127 reads, whether the device was healthy or in use before the restart:
  the host did not reboot (the saved boot id is this boot's), the record the last broker left is healthy and clean, the last
  broker stopped in an orderly way (its stop signal, SIGTERM from a unit stop or an update restart, or SIGINT, wrote
  `clean-stop.json` holding this boot's id; the start that reaches its startup tasks reads it and then clears it) or the
  updater restarted it (the stamp below: a build from before the row cannot have written one), no fabric-check mark was left in
  flight, the health journal shows a full check pass from this boot, and every row since
  it is on I127's allow-list (a job that ended clean is no doubt; a reset, a hold, a power cycle, a failed or killed job
  and an unknown row are). Where I127 also asks for a fresh updater stamp, this rule does not: a hand restart and a unit
  restart on the same boot are guarded too, and the start is marked an update restart only when the stamp is fresh and
  unspent. A boot, a power cycle and a crash (no orderly-stop row and no update restart, or a cut-off check), a record that is not healthy and
  clean, or a failed or killed job row keep normal recovery (the record shows doubt there): a broker that was killed or
  died left no row, so its start runs the ladder and the escalation as before. The one carry-over is a device already held under the guard: the marker the guarded
  start left on this boot keeps the hold through a later start, crash included, because the hold itself is what the
  marker records and no job ran under it. Any doubt, or an error in the decision, is no guard. The decision is the pure
  function `health/restart_guard.decide`.
  While the guard is on, the broker reads, with no chip opened, host PCI (every expected chip on the bus) and the ARC
  heartbeats (every expected chip advancing) before each step below. A failed startup check, at any stage and the
  fabric pass included, is then a fault of the broker build, not of the chips. Every gate phase, the idle relift and the
  hold-deadline escalation (spec 04 I76) start no reset, no ladder rung, no last-chance sweep and no power cycle request, and the
  power cycle entry point refuses as a backstop for every caller. The device stays held, and nothing lifts the hold
  without a full check that just passed (I78). The broker pages once per hold window with a high
  `restart_guard_hold` event that names the failing check and the build, and logs the same. At the hold's bound (the
  10-minute mark of I76) the full check runs again, through the same startup check with no skip decision and no new
  place where a fabric check runs; a pass lifts the hold, a fail pages again.
  After an update restart the broker also asks the updater to roll the build back (spec 08 I34). The start the rollback
  produces is the previous build's: its own failed check is no longer a fault of the new build, so it is not guarded and
  normal recovery (spec 04 I76 and the ladder before a power cycle) applies. That exemption covers only the first start after the marker: once another broker start row is newer than the marker's `since` (a build from before the guard never clears it), the marker is spent and the start is judged from the record like any other. A plain restart with no update to roll back stays held, with no
  reset, and repeats the page each window. A second restart on the same boot while the device is held under the guard
  keeps it, through a marker (`restart-guard.json`, valid for the boot that wrote it).
  The guard ends for good, and normal recovery is back at once, when a read finds a chip off the bus or a heartbeat
  stopped (or short of the expected count, or a read that cannot run), when the hold closes on a passing full check, and
  on a boot, a power cycle or a start whose record is missing or not green. Every other start keeps today's behaviour.
  No setting turns it on or off.
- **I130 — With the host opted in, a job that is neither yield-at-once nor a verification job starts only after a leftover AICLK cap below stock is lifted, and one line in the job record says so.**
  A cap on the chip clock that nothing cleared (it lives in firmware RAM until a chip reset) makes every later timing a
  wrong number nobody notices. `TT_DEVICE_MCP_PREJOB_CLOCK_LIFT=1` (from `TTDEV_PREJOB_CLOCK_LIFT` in
  `/etc/default/tt-device-broker`, spec 08) arms a step in the job runner, run while the job is still queued, just before
  the dispatch-hold check (01 I18) so that check stays the last step before RUNNING, and a kill during it ends the job
  without a spawn. A job readmitted after a hold runs it again; a read at stock writes nothing. Unset or anything
  but `1`, the step does nothing: no chip call, no line. A yield-at-once job and a verification job (a job that passes a
  fabric_unverified hold, 01 I21) skip it (no read, no write), so nothing delays the check that lifts that hold.
  Each helper call is bounded by 120 s, so the step takes at most 3 x 120 s (the read and two restores). Otherwise it
  reads every chip's AICLK_ARB_MAX (telemetry tag, low 16 bits, MHz) in a bounded helper run by the broker's own
  interpreter (`python -I -m tt_device_mcp.aiclk_cap read`). A chip below the stock clock (1350 MHz, the Blackhole
  value: the step is for Blackhole hosts) carries a cap. When no chip does, nothing more is sent and no line is written,
  except that a chip whose clock could not be read is named in one line (it is never taken for stock). Otherwise the
  helper sends ARC message 0x23 SET_ASIC_HOST_FMAX with args `[0, 1]` (stock clock) to every chip, waits for the
  telemetry, and reads every chip back; a chip still below stock, or not read back, gets one more restore and readback.
  Before the job starts the step writes ONE line to its log, `pre-job: AICLK cap <MHz> found on <n> chips, restored to
  stock 1350 MHz`. A cap still there after the retry starts the job anyway and the line says so (`still capped at <MHz>
  ...`): a job is never started silently capped. A clock that cannot be read at all (no helper, a timeout, an error)
  writes one line saying so, lifts nothing and starts the job. The step never sets a cap (its one message is the
  stock-clock one), starts no fabric check, reset or power action and adds no place where a fabric check runs (I12), and
  writes no other clock, power-limit, PCIe or Vmin setting.
- **I131 — Outside a reset, a chip whose link has trained down to 2.5 GT/s and whose ARC heartbeat stopped is
  contained by the I96 watch like a dropped link.**
  A chip that came back on a slow link with its ARC silent is dead to every reader, and the next reader that opens it can
  turn it into a host machine check. The I96 watch judges it on every tick, and on the first tick after a step ends
  (inside the post-step AER quiet, so before the 90 s settle), whenever no step owns the chips: not while
  `reset_in_flight` (a ladder rung, glx_reset, a bridge reset, a tray re-power and its cooldown), a reset scope is still
  cycling the chips (`scope_seen`, or a reset scope still listed as running after the broker stopped waiting), or a
  recovery step is running (I66). A host power cycle restarts the broker, so
  the watch runs again only after it. A chip lost or fenced is not judged: its readings are placeholders and the off-bus
  rule or the AER stop owns it. Both conditions must hold:
  - **The link is slow.** Read in the root-port config space only, from the port directly above the chip
    (`current_link_speed` in sysfs), never from the chip, and only for a chip whose device id host-pci judges by speed.
    Slow means 2.5 GT/s or lower. An unreadable speed is no evidence.
  - **The ARC heartbeat stopped.** Neither signal reads the chip. With two or more sampler samples of the chip taken
    since the last step ended and within the last three sample intervals, the sampler's ring decides alone: stopped when
    the heartbeat stood still on the last two, or neither of them read it (the sampler's own reads, so the idle chip is
    covered at any time). Older samples are no evidence either way: a ring the sampler stopped filling never reads as a
    stopped heartbeat. With fewer, the tt-kmd
    kernel log decides: a `Failed to send ARC message` or `Failed to set initial power state` line naming the chip's
    address since the latest reset or broker start (the driver's own record, so the window right after a reset, before
    the sampler's samples, is covered too). A heartbeat the sampler sees advancing outweighs any such line. The log is
    read on its own thread, only then, at most every 5 s and bounded by 10 s, so a slow read never delays the tick.

  A chip reset the broker did not start (a job's own `tt-smi -r` or `-glx_reset`) is not a dead chip. It takes the links
  down and brings them back a few at a time, so the every-chip rule below does not cover it, and the sampler reads no
  heartbeat for its whole length. While one runs (`link_guard.resets_running`, I132's process-table scan), a 2.5 GT/s link
  is not judged; after it ends, only samples and kernel lines from after it count, so a second reset right behind the
  first is never judged on the first one's unread samples. The sampler's all-ones reads get the same excuse: no strike,
  no fence, no blackout verdict and no off-bus pick for I94 or I96 while such a reset runs. An AER rise during it is the
  step's own (I86): it corroborates no all-ones read, and the two-sample proof stands. The excuse lasts
  `RESET_EXCUSE_SEC` (180 s; a tray reset takes about 62 s, and tt-smi may wait 130 s for the chips), counted per slow
  link from the first tick it was excused, until the link is back at speed or its heartbeat advances again, and for
  all-ones reads from the first excused sample, until a sample has none. Past it the chip is judged as if
  no reset ran, so a hung reset, resets in a loop, or a process that merely looks like one never turns the watch off.
  The scan runs only while there is such a link, read or AER rise to judge. A chip whose node vanishes from the driver
  is contained as before (I96).

  A 2.5 GT/s link whose heartbeat still advances or is unknown, and a link above 2.5 GT/s but below the speed host-pci
  expects (the speed banked on an earlier passing check on the same port, else the port's own cap, `max_link_speed`
  capped by its target speed when that is honoured), are logged once per episode (`chip_link_slow`, `contained: false`)
  and never contained. A chip above 2.5 GT/s is never contained by this rule, whatever its heartbeat (an ARC still
  starting after a reset, or a box whose links train below the port's cap by design). When both hold the containment is I96's dropped-link path, with its trigger naming the speed and the signal:
  readers stopped, the chip marked lost and PCI-removed, the device held, and the bounded recovery after; only a full
  check with fabric that has just passed lifts the hold (I78). This is the one case where a chip whose heartbeat stopped
  is removed rather than only held (I66). A tick on which every chip meets both conditions contains none: it logs one
  line per episode and leaves the chips to the sampler and the post-job and full-check gate, as I96 does for every chip
  dead, and a whole-tray or all-chips-off drop keeps its direct power cycle. A tick with an AER burst or a vanished
  chip node handles those as I96 and I92 do, with no wait on the scope listing; a slow chip waits for the next tick. The rule adds no place where a fabric
  check runs (I12), no marker file, and no setting.

- **I132 — On a host whose device the broker must not own, the link guard PCI-removes a chip whose link died, and does nothing else to the device.**
  Some hosts hand the device to others (raw access, their own telemetry readers, their own resets), so the broker
  cannot run there, yet a dead chip left on the bus can still turn a reader's access into a host machine-check.
  `tt-device-mcp link-guard` (unit `tt-device-link-guard.service`, installed only by `install.sh --link-guard`,
  spec 08 I1) runs that containment alone. Every `LINK_WATCH_SEC` (1 s) it lists the chips the kernel has and reads,
  for each, the port directly above it, never the chip: Data Link Layer Link Active from the port's own config space
  (`pcie_quiet.port_link_active`) and the link's speed (I131's `link_below_speed`; the chip's device id there is the
  kernel's cached copy). These are requests the port answers itself (I101), unlike the chip-side reads
  `WATCH_DLLLA` and `WATCH_CONFIG_CONFIRM` keep off in the broker's watch. A chip reads dead when the port reports the
  link bit clear, or, as I131 says, when its link trained down to `WATCH_SLOW_LINK_GTS` (2.5 GT/s) or below and its ARC
  heartbeat stopped; with no sampler here, a tt-kmd ARC failure line naming the chip in the kernel log is the only
  sign of that (`KmdArcReads`, as in I131's watch: a read on its own thread at most every `KMD_LOG_READ_SEC` while a link is that
  slow, waited for at most `KMD_LOG_WAIT_SEC`, so a slow journal never stalls the 1 s watch; back to
  `KMD_LOG_LOOKBACK_SEC` before it was first seen so, never before the guard started or the last reset it saw). A slower link with no such line, a link above
  2.5 GT/s and an unreadable speed are no trigger. A chip that reads dead on two ticks in a row, with no reset seen on
  either tick nor just before the write, is removed (a write of `1` to its sysfs `remove`). When every chip whose port
  reports link state reads dead in one tick, that is a host or tray event, not one chip's link: the guard removes none,
  writes one line for the episode, and a chip still dead afterwards needs two more ticks of its own. So a host with
  one watched chip, or the last chip left on the bus, never has a chip removed (as the broker's own rule in I131). A port that does
  not report the link bit is named at start and the chip below it is never removed. Each removal is ONE line in
  `/var/log/tt-device-link-guard/removals.log` (mode 0644, directory 0755), stamped in UTC and Pacific time, naming the
  outcome (`removed`, `remove failed (...)`, or `remove still running after 5 s` when the kernel has not returned),
  the chip's address, its root port, the port's link speed and width, and the trigger. A remove still running is
  never started twice. While any chip reset runs on the host (a process `link_guard.is_reset_argv` names, from the
  process table alone, whoever started it: a tt-smi chip reset as `job_reap.is_chip_reset_argv` reads it, a Galaxy
  tray reset flag on any option word as `ipmi_guard.is_mesh_reset` reads it, so a wrapper given the flag counts and a
  file named for it does not, or an ipmitool BMC UBB reset, any op_mode; an unreadable process table counts as one;
  a process whose program (`link_guard._program`: argv[0], or the script after a launcher or interpreter; inline
  `python -c` code runs argv[0]) resolves under `link_guard.SCRATCH_DIRS` (`/dev/shm`, `/tmp`, `/run/user`) is a
  sandboxed stub and counts only while it, a descendant, or a process of its group or session
  (`job_reap.job_processes`) has a `/dev/tenstorrent` fd open, read from `/proc/<pid>/fd` links alone, an unreadable fd
  directory counting as open; any other, the installed tt-smi waiting on the BMC with no device open included, always
  counts, a bare program name and an unreadable cwd included, and only a path already under those trees is resolved)
  it reads and removes nothing and forgets each chip's last reading, and it watches again on the next tick after the
  last one exits, with no settle except after a bare UBB reset: an ipmitool seen with no other reset running returns
  while the BMC still holds the tray's links down, so nothing is removed for `UBB_RESET_SETTLE_SEC` (90 s) after it
  was last seen. One seen beside a tt-smi or wrapper reset (the ipmitool that `tt-smi -glx_reset` runs) adds no
  settle: the guard resumes on the tick after the last reset process exits. A reset the recheck
  before a remove finds stands it down the same way, so neither tick around it counts. A UBB reset sent from another
  host never shows in this host's process table; a whole-mesh one is covered by the every-chip rule, a tray-mask one
  is not. It takes no device lock and opens no chip,
  and it runs no job, health check, fabric check (I12), reset, ladder rung or power action and writes no marker file.
  It refuses to start (exit 2, which its unit does not restart on) while `tt-device-broker.service` is active, stops
  with exit 2 when it finds one active later (checked every 10 s), and the installer refuses to install it where the
  broker is active or enabled. A remove that fails is retried each tick and logged once until it succeeds. It keeps no
  state on disk: a chip already off the kernel's bus is simply not listed, so a start never fails on one, and a
  restart reads every link afresh. A stop ends the run after the current tick, so a remove under way still gets its
  log line; a remove blocked in the kernel leaves the process unkillable, and the unit's stop then ends at its
  `TimeoutStopSec` with the unit failed. A removed chip stays removed until the host's own team rescans or resets it.

- **I133 — Chips that run mixed firmware bundles are a configuration state, never a device fault: the device stays
  held and nothing is reset, escalated, power cycled or scanned for holders.** The broker reads each chip's bundle off
  the driver (`tt_fw_bundle_ver`, a sysfs file read; a lost or fenced chip is skipped, I66). When they differ,
  `hostpci.mixed_fw_bundles` names it plainly, every group but the largest with its chips' PCI addresses
  (`mixed firmware: 8 chips 19.11.0.0 (0000:01:00.0, ...), 24 chips 19.17.1.0`); the startup preflight warns with
  that line. The validator's device library sees the same state from its side: it takes the first chip it finds as
  the reference and refuses to open the mesh at the first chip on another bundle (`Firmware bundle version mismatch
  for device N: expected X, got Y`), in about a second and before any link is tested. So on both paths (the shipped
  wrapper exits 77 with that line; the broker reads the line from any other failing exit too,
  `fabric.version_mismatch`) the run is could-not-check (`None`), never unhealthy, and its detail leads with the
  chips' line when the driver shows it, then names the chip and both versions. The monitor keeps the validator's
  detail (`fabric_version_mismatch`) until the next fabric run that starts ends without the line (one cut short
  included), logs it each run (`FABRIC-CHECK ...`) and journals `fabric_version_mismatch` (device, first, other,
  chips). While the chips read mixed, or that detail stands, and every expected chip is on the bus, no automatic
  reset, ladder rung, sweep or power cycle starts, so no pre-reset holder scan runs either (a chip that left the bus
  since is a fault of its own and is recovered as usual): the gate, every escalate phase, the hold-deadline
  escalation and the power-cycle request each stop on it (`_hold_blocks`; journal
  `reset_suppressed_version_mismatch`, one log line per distinct detail). The mesh cannot be verified, so the device
  is held unverified and jobs and `tt_device_exec` get what any unverified hold gives them, the gate's verdict
  naming the bundles; the hold's usual re-checks (I48) re-run the check and lift it once a pass verifies. Bringing
  the device back needs every chip flashed to one firmware bundle, done today with the broker stopped (the startup
  gate re-proves the mesh after, I4); an operator may also turn the automatic fabric pass off
  (`TT_DEVICE_MCP_AUTO_FABRIC=0`).
- **I134 — A re-added chip gets the IOMMU mode of the others back.** A host may boot its chips in one IOMMU mode
  (`iommu_group/type`: `identity`, `DMA`, `DMA-FQ`) and move them to another once they are up; a chip that leaves the
  bus and is added again, by a rescan of ours, by tt-smi or by a hot-plug, gets the boot default and the host can no
  longer pin memory for it. The kernel binds the driver within the rescan (`drivers_autoprobe` holds back no hot-added
  PCI device before Linux 6.19), so the mode is set by an unbind, at two moments: right after a PCI rescan or a bridge
  reset of ours, before a process opens the chip, and, for a chip added back in any other way, before every fabric
  check that is about to run, with the readers stopped.
  - The right mode is the one all chips had when this broker last saw them agree (it looks before each rescan of its
    own too); if it never did, the one at least two thirds of the chips have. All in one mode, or no mode known this
    way: nothing is written.
  - Each other chip that is alone in its IOMMU group is unbound from its driver, given that mode and bound again, also
    when the mode write failed (a failed bind is tried once more). No other chip is touched, nothing is reset or
    rebooted, and the lost and fenced marks of other chips stay.
  - A chip that is fenced, does not answer on the bus, whose firmware gives no heartbeat (the bind would wait for it
    past the writer's bound), or is held by a process by the driver's own record of that chip
    (an unreadable record counts as held) is skipped; the other odd chips are still put right. Nothing is tried while
    a reset step runs (tt-smi counts the chips then) or a PCI write is stuck.
  - The chips count as `recovering` (I66) meanwhile, so neither the pollers, the count of the chips (I31) nor the
    dead-chip watch take the unbind for a drop, and no fabric check starts within `REBIND_SETTLE_SEC` (10 s) of a rebind.
  - Each chip is one bounded write of the one-in-flight PCI writer (04 I76). A failure is one log line and one
    `iommu_mode_restore` row (ok, chips, mode, why), and it fails no rung. A write past its
    bound latches PCI-wedged as any other does and fails the rung it ran in. While it is stuck, or when a chip is left
    without its driver, the check fails without opening the chips and recovery goes on.
  - While a chip still differs after the repair, the mesh is never called healthy: the fabric check, which passes or
    fails such a mesh by luck, does not run and gives no verdict, and its detail names each such chip with its mode, the
    mode of the others and why the repair failed. A check that opens no mesh (pre-job, a clean post-job read, the pass
    turned off by I119) compares the modes too and gives the same no verdict. So the gate holds the device
    fabric-unverified (I34) and no job starts. The idle re-check runs every 30 s as for a hugepage 77 (I48) and spends no
    retry (I40); each one tries the repair, then runs the full check. With the pass off it only repairs, and the quick
    check lifts the hold. A read-only pass, the check after a stopped or cut job and the lift of any other hold that
    find the modes differ hold the device the same way, without the reset a failed check would bring.
    An operator's own fabric check that passed (01 I21) lifts nothing while the modes differ, and a DOWN hold stays.
  - No reset and no power cycle is asked for this alone before the 10-min bound, whoever holds the chip; no holder is
    signalled for it. At the bound the usual ladder runs (04 I76): the mesh reset, which takes every chip off the bus and
    so from its holder, then the repair and the full check, repeated while its check window is open; then the
    last-chance sweep, whose check must pass too; only then the power cycle, after which the host sets the modes at boot.
  - A difference the broker cannot judge or cannot repair holds nothing: no mode is known to be the host's (above), or
    the chip shares its IOMMU group. The fabric check judges those chips as they are. Nothing is compared or repaired
    on a host without a fabric check, where no full check could lift the hold.

## Interfaces

**What the main loop consumes.** `server.py` owns the job runner and the gate; it drives the
subsystem through the root:

- `fsm.observe(expected, log, phase=, run_fabric=, recovery=)` — trigger one probe pass, routed
  through the platform's `_verify_device` seam; returns `(healthy, evidence)` and stores the pass
  on `monitor.status()`. The FSM folds in no verdict of its own — classification is the caller's.
- `fsm.on_fault(why, detail=, job=, dirty=)` / `fsm.on_readings(state)` /
  `fsm.on_outcome(outcome)` — the three write paths: a fault (dirty=True: owes the next gate a
  reset attempt; dirty=False: an affirmative hold), a healthy reading (only the healthy direction
  is live), and an escalation outcome. `fsm.note(detail)` rewords an open episode without
  touching state. `latch`/`set_latch` carry the per-episode once-only marks.
- `Recovery.next_stage(Evidence)` / `Recovery.escalate(...)` — the seam into spec 04: the gate
  builds the `Evidence` this pass read, asks the router for the one rung it justifies, fires it
  through `escalate()`, and folds the outcome back via `fsm.on_outcome()`.
- `HealthMonitor.status()` — the last pass, for readers (`/health` internals, telemetry snapshot,
  Recovery); never a fresh probe.
- `device_health_gate(job_log_file, phase=, run_fabric=, force_fabric=, with_recover=)` — the
  decide-and-act cycle itself, public so an external scheduler can drive it (spec 07's
  `pre-step`/`post-step`). `with_recover=False` runs the pass and records the verdict but never
  enters the ladder. Returns `None` and never raises; a caller reads the verdict afterwards from
  `_device_unavailable_for_tenant()`. `_device_health_gate` remains as an alias.
- `_slurm_step_verdict(require_free=)` — the externally-driven step's verdict. *Fit* reuses
  `_device_unavailable_for_tenant()` and `_device_liveness_reason()`, the same predicates queue
  admission reads, so an external driver and a queued job can never disagree about one device.
  *Free* (`require_free=True`, `pre-step` only) applies the reset gate's tenant rule: a holder at
  or above `MIN_TENANT_UID`, or an incomplete scan, is not free (04 I7).
- `/health` (REST, `server._health_payload`) — `status: ok|degraded` (degraded exactly while the
  device is HELD: degraded, refused to tenants, no recovery op running, or an op running inside an
  open hold, I80), `startup_verify` (non-null while that hold is only a startup hold behind a live
  re-adopted job or its startup gate, I76), `fsm_state`, `fsm_why`,
  `held`/`held_since`/`held_reason`/`held_age_sec`, `tenant_job_degraded` (a running tenant job's
  own off-bus reading with no hold open, not a hold, I88), `device_degraded`, queue counts, version.
  `held_reason` and `fsm_why` keep the reason the hold opened with (`held_reason` plus I85's
  bracketed escalation line, which `hold_escalation` gives as fields); the live fields say where it
  stands now, read fresh from sysfs on every call with no device touch: `isolated_chips` (always),
  and where the heartbeat detector and a chip baseline exist, `off_bus` (chips off the PCIe bus now,
  the count the rungs use), `arc_not_ready` (on the bus, heartbeat ENODATA on a bound endpoint
  with a live link and config vendor 0x1e52, 04 I24), `config_unreadable` (heartbeat ENODATA and
  config space unreadable: held, counted off the bus, 04 I24) and `expected_chips`. A chip that is back on the bus leaves `isolated_chips` right after the
  reset or external tray re-power that brought it back, whatever the verify after it
  says. Dropping it never releases the device or clears a hold: only the full gate does (I52).
  The chip-state fields (I66): `reset_in_flight` (this broker's reset op is running),
  `recovering` (a reset step owns the chips: nothing is read and `off_bus`/`arc_not_ready` are the
  last live values), `lost_chips` (confirmed lost, not polled), `off_bus_chips` (the ids behind
  `off_bus`), `hung_chips` (sysfs node present, reading all-ones) and `resetting_chips` (every
  expected chip while `recovering`, else empty).
- `/status` (`tt_device_queue_status`, `server._get_queue_status`) — the device fields beside the
  running and queued rows: `device_busy`, `device_resetting` (a device-op row whose detail starts
  `device reset:` is active, spec 04 I90; false otherwise), `device_degraded` (the same predicate
  tenant admission reads, "" when fit), and `startup_verify` (I76).

**Test monkeypatch seams.** The module globals `server.health_monitor`,
`server.recovery_mechanism`, `server.galaxy_recovery`, `server.per_target_recovery`,
`server.select_recovery`, `server.sampler` are aliases onto the root's members, assigned by
`boot_broker()` and kept solely because the suite monkeypatches them by name. Server-state
accessors flow into the subsystem through the ONE `server._recovery_deps` bag (`RecoveryDeps`, 47
fields) as late-bound lambdas over `server.py` module names, so a monkeypatch of the server
function still governs the subsystem. Three monitor-bound fields (`board_types_provider`,
`glx_board_types_provider`, `journal_skip_once`) are wired by `ServerFsm.boot()` itself — they
read the monitor being built there. `Recovery._verify_device` is the wholesale probe-pass
replacement seam (`patch_recovery("_verify_device", ...)`), returning the legacy evidence dict.

## Structure

This class diagram spans health AND recovery; spec 04 references it from here.

```mermaid
classDiagram
  direction LR

  namespace root {
    class ServerFsm {
      <<root system>>
      state : BOOT | HEALTHY | RECOVERING | DOWN
      record : FsmRecord ~durable, fsync'd per transition~
      boot(deps)  ~constructs everything below~
      observe() select_recovery() resolve_platform()
      on_fault() on_outcome() on_readings() note()
      boot_merge() latch()/set_latch()
    }
    class FsmRecord {
      state why since detail job dirty
    }
    class RecoveryDeps {
      <<one bag of 47 late-bound server accessors>>
    }
  }

  namespace observation {
    class HealthMonitor {
      <<stateful aggregate: runs one probe pass, keeps its state>>
      update(phase, run_fabric, ...) HealthState
      status() HealthState  ~the read~
      expected(present)  ~high-water baseline~
      verify_device_health()  ~the tt-smi snapshot probe body~
      board-type cache · fabric-verdict latch · fabric proc handle
    }
    class HealthState {
      <<frozen result of one pass>>
      observations : tuple~Observation~
      healthy fabric_ok fabric_ran eth_frozen frozen_chips
      as_evidence() / from_evidence()
    }
    class Probes {
      <<stateless probe fns — health/monitors/>>
      heartbeat: read_heartbeats, dead_chips, verdict
      pci: sysfs chip_sample / isolate_chip / AER
      eth: passive heartbeat probe ~armed per host~
      fabric: traffic-pass build/check/classify
      subproc: run_probe ~own session, tracked, killable~
    }
  }

  namespace recovery_policy {
    class Recovery {
      <<abstract PLATFORM POLICY: which rung, which reset argv>>
      next_stage(ev) str
      escalate(phase, ...) outcome
      reset_argv(indices)
      _verify_device() _reset_and_verify_device()
    }
    class GalaxyRecovery {
      -glx_reset · bridge/tray/host rungs · _route ladder
    }
    class PerTargetRecovery {
      tt-smi -r · no ladder above the reset
    }
    class Evidence {
      <<frozen cross-subsystem snapshot next_stage decides on>>
    }
    class Stages {
      <<isolated fire fns — health/recovery/stages/>>
      bridge_reset · smi ioctls
      host_reboot · power_cycle
    }
  }

  namespace execution {
    class RecoveryMechanism {
      <<shared EXECUTOR + durable safety state — one instance for BOTH platforms>>
      reset_with_quiesce() run_scoped()  ~PID-1 scope~
      cooling()  ~600s failed-reset cooldown~
      scope_active() await_foreign_scope()
      auto_recovery_allowed() record/retract ledger
      reset_in_flight · last_reset_*
    }
  }

  class TelemetrySampler {
    <<side consumer — own clock, never status()>>
    ring · strikes · liveness tick
    run() check_for_dead_chips() isolate_dead_chips()
  }

  GalaxyRecovery --|> Recovery
  PerTargetRecovery --|> Recovery
  Recovery --> RecoveryMechanism : executes through
  Recovery --> HealthMonitor : verifies via update()
  Recovery ..> Evidence : next_stage(ev)
  GalaxyRecovery ..> Stages : fires
  HealthMonitor ..> HealthState : update() stores · status() returns
  HealthMonitor ..> Probes : runs
  ServerFsm *-- FsmRecord
  ServerFsm ..> HealthMonitor : boot() builds · observe() triggers
  ServerFsm ..> Recovery : boot() builds both platforms
  ServerFsm ..> RecoveryMechanism : boot() builds
  ServerFsm ..> TelemetrySampler : boot() builds
  TelemetrySampler ..> RecoveryDeps : fsm/server reads + actions, late-bound
```

## Behavior

### Boot flow

`main()` MUST call `boot_broker(probe_platform=True)` before serving: construct the subsystem
(`fsm.boot`), then `resolve_platform()` — declared mode first, else one bounded tt-smi snapshot
(`BOOT_PLATFORM_PROBE_TIMEOUT_SEC`, default 20s) purely to cache board types (I27).
`boot_broker` is idempotent so every entry point (transports, stdio shim, test fixture) may call
it blind. A caller with no device (`probe_platform=False`) gets construction only; the platform
resolves per pass until a later snapshot succeeds.

`run_startup_tasks()` then runs once, before the job runner: re-adopt running scopes, restore the
queued backlog, self-test and arm the eth-heartbeat rung (I28; with a re-adopted job running, the
self-test waits in the startup verify task for the job's end, and the jobs' end time that dates a startup hold's episode is taken before it runs), close any orphaned hold, then
`fsm.boot_merge()` — always closed (I4), with this boot's auto-recovery ledger attribution folded
into `detail` on the boot's first broker start only (a later restart in the same boot was not
caused by that escalation and carries no attribution) — followed by an async startup-health report (sysfs heartbeat only, records what
came back after a reboot and marks dirty if degraded) and the
forced startup gate on every start
(`phase="startup"`, `force_fabric=True`), which queues behind re-adopted jobs and is the only
thing that may lift the `startup_unverified` hold. A per-user daemon (`should_privsep()` false)
skips all of this: it has no re-adopted privsep jobs to protect and no staged fabric validator to
prove the mesh with. It resolves BOOT to HEALTHY and then, still before the job runner exists,
runs one light read-only gate pass (I4) — host PCI, ARC heartbeat and the tt-smi snapshot. That
is about a second on a healthy device; a stalled ARC can stretch the snapshot to its own timeout,
and the socket opens that much later. An unhealthy pass, or one that raises, converts the gate's
dirty mark into a self-heal hold (`off_bus`, not dirty): a dirty per-user device that later reads
healthy routes to `HOLD_FABRIC_UNVERIFIED`, since this shape has no validator to give a fabric
verdict, and that hold is not lifted by default. The self-heal hold is lifted by the idle relift's
read-only re-read once the device reads healthy; a device that stays bad stays held, and past the
stuck-hold ceiling the forced escalation ladder applies (spec 04). A foreign holder makes the
pass skip and the daemon stays HEALTHY, as before: holding on it would leave a `foreign_holder`
hold that nothing lifts short of the stuck-hold escalation, over a device the user may simply have
open themselves. If `fsm.json` loaded an open episode, the daemon keeps it as it is and runs no
pass; a loaded HEALTHY state is probed like a first start.

```mermaid
stateDiagram-v2
  [*] --> BOOT
  BOOT --> RECOVERING : boot_merge — a restart is never trusted healthy
  BOOT --> DOWN : boot_merge adopts an episode already DOWN
  BOOT --> HEALTHY : per-user daemon only — then one light read-only pass
  HEALTHY --> RECOVERING : fault — job exit, sampler, gate hold, per-user start pass
  RECOVERING --> HEALTHY : gate verified healthy / a rung recovered
  RECOVERING --> DOWN : escalation ran and could not help (OUTCOME_TERMINAL)
  DOWN --> HEALTHY : verified healthy
```

The `dirty` bit is a second axis orthogonal to `why`: whether the next gate pass owes this episode
a real reset attempt, versus an affirmative hold the gate placed on purpose. A dirty mark landing
on an existing hold sets `dirty` without replacing the hold's `why`/`detail`, so the relift's
guards keep recognising the hold's own classification.

### Probe passes

`HealthMonitor.update(phase, run_fabric=, force_fabric=, indices=, expected=, log=)` is the ONE
probe-pass implementation; `Recovery._verify_device` is a thin adapter over it. Order and
short-circuit per I9. Each probe returns a tri-state that maps onto an `Observation`
(True→HEALTHY, False→UNHEALTHY, None→SKIPPED):

- **heartbeat** (`health/monitors/heartbeat.py`): the KMD's per-chip ARC counter from sysfs —
  the only liveness signal with zero device touches, and total (the driver always has a value).
  Two samples 0.5s apart; UNHEALTHY on empty sysfs, all-ones (off the bus), a short count against
  `expected`, a chip vanishing mid-probe, or a frozen counter. An over-count against a stale
  high-water mark is healthy. Skipped only where the driver never exposed the attribute
  (`heartbeat_supported()`; `sysfs_absent` and `attr_unreadable`, the counter present but no chip
  answering it, never latch the cache off). A chip whose heartbeat read fails is left out of the
  read but is still enumerated: the verdict names chips listed in sysfs with an unreadable
  heartbeat (`N chip(s) in sysfs, heartbeat unreadable on M`) apart from an empty sysfs, and the
  startup chip-index-to-PCI-address map the bridge rung uses is built from the class nodes
  (`pci.sysfs_chip_ids()`), never from heartbeat reads
  (`tests/test_heartbeat_unreadable.py`).
- **pci/snapshot** (`HealthMonitor.verify_device_health`): read-only `tt-smi -s`; healthy only if
  the snapshot succeeds, ≥ `expected` chips enumerate, and every chip has a board_id and live
  telemetry. Board types are cached from this snapshot — the reset argv must never issue a
  snapshot of its own — and an unidentified snapshot never poisons the cache.
- **eth heartbeat** (`health/monitors/eth.py`): passive read of each active-eth-core firmware
  heartbeat, no traffic pushed. Exit 0 advancing, sentinel 3 frozen, 77/anything-else
  could-not-check; the caller's own timeout expiring is FROZEN evidence, the probe's tighter
  inner timeout is a skip. Self-blocked until the startup self-test arms it (I28). Runs ahead of
  every fabric pass and, once armed, on its own after a clean post-job exit (I30). Prints an
  `eth-links: measured=<n> down=<n> unreadable=<n>` line ahead of its verdict; a measured count
  below the host's high-water mark turns exit 0 into a skip (I28). Delete the baseline file to
  re-baseline a host whose links really changed. Operator override:
  `TT_DEVICE_MCP_ETH_HEARTBEAT_CMD`, judged on exit code alone.
- **fabric** (`health/monitors/fabric.py`): the traffic pass — pushes packets across every
  inter-chip link; the only check that proves the fabric moves data. Exit 0 healthy, 77 no
  verdict (never a reset trigger, I17; its output tail is kept in an incident bundle), non-zero
  unhealthy; a broker-side timeout is unhealthy.
  Operator override: `TT_DEVICE_MCP_FABRIC_CHECK_CMD`, exit code only. The real verdict latches
  on `last_fabric_ok`; a skip never overwrites it.
- **subproc** (`health/monitors/subproc.py`): every traffic/firmware probe runs in its own
  session, tracked for the life of the call so the dead-chip path can kill it — it maps chip
  BARs, and `pci remove` does not revoke a mapping.

No-verdict skips journal once per (kind, reason) per process — a static condition's first skip is
the whole signal.

### The gate: decide-and-act

`device_health_gate(job_log_file, phase=, run_fabric=, force_fabric=, with_recover=)` runs while
the device is idle around a job (`phase` ∈ pre-job / post-job / startup, or an external scheduler's
pre-step / post-step; it labels, never steers). It stays in
`server.py`: it consumes the subsystem through `fsm.observe()` / `escalate()` / `on_outcome()`,
and what remains in it is loop-local policy — hold flavour, journaling, tenant wording. Every
device-touching step serializes on the device-op lock against the reset tool and other gates.
The gate always steers on the Galaxy router (`galaxy_recovery.next_stage`) — the ladder at a job
boundary is one ladder for every host; only the reset argv is platform-resolved, inside the
reset (spec 04).

```mermaid
flowchart TB
  G["device_health_gate<br>phase: pre-job / post-job / startup / pre-step / post-step"] --> FH{"foreign holder<br>uid ≥ 1000?"}
  FH -->|yes| FSKIP["skip untouched — hold unverified,<br>fault=foreign_holder, fsm.note names them"]
  FH -->|no| ND{"/dev/tenstorrent empty?"}
  ND -->|"yes, baseline expects chips"| ALLOFF["all chips off bus →<br>mark dirty (heartbeat), HOLD"]
  ND -->|"yes, never had chips"| NSKIP["skip, no hold"]
  ND -->|no| HC{"health checks enabled?<br>(TT_DEVICE_MCP_HEALTH_CHECK)"}
  HC -->|"0 — off"| HSKIP["skip, no hold — a host that will<br>never verify must not hold forever"]
  HC -->|on| LOCK["acquire _device_op lock<br>(serialized vs reset tool + other gates)"]
  LOCK --> PROBE["HealthMonitor.update — gentlest first, short-circuit:<br>ARC heartbeat → tt-smi snapshot → passive eth heartbeat →<br>fabric traffic pass (post-job / startup / ladder only —<br>NEVER pre-job: ~45-100s on a submitter's clock)"]
  PROBE --> JRN["journal gate event + chips + AER;<br>capture incident bundle if unhealthy or dirty"]
  JRN --> WR{"with_recover?"}
  WR -->|"false"| RO["read-only: log + health_event gate_read_only;<br>if unhealthy, mark dirty why=probe_unhealthy —<br>no rung fired, fabric never forced (I29)"]
  WR -->|"true"| RETIRE{"healthy + runtime fault reported<br>+ fabric verdict OK?"}
  RETIRE -->|"streak ≤ 3"| RET["retire the runtime fault<br>(fabric pass is authoritative)"]
  RETIRE -->|"recurred > 3× fast"| NORET["refuse retire — let it escalate to reset"]
  WR -->|"true"| EV["build Evidence → GalaxyRecovery.next_stage (_route)<br>(gate always steers on the Galaxy router;<br>reset argv resolved per-platform inside the reset)"]
  EV --> R1{{"_route decision"}}
  R1 -->|RELEASE| REL["clear dirty verified=True →<br>fsm episode closes → HEALTHY"]
  R1 -->|HOLD_FABRIC_UNVERIFIED| HFU["fabric ran, no verdict (77) —<br>hold fabric-unverified, no reset below the 10-min bound (04 I76)"]
  R1 -->|"WAIT · eth frozen"| HEF["hold, lift needs advancing eth heartbeat<br>(the idle relift resets a confirmed freeze<br>after the CPLD dump, I56)"]
  R1 -->|"WAIT · cooling"| CW["failed reset < 600s ago — sit out cooldown"]
  R1 -->|"action rung"| GONE["gone-chip detect (opt-in): 2-sample confirm →<br>queue for bridge reset; re-read off_bus + scope_active"]
  GONE --> R2{{"re-route"}}
  R2 -->|BRIDGE_RESET| BR["per-chip SBR via parent bridge ×3 + rescan<br>+ full re-verify"]
  BR -->|recovered| REL
  BR -->|not| R3{{"re-route"}}
  R2 -->|BELOW_FLOOR| BFH
  R3 -->|BELOW_FLOOR| BFH["below-floor hold (no tray rung, 04 I23):<br>whole-tray power cycle,<br>or the ladder at the 10-min bound"]
  R2 -->|"SMI_RESET / DEFER"| RS
  R3 -->|"SMI_RESET / DEFER"| RS["_reset_and_verify_device:<br>adopt foreign PID-1 scope, or quiesce pollers →<br>systemd-run scoped reset → PCI rescan if a chip is missing → restore"]
  RS --> VER["verify + post-reset fabric-77 retries<br>(persistent 77 = NOT recovered)"]
  VER -->|healthy| REL
  VER -->|not| R4{{"re-route with off_bus_before,<br>reset_exit_nonzero"}}
  R4 -->|BLOCKED| PCR["cold rung needed, not opted in —<br>loud power-cycle-required event, keep holding"]
  R4 -->|"HOST_REBOOT / POWER_CYCLE"| GOV{"live guards: tenant scan<br>(incomplete = tenant) +<br>durable ledger rate limit"}
  GOV -->|allowed| FIRE["fsync ledger entry FIRST →<br>fire systemctl reboot / ipmitool power cycle<br>(box goes down; next boot attributes itself)"]
  GOV -->|denied| DEN["journal auto_recovery_denied, hold"]
  R4 -->|WAIT| FLAGGED["stays flagged — tenants held or refused;<br>episode stands for relift / watchdog / next gate"]
```

Normative points the diagram compresses:

- The gate reads the FSM's coming-in state once per pass (`dirty`, reason, job) and never
  re-derives it mid-pass.
- `full` (run the fabric pass) is `with_recover and not kill_reset and (held_unproven or ((not
  pre-job) and (dirty or force_fabric or (run_fabric and stale) or post_reset_debt)))` — I12, I29;
  `held_unproven` is pre-job on a dirty hold whose lift I78 would refuse, once the 1G hugepages
  exist (I12's one exception), and not while the hold's exit-0 mesh reset that failed its full check
  still has its reset backoff standing (the failed verdict stands, no pass runs); a failed job that ended in a clean software exit clears
  `force_fabric` first when every I36 condition holds. A clean post-job or post-step exit pays no fabric pass;
  when the eth rung is armed it pays the passive eth read instead (~1s, the read bounded at 10s),
  and the fabric pass only if that read reached no verdict (I30). A read-only pass never pays
  regardless of phase, dirty, or force_fabric.
- Every pass journals a durable `gate` event with the full evidence dict; an unhealthy-or-dirty
  pass freezes an incident bundle (trace ring, last reset/fabric output, kernel evidence) while
  it still exists.
- `with_recover=False` returns at the verdict: after the durable `gate` event and the incident
  bundle, before the first `next_stage`. Such a pass writes the FSM (a fault is a fault whoever
  drove the pass) and touches the device only through the probes it already ran.
- The eth-freeze kill switch is folded into the Evidence by the gate (`state.eth_frozen and
  _eth_freeze_holds()`), so with the hold off a frozen core falls to the ordinary unhealthy
  ladder; the hold's flavour and wording are the gate's either way.
- Everything past `next_stage` — floors, rungs, cooldown arithmetic, ledgers, host escalation —
  is spec 04; the gate's obligations at the seam are: build honest Evidence, fire only the rung
  the router named, fold every outcome into `fsm.on_outcome()`, and journal every suppression.

### Post-job clock check

The runtime raises a chip's AI clock when it opens the device (Blackhole 1350 MHz, Wormhole
1000) and lowers it only on a clean close (Blackhole 800, Wormhole 500). A job that dies
without closing leaves its chips at the busy clock until something opens and closes them again.

- After a job that did not complete with exit 0, once the post-job gate has run, the runner
  reads each chip's `tt_aiclk` from sysfs (no device access) and, if any chip reads above
  `IDLE_AICLK_MAX_MHZ` (800), journals one
  `aiclk_busy_after_job` event and writes one line to the job's log.
- The record names what left the clock busy. It carries the read taken at the job's end, before
  the gate (`at_job_end`: `busy`, `idle`, or `not_read` when the runner skipped it), and how the
  gate's own fabric pass ended if one returned during this gate (`gate_fabric`: `pass`, `fail`,
  `skipped`, `killed` by dead-chip isolation (I82), or `none`). Only a chip already busy at the
  job's end blames the job (`cause` `job`: "the job did not close the device"). A job that ended
  on idle clocks did close it: the gate raised the clock after it, most often a fabric pass that
  opened the mesh and was killed mid-run, so `cause` is `gate_fabric_check` (or `post_job_gate`
  when no fabric pass returned), never the job. With no read at the job's end, `cause` is
  `unknown`. Attribution only: the gate's steps, order and verdicts do not depend on it.
- A read above `AICLK_READ_MAX_MHZ` (5000; no chip clocks near it) is not a clock and is left out,
  like an unreadable one. 0xFFFFFFFF is what an off-bus chip returns: that chip did not stay open,
  it left the bus. It is neither recorded as busy nor billed the I69 reset; the off-bus detectors
  (the telemetry dead-chip sample and the gate's heartbeat monitor, both reading all-ones) give it
  its own fault-class path. A real busy chip beside it still counts, and the count and max name
  only the plausible reads.
- The same read, taken at the job's end before the gate, makes a busy chip owe the I69 reset: the
  job died with the device open, so the gate resets first and then runs the full check.
- The record itself adds no device work and no time between jobs, and it never makes a
  device dirty. Lowering the clock needs a device open and close, which is the fabric pass's
  job (forced post-job on any non-success) or an operator's.

### Degraded hold & relift

A held device is refused to tenants, surfaced on `/health` (`status: degraded` exactly while
held with no broker op running), given one synthetic HOLD row and one durable
`device_held`/`device_released` pair per episode. Which `why` a hold carries decides what may
lift it:

- `SELFHEAL_WHYS = {eth_frozen, off_bus}` — the idle relift re-verifies read-only (I21); an
  `off_bus` lift then also passes the full gate, fabric included (I52).
- `fabric_unverified` — only a real healthy fabric verdict lifts; the perturbing retry is the
  opt-in fabric relift (I22), on by default when the hold's only cause is a 77 (I34), which is
  not escalated to a reset below the 10-min bound (spec 04 I76).
- `GENERIC_ESCALATE_WHYS = {gate_error, foreign_holder, startup_unverified}` — no read-only
  story: enum+ARC prove nothing these were placed for, so they never lift on a read; past the
  ceiling they escalate to the gate's own ladder (`TT_DEVICE_MCP_GENERIC_HOLD_ESCALATE`, on by
  default) instead of standing until a broker restart.

The relift runs from the sampler's clock as a detached task (never inline — a 60s eth read would
blind the dead-chip tripwire). Escalation from the relift and the forced watchdog goes through
the module-global Galaxy instance deliberately: the idle ladders apply on every platform (the
reset argv is re-derived per platform inside the reset), while a per-target host's own
`escalate()` reports WAITING forever. The forced hold-deadline escalation (I23) is the mechanical
guarantee that a hold always terminates: past the ceiling a tenant-free held box gets the
gentlest-first ladder forced past the fail-closed defers, keeping only the never-double-reset
scope guard, a real readable tenant, and the host rungs' rate limiter.

### The eth/fabric-wedge signature

The signature to recognise: ARC heartbeat HEALTHY on every chip while `tt-smi -s` and the fabric
traffic pass both time out. The first two readings contradict the second pair, and that
contradiction IS the eth/fabric wedge — heartbeat and snapshot both score a wedged mesh as fine.
The broker holds at `fsm_why=eth_frozen` (or `fabric_unverified`) and will not reset itself while
0 chips are off the bus — below the mass-drop floor — and the self-heal relift cannot lift it,
because the read that would clear the hold is the read that is wedged. An operator reset of the
mesh is therefore verified with the eth read and the fabric pass (spec 04 I13): it releases only on
a real `fabric: OK`, a failing pass leaves the mesh dirty (`reset_unhealthy`,
`why=operator_reset_unhealthy`), and a pass that still
cannot reach a verdict holds `fabric_unverified` (`reset_unverified`) with the reported fault kept.
Where no fabric check is installed the reset can only verify heartbeat + snapshot, the pair blind to
this fault, so there `reset_complete`/`health_ok: true` is not proof of recovery; only a later
gate's real `fabric: OK` (or a passing job) is. The hold model, not the reset procedure, is this
spec's contract; the reset path is spec 04.

## Per-user health

The per-user daemon runs the gate, including one light read-only pass at start (I4). The
snapshot, heartbeat and PCI presence probes all work unprivileged wherever the device nodes are
granted.

The eth-heartbeat pre-read and the fabric validator are staged by the system installer only, so a
per-user daemon has neither: preflight warns and the gate runs without them. A reset leaves the
device dirty, and a dirty multi-chip host with no fabric verdict routes to
`HOLD_FABRIC_UNVERIFIED` (spec 04), so an unproven mesh holds rather than admitting tenants.

Its ladder is whatever platform and privilege leave it (spec 04 I17). Root-bound rungs read OFF in
the boot rung inventory and `not_applicable` in metrics, never `blocked`.

The reset gate is not relaxed here. Where tt-kmd publishes its holder record the scan answers
completely without privilege (spec 04 I6); where it does not, the scan falls back to the fd walk,
reads incomplete, and fails closed — no automatic reset. Either way a visible foreign holder
refuses.

## Design decisions

- **ServerFsm is the root.** The durable record (which state, the closed-enum reason, the episode
  clock) and the object graph have one owner; `boot()` constructs the subsystem in the BOOT state
  because the singletons' state — fabric latch, cooldown, ledger — must outlive any one gate call
  (I1). The gate stays in `server.py` because what it adds is main-loop policy, not health logic.
- **The sampler reads raw sysfs on its own clock** because `status()` is the last gate pass,
  minutes stale by design (the gate runs at job boundaries, not on a cadence), and the gate can
  itself be the casualty: a host was lost with the gate stuck inside a fabric check holding the
  device lock — the chip died 17 seconds into a traffic pass, and nothing looked at the device
  again until the machine was gone. The tripwire must be beholden to nothing it might be waiting
  on, including the device lock (I19).
- **`startup_unverified` until the first pass** because sysfs reads perfectly healthy across a
  wedged ethernet link: nothing available at `boot_merge` time is proof the mesh is fit, so a
  restart closes the door and only the forced startup gate — the one caller of the fabric pass on
  broker start — opens it. `/health` reports `fsm_state: recovering, fsm_why: startup_unverified`
  until then, by contract. In the health journal the fresh hold is a `startup_fabric_hold` row,
  closed by exactly one `startup_fabric_released` row (`prior_why`, `prior_detail`, `held_s`, and
  `fabric`: this release's own fabric verdict, I78) on
  whichever path next reaches HEALTHY — normally the startup gate itself, with
  `prior_why: startup_unverified`; another value means the hold turned into that fault before it
  lifted. This pair is separate from `device_held`/`device_released`, which is written only once a
  tenant is refused. The release hook is in memory, so a restart settles the pair from the journal:
  a hold still open whose episode `boot_merge` carried over gets its release re-armed and no second
  hold row (whatever fault it has turned into); a hold still open under a fresh episode is closed
  first (`prior_why: closed on broker start`; `prior_detail` says how it ended and `fabric` is
  `{result: none}`, since no check proved that close), then the fresh hold is written. A carried-over
  fault episode with no open hold (a broker power cycle, a host crash) gets no hold row, since its
  own rows opened it, but the path that lifts it writes one `startup_fabric_released` with
  `carried_over: true` and `episode_since` (the episode's `since`; `held_s` runs from it): without
  it the episode's end shows only as a verified `device_dirty_cleared`, and a reader timing
  recovery runs it into the next episode. A restart before the lift re-arms it with no second row,
  and a startup check that fails (fabric included) writes none: the device stays held. Otherwise
  `held_s` is the hold's own length, measured from its `startup_fabric_hold` row on every path
  that closes it. A stale hold closed on broker
  start runs to the first row after it that shows the door reopened (a verified
  `device_dirty_cleared`, or a `device_released` that is not an older broker's
  `why: closed on broker start` bookkeeping), and to the restart only when the journal shows none.
- **A carried-over `device_held` is released only after the startup gate.** A `device_held` the
  last broker died holding is closed on start by a `device_hold_orphan_closed` row (`reason`,
  `held_s`), never by `device_released`: readers time recovery from `device_released`, and nothing
  has checked the device yet. Its `device_released` (`held_since`, `held_s` from the original hold,
  `prior_why`) is written once the device next reaches HEALTHY, which after a start needs the full
  check with a passing fabric pass (04 I32), run after the hugepages are ready (I33). A restart
  before then carries the same hold over with no second close row. A tenant refused first opens
  this broker's own `device_held` with `carried_from` naming the original hold, and that hold's
  release is the only one. A carried-over fault episode (an `eth_frozen` persisted across a reboot)
  writes no `startup_fabric_hold`, but the door is still shut: the FSM is not HEALTHY, so every
  tenant is refused, and `held: false` on `/health` during the startup gate only means the gate's
  own broker op is in flight.
- **The fabric pass is billed to nobody.** It is both the authoritative check and the heaviest
  perturbation the broker aims at the mesh (a host was lost with one in flight), so it runs where
  it costs no submitter and no healthy silicon: post-job on failure (not after a clean software
  exit whose quick checks pass, I36), post-job on a clean exit
  whose eth read reached no verdict (I30), startup, ladder, stale-window — never pre-job (I12;
  the one exception is a held, dirty device whose lift I78 would refuse),
  never on a frozen core (I9), never as a relift default (I22).
- **Asymmetric error costs** (`health.core.Verdict`): a needless reset of an idle device costs
  ~60s; a missed wedge costs everyone on the box. So a broken check is UNHEALTHY, not
  inconclusive — but the reset it triggers is single, serialized, quiesced, and never over a
  tenant (I13).
- **Expected is a ratchet** because every prior check took the bar from the survivors, and a
  24-of-32 box verified 24/24 and reported healthy for hours (I11).

## Test anchors

| Claim | Anchors (pytest node ids) |
|---|---|
| I2 | `tests/test_boot_platform.py::test_importing_the_server_never_touches_the_device` |
| I3 | `tests/test_fsm.py::test_survives_restart`, `tests/test_fsm.py::test_dirty_survives_restart`, `tests/test_state_paths.py::test_fsm_survives_restart_at_the_per_user_default_health_dir` |
| I4 | `tests/test_fsm.py::test_boot_with_no_open_episode_starts_closed`, `tests/test_fsm.py::test_boot_open_episode_is_adopted`, `tests/test_fsm.py::test_terminal_episode_survives_boot_merge`, `tests/test_fsm.py::test_boot_sentinel_is_not_an_open_episode`, `tests/test_readopt.py::test_a_per_user_restart_from_a_saved_healthy_state_probes_again`, `tests/test_readopt.py::test_a_per_user_daemon_start_on_a_bad_device_stays_recovering`, `tests/test_readopt.py::test_a_per_user_daemon_start_beside_a_holder_stays_healthy`, `tests/test_readopt.py::test_a_failed_per_user_start_reopens_once_the_device_reads_healthy`, `tests/test_readopt.py::test_a_per_user_restart_keeps_a_loaded_open_episode`, `tests/test_readopt.py::test_a_per_user_start_probe_that_raises_holds_the_device`, `tests/test_readopt.py::test_the_privsep_broker_start_does_not_run_the_per_user_probe`, `tests/test_fsm.py::test_boot_merge_attributes_the_escalation_only_on_the_boots_first_broker_start`, `tests/test_device_safety.py::test_a_restart_later_in_the_boot_does_not_blame_the_boots_power_cycle`, `tests/test_device_safety.py::test_a_stale_startup_hold_is_closed_with_the_time_it_was_really_held`, `tests/test_device_safety.py::test_a_stale_startup_hold_with_no_lift_in_the_journal_runs_to_the_restart`, `tests/test_device_safety.py::test_the_startup_release_measures_held_s_from_the_hold_row`, `tests/test_device_safety.py::test_an_orphaned_hold_is_released_only_after_the_startup_gate_passes`, `tests/test_device_safety.py::test_a_restart_before_the_gate_carries_the_orphaned_hold_without_a_second_row`, `tests/test_device_safety.py::test_a_tenant_refused_before_the_gate_takes_over_the_carried_hold`, `tests/test_device_safety.py::test_a_persisted_eth_frozen_hold_dispatches_nothing_until_the_startup_fabric_pass`, `tests/test_recent_jobs.py::test_a_hold_the_last_broker_died_holding_gets_a_row`, `tests/test_device_safety.py::test_a_carried_over_episode_lifted_by_the_startup_gate_writes_one_release`, `tests/test_device_safety.py::test_a_carried_over_episode_stays_held_with_no_release_when_the_startup_check_fails`, `tests/test_device_safety.py::test_a_restart_before_a_carried_over_episode_lifts_writes_one_release` |
| I5 | `tests/test_fsm.py::test_an_unknown_why_on_disk_clamps_on_load` |
| I6 | `tests/test_fsm.py::test_cross_boot_load_voids_job_but_keeps_device_facts`, `tests/test_fsm.py::test_a_dirty_mark_survives_a_cross_boot_load`, `tests/test_fsm.py::test_a_file_with_no_boot_id_is_treated_as_cross_boot`, `tests/test_fsm.py::test_same_boot_restart_keeps_job_and_dirty` |
| I3/I5 robustness | `tests/test_fsm.py::test_a_wrong_shape_file_degrades_to_boot_not_a_crash`, `tests/test_fsm.py::test_malformed_field_types_degrade_to_boot_not_a_crash`, `tests/test_device_safety.py::test_a_malformed_field_on_disk_never_poisons_the_gate` |
| I7 | `tests/test_fsm.py::test_waiting_outcome_never_transitions`, `tests/test_device_safety.py::test_a_per_target_gate_pass_never_reaches_down` |
| I8 | `tests/test_health_core.py::test_healthstate_any_unhealthy_is_unhealthy`, `tests/test_health_core.py::test_healthstate_skipped_never_heals` |
| I9 | `tests/test_monitor.py::test_update_short_circuits_on_an_unhealthy_snapshot`, `tests/test_monitor.py::test_update_never_runs_the_fabric_pass_after_a_frozen_eth_core`, `tests/test_monitor.py::test_update_still_runs_the_fabric_pass_when_eth_is_skipped`, `tests/test_device_safety.py::test_a_frozen_eth_core_skips_the_traffic_probe` |
| I9 host PCI leads the pass, and skips where the bus shows no chip | `tests/test_monitor.py::test_update_logs_and_sets_device_op_detail_per_probe`, `tests/test_hostpci.py::test_a_bus_with_no_tenstorrent_function_has_no_opinion` |
| I9 host PCI: unbound driver and unassigned BAR are both UNHEALTHY, reported together | `tests/test_hostpci.py::test_a_chip_bound_to_another_driver_is_unhealthy`, `::test_a_chip_with_no_driver_at_all_is_named`, `::test_an_implemented_but_unplaced_bar_is_unhealthy`, `::test_both_faults_are_reported_together` |
| I9 host PCI: a link that reads down (speed Unknown or width 63) is UNHEALTHY; an unreadable attribute is not | `tests/test_hostpci.py::test_a_link_that_reads_down_fails_the_verdict`, `::test_a_down_link_is_reported_down_not_degraded`, `::test_a_link_with_no_readable_reading_or_cap_is_no_evidence` |
| I9 host PCI: a live link below the lower of both ends' caps is UNHEALTHY; x1 by design is not | `tests/test_hostpci.py::test_a_link_x1_by_design_is_healthy`, `::test_a_link_below_the_lower_cap_fails_the_verdict`, `::test_an_unreadable_port_cap_leaves_the_endpoint_cap` |
| I9 host PCI: expected speed honours the port's own Target Link Speed (a Gen4 cap, never one below 16 GT/s); below it fails, unreadable is no evidence, a changed cap replaces the mark | `tests/test_hostpci.py::test_a_gen4_capped_port_with_a_gen4_link_is_healthy`, `::test_a_link_below_the_gen4_cap_fails`, `::test_a_target_below_the_gen4_floor_is_no_cap`, `::test_an_uncapped_or_unreadable_target_leaves_gen4_failing`, `::test_a_dead_port_reads_no_target`, `::test_a_new_cap_resets_the_banked_mark`, `::test_the_capability_walk_passes_one_that_is_not_pci_express_and_a_short_read_is_no_evidence` |
| I9 host PCI: speed judged only for listed device ids, width always | `tests/test_hostpci.py::test_speed_is_judged_only_where_it_cannot_drop_on_its_own`, `::test_width_is_judged_on_a_device_whose_speed_is_not` |
| I9 host PCI link bank: banked on a pass, ratchets up, keyed to its link, unreadable is empty | `tests/test_hostpci.py::test_a_passing_check_banks_each_link_and_a_later_drop_below_it_fails`, `::test_the_bank_only_ratchets_up`, `::test_a_mark_taken_on_another_link_is_replaced_not_judged`, `::test_an_unreadable_bank_is_no_evidence_and_is_rewritten`, `::test_the_bank_is_not_rewritten_when_nothing_changed` |
| I9 host PCI: a degraded link holds and never releases | `tests/test_eth_timeout_retry.py::test_a_degraded_pcie_link_holds_and_never_releases` |
| I9 host PCI BAR rule: an unimplemented BAR is not an unplaced one | `tests/test_hostpci.py::test_an_unimplemented_bar_is_not_an_unplaced_one`, `::test_an_unreadable_resource_file_is_not_a_fault`, `::test_malformed_resource_lines_do_not_raise` |
| I9 host PCI evidence never alerts (AER, bridge AER, IOMMU) | `tests/test_hostpci.py::test_aer_counters_are_evidence_and_never_a_verdict`, `::test_upstream_bridge_aer_is_recorded`, `::test_the_iommu_mode_is_recorded_but_never_alerts` |
| I9 host PCI opens no device | `tests/test_hostpci.py::test_the_probe_opens_no_device` |
| I9 version floors: element-wise compare, warn-only, no spawn | `tests/test_hostpci.py::TestVersionFloors::test_dotted_versions_compare_element_wise_not_as_strings`, `::test_firmware_below_the_floor_warns_once_naming_the_eth_consequence`, `::test_an_unreadable_version_is_not_a_violation`, `::test_the_floors_never_spawn_anything` |
| I9 host PCI and the firmware read against real hardware | `tests/test_device_hardware.py::test_the_host_pci_probe_reads_the_real_bus`, `::test_the_real_firmware_bundle_versions_are_readable` |
| I9 AER totals do not double-count the kernel's own TOTAL_ERR line | `tests/test_device_safety.py::test_sum_aer_does_not_double_count_the_kernels_own_total` |
| I10 | `tests/test_monitor.py::test_status_never_blocks_before_the_first_update`, `tests/test_monitor.py::test_update_overwrites_readings` |
| I11 | `tests/test_device_safety.py::test_a_mesh_that_lost_chips_does_not_lower_its_own_bar`, `tests/test_device_safety.py::test_expected_chip_count_survives_an_unreadable_baseline`, `tests/test_device_safety.py::test_an_unreadable_baseline_with_no_chips_present_is_not_read_as_device_less`, `tests/test_device_safety.py::test_a_host_with_no_baseline_and_no_chips_stays_device_less` |
| I12 | `tests/test_device_safety.py::test_the_pre_job_gate_never_runs_the_slow_fabric_pass`, `tests/test_device_safety.py::test_a_clean_job_does_not_pay_for_a_fabric_pass`, `tests/test_device_safety.py::test_a_failed_job_forces_a_fabric_pass_even_inside_the_quiet_window`, `tests/test_device_safety.py::test_gate_fabric_pass_respects_the_stale_interval[540-False]`, `tests/test_device_safety.py::test_gate_fabric_pass_respects_the_stale_interval[660-True]`, `tests/test_device_safety.py::test_fabric_interval_defaults_to_twenty_minutes`, `tests/test_reset.py::test_an_operator_reset_on_a_mesh_releases_only_on_a_fabric_pass`, `tests/test_hold_lift_gate.py::test_a_dirty_hold_with_no_fresh_pass_runs_the_full_check_pre_job`, `tests/test_hold_lift_gate.py::test_a_dirty_hold_with_a_fresh_pass_pays_no_fabric_pass_pre_job`, `tests/test_hold_lift_gate.py::test_a_healthy_mesh_pays_no_fabric_pass_pre_job`, `tests/test_hold_lift_gate.py::test_the_pre_job_full_check_waits_for_hugepages` |
| I13 | `tests/test_readopt.py::test_startup_hold_names_the_foreign_holder_blocking_the_verify`, `tests/test_device_safety.py::test_governor_never_reboots_over_a_tenant`, `tests/test_device_safety.py::test_stuck_hold_escalation_holds_under_a_foreign_tenant`, `tests/test_device_safety.py::test_the_gate_skips_over_a_scoped_service_account_holder` |
| I14 | `tests/test_device_safety.py::test_an_empty_dev_dir_on_a_host_that_expects_chips_holds_not_releases`, `tests/test_device_safety.py::test_a_device_less_host_never_reads_an_empty_sysfs_as_a_drop` |
| I15 | `tests/test_device_safety.py::test_an_unverified_clear_holds_the_device`, `tests/test_device_safety.py::test_a_gate_that_errored_holds`, `tests/test_device_safety.py::test_a_clean_device_is_not_held_by_an_unverified_clear`, `tests/test_device_safety.py::test_a_dirty_flag_dropped_without_a_check_leaves_a_durable_trace`, `tests/test_device_safety.py::test_a_verified_clear_names_itself_and_records_it_was_verified` |
| I16 | `tests/test_device_safety.py::test_a_frozen_eth_verdict_is_held_not_reset`, `tests/test_device_safety.py::test_a_frozen_eth_verdict_holds_the_door_even_when_not_pre_dirty`, `tests/test_device_safety.py::test_frozen_eth_reset_needs_both_kill_switches`, `tests/test_device_safety.py::test_eth_heartbeat_hang_reads_as_frozen_not_skipped` |
| I16 (a reader killed on its timeout is reaped within the caller's bound) | `tests/test_eth_probe.py::test_run_probe_reaps_its_timed_out_child_before_returning`, `tests/test_eth_link_baseline.py::test_the_eth_read_reaps_its_killed_reader_within_the_outer_bound` |
| I17 | `tests/test_device_safety.py::test_dirty_device_is_not_reset_when_the_fabric_cannot_be_checked`, `tests/test_device_safety.py::test_an_unverified_fabric_is_never_recorded_as_verified_healthy`, `tests/test_fabric_probe.py::test_fabric_classification[77-cannot check-None]`, `tests/test_fabric_check_reason.py::test_first_reason_prefers_the_cause_over_the_terminate_banner`, `tests/test_fabric_check_reason.py::test_builtin_path_skip_detail_names_the_cause`, `tests/test_fabric_check_reason.py::test_override_path_reason_names_the_cause`, `tests/test_fabric_check_reason.py::test_wrapper_failed_open_final_line_keeps_the_tools_first_error_line`, `tests/test_startup_fabric_hugepages.py::test_override_reason_finds_the_cause`, `tests/test_startup_fabric_hugepages.py::test_a_77_run_keeps_its_stderr_tail_and_exit_code_in_an_incident_bundle` |
| I18 | `tests/test_device_safety.py::test_a_healthy_device_is_not_reset_just_because_a_job_timed_out`, `tests/test_device_safety.py::test_a_runtime_reported_fault_holds_the_device` |
| I19 | `tests/test_device_safety.py::test_a_dead_chip_is_isolated_without_waiting_for_the_device_lock`, `tests/test_device_safety.py::test_a_chip_dead_on_two_consecutive_samples_is_isolated`, `tests/test_device_safety.py::test_a_transient_all_ones_does_not_amputate_a_chip`, `tests/test_device_safety.py::test_a_reset_in_flight_must_not_look_like_dead_chips`, `tests/test_device_safety.py::test_a_reset_that_outlives_our_wait_still_shields_its_chips`, `tests/test_device_safety.py::test_every_chip_at_once_is_a_global_event_not_32_dead_chips`, `tests/test_device_safety.py::test_a_dead_chip_kills_the_processes_that_still_map_it` |
| I19 (the release wait follows the remove and the kill and ends when the killed holders let go; one gone costs one scan; one still holding at the bound is named and the device stays dirty; the wait is bounded; the device is dirty and resets are fenced before the wait; the wait runs off the sampler loop) | `tests/test_holder_release_wait.py::test_the_release_wait_follows_the_remove_and_kill_and_ends_when_the_holder_lets_go`, `tests/test_holder_release_wait.py::test_a_dead_chip_whose_killed_holders_are_gone_costs_one_scan`, `tests/test_holder_release_wait.py::test_a_killed_holder_still_holding_at_the_bound_goes_on_to_removal_and_a_dirty_hold`, `tests/test_holder_release_wait.py::test_the_device_is_held_before_the_release_wait_starts`, `tests/test_holder_release_wait.py::test_the_release_wait_runs_off_the_sampler_loop` |
| I20 | `tests/test_device_safety.py::test_watchdog_ping_gates_on_sampler_liveness` |
| I21 | `tests/test_device_safety.py::test_idle_relift_lifts_a_self_healed_hold`, `tests/test_device_safety.py::test_idle_relift_lifts_an_off_bus_floor_hold_without_the_eth_reader`, `tests/test_device_safety.py::test_idle_relift_still_holds_an_off_bus_hold_whose_eth_is_frozen`, `tests/test_device_safety.py::test_idle_relift_holds_an_off_bus_hold_while_the_fabric_is_unhealthy`, `tests/test_device_safety.py::test_idle_relift_holds_when_eth_read_is_inconclusive`, `tests/test_device_safety.py::test_idle_relift_holds_a_still_frozen_eth_core`, `tests/test_device_safety.py::test_idle_relift_holds_a_still_off_bus_chip_without_resetting`, `tests/test_device_safety.py::test_idle_relift_bails_if_a_chip_drops_during_the_verify`, `tests/test_device_safety.py::test_idle_relift_bails_on_a_re_dirtied_hold`, `tests/test_device_safety.py::test_idle_relift_is_rate_limited`, `tests/test_device_safety.py::test_maybe_spawn_idle_relift_gates_and_single_flights`, `tests/test_device_safety.py::test_idle_relift_ignores_a_non_self_heal_hold` |
| I22 | `tests/test_device_safety.py::test_fabric_relift_is_off_by_default`, `tests/test_device_safety.py::test_idle_relift_lifts_a_fabric_unverified_hold_when_fabric_reverifies`, `tests/test_device_safety.py::test_idle_relift_holds_a_fabric_unverified_hold_when_the_check_still_cannot_run`, `tests/test_device_safety.py::test_idle_relift_holds_a_fabric_unverified_hold_when_fabric_now_fails`, `tests/test_device_safety.py::test_idle_relift_escalates_a_fabric_unverified_hold_when_relift_is_off` |
| I23 | `tests/test_device_safety.py::test_a_hold_that_outlives_the_deadline_is_flagged_to_the_durable_timeline`, `tests/test_device_safety.py::test_a_hold_within_the_deadline_is_not_flagged_stuck`, `tests/test_device_safety.py::test_the_stuck_hold_watchdog_re_alerts_each_window_and_re_arms_per_episode`, `tests/test_device_safety.py::test_an_offbus_hold_escalates_long_before_the_general_ceiling`, `tests/test_device_safety.py::test_a_present_mesh_hold_still_waits_the_full_ceiling`, `tests/test_device_safety.py::test_a_closed_episode_re_arms_the_forced_escalation_windows`, `tests/test_device_safety.py::test_idle_relift_escalates_a_generic_arms_neither_hold`, `tests/test_device_safety.py::test_a_one_shot_past_the_ceiling_claims_that_window`, `tests/test_device_safety.py::test_a_tenant_deferred_ceiling_window_runs_on_the_next_idle_tick`, `tests/test_post_reset_gate.py::test_a_tenant_deferred_off_bus_one_shot_runs_on_the_next_idle_tick`, `tests/test_post_reset_gate.py::test_a_given_back_one_shot_gives_back_the_ceiling_window_it_claimed` |
| I23 (off-bus one-shot: one sampler interval on a tenant-free box, the tenant wait once a tenant is found, suppressed by a pending host action; a failed early run keeps the hold and the ceiling window still climbs to the power cycle; release only through the full post-reset check, fabric included) | `tests/test_offbus_one_shot_idle.py::test_an_idle_below_floor_offbus_hold_escalates_within_two_sampler_ticks`, `tests/test_offbus_one_shot_idle.py::test_a_live_tenant_keeps_the_offbus_tenant_wait`, `tests/test_offbus_one_shot_idle.py::test_a_pending_power_cycle_request_still_suppresses_the_early_one_shot`, `tests/test_offbus_one_shot_idle.py::test_a_failed_early_one_shot_keeps_the_hold_and_reaches_the_power_cycle_at_the_ceiling`, `tests/test_dispatch_failure_reset.py::test_floor_message_promises_escalation_only_when_armed` |
| I23 (off-bus one-shot armed by any chip the gate counted off the bus and still off: an unisolated dead-ARC chip, a gone chip without the SBR opt-in; a chip back on the bus drops it with no reset and the hold stays for the 10-min bound; spec 04 I96) | `tests/test_offbus_one_shot_unisolated.py::test_an_enumerated_dead_arc_chip_arms_the_one_shot_on_its_short_clock`, `tests/test_offbus_one_shot_gone_chip.py::test_a_gone_chip_arms_the_one_shot_without_an_sbr`, `tests/test_offbus_one_shot_returned.py::test_a_chip_back_while_a_tenant_waited_drops_the_one_shot` |
| I23 (episode clock: restored only while held since broker start, in the same boot, from a device-fault hold; cleared by the first fit verdict) | `tests/test_device_safety.py::test_the_hold_clock_survives_a_broker_restart`, `tests/test_device_safety.py::test_a_healthy_startup_gate_clears_a_dead_brokers_hold_clock`, `tests/test_device_safety.py::test_a_hold_after_the_device_was_seen_fit_never_inherits_the_clock`, `tests/test_device_safety.py::test_closing_an_orphaned_hold_leaves_the_clock_for_the_startup_verdict`, `tests/test_device_safety.py::test_a_hold_clock_from_an_earlier_boot_is_not_restored`, `tests/test_device_safety.py::test_a_tenant_holds_clock_is_not_restored_after_a_restart`, `tests/test_device_safety.py::test_a_tenant_hold_that_turns_into_a_fault_starts_carrying_its_clock`, `tests/test_device_safety.py::test_a_bare_timestamp_clock_carries_only_within_this_boot`, `tests/test_device_safety.py::test_the_hold_clock_file_stays_a_bare_timestamp_for_an_older_broker`, `tests/test_device_safety.py::test_an_unreadable_boot_id_falls_back_to_btime`, `tests/test_device_safety.py::test_an_unparseable_hold_clock_is_never_restored`, `tests/test_device_safety.py::test_a_corrupt_or_foreign_sidecar_falls_back_to_btime`, `tests/test_device_safety.py::test_a_sidecar_left_after_an_older_broker_cleared_the_clock_restores_nothing`, `tests/test_device_safety.py::test_a_fault_hold_a_foreign_holder_later_joins_still_carries`, `tests/test_device_safety.py::test_an_orphaned_pre_boot_hold_does_not_drive_the_deadline_escalation`, `tests/test_device_safety.py::test_a_hold_clock_with_an_earlier_boot_id_is_ignored_by_the_deadline`, `tests/test_device_safety.py::test_a_fresh_post_boot_hold_still_escalates_at_its_deadline` |
| I24 | `tests/test_health_surface.py::test_imports_only_the_facade[src/tt_device_mcp/server.py]`, `tests/test_health_surface.py::test_imports_only_the_facade[src/tt_device_mcp/fsm.py]`, `tests/test_health_surface.py::test_imports_only_the_facade[src/tt_device_mcp/telemetry.py]` |
| I25 | `tests/test_device_safety.py::test_switched_off_verification_does_not_brick_the_host`, `tests/test_device_safety.py::test_a_non_root_daemon_without_tt_smi_degrades_to_a_serializer`, `tests/test_device_safety.py::test_the_same_host_as_root_still_refuses_to_serve` |
| I26 | `tests/test_health_core.py::test_healthstate_as_evidence_relabels_pci_to_snapshot`, `tests/test_health_core.py::test_healthstate_from_evidence_round_trips_through_as_evidence`, `tests/test_health_core.py::test_healthstate_as_evidence_matches_the_legacy_verify_device_shape`, `tests/test_health_core.py::test_healthstate_from_evidence_matches_the_gates_old_dict_reads` |
| I27 | `tests/test_boot_platform.py::test_a_declared_mode_commits_without_touching_the_device`, `tests/test_boot_platform.py::test_a_probe_that_reads_galaxy_boards_commits_the_galaxy_ladder`, `tests/test_boot_platform.py::test_a_probe_that_reads_non_galaxy_boards_commits_per_target`, `tests/test_boot_platform.py::test_an_unreadable_mesh_commits_nothing_and_keeps_the_per_pass_fallback`, `tests/test_boot_platform.py::test_a_probe_that_raises_never_stops_the_broker_booting`, `tests/test_boot_platform.py::test_a_committed_platform_short_circuits_per_pass_selection` |
| I28 | `tests/test_rung_arming.py::test_a_fast_clean_read_arms_the_rung`, `tests/test_rung_arming.py::test_a_frozen_verdict_still_counts_as_armed`, `tests/test_rung_arming.py::test_a_slow_read_never_arms`, `tests/test_rung_arming.py::test_a_cannot_check_read_leaves_the_rung_off_with_a_reason`, `tests/test_rung_arming.py::test_a_disarmed_rung_skips_instead_of_delivering_a_verdict`, `tests/test_rung_arming.py::test_the_armed_flag_is_not_inherited_from_a_stale_environment` |
| I28 (the probe reports its link count; exit codes unchanged) | `tests/test_eth_heartbeat_probe.py::test_main_counts_a_down_link_and_still_reads_ok`, `tests/test_eth_heartbeat_probe.py::test_main_frozen_keeps_its_exit_code_with_the_count_line`, `tests/test_eth_heartbeat_probe.py::test_main_all_links_down_is_still_cannot_check`, `tests/test_eth_heartbeat_probe.py::test_main_counts_an_off_bus_core_as_unreadable` |
| I28 (link high-water mark; a drop is unverified, not a pass) | `tests/test_eth_link_baseline.py::test_the_link_count_is_parsed_from_the_probe_output`, `tests/test_eth_link_baseline.py::test_the_link_baseline_keeps_its_high_water_mark`, `tests/test_eth_link_baseline.py::test_an_unreadable_link_baseline_fails_closed_once_then_rebaselines`, `tests/test_eth_link_baseline.py::test_an_advancing_read_that_lost_a_link_is_not_a_pass`, `tests/test_eth_link_baseline.py::test_an_advancing_read_at_the_mark_passes_and_ratchets`, `tests/test_eth_link_baseline.py::test_a_frozen_read_stays_frozen_whatever_the_count`, `tests/test_eth_link_baseline.py::test_an_override_is_judged_on_its_exit_code_alone`, `tests/test_eth_link_baseline.py::test_a_link_drop_is_recorded_as_skipped_and_the_traffic_pass_still_runs`, `tests/test_device_safety.py::test_idle_relift_holds_a_frozen_core_whose_link_went_down`, `tests/test_eth_link_baseline.py::test_the_selftest_seeds_the_link_baseline` |
| I28 (no descriptor: a passing traffic pass over a link drop fails the check) | `tests/test_eth_link_drop_no_descriptor.py::test_a_descriptorless_full_check_fails_on_a_link_drop_and_passes_a_full_count``tests/test_eth_link_drop_no_descriptor.py::test_an_operator_verification_pass_is_not_adopted_over_a_drop`, `tests/test_eth_link_drop_no_descriptor.py::test_a_new_link_mark_is_journaled`, `tests/test_eth_link_drop_no_descriptor.py::test_a_post_reset_link_drop_with_no_descriptor_fails_and_never_releases`, `tests/test_eth_link_drop_no_descriptor.py::test_a_post_reset_check_that_finds_every_link_releases`, `tests/test_eth_link_drop_no_descriptor.py::test_the_held_drop_runs_the_ladder_at_the_10_min_mark_then_the_host_rung` |
| I28 (no descriptor: a clean exit's drop fails without the pass, whatever the rate limit; a full count releases) | `tests/test_eth_link_drop_no_descriptor.py::test_a_clean_exit_link_drop_fails_without_a_pass_whatever_the_rate_limit`, `tests/test_eth_link_drop_no_descriptor.py::test_a_clean_exit_full_count_releases_without_a_pass`, `tests/test_eth_link_drop_no_descriptor.py::test_the_clean_post_job_gate_holds_a_descriptorless_drop_inside_the_fabric_interval` |
| I28 (the drop belongs to the read that counted it) | `tests/test_eth_link_drop_no_descriptor.py::test_a_read_with_no_count_leaves_no_old_drop_to_fail_a_healed_mesh`, `tests/test_eth_link_drop_no_descriptor.py::test_a_counted_read_still_below_the_mark_still_fails`, `tests/test_eth_link_drop_no_descriptor.py::test_a_selftest_read_with_no_count_clears_an_old_drop` |
| I28 (a failed self-test is retried while idle) | `tests/test_eth_link_baseline.py::test_a_failed_selftest_rearms_from_the_idle_tick`, `tests/test_eth_link_baseline.py::test_the_idle_relift_tick_drives_the_rearm`, `tests/test_eth_link_baseline.py::test_the_rearm_is_rate_limited`, `tests/test_eth_link_baseline.py::test_the_rearm_waits_for_an_idle_device`, `tests/test_eth_link_baseline.py::test_a_job_queued_before_the_lock_is_taken_cancels_the_rearm`, `tests/test_eth_link_baseline.py::test_a_selftest_that_could_not_check_is_retryable`, `tests/test_eth_link_baseline.py::test_a_host_with_no_eth_reader_is_retried_at_the_idle_pace` |
| I28 (every full pass and reset verify re-arms first; a hung self-test in a fault episode reads FROZEN) | `tests/test_eth_rearm_on_check.py::test_a_hung_selftest_in_a_fault_episode_is_frozen_evidence`, `tests/test_eth_rearm_on_check.py::test_a_hung_selftest_outside_a_fault_episode_only_leaves_the_rung_off`, `tests/test_eth_rearm_on_check.py::test_a_full_pass_rearms_the_rung_before_it_reads`, `tests/test_eth_rearm_on_check.py::test_a_full_pass_in_a_fault_episode_holds_on_a_hung_selftest`, `tests/test_eth_rearm_on_check.py::test_a_full_pass_outside_an_episode_still_runs_the_traffic_pass_on_a_hung_selftest`, `tests/test_eth_rearm_on_check.py::test_a_full_pass_does_not_retry_an_armed_or_unretryable_rung`, `tests/test_eth_rearm_on_check.py::test_the_post_reset_verify_holds_on_a_hung_selftest`, `tests/test_eth_rearm_on_check.py::test_the_post_reset_verify_reads_eth_once_rearmed`, `tests/test_eth_rearm_on_check.py::test_the_eth_frozen_relift_holds_while_the_selftest_still_hangs`, `tests/test_eth_rearm_on_check.py::test_the_eth_frozen_relift_rearms_then_reads` |
| I28 (a start that re-adopts a running job runs the eth self-test only after the job ends; an unarmed rung is retried once at the next idle full pass; the quick after-cut check fails closed on it) | `tests/test_eth_selftest_readopt.py::test_a_restart_over_a_running_job_times_the_eth_read_after_the_job_ends`, `tests/test_eth_selftest_readopt.py::test_a_job_that_ends_before_the_verify_task_starts_still_gets_the_read`, `tests/test_eth_selftest_readopt.py::test_a_restart_with_no_job_still_times_the_read_at_start`, `tests/test_eth_selftest_readopt.py::test_a_failed_selftest_is_retried_at_the_next_idle_full_check_then_paced`, `tests/test_eth_selftest_readopt.py::test_a_startup_selftest_that_hangs_owes_the_next_full_check_a_retry`, `tests/test_eth_selftest_readopt.py::test_a_slow_deferred_selftest_does_not_move_the_jobs_end_time`, `tests/test_eth_selftest_readopt.py::test_a_second_hang_keeps_the_rung_off_and_the_next_full_check_paced`, `tests/test_eth_selftest_readopt.py::test_a_start_with_no_reader_stays_paced`, `tests/test_eth_selftest_readopt.py::test_the_quick_after_cut_check_fails_closed_on_an_unarmed_eth_rung` |
| I28 (a reader that appears after start arms on a paced retry, late arming shown; no reader never delays a check) | `tests/test_eth_rearm_late_venv.py::test_a_venv_provisioned_after_start_arms_on_the_next_paced_idle_retry`, `tests/test_eth_rearm_late_venv.py::test_the_startup_arm_is_not_late`, `tests/test_eth_rearm_late_venv.py::test_a_still_missing_reader_warns_once_not_every_interval`, `tests/test_eth_rearm_late_venv.py::test_the_no_reader_retry_keeps_its_pace_inside_a_fault_episode`, `tests/test_eth_rearm_late_venv.py::test_a_hung_read_is_still_retried_unpaced_inside_a_fault_episode`, `tests/test_eth_rearm_late_venv.py::test_a_missing_reader_never_delays_a_post_reset_release_and_fabric_still_decides`, `tests/test_eth_rearm_late_venv.py::test_a_missing_reader_does_not_pass_a_fabric_check_that_found_fewer_links` |
| I28, I78 (an idle relift of a fabric-unverified hold whose eth read times out lifts only on a passing fabric pass; a failed or exit-77 pass keeps the hold and its clock: a no-verdict eth read never lifts; the goal-11 release rule) | `tests/test_eth_timeout_retry.py::test_an_idle_relift_with_a_timed_out_eth_read_lifts_on_a_passing_fabric_pass`, `tests/test_eth_timeout_retry.py::test_an_idle_relift_with_a_timed_out_eth_read_keeps_the_hold_without_a_passing_fabric_pass` |
| I29 (read-only never enters the ladder) | `tests/test_slurm_steps.py::test_a_read_only_pass_never_enters_the_recovery_ladder` |
| I29 (read-only still holds an unhealthy device) | `tests/test_slurm_steps.py::test_a_read_only_pass_still_holds_an_unhealthy_device` |
| I29 (read-only never runs fabric) | `tests/test_slurm_steps.py::test_a_read_only_pass_never_runs_the_fabric_traffic_pass` |
| I29 (read-only marks `probe_unhealthy`, not `job_killed`) | `tests/test_slurm_steps.py::test_a_read_only_pass_marks_the_fault_probe_unhealthy_not_job_killed` |
| I29 (in-flight guard: broker device op) | `tests/test_slurm_steps.py::test_a_step_refuses_while_a_broker_device_op_is_in_flight` |
| I29 (in-flight guard: a dispatched job's teardown window, past HUNG) | `tests/test_slurm_steps.py::test_the_in_flight_guard_catches_a_hung_jobs_teardown_window` |
| I29 (in-flight guard re-checked after the reclaim yields, before the gate) | `tests/test_slurm_steps.py::test_post_step_re_checks_the_guard_after_the_reclaim_before_the_gate` |
| I29 (a gate exception still returns a verdict, never a 500) | `tests/test_slurm_steps.py::test_pre_step_returns_a_verdict_not_a_500_when_the_gate_raises`, `tests/test_slurm_steps.py::test_post_step_returns_a_verdict_and_marks_dirty_when_the_gate_raises` |
| I29 (the reservation excludes job dispatch for the gate's whole lifetime, not just its snapshot check) | `tests/test_slurm_steps.py::test_a_job_queued_during_a_steps_gate_defers_dispatch_until_the_reservation_clears` |
| I29 (the reservation covers post-step's reclaim, so it never signals a job dispatched in its scan window) | `tests/test_slurm_steps.py::test_post_step_reclaim_never_races_a_job_dispatched_in_its_scan_window` |
| I29 (the deadline bounds the reply, not the gate task; the task and the reservation outlive it) | `tests/test_slurm_steps.py::test_a_steps_deadline_leaves_the_gate_task_running_and_the_reservation_held` |
| I29 (the deadline is one absolute budget for the whole post-step route — reclaim plus gate — not the gate alone) | `tests/test_slurm_steps.py::test_the_post_step_deadline_bounds_reclaim_too_not_just_the_gate` |
| I29 (step routes serialize; the second waits rather than overlapping) | `tests/test_slurm_steps.py::test_a_second_step_waits_for_the_first_instead_of_overlapping` |
| I29 (a wait past the deadline is inconclusive, not a verdict from a gate that never ran) | `tests/test_slurm_steps.py::test_a_step_that_waits_past_its_deadline_reports_inconclusive` |
| I29 (the reservation is token-keyed, so one release cannot free another holder and a double release is a no-op) | `tests/test_slurm_steps.py::test_the_reservation_refcounts_so_one_release_cannot_free_another_holder` |
| I29 (a cancelled reclaim hands the reservation off instead of freeing it mid-signal) | `tests/test_slurm_steps.py::test_a_cancelled_reclaim_hands_the_reservation_off_instead_of_freeing_it` |
| I29 (a reclaim that overran its reply is still audited) | `tests/test_slurm_steps.py::test_a_reclaim_that_overran_its_deadline_is_still_audited` |
| I29 (the gate task's done-callback always retrieves its exception, even past the deadline, and marks dirty asymmetrically) | `tests/test_slurm_steps.py::test_the_gate_tasks_done_callback_retrieves_the_exception_with_no_warning`, `tests/test_slurm_steps.py::test_a_gate_that_outlives_its_deadline_and_then_raises_is_still_retrieved` |
| I29 (the done-callback's own failure — e.g. `_mark_device_dirty` raising — cannot leak the reservation) | `tests/test_slurm_steps.py::test_the_done_callbacks_own_failure_does_not_leak_the_reservation` |
| I29 (two overlapping steps each hold their own reservation; the first release does not free the device for the second) | **unanchored** — the refcount is exercised indirectly by the step tests, but no test drives two overlapping reservations |
| I29 (a deferred dispatch is diagnosable: health_event + log line, holder named in queue/status) | `tests/test_slurm_steps.py::test_a_deferred_dispatch_is_visible_in_the_health_log_and_the_queue_status` |
| I29 (straggler reclaim is audited: health_event + action-log row, quiet on a no-op) | `tests/test_slurm_steps.py::test_post_step_records_a_reclaim_that_signalled_something`, `tests/test_slurm_steps.py::test_a_no_op_reclaim_writes_nothing` |
| I29 (the audit covers every pid signalled across escalation rounds, not just the last round's residue) | `tests/test_device_holders.py::test_reclaim_reports_a_pid_that_died_to_an_earlier_round_as_signalled`, `tests/test_slurm_steps.py::test_post_step_audits_a_reclaim_with_mixed_outcomes` |
| I30 (clean exit on an armed host reads eth, pays no fabric pass) | `tests/test_device_safety.py::test_a_clean_job_on_an_armed_host_reads_eth_but_pays_no_fabric_pass`, `tests/test_monitor.py::test_update_run_eth_reads_eth_with_the_post_job_bound_and_skips_fabric` |
| I30 (a frozen clean-exit read holds, never resets) | `tests/test_device_safety.py::test_a_frozen_eth_read_after_a_clean_job_holds_without_a_reset`, `tests/test_monitor.py::test_update_run_eth_never_runs_fabric_after_a_frozen_eth_core` |
| I30 (a read with no verdict runs the fabric pass in the same gate; its 77 holds) | `tests/test_device_safety.py::test_a_clean_exit_eth_read_with_no_verdict_runs_the_fabric_pass_in_the_same_gate`, `tests/test_device_safety.py::test_a_fallback_fabric_pass_that_cannot_check_holds_fabric_unverified`, `tests/test_monitor.py::test_update_run_eth_runs_fabric_when_eth_reaches_no_verdict` |
| I30 (the reader's python is resolved once per process, re-resolved on change or a crashed read) | `tests/test_eth_probe.py::test_resolved_python_is_cached_across_calls`, `tests/test_eth_probe.py::test_build_on_every_gate_spawns_the_import_check_once`, `tests/test_eth_probe.py::test_repointing_current_re_resolves`, `tests/test_eth_probe.py::test_a_changed_pin_re_resolves`, `tests/test_eth_probe.py::test_a_cached_python_that_disappears_re_resolves`, `tests/test_eth_probe.py::test_no_python_is_cached_only_for_the_negative_ttl`, `tests/test_eth_probe.py::test_an_import_check_timeout_is_not_cached_as_no_python`, `tests/test_eth_probe.py::test_forget_python_forces_a_fresh_import_check`, `tests/test_device_safety.py::test_a_crashed_builtin_eth_read_drops_the_cached_python`, `tests/test_device_safety.py::test_a_builtin_eth_read_that_cannot_spawn_drops_the_cached_python`, `tests/test_device_safety.py::test_an_override_eth_read_with_no_verdict_keeps_the_cached_python` |
| I30 (a link-count-drop skip runs the fabric pass at most once per interval, with a descriptor; with none it fails at once) | `tests/test_eth_link_drop_no_descriptor.py::test_the_clean_post_job_gate_holds_a_descriptorless_drop_inside_the_fabric_interval` |
| I30 (a disarmed host keeps the snapshot-only clean exit) | `tests/test_device_safety.py::test_a_clean_job_does_not_pay_for_a_fabric_pass`, `tests/test_device_safety.py::test_a_disarmed_host_keeps_the_clean_exit_gate_unchanged`, `tests/test_monitor.py::test_update_without_run_eth_or_fabric_reads_no_eth` |
| I30 (a clean Slurm post-step reads eth on an armed host, with the same hold and fallback; a failed step and the read-only pre-step do not) | `tests/test_slurm_steps.py::test_a_clean_post_step_on_an_armed_host_asks_for_the_eth_read`, `tests/test_device_safety.py::test_a_frozen_eth_read_after_a_clean_job_holds_without_a_reset`, `tests/test_device_safety.py::test_a_clean_exit_eth_read_with_no_verdict_runs_the_fabric_pass_in_the_same_gate` (both parametrized over post-job/post-step) |
| I31 | `tests/test_device_safety.py::test_a_short_chip_count_is_a_degraded_reason_at_dispatch`, `tests/test_device_safety.py::test_the_sampler_dirties_a_short_count_after_two_samples`, `tests/test_device_safety.py::test_a_host_with_no_baseline_is_unchanged_by_the_count_check`, `tests/test_device_safety.py::test_a_short_count_under_an_off_bus_hold_stays_held`, `tests/test_device_safety.py::test_health_checks_off_skip_the_count_check` |
| I32 | `tests/test_device_safety.py::test_a_stale_verdict_runs_the_heartbeat_once_before_dispatch`, `tests/test_device_safety.py::test_a_fresh_verdict_runs_no_recheck`, `tests/test_device_safety.py::test_a_failing_recheck_holds_the_job_at_the_door`, `tests/test_device_safety.py::test_the_dispatch_recheck_never_runs_the_fabric_pass`, `tests/test_device_safety.py::test_a_frozen_eth_read_at_the_recheck_holds_not_resets`, `tests/test_device_safety.py::test_the_dispatch_recheck_off_switch_tenant_and_errors`, `tests/test_device_safety.py::test_the_dispatch_recheck_skips_the_eth_read_beside_a_scoped_holder` |
| I33 | `tests/test_startup_fabric_hugepages.py::test_hugepages_shortfall_reports_a_short_pool_behind_identity_or_no_iommu`, `tests/test_startup_fabric_hugepages.py::test_hugepages_shortfall_is_none_when_nothing_says_the_pool_is_short`, `tests/test_startup_fabric_hugepages.py::test_hugepages_shortfall_counts_pci_functions_not_chips`, `tests/test_startup_fabric_hugepages.py::test_hugepages_shortfall_needs_a_page_only_per_identity_mapped_function`, `tests/test_startup_fabric_hugepages.py::test_the_broker_waits_only_when_the_expected_chip_count_is_set`, `tests/test_startup_fabric_hugepages.py::test_startup_fabric_pass_waits_for_hugepages_then_runs`, `tests/test_startup_fabric_hugepages.py::test_a_startup_hold_with_the_pool_ready_reaches_the_full_check_within_10s`, `tests/test_startup_fabric_hugepages.py::test_startup_records_cannot_check_when_hugepages_stay_short`, `tests/test_startup_fabric_hugepages.py::test_a_dirty_carried_episode_still_runs_the_startup_gate`, `tests/test_fabric_check_reason.py::test_wrapper_77s_on_a_short_hugepage_pool_without_running_the_validator`, `tests/test_fabric_check_reason.py::test_wrapper_runs_the_validator_when_no_hugepage_is_owed`, `tests/test_fabric_check_reason.py::test_wrapper_77s_on_a_short_hugepage_pool_without_running_the_validator`, `tests/test_fabric_check_reason.py::test_wrapper_saves_the_whole_tool_output_in_last_run_log`, `tests/test_fabric_check_reason.py::test_wrapper_last_run_log_keeps_both_ends_past_its_cap`, `tests/test_fabric_check_reason.py::test_a_malformed_last_run_cap_falls_back_to_the_default`, `tests/test_boot_hugepage_race.py::test_a_broker_that_sees_the_pool_waits_for_it_before_the_startup_pass`, `tests/test_reset_full_check_goal8.py::test_startup_hugepages_ready_after_wait_is_recorded_and_released`, `tests/test_reset_full_check_goal8.py::test_startup_hugepages_short_is_recorded_and_still_held`, `tests/test_reset_full_check_goal8.py::test_startup_hugepages_no_wait_is_recorded`, `tests/test_reset_full_check_goal8.py::test_startup_hugepages_opt_out_is_recorded_and_never_waits`, `tests/test_reset_full_check_goal8.py::test_startup_hugepages_short_with_a_dirty_episode_is_recorded_and_runs_the_gate` |
| I34 | `tests/test_startup_fabric_hugepages.py::test_a_77_only_hold_arms_the_fabric_relift_not_the_generic_escalation`, `tests/test_startup_fabric_hugepages.py::test_the_77_only_relift_has_an_off_switch`, `tests/test_startup_fabric_hugepages.py::test_a_fabric_hold_after_a_measured_fail_is_not_77_only`, `tests/test_startup_fabric_hugepages.py::test_the_77_only_relift_reruns_the_fabric_pass_and_never_resets`, `tests/test_startup_fabric_hugepages.py::test_the_77_only_relift_waits_for_hugepages`, `tests/test_startup_fabric_hugepages.py::test_the_hold_deadline_still_escalates_a_measured_fabric_fault`, `tests/test_startup_fabric_hugepages.py::test_the_forced_escalation_bails_on_a_77_only_hold`, `tests/test_device_safety.py::test_a_startup_gate_77_leaves_a_77_only_hold_that_no_path_resets`, `tests/test_validator_not_built.py::test_the_10_min_bound_still_forces_a_not_built_hold` |
| I36 | `tests/test_device_safety.py::test_a_clean_software_exit_skips_the_forced_fabric_pass_and_journals_it`, `tests/test_device_safety.py::test_a_failed_job_still_forces_the_fabric_pass_unless_every_skip_condition_holds`, `tests/test_device_safety.py::test_a_failed_quick_check_after_a_clean_software_exit_ends_as_a_forced_pass_does`, `tests/test_device_safety.py::test_clean_software_exit_code`, `tests/test_device_safety.py::test_the_runner_tells_the_post_job_gate_when_a_failed_job_ended_in_a_clean_software_exit`, `tests/test_device_safety.py::test_a_runner_error_still_forces_the_post_job_fabric_pass`, `tests/test_job_kill_reset.py::test_a_plain_exit_that_takes_the_clean_exit_shortcut_runs_no_reset`, `tests/test_job_kill_reset.py::test_a_failed_job_whose_post_job_reads_are_clean_is_released_with_no_reset_and_no_check`, `tests/test_job_kill_reset.py::test_a_failed_job_that_left_a_core_running_resets_once_then_the_full_check`, `tests/test_job_kill_reset.py::test_a_failed_job_whose_core_read_is_unknown_resets_once_then_the_full_check`, `tests/test_job_kill_reset.py::test_a_failed_guest_job_with_no_known_layout_keeps_the_reset`, `tests/test_job_kill_reset.py::test_a_failed_job_never_gets_the_full_check_without_the_reset_first`, `tests/test_job_kill_reset.py::test_a_clean_self_yield_with_an_unknown_core_read_and_a_clean_eth_read_owes_no_reset`, `tests/test_job_kill_reset.py::test_a_clean_self_yield_that_left_a_core_running_still_resets_then_runs_the_full_check`, `tests/test_job_kill_reset.py::test_a_clean_self_yield_with_a_reset_debt_and_an_unknown_core_read_resets`, `tests/test_job_kill_reset.py::test_a_clean_self_yield_whose_eth_read_timed_out_resets_then_runs_the_full_check`, `tests/test_job_kill_reset.py::test_a_plain_nonzero_exit_with_an_unknown_core_read_still_resets_then_runs_the_full_check`, `tests/test_job_kill_reset.py::test_an_exit_75_after_a_broker_kill_or_a_signal_death_is_no_clean_self_yield`, `tests/test_job_kill_reset.py::test_only_a_handed_back_job_is_a_self_yield_in_the_core_state_job` |
| I39 | `tests/test_startup_fabric_hugepages.py::test_validator_missing_names_what_is_not_installed`, `tests/test_startup_fabric_hugepages.py::test_validator_missing_is_none_once_the_install_lands`, `tests/test_startup_fabric_hugepages.py::test_a_startup_77_without_the_validator_starts_the_watch`, `tests/test_startup_fabric_hugepages.py::test_a_startup_77_with_the_validator_present_starts_no_watch`, `tests/test_startup_fabric_hugepages.py::test_a_startup_hugepages_timeout_starts_the_watch`, `tests/test_startup_fabric_hugepages.py::test_the_watch_owes_the_pass_once_the_validator_lands`, `tests/test_startup_fabric_hugepages.py::test_the_watch_also_waits_for_the_hugepages`, `tests/test_startup_fabric_hugepages.py::test_the_watch_stops_once_the_hold_is_settled_elsewhere`, `tests/test_startup_fabric_hugepages.py::test_the_watch_gives_up_after_its_bound`, `tests/test_startup_fabric_hugepages.py::test_the_owed_pass_runs_once_with_the_relift_off_and_lifts_on_healthy`, `tests/test_startup_fabric_hugepages.py::test_the_owed_pass_is_owed_once`, `tests/test_startup_fabric_hugepages.py::test_an_owed_pass_does_not_carry_to_another_episode` |
| I40 | `tests/test_startup_fabric_hugepages.py::test_after_an_unknown_reset_the_next_relift_77_reaches_the_bound`, `tests/test_startup_fabric_hugepages.py::test_a_77_only_hold_with_a_link_drop_climbs_the_ladder_not_released`, `tests/test_startup_fabric_hugepages.py::test_a_77_only_hold_under_its_bound_still_just_holds`, `tests/test_device_safety.py::test_a_reset_that_leaves_the_fabric_unverified_is_unknown`, `tests/test_device_safety.py::test_an_idle_reset_whose_fabric_stays_77_does_not_climb_to_a_host_rung`, `tests/test_fabric_probe.py::test_fabric_classification``tests/test_startup_fabric_hugepages.py::test_the_77_age_bound_counts_from_the_fsm_stamp`, `tests/test_startup_fabric_hugepages.py::test_an_unparseable_stamp_falls_back_to_the_retry_count`, `tests/test_post_reset_gate.py::test_the_77_fallback_never_releases_a_reset_with_no_passing_fabric_pass` |
| Fabric action-log row keeps the whole output (head and tail past its ceiling) | `tests/test_startup_fabric_hugepages.py::test_a_skipped_fabric_run_keeps_its_output_in_the_action_log`, `tests/test_startup_fabric_hugepages.py::test_a_failed_fabric_run_keeps_its_full_output_in_the_action_log`, `tests/test_startup_fabric_hugepages.py::test_only_output_past_the_ceiling_is_cut_and_both_ends_kept` |
| I43 | `tests/test_device_safety.py::test_a_gone_foreign_holder_hold_lifts_on_the_full_check_without_a_reset`, `tests/test_device_safety.py::test_a_failed_fast_verify_falls_back_to_the_ceiling_reset`, `tests/test_device_safety.py::test_a_failed_fast_verify_inside_the_ceiling_holds`, `tests/test_device_safety.py::test_a_healthy_read_does_not_lift_over_a_named_fault_or_a_bad_fabric_verdict`, `tests/test_device_safety.py::test_the_fast_verify_never_probes_beside_a_tenant`, `tests/test_device_safety.py::test_the_fast_verify_does_not_lift_a_hold_re_dirtied_mid_verify`, `tests/test_device_safety.py::test_idle_relift_escalates_a_generic_arms_neither_hold`, `tests/test_hold_bound.py::test_every_hold_kind_runs_the_ladder_at_the_bound_then_the_host_rung` |
| I44 | `tests/test_idle_holder.py::test_a_flat_holder_past_the_threshold_is_named_once_and_never_signalled`, `tests/test_idle_holder.py::test_cpu_time_moving_restarts_the_clock`, `tests/test_idle_holder.py::test_broker_jobs_and_system_holders_are_never_counted`, `tests/test_idle_holder.py::test_a_child_of_the_broker_is_never_counted`, `tests/test_idle_holder.py::test_a_reused_pid_is_a_new_process`, `tests/test_idle_holder.py::test_a_gone_holder_is_forgotten`, `tests/test_idle_holder.py::test_read_proc_cpu_reads_this_process_and_none_for_a_gone_pid`, `tests/test_idle_holder.py::test_the_sampler_spawn_is_rate_limited` |
| I46 | `tests/test_fabric_known_fault.py::test_two_jobs_dying_on_routing_after_77_passes_are_a_known_fault`, `tests/test_fabric_known_fault.py::test_anything_else_breaks_the_streak`, `tests/test_fabric_known_fault.py::test_a_healthy_fabric_verdict_ends_the_known_fault`, `tests/test_fabric_known_fault.py::test_the_known_fault_is_bounded_and_rearms_one_short`, `tests/test_fabric_known_fault.py::test_the_runner_holds_a_known_fabric_fault_without_the_dirty_reset`, `tests/test_startup_fabric_hugepages.py::test_a_77_only_hold_under_its_bound_still_just_holds`, `tests/test_device_safety.py::test_the_deadline_escalation_holds_a_known_fabric_fault_without_a_reset` |
| I47 | `tests/test_fabric_cable_fault.py::test_a_missing_cable_is_a_hardware_verdict_held_and_paged_once``tests/test_fabric_cable_fault.py::test_an_override_wrapper_exit_78_is_the_hardware_verdict`, `tests/test_fabric_cable_fault.py::test_the_broker_holds_a_missing_cable_outside_the_77_bound_without_a_reset` |
| I48 | `tests/test_startup_fabric_hugepages.py::test_the_77_only_relift_reruns_the_pass_only_once_its_step_is_due`, `tests/test_startup_fabric_hugepages.py::test_a_77_recheck_advances_the_backoff_step`, `tests/test_startup_fabric_hugepages.py::test_a_terminal_rung_on_a_77_only_hold_keeps_it_recovering`, `tests/test_startup_fabric_hugepages.py::test_a_hugepage_77_rechecks_every_30s_and_spends_no_retry`, `tests/test_startup_fabric_hugepages.py::test_a_hugepage_77_hold_past_its_age_bound_takes_the_fallback`, `tests/test_boot_hugepage_race.py::test_the_startup_pass_that_77s_on_the_pool_is_lifted_once_it_fills` |
| I49 | `tests/test_boot_fabric_reverify.py::test_a_carried_down_fabric_hold_reopens_on_a_startup_77`, `tests/test_boot_fabric_reverify.py::test_the_reopened_hold_lifts_on_a_healthy_relift`, `tests/test_boot_fabric_reverify.py::test_a_reopened_hold_that_77s_again_is_held_without_a_reset_then_bounded`, `tests/test_boot_fabric_reverify.py::test_with_the_relift_off_the_reopened_hold_gets_only_the_owed_pass`, `tests/test_boot_fabric_reverify.py::test_a_carried_dirty_down_of_another_cause_reopens_on_a_clean_startup_77`, `tests/test_boot_fabric_reverify.py::test_a_same_boot_down_is_not_reopened`, `tests/test_boot_fabric_reverify.py::test_a_carried_down_with_a_finding_is_not_reopened`, `tests/test_boot_fabric_reverify.py::test_reopen_after_boot_is_one_shot_and_needs_a_known_other_boot`, `tests/test_boot_hugepage_race.py::test_the_startup_pass_that_77s_on_the_pool_is_lifted_once_it_fills`, `tests/test_boot_hugepage_race.py::test_a_missing_cable_found_once_the_pool_fills_keeps_the_box_held` |
| I50 | `tests/test_fabric_check_interrupted.py::test_a_check_in_flight_is_marked_and_cleared`, `tests/test_fabric_check_interrupted.py::test_a_mark_left_by_a_stopped_broker_is_journaled_once_at_startup`, `tests/test_fabric_check_interrupted.py::test_an_unreadable_mark_is_still_journaled`, `tests/test_fabric_check_interrupted.py::test_a_cancelled_check_is_journaled_at_once`, `tests/test_fabric_check_interrupted.py::test_startup_journals_the_interruption_before_anything_else` |
| I51 | `tests/test_sd_notify_main_pid.py::test_the_main_pid_notifies`, `tests/test_sd_notify_main_pid.py::test_a_non_main_pid_is_refused_and_said_once`, `tests/test_sd_notify_main_pid.py::test_the_claim_keeps_the_socket_from_children` |
| I52 | `tests/test_device_safety.py::test_idle_relift_lifts_an_off_bus_floor_hold_without_the_eth_reader`, `tests/test_device_safety.py::test_idle_relift_holds_an_off_bus_hold_until_the_fabric_passes`, `tests/test_device_safety.py::test_a_down_offbus_hold_lifts_once_every_chip_is_back_and_the_full_gate_passes`, `tests/test_device_safety.py::test_a_down_offbus_hold_stays_down_unless_the_fabric_passes`, `tests/test_device_safety.py::test_a_down_offbus_hold_runs_no_gate_until_every_chip_is_back`, `tests/test_device_safety.py::test_a_down_offbus_recheck_holds_when_a_chip_drops_mid_verify`, `tests/test_device_safety.py::test_a_down_offbus_recheck_is_paced`, `tests/test_arc_not_ready.py::test_a_down_offbus_recheck_holds_on_arc_not_ready_chips_without_the_gate`, `tests/test_device_safety.py::test_a_per_user_daemon_neither_arms_the_down_offbus_recheck_nor_gates_on_fabric`, `tests/test_readopt.py::test_a_failed_per_user_start_reopens_once_the_device_reads_healthy`, `tests/test_device_safety.py::test_the_prejob_gate_holds_an_offbus_return_for_the_full_gate`, `tests/test_device_safety.py::test_an_offbus_hold_with_a_reported_fault_lifts_only_on_the_full_gate`, `tests/test_device_safety.py::test_a_down_episode_of_a_reported_fault_offbus_hold_is_rechecked`, `tests/test_device_safety.py::test_a_carried_eth_frozen_offbus_hold_lifts_only_on_the_full_gate`, `tests/test_device_safety.py::test_galaxy_reset_floor_hold_with_a_reported_fault_needs_the_full_gate_to_lift` |
| I53 | `tests/test_startup_fabric_hugepages.py::test_the_eth_read_records_a_measured_link_drop`, `tests/test_startup_fabric_hugepages.py::test_a_77_with_eth_links_down_escalates_on_the_first_relift`, `tests/test_startup_fabric_hugepages.py::test_a_77_with_eth_links_down_is_forced_past_the_hold_deadline`, `tests/test_startup_fabric_hugepages.py::test_a_77_with_eth_links_full_keeps_the_backoff`, `tests/test_startup_fabric_hugepages.py::test_a_78_cable_fault_with_eth_links_down_holds_without_a_reset`, `tests/test_startup_fabric_hugepages.py::test_a_77_eth_drop_reset_releases_only_on_a_passing_full_check`, `tests/test_startup_fabric_hugepages.py::test_a_startup_hugepages_hold_with_links_measured_down_stays_77_only` |
| I54 | `tests/test_device_activity.py::test_a_gap_of_one_second_or_less_never_reads_idle`, `tests/test_device_activity.py::test_a_gap_over_one_second_reads_idle_and_counts_up`, `tests/test_device_activity.py::test_idle_clears_on_the_first_sample_with_work_and_the_total_is_kept`, `tests/test_device_activity.py::test_unknown_is_never_idle_and_restarts_the_count`, `tests/test_device_activity.py::test_a_stale_view_reads_unknown_not_the_last_idle`, `tests/test_device_activity.py::test_no_job_process_holding_the_device_is_no_work`, `tests/test_device_activity.py::test_a_holder_whose_cpu_moves_is_work_and_a_flat_one_is_not`, `tests/test_device_activity.py::test_an_unreadable_holder_record_is_unknown`, `tests/test_device_activity.py::test_the_sampler_reads_once_per_interval_and_a_failed_read_is_unknown`, `tests/test_device_activity.py::test_the_sampler_runs_only_while_the_job_runs`, `tests/test_device_activity.py::test_the_sampler_is_stopped_before_the_post_job_gate`, `tests/test_device_activity.py::test_a_sampler_that_cannot_start_leaves_the_job_alone`, `tests/test_device_activity.py::test_queue_status_shows_device_idle_on_the_running_row`, `tests/test_device_activity.py::test_queue_status_without_a_sampler_has_no_activity_fields`, `tests/test_device_activity.py::test_health_carries_the_running_jobs_activity`, `tests/test_device_activity.py::test_job_status_tool_shows_idle_while_running_and_the_total_after`, `tests/test_device_activity.py::test_the_footer_records_the_idle_total_and_still_parses`, `tests/test_device_activity.py::test_the_cli_overview_marks_only_an_idle_job`, `tests/test_device_activity.py::test_cli_status_of_one_job_prints_its_device_line`, `tests/test_device_activity.py::test_watch_redraws_every_second`, `tests/test_device_activity.py::test_the_opened_chips_are_the_ones_the_jobs_own_processes_held`, `tests/test_device_activity.py::test_the_opened_chips_accumulate_over_every_sample`, `tests/test_device_activity.py::test_a_holder_the_sampler_cannot_place_on_a_chip_makes_the_set_unknown`, `tests/test_device_activity.py::test_a_job_that_was_never_seen_holding_a_chip_has_no_opened_set`, `tests/test_device_activity.py::test_the_runner_keeps_the_opened_chips_as_pci_addresses_until_the_post_job_read`, `tests/test_device_activity.py::test_an_opened_set_that_cannot_be_named_by_address_is_unknown`, `tests/test_device_activity.py::test_a_new_job_with_a_recycled_id_starts_with_no_opened_set` |
| I57 | `tests/test_verification_jobs.py::test_stale_fabric_output_is_left_out_of_the_bundle`, `tests/test_verification_jobs.py::test_fresh_fabric_output_is_stamped_with_its_run_time`, `tests/test_verification_jobs.py::test_a_caller_without_a_pass_start_keeps_the_old_bundle`, `tests/test_verification_jobs.py::test_the_monitor_stamps_its_fabric_output_with_the_run_start` |
| `with_recover` default preserves the broker's own gates | `tests/test_slurm_steps.py::test_with_recover_defaults_on_so_existing_callers_are_unchanged`, `tests/test_slurm_steps.py::test_a_recovering_pass_still_enters_the_ladder` |
| step verdict: fit from the queue's own predicates | `tests/test_slurm_steps.py::test_the_verdict_is_ok_on_a_healthy_free_device`, `tests/test_slurm_steps.py::test_the_verdict_reports_the_fsm_hold_as_the_reason`, `tests/test_slurm_steps.py::test_a_chip_off_the_bus_is_not_fit_even_with_a_healthy_fsm` |
| step verdict: free applies the tenant rule, fails closed | `tests/test_slurm_steps.py::test_a_foreign_holder_makes_the_device_not_free`, `tests/test_slurm_steps.py::test_infrastructure_holders_do_not_make_the_device_busy`, `tests/test_slurm_steps.py::test_an_incomplete_holder_scan_is_not_free`, `tests/test_slurm_steps.py::test_require_free_false_ignores_occupancy` |
| Gate journals skips once | `tests/test_device_safety.py::test_a_repeated_skip_journals_only_once`, `tests/test_device_safety.py::test_a_real_fabric_verdict_journals_no_skip` |
| Fault-retire streak guard | `tests/test_device_safety.py::test_a_self_healed_frozen_core_is_not_reset_over_a_lingering_reported_fault` |
| Heartbeat probe contract | `tests/test_device_safety.py::test_heartbeat_healthy_when_all_chips_advance`, `tests/test_device_safety.py::test_heartbeat_unhealthy_when_a_chip_arc_is_frozen`, `tests/test_device_safety.py::test_heartbeat_unhealthy_when_chips_drop_off_the_bus`, `tests/test_device_safety.py::test_heartbeat_healthy_when_more_chips_than_a_stale_expected`, `tests/test_device_safety.py::test_heartbeat_probe_touches_no_device`, `tests/test_device_safety.py::test_a_chip_dropping_off_the_bus_mid_probe_is_not_read_as_healthy` |
| Probe pass carries phase | `tests/test_monitor.py::test_update_logs_and_sets_device_op_detail_per_probe`, `tests/test_device_safety.py::test_verify_device_adapter_forwards_the_callers_real_phase`, `tests/test_health_core.py::test_healthstate_from_evidence_carries_the_callers_real_phase` |
| Deps seam | `tests/test_monitor.py::test_update_routes_heartbeat_through_the_injected_deps`, `tests/test_monitor.py::test_update_derives_present_from_dev_enumeration_not_heartbeat`, `tests/test_monitor.py::test_update_accepts_caller_supplied_indices_and_expected` |
| Hold surface (/health, rows) | `tests/test_arc_not_ready.py::test_health_reports_arc_not_ready_chips_as_on_the_bus_and_degraded`, `::test_drop_returned_isolated_takes_back_chips_out`, `::test_a_reset_drops_a_returned_chip_after_its_rescan`, `::test_dropping_a_returned_chip_never_clears_the_hold`, `tests/test_device_safety.py::test_health_payload_reports_a_held_device_as_degraded`, `::test_health_payload_reads_ok_on_a_fit_device`, `::test_hold_state_latches_a_held_device_and_clears_when_fit`, `::test_hold_state_suppressed_while_a_broker_op_runs`, `::test_tenant_gate_writes_one_held_and_one_released_per_episode` |
| Startup health report | `tests/test_device_safety.py::test_startup_records_what_came_back_after_a_reboot`, `tests/test_device_safety.py::test_a_failing_startup_probe_never_blocks_the_broker_coming_up` |
| Sampler idle coverage | `tests/test_device_safety.py::test_an_idle_all_gone_drop_is_confirmed_by_the_sampler_and_put_on_the_timeline`, `tests/test_device_safety.py::test_an_all_gone_drop_on_a_held_not_dirty_box_still_journals_and_goes_dirty`, `tests/test_device_safety.py::test_an_all_chips_blackout_needs_two_samples_before_it_dirties_the_device`, `tests/test_device_safety.py::test_sampler_drives_the_idle_hold_ledger` |
| Eth/fabric exit-code contract | `tests/test_eth_probe.py::test_exit_laundering[0-True]`, `tests/test_eth_probe.py::test_exit_laundering[3-False]`, `tests/test_eth_probe.py::test_exit_laundering[77-None]`, `tests/test_eth_probe.py::test_hung_read_is_skipped_not_frozen`, `tests/test_fabric_probe.py::test_fabric_classification[0-all links healthy-True]`, `tests/test_fabric_probe.py::test_fabric_classification[None-partial output before hang-False]` |
| B-Post-job clock check | `tests/test_device_safety.py::test_aiclk_left_busy_names_only_chips_above_the_idle_clock`, `tests/test_device_safety.py::test_a_job_that_left_chips_busy_is_recorded`, `::test_a_busy_clock_the_gates_killed_fabric_pass_left_is_not_the_jobs`, `::test_an_idle_job_end_and_an_idle_clock_after_the_gate_is_not_news`, `::test_the_busy_clock_is_blamed_on_the_job_only_when_read_busy_at_its_end`, `tests/test_job_kill_reset.py::test_the_runner_hands_the_job_end_clock_and_the_gates_fabric_pass_to_the_record`, `tests/test_job_kill_reset.py::test_an_off_bus_clock_read_is_not_a_busy_clock` |
| I55 (floor message honest, the whole-tray power cycle promised only while armed) | `tests/test_dispatch_failure_reset.py::test_floor_message_promises_escalation_only_when_armed` |
| I56 (a proven fault on a present mesh resets on the first relift: a measured fabric failure, or a frozen eth read; an unknown read with no measured failure keeps the grace) | `tests/test_device_safety.py::test_idle_relift_resets_a_measured_fabric_failure_without_the_grace`, `tests/test_device_safety.py::test_idle_relift_keeps_the_grace_without_a_measured_fabric_failure`, `tests/test_device_safety.py::test_idle_relift_resets_a_confirmed_frozen_eth_core_without_the_grace`, `tests/test_device_safety.py::test_idle_relift_paces_a_frozen_eth_reset_after_a_recent_reset`, `tests/test_post_reset_gate.py::test_the_measured_fabric_failure_reset_on_the_first_relift`, `tests/test_post_reset_gate.py::test_a_frozen_eth_reset_runs_the_full_check_and_a_failed_check_keeps_the_hold` (the real reset path: the verify after it runs the fabric pass, release only on a healthy verdict, a failed check keeps the hold and the 10-min ladder, 04 I32/I32a, I76) |
| I62 | `tests/test_startup_fabric_hugepages.py::test_a_validator_crash_77_escalates_on_the_first_relift`, `tests/test_startup_fabric_hugepages.py::test_a_tick_before_the_grace_does_not_push_the_reset_past_it`, `tests/test_startup_fabric_hugepages.py::test_a_not_due_tick_past_the_grace_keeps_the_interval`, `tests/test_startup_fabric_hugepages.py::test_the_crash_reset_runs_the_full_check_and_releases_only_on_a_pass`, `tests/test_startup_fabric_hugepages.py::test_a_validator_crash_77_gets_no_second_reset_after_an_unverified_one`, `tests/test_startup_fabric_hugepages.py::test_a_validator_crash_77_keeps_its_no_reset_exclusions`, `tests/test_startup_fabric_hugepages.py::test_the_replayed_crash_hold_with_links_down_escalates_present` |
| I63 (a probe killed during a shutdown raises, journaled; no verdict) | `tests/test_check_interrupted_by_shutdown.py::test_a_probe_killed_during_shutdown_raises_and_is_journaled`, `tests/test_check_interrupted_by_shutdown.py::test_fabric_interrupted_by_shutdown_is_journaled_and_not_a_verdict`, `tests/test_check_interrupted_by_shutdown.py::test_tt_smi_killed_during_shutdown_raises_else_fails` |
| I63 (no host rung, no further rung, no release over a shutdown-killed post-reset verify) | `tests/test_check_interrupted_by_shutdown.py::test_post_reset_verify_killed_by_shutdown_requests_no_host_rung_and_releases_nothing` |
| I63 (a timeout kill and a signal outside a shutdown fail as before) | `tests/test_check_interrupted_by_shutdown.py::test_a_timeout_kill_keeps_the_old_failure_even_during_shutdown`, `tests/test_check_interrupted_by_shutdown.py::test_a_signal_outside_shutdown_keeps_the_old_failure`, `tests/test_check_interrupted_by_shutdown.py::test_fabric_signal_and_timeout_outside_shutdown_still_fail`, `tests/test_check_interrupted_by_shutdown.py::test_a_clean_or_failing_exit_never_asks` |
| I63 (shutdown detection: systemd state, shutdown target jobs, own unit deactivating, the broker's stop signal) | `tests/test_check_interrupted_by_shutdown.py::test_shutdown_in_progress_reads_systemd`, `tests/test_check_interrupted_by_shutdown.py::test_the_broker_stop_signal_counts_without_systemd` |
| I66 (a lost chip is never read on the poll clock; a re-created node is read at once; a valid read clears lost) | `tests/test_chip_state.py::test_a_lost_chip_is_never_read_on_the_poll_clock`, `tests/test_chip_state.py::test_a_re_created_node_is_read_at_once_and_a_valid_read_clears_lost`, `tests/test_chip_state.py::test_a_single_blip_is_not_marked_lost_but_two_samples_are` |
| I66 (no poller read while a reset step owns the chips; /health reads nothing then) | `tests/test_chip_state.py::test_the_sampler_reads_no_chip_while_a_reset_owns_them`, `tests/test_chip_state.py::test_health_reports_per_chip_state_and_reads_nothing_while_recovering` |
| I66 (pollers stop on the first hung sample, not on a mesh blip or reset; not restored after a failed reset, owed to the next HEALTHY) | `tests/test_chip_state.py::test_the_first_hung_sample_stops_the_pollers`, `tests/test_deadchip_detach_before_kill.py::test_the_first_all_ones_sample_leaves_the_poller_stop_to_the_detach`, `tests/test_deadchip_detach_before_kill.py::test_a_stalled_chip_beside_an_all_ones_chip_does_not_stop_the_pollers`, `tests/test_deadchip_detach_before_kill.py::test_a_failed_or_timed_out_detach_stops_the_pollers_once_and_kills_nobody`, `tests/test_deadchip_detach_before_kill.py::test_a_failed_remove_beside_an_untried_chip_stops_the_pollers_on_the_next_sample`, `tests/test_deadchip_detach_before_kill.py::test_a_failed_remove_under_a_live_reset_leaves_the_poller_stop_to_the_reset`, `tests/test_chip_state.py::test_a_whole_mesh_blip_or_a_reset_does_not_stop_the_pollers`, `tests/test_chip_state.py::test_a_failed_reset_leaves_the_pollers_stopped`, `tests/test_device_safety.py::test_a_step_that_did_not_complete_owes_the_pollers_even_on_a_healthy_fsm` |
| I66 (post-reset grace reads lost chips for real; the full check, fabric included, still runs) | `tests/test_chip_state.py::test_the_post_reset_grace_reads_lost_chips_for_real`, `tests/test_chip_state.py::test_the_post_reset_health_check_runs_fabric_on_chips_marked_lost` |
| I66 (a check reads a lost chip for real: one that answers again passes and clears, one still lost fails on one read; the reset gate does not count a returned chip) | `tests/test_chip_state.py::test_a_lost_chip_that_answers_again_passes_the_health_check_inside_the_reprobe_window`, `tests/test_chip_state.py::test_a_check_reads_a_still_lost_chip_once_and_judges_it_on_that_read`, `tests/test_chip_state.py::test_the_reset_gate_does_not_count_a_lost_chip_that_answers_again` |
| I66 (every decision read reads a lost chip for real, a dead one at most once a second; polls stay gated) | `tests/test_chip_state.py::test_a_decision_read_judges_a_lost_chip_on_a_real_read_and_reads_a_dead_one_once`, `tests/test_chip_state.py::test_the_recovery_ladder_reads_lost_chips_for_real`, `tests/test_chip_state.py::test_admission_and_exec_probe_a_lost_chip_status_does_not`, `tests/test_chip_state.py::test_the_down_offbus_recheck_does_not_hold_on_a_lost_chip_that_is_back`, `tests/test_chip_state.py::test_the_hold_deadline_escalation_does_not_count_a_lost_chip_that_is_back`, `tests/test_chip_state.py::test_each_tenant_decision_takes_the_probing_verdict` |
| I66 (stale state: a reset step or sweep that raises or is cancelled clears recovering and opens the grace; a fresh broker publishes clean state at boot) | `tests/test_chip_state.py::test_a_reset_step_that_raises_or_is_cancelled_clears_recovering`, `::test_the_galaxy_reset_sweep_clears_recovering_on_every_exit`, `::test_a_fresh_broker_publishes_clean_state_over_a_stale_file` |
| I66 (published state: atomic, every expected chip, path follows the device-op lock) | `tests/test_chip_state.py::test_the_published_state_is_atomic_and_names_every_expected_chip`, `tests/test_chip_state.py::test_the_default_path_follows_the_device_op_lock` |
| I66 (zero sysfs reads of a lost, still-attached chip by each reader: the sampler over an hour, `/health`, the probe, the eth body; no poll clock makes it due, a decision read reads it once) | `tests/test_reader_audit.py::test_the_sampler_reads_a_lost_attached_chip_zero_times_in_an_hour`, `tests/test_reader_audit.py::test_health_reads_no_lost_chip_and_the_probe_stands_back_on_it`, `tests/test_reader_audit.py::test_the_eth_reader_is_not_built_while_a_lost_chip_is_attached`, `tests/test_reader_audit.py::test_no_clock_makes_a_lost_chip_due_only_a_decision_read_does_once` |
| I66 (a failed, timed-out or skipped remove seals the chip; a sealed chip is read only in the grace or on a new node; a removed chip is not sealed) | `tests/test_reader_audit.py::test_a_remove_that_failed_timed_out_or_was_skipped_seals_the_chip`, `tests/test_reader_audit.py::test_a_sealed_chip_is_read_by_no_decision_only_by_the_grace_or_a_new_node`, `tests/test_reader_audit.py::test_a_node_the_mark_found_none_for_is_read_once_it_appears`, `tests/test_reader_audit.py::test_a_removed_chip_is_not_sealed` |
| I66 (a hung present chip is held once and never removed; no hold under a reset or a whole-mesh stall; the hold lifts only on a full check with every cabled link) | `tests/test_reader_audit.py::test_a_hung_present_chip_is_held_once_and_never_removed`, `tests/test_reader_audit.py::test_no_hung_chip_hold_under_a_reset_or_a_whole_mesh_stall`, `tests/test_reader_audit.py::test_a_hung_chip_hold_lifts_only_on_a_full_check_with_every_cabled_link` |
| I66 (the job-end snapshot's hwmon power, temperature and limits, no other snapshot reads them: read under the same gate, a lost or fenced chip not read, a missing file null) | `tests/test_chip_power_snapshot.py::test_the_snapshot_records_power_temperature_and_limits_in_their_units`, `tests/test_chip_power_snapshot.py::test_a_missing_file_or_hwmon_folder_records_null`, `tests/test_chip_power_snapshot.py::test_a_lost_chip_s_hwmon_files_are_never_read`, `tests/test_chip_power_snapshot.py::test_a_fence_set_mid_hwmon_stops_the_next_read`, `tests/test_chip_power_snapshot.py::test_a_default_snapshot_does_no_hwmon_read` |
| I65 (a release wakes a held job at once; a wake while still held never dispatches; wakes cannot spin the gate) | `tests/test_tenant_hold_wake.py::test_startup_release_dispatches_a_held_job_within_a_second`, `tests/test_tenant_hold_wake.py::test_a_wake_while_still_held_does_not_dispatch`, `tests/test_tenant_hold_wake.py::test_a_release_from_another_thread_wakes_the_hold` |
| I61 (a timed-out read is read once more after the settle; a measured retry carries on as a first-try measurement, no reset, no fabric pass) | `tests/test_eth_timeout_retry.py::test_a_timed_out_read_that_measures_on_retry_needs_no_reset_or_fabric_pass`, `tests/test_eth_timeout_retry.py::test_a_frozen_retry_holds_as_a_first_try_frozen_read_does` |
| I61 (a retry still unmeasured runs the fabric pass: a pass releases with no reset, a fail holds with today's reset path; the goal-11 release rule) | `tests/test_eth_timeout_retry.py::test_two_timeouts_then_a_passing_fabric_pass_releases_with_no_reset`, `tests/test_eth_timeout_retry.py::test_two_timeouts_then_a_failing_fabric_pass_stays_held`, `tests/test_eth_timeout_retry.py::test_nothing_releases_the_device_without_a_passed_fabric_pass` |
| I61 (the readers are stopped for the post-job read and restored on every exit | `tests/test_eth_timeout_retry.py::test_the_readers_are_stopped_for_the_read_and_restored`, `tests/test_eth_timeout_retry.py::test_the_readers_are_restored_when_the_read_raises` |
| I61 (a timed-out read keeps its phase and not-done lines and the retry is skipped once the core sweep was reached; a hang before it, or with no output, is read again) | `tests/test_eth_timeout_partial_output.py::test_a_timed_out_probe_keeps_its_phase_and_not_done_lines`, `tests/test_eth_heartbeat_probe.py::test_the_phase_line_counts_the_cores_already_found_stopped`, `tests/test_eth_timeout_partial_output.py::test_a_read_that_timed_out_with_a_core_not_done_is_not_read_again`, `tests/test_eth_timeout_partial_output.py::test_a_read_that_timed_out_inside_the_core_sweep_is_not_read_again`, `tests/test_eth_timeout_partial_output.py::test_a_read_that_hung_in_attach_is_still_read_again`, `tests/test_eth_timeout_partial_output.py::test_a_read_that_timed_out_with_no_output_is_still_read_again`, `tests/test_eth_timeout_partial_output.py::test_a_timed_out_read_leaves_the_link_baseline_and_drop_alone`, `tests/test_eth_timeout_partial_output.py::test_the_retry_ignores_a_futile_flag_an_earlier_read_left` |
| I61 (every other shape keeps today's path) | `tests/test_eth_timeout_retry.py::test_other_no_verdict_reads_are_not_retried`, `tests/test_eth_timeout_retry.py::test_host_pci_not_ok_is_not_retried` |
| I68 (a dirty job_killed/foreign_holder hold with nothing queued gets the post-job gate, fabric forced, once per episode; a failure keeps the hold; anything else owning the device defers it) | `tests/test_holder_release_wait.py::test_a_dirty_killed_hold_with_an_empty_queue_runs_the_full_post_job_gate_once`, `tests/test_holder_release_wait.py::test_a_failed_idle_gate_keeps_the_hold_and_runs_once_per_episode`, `tests/test_holder_release_wait.py::test_an_idle_gate_that_raises_keeps_the_device_held`, `tests/test_holder_release_wait.py::test_the_idle_gate_is_rate_limited`, `tests/test_holder_release_wait.py::test_no_idle_gate_while_anything_else_owns_the_device` |
| I72 (each fault class is named, with its start and per-tray presence by bus group) | `tests/test_health_hold_report.py::test_class_a_whole_tray_reports_its_tray_by_bus_and_the_ceiling_window`, `tests/test_health_hold_report.py::test_class_b1_isolated_chips_report_the_off_bus_one_shot`, `tests/test_health_hold_report.py::test_class_b2_part_of_one_tray`, `tests/test_health_hold_report.py::test_class_c_all_off_lists_every_tray_empty`, `tests/test_health_hold_report.py::test_class_d_present_mesh_with_a_dead_arc`, `tests/test_health_hold_report.py::test_class_d_arc_not_ready_chip_is_present_but_not_alive`, `tests/test_health_hold_report.py::test_ac_needed_reports_the_recheck`, `tests/test_health_hold_report.py::test_classify_hold`, `tests/test_health_hold_report.py::test_classify_hold_with_no_baseline`, `tests/test_health_hold_report.py::test_trays_group_by_bus_never_by_index` |
| I72 (a chip off the bus, missing or all-ones with its node present, is in no tray's `chips_present`) | `tests/test_health_hold_report.py::test_an_all_ones_chip_is_in_no_tray_row`, `tests/test_health_hold_report.py::test_class_d_present_mesh_with_a_dead_arc` |
| I72 (`hold_class` reads the ladder's presence: with no tray map a dead but enumerated tray, all-ones or link down, is `A`) | `tests/test_health_hold_report.py::test_a_dead_enumerated_tray_with_no_map_is_a_whole_tray` |
| I72 (the 10-min hold bound's mark, per class and latch, and its cooldown end) | `tests/test_health_hold_report.py::test_the_bound_mark_is_reported_for_each_fault_class`, `tests/test_health_hold_report.py::test_a_latched_hold_reports_the_same_mark`, `tests/test_health_hold_report.py::test_a_cooldown_hold_reports_the_ladder_at_the_mark_and_the_host_rung_at_its_end`, `tests/test_health_hold_report.py::test_a_healthy_device_reports_no_bound` |
| I72 (only while RECOVERING or DOWN; unknown baseline or tables report null) | `tests/test_health_hold_report.py::test_recovering_reports_too_and_healthy_does_not`, `tests/test_health_hold_report.py::test_no_baseline_and_no_tables_report_unknown` |
| I72 (read-only: no rung clock moves, the hold and FSM state stay, no job admitted, never called healthy) | `tests/test_health_hold_report.py::test_the_report_is_read_only` |
| I72 (hold class `hardware_fault` with the signature, cycles tried and since-time; absent when none is open) | `tests/test_hardware_fault.py::test_health_shows_the_hold_class_the_signature_cycles_and_since_time`, `tests/test_hardware_fault.py::test_health_shows_no_hardware_fault_when_none_is_open` |
| I69 (a timeout always resets with no pre-reset fabric pass, then the full check, fabric included, before release) | `tests/test_job_kill_reset.py::test_a_timeout_resets_then_runs_the_full_check_before_release`, `tests/test_job_kill_reset.py::test_a_requested_kill_of_a_running_job_owes_the_reset` |
| I69 (a failed post-kill check stays held and climbs the bounded ladder, never released) | `tests/test_job_kill_reset.py::test_a_failed_post_kill_check_stays_held_and_climbs`, `tests/test_job_kill_reset.py::test_a_failed_post_kill_check_without_a_host_rung_stays_held`, `tests/test_job_kill_reset.py::test_a_preemption_debt_whose_full_check_fails_stays_held` |
| I69 (the per-episode reset latch, `_dispatch_reset_spent`; a spent latch skips it onto today's path; a reset since settles it; a reset-killed or completed job owes none) | `tests/test_job_kill_reset.py::test_a_spent_latch_skips_the_kill_reset_onto_todays_path`, `tests/test_job_kill_reset.py::test_a_reset_since_the_kill_settles_the_debt`, `tests/test_job_kill_reset.py::test_no_debt_for_a_reset_killed_or_completed_job` |
| I69 (router: the kill reset takes STAGE_SMI_RESET only on a present, unfrozen mesh) | `tests/test_job_kill_reset.py::test_router_kill_reset_needs_a_present_unfrozen_mesh` |
| I69 (HUNG, runner and REST run-bg timeouts, and a re-adopted job's timeout or requested kill each owe the reset; the re-adopted path leaves no requested-kill id) | `tests/test_job_kill_reset.py::test_a_hung_job_owes_the_reset`, `tests/test_job_kill_reset.py::test_a_runner_timeout_owes_the_reset`, `tests/test_job_kill_reset.py::test_a_rest_run_bg_timeout_owes_the_reset`, `tests/test_job_kill_reset.py::test_a_readopted_job_past_its_timeout_owes_the_reset`, `tests/test_job_kill_reset.py::test_a_requested_kill_of_a_readopted_job_owes_the_reset_and_leaves_no_id` |
| I69 (a debt open at the next job is paid by the post-job gate before its door, the job still QUEUED) | `tests/test_job_kill_reset.py::test_the_runner_pays_an_owed_debt_before_a_queued_job` |
| I69 (every broker kill logs one KILLED process-tree line) | `tests/test_job_kill_reset.py::test_a_broker_kill_logs_the_process_tree_it_stopped`, `tests/test_job_kill_reset.py::test_a_preempt_kill_that_outlives_sigterm_logs_the_process_tree`, `tests/test_job_kill_reset.py::test_a_reset_that_stops_a_readopted_job_logs_the_process_tree` |
| I69 (every preemption kill owes the reset unless every process was witnessed to exit by its own code on SIGTERM, which takes the fast check (none when its own status is a proven 0) and its job's own post-job gate pays it, reset then full check, before the waiting job's door; a job that ends itself inside its minute is not preempted; the re-adopted path too, leaving no id) | `tests/test_job_kill_reset.py::test_every_preemption_kill_owes_the_reset`, `tests/test_preemptable.py::test_a_job_that_ends_itself_inside_the_minute_is_a_normal_end`, `tests/test_job_kill_reset.py::test_a_preemption_owes_and_pays_the_reset_before_the_next_job`, `tests/test_job_kill_reset.py::test_a_preemption_debt_resets_then_runs_the_full_check_before_release`, `tests/test_job_kill_reset.py::test_a_preempted_readopted_job_owes_the_reset`, `tests/test_preemptable.py::test_a_preempted_job_that_ends_cleanly_on_sigterm_takes_the_fast_check`, `tests/test_preemptable.py::test_a_preempted_job_that_returns_0_on_sigterm_gets_no_check_and_no_reset`, `tests/test_preemptable.py::test_a_preempted_exit_0_on_a_held_or_owing_device_keeps_its_gate`, `tests/test_preemptable.py::test_a_preempted_job_with_a_signal_death_is_reset_and_fully_checked`, `tests/test_preemptable.py::test_a_preempted_job_that_needed_sigkill_is_reset_and_fully_checked`, `tests/test_preemptable.py::test_an_unwitnessed_preemption_is_reset_and_fully_checked`, `tests/test_preemptable.py::test_a_preemption_witnessed_from_a_pid_namespace_is_reset_and_fully_checked`, `tests/test_preemptable.py::test_a_witness_error_keeps_the_reset_debt_and_the_kill_completes` |
| I69 (a failed job whose log shows a runtime FW-init failure owes the reset; a gate with no debt owed keeps the clean-exit shortcut; a job our own reset killed owes none) | `tests/test_job_kill_reset.py::test_a_job_that_could_not_initialize_the_device_owes_the_reset`, `tests/test_job_kill_reset.py::test_a_clean_software_exit_with_no_debt_runs_no_forced_pass_and_no_reset`, `tests/test_job_kill_reset.py::test_no_fw_init_debt_for_a_job_our_own_reset_killed` |
| I69 (on a multi-tray mesh a preempted or requested-kill end whose stop sent no SIGKILL runs the full check first: a pass releases with no reset, a fail resets then checks again and climbs, an unrun fabric pass is a fail; timeout, hung, a SIGKILL and startup debt reset first) | `tests/test_kill_reset_deferred.py::test_a_clean_stop_runs_the_full_check_and_a_pass_releases_with_no_reset`, `tests/test_kill_reset_deferred.py::test_a_failed_fabric_check_after_a_clean_stop_resets_then_checks_again`, `tests/test_kill_reset_deferred.py::test_a_check_that_still_fails_after_the_reset_holds_and_climbs`, `tests/test_kill_reset_deferred.py::test_a_fabric_check_that_cannot_run_counts_as_a_fail`, `tests/test_kill_reset_deferred.py::test_timeout_and_hung_ends_reset_first`, `tests/test_kill_reset_deferred.py::test_a_sigkill_at_the_bound_resets_first`, `tests/test_kill_reset_deferred.py::test_a_survivor_the_quiesce_killed_resets_first`, `tests/test_kill_reset_deferred.py::test_startup_kill_debt_resets_first`, `tests/test_kill_reset_deferred.py::test_the_pgid_ladder_records_whether_it_sent_sigkill`, `tests/test_kill_reset_deferred.py::test_a_systemctl_stop_reap_counts_as_a_sigkill` |
| I69 (the runner marks a job end as a requested stop, the only end the check-first path may take, for a requested kill or a preemption kill; never for a timeout, a hung or doomed reap, or a runtime-init fault) | `tests/test_kill_reset_deferred.py::test_the_runner_marks_a_requested_kill_as_a_requested_stop`, `tests/test_kill_reset_deferred.py::test_the_runner_marks_an_unwitnessed_preempt_that_ended_on_sigterm_as_a_requested_stop`, `tests/test_kill_reset_deferred.py::test_the_runner_marks_a_timeout_as_no_requested_stop`, `tests/test_kill_reset_deferred.py::test_the_runner_marks_a_hung_reap_as_no_requested_stop`, `tests/test_kill_reset_deferred.py::test_the_runner_marks_a_doomed_reap_as_no_requested_stop`, `tests/test_kill_reset_deferred.py::test_the_runner_marks_a_runtime_init_fault_as_no_requested_stop` |
| I69 (a FW-init failure resets, then runs the full check before release; a failed check after that reset stays held) | `tests/test_job_kill_reset.py::test_a_fw_init_failure_resets_then_runs_the_full_check_before_release`, `tests/test_job_kill_reset.py::test_a_failed_check_after_the_fw_init_reset_stays_held` |
| I69 (a fault text only in the log header, the command line, matches no failure scan: a non-zero job whose command names the FW-init text with clean output keeps the plain I116 debt) | `tests/test_job_kill_reset.py::test_a_signature_only_in_the_log_header_matches_no_scan`, `tests/test_job_kill_reset.py::test_a_failed_job_whose_command_only_names_the_fw_init_text_keeps_the_plain_path` |
| I69 (an exit-0 job whose log tail shows a fatal device marker owes the reset and the forced full check with reason `job log: <marker>`; a clean log, a marker outside the 64 KB tail or only in the header and a non-zero job keep their paths; the hold carry (04 I82) is not closed as right) | `tests/test_job_kill_reset.py::test_an_exit_0_job_whose_log_shows_a_fatal_device_marker_owes_the_reset`, `tests/test_job_kill_reset.py::test_an_exit_0_job_with_a_clean_log_keeps_the_quick_gate`, `tests/test_job_kill_reset.py::test_a_fatal_marker_outside_the_log_tail_does_not_count`, `tests/test_job_kill_reset.py::test_a_marker_only_in_the_log_header_does_not_count`, `tests/test_job_kill_reset.py::test_a_nonzero_job_with_the_exit_0_marker_keeps_its_own_path`, `tests/test_job_kill_reset.py::test_an_exit_0_job_with_a_log_marker_gets_the_reset_then_the_full_check` |
| I69 (the door payment waits out an external step's reservation) | `tests/test_job_kill_reset.py::test_the_door_payment_waits_out_an_external_step` |
| I89 (the post-kill reset waits for the job's processes, a setsid child included; a job zombie does not block it) | `tests/test_post_kill_settle.py::test_the_reset_waits_for_the_jobs_processes_to_exit`, `tests/test_post_kill_settle.py::test_a_setsid_child_that_ignores_term_is_killed_at_the_bound_and_logged` |
| I89 (driver-named gaps and zombie holders are ruled by 04 I92's rules: an exited zombie ends the wait at once; a zombie with a live holding thread, a live gap pid and an exited zombie whose file is open elsewhere are holders with their verdict, route holder_left, never signalled) | `tests/test_post_kill_settle.py::test_an_exited_zombie_the_driver_still_names_ends_the_wait_at_once`, `tests/test_post_kill_settle.py::test_a_zombie_leader_with_a_live_thread_holding_the_node_is_a_holder`, `tests/test_post_kill_settle.py::test_an_unattributed_live_gap_pid_is_reported_and_never_signalled`, `tests/test_post_kill_settle.py::test_an_exited_zombie_whose_node_is_open_in_a_forked_child_still_holds` |
| I89 (a live holder past the bound is never signalled and keeps the hold; a job process alive at the bound is SIGKILLed and logged with pid and cmdline) | `tests/test_post_kill_settle.py::test_a_live_holder_past_the_bound_is_never_signalled`, `tests/test_post_kill_settle.py::test_a_live_holder_past_the_bound_keeps_the_hold`, `tests/test_post_kill_settle.py::test_a_setsid_child_that_ignores_term_is_killed_at_the_bound_and_logged` |
| I89 (the settle runs before the reset; the waits fit the 10-min ladder bound) | `tests/test_post_kill_settle.py::test_the_settle_delay_is_applied_before_the_reset`, `tests/test_post_kill_settle.py::test_the_defaults_wait_and_settle_inside_the_ladder_bound` |
| I89 (an unreadable chip takes its own bridge-reset rung, not the mesh reset; a whole tray or every chip off goes to the power cycle) | `tests/test_post_kill_settle.py::test_an_unreadable_chip_routes_to_its_bridge_reset`, `tests/test_post_kill_settle.py::test_an_unreadable_chip_takes_its_own_rung_not_the_mesh_reset`, `tests/test_post_kill_settle.py::test_a_whole_tray_off_routes_to_the_power_cycle`, `tests/test_post_kill_settle.py::test_all_chips_off_routes_to_the_power_cycle` |
| I69, I89 (a bridge reset does not settle the debt: a failed fabric pass after it on a present mesh pays the one mesh reset in the same gate, then the full check, also after the below-floor rescan and for a plain-exit debt; a pass releases with no mesh reset; a chip still off, a 77 (an older failed verdict standing or not), a pass that did not run, a spent latch or no debt gets none) | `tests/test_post_kill_settle.py::test_a_failed_check_after_the_bridge_reset_pays_the_owed_mesh_reset`, `tests/test_post_kill_settle.py::test_a_failed_check_after_the_below_floor_rescan_pays_the_owed_mesh_reset`, `tests/test_post_kill_settle.py::test_a_plain_exit_debt_is_paid_after_the_chips_own_rung_unless_the_latch_is_spent`, `tests/test_post_kill_settle.py::test_the_bridge_reset_alone_pays_no_mesh_reset` |
| I89 (release still needs a just-passed full check with fabric; a failed or unrun fabric pass keeps the hold; the power cycle still fires) | `tests/test_post_kill_settle.py::test_release_still_needs_the_full_check_with_fabric`, `tests/test_post_kill_settle.py::test_a_post_kill_fabric_that_fails_or_cannot_check_keeps_the_hold`, `tests/test_post_kill_settle.py::test_a_failed_post_kill_check_still_climbs_to_the_power_cycle` |
| I89 (one `post_kill_settle` event and log line per post-kill reset, none without a debt) | `tests/test_post_kill_settle.py::test_one_post_kill_settle_event_and_line_per_reset`, `tests/test_post_kill_settle.py::test_no_post_kill_settle_without_a_debt` |
| I90 (a hold carried into an escalation's boot reads as the pending startup check, old detail inside, hold unchanged; no wrapper without an escalation) | `tests/test_fsm.py::test_a_hold_carried_into_a_power_cycled_boot_reads_as_its_pending_startup_check`, `tests/test_fsm.py::test_a_boot_without_an_escalation_keeps_the_carried_detail_as_it_was` |
| I90 (the wrapper never nests across boots or restarts; a tenant's hold still reads as a tenant's) | `tests/test_fsm.py::test_the_pending_wrapper_never_nests_across_boots_or_restarts`, `tests/test_device_safety.py::test_a_tenant_hold_carried_into_a_cycled_boot_still_reads_as_a_tenants` |
| I69 (a reaped leftover skips before the debt: no reset, debt kept, no wait; a reboot drops it and the startup full check runs; a cooldown skips and clears it with no wait) | `tests/test_job_kill_reset.py::test_a_reaped_leftover_defers_the_debt_with_no_reset_and_no_wait`, `tests/test_job_kill_reset.py::test_a_debt_inside_a_failed_resets_cooldown_is_skipped_with_no_wait` |
| I69 (a failed job that left chips at the busy AI clock owes the reset; an idle clock, an exit 0 or our own reset's kill owes none; nor does an off-bus chip's 0xFFFFFFFF read) | `tests/test_job_kill_reset.py::test_a_failed_job_that_left_the_clock_busy_owes_the_reset`, `tests/test_job_kill_reset.py::test_no_clock_debt_for_a_closed_device_an_exit0_or_our_own_kill`, `tests/test_job_kill_reset.py::test_an_off_bus_clock_read_is_not_a_busy_clock` |
| I69 (a preempt cut that left healthy chips takes the quick after-cut check and no reset; every other reading, a SIGKILL, a reset in flight, an owed reset and a disabled core-state check keep the reset and the full check) | `tests/test_cut_quick_check.py` (all) |
| I74 (the startup gate pays an open debt: one reset, one full check after it, no pass before; a failed check stays held; the read-only probe leaves it; a later debt is paid by the post-job gate) | `tests/test_job_kill_reset.py::test_the_startup_gate_pays_an_open_debt_with_one_full_check`, `tests/test_job_kill_reset.py::test_a_failed_startup_kill_check_stays_held`, `tests/test_job_kill_reset.py::test_the_read_only_startup_probe_leaves_the_debt`, `tests/test_job_kill_reset.py::test_a_debt_owed_after_the_startup_check_is_paid_by_the_post_job_gate` |
| I75 | `tests/test_device_safety.py::test_a_startup_hold_behind_a_readopted_job_is_lifted_by_the_startup_gate_not_reset`, `tests/test_device_safety.py::test_a_failed_startup_gate_behind_a_readopted_job_escalates_on_the_next_tick`, `tests/test_device_safety.py::test_a_startup_gate_stuck_past_its_bound_no_longer_holds_off_the_ladder`, `tests/test_device_safety.py::test_idle_relift_leaves_a_startup_hold_to_the_pending_startup_gate`, `tests/test_preemptable.py::test_one_hold_bound_tick_ends_a_readopted_preemptable_job_end_to_end` |
| I75 (the stand-down is re-read under the lock and at the ladder's tenant check: a job ending mid-run gets no reset before the gate) | `tests/test_device_safety.py::test_a_readopted_job_ending_during_a_forced_run_gets_no_reset_before_the_startup_gate`, `tests/test_device_safety.py::test_a_failed_startup_gate_after_a_job_ended_during_a_forced_run_escalates_next_tick`, `tests/test_device_safety.py::test_idle_relift_gives_no_reset_when_the_readopted_job_ends_inside_the_ladder`, `tests/test_ladder_v2.py::test_the_i75_stand_down_blocks_only_inside_the_escalate_that_carries_it`, `tests/test_ladder_v2.py::test_escalate_carries_the_stand_down_only_for_its_own_run`, `tests/test_classac_power_cycle_direct.py::test_the_deadline_climb_cycles_past_an_unreadable_scan_but_never_a_tenant` |
| I75 (a hold already open over a running re-adopted job still defers on `job_running`; off-bus and non-rearmable forced kinds never wait on the gate; a failed gate gets the spec 04 I76 ladder then one power cycle) | `tests/test_device_safety.py::test_a_running_readopted_job_still_defers_the_startup_hold_on_job_running`, `tests/test_device_safety.py::test_idle_relift_meets_a_running_readopted_job_on_job_running`, `tests/test_device_safety.py::test_an_offbus_startup_hold_keeps_its_one_shot_while_the_startup_gate_is_pending`, `tests/test_device_safety.py::test_a_forced_run_whose_window_cannot_be_given_back_is_not_deferred_to_the_startup_gate`, `tests/test_device_safety.py::test_a_failed_startup_gate_behind_a_readopted_job_gets_the_bound_ladder_then_one_power_cycle` |
| I75 (no hold episode opens behind a live re-adopted job naming no fault, and nothing escalates past 10 min; any fault opens it at once; a restored startup episode is dropped, a restored fault episode keeps its clock; the jobs' end opens a fresh hold that only a full check with fabric lifts, a short link count fails; a failed gate gets the bound ladder 600 s after the job's end however long the gate's device op ran, then one power cycle; a fault hold over the job pages once and runs the ladder at its end) | `tests/test_readopt_hold_clock.py::test_a_live_readopted_job_opens_no_hold_and_nothing_escalates_past_10_min`, `::test_anything_that_names_a_fault_opens_the_hold_at_once`, `::test_a_restored_startup_episode_is_dropped_and_a_restored_fault_episode_keeps_its_clock`, `::test_the_jobs_end_opens_a_fresh_hold_that_only_a_full_check_with_fabric_lifts`, `::test_a_failed_startup_gate_after_the_job_gets_the_bound_ladder_by_600_s_after_its_end`, `::test_a_fault_hold_over_a_readopted_job_pages_once_and_runs_the_ladder_when_the_job_ends` |
| I75 (a re-adopted job serves only up to its stated end, whose grace covers the broker's whole stop: past it the hold opens from the restart, the bound pages the job named, the watchdog flags the hold, and the ladder runs once it leaves; while it serves, no stuck-hold event or alert, one deadline after its end if the hold stands) | `tests/test_device_safety.py::test_a_readopted_job_serves_the_startup_hold_only_up_to_its_stated_end`, `tests/test_device_safety.py::test_the_stuck_hold_watchdog_counts_a_readopted_job_from_its_end`, `tests/test_device_safety.py::test_a_readopted_job_the_broker_is_stopping_serves_until_the_stop_s_bound`, `tests/test_preemptable.py::test_only_a_yield_at_once_job_may_ask_for_4_hours` |
| I75 (no hold, bound or page while a re-adopted job serves; the gate's full check first at its end; a failed, hung or never-run check gets one ladder within 10 min of the job's end, then one power cycle; a scope outliving its job is bounded from its `finished_at`; a pre-restart fault hold keeps its clock) | `tests/test_device_safety.py::test_replay_a_20_min_readopted_job_then_the_startup_check`, `tests/test_device_safety.py::test_a_hung_startup_check_gets_the_ladder_by_its_bound_after_the_readopted_jobs_end`, `tests/test_device_safety.py::test_replay_a_1_min_readopted_job_whose_startup_check_fails_or_never_runs`, `tests/test_device_safety.py::test_a_fault_hold_from_before_the_restart_keeps_its_clock_behind_a_readopted_job` |
| I76 | `tests/test_device_safety.py::test_health_names_a_startup_hold_behind_a_live_readopted_job_as_no_fault`, `tests/test_device_safety.py::test_the_startup_check_still_runs_and_gates_the_queue_after_the_readopted_job_ends`, `tests/test_device_safety.py::test_a_startup_check_that_passes_after_the_readopted_job_releases_the_queue`, `tests/test_device_safety.py::test_the_startup_check_reports_when_it_began_and_its_deadline`, `tests/test_device_safety.py::test_killing_the_readopted_job_drops_the_startup_verify_state_and_still_owes_the_reset`, `tests/test_device_safety.py::test_a_fault_during_the_startup_verify_state_reads_as_a_fault`, `tests/test_device_safety.py::test_the_startup_verify_state_hides_no_hold_bound`, `tests/test_device_safety.py::test_the_startup_verify_report_never_hides_or_delays_the_10min_hold_bound`, `tests/test_device_safety.py::test_fsm_json_names_the_readopted_job_while_it_runs_and_clears_when_it_ends`, `tests/test_device_safety.py::test_fsm_json_readopted_jobs_clear_on_release`, `tests/test_device_safety.py::test_a_same_boot_restart_that_readopts_no_job_empties_a_stale_fsm_json_list`, `tests/test_device_safety.py::test_fsm_json_readopted_jobs_empty_when_the_job_is_gone_or_a_fault_shows`, `tests/test_fsm.py::test_readopted_jobs_persist_and_survive_a_same_boot_restart`, `tests/test_fsm.py::test_readopted_jobs_clear_on_release_and_on_down`, `tests/test_fsm.py::test_readopted_jobs_clear_when_the_job_ends`, `tests/test_fsm.py::test_an_fsm_file_without_readopted_jobs_still_loads`, `tests/test_fsm.py::test_startup_check_in_progress_is_set_while_the_check_runs_and_cleared_by_its_end` |
| I78 | `tests/test_hold_lift_full_check.py::test_the_release_funnel_lifts_only_on_a_fresh_passing_fabric_verdict`, `tests/test_hold_lift_full_check.py::test_the_startup_and_post_reset_releases_refuse_a_missing_link`, `tests/test_hold_lift_full_check.py::test_a_pass_from_before_the_fault_or_too_long_ago_is_refused`, `tests/test_hold_lift_full_check.py::test_a_rung_recovered_outcome_lifts_only_on_a_passing_fabric_verdict`, `tests/test_hold_lift_full_check.py::test_an_eth_frozen_hold_lifts_only_on_a_passing_full_check`, `tests/test_hold_lift_full_check.py::test_an_off_bus_floor_hold_lifts_only_on_a_passing_full_check`, `tests/test_hold_lift_full_check.py::test_a_down_off_bus_recheck_lifts_only_on_a_passing_full_check`, `tests/test_hold_lift_full_check.py::test_a_handed_off_hold_with_no_power_cycle_lifts_only_on_a_passing_full_check`, `tests/test_hold_lift_full_check.py::test_a_foreign_holder_hold_lifts_only_on_a_passing_full_check`, `tests/test_hold_lift_full_check.py::test_an_operator_reset_releases_only_on_a_passing_full_check`, `tests/test_hold_lift_full_check.py::test_an_operator_reset_whose_release_the_funnel_refuses_reports_unverified`, `tests/test_hold_lift_full_check.py::test_replay_a_missing_link_hold_survives_every_lift_attempt_until_a_full_pass`, `tests/test_startup_fabric_hugepages.py::test_a_77_only_hold_with_a_link_drop_climbs_the_ladder_not_released``tests/test_hold_lift_gate.py::test_a_dirty_hold_with_no_fresh_pass_runs_the_full_check_pre_job`, `tests/test_hold_lift_gate.py::test_a_gate_whose_check_passed_still_lifts_only_through_the_funnel`, `tests/test_hold_lift_gate.py::test_the_post_job_gate_lifts_a_dirty_hold_only_on_a_passing_full_check`, `tests/test_hold_lift_gate.py::test_the_kill_reset_gate_lifts_only_on_a_passing_full_check_after_the_reset`, `tests/test_hold_lift_full_check.py::test_a_post_job_wrapper_pass_with_a_port_missing_holds_and_admits_no_job`, `tests/test_hold_lift_full_check.py::test_a_kill_reset_whose_full_check_still_finds_the_port_missing_never_releases`, `tests/test_hold_lift_full_check.py::test_every_release_event_carries_the_passing_fabric_verdict_and_a_short_link_releases_nothing`, `tests/test_hold_lift_full_check.py::test_a_reset_that_brings_the_port_back_releases_on_a_passing_verdict`, `tests/test_cut_quick_check.py::test_a_hold_opened_between_the_cut_check_and_the_release_stays_held`, `tests/test_cut_quick_check.py::test_the_cut_exemption_lifts_no_episode_but_the_cut_jobs_own` |
| I12/I78 inside a reset backoff the pre-job gate runs no full check and keeps the job waiting; outside one, or when the backoff is not the hold's failed exit-0 mesh reset, the held, dirty device's one full check runs | `tests/test_present_mesh_failed_reset.py::test_prejob_gate_runs_no_fabric_pass_during_a_backoff`, `::test_prejob_gate_still_runs_its_full_check_outside_a_backoff`, `::test_prejob_gate_runs_its_full_check_when_the_backoff_is_not_a_failed_full_check`, `::test_an_operator_reset_records_whether_it_exited_non_zero` |
| I79 (early off-bus watch: kernel AER/node signal samples sooner; confirm bounds 4 s whole-mesh, 1.5 s lone chip; lift path unchanged) | `tests/test_offbus_early_watch.py` (all: signal source, arming, early confirmation for A and B1, transient-AER and sub-bound blip debounce, housekeeping/relift cadence, no lift) |
| I79 (no sample gap under `FAST_SAMPLE_SEC`; a storm keeps the fast cadence at most `FAST_MAX_SEC`, re-arms after a quiet window; a reset arms nothing) | `tests/test_offbus_early_watch.py::test_a_sustained_aer_storm_keeps_every_gap_and_is_capped`, `test_a_capped_storm_rearms_only_after_a_quiet_window`, `test_the_arming_edge_never_samples_sooner_than_the_fast_interval`, `test_a_reset_moves_the_baseline_without_arming` |
| I79 (each AER class is counted apart; the signal's reason names the class that rose, and no class when none is counted) | `tests/test_offbus_early_watch.py::test_link_signals_counts_each_aer_class_apart`, `tests/test_offbus_early_watch.py::test_the_aer_reason_names_the_class_that_rose`, `tests/test_offbus_early_watch.py::test_an_aer_rise_with_no_class_count_names_no_class` |
| I79/I66 (two fast all-ones samples mark the chip lost before the confirm bound; one gated real read while it is pending) | `tests/test_offbus_early_watch.py::test_two_fast_all_ones_samples_mark_a_chip_lost_before_the_confirm_bound`, `test_two_fast_blackout_samples_mark_every_chip_lost_before_the_confirm_bound` |
| I79 (a lone chip's first all-ones read arms the window and confirms at the bound, also at a running window's tail, inside the storm cap; one that answers again is not confirmed; a blackout or a recovery step arms nothing) | `tests/test_offbus_early_watch.py::test_a_lone_chip_s_first_all_ones_read_arms_the_watch_and_confirms_at_the_bound`, `test_a_lone_chip_s_first_all_ones_read_at_a_window_s_tail_still_confirms_at_the_bound`, `test_a_first_all_ones_read_at_a_capped_storm_s_tail_never_stretches_the_cap`, `test_a_lone_chip_that_answers_again_after_its_first_all_ones_read_is_not_confirmed`, `test_a_first_all_ones_read_arms_nothing_on_a_blackout_or_under_a_recovery_step` |
| I79 (the confirm bound holds across the window end and the storm cap, for the per-chip, blackout, all-gone and short-count paths; a later reading keeps the regular proof; an isolated chip's node arms nothing) | `tests/test_offbus_early_watch.py::test_the_confirm_bound_holds_across_the_end_of_a_fast_window`, `test_a_pending_chip_past_the_window_still_gets_its_real_read`, `test_a_reading_that_began_after_the_window_keeps_the_regular_proof`, `test_a_chip_the_sampler_isolated_arms_nothing_when_its_node_leaves` |
| I80 | `tests/test_health_held_during_op.py::test_health_stays_held_while_a_forced_rung_runs`, `tests/test_health_held_during_op.py::test_health_lifts_the_hold_only_when_the_gate_passes_inside_the_op`, `tests/test_health_held_during_op.py::test_a_routine_op_on_a_device_that_was_not_held_does_not_read_held`, `tests/test_health_held_during_op.py::test_a_hold_opened_inside_an_op_keeps_its_held_since_after_the_op`, `tests/test_health_held_during_op.py::test_a_closed_episodes_held_since_never_carries_into_the_next_hold`, `tests/test_health_held_during_op.py::test_a_rehold_inside_the_carry_window_reports_the_carried_start_in_and_after_the_op`, `tests/test_health_held_during_op.py::test_an_in_window_rehold_inside_an_op_with_no_read_keeps_the_carried_start_after_it`, `tests/test_health_held_during_op.py::test_an_in_window_rehold_outside_an_op_reports_the_carried_start`, `tests/test_health_held_during_op.py::test_a_read_before_an_in_window_reholds_verdict_yields_to_the_carried_start` |
| I81 | `tests/test_validator_not_built.py::test_the_not_built_read_speaks_only_for_the_pinned_validator`, `tests/test_validator_not_built.py::test_a_post_reset_77_with_the_validator_not_built_takes_no_eth_training_wait`, `tests/test_validator_not_built.py::test_the_post_reset_log_names_the_missing_validator_not_a_trained_link`, `tests/test_validator_not_built.py::test_an_operators_own_fabric_check_keeps_the_eth_training_wait`, `tests/test_validator_not_built.py::test_health_shows_whether_the_validator_is_built`, `tests/test_validator_not_built.py::test_the_build_is_requested_once_per_hold_episode_without_blocking`, `tests/test_validator_not_built.py::test_no_build_request_without_systemd_or_root`, `tests/test_validator_not_built.py::test_a_hung_build_request_is_bounded`, `tests/test_validator_not_built.py::test_the_watch_requests_the_build_then_lifts_only_on_a_passing_full_check`, `tests/test_validator_not_built.py::test_an_idle_relift_on_a_not_built_validator_never_resets_or_lifts`, `tests/test_validator_not_built.py::test_the_10_min_bound_still_forces_a_not_built_hold` |
| I82 | `tests/test_fabric_killed_by_dead_chip.py::test_a_fabric_check_killed_by_dead_chip_isolation_is_no_verdict`, `tests/test_fabric_killed_by_dead_chip.py::test_the_kill_mark_is_read_once_and_a_later_pass_settles_the_debt`, `tests/test_fabric_killed_by_dead_chip.py::test_a_minus_9_the_isolation_did_not_cause_keeps_its_old_verdict`, `tests/test_fabric_killed_by_dead_chip.py::test_dead_chip_isolation_marks_the_fabric_check_killed_and_no_lift_follows`, `tests/test_fabric_killed_by_dead_chip.py::test_isolation_with_no_fabric_check_in_flight_marks_nothing`, `tests/test_fabric_killed_by_dead_chip.py::test_the_gate_never_logs_healthy_nor_clears_dirty_while_a_chip_is_isolated`, `tests/test_fabric_killed_by_dead_chip.py::test_a_killed_pass_with_no_chip_still_isolated_keeps_the_hold_dirty`, `tests/test_fabric_killed_by_dead_chip.py::test_a_clean_record_with_a_chip_isolated_is_marked_dirty_not_held_clean` |
| I83 (detach before kill; no kill without a detach; a blocked remove refuses in time, latches PCI-wedged and skips the rescan) | `tests/test_pci_wedged_latch.py::test_b_a_later_rescan_behind_a_blocked_write_fails_fast_and_starts_no_thread`, `tests/test_inflight_reader_cut.py::test_a_failed_post_reset_chip_reading_all_ones_is_detached_before_its_readers_are_killed`, `tests/test_inflight_reader_cut.py::test_a_chip_that_cannot_be_detached_keeps_every_reader_alive`, `tests/test_inflight_reader_cut.py::test_one_failed_detach_of_two_kills_no_reader`, `tests/test_inflight_reader_cut.py::test_with_no_detach_wired_nothing_is_killed`, `tests/test_inflight_reader_cut.py::test_no_reader_means_no_detach_and_no_kill`, `tests/test_inflight_reader_cut.py::test_a_chip_the_cut_removes_is_readded_by_the_closing_rescan_when_it_answers`, `tests/test_inflight_reader_cut.py::test_a_remove_that_blocks_refuses_the_cut_in_time`, `tests/test_inflight_reader_cut.py::test_a_kill_that_overruns_its_bound_is_journaled`, `tests/test_inflight_reader_cut.py::test_a_blocked_remove_skips_the_closing_rescan`, `tests/test_below_floor_offbus_ladder.py::test_a_remove_blocked_in_the_kernel_still_lets_the_bound_reach_the_power_cycle`, `tests/test_device_safety.py::test_an_isolated_chip_rung_blocked_in_the_kernel_fails_in_bounded_time` |
| I83 (trigger: the POST_RESET failure line, cleared per reset; one confirming read of the failed chips only; ENODATA in the driver wait reads as absent and cuts nothing) | `tests/test_inflight_reader_cut.py::test_the_watch_records_post_reset_failures_split_across_reads`, `tests/test_inflight_reader_cut.py::test_a_reset_that_is_not_a_mesh_reset_records_nothing`, `tests/test_inflight_reader_cut.py::test_post_reset_failures_are_cleared_at_each_reset_start`, `tests/test_inflight_reader_cut.py::test_an_unreadable_failed_chip_is_not_cut`, `tests/test_inflight_reader_cut.py::test_only_the_failed_chips_are_read`, `tests/test_inflight_reader_cut.py::test_enodata_in_the_driver_wait_reads_as_absent_and_cuts_nothing` |
| I83 (cut after tt-smi exits, before the bounded closing rescan, which re-adds a removed chip that answers; the broker and the reset are never cut) | `tests/test_inflight_reader_cut.py::test_the_mechanism_is_wired_to_the_samplers_cut`, `tests/test_inflight_reader_cut.py::test_a_post_reset_failure_is_cut_after_tt_smi_exits_and_before_the_closing_rescan`, `tests/test_inflight_reader_cut.py::test_a_chip_the_cut_removes_is_readded_by_the_closing_rescan_when_it_answers`, `tests/test_inflight_reader_cut.py::test_a_closing_rescan_that_blocks_is_bounded`, `tests/test_inflight_reader_cut.py::test_the_cut_never_selects_the_broker_the_reset_or_their_children`, `tests/test_inflight_reader_cut.py::test_reclaim_select_replaces_the_tenant_rule`, `tests/test_inflight_reader_cut.py::test_a_cancel_during_the_cut_still_settles_the_pollers` , `tests/test_preemptable.py::test_the_cut_of_inflight_readers_keeps_its_own_10_s` |
| I83 (a reset whose tt-smi gave up at its driver wait logs its one line as a FAILED reset, spec 04 I97) | `tests/test_mesh_reset_readd.py::test_a_reset_whose_tt_smi_gave_up_at_its_driver_wait_is_logged_as_failed` |
| I84 | `tests/test_deadchip_detach_before_kill.py::test_every_kill_and_poller_stop_comes_after_the_detach`, `tests/test_deadchip_detach_before_kill.py::test_a_failed_detach_kills_nobody_and_keeps_the_hold`, `tests/test_deadchip_detach_before_kill.py::test_one_failed_detach_of_two_kills_nobody`, `tests/test_deadchip_detach_before_kill.py::test_with_no_detach_wired_nobody_is_killed`, `tests/test_deadchip_detach_before_kill.py::test_a_hung_detach_is_bounded_and_the_loop_stays_responsive`, `tests/test_deadchip_detach_before_kill.py::test_a_reset_that_started_before_the_kill_keeps_every_holder`, `tests/test_deadchip_detach_before_kill.py::test_another_all_ones_chip_not_yet_detached_defers_the_kill_to_its_own_valve`, `tests/test_deadchip_detach_before_kill.py::test_a_chip_whose_earlier_detach_failed_blocks_every_later_kill`, `tests/test_deadchip_detach_before_kill.py::test_the_broker_never_signals_itself`, `tests/test_deadchip_detach_before_kill.py::test_the_first_all_ones_sample_leaves_the_poller_stop_to_the_detach`, `tests/test_deadchip_detach_before_kill.py::test_a_failed_or_timed_out_detach_stops_the_pollers_once_and_kills_nobody`, `tests/test_deadchip_detach_before_kill.py::test_a_failed_remove_beside_an_untried_chip_stops_the_pollers_on_the_next_sample`, `tests/test_deadchip_detach_before_kill.py::test_a_failed_remove_under_a_live_reset_leaves_the_poller_stop_to_the_reset` |
| I84 with spec 04 I76: the valve's remove that returns past its bound with the chip's nodes gone is kept as removed, latches nothing and asks for no power cycle | `tests/test_late_pci_remove.py::test_the_valve_keeps_a_late_remove_and_asks_for_no_power_cycle` |
| I84 a refusal's holders reach the power cycle at the I76 bound; the record lifts nothing and only a passing full check with fabric clears it | `tests/test_deadchip_refused_bound.py::test_a_refused_holder_gets_the_power_cycle_at_the_bound`, `tests/test_deadchip_refused_bound.py::test_the_refusal_record_lifts_nothing_and_only_a_passing_full_check_clears_it` |
| I85 | `tests/test_hold_escalation_status.py::test_a_fresh_hold_names_the_watchdogs_own_next_rung`, `tests/test_hold_escalation_status.py::test_the_ten_minute_mark_and_the_cooldown_come_from_the_broker_clocks`, `tests/test_hold_escalation_status.py::test_each_logged_step_moves_the_stage`, `tests/test_hold_escalation_status.py::test_a_power_cycle_request_is_read_from_disk_and_survives_a_restart`, `tests/test_hold_escalation_status.py::test_another_episodes_power_cycle_is_not_this_ones`, `tests/test_hold_escalation_status.py::test_the_bound_ladder_ran_before_a_restart`, `tests/test_hold_escalation_status.py::test_a_running_ladder_and_a_tenant_say_so`, `tests/test_hold_escalation_status.py::test_reading_it_moves_no_clock`, `tests/test_hold_escalation_status.py::test_the_hold_row_keeps_its_name`, `tests/test_hold_escalation_status.py::test_a_new_episode_and_the_release_clear_the_stage`, `tests/test_hold_escalation_status.py::test_not_held_reports_no_escalation`, `tests/test_hold_escalation_status.py::test_a_forced_pass_updates_the_stage_and_keeps_the_hold` |
| I86 | `tests/test_offbus_abort_readers.py::test_link_signals_counts_advisory_nonfatal_and_names_each_chip_path`, `tests/test_offbus_abort_readers.py::test_an_aer_rise_on_the_chips_path_confirms_on_the_first_all_ones_sample`, `tests/test_offbus_abort_readers.py::test_an_aer_rise_during_the_sample_confirms_on_that_sample`, `tests/test_offbus_abort_readers.py::test_a_stalled_sample_begun_just_after_a_step_is_not_confirmed_by_the_steps_own_errors`, `tests/test_offbus_abort_readers.py::test_no_false_trigger_from_another_path_a_stale_rise_aer_alone_or_a_reset`, `tests/test_offbus_abort_readers.py::test_drop_during_the_fabric_check_stops_it_before_the_remove_and_keeps_the_hold`, `tests/test_offbus_abort_readers.py::test_drop_during_a_hold_escalation_check_stops_it_and_the_hold_stays`, `tests/test_offbus_abort_readers.py::test_a_finished_reader_is_not_signalled`, `tests/test_offbus_abort_readers.py::test_after_the_abort_only_a_fresh_full_fabric_pass_lets_the_hold_lift`, `tests/test_offbus_abort_readers.py::test_an_aer_rise_just_after_a_reset_corroborates_no_first_sample`, `tests/test_offbus_abort_readers.py::test_drop_during_the_snapshot_stops_it_before_the_remove_and_kills_it_after`, `tests/test_offbus_abort_readers.py::test_drop_during_the_eth_selftest_stops_it_before_the_remove_and_kills_it_after`, `tests/test_offbus_abort_readers.py::test_finished_snapshot_and_eth_selftest_are_not_signalled`, `tests/test_offbus_abort_readers.py::test_a_snapshot_the_valve_stopped_mid_run_gives_no_pass`, `tests/test_offbus_abort_readers.py::test_the_snapshot_runs_tracked_in_its_own_session_and_a_timeout_ends_it`, `tests/test_offbus_abort_readers.py::test_a_live_snapshot_is_tracked_so_the_valve_stops_and_kills_it`, `tests/test_offbus_abort_readers.py::test_an_eth_selftest_the_valve_stopped_mid_run_arms_nothing` |
| I87 | `tests/test_loop_stall.py::test_health_answers_within_a_second_while_the_chip_read_hangs`, `tests/test_loop_stall.py::test_the_first_read_waits_in_its_thread_not_on_the_loop`, `tests/test_loop_stall.py::test_concurrent_status_calls_share_one_read`, `tests/test_loop_stall.py::test_no_status_read_while_a_reset_step_owns_the_chips`, `tests/test_loop_stall.py::test_the_status_routes_build_their_payload_off_the_loop_read`, `tests/test_loop_stall.py::test_a_blocked_loop_is_logged_with_the_call_that_blocks_it`, `tests/test_loop_stall.py::test_a_free_loop_logs_nothing`, `tests/test_loop_stall.py::test_admission_reads_the_chips_off_the_loop`, `tests/test_loop_stall.py::test_a_decision_read_that_times_out_refuses`, `tests/test_loop_stall.py::test_a_hung_decision_read_never_piles_up_threads`, `tests/test_loop_stall.py::test_a_timed_out_read_never_counts_the_hold_fabric_only`, `tests/test_loop_stall.py::test_a_timed_out_read_never_lifts_a_hold`, `tests/test_loop_stall.py::test_a_readable_device_still_lifts_through_the_offloop_read`, `tests/test_loop_stall.py::test_no_async_path_reads_the_chips_on_the_loop_for_a_decision` |
| I88 | `tests/test_health_tenant_job_degraded.py::test_a_running_jobs_own_off_bus_reading_is_not_a_hold`, `tests/test_health_tenant_job_degraded.py::test_a_chip_still_off_when_the_job_ends_opens_the_hold_and_only_a_full_check_lifts_it`, `tests/test_health_tenant_job_degraded.py::test_an_open_hold_episode_still_reads_held_while_a_job_runs`, `tests/test_health_tenant_job_degraded.py::test_an_in_memory_verdict_under_a_running_job_still_reads_held` |
| I91 | `tests/test_pcie_aer_telemetry.py::test_snapshot_reads_both_ends_and_names_bdf_root_port_and_tray`, `tests/test_pcie_aer_telemetry.py::test_delta_lists_only_chips_with_errors_or_a_link_change`, `tests/test_pcie_aer_telemetry.py::test_delta_names_a_chip_that_left_the_bus_and_reads_nothing_of_it`, `tests/test_pcie_aer_telemetry.py::test_a_lost_chip_s_own_link_is_never_read`, `tests/test_pcie_aer_telemetry.py::test_a_chip_the_sampler_read_all_ones_is_not_read`, `tests/test_pcie_aer_telemetry.py::test_the_broker_s_snapshot_never_reads_the_link_of_a_chip_the_sampler_read_all_ones`, `tests/test_pcie_aer_telemetry.py::test_no_chip_link_is_read_while_a_reset_step_owns_the_chips`, `tests/test_pcie_aer_telemetry.py::test_an_all_ones_link_read_is_not_repeated_in_the_same_job_cycle`, `tests/test_pcie_aer_telemetry.py::test_no_write_and_no_config_space_read`, `tests/test_pcie_aer_telemetry.py::test_job_start_end_and_the_check_each_write_one_event_into_the_gate_record`, `tests/test_pcie_aer_telemetry.py::test_the_runner_snapshots_before_and_after_the_job_command_and_the_check_reads_them`, `tests/test_pcie_aer_telemetry.py::test_a_stalled_snapshot_is_left_out_after_its_bound`, `tests/test_pcie_aer_telemetry.py::test_the_gate_decides_the_same_with_or_without_the_telemetry` |
| I92 | `tests/test_aer_check_stop.py::test_a_burst_stops_every_reader_before_any_write_and_owes_a_full_pass`, `tests/test_aer_check_stop.py::test_the_stop_keeps_the_hold_and_the_earlier_pass_no_longer_vouches`, `tests/test_aer_check_stop.py::test_a_stopped_fabric_run_is_no_verdict`, `tests/test_aer_check_stop.py::test_a_burst_during_the_full_check_gate_fails_it_into_the_bounded_recovery`, `tests/test_aer_check_stop.py::test_a_reset_steps_own_aer_is_excused_then_a_real_burst_still_stops`, `tests/test_aer_check_stop.py::test_a_burst_split_over_two_polls_at_the_real_cadence_stops`, `tests/test_aer_check_stop.py::test_a_slow_rise_another_path_or_one_below_the_count_never_stops`, `tests/test_aer_check_stop.py::test_an_idle_watch_reads_only_kernel_memory_and_signals_nobody`, `tests/test_aer_check_stop.py::test_a_journal_stalled_in_fsync_delays_neither_signal`, `tests/test_aer_check_stop.py::test_boot_builds_the_watch_beside_the_sampler`, `tests/test_aer_check_stop.py::test_the_watch_runs_on_its_own_thread_and_stops`, `tests/test_own_read_fence.py::test_a_burst_with_no_proof_keeps_the_readers_stopped_until_the_broker_removed_the_chip`, `tests/test_own_read_fence.py::test_a_burst_chip_that_vanishes_while_its_readers_are_stopped_is_contained_before_the_kill`, `tests/test_own_read_fence.py::test_a_burst_chip_read_all_ones_after_the_stop_is_removed_before_the_kill`, `tests/test_aer_stop_contain.py::test_with_no_all_ones_burst_chip_the_stop_kills_only_once_the_chips_answer`, `tests/test_own_read_fence.py::test_a_pending_stop_never_signals_a_reader_started_after_its_readers_ended`, `tests/test_own_read_fence.py::test_a_pending_stop_kills_only_the_readers_it_stopped`, `tests/test_own_read_fence.py::test_a_reset_step_drops_a_pending_stop_and_its_check_is_never_killed_for_it`, `tests/test_own_read_fence.py::test_a_pending_stop_with_no_proof_ends_in_containment_within_its_cap`, `tests/test_own_read_fence.py::test_the_pending_stop_cap_is_three_fast_samples`, `tests/test_own_read_fence.py::test_the_cap_removes_only_the_unproven_chip_never_its_answering_sibling`, `tests/test_own_read_fence.py::test_a_chip_that_answered_after_the_stop_is_never_removed_at_the_cap`, `tests/test_own_read_fence.py::test_at_the_cap_chips_that_each_answered_are_killed_for_not_removed`, `tests/test_own_read_fence.py::test_a_held_reader_stays_held_through_a_late_remove_s_grace_and_is_released_when_it_returns` |
| I94 | `tests/test_aer_stop_contain.py::test_an_all_ones_burst_chip_is_removed_before_any_reader_is_killed`, `tests/test_aer_stop_contain.py::test_with_no_all_ones_burst_chip_the_stop_kills_only_once_the_chips_answer`, `tests/test_aer_stop_contain.py::test_with_no_loop_the_watch_thread_still_removes_before_any_kill`, `tests/test_aer_stop_contain.py::test_a_failed_remove_kills_nobody_and_keeps_the_hold`, `tests/test_aer_stop_contain.py::test_a_pci_wedged_latch_skips_the_remove_and_keeps_the_hold`, `tests/test_aer_stop_contain.py::test_a_reset_that_took_the_chips_since_the_stop_refuses_and_keeps_the_hold`, `tests/test_aer_stop_contain.py::test_a_contained_chip_is_contained_once`, `tests/test_aer_stop_contain.py::test_the_contained_hold_runs_the_full_ladder_at_the_bound_then_the_host_rung`, `tests/test_aer_stop_contain.py::test_the_contained_hold_fails_the_full_check_gate_into_the_bounded_recovery`, `tests/test_aer_stop_contain.py::test_overlapping_valve_runs_kill_nobody_before_every_all_ones_chip_is_removed` |
| I95 | `tests/test_aer_stop_contain.py::test_the_stop_record_is_on_disk_when_the_process_dies_right_after_the_stop`, `tests/test_aer_stop_contain.py::test_a_journal_stalled_in_fsync_bounds_the_wait_and_delays_neither_signal`, `tests/test_aer_stop_contain.py::test_a_failed_journal_write_is_not_reported_on_disk` |
| I96 | `tests/test_dead_chip_watch.py::test_an_idle_drop_is_contained_by_the_watch_with_no_check_running`, `tests/test_dead_chip_watch.py::test_an_idle_all_ones_burst_is_contained_by_the_watch`, `tests/test_dead_chip_watch.py::test_a_drop_during_a_tenant_job_stops_the_job_before_the_remove_and_kills_it_after`, `tests/test_dead_chip_watch.py::test_a_drop_during_each_broker_check_stops_its_reader_before_the_remove`, `tests/test_dead_chip_watch.py::test_a_blocked_event_loop_does_not_delay_the_containment`, `tests/test_dead_chip_watch.py::test_a_benign_burst_kills_no_tenant`, `tests/test_dead_chip_watch.py::test_aer_and_node_churn_inside_a_reset_are_excused`, `tests/test_dead_chip_watch.py::test_a_blackout_keeps_the_class_a_c_path`, `tests/test_dead_chip_watch.py::test_a_job_holder_is_stopped_before_the_remove_and_killed_only_after_it`, `tests/test_dead_chip_watch.py::test_a_failed_remove_leaves_the_job_holder_stopped`, `tests/test_dead_chip_watch.py::test_the_chip_contained_row_carries_its_fields_and_latencies_within_budget`, `tests/test_dead_chip_watch.py::test_the_contained_hold_lifts_only_on_a_just_passed_full_check_with_fabric`, `tests/test_aer_stop_contain.py::test_with_no_loop_the_watch_thread_still_removes_before_any_kill`, `tests/test_dead_chip_watch_armed.py::test_an_armed_watch_logs_one_info_line_and_one_row`, `tests/test_dead_chip_watch_armed.py::test_no_link_signals_read_warns_not_armed`, `tests/test_dead_chip_watch_armed.py::test_a_thread_that_is_not_running_warns_not_armed`, `tests/test_dead_chip_watch_armed.py::test_a_read_listing_no_chip_warns_not_armed`, `tests/test_dead_chip_watch_armed.py::test_a_failing_read_warns_and_never_raises`, `tests/test_dead_chip_watch_armed.py::test_a_broken_watch_or_logger_never_raises`, `tests/test_dead_chip_watch_armed.py::test_the_report_only_reads_and_leaves_the_watch_as_it_was`, `tests/test_dead_chip_watch_armed.py::test_startup_reports_the_watch_right_after_starting_it`, `tests/test_own_read_fence.py::test_the_sampler_path_writes_its_containment_record_from_the_first_evidence`, `tests/test_own_read_fence.py::test_the_watch_path_record_names_its_path_and_first_evidence` |
| I97 | `tests/test_own_read_fence.py::test_a_snapshot_mid_chip_stops_at_its_next_read_and_the_remove_is_in_budget`, `tests/test_own_read_fence.py::test_without_the_fence_the_same_snapshot_holds_the_remove_past_its_budget`, `tests/test_own_read_fence.py::test_a_fence_set_mid_snapshot_stops_the_next_attribute_read`, `tests/test_own_read_fence.py::test_a_fence_ends_with_the_broker_s_own_reset_step`, `tests/test_own_read_fence.py::test_a_failed_fence_never_stops_the_containment`, `tests/test_own_read_fence.py::test_the_pre_reset_scan_never_detaches_a_chip_fenced_on_one_sample`, `tests/test_own_read_fence.py::test_the_pre_reset_scan_still_detaches_a_fenced_chip_a_real_read_finds_dead` |
| I98 | `tests/test_trace_off_critical_path.py::test_a_stalled_trace_fsync_does_not_delay_the_fast_watch`, `tests/test_trace_off_critical_path.py::test_a_stalled_trace_fsync_does_not_delay_the_hung_chip_poller_stop`, `tests/test_trace_off_critical_path.py::test_first_evidence_is_the_earliest_all_ones_read_not_the_check_time`, `tests/test_trace_off_critical_path.py::test_the_sampler_loop_stamps_all_ones_evidence_at_the_read`, `tests/test_trace_off_critical_path.py::test_a_full_trace_backlog_drops_the_row_and_never_blocks` |
| I79/I99 (a lone chip off the bus is removed within 5 s of its first evidence, all-ones first or AER first, with slow fsyncs and a slow kernel remove; a lone all-ones read that clears on the next sample is never contained; a reading right after a reset step keeps `FAST_CONFIRM_SEC`) | `tests/test_containment_latency.py` (all), `tests/test_offbus_early_watch.py::test_an_armed_watch_confirms_a_dead_chip_at_the_second_fast_sample`, `test_a_reading_that_began_right_after_a_reset_step_keeps_the_longer_bound` |
| I99 | `tests/test_containment_off_loop.py::test_a_remove_still_running_at_the_hard_bound_latches_pci_wedged`, `tests/test_containment_off_loop.py::test_slow_journal_state_and_log_writes_never_delay_the_stop_or_the_remove`, `tests/test_containment_off_loop.py::test_the_periodic_stats_write_runs_off_the_event_loop`, `tests/test_containment_off_loop.py::test_the_stats_write_keeps_its_file_and_current_link`, `tests/test_health_hold_report.py::test_a_fenced_chip_link_is_never_read_and_none_while_the_dead_chip_watch_is_armed`, `tests/test_removed_chip_rescan.py::test_the_records_file_write_never_holds_up_the_remove`, `tests/test_dead_chip_watch.py::test_a_remove_that_times_out_latches_pci_wedged_and_asks_for_the_power_cycle` |
| I101 | `tests/test_pcie_quiet.py` (all), `tests/test_health_hold_report.py::test_health_during_a_device_op_reads_no_chip_link_whoever_calls` |
| I101 the host-PCI stage of a check right after a reset step reads the links live (a link that retrained degraded fails it) while another task's reader is still served the cache | `tests/test_pcie_quiet.py::test_the_post_reset_check_reads_the_links_live_inside_the_settle_window`, `tests/test_pcie_quiet.py::test_a_check_pass_owns_the_window_from_its_start_host_pci_stage_included` |
| I114 | `tests/test_fabric_nonroot_scratch.py::test_nonroot_writes_only_under_its_own_state_dir`, `tests/test_fabric_nonroot_scratch.py::test_nonroot_unwritable_state_fails_closed_without_starting`, `tests/test_fabric_nonroot_scratch.py::test_root_path_unchanged`, `tests/test_fabric_nonroot_scratch.py::test_host_side_throw_is_unavailable_not_a_device_fault`, `tests/test_fabric_nonroot_scratch.py::test_host_side_words_never_mask_a_device_fault`, `tests/test_fabric_nonroot_scratch.py::test_check_child_gets_no_core_dump`, `tests/test_fabric_check_tenant_runtime.py::test_a_tenant_run_writes_under_a_private_tree_removed_at_exit`, `tests/test_fabric_check_tenant_runtime.py::test_the_private_tree_links_every_pinned_entry_but_generated`, `tests/test_fabric_check_tenant_runtime.py::test_a_failing_tool_still_removes_the_private_tree`, `tests/test_fabric_check_tenant_runtime.py::test_a_terminated_run_removes_the_private_tree`, `tests/test_fabric_check_tenant_runtime.py::test_an_unwritable_kernel_cache_moves_into_the_private_tree`, `tests/test_fabric_check_tenant_runtime.py::test_no_private_tree_is_cannot_check_before_the_tool_starts`, `tests/test_fabric_check_tenant_runtime.py::test_a_root_run_that_cannot_write_its_tree_gets_a_private_one`, `tests/test_fabric_check_tenant_runtime.py::test_a_root_run_with_a_writable_tree_uses_it_as_it_is`, `tests/test_fabric_check_tenant_runtime.py::test_a_tenants_failed_run_keeps_its_log_beside_the_configured_cache` |
| I116 | `tests/test_job_kill_reset.py::test_the_runner_owes_the_reset_for_every_job_end_without_exit_0`, `tests/test_job_kill_reset.py::test_a_failed_job_resets_before_the_full_pass_and_logs_it`, `tests/test_job_kill_reset.py::test_a_failed_check_after_the_pre_pass_reset_stays_held`, `tests/test_job_kill_reset.py::test_a_plain_exit_reset_says_so_and_a_kill_reset_says_kill`, `tests/test_job_kill_reset.py::test_a_plain_exit_debt_paid_outside_the_shortcut_says_plain_exit`, `tests/test_job_kill_reset.py::test_a_kill_reset_keeps_its_kill_text_and_cause`, `tests/test_job_kill_reset.py::test_a_plain_exit_that_takes_the_clean_exit_shortcut_runs_no_reset`, `tests/test_job_kill_reset.py::test_a_plain_exit_whose_eth_read_has_no_verdict_resets_before_the_full_pass`, `tests/test_job_kill_reset.py::test_a_broker_stop_debt_is_never_given_up_for_the_shortcut`, `tests/test_job_kill_reset.py::test_a_plain_exit_keeps_a_broker_stop_debt_still_open`, `tests/test_job_kill_reset.py::test_an_exit_0_gate_runs_no_reset_and_logs_skipped`, `tests/test_job_kill_reset.py::test_a_plain_exit_resets_for_job_aer_unless_every_row_is_correctable`, `tests/test_job_kill_reset.py::test_a_failed_job_whose_post_job_reads_are_clean_is_released_with_no_reset_and_no_check`, `tests/test_job_kill_reset.py::test_a_failed_job_that_left_a_core_running_resets_once_then_the_full_check`, `tests/test_job_kill_reset.py::test_a_failed_job_whose_core_read_is_unknown_resets_once_then_the_full_check`, `tests/test_job_kill_reset.py::test_a_failed_guest_job_with_no_known_layout_keeps_the_reset`, `tests/test_job_kill_reset.py::test_a_failed_job_never_gets_the_full_check_without_the_reset_first`, `tests/test_job_kill_reset.py::test_a_clean_self_yield_with_an_unknown_core_read_and_a_clean_eth_read_owes_no_reset`, `tests/test_job_kill_reset.py::test_a_clean_self_yield_that_left_a_core_running_still_resets_then_runs_the_full_check`, `tests/test_job_kill_reset.py::test_a_clean_self_yield_with_a_reset_debt_and_an_unknown_core_read_resets`, `tests/test_job_kill_reset.py::test_a_clean_self_yield_whose_eth_read_timed_out_resets_then_runs_the_full_check`, `tests/test_job_kill_reset.py::test_a_plain_nonzero_exit_with_an_unknown_core_read_still_resets_then_runs_the_full_check`, `tests/test_job_kill_reset.py::test_an_exit_75_after_a_broker_kill_or_a_signal_death_is_no_clean_self_yield`, `tests/test_job_kill_reset.py::test_only_a_handed_back_job_is_a_self_yield_in_the_core_state_job` |
| I118 | `tests/test_aer_ramp_pause.py` (all), `tests/test_fabric_open_tool.py::test_the_wrappers_aer_stop_count_is_the_brokers` |
| I119 | `tests/test_auto_fabric_setting.py` (all but the installer and job-refusal tests: the setting is off only for `0`; the monitor skips the pass and the eth read for every ask and logs the skip line; the default is unchanged; the router, debt and release; the startup check and its grep-able line; the startup check waits for the hugepage pool, then releases through the quick check; a pool that stays short keeps the hold, and the relift releases it once the pool is met; the operator-reset verify; `/health`) |
| I121 | `tests/test_fabric_open_stagger_patch.py` (all) |
| I122 | `tests/test_post_job_fabric_reuse.py` (all) |
| I123 | `tests/test_device_activity.py::test_the_layout_is_the_one_of_the_tree_the_holder_mapped_its_library_from` (and the layout cases next to it), `tests/test_core_state_post_job.py` (all: the three layout classes and their addresses, the ring block and its unused slots, at most two reads per core, the unknown layout and the guest-job reset, the guest-job refusal at submit and the admission of readable-tree and non-guest jobs, the classifier fixtures, the tree the job's processes ran from ahead of the one its environment names, the one-reader deadline, the address check on each chip's first core only, the reason an unknown layout names in the log; the per-chip counts on the probe line and the parser, the excuse for chips no job opened since the broker's own fabric check, a chip an earlier job opened since it, and every case that keeps counting, its INFO line), `tests/test_slurm_steps.py::test_a_pre_step_ends_the_fabric_checks_excuse_so_a_later_read_counts_every_chip`, `tests/test_device_activity.py::test_every_finished_job_tells_the_monitor_which_chips_it_opened`, `tests/test_eth_heartbeat_probe.py` (the probe's stub reads), `tests/test_job_kill_reset.py::test_a_clean_self_yield_with_an_unknown_core_read_and_a_clean_eth_read_owes_no_reset` (and the other clean self-yield and failed-job cases next to it), `tests/test_job_kill_reset.py::test_the_runner_tells_the_core_read_a_job_failed_only_for_a_clean_failure` |
| I125 | `tests/test_fabric_fail_logs.py` (all); `tests/test_fabric_killed_by_dead_chip.py::test_the_killed_line_names_each_chips_address_root_complex_seconds_and_last_step`, `::test_an_aer_reason_keeps_its_prefix_first_with_the_chip_suffix`, `::test_an_unknown_chip_reads_question_marks_and_a_reason_without_ids_is_unchanged` |
| I126 | `tests/test_fabric_check_context.py` (all); `tests/test_job_exit_file.py::test_the_runner_stamps_the_end_of_every_job_for_the_checks_context_log`, `tests/test_auto_fabric_setting.py::test_a_reset_through_the_funnel_stamps_its_start_and_its_end_for_the_checks_context_log`; `tests/test_startup_check_skip.py` (the funnel-stamp and runner-error tests); `tests/test_fabric_open_tool.py::test_the_wrapper_runs_the_tool_with_no_arguments_and_passes_on_exit_0` |
| I127 | `tests/test_startup_check_skip.py` (all) |
| I128 | `tests/test_fabric_open_tool.py::test_build_command_runs_the_tool_with_no_arguments`, `tests/test_fabric_open_tool.py::test_the_wrapper_runs_the_tool_with_no_arguments_and_passes_on_exit_0`, `tests/test_fabric_open_tool.py::test_the_wrapper_hands_the_hosts_chip_count_to_the_tool_and_passes_an_8_chip_host`, `tests/test_fabric_open_tool.py::test_a_card_host_with_no_declared_count_opens_the_chips_it_has`, `tests/test_fabric_open_tool.py::test_a_host_whose_count_is_known_is_never_judged_by_the_chips_found`, `tests/test_fabric_open_tool.py::test_a_card_host_that_shows_fewer_chips_than_before_fails`, `tests/test_fabric_open_tool.py::test_the_wrapper_refuses_an_option`, `tests/test_fabric_open_tool.py::test_the_wrapper_fails_a_tool_that_reports_failure`, `tests/test_fabric_open_tool.py::test_a_heap_abort_on_exit_after_a_clean_close_passes_and_says_so`, `tests/test_fabric_open_tool.py::test_any_other_crash_still_fails`, `tests/test_fabric_open_tool.py::test_an_exit_crash_never_hides_a_chip_gone_or_new_aer_errors`, `tests/test_fabric_open_tool.py::test_an_exit_crash_at_the_cap_is_still_no_verdict`, `tests/test_fabric_open_tool.py::test_the_wrapper_cannot_check_when_the_tool_is_missing`, `tests/test_fabric_open_probe_chip_count.py` (all), `tests/test_fabric_open_tool.py::test_the_wrappers_aer_stop_count_is_the_brokers` |
| I129 | `tests/test_restart_guard.py` (all) |
| I130 | `tests/test_prejob_clock_lift.py` (all), `tests/test_apply_host_config_render.py::test_prejob_clock_lift_set_reaches_the_unit`, `tests/test_apply_host_config_render.py::test_an_unset_knob_renders_no_line` |
| I131 | `tests/test_slow_link_contain.py` (all), `tests/test_offbus_early_watch.py::test_all_ones_during_a_jobs_own_reset_is_no_strike_until_the_excuse_ends`, `tests/test_offbus_early_watch.py::test_a_chip_the_jobs_reset_left_all_ones_is_picked_and_isolated_after_it`, `tests/test_offbus_abort_readers.py::test_an_aer_rise_during_a_jobs_own_reset_corroborates_no_first_sample` |
| I132 | `tests/test_link_guard.py` (all), `tests/test_install_modes.py::test_the_link_guard_is_installed_only_when_asked_for` |
| I133 | `tests/test_fabric_version_mismatch.py` (all) |
| I134 | `tests/test_iommu_mode.py` (all), `tests/test_iommu_mode_holds.py` (all), `tests/test_bridge_reset_arc_dead.py::test_the_iommu_mode_is_put_right_once_the_arc_of_the_chip_brought_back_is_up` |

Env vars named here (`TT_DEVICE_MCP_HEALTH_CHECK`, `TT_DEVICE_MCP_EXPECTED_CHIPS`,
`TT_DEVICE_MCP_FABRIC_CHECK_CMD`, `TT_DEVICE_MCP_ETH_HEARTBEAT_CMD`, `TT_DEVICE_MCP_RESET_MODE`,
relift/escalation switches) are behavioral toggles owned by this subsystem; the state-path and
override matrix is spec 06. Transports serving `/health` are spec 02.
