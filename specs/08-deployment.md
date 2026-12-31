<!--
SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.

SPDX-License-Identifier: Apache-2.0
-->

# Deployment

Scope: how the broker gets onto a host and stays current — `install.sh` mode dispatch, the
system-broker installer (`deploy/install-tt-device-broker.sh` + `deploy/apply-host-config.sh`),
the per-user installer (`deploy/install-user.sh`), autoupdate/reconcile
(`deploy/tt-device-autoupdate.sh`, `deploy/tt-device-reconcile.sh` + timer), the fabric-validator
pipeline (`deploy/install-fabric-validator.sh`, `deploy/tt-device-fabric-check.sh`,
`deploy/fabric-validator.pin`), the crash recorder (`deploy/install-crash-recorder.sh`,
`deploy/tt-crash-recorder.py`), the eth-heartbeat probe artifact
(`deploy/tt-device-eth-heartbeat-probe.py`), the idle-time health probe
(`deploy/tt-device-health-probe.{service,timer}`, `tt_device_mcp.health_probe`), client wiring (`deploy/tt-device-client-setup.sh`),
login-heal (`deploy/tt-device-mcp-login-heal.sh`), and the Slurm hooks (`deploy/slurm/prolog.sh`,
`deploy/slurm/epilog.sh`). Paths and variables are spec 06's; what the broker does once running is
specs 01–05. This spec owns the pipeline.

## Purpose

Two process shapes serve opposite hosts: the system broker (root + systemd, multi-tenant arbiter,
optionally device-locked) for shared machines, and the per-user standalone daemon (no sudo, no
lock) for containers and single-user boxes. The shapes differ in WHERE things live — unit or no
unit, root paths or a machine-local per-uid base — and in nothing else. Neither decides what
recovery this host gets; that is measured at boot from platform and privilege (spec 04 I17), so
there is no authority for an installer to select or persist. Deployment's job is to put the right
shape in the right place, to fail loudly when an install cannot actually serve, and — for the
fleet shape — to converge every host onto the tracked branch and current host config with no
manual re-runs. A silently broken install looks exactly like a broken device from the far end of a
job log, so every "installed" claim below is verified, not assumed.

## Invariants

- **I1 — Shared versus per-user mode is inferred from euid and systemd.** Bare `install.sh` picks the
  system broker only when euid is 0 *and* the systemd directory (`/run/systemd/system`,
  overridable as `SYSTEMD_DIR` for tests) exists; a normal user — or root in a container — gets
  the per-user daemon. `--broker`/`--user` force those modes, and an explicit `--broker`
  without systemd is refused, not degraded. `--link-guard` installs only the link guard (spec 03 I132,
  `deploy/install-link-guard.sh`: its own venv under `/opt/tt-device-link-guard` and
  `tt-device-link-guard.service`), never picked by inference and refused where the broker is active or enabled. The choice is about process shape and paths only —
  what this daemon may do to the device follows from spec 04 I17, not from which arm ran here.
- **I2 — The system installer builds from THIS tree, not a clone.** It pip-installs the checkout
  the script runs from into `/opt/tt-device-broker/venv` and stages a `--no-deps` wheel of the
  same tree. "broker == tree" is therefore checkable by diffing the installed `site-packages`
  against `src/` (the CLAUDE.md level-2 verification).
- **I3 — The system install fail-closes on broker `/health`.** After `enable` + `restart`, the
  installer polls `/health` over the unix socket (up to 30×1s) and exits non-zero with a
  `journalctl` hint if it never answers. `enable --now` returning is not proof of a serving
  broker.
- **I4 — The shipped sudoers must pass `visudo -c` or the apply aborts** — after removing the
  file, because a syntactically invalid file in `/etc/sudoers.d` breaks `sudo` for the whole
  host. Continuing would mark a build that silently dropped the smi grant as applied.
- **I5 — Timers are verified armed, not just enabled.** Both `tt-device-reconcile.timer`
  (installer) and `tt-device-fabric-validator.timer` (apply-host-config) get `enable --now`
  followed by an `is-active` check; either check failing aborts the install/apply. `enable` can
  report success on a masked/unarmed unit.
- **I6 — Every system install re-arms the reconcile timer** (`enable --now` at installer end,
  fail-closed per I5). Branch-testing footgun: stop the timer *before* installing a branch build
  (so a reconcile lap cannot re-pull `TTDEV_BRANCH` mid-test) and again *after* (the install
  re-armed it); leave it `inactive` but `enabled` — starting it reverts the host within ~60s.
- **I7 — An in-flight device operation is an unconditional bar to autoupdate.** The device-op
  inhibit lock (live pid) or a running `ttdev-reset-*` scope defers the update outright —
  restarting the broker mid-reset SIGTERMs the running `tt-smi` and half-resets the mesh. This
  bar is separate from the *busy/idle* gate (I24), which is always on: a busy box defers (I20), and
  the update applies at an idle lap, never under a running job. The broker does not bound an op: a
  reset scope that outlives `DEVICE_RESET_TIMEOUT_SEC` is left running, not killed mid-reset, and
  the lock's pid lives as long as the op. The lap neither waits for the op nor holds dispatch over
  it: it restarts nothing, leaves `installed.sha` on the old sha and the next lap retries. No bound
  lets a restart go over an op. One case is not an op under the broker: a broker that is down
  leaves at most a reset scope, its own unit, which the restart that starts the broker does not
  stop and whose end the new broker's startup waits for before its queue opens (I20); a live-pid
  lock still bars that restart.
- **I8 — Autoupdate marks a sha current only after every required stage lands.** Staging the
  deploy scripts (`reconcile.sh`, `client-setup.sh`, `autoupdate.sh`, `fabric-check.sh`,
  `eth-heartbeat-probe.py`) and the host-config apply are each fail-closed: on failure
  `installed.sha` stays at last-known-good so the next reconcile lap retries, and the broker is
  not restarted onto a half-applied host config. Every staged file must exist in `deploy/`. Before
  the venv install the full apply checks that every source it stages or runs is in the pulled tree,
  so a missing one changes nothing on the host. The apply also removes the retired
  `$ROOT/aiclk-ceiling.py` a long-gone updater staged.
- **I9 — A stray broker is detected and made loud, never killed.** Reconcile enumerates socket
  listeners (from `ss`, not `pgrep` — an ephemeral stdio adapter binds nothing) whose cmdline
  runs `tt_device_mcp.server` but whose cgroup is not `tt-device-broker.service`, and logs each
  to the journal, deduped on the pid set so a persistent stray logs on change, not every lap. It
  is not stopped automatically — it may be a deliberate per-user daemon.
- **I10 — The per-user install fail-closes on `daemon start`.** `daemon start` returns 0 only
  after confirming `/health` (or deferring to a live system broker); a non-zero aborts the
  install with the daemon-log path rather than reporting DONE over a daemon that cannot serve.
  The trailing `daemon status` is echo-only; a non-zero there is benign (deferred to the system
  broker).
- **I11 — Installs are idempotent and upgrade-correct.** The broker installer explicitly
  restarts the unit (`enable --now` does not restart an active unit, so a re-run would otherwise
  leave the old venv serving). The per-user installer stops any existing daemon first — trying
  both entry points it can be up from, the venv's own and the `$BINDIR` symlink, rather than
  gating on the symlink alone — because `daemon start` returns 0 on an already-running daemon
  and a re-run would otherwise report DONE with the previous build still serving.
- **I12 — The per-user installer writes nothing under `$HOME`,** and PATH wiring is print-only:
  every path the install itself needs (Claude wiring, daemon start) uses
  `$BINDIR` absolute, so the install works with `$BINDIR` off PATH. It builds its own venv —
  never `pip install --user` (refused inside an active virtualenv, and the tt-metalium image's
  active `/opt/venv` has no pip, and it would put a launcher in `~/.local/bin` — see the
  login-heal contract for why a copy there is a problem on a broker host).
- **I13 — Every per-user daemon start path yields the same daemon.** Direct start, foreground
  start, and stdio lazy start build one environment from one function. Nothing is persisted for
  them to read: health gating is on by default and the rungs are measured at boot (spec 04 I17).
- **I14 — The fabric validator is pinned and flips atomically.** Every host builds
  `fabric-validator.pin`'s exact tt-metal SHA into a SHA-keyed prefix; `current` is flipped via
  `ln -sfn` + `mv -Tf` only once the pinned binary exists, so a health check can never
  observe a half-built prefix. The build runs only out of band (systemd oneshot,
  retried hourly by its timer) — never inside the health gate or the updater — and it never
  competes with a box that serves: idle scheduling class on CPU and disk (`CPUSchedulingPolicy=idle`,
  `IOSchedulingClass=idle`, `Nice=19`), the lowest cgroup weights (`CPUWeight=1`, `IOWeight=1`), and
  a compile parallelism of a quarter of the cores (`TTDEV_VALIDATOR_JOBS` overrides). It is never
  paused for a job: the idle class yields to one. While a new pin builds, the fabric check runs the
  `current` build of the old pin; until any build lands it reports CANNOT CHECK (exit 77), which is
  no verdict and never a pass, so no hold lifts and no queue opens on a check that skipped fabric
  (spec 03).
  The one foreground run is a fresh install's, before the broker's first start (I25).
- **I15 — The eth-heartbeat probe's exit codes are the contract and a crash cannot forge
  FROZEN.** 0 = every measured core advancing; 3 = FROZEN (deliberate, evidenced — at least one
  up-link core measured); 77 = could not measure (attach failure, no device, any unexpected
  error). An unhandled Python exception exits 1, which the consumer folds to 77 — never to
  FROZEN.
- **I16 — The update source is a constant, not configuration. Only the branch is settable.**
  `autoupdate.sh` carries the repository URL as a readonly literal that interpolates nothing, so
  there is no key to set; the installer writes none. An operator chooses *which branch* to track and *whether* to track
  at all, never *where the code comes from*. This is what makes the update path credential-free
  **by construction rather than by convention**: a source that can be set can be set to a private
  repository, a private source needs a credential, and the constant is what stops a single edit
  to `/etc/default/tt-device-broker` creating that need. Root therefore fetches the
  public repository itself, into `$TTDEV_ROOT/src` created under `umask 077`: what lands there is
  installed as root on the same lap, so it may never sit anywhere an unprivileged user could
  write to it, and it is never briefly world-readable on the way. A clone that cannot be made, a
  host that cannot reach the network, and a branch that does not exist are each named and the lap
  exits 0 — no-op-and-say-so, retried next minute. A leftover directory that is not a repository
  is removed rather than left to fail every future lap. **The commit installed is the one the lap
  resolved and announced**, not `origin/$BRANCH` re-read afterwards: a deferral (I20) can last
  minutes, and a branch that moved in that window must not be installed unannounced under a sha
  `installed.sha` would then misname.
  **The one other source is also fixed in code**: a bare repository at `$TTDEV_ROOT/mirror.git`.
  A lap uses it instead of the public repository only when root alone can have filled it: it
  and `$TTDEV_ROOT` are real directories (not links), owned by root, writable by no group or
  other user, and it is bare; otherwise the public literal, unchanged. No fallback within a lap:
  a mirror that fails is reported like an unreachable repository. Each lap points the clone's
  `origin` at its choice before the fetch, both ways, and records a switch in the decision log
  (I22). Root reads the mirror as a local file, so neither source needs a credential. A source
  that keeps failing is named on the first failing lap of the outage only (the marker
  `$TTDEV_ROOT/.source-unreachable` holds when it began), and the first good fetch says
  once how long it lasted.

- **I17 — The idle-time health probe acts only on an idle broker, and pages once per episode.**
  `tt-device-health-probe.timer` (every 2 min) runs `python -m tt_device_mcp.health_probe` as root,
  in the broker's venv (apply renders it from `TTDEV_VENV`). It stands back, touching nothing,
  unless the broker's `/health` answers with no hold, `fsm_state` `healthy`, no degraded flag and no
  job running or queued, the restart-inhibit file (spec 06, `TT_DEVICE_MCP_DEVICE_OP_LOCK`) names no
  live device op, its device-op flock (spec 06 I8) is free, and no tenant holds the device outside
  the job table (spec 03 I13 holder scan; root and system accounts such as the pollers are not
  tenants, and an incomplete scan counts as a tenant). It asks again right before each action, so a
  broker that turns busy mid-lap stops it. The broker stops the pollers around a reset, and a probe
  that restarted them would fight it. Its actions are non-destructive only: a PCI bus rescan when
  fewer chips are present than expected (at most one per 30 min while short; the one write is made
  under the device-op flock, taken non-blocking, and skipped while the broker holds it), and
  `reset-failed` + `start` of a poller in the broker's own list (`TT_DEVICE_MCP_POLLER_SERVICES`,
  same default as the broker's) that is `failed` or `inactive` and enabled. A poller that is absent, disabled or masked is off on
  purpose and left off; one that is `activating` is systemd's to finish and is not restarted. After
  a start it waits the settle time and re-reads `/health` and the inhibit file; if a hold, a
  degraded flag, a non-healthy FSM or a device op appeared meanwhile, it stops the poller again. The
  residual window is that settle time: the I8 contract forbids holding the flock across a subprocess
  such as `systemctl start`, so a reset that begins inside it can meet the poller the probe just
  started until the probe stops it. The expected count is the broker's own (spec 03 I11:
  `TT_DEVICE_MCP_EXPECTED_CHIPS`, else the high-water `chip_baseline.json`, read and never written),
  so no chip count is hardcoded. The chip count, poller list, inhibit and flock files
  and health dir come from the running broker's environment unless the probe's unit sets them. What
  it cannot fix is logged as an `ALERT` line, once per episode: chips still missing after a
  rescan; a poller still down after a restart, down again within an episode (a flap), or
  `activating` for 3 laps in a row; AER fatal/non-fatal counters rising, at most once an hour. A
  poller's episode closes only after 3 laps in a row up, so a crash loop pages once; a first restart
  that comes up stays quiet. The first lap after a boot takes the AER counters as a baseline and
  pages nothing. Episodes and counters live in `health_probe_state.json` in the health dir and reset
  on reboot. Apply installs and arms it on every host (`TTDEV_HEALTH_PROBE=0` disarms it) and warns
  but does not abort if it will not arm. Only once the new timer is active does it retire the
  unmanaged `tt-health-probe.timer` it replaces: that timer is disabled and its unit files are moved
  aside to `*.retired-by-tt-device-mcp`, never deleted. An opted-out host, or one where the new
  timer did not arm, keeps the old timer running. Apply installs and arms the units only when the
  broker venv can import `tt_device_mcp.health_probe`; a venv without it gets no units, and a timer
  an earlier build left armed is stopped with a warning (it could only fail).
- **I18 — An applying update counts a box busy first, holds dispatch only on an idle one, and a
  queued job counts as busy.** The updater counts before it writes anything. Busy is: a broker
  child, a user process holding `/dev/tenstorrent`, an active `ttdev-job-*.scope` (a re-adopted job
  is no child of the new broker), or a persisted queued spec (`<log-dir>/queued/*.json`; a job
  queued behind one that has just ended would be dispatched seconds before the restart, which cuts
  its output pipe and fails it). A running broker job that the broker may preempt (a serving
  worker, which stays RUNNING while it has no work) is busy unless the serving owner's update
  window is open and the box's own idle command says its holder has nothing in flight (I24); a
  stream that holds a box is such a job. Only an idle count, or the window and that idle command's
  yes, writes the dispatch hold (spec 01 I18: `<pid>
  <epoch>` in `/run/tt-device-broker/dispatch-hold`, written under a temporary name and renamed into
  place, so the broker never reads it half-written), waits `TTDEV_HOLD_SETTLE_SEC` (default 2, under
  the broker's `PREEMPT_GRACE_SEC`) for a dispatch already past the broker's check to show up, and
  counts again under the hold. A job that appeared meanwhile removes the hold at once and defers
  (I20). The hold is never written over a running job that is not preemptable, or whose holder is
  not idle by the idle command or has no open window, because the broker counts a live hold as one more waiting job and
  preempts a no-time-limit job for it (spec 01 I20). Over an idle preemptable job the hold is the
  handover (I24): the broker's own preempt ends the job. An applying lap keeps the
  hold until `systemctl restart` returns (systemd also removes it with the RuntimeDirectory), so
  queued jobs wait, persisted, for the new broker. A lap that restarts nothing drops the hold at
  once, and so does an exit on any other path.
- **I19 — reconcile never revives a broker that is already starting or stopping.** Step 1 reads
  `systemctl is-active`: `activating`, `reloading` and `deactivating` are a job systemd already
  runs (the broker sits in `activating` through its startup check, minutes after a boot), so
  reconcile runs neither `reset-failed` nor `start` and logs "in progress" once per episode (the
  state is kept in `/run/tt-device-broker/reconcile_inprogress`, cleared once the broker is
  `active` or down). Every other non-`active` state is still reset and started.
- **I20 — A busy box defers: the update waits for an idle moment, and no job is drained,
  preempted or killed for it.** A lap that finds the box busy (I18, I24) before it holds dispatch
  logs `decision=deferred reason=busy (children=<n> holders=<n> scopes=<n> queued=<n>) ...`, writes
  no dispatch hold, and does no drain, preempt or restart, and the next lap, a minute later, looks
  again. No time bound, job cap or lap count forces an apply on a busy box: a stream or a
  long job holds the update back for as long as it runs. The one running job that does not hold it
  back is a preemptable job whose holder is idle inside an open update window (I24). The update applies at the first lap that
  finds the box idle: it takes the hold (I18), counts again under it, and a job that appeared in
  between releases the hold and defers the same way. After the install, just before
  `installed.sha` is written, the lap looks once more (I24) and restarts nothing if a job or a
  device op has appeared. A broker that is not running (not `active`, `activating`,
  `deactivating` or `reloading`) has no job to protect, so it counts no children and the restart
  starts it, over a listed reset scope too (the new broker's startup waits it out before its queue
  opens); only a live-pid device-op lock still bars it (I7). A device holder outside every broker
  job counts as busy like any other, since a restart would not free it. The restart after an apply
  is a broker start, so the queue opens only once the startup check (spec 03 I4: the
  forced fabric pass, after the 1G hugepage pool is ready) has passed, or the start qualifies for the
  skip of spec 03 I127 (the `last-apply` stamp this restart leaves is its mark).
- **I21 — Applies are rate-limited per box, and the limit only moves when an apply happens.**
  Every apply restarts the broker (except a docs/tests/CI/pre-commit/updater-only one, I29), and every start runs the
  full startup check, fabric traffic pass included (spec 03 I4), unless it is an apply restart on a running host whose
  record on disk shows nothing touched the chips since the last full pass (spec 03 I127), so a burst of pushes is a
  burst of restarts and mostly fabric passes, each holding the queue. The limit is on by default: `TTDEV_MIN_APPLY_INTERVAL_SEC` defaults to 1800 s
  in the script itself, so no box needs config to get it (0 turns it off). A lap that finds
  a new sha less than that long after the last apply exits 0 and says when the sha will apply; the
  first lap past the interval applies the newest sha, so a burst becomes one restart. The check
  runs before the device-op bar and the I18 hold, so a rate-limited lap holds nothing. The last
  apply is the epoch in `$ROOT/last-apply`, written just before `systemctl restart`, so an apply
  that fails before the restart is retried on the next lap; a missing, non-numeric or future stamp
  bars nothing; the stamp is read base 10. The dispatch hold and busy gate (I18, I20, I24)
  are unchanged, and the startup check after the restart is never deferred or shortened; it is skipped only under the spec 03 I127 rule, and the
  stamp this section writes is that rule's mark. **The limit applies to a
  healthy broker only**: the next sha may be the fix for a broker the last apply broke, so a lap
  inside the interval applies at once (past the rate limit; later gates may still defer it), and logs `rate limit skipped` with the reason, when the
  broker is not `active` (failed, activating, inactive), when its systemd `NRestarts` grew past the
  count saved in `$ROOT/last-apply-nrestarts` right after the last apply's restart (a crash loop),
  or when `/health` does not answer, reports `held`, or reports an FSM that is `recovering` or
  `down`. Skipping the limit does not skip the I23 recovery deferral: a held or
  recovering broker still waits for its recovery, at most that bound, and no longer. One exception: every start opens `recovering` with `fsm_why` `startup_unverified` and
  holds the device until its startup check passes (hugepage wait, 120 s, spec 03 I33, then one full
  gate pass with fabric, at most 436 s, spec 04). That broker is booting, not broken, and stays
  limited while it is within `STARTUP_BOUND` (600 s: 120 + 436 s plus 44 s for the restart) of the
  last apply and held for nothing but that check (`held` false while the gate runs, or
  `held_reason` `device unverified: ...`). Past the bound, held for a fault found during the check
  (a dirty episode), or after a failed check (which names its fault in `fsm_why`), it applies at
  once.
  Worst-case deploy latency of a sha to a healthy broker: `TTDEV_MIN_APPLY_INTERVAL_SEC` (1800 s by
  default) + one 60 s lap, then the first lap that finds the box idle (I20). A box that is never
  idle is never updated: no bound forces an apply over a running job or a stream. To a
  broken broker the limit adds
  nothing. The limit paces only when autoupdate applies a new sha; it gates no reset, ladder rung,
  power cycle or hold escalation. The by-hand escape is
  `rm $ROOT/last-apply`: the config file is sourced over the environment, so
  `TTDEV_MIN_APPLY_INTERVAL_SEC=0` on the command line does not override a configured value.
  **Bursts coalesce.** The interval alone paces a burst to one restart per interval for as long
  as the branch keeps moving. So a new sha also waits until the branch head has stayed the same
  for `APPLY_QUIET` (600 s) or the oldest sha not yet applied has waited `APPLY_BOUND` (3600 s),
  whichever comes first; then the interval and every gate below apply as before. Both are code
  defaults (`TTDEV_APPLY_QUIET_SEC`, `TTDEV_APPLY_BOUND_SEC` exist for tests; quiet 0 turns
  coalescing off); no box sets them. 600 s is above the gap between merges in a landing burst, so a
  burst is one apply, and is all a lone push waits; 3600 s is twice the interval, so a burst that
  never pauses restarts at most once an hour. Every lap records the head it saw in
  `$ROOT/pending-head` (`<first_seen> <sha> <sha_seen>`) before any gate can exit, so time spent
  waiting on the interval or another gate counts; an apply (with or without a restart) removes the
  record, and so does a lap that finds the branch back at the installed sha; a missing, bad or
  future time counts from now. Each host adds its own fixed stagger to both deadlines (I31). A
  broken broker (the reasons above) is not coalesced or staggered. The check
  runs before the rate limit, so a coalesced lap holds nothing either. With it, the worst-case
  latency to a healthy, idle broker is `APPLY_BOUND` + one lap (the interval counts from the apply
  before the sha was first seen, so it has ended by then), plus the wait for an idle lap on a busy box (I20).
- **I22 — Every update decision is logged with its time and both shas, where a reboot does not
  erase it.** A lap that has an update to make appends one line per decision to
  `<log-dir>/autoupdate.log` (`TTDEV_LOG_DIR`, default `/var/log/tt-device-broker`) and sends the
  same line to the journal under the tag `tt-device-autoupdate`: an ISO-8601 local time with its
  offset, `decision=` (`deferred`, `applied` or `failed`), `branch=`, `old=` and `new=` (full shas)
  and `reason=`. A deferral names its gate (the apply rate limit or burst coalescing of I21, device op, reset scope, recovery in
  progress, a busy box (`reason=busy (children=... queued=...)`, before the dispatch hold, under it, or at the restart point: a broker job, device holder, job scope or queued job; I20 and I24) or a device op at the restart point); a deferral
  for the rate limit, a device op, a reset scope or a recovery also names its deadline,
  `apply_by=`: for the rate limit the end of its interval, for coalescing the end of the quiet or the bound if the branch stays put, for a recovery the time its deferral ends (the bound from the hold's start or from
  the first deferral, whichever is sooner), for a device op or reset scope the end of that bounded
  op; an apply records the restart (a no-restart apply, I29, records `applied` and says no restart), and a lap that stops after it decided to apply, or
  whose restart fails, records `failed` with the exit code. At 1 MiB the file moves to
  `autoupdate.log.1`. A lap with nothing to update writes nothing.
- **I23 — An update never restarts the broker into a recovery it is in the middle of, and waits
  for one at most a bounded time.** The I7 bar covers a rung while it runs, not the hold around
  it: between rungs (a settle, a backoff, the wait for the hold deadline) no device op is in
  flight, and a restart there sends the episode back to the startup check, a forced fabric pass on
  a mesh the broker already knows is bad. So after the I7 bar the updater asks the broker's
  `/health`: while it reports `held`, or `fsm_state` `recovering` or `down`, the lap defers. The
  deferral ends once the hold is `TTDEV_RECOVERY_DEFER_SEC` old (`held_age_sec`; default 1200,
  capped at 1800, 0 turns it off) or once this pending update has waited that long in all, clocked
  from its first deferral in `$ROOT/recovery.defer` (a newer commit or a hold that comes back does
  not restart it). The clock belongs only to an update not yet applied: every apply that moves
  `installed.sha`, the I29 no-restart apply included, clears it, so a later update starts its own
  clock at its own first deferral. The default sits above each fault class's own time-to-recover budget (the
  slowest, a heal through a power cycle or a hand-off to the operator, is 15 min) plus the
  post-reset health check, so a restart never lands inside a recovery still within that budget,
  while one over the bound is over budget and gets the update, which may be its fix, at once. It
  does not sit above a hold that waits out the power-cycle cooldown (spec 04 I65: 30 min, doubling
  up to 4 h after unhealed cycles): such a hold outlasts the bound and gets the update inside it.
  The cooldown's anchors are durable (the I9 ledger, the host boot, the power-cycle history), so
  the restart does not move the cycle's deadline, and the new broker's startup check keeps a device
  that still fails held. A broker that does not answer `/health` is not deferred for. The deferral
  delays only the update's restart: no rung, reset, power cycle, reboot or hold escalation waits on
  it or is switched off by it. Every recovery deferral is decided before the install: the updater
  asks `/health` once more after the I18 dispatch hold, and a hold that began meanwhile defers per the rule above, drops the dispatch hold and ends
  the lap before the tree, the venv or `installed.sha` move. Once pip has run, the venv, units and
  timer are new, and an old broker left on them (it imports some modules lazily, at a fault's
  onset) is worse than a restart, so a hold that begins during the install is logged and the
  restart goes ahead; the only stop after the install is the I7 device-op bar of the I24 last look.
  The restart is still a start (I20: the startup check with the fabric pass, after the
  hugepage pool, gates the queue; spec 03 I127 names the one case that skips the pass).
- **I24 — An update never restarts the broker under a running tenant job, and ends a serving
  worker only inside a window its owner gives, when the box says it is idle.** A running job is
  re-adopted across a restart (spec 01), but the restart still costs it: its client's socket
  drops for seconds, a client that reads the drop as a failure kills the job (and the kill owes a
  reset), and the new broker holds the queue for its startup checks until the re-adopted job ends.
  So the busy gate is always on, with no setting: a busy lap defers (I20) and holds nothing. One
  case is not busy: a serving worker is a broker job the broker may preempt (`/health` shows
  `preempt: PREEMPTABLE ...` for it) and it stays RUNNING while it has no work. The lap treats it
  as idle only when it is the sole running job, nothing is queued, the update window is open, and
  the optional `TTDEV_UPDATE_IDLE_CMD` (an operator command, run as root through `bash` with a 15 s
  limit) exits 0, meaning its holder has no work in flight and nothing holds the box (a live
  stream, a job in progress). The first line of its stdout, printable characters only and at most 200, is logged as `idle_verdict=...` on the lap's deferred line and on its applied line, so the log says why the holder said busy or idle. The window is open while the file named by the optional
  `TTDEV_UPDATE_WINDOW_FILE` exists: the serving owner creates it to give a window and removes it
  to take it back. With no setting or no file the window is closed, so a running job, a warm worker
  with no work included, is never ended by an update: the lap defers without asking the idle
  command and applies once the worker exits by itself (a deploy restart, a model switch). The
  window only lets the idle command decide; it never makes a stream, a job in flight, a
  non-preemptable job or a queued job interruptible. Unset idle command, a non-zero exit or a
  timeout is busy, and a job without the preempt field is busy without asking the window or the
  command. The window and the command are read before the hold, under it and at every poll
  below; the first no releases the hold and defers. For such a job the hold is the handover: the
  broker counts it as a waiter and its own preempt (a grace, then SIGTERM, then SIGKILL) ends the
  job. The lap polls every 2 s, up to 30 s for the preempt to start (`PREEMPTING` in `/health`) and
  up to 100 s for the job to end (longer than the broker's grace and kill grace together), and
  otherwise releases the hold and defers. The job has ended when no job scope or device holder is
  left, whatever broker children remain: the broker's post-job gate (probe children, a device op
  under the device-op lock) and, after a SIGKILL, its kill reset run next. The lap waits them out
  under the hold, rewriting it at each poll (the broker drops one older than 900 s), until the broker
  is quiet (no child, no device op, no reset scope) for fifteen polls, at least 30 s, longer than what
  the broker does with no child and no lock before the gate takes the device-op lock (the SIGTERM and
  SIGKILL waits for the job's leftover processes, the PCIe-count and tenant-heartbeat reads),
  and for at most 936 s from the job's end (a kill reset, `DEVICE_RESET_TIMEOUT_SEC` 600 plus
  60 s for its kill, then the full check with fabric, `FABRIC_CHECK_TIMEOUT_SEC` 180 plus 3 s a
  chip on 32 chips); past that it releases the hold and defers, restarting nothing over an op (I7).
  The lap then goes on through the I23 bar and the last look below. The
  defer setting of earlier versions (`TTDEV_MAX_DEFER_SEC`) is read by nothing; a value left in the
  config file changes nothing. After the install, just before it writes `installed.sha` and
  restarts, the lap looks once more: a broker child, device holder or job scope still running (a
  tenant that opened the device on its own, or a dispatch after the broker dropped an overdue
  hold), or a device op (I7), restarts nothing, drops the hold and leaves `installed.sha` on the
  old sha, so the next lap retries. The lap never waits for a job or an op to end. A stopped broker
  (MainPID 0) has no children to count. Worst case on a busy box: the update applies at the first
  lap after the running work ends, however long that takes, and while the box is never idle it is
  not updated. The deferral delays only the restart: no reset, ladder rung, power cycle or hold
  escalation waits on it.
  The optional `TTDEV_UPDATE_WINDOW_ONLY=1` makes the window gate every install, not only the handover of
  a running job, so nothing restarts the broker or touches a chip for an update unless the owner opened a
  window. Under it the window file counts only while it is a regular file (no link) owned by root and last
  touched under 60 minutes ago; absent, older, dated in the future, not root's or unreadable is closed, and so is
  the setting without `TTDEV_UPDATE_WINDOW_FILE` (each lap warns). An install starts only while the file is under
  50 minutes old, so a window that runs out does not catch it between the install and the restart; the restart point
  counts the full 60. A re-run of the installer keeps the window settings and the idle command. The rule covers every path
  to an install: a new sha, a retry of a failed one, a sha a broken broker lets past the coalescing and the
  rate limit (I21), the host config and the staged scripts (both run only inside an install), the start of a pin's
  build (I35) and a rollback (I34). The validator unit, run by its timer or by host config, builds nothing and leaves
  `current` alone while the window is closed and a built tool is live. Not covered, since none of it is an
  update: the broker's own recovery, systemd or the reconcile starting a broker that is down, and the
  validator build on a host with no live tool, whose broker can serve nothing until it lands.
  With the window closed the lap defers at once, on an idle box and at a job-end
  lap (spec 01 I74) too, and the no-restart apply (I29) waits for the window with the reason `outside the owner's update window`,
  takes no dispatch hold and removes `update-ready`, so the broker starts and keeps no job-end hold for
  it. Inside the window the no-restart apply also waits for the idle command, with its own reason,
  and keeps `update-ready`. Inside the window
  an idle box applies only while `TTDEV_UPDATE_IDLE_CMD`, when set, exits 0; both are read before the
  hold, again under it and once more at the restart point (the install can take minutes), and the window also right
  before the install (a handover can take minutes): a window
  that closed or an idle command that now fails releases the hold and defers with `installed.sha`
  left old, so the restart never follows the worker's return. A rollback on an idle box does not ask the idle
  command: the device is held, so no worker is at work on it. The idle command is bounded by its 15 s
  limit, so nothing slow runs between that look and the restart. Unset, every rule above
  is as written. It changes no recovery step and adds no fabric check.

- **I25 — A fresh install builds the pinned validator before the broker's first start.**
  `install-tt-device-broker.sh` checks that `validator/current` holds the pinned binary
  after apply-host-config. If not, it runs
  `systemctl start tt-device-fabric-validator.service` in the foreground (it joins the run
  apply-host-config kicked with `--no-block`) and only then enables and restarts the broker. A failed
  build, or one that leaves `current` incomplete, exits 1 naming the unit's journal, and the broker
  is not (re)started. An upgrade keeps the old `current` until the new build flips it, so it never
  waits here. Reason: a broker started before the validator exists gets a 77 from its startup
  fabric pass and holds the device fabric-unverified, so a fresh install never comes up verified.

- **I26 — The installer never removes the venv a live broker runs from.** `$R/venv` is a relative
  symlink to a versioned venv, `$R/venv.<short-sha>.<random>` (`deploy/broker-venv.sh`). The
  installer builds the new venv at that final path (a venv is not relocatable), pip-installs this
  tree into it and verifies it: `import tt_device_mcp.server`, `import tt_smi` and `tt-smi --help`
  all succeed. A failed build or verification removes only the new venv, leaves `$R/venv` as it was
  and exits 1. The flip is `ln -sfn` + `mv -Tf`, one rename, and comes right before
  apply-host-config (which renders the unit from `$R/venv` and probes it). A legacy real-directory
  venv moves aside to `venv.legacy` first, so a migration has a gap of two renames, not a rebuild.
  Every `venv.*` the link does not point at is removed only after the restarted broker answers
  `/health`; a failed install keeps the old venv for a rollback. Reason: until the restart, the
  running broker resolves tt-smi (every reset rung), its lazy imports and its stdio adapters through
  `$R/venv`. Removing it for the minute a rebuild takes left every reset rung unable to run in that
  window. Autoupdate does not run the installer; it pip-installs into the venv `$R/venv` resolves to.

- **I27 — A validator repair never removes the prefix `current` points at.** Each pin has two build
  slots, `validator/<sha>` and `validator/<sha>.build`, and a build runs only in the slot `current`
  does not point at, then flips `current` to it (I14). A validator tree is not relocatable (its
  RPATH and runtime root are absolute paths into the tree), so the slot is its final path. A run
  that finds a complete slot `current` does not point at flips to it; one that finds the live slot
  complete changes nothing, so the link's own mtime stays the time of its last real flip. The other
  same-pin slot is removed only once `current` has pointed at the live one for an hour, far longer
  than any fabric check; at that point every other validator slot (a directory named by a hex key, with or without `.build`) under the root (slots of
  superseded pins included) that `current` does not resolve to or into is removed too, except one touched within the
  last day (the next pin may be built ahead with `--no-flip` and waiting for its flip). The run holds the build
  lock, so no slot it removes belongs to a build in progress. apply-host-config counts either slot as built. Reason: a same-pin repair
  used to wipe and rebuild the live prefix, so every fabric check in the tens of minutes of the
  build ran a missing validator and returned 77. The live slot is found by resolved path (the
  link's target and both slots canonicalized), never by the link's text, so a root spelled
  differently from the run that wrote `current` (a trailing slash, a symlinked parent) still finds
  it. A `current` that exists but cannot be resolved, or that resolves into the chosen build slot,
  stops the run with an error rather than building there.
- **I28 — A fresh install knows the expected chip count from what the machine is, never from how
  many chips answer.** When neither `TTDEV_EXPECTED_CHIPS` (operator or `/etc/default`) nor the
  current unit gives a count, apply-host-config derives one with `deploy/tt-device-expected-chips.sh`:
  a board type of any chip that answered the installer's `tt-smi -s` snapshot (`tt-galaxy-wh`,
  `tt-galaxy-bh` → 32), else a DMI product name containing "Galaxy" (→ 32), else reset mode
  `galaxy` (→ 32). The number of chips that answered is never an input, so a tray already off the
  bus at install still gets 32. Card boards (n150, n300, p100, p150, p300) decide nothing: their
  type gives chips per card, not cards per box, and a count set below the real one would bypass
  the high-water mark. Card boards, unknown or mixed types, a card that disagrees with a galaxy
  DMI product or reset mode, and no source at all leave the key unset with a loud warning naming
  the reason, so `/health` shows the count as unknown. The operator value, then the unit's, always
  wins; the chosen source is logged. The derived value is backfilled into `/etc/default` like any
  resolved knob, so later updates read it back. Reason: with no declared count the broker's bar is
  a high-water mark of chips seen; a whole-tray drop already present at the first start became the
  bar and was never detected. With 32 declared, fewer chips present fails the check (03) and the
  hold takes its normal recovery path.
- **I29 — An update that changes no file the broker uses moves the tree and installed.sha without
  restarting the broker, and without holding dispatch.** Once a lap has passed burst coalescing and the
  I21 rate limit, and before the device-op bar, the I18 hold and the I24/I20 idle gate,
  it diffs the installed sha against the new one in the clone. When every changed path is on an
  explicit allowlist, `docs/**`, `tests/**`, `.github/**`, a `*.md` outside `src/`,
  `.pre-commit-config.yaml` or `deploy/tt-device-autoupdate.sh`, and the broker is healthy (none
  of I21's reasons), the lap resets the clone to the new sha, writes it to `installed.sha`, clears
  the I23 deferral clock and the coalescing record, appends one `autoupdate_applied_no_restart`
  event (`from_sha`, `to_sha`, `changed_paths`) to the broker's journal, and holds,
  installs and restarts nothing: a running job is left alone. `last-apply` is left
  alone, so the rate limit still counts from the last restart. The updater script is on the list
  because no broker process reads it: the reconcile timer runs its staged copy. When it changed,
  the lap stages the new copy as the full apply does, fail-closed and before `installed.sha`
  moves (a failed copy leaves the clone ahead of `installed.sha`, so the next lap takes the full
  apply and restart), and the next lap runs it; nothing else is staged. Any
  other path (package code and data under `src/`, every other `deploy/` script and unit, the validator pin,
  `pyproject.toml`, anything unknown), a path git has to quote, a diff that cannot be computed, an
  installed sha that is not a commit, a clone not at the installed sha (an earlier apply that
  stopped after its reset may have left a newer venv or staged script) or a broker that is not
  healthy takes the full apply and restart as before, and the lap logs why: every runtime path the
  diff touched (the first 20, then how many more), not only the first. When in doubt a path is
  runtime: the allowlist names what is not, never the reverse. Reason: every restart
  reruns the full startup check, fabric pass included, and on a box whose chips can drop that
  check is an exposure; a restart that changes no byte the broker, its job subprocesses, its staged
  scripts or the host config read buys nothing for it. The restarts that remain run the startup
  check unchanged (spec 03 I4).
- **I31 — Each host staggers its applies by a fixed delay from its hostname.** Boxes that follow
  one branch see a push within a minute of each other, so without a stagger they all restart, and
  all run the startup fabric pass, together. Each lap adds `stagger` = FNV-1a (32 bit) of
  `$HOSTNAME`, plus the optional `TTDEV_APPLY_STAGGER_OFFSET_SEC` (default 0),
  mod `TTDEV_APPLY_STAGGER_SEC` (code default 2700 s, 0 turns it off), to both burst
  coalescing deadlines (I21): a new sha applies once the head has been quiet for `APPLY_QUIET` +
  `stagger`, or the oldest unapplied sha has waited `APPLY_BOUND` + `stagger`. The delay is the same
  on every lap of one host, so a sha's wait is bounded (at most `APPLY_BOUND` + window + one lap),
  and it is computed with builtins only (no fork on an idle lap). It applies with coalescing off
  (quiet 0) too. A broken broker (I21's reasons) is not staggered, so a fix for it applies at
  once. The install-when-idle gates (I18, I20, I24) and the startup check after a restart (spec 03
  I4, fabric pass included) are unchanged.
- **I30 — Every validator build applies the pin's patches, and one that does not apply fails the
  build.** `TTDEV_VALIDATOR_PATCHES` in the pin names patch files beside it; after checking out the
  pinned SHA (forced) and cleaning the tree and every submodule of modified and untracked files, so a
  retry after an interrupted build starts from a clean tree, the build `git apply`s each in order and
  stops with an error, building and flipping nothing, at the first that does not apply. The prefix is
  keyed on the SHA plus the first 12 hex digits of the patches' sha256 (`<sha>-<hash>`; the bare SHA
  when there are none), so a changed patch builds a new prefix beside the live one and flips to it
  as a new pin does (I27, I14); `install-fabric-validator.sh <pin> --key` prints that name, and
  apply-host-config uses it to see the pin is not built and start the build out of band. Reason: a
  patch is part of what the validator is; keyed on the SHA alone, a patched build would never reach
  a host that already had the stock one, and a patch that silently failed to apply would ship the
  stock validator under the patched name.
  The pin's third patch (`deploy/fabric-validator-rtprof-terminate.patch`, adapted from upstream tt-metal commit
  7521c0d87053, Apache-2.0) makes dispatch_s re-read the profiler mailbox before its terminate write, so the open
  tool's close leaves no Tensix core running; it reaches a host through this same keyed rebuild and flip.
- **I32 — The automatic-fabric key reaches the broker before its first start.** `TTDEV_AUTO_FABRIC`
  in `/etc/default/tt-device-broker` renders `Environment=TT_DEVICE_MCP_AUTO_FABRIC=<value>` into the
  unit (like `TTDEV_EXPECTED_CHIPS`, I28), and an unset key renders no line. `apply-host-config.sh`
  runs before the restart on both the install and the self-update path, so the new build's first
  startup check already sees the setting (spec 03 I119) and runs without the fabric pass. A value
  already in the unit survives a re-render, and `install-tt-device-broker.sh`, which rewrites
  `/etc/default`, reads the key (from `TTDEV_AUTO_FABRIC`, else the file) before the rewrite and
  writes it back. A build that predates the key ignores it, so writing it first is harmless.
  Reason: the install or restart is itself a startup check, and the setting must be in place for it.

`TTDEV_GUEST_IDLE_CMD` (spec 01 I73) follows the same install/update preservation path, rendering as its own `Environment=TTDEV_GUEST_IDLE_CMD` with systemd double-quote escaping; unset renders no line.

- **I33 — A job queued under the broker's job-end hold is no reason to defer.** The broker holds
  dispatch for a bounded time after a natural job end while an update is pending, and starts this
  lap itself (spec 01 I74). Under the mark it writes (`update-job-end-hold`, beside the dispatch hold,
  `<broker pid> <epoch>`), the idle gate (I24) does not count persisted queued specs as busy: the
  hold keeps them queued, and they survive the restart (spec 01 I6). The mark counts only while its
  pid is alive and it is not older than `DISPATCH_HOLD_MAX_SEC` (900 s); it is read again at the
  count under the lap's own dispatch hold, so a job the broker dispatched at the end of its hold shows
  as a child and defers the lap. Under a live mark the broker's own update lap
  (a child whose whole command line is `systemctl start tt-device-reconcile.service`) is the very lap
  counting and is not a running job; every other child still counts.
  With no live mark, a queued spec still defers (I24), and so does the lap child. Everything else
  in the gate is unchanged: a running job, a holder, a job scope and the device-op bar still defer,
  and a deferral's log line names the specs it let pass (`queued_held=<n>`).
  The lap's busy deferral writes `$ROOT/update-ready` (the sha it deferred): the one signal by which the
  broker knows a lap could install, since it is written only after the quiet period and the rate limit
  passed. The file goes when a gate defers the sha again, when it installs (restart or no-restart) and
  when the box is current. With `TTDEV_UPDATE_WINDOW_ONLY=1` (I24) a lap outside the owner's window
  writes none and removes one left over, so the broker holds no job end then.
  Reason: a worker that resubmits within seconds of each job end would otherwise leave every lap a
  queued job to defer on.
- **I34 — The updater rolls a build back when the broker asks, and does not apply the failing head again.** After an
  update restart onto a device that was healthy, with every chip on the bus, whose start check fails, the broker holds
  the device without a reset and writes `rollback-request` in the broker root, holding the build's sha (spec 03 I129),
  then starts a lap at once. A full apply (one that restarts the broker) records the build it replaces in
  `previous.sha`; a no-restart apply (I29) leaves it alone. A lap that finds a request naming the installed build and a
  previous build that is a commit in the clone reinstalls that build through the normal full-apply path, writes the failing sha to
  `bad-head`, keeps the previous sha, stamps `last-apply` and restarts the broker on the old build, whose own start
  check then runs as I4 says and lifts the hold only on a pass. A request that names another build, or that has no
  usable previous build, is dropped with a log line and restarts nothing. The rollback lap waits for none of the
  coalescing quiet period, the host stagger, the apply rate limit (I21), the recovery deferral or queued jobs, since the
  device is held and its tenants wait on the fix; a running job and the device-op bar still defer it, and so does a closed window
  on a box that installs only inside one (I24): the request stays and the device stays held until the owner opens it. While the branch
  head is the marked bad head the updater applies nothing and logs that it waits for the branch to move past it; once the
  head differs the mark is removed and the new head applies as any update does. The files are the broker's and the updater's
  only; no setting turns the rollback on or off.

- **I35 — A pin change does not restart the broker before its validator is built, and does not move `current` early.**
  The startup check runs the tool under `validator/current` (I27). When the pulled tree's validator pin key
  (`install-fabric-validator.sh <pin> --key`, answered by the pulled tree's own installer where it has `--key`, else the
  staged one) differs from the installed build's and the new key is not built in either of its slots, a restart would
  leave that check on the previous pin's tool, or on none (exit 77, the device held for the whole build). The wait is
  decided before the install (I23), never after it: a broker left running on a new venv and scripts until the build lands
  would be a split version. The same goes for `current`: the broker still running, the staged fabric check, the health
  monitor's validator paths all read it, so the pre-install build (`--no-flip`) never moves it. A lap that passed every deferral (the idle gates,
  I18 and I20, and the recovery check) with the new key not built therefore does only this: it starts the new key's build
  from the pulled tree (its `deploy/` copied to `validator-pin` in the broker root) with that tree's own installer, never the
  staged one (the installed commit's, which may not read the new pin), as `<pin> --no-flip` in a transient unit with
  `--no-block`, the idle CPU and IO scheduling of the validator unit and `RuntimeMaxSec=7200`. The installer builds in
  the key's slot and leaves `current` on the old key. The lap stops the validator timer (no second run of
  the installer while the build lasts; the install's host config enables it again), records the wait (`validator.defer`), drops
  the dispatch hold and ends, with no pip, staging or host-config step run. The key is ready once it is built in
  either slot (`--built`) or `current` already points into one. A build that is already running for the key is waited
  for, not started again (the lap records the wait if none is recorded), and no build starts while another validator
  unit is running (the installer takes one build at a time): that lap defers, writing no record and leaving a recorded
  start time as it is. The build starts only on an idle lap or on a lap whose only job is a preemptable one that the idle gate would hand over
  (I24; the holder's idle command and the owner's window have already said yes, and the job keeps running), never under any other job or a stream hold. On a handover lap the decision comes
  before `await_handover`, after the idle gates and the first recovery check but before the second one, so it starts the build or waits for it exactly as an idle lap does and
  preempts nothing until the key is built or the bound has passed. Later laps, once the wait is
  recorded, look before the idle gates and defer while that key's build unit runs, so they take no dispatch hold and
  preempt nothing; the lap that finds the key built installs and restarts in one pass, and inside that pass, right before
  the restart and after the last look, `install-fabric-validator.sh <pin> --flip` (run only if the installer knows it) moves `current` to the built slot (it builds nothing; a key that is not built
  leaves `current` alone and the lap says so). The install's host config re-arms the validator timer, whose run may find the key built and flip
  it a few seconds earlier in the same pass. A build that ended
  without landing is started again by the first idle or handover lap that passes the gates, with the same start time. The
  deferral drains, preempts and ends nothing and opens no update window. The wait is bounded by `TTDEV_VALIDATOR_WAIT_SEC` (default and ceiling 7200, the build unit's
  timeout), counted from the first lap that decided it (`validator.defer`), a handover lap included; past it the lap logs that and installs and
  restarts, handing a job over under I24, as it would without this invariant. Every path that installs after a build was started
  (the bound reached, a build that cannot be started again, on an idle or a handover lap) first stops this key's `--no-flip` build unit, as the abandoned wait does, and
  starts the validator timer again, at the install's start (after the handover and the last recovery check; a lap that ends there keeps the build and the record):
  the install's own flipping build is then the only build, and `current` moves only through it. A wait that no lap will finish (the box is current again, the branch moved to another pin or back to the installed
  one, a rollback, or a key that can no longer be read) ends
  with its build unit stopped and the validator timer started again. A rollback lap (I34), a pin that did not change and a key (either one)
  that cannot be read do not wait. A `validator.defer` that is not this key's, has no plain start time or a start in the
  future starts the count over; a start or a record that cannot be written does not wait (the lap installs), nor does a
  pulled installer that has no `--no-flip`. The restart, and a lap that finds the box current, remove `validator.defer`.
  Time to recover, fabric and health-check failure class: unchanged from a restart without a pin change when the key was built within the wait.
  The new broker's startup check then finds its tool built and `current` on it, so the update adds no hold, and the old broker keeps
  the built old tool for its own checks during the wait. A wait that ran out unbuilt restarts as before this invariant (a hold for the build, over the
  15-minute budget). Accepted gap: a build that outlasts the bound loses its progress and restarts under the install, so the new broker may hold on
  exit 77 until that build lands; the broker's hold escalation and recovery ladder apply. Time to recover, fabric and health-check class (budget 15 minutes):
  the length of that build, over the budget. No fabric-check call site is added.
  Reason: with `current` still on the old build, the start check (spec 03 I4) runs the wrong tool or exits 77 and holds
  the device for the whole build (about 3 minutes of a 5-minute hold measured), against a restart that costs a serving box seconds.

- **I36 — The broker's venv gets one exact tt-smi commit; only `TTDEV_TT_SMI_PINNED=0` gives a release.** The commit
  and its repo are literals in `deploy/tt-smi-pin.sh`, the only place they are written (I16's reason: root installs it).
  The setting is per host.
  - The installer applies it to the new venv before it is verified (I26) and keeps it across a rerun, from the caller's environment
    or else the box's own file; an explicit `0` is the way back to a release.
  - The updater applies it to the live venv in every install, before the package. The setting alone is enough: a lap at the installed sha
    whose venv has another tt-smi than the setting asks for (told by the commit pip records, never by the version) is not current,
    and it goes through every gate of an update (rate limit, quiet period, idle, window, hold), then installs and restarts. A
    venv that has it already runs no pip for it, so later updates keep it.
  - A pin that cannot be fetched or built leaves the installed tt-smi as it was, and one that does not start
    is replaced by the release; in both cases the installer keeps the live venv and the updater ends the lap without a restart, not marking current. The
    next lap tries again, and the host takes no other update until it works or the setting is `0`. A host with no line for the
    setting, updated from a build whose default was the release, takes the same path: the updater reads the default from the pulled
    tree. An updater from before the pin installs the new build with a release, and its own next lap, now the new updater's, puts the pin in.
  - An install that swapped the tt-smi and ended before its restart is not current (`tt-smi.pending` in the broker root, removed at the
    restart): the next lap runs it again. A lap at the installed sha leaves the recorded previous build (I34) alone, and on a box
    rolled back from the branch's head it changes the tt-smi of the build that runs, never installing that head.
  - Accepted gap: a reset the broker starts in the seconds pip swaps the tt-smi may fail to run, and is a failed reset. The
    lap holds dispatch and has just seen no operation or recovery.
  - A pulled tree from before the pin (a rollback, another branch) has a broker that knows only a released tt-smi, so the updater puts
    one back. How the broker runs the pinned one: spec 04 I123.

## Interfaces

**`/etc/default/tt-device-broker`** — written by the installer, sourced by `apply-host-config.sh`,
`autoupdate.sh`, `reconcile.sh`, and `client-setup.sh`. It is consumed by `.`-sourcing in bash and
by nothing else — it is not a systemd `EnvironmentFile` — so the one operator-supplied value
(`TTDEV_BRANCH`) is written **bash-escaped**, not merely quoted: an apostrophe in a branch name
closes a `'...'` literal and has the rest of the value parsed as shell, on every source, as
root. It is the only key that needs it, and it keeps it: the risk belongs to the mechanism of
sourcing a config file as root, not to any one key. The `TTDEV_*` key reference is spec 06's
table. Two key groups: pipeline config (`TTDEV_ROOT`, `TTDEV_VENV`, `TTDEV_AUTOUPDATE`,
`TTDEV_BRANCH`) consumed by the scripts themselves, and per-host
broker knobs (`TTDEV_RESET_MODE`, `TTDEV_FABRIC_CHECK_CMD`,
`TTDEV_ETH_HEARTBEAT_CMD`, `TTDEV_RESET_MIN_DEAD_FRAC`, `TTDEV_SELFHEAL_RELIFT`,
`TTDEV_EXPECTED_CHIPS`, `TTDEV_AUTO_POWER_CYCLE`, `TTDEV_AUTO_FABRIC`,
`TTDEV_PREJOB_CLOCK_LIFT`, `TTDEV_ETH_CHECK_PYTHON`, `TTDEV_POLLER_SERVICES`) that `apply-host-config.sh` renders into
same-named `Environment=TT_DEVICE_MCP_*` (or `TTDEV_*`) unit lines. An unset knob renders **no
line** (the code default rules); a set knob reaches the unit verbatim. This rendering is the ONLY
route from `/etc/default` into the broker process — nothing else sources the file into the unit,
so a knob without a render line is unreachable. `TTDEV_LOCK=1` (spec 05 I9) renders two lines,
`TT_DEVICE_MCP_DEVICE_GROUP=ttdev` and `TT_DEVICE_MCP_DEVICE_LOCK=1`, inside the update's own restart.

**Systemd units and timers installed** (system shape):

| Unit | Installed by | Schedule / trigger |
|---|---|---|
| `tt-device-broker.service` | apply-host-config (rendered) | `Type=notify`, `WatchdogSec=300`, `Restart=on-failure`, socket-only (`--no-http`), `LimitMEMLOCK=infinity` (jobs inherit it through their scope) |
| `tt-device-reconcile.timer` → `.service` | apply-host-config; enabled by installer | `OnBootSec=30s`, `OnUnitActiveSec=60s` — runs `/opt/tt-device-broker/reconcile.sh` |
| `tt-device-fabric-validator.timer` → `.service` | apply-host-config (enabled there) | `OnBootSec=10min`, `OnUnitInactiveSec=1h` — retries the pinned build (oneshot, `TimeoutStartSec=7200`) |
| `tt-device-buslock.service` | apply-host-config / install-crash-recorder | continuous `perf stat -e ls_locks.bus_lock -I 60000` to `buslock.log`; enabled only where the PMU event counts |
| `tt-crash-recorder.service` | install-crash-recorder | oneshot at boot (`After=multi-user.target`) |
| `tt-device-health-probe.timer` → `.service` | apply-host-config (enabled there unless `TTDEV_HEALTH_PROBE=0`) | `OnBootSec=90s`, `OnUnitActiveSec=2min` — oneshot `python -m tt_device_mcp.health_probe` (I17) |

Also installed by apply-host-config: `/usr/local/bin/tt-device-mcp-smi-ro` +
`/etc/sudoers.d/tt-device-mcp-smi` (spec 05), `/etc/logrotate.d/tt-device-broker`, a journald
retention drop-in (~30 days; journald restarted best-effort), `/etc/profile.d/tt-device-mcp-heal.sh`
(login-heal), `/etc/profile.d/tt-device-mcp-client.sh` (runs client-setup at login) and
`/usr/lib/systemd/system-shutdown/tt-device-mcp-power-cycle.shutdown` (the broker's power cycle
after a clean OS shutdown, spec 04 I88; also under `/lib/systemd/system-shutdown/` on a split
`/lib`). The hook install is required: a failure stops apply, as for the unit.

**The validator pin file** (`deploy/fabric-validator.pin`, staged to
`$TTDEV_ROOT/fabric-validator.pin`): sourced shell defining `TTDEV_VALIDATOR_REPO`, a full
40-char `TTDEV_VALIDATOR_SHA` (`git fetch --depth 1` cannot resolve an abbreviation),
`TTDEV_VALIDATOR_TOOLCHAIN`, the patch list (`TTDEV_VALIDATOR_PATCHES`: the open-stagger, tray-open and RT-profiler-terminate patches), and one
target/artifact pair — the fabric check's open tool (`fabric_open_probe`, 03 I128). Bumping the SHA and pushing is the whole upgrade interface: hosts rebuild into a
new prefix on reconcile and flip atomically; a bad pin is a one-line revert.

**Cron (per-user shape):** none is installed, and any `daemon start`/`self-update` entry present
in the crontab is removed — this shape uses cron for nothing, so such an entry is stale whatever
put it there. An `@reboot` entry would re-exec `$BINDIR` by absolute path inside a boot-cleared
base: reboot persistence promised and silently not delivered. The shape does not survive a reboot
and says so — re-run the installer. There is no self-update cron either: you own this install, and
a daemon that replaced itself under a running experiment is a surprise, not a service.

**Client wiring writes:** `client-setup.sh` (and the per-user installer directly) write the
user's `~/.claude.json` via `claude mcp remove/add -s user` (stdio entry, absolute command path)
and `~/.cursor/mcp.json` directly — each only when that client is present, and client-setup only
when the existing entry is missing or wrong, so a correct config is a fast no-op. The command
path resolves `command -v tt-device-mcp`, then the broker venv, then the per-user `$BINDIR`.

**Staged copies under `$TTDEV_ROOT`** (`/opt/tt-device-broker`): `reconcile.sh`,
`autoupdate.sh`, `client-setup.sh`, `fabric-check.sh`, `eth-heartbeat-probe.py`,
`install-fabric-validator.sh`, `fabric-validator.pin`, `installed.sha`, `wheel/`, `venv` (a
symlink to `venv.<short-sha>.<random>/`, I26), `eth-venv/` (pinned `tt-exalens` interpreter for the
heartbeat probe), `validator/<sha>/` and `validator/<sha>.build/` (I27) + `validator/current`, `slurm/prolog.sh` + `slurm/epilog.sh` (staged by BOTH
`install-tt-device-broker.sh` and `apply-host-config.sh`, like `fabric-check.sh` above — the
first install and every subsequent auto-update both refresh them, since auto-update never
re-runs the installer, only `apply-host-config.sh`).

## Behavior

**Mode dispatch (`install.sh`).** Resolve mode per I1; `--broker` re-checks root and systemd
explicitly; then `exec` the mode's installer. The per-user installer gets the repo path
as `$1`. Root running the per-user shape on a systemd host is allowed with a note.

**System install flow (`install-tt-device-broker.sh`), in order.** (1) Root check. (2) Venv
build (I26): a new versioned venv beside the live one, pip-install this tree, verify it, stage the
wheel, `chmod -R a+rX`. The live `$R/venv` is untouched until the flip, which comes right before
apply-host-config; the old venv is pruned once the restarted broker answers `/health`. (3) `/usr/local/bin/tt-device-mcp` symlink into
the venv. (4) Lock policy: cooperative by default; `TTDEV_LOCK=1` opts in, applied only *after*
the broker is up via `tt-device-mcp lock` (self-checks and reverts); `TTDEV_NO_LOCK=1` forces
cooperative (back-compat). (5) Machine detection: `tt-smi -s` board_type containing "galaxy" (or
preset `TT_DEVICE_MCP_RESET_MODE`) selects Galaxy reset mode. The same snapshot's board types (one
per answering chip) are passed to apply-host-config as `TTDEV_BOARD_TYPES` for the expected chip
count (I28); the snapshot is skipped only when both the reset mode and `TTDEV_EXPECTED_CHIPS` are
preset. (6) Stage `fabric-check.sh`
(fail-closed under `set -e` — a broker with no fabric check full-resets after every abnormal
exit) and the eth-heartbeat probe (loud but non-fatal: optional pre-read, staging best-effort);
scrub the retired `eth-heartbeat-check.sh` wrapper. (7) Write `/etc/default/tt-device-broker`
(`TTDEV_BRANCH` defaults to `main` and is the only key the operator supplies; `TTDEV_AUTOUPDATE`
defaults to `1`, so `sudo TTDEV_AUTOUPDATE=0 ./install.sh` is how a host opts out — the
assignment after `sudo`, which resets the environment. The source is not
among the keys written — it is a constant, I16) and stage the pipeline scripts. (8) Run
`apply-host-config.sh` (below). (9) `enable` + explicit `restart` (I11), then reconcile-timer
enable + is-active (I5/I6), then wire the invoking user's clients immediately. (10) `/health`
poll, fail-closed (I3). (11) Optional lock.

**Host-config apply (`apply-host-config.sh`).** Shared verbatim by the installer and every
autoupdate — the single source of truth for the host surface, so a unit/sudoers change reaches
every host on the next version bump. Reads `/etc/default`; for each knob absent there, falls back
to the value in the currently rendered unit (a migrating host never loses an operator's setting),
derives the expected chip count when neither gives one (I28), then backfills resolved values
into `/etc/default` (`ensure_default`: missing or present-but-empty
keys only — an empty key is a key predating its value, and leaving it made the file disagree with
the running unit). Renders the unit (knob rules per Interfaces; the device-lock `DEVICE_GROUP`
line is preserved across re-renders so an update never silently unlocks a shared host), then
installs the host files listed under Interfaces, `daemon-reload`s, enables + verifies the
fabric-validator timer (I5), enables the buslock counter only where the PMU event actually counts
(missing PMU is a warning, never a failed unit), kicks an out-of-band validator build (`--no-block`)
if the pinned SHA is not built, and refreshes the login banner from the lock state.
`--print-unit` is a dry-run seam: render the unit to stdout from a given config, touch no host
path, need no root — every install step is downstream of the render, so tests drive it on any
host.
The unit orders after `dev-hugepages\x2d1G.mount` (`Wants=` + `After=`) and never after
`tenstorrent-hugepages.service`: that unit is `After=multi-user.target`, while the broker and
a serving unit (`After=` the broker) come before multi-user.target, so the ordering is a cycle and
systemd breaks it at boot by deleting the broker's or that unit's start job. A drop-in cannot
remove the vendor's `After=`; the broker waits for the page count itself (spec 03 I33).
The broker installer's preflight (before the broker's first start) warns, and never fails or waits,
when a host needs a 1G pool nothing sets up: a Tenstorrent function behind no IOMMU or an identity
one needs one page (the rule of the broker's startup wait and the fabric-check wrapper, one
function in `health.monitors.hostpci`), the pool holds fewer (or the kernel has none) and no
`tenstorrent-hugepages.service` is installed. The warning names the missing pool and the page
count. A host whose functions are all behind a translating IOMMU (DMA, DMA-FQ) needs none.

**Autoupdate flow (`autoupdate.sh`).** Invoked every reconcile lap; self-gated
(`TTDEV_AUTOUPDATE=1` and all config keys present, else silent no-op). Serialized by `flock` on
`$ROOT/.autoupdate.lock` (two pip installs racing into one venv leave un-uninstallable
dist-info). **The source needs no resolution** — it is the constant in the script (I16). Root
clones it into `$ROOT/src` under `umask 077` on the first lap (removing any non-repository
leftover first), fetches the tracked branch thereafter, and reads the sha with
`rev-parse --verify -q refs/remotes/origin/$TTDEV_BRANCH`; an unmakeable clone, an unreachable
network and a missing branch each name the fault and exit 0. If that sha equals `installed.sha`,
exit (removing any coalescing record). Otherwise: burst coalescing with the host stagger (I21, I31), then the apply rate limit (I21); the
no-restart apply of a non-runtime diff, which exits here (I29); device-op bar and reset-scope check
(I7 — the scope check asks systemd, because a reset outlives the broker by design); the bounded
recovery deferral (I23); dispatch hold, taken only after an idle count, and the busy/idle gate per I7, I18, I20 and I24; the recovery
deferral once more, its last chance (I23); then materialize
the tree — `reset --hard` to **the sha this lap resolved**, not to `origin/<branch>` re-read after
the gate, so a branch that moved during a deferral is not installed
under a sha `installed.sha` would misname; check that every source staged or run below is in the
pulled tree (I8); pip install into the broker venv (on failure, clear broken
`dist-info` metadata and retry `--ignore-installed` — recovery from a half-installed venv that
would otherwise wedge every future update); stage the required scripts fail-closed (I8);
provision `$ROOT/eth-venv` with the pinned `tt-exalens` if missing (fail-OPEN: a box that cannot
build it reports the rung OFF, which is loud on its own); run `apply-host-config.sh` from the
pulled tree fail-closed (I8); look again for a running job or device op (I24, I7; a new recovery
is only logged, I23); write
`installed.sha`; restart the broker. Each decision is logged (I22). After the restart it appends
one `autoupdate_apply` line to the broker's `health_events.jsonl` (the broker's journal dir,
`TT_DEVICE_MCP_HEALTH_DIR` or root's default, spec 06): `from_sha`, `to_sha`,
`restart_rc` (the restart's exit code: a failed restart is recorded, not shown as a clean apply),
plus the usual `ts`/`iso`. A failed write only warns; it adds no wait and changes no gate.

**Reconcile semantics (`reconcile.sh`, per minute + 30s after boot).** Idempotent, quiet when
nothing drifts. (0) Run autoupdate (its own gates apply). (1) Broker liveness: the exact
predicate is `systemctl is-active tt-device-broker` not `active` and not a start or stop in
progress (I19) → `reset-failed` + `start`. This
deliberately covers `failed`/start-limit exhaustion, but the predicate cannot distinguish an
operator's deliberate `systemctl stop` (`inactive`): a stopped broker is revived within ~60s
— measured consequence: the revived broker's startup gate reset a device a container daemon was
serving. Quiescing the host broker today requires stopping the reconcile
timer too. (2) Socket perms reasserted to 0666 (identity is SO_PEERCRED, spec 05). (1b) Stray
broker detection per I9. (3) `/usr/local/bin/tt-device-mcp` repointed at the broker venv if
drifted. (4) Lock drift: if the unit carries `DEVICE_GROUP`, re-trigger udev when the device
node's group drifted. (4b) Age out per-job logs older than 30 days by whole-file deletion
(`find -mtime`), never logrotate — the broker reads `*.log` back as its job ledger, and every
logrotate stanza renames or truncates live files. (5) Per-user client wiring: for each real user
with `~/.claude.json` or `~/.cursor`, run `client-setup.sh` as them in a login shell — a freshly
installed client is wired within a minute.

**Per-user install flow (`install-user.sh`).** Source defaults to this tree (`$1` from
`install.sh`) or `git+https` at `TTDEV_BRANCH` (default `main`). Stop any running daemon first
(I11); build the venv under
`TT_DEVICE_MCP_INSTALL_DIR`/`/tmp/tt-device-mcp-<uid>` (spec 06 I4) and symlink `$BINDIR`;
print (never write) the PATH line (I12); `daemon start` fail-closed (I10); remove any stale
tt-device-mcp cron entry; wire Claude if the `claude` CLI is present. No
self-update, no lock — the operator owns the box.

**Per-user BMC access (spec 04 I115).** Needs the admin-added sudoers rule
`<user> ALL=(root) NOPASSWD: /usr/bin/ipmitool`; behavior in spec 04 I115.

**Validator build/pin flow (`install-fabric-validator.sh`).** flock-serialized (concurrent
tt-metal builds corrupt a tree; the timer refires long before a build ends). If the pinned
binary exists in a slot for the SHA (I27): flip `current` to it if it is not already live, prune the
other slots once the live one is an hour old, and exit (idempotent — the timer polls freely).
Otherwise, in the slot `current` does not point at: shallow-fetch the exact SHA, verify the pinned toolchain and its compilers
exist by name, configure from scratch (build dir *and* CPM cache — an interrupted download
poisons the cache reproducibly), require ninja, build only the named target, verify its
binary, flip `current` atomically (I14). The pin's patches are applied right after the checkout
(I30). Consumption (`fabric-check.sh`, the 0/77/UNHEALTHY
verdict split) is spec 03/04 behavior; deployment's contract is that the
check runs only the pinned build and never builds anything itself.

**Crash recorder contract.** `install-crash-recorder.sh` (root) installs the passive instruments
on any host — explicitly including hosts with no broker, as the control group: stdlib-only
`tt-crash-recorder` (oneshot: reads this boot's journal for the previous boot's BERT record —
readable only until the next reboot overwrites it — and sums the previous boot's bus locks;
writes JSONL to the health dir in the broker's own schema, so managed and control hosts land in
one dataset) and the buslock counter unit. Enable order matters: the recorder must consume the
previous boot's counts and write its boot marker before the counter starts appending this boot's.
Enables are best-effort (`|| true`) — this installer is deliberately not fail-closed; a missing
PMU event is reported and the counter skipped.

**Login-heal contract (`tt-device-mcp-login-heal.sh` → `/etc/profile.d`).** At login, if
`~/.local/bin/tt-device-mcp` exists, the system CLI exists, and they resolve differently: pip
uninstall + remove the local copy, loudly. Nothing this project installs writes to `$HOME`, so a
copy there came from a user's own `pip install --user`, which never updates with the host and
shadows the always-current system symlink on PATH. No reinstall (the system symlink is the single source of
truth); fast no-op otherwise and on hosts without the system CLI.

**Slurm hooks (`deploy/slurm/prolog.sh`, `deploy/slurm/epilog.sh`).** Both are thin `exec`
wrappers whose only contract with Slurm is the CLI's exit code: the Prolog `exec`s `tt-device-mcp
pre-step` (read-only, refuses over an unfit or occupied device); the Epilog `exec`s
`tt-device-mcp post-step --exit-code "$EC"` (reclaims stragglers, recovers, confirms — the
finished step's exit code is what forces the fabric traffic pass on a failure and spares a clean
step its cost). `exec` replaces the shell rather than wrapping it in a subshell, so nothing
between the CLI and slurmd can swallow or remap the exit code. Staged, fatally (`install -m 0755`
under `set -euo pipefail`, no `|| true`, alongside the fabric-check stage), into `$ROOT/slurm/` —
the exact path `deploy/README.md`'s `slurm.conf` snippet names — by **both**
`install-tt-device-broker.sh` (first install) **and** `apply-host-config.sh` (every subsequent
auto-update), the same doubled staging `fabric-check.sh` and `install-fabric-validator.sh` already
use. Auto-update never re-runs the installer, only `apply-host-config.sh` (that script's own
header comment); staging the hooks in the installer alone would mean an autoupdating host —
`TTDEV_AUTOUPDATE=1`, the normal path on these boxes — never receives `deploy/slurm/*.sh` at all,
leaving the README's documented path permanently empty on exactly the hosts that update
themselves, not merely stale until a manual re-install.

Slurm documents that Prolog/Epilog run with **no search path**, so neither hook trusts PATH as its
primary source: because these hooks run as root, each first tries
`${TTDEV_VENV:-/opt/tt-device-broker/venv}/bin` via `/etc/default/tt-device-broker`
(`TTDEV_ETC_DEFAULT` overridable, the same seam `apply-host-config.sh` uses — spec 06), and only
falls back to `command -v tt-device-mcp` (a per-user or dev install with an inherited PATH, and no
system config to resolve against) if that absolute path is not executable. Absolute-first is
deliberate: trusting PATH first would let a directory ahead of the real install on a root
process's PATH run in `tt-device-mcp`'s place, exactly the trust Slurm's missing search path was
designed to deny it. Either way, the hook exits 1 with a message on stderr naming the missing
binary if neither resolves. Without this, a stock deployment's Prolog exits 127 on a bare command
name, and the drain it causes is indistinguishable from the device genuinely being unfit.

The Epilog's exit code is `${SLURM_JOB_DERIVED_EC:-0}` when non-zero, else
`${SLURM_JOB_EXIT_CODE:-0}`: the latter is only the wrapping batch script's own status and can
read 0 even when a step genuinely failed (multiple `srun` steps, `|| true`, a trap), while the
former is the highest exit code across every step in the job — the value the fabric traffic pass
must key on. Neither variable is set outside a real Slurm Epilog; the `:-0` fallback is a
deliberate fail-open for a manual invocation, where a script that was never a Slurm step should
not pay for a fabric pass.

Site wiring (`PrologEpilogTimeout`, `SchedulerParameters=nohold_on_prolog_fail`,
`PrologFlags=Alloc`) is `deploy/README.md`'s Slurm section, not this spec's — the two facts this
spec owns are that `PrologEpilogTimeout` must exceed both step deadlines
(`TT_DEVICE_MCP_PRE_STEP_DEADLINE_SEC` and `TT_DEVICE_MCP_POST_STEP_DEADLINE_SEC`, spec 01) or a
slow-but-healthy pass drains the node with no reason logged, and that `nohold_on_prolog_fail` is
required or a Prolog failure requeues the job *held*, turning every drained node into an operator
ticket. No `HealthCheckProgram` is shipped: slurmd kills it at 60 s, hard, which cannot contain a
`tt-smi -r` (~15 s) plus a fabric traffic pass (45–100 s), let alone a bridge or tray recovery
rung — a periodic SIGKILL mid-reset is a device-wedging machine, and it would fire while jobs are
running. Un-draining after a broker-side repair is a manual
`scontrol update NodeName=<node> State=RESUME` — drain survives a reboot, so a node the reboot
rung fixed comes back still drained with a stale reason.

## Design decisions

**Autoupdate exists for fleet convergence.** The alternative is per-host manual installer runs,
and the measured failure of that shape is drift: hosts running a script fixed weeks ago, units
missing knobs the code grew. Tracking a branch, plus running `apply-host-config.sh` from the
pulled tree on every bump, means both the python package *and* the host surface (unit, sudoers,
timers, hooks) converge with no hands on any box.

**Installs are fail-closed because a half-install is invisible from where it hurts.** A broker
that never answered `/health` on a locked host is a total device outage; a dropped sudoers grant
or an unarmed timer "succeeds" today and is discovered as an unexplained behavior gap weeks
later. Exit-nonzero-with-a-pointer at install time is the only moment the operator is watching.
The two deliberate exceptions are best-effort by argument: the eth-heartbeat probe staging in the
installer (an optional pre-read, loud on failure) and the crash-recorder enables (instrumenting a
control host must not be able to fail the host).

**Wheel-from-this-tree.** Installing the running checkout — not a fresh clone of some branch —
is what makes the level-2 verification (`diff` installed site-packages against `src/`) meaningful
and what lets a branch build be tested at all: the installer is a claim about *this tree*, and
autoupdate is the separate, explicitly-gated mechanism that pulls branches.

**PATH wiring is print-only** because both installers already use absolute paths everywhere they
act (`$BINDIR` in cron/wiring, `/usr/local/bin` for the system shape), so writing rc files buys
nothing the install needs — and on a network-shared `$HOME` an rc edit leaks to machines the install
never touched. `$HOME` is the one base that is neither machine-local nor root-writable
(spec 06), so nothing this project installs goes there at all — and login-heal removes a copy a
user put there themselves.

**A hardcoded public source** because every alternative reintroduces a credential. Autoupdate
pip-installs as root on a timer, so the question "where does that code come from" has to have one
answer that an operator cannot change. Leave the source configurable and a single edit can aim a
host at a private repository, which then needs a key — held by root, or borrowed from a user —
and the whole apparatus for storing, rotating and auditing that key comes back with it. A literal
URL removes the question. Only the branch stays settable (I16), because which branch a host tracks
changes what it runs, not whether it needs a credential to get it.

**The validator is pinned, prebuilt, and out-of-band** because a fabric verdict that depends on
whose tt-metal checkout a host happens to have is not a verdict, and a health check that can
block on a tens-of-minutes build is not a health check. The SHA-keyed prefix + atomic `current`
flip makes a pin bump a one-line, revertible change; the hourly retry timer exists because
apply-host-config runs only on version bumps, so a transiently failed build would otherwise stay
failed silently until the next push.

**The crash recorder is standalone and stdlib-only** because its value is the control group: a
host that has never run the broker crashing the same way as managed hosts is the single most
informative measurement available, and it is only obtainable by instrumenting a box without
otherwise changing it.

## Test anchors

Deploy behavior is mostly shell; the suites assert on the scripts' logical statements
(`tests/deploy_helpers.py`: `_statements` joins backslash-continued lines, `_one` requires
exactly one statement matching every needle — so a guard cannot be satisfied by a comment or
split across an untested seam) and on `apply-host-config.sh --print-unit` renders. Where only the
script exists, the claim stands on the script (listed below).

| Claim | Anchors (pytest node ids) |
|---|---|
| I1 (mode dispatch: root+systemd → broker; else per-user; no authority flag; `--broker` refused without systemd) | `tests/test_install_modes.py::test_root_on_a_systemd_host_gets_the_full_suite`, `tests/test_install_modes.py::test_root_without_systemd_gets_the_per_user_daemon`, `tests/test_install_modes.py::test_non_root_gets_the_per_user_daemon`, `tests/test_install_modes.py::test_there_is_no_authority_flag_to_pass`, `tests/test_install_modes.py::test_explicit_broker_is_refused_without_systemd`, `tests/test_install_modes.py::test_the_shipped_systemd_path_is_the_real_one`, `tests/test_install_modes.py::test_the_inference_matches_this_host_with_nothing_injected`, `tests/test_install_modes.py::test_the_link_guard_is_installed_only_when_asked_for` |
| I3 (/health fail-closed, polled) | `tests/test_deploy_broker_health_failclosed.py::test_broker_health_failure_aborts_with_journal_hint`, `tests/test_deploy_broker_health_failclosed.py::test_broker_health_is_polled_in_a_loop` |
| I4 (sudoers visudo fail-closed, removed first) | `tests/test_deploy_sudoers_failclosed.py::test_invalid_shipped_sudoers_aborts`, `tests/test_deploy_sudoers_failclosed.py::test_invalid_shipped_sudoers_is_removed_before_aborting` |
| I5/I6 (timers enabled AND verified active) | `tests/test_deploy_timer_enable_failclosed.py::test_reconcile_timer_enable_is_verified`, `tests/test_deploy_timer_enable_failclosed.py::test_fabric_validator_timer_enable_is_verified`, `tests/test_deploy_timer_enable_failclosed.py::test_is_active_check_follows_the_enable` |
| I25 (validator built before the broker's first start) | `tests/test_deploy_validator_before_broker.py::test_validator_build_runs_before_the_broker_starts`, `tests/test_deploy_validator_before_broker.py::test_validator_build_is_blocking_and_failclosed`, `tests/test_deploy_validator_before_broker.py::test_incomplete_build_fails_the_install`, `tests/test_deploy_validator_before_broker.py::test_built_check_covers_the_pinned_binaries` |
| I26 (live venv never removed: versioned venv built and verified beside it, one-rename flip before apply-host-config, prune after /health) | `tests/test_deploy_install_live_swap.py::test_installer_venv_step_never_removes_the_live_venv`, `tests/test_deploy_install_live_swap.py::test_fresh_install_builds_verifies_and_links_a_versioned_venv`, `tests/test_deploy_install_live_swap.py::test_upgrade_keeps_the_live_venv_until_prune`, `tests/test_deploy_install_live_swap.py::test_reinstall_of_the_same_commit_never_builds_over_the_live_venv`, `tests/test_deploy_install_live_swap.py::test_a_venv_that_fails_verification_is_discarded_and_the_live_one_kept`, `tests/test_deploy_install_live_swap.py::test_migration_from_a_real_dir_venv_has_only_the_two_rename_gap`, `tests/test_deploy_install_live_swap.py::test_installer_flips_before_host_config_and_prunes_after_health` |
| I27 (validator repair builds in the slot `current` does not point at; stale slots pruned after an hour) | `tests/test_deploy_install_live_swap.py::test_validator_fresh_build_publishes_current`, `tests/test_deploy_install_live_swap.py::test_validator_upgrade_keeps_the_old_pin_live_until_the_flip`, `tests/test_deploy_install_live_swap.py::test_validator_same_pin_repair_builds_beside_the_live_prefix`, `tests/test_deploy_install_live_swap.py::test_validator_second_repair_returns_to_the_first_slot`, `tests/test_deploy_install_live_swap.py::test_validator_already_built_pin_does_not_refresh_the_link`, `tests/test_deploy_install_live_swap.py::test_validator_repair_with_trailing_slash_root_builds_beside_the_live_prefix`, `tests/test_deploy_install_live_swap.py::test_validator_repair_with_symlinked_parent_root_builds_beside_the_live_prefix`, `tests/test_deploy_install_live_swap.py::test_validator_refuses_when_current_resolves_inside_the_build_slot`, `tests/test_deploy_install_live_swap.py::test_validator_prunes_slots_of_superseded_pins_once_current_is_an_hour_old`, `tests/test_deploy_install_live_swap.py::test_validator_keeps_superseded_slots_while_current_is_under_an_hour_old`, `tests/test_deploy_install_live_swap.py::test_validator_flip_to_a_built_pin_prunes_nothing`, `tests/test_deploy_install_live_swap.py::test_validator_prune_waits_for_a_build_that_holds_the_lock`, `tests/test_deploy_install_live_swap.py::test_host_config_counts_either_build_slot_as_built` |
| I28 (expected chip count from board type / DMI product / galaxy reset mode, never from the chips that answer; operator and unit win; cannot tell = unset + warning) | `tests/test_deploy_expected_chips.py::test_a_galaxy_board_type_maps_to_32`, `tests/test_deploy_expected_chips.py::test_the_count_never_follows_how_many_chips_answered`, `tests/test_deploy_expected_chips.py::test_a_card_board_cannot_tell`, `tests/test_deploy_expected_chips.py::test_no_source_that_can_tell_never_guesses`, `tests/test_deploy_expected_chips.py::test_the_operator_value_wins_over_every_derived_source`, `tests/test_deploy_expected_chips.py::test_the_existing_unit_value_wins_over_derivation`, `tests/test_deploy_expected_chips.py::test_cannot_tell_leaves_it_unset_and_says_so_loudly`, `tests/test_deploy_expected_chips.py::test_a_fresh_galaxy_install_writes_32_with_no_operator_input`, `tests/test_deploy_expected_chips.py::test_a_fresh_galaxy_install_with_a_tray_already_missing_still_gets_32`, `tests/test_deploy_expected_chips.py::test_a_fresh_galaxy_install_with_no_chip_answering_gets_32_from_dmi`, `tests/test_deploy_expected_chips.py::test_fewer_chips_than_the_declared_count_fails_the_check`, `tests/test_apply_host_config_render.py::test_expected_chips_unset_renders_no_line` |
| I7 (device-op bar unconditional, separate from the I24 busy gate; a lap with an op in flight holds nothing, waits for nothing and restarts nothing, and the next lap retries) | `tests/test_deploy_autoupdate_idle_gate.py::test_an_in_flight_device_op_still_bars_the_update`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_device_op_at_the_restart_point_gets_no_restart`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_reset_scope_at_the_restart_point_gets_no_restart` |
| I8 (autoupdate required stages fail-closed; apply precedes installed.sha; staged sources exist, an older updater's too; a missing source changes nothing; apply removes the retired aiclk-ceiling orphan) | `tests/test_deploy_required_install_failclosed.py::test_autoupdate_required_stages_fail_closed`, `tests/test_deploy_required_install_failclosed.py::test_autoupdate_host_config_apply_fails_closed`, `tests/test_deploy_required_install_failclosed.py::test_autoupdate_host_config_apply_precedes_installed_sha`, `tests/test_deploy_required_install_failclosed.py::test_autoupdate_staged_sources_exist_in_deploy`, `tests/test_deploy_required_install_failclosed.py::test_apply_removes_the_retired_aiclk_ceiling_orphan`, `tests/test_deploy_required_install_failclosed.py::test_older_updater_stages_this_tree`, `tests/test_deploy_required_install_failclosed.py::test_a_tree_missing_a_required_source_changes_nothing` |
| Installer staging split (fabric fatal; heartbeat loud-not-fatal) | `tests/test_deploy_required_install_failclosed.py::test_installer_fabric_check_stage_is_fatal_not_swallowed`, `tests/test_deploy_required_install_failclosed.py::test_installer_eth_heartbeat_stage_is_loud_but_not_fatal` |
| I9 (stray broker: detected, not killed, deduped) | `tests/test_deploy_stray_broker_detected.py::test_reconcile_detects_a_stray_broker`, `tests/test_deploy_stray_broker_detected.py::test_reconcile_does_not_kill_the_stray`, `tests/test_deploy_stray_broker_detected.py::test_reconcile_dedups_a_persistent_stray` |
| I10 (per-user daemon-start fail-closed; status echo not swallowed into the verdict) | `tests/test_deploy_user_daemon_failclosed.py::test_daemon_start_failure_aborts_before_done`, `tests/test_deploy_user_daemon_failclosed.py::test_daemon_status_verdict_not_swallowed` |
| I11 (stop-before-replace; not symlink-gated; first install proceeds; broker restart on upgrade) | `tests/test_install_modes.py::test_reinstalling_stops_the_daemon_before_replacing_its_venv`, `tests/test_install_modes.py::test_the_stop_is_not_gated_on_the_bindir_symlink`, `tests/test_install_modes.py::test_a_first_install_with_nothing_to_stop_still_proceeds`, `tests/test_install_modes.py::test_broker_install_restarts_so_an_upgrade_takes_effect` |
| I12 (nothing under $HOME; own venv, never user-site; machine-local base) | `tests/test_install_modes.py::test_per_user_install_writes_nothing_under_home`, `tests/test_install_modes.py::test_per_user_install_owns_its_venv_and_never_uses_user_site`, `tests/test_install_modes.py::test_venv_and_cli_land_under_the_machine_local_install_base` |
| I13 (one daemon environment from every start path; nothing persisted) | `tests/test_install_modes.py::test_the_install_persists_no_authority_profile`, `tests/test_install_modes.py::test_the_daemon_env_declares_no_rung_policy`, `tests/test_install_modes.py::test_start_fg_gets_the_same_environment_as_start`, `tests/test_install_modes.py::test_the_per_user_daemon_health_gates_like_any_other` |
| Cron contract (none installed; no self-update; stale entries removed) | `tests/test_install_modes.py::test_no_cron_entry_is_installed`, `tests/test_install_modes.py::test_the_self_update_command_is_gone_not_merely_unscheduled`, `tests/test_install_modes.py::test_a_stale_self_update_cron_is_removed` |
| Branch defaults to `main` everywhere; no retired-branch default | `tests/test_deploy_default_branch.py::test_broker_installer_defaults_branch_to_main`, `tests/test_deploy_default_branch.py::test_user_installer_defaults_branch_to_main`, `tests/test_deploy_default_branch.py::test_no_in_repo_default_tracks_anything_but_main` |
| Unit render: unset knob → no line; set knob reaches the unit; existing render preserved | `tests/test_apply_host_config_render.py::test_seam_preserves_the_existing_render`, `::test_eth_heartbeat_unset_renders_no_line`, `::test_eth_heartbeat_set_reaches_the_unit`, `::test_reset_floor_knobs_unset_render_no_line`, `::test_reset_floor_knobs_set_reach_the_unit`, `::test_expected_chips_unset_renders_no_line`, `::test_expected_chips_set_reaches_the_unit`, `::test_cold_rung_knobs_unset_render_no_line`, `::test_cold_rung_knobs_set_reach_the_unit`, `::test_an_unset_knob_renders_no_line`, `::test_eth_check_python_reaches_the_unit` |
| Unit never ordered after `tenstorrent-hugepages.service` (boot ordering cycle) | `tests/test_apply_host_config_render.py::test_the_unit_never_orders_after_the_vendor_hugepages_service` |
| Installer 1G hugepage preflight (warns, never fails or waits; same rule as the broker's wait and the fabric-check wrapper) | `tests/test_install_hugepage_preflight.py::test_a_translating_iommu_needs_no_page_and_gets_no_warning`, `::test_an_identity_iommu_with_no_pool_warns_with_the_page_count`, `::test_a_function_with_no_iommu_group_needs_a_page`, `::test_an_installed_hugepages_service_gets_no_warning`, `::test_the_preflight_the_broker_and_the_wrapper_count_the_same_pages`, `::test_the_installer_warns_and_carries_on`, `::test_the_preflight_runs_before_the_broker_starts` |
| Unit lifts `LimitMEMLOCK` so scoped jobs can pin host memory | `tests/test_apply_host_config_render.py::test_the_unit_lifts_the_memlock_limit_jobs_inherit` |
| Retired heartbeat wrapper scrubbed on apply | `tests/test_apply_host_config_render.py::test_eth_heartbeat_pointed_at_the_retired_wrapper_is_scrubbed` |
| I15 (probe exit contract: crash folds to 77, never bare 1; verdict pass-through) | `tests/test_eth_heartbeat_probe.py::test_run_folds_crash_to_cannot_check_never_bare_one`, `tests/test_eth_heartbeat_probe.py::test_run_passes_through_main_return`, `tests/test_eth_heartbeat_probe.py::test_run_propagates_system_exit`, `tests/test_eth_heartbeat_probe.py::test_main_frozen_core_is_frozen`, `tests/test_eth_heartbeat_probe.py::test_main_all_advancing_is_ok`, `tests/test_eth_heartbeat_probe.py::test_main_attach_failure_is_cannot_check`, `tests/test_eth_heartbeat_probe.py::test_main_no_devices_is_cannot_check`, `tests/test_eth_heartbeat_probe.py::test_main_read_error_skips_core_not_frozen`, `tests/test_eth_heartbeat_probe.py::test_main_offbus_heartbeat_not_counted` |
| I16 (the source is a literal that expands nothing, assigned once; the config's only operator input is the branch) | `tests/test_deploy_update_source.py::test_the_update_source_is_a_literal_with_no_expansion`, `tests/test_deploy_update_source.py::test_nothing_else_assigns_the_source`, `tests/test_deploy_update_source.py::test_the_only_operator_input_in_the_config_is_the_branch` |
| I16 (root-owned clone, private from creation) | `tests/test_deploy_update_source.py::test_the_clone_lives_under_the_broker_root_never_in_a_home`, `tests/test_deploy_update_source.py::test_the_clone_is_created_private` |
| I16 (installs the sha it resolved; unreachable source is a no-op lap that says why; leftover cleared) | `tests/test_deploy_update_source.py::test_the_lap_installs_the_sha_it_resolved`, `tests/test_deploy_update_source.py::test_every_unreachable_source_is_a_no_op_lap_that_says_why`, `tests/test_deploy_update_source.py::test_a_leftover_non_repository_is_cleared_rather_than_retried_forever` |
| I16 (the local mirror: used only when root-owned, not linked, not group/other writable and bare; origin follows the choice; no fallback within a lap) | `tests/test_deploy_autoupdate_source_mirror.py::test_a_valid_mirror_is_the_source_from_the_first_clone_on`, `tests/test_deploy_autoupdate_source_mirror.py::test_a_mirror_root_alone_cannot_have_filled_is_ignored`, `tests/test_deploy_autoupdate_source_mirror.py::test_the_clone_origin_follows_the_choice_both_ways_and_the_decision_log_says_so`, `tests/test_deploy_autoupdate_source_mirror.py::test_a_mirror_without_the_branch_does_not_fall_back_to_the_public_repo`, `tests/test_deploy_autoupdate_source_mirror.py::test_the_mirror_is_a_fixed_path_under_the_broker_root` |
| I16 (a failing source is named once per outage, then once when it is back; no hold, no restart) | `tests/test_deploy_autoupdate_source_mirror.py::test_an_unreachable_source_is_logged_once_over_five_laps_then_reachable_again_once`, `tests/test_deploy_autoupdate_source_mirror.py::test_a_missing_branch_is_logged_once_per_outage`, `tests/test_deploy_autoupdate_source_mirror.py::test_a_failed_fetch_takes_no_hold_and_restarts_nothing` |
| I16 (the branch stays operator input, bash-escaped, round-trips an apostrophe) | `tests/test_deploy_update_source.py::test_the_branch_is_written_bash_escaped`, `tests/test_deploy_update_source.py::test_the_config_round_trips_a_branch_containing_an_apostrophe` |
| Slurm hooks exist, parse, and propagate the CLI's exit code | `tests/test_slurm_steps.py::test_the_slurm_hooks_exist_and_are_executable`, `tests/test_slurm_steps.py::test_the_slurm_hooks_are_shell_clean`, `tests/test_slurm_steps.py::test_the_hooks_propagate_the_cli_exit_code` |
| The epilog carries Slurm's job exit code inward | `tests/test_slurm_steps.py::test_the_epilog_passes_slurms_job_exit_code_through` |
| Hooks fail loudly (not a bare 127) when tt-device-mcp cannot be resolved, and still resolve it via the installed venv when Slurm gives them no usable PATH | `tests/test_slurm_steps.py::test_the_hooks_fail_loudly_when_the_cli_cannot_be_resolved`, `tests/test_slurm_steps.py::test_the_hooks_resolve_the_cli_via_the_installed_venv_with_no_usable_path` |
| Epilog prefers a non-zero `SLURM_JOB_DERIVED_EC` over `SLURM_JOB_EXIT_CODE`, and still falls back to it when DERIVED_EC is zero | `tests/test_slurm_steps.py::test_the_epilog_prefers_slurm_job_derived_ec_when_nonzero`, `tests/test_slurm_steps.py::test_the_epilog_falls_back_to_slurm_job_exit_code_when_derived_ec_is_zero` |
| The installer stages both hooks at the path `deploy/README.md` documents, and auto-update (via `apply-host-config.sh`) keeps them current on an already-installed host | `tests/test_slurm_steps.py::test_the_installer_stages_the_slurm_hooks_at_the_documented_path`, `tests/test_slurm_steps.py::test_apply_host_config_also_stages_the_slurm_hooks` |
| Each hook exports its own step-deadline var from `/etc/default/tt-device-broker` to the CLI child, and the export is harmless when the var was never set | `tests/test_slurm_steps.py::test_the_hooks_export_their_deadline_var_from_etc_default`, `tests/test_slurm_steps.py::test_the_hooks_do_not_require_the_deadline_var_to_be_set` |
| I17 (idle-time probe: stands back unless idle, no device op and no tenant; re-checks before and after acting; broker's chip count and poller list; enabled failed/inactive pollers only; one page per episode, flaps included; AER first-lap baseline; apply arms it, optional, retires the old timer only after arming, moved aside) | `tests/test_health_probe.py::test_idle_verdict_requires_an_idle_healthy_broker`, `tests/test_health_probe.py::test_a_busy_broker_is_left_alone`, `tests/test_health_probe.py::test_a_broker_turning_busy_stops_the_rescan`, `tests/test_health_probe.py::test_expected_chips_reads_the_broker_count`, `tests/test_health_probe.py::test_missing_chips_rescan_then_alert_once`, `tests/test_health_probe.py::test_rescan_recovers_without_alert`, `tests/test_health_probe.py::test_telemetry_restart_and_alert`, `tests/test_health_probe.py::test_a_poller_stopped_and_disabled_on_purpose_is_left_off`, `tests/test_health_probe.py::test_an_activating_poller_is_left_to_systemd_then_paged_once`, `tests/test_health_probe.py::test_a_start_that_is_still_activating_does_not_page`, `tests/test_health_probe.py::test_a_flapping_poller_pages_once_per_episode`, `tests/test_health_probe.py::test_a_poller_that_stays_up_between_rare_falls_is_restarted_quietly`, `tests/test_health_probe.py::test_the_pollers_are_the_broker_list`, `tests/test_health_probe.py::test_the_probe_default_is_the_broker_default`, `tests/test_health_probe.py::test_the_poller_list_comes_from_the_broker_env`, `tests/test_health_probe.py::test_a_device_op_in_flight_stops_the_lap`, `tests/test_health_probe.py::test_a_tenant_holding_the_device_outside_the_job_table_stops_the_lap`, `tests/test_health_probe.py::test_a_device_op_that_starts_during_the_settle_stops_the_poller_again`, `tests/test_health_probe.py::test_a_job_starting_during_the_settle_keeps_the_poller`, `tests/test_health_probe.py::test_device_op_lock_reads_the_broker_inhibit_file`, `tests/test_health_probe.py::test_tenant_holders_fail_closed`, `tests/test_health_probe.py::test_the_broker_device_op_flock_is_tested_and_the_rescan_written_under_it`, `tests/test_health_probe.py::test_a_rescan_the_flock_refused_is_retried_next_lap`, `tests/test_health_probe.py::test_aer_growth_alerts_once_an_hour`, `tests/test_health_probe.py::test_aer_already_counted_at_the_first_lap_is_a_baseline_not_a_page`, `tests/test_health_probe.py::test_the_chip_count_comes_from_the_broker_env`, `tests/test_health_probe.py::test_apply_installs_and_arms_the_probe_optionally`, `tests/test_health_probe.py::test_an_armed_probe_moves_the_old_timer_aside`, `tests/test_health_probe.py::test_an_opted_out_host_keeps_the_old_timer`, `tests/test_health_probe.py::test_a_probe_that_will_not_arm_keeps_the_old_timer`, `tests/test_health_probe.py::test_a_host_without_the_old_timer_only_arms`, `tests/test_health_probe.py::test_the_probe_unit_runs_the_broker_venv`, `tests/test_health_probe.py::test_a_venv_without_the_probe_module_gets_no_probe_units`, `tests/test_health_probe.py::test_a_venv_without_the_probe_module_stops_a_stale_timer`, `tests/test_health_probe.py::test_a_venv_with_the_probe_module_is_never_skipped` |
| I18 (the box is counted first and the dispatch hold is written only after an idle count, whole by rename; the count under the hold releases it for a job that appeared, with no preempt, inside the broker's preempt trigger; queued specs, job scopes and busy preemptable jobs count as busy) | `tests/test_deploy_autoupdate_idle_gate.py::test_the_dispatch_hold_is_written_only_after_an_idle_count`, `tests/test_deploy_autoupdate_idle_gate.py::test_the_hold_appears_whole`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_job_arriving_under_the_hold_releases_it_at_once_with_no_preempt`, `tests/test_deploy_autoupdate_idle_gate.py::test_the_hold_is_released_inside_the_brokers_preempt_trigger`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_stream_holding_the_device_defers_the_lap_with_no_hold`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_queued_job_defers_the_lap_with_no_hold`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_running_job_scope_defers_the_lap_with_no_hold` |
| I19 (an in-progress broker is not reset or started; logged once) | `tests/test_deploy_reconcile_activating.py::test_an_in_progress_broker_is_not_reset_or_started`, `tests/test_deploy_reconcile_activating.py::test_an_in_progress_broker_logs_once_per_episode`, `tests/test_deploy_reconcile_activating.py::test_a_down_broker_is_still_reset_and_started`, `tests/test_deploy_reconcile_activating.py::test_an_active_broker_is_left_alone` |
| I20 (a busy box defers: `decision=deferred reason=busy`, no dispatch hold, no drain, preempt or restart; no time bound forces an apply; an idle box, or an idle preemptable job, takes the hold, applies and keeps it to the restart; a stopped broker counts no children; a device holder outside every broker job counts as busy; the drain, kill and cap code is gone, and the handover leaves the preempt to the broker; the restart opens the queue only after the startup fabric pass, after hugepages) | `tests/test_deploy_autoupdate_idle_gate.py::test_an_idle_preemptable_job_is_handed_over_by_the_brokers_preempt_and_the_update_applies`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_running_broker_job_defers_the_lap_with_no_hold`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_running_job_scope_defers_the_lap_with_no_hold`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_queued_job_defers_the_lap_with_no_hold`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_stream_holding_the_device_defers_the_lap_with_no_hold`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_busy_box_is_never_forced_by_the_time_it_has_waited`, `tests/test_deploy_autoupdate_idle_gate.py::test_an_idle_box_takes_the_hold_applies_and_keeps_it_until_the_restart`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_job_arriving_under_the_hold_releases_it_at_once_with_no_preempt`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_stopped_broker_has_no_children_to_count`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_device_holder_outside_any_broker_job_defers_the_lap_too`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_deferred_lap_never_writes_to_the_host_journal`, `tests/test_deploy_autoupdate_idle_gate.py::test_no_drain_bound_or_preempt_wait_is_left_in_the_updater`, `tests/test_deploy_autoupdate_idle_gate.py::test_the_apply_ends_in_a_full_broker_restart`, `tests/test_restart_drain.py::test_a_job_held_across_an_update_waits_for_the_startup_fabric_pass`, `tests/test_restart_drain.py::test_a_failed_startup_pass_after_an_update_keeps_the_queue_held` |
| I21 (apply rate limit: on by default at 1800 s, 0 turns it off; a burst of pushes is one restart onto the newest sha after the interval; checked before the device-op bar and the hold; the stamp is written only by an apply that restarts; a missing, bad or future stamp bars nothing; a broker that is not active, crash-loops, is silent, held or recovering/down applies at once; a healthy broker, or one in its startup check (recovering/startup_unverified, held only for that check) within STARTUP_BOUND of the last apply, stays limited; past the bound or held for a fault it applies at once; bursts coalesce: a new sha waits for 600 s of quiet or a 3600 s bound from the oldest unapplied sha, whichever is first, unless the broker is broken; the start after it still runs the forced fabric pass and stays held until it passes) | `tests/test_deploy_autoupdate_coalesce.py::test_the_defaults_are_code_defaults`, `tests/test_deploy_autoupdate_coalesce.py::test_a_push_every_5_min_for_150_min_is_at_most_3_restarts`, `tests/test_deploy_autoupdate_coalesce.py::test_a_lone_push_after_an_hour_of_quiet_waits_only_the_quiet_period`, `tests/test_deploy_autoupdate_coalesce.py::test_no_sha_waits_longer_than_the_bound_plus_a_lap`, `tests/test_deploy_autoupdate_coalesce.py::test_a_coalescing_lap_says_when_it_applies_and_logs_its_deferral`, `tests/test_deploy_autoupdate_coalesce.py::test_an_apply_or_a_branch_back_at_the_installed_sha_clears_the_record`, `tests/test_deploy_autoupdate_coalesce.py::test_a_bad_or_future_record_counts_from_now`, `tests/test_deploy_autoupdate_coalesce.py::test_a_broken_broker_is_not_coalesced`, `tests/test_deploy_autoupdate_coalesce.py::test_quiet_0_turns_coalescing_off`, `tests/test_deploy_autoupdate_coalesce.py::test_coalescing_comes_before_the_rate_limit_and_every_gate_that_holds`, `tests/test_deploy_autoupdate_coalesce.py::test_a_docs_only_push_coalesces_then_applies_with_no_restart`, `tests/test_deploy_autoupdate_coalesce.py::test_a_code_push_coalesces_then_waits_for_an_idle_box_and_restarts`, `tests/test_deploy_autoupdate_coalesce.py::test_the_start_after_a_coalesced_apply_runs_the_forced_fabric_pass_before_the_queue_opens`, `tests/test_deploy_autoupdate_coalesce.py::test_the_start_after_a_coalesced_apply_stays_held_on_fewer_links_than_the_cabling`, `tests/test_deploy_autoupdate_rate_limit.py::test_the_rate_limit_is_on_by_default_at_1800s`, `tests/test_deploy_autoupdate_rate_limit.py::test_an_interval_of_0_turns_the_rate_limit_off`, `tests/test_deploy_autoupdate_rate_limit.py::test_a_push_burst_under_the_default_is_paced_to_one_restart_per_interval`, `tests/test_deploy_autoupdate_rate_limit.py::test_a_burst_of_pushes_becomes_one_restart_onto_the_newest_sha`, `tests/test_deploy_autoupdate_rate_limit.py::test_the_wait_names_the_time_left`, `tests/test_deploy_autoupdate_rate_limit.py::test_no_stamp_a_bad_stamp_or_a_future_stamp_bars_nothing`, `tests/test_deploy_autoupdate_rate_limit.py::test_a_rate_limited_lap_holds_nothing_and_skips_no_check`, `tests/test_deploy_autoupdate_rate_limit.py::test_the_stamp_is_written_only_by_an_apply_that_restarts`, `tests/test_deploy_autoupdate_rate_limit.py::test_a_broken_broker_applies_a_new_sha_inside_the_interval`, `tests/test_deploy_autoupdate_rate_limit.py::test_a_broken_broker_applies_at_once_under_the_default_interval`, `tests/test_deploy_autoupdate_rate_limit.py::test_a_healthy_broker_stays_rate_limited`, `tests/test_deploy_autoupdate_rate_limit.py::test_the_startup_bound_covers_the_hugepage_wait_and_the_fabric_check`, `tests/test_deploy_autoupdate_rate_limit.py::test_a_booting_broker_stays_rate_limited`, `tests/test_deploy_autoupdate_rate_limit.py::test_a_startup_check_past_its_bound_or_held_applies_at_once`, `tests/test_deploy_autoupdate_rate_limit.py::test_the_crash_loop_baseline_is_the_count_after_the_last_apply`, `tests/test_deploy_autoupdate_rate_limit.py::test_a_missing_stamp_is_silent_and_a_leading_zero_stamp_is_decimal` |
| I22 (each decision: time with offset, branch, old and new sha, reason, in the log dir and the journal tag; failed applies logged; kept to 1 MiB) | `tests/test_deploy_autoupdate_recovery_defer.py::test_each_decision_line_has_time_both_shas_and_a_reason`, `tests/test_deploy_autoupdate_recovery_defer.py::test_an_apply_that_stops_is_logged_as_failed`, `tests/test_deploy_autoupdate_recovery_defer.py::test_the_log_is_kept_to_about_a_mebibyte`, `tests/test_deploy_autoupdate_recovery_defer.py::test_the_script_defaults`, `tests/test_deploy_autoupdate_recovery_defer.py::test_a_clean_apply_restarts_and_logs_it`, `tests/test_deploy_autoupdate_recovery_defer.py::test_each_deferral_names_its_deadline`, `tests/test_deploy_autoupdate_rate_limit.py::test_a_rate_limited_lap_logs_its_deferral` |
| I23 (a hold, or a recovering or down FSM, defers the update; bounded by the hold age and by the update's own wait, 20 min default, 30 min cap, 0 off; no answer is no deferral; the I7 bar still comes first; no recovery switch touched; after the dispatch hold and before the install a new hold defers, dropping the dispatch hold; once the install has run nothing defers for a recovery, only the I7 device-op bar stops the restart; any apply, a no-restart one included, clears the deferral clock) | `tests/test_deploy_autoupdate_recovery_defer.py::test_a_fresh_hold_defers_the_update`, `tests/test_deploy_autoupdate_recovery_defer.py::test_a_recovering_or_down_fsm_defers_without_a_held_flag`, `tests/test_deploy_autoupdate_recovery_defer.py::test_a_healthy_broker_is_not_deferred_for`, `tests/test_deploy_autoupdate_recovery_defer.py::test_a_broker_that_does_not_answer_is_not_deferred_for`, `tests/test_deploy_autoupdate_recovery_defer.py::test_a_hold_older_than_the_bound_lets_the_update_apply`, `tests/test_deploy_autoupdate_recovery_defer.py::test_an_update_waits_at_most_the_bound_across_holds`, `tests/test_deploy_autoupdate_recovery_defer.py::test_the_bound_is_capped_at_30_minutes_and_0_turns_it_off`, `tests/test_deploy_autoupdate_recovery_defer.py::test_the_script_defaults`, `tests/test_deploy_autoupdate_recovery_defer.py::test_the_device_op_bar_still_comes_first_and_is_logged`, `tests/test_deploy_autoupdate_recovery_defer.py::test_the_deferral_touches_no_recovery_switch`, `tests/test_deploy_autoupdate_recovery_defer.py::test_a_clean_apply_restarts_and_logs_it`, `tests/test_deploy_autoupdate_recovery_defer.py::test_a_hold_that_began_before_the_install_defers_before_it`, `tests/test_deploy_autoupdate_recovery_defer.py::test_a_hold_that_began_during_the_install_does_not_stop_the_restart`, `tests/test_deploy_autoupdate_recovery_defer.py::test_no_recovery_deferral_comes_after_the_install_starts`, `tests/test_deploy_autoupdate_recovery_defer.py::test_a_device_op_at_restart_time_is_never_restarted_over_nor_waited_for`, `tests/test_deploy_autoupdate_recovery_defer.py::test_the_restart_still_comes_after_the_last_look`, `tests/test_deploy_autoupdate_recovery_defer.py::test_a_running_reset_scope_always_defers_even_past_the_bound`, `tests/test_deploy_autoupdate_recovery_defer.py::test_a_running_job_on_a_healthy_broker_is_left_to_the_idle_rule`, `tests/test_deploy_autoupdate_no_restart.py::test_a_no_restart_apply_clears_the_recovery_deferral_clock` |
| I24 (no restart under a running tenant job, and a serving worker ended only inside the owner's update window and when the box's idle command says idle, by the broker's own preempt with every wait bounded, its post-job gate waited out under the hold: busy gate always on with no setting; a job, device op or reset scope at the restart point gets no restart and no wait, and installed.sha stays old; an idle box there is restarted under a fresh hold; nothing slow runs between the last look and the restart; MainPID 0 counts no children; with `TTDEV_UPDATE_WINDOW_ONLY=1` an idle box, a job-end lap and a no-restart apply install only inside the window while the idle command says idle, and the restart point asks both again; a lap outside it holds nothing and clears update-ready) | `tests/test_deploy_autoupdate_idle_gate.py::test_the_idle_gate_is_always_on_with_no_setting`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_job_running_at_the_restart_point_gets_no_restart_and_no_wait`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_device_op_at_the_restart_point_gets_no_restart`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_reset_scope_at_the_restart_point_gets_no_restart`, `tests/test_deploy_autoupdate_idle_gate.py::test_an_idle_box_at_the_restart_point_is_restarted_under_a_fresh_hold`, `tests/test_deploy_autoupdate_idle_gate.py::test_nothing_slow_runs_between_the_last_busy_look_and_the_restart`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_stopped_broker_has_no_children_to_count`, `tests/test_deploy_autoupdate_idle_gate.py::test_an_idle_preemptable_job_is_handed_over_by_the_brokers_preempt_and_the_update_applies`, `tests/test_deploy_autoupdate_idle_gate.py::test_an_idle_command_that_says_busy_defers_and_leaves_no_hold`, `tests/test_deploy_autoupdate_idle_gate.py::test_an_idle_command_that_times_out_defers`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_preemptable_job_with_no_idle_command_set_defers`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_warm_worker_with_no_window_defers_without_asking_the_idle_command`, `tests/test_deploy_autoupdate_idle_gate.py::test_the_idle_commands_first_output_line_is_logged_with_a_busy_decision`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_window_that_closes_before_the_preempt_releases_the_hold_with_no_preempt`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_non_preemptable_job_defers_without_asking_the_idle_command`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_queued_job_beside_an_idle_preemptable_job_defers`, `tests/test_deploy_autoupdate_idle_gate.py::test_an_idle_command_turning_busy_before_the_preempt_releases_the_hold_with_no_preempt`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_preempt_that_never_starts_releases_the_hold_and_defers`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_preempted_job_that_never_ends_releases_the_hold_and_defers`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_post_job_gate_outlasting_the_job_wait_is_waited_out_and_the_update_applies`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_device_op_after_the_job_ended_is_waited_out_before_the_install`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_post_job_gate_outliving_the_cap_releases_the_hold_and_defers`, `tests/test_deploy_autoupdate_idle_gate.py::test_the_handover_waits_cover_the_brokers_grace_and_the_idle_command_is_bounded`, `tests/test_deploy_autoupdate_idle_gate.py::test_window_only_an_idle_box_outside_the_window_defers_with_no_hold_and_no_marker`, `tests/test_deploy_autoupdate_idle_gate.py::test_window_only_a_job_end_lap_outside_the_window_installs_nothing_and_holds_nothing`, `tests/test_deploy_autoupdate_idle_gate.py::test_window_only_a_running_job_outside_the_window_defers_and_leaves_no_marker`, `tests/test_deploy_autoupdate_idle_gate.py::test_window_only_an_idle_box_inside_the_window_applies_under_the_hold`, `tests/test_deploy_autoupdate_idle_gate.py::test_window_only_the_idle_command_is_asked_on_an_idle_box_before_the_hold_and_under_it`, `tests/test_deploy_autoupdate_idle_gate.py::test_window_only_an_idle_command_that_says_busy_defers_an_idle_box_but_keeps_the_marker`, `tests/test_deploy_autoupdate_idle_gate.py::test_window_only_a_window_that_closes_under_the_hold_releases_it_and_defers`, `tests/test_deploy_autoupdate_idle_gate.py::test_window_only_an_idle_command_that_turns_busy_under_the_hold_releases_it_and_defers`, `tests/test_deploy_autoupdate_idle_gate.py::test_without_window_only_an_idle_box_installs_with_the_window_closed_as_before`, `tests/test_deploy_autoupdate_idle_gate.py::test_the_stale_marker_is_dropped_at_the_top_before_any_gate_that_could_exit_without_touching_it`, `tests/test_deploy_autoupdate_no_restart.py::test_window_only_a_no_restart_apply_waits_for_the_window`, `tests/test_deploy_autoupdate_no_restart.py::test_window_only_a_no_restart_apply_also_asks_the_idle_command`, `tests/test_deploy_autoupdate_idle_gate.py::test_window_only_an_idle_command_that_fails_at_the_restart_point_gets_no_restart`, `tests/test_deploy_autoupdate_idle_gate.py::test_window_only_a_window_taken_back_during_the_install_gets_no_restart`, `tests/test_deploy_autoupdate_idle_gate.py::test_without_window_only_the_restart_point_ignores_the_window_and_the_idle_command`, `tests/test_deploy_autoupdate_idle_gate.py::test_window_only_a_file_that_is_not_a_fresh_regular_file_of_root_is_a_closed_window`, `tests/test_deploy_autoupdate_idle_gate.py::test_window_only_an_install_starts_only_with_ten_minutes_of_the_window_left`, `tests/test_deploy_autoupdate_idle_gate.py::test_window_only_the_restart_point_counts_the_full_sixty_minutes`, `tests/test_install_modes.py::test_the_update_window_settings_survive_an_install_config_rewrite`, `tests/test_deploy_autoupdate_idle_gate.py::test_window_only_without_a_window_file_installs_nothing`, `tests/test_deploy_autoupdate_idle_gate.py::test_window_only_a_window_that_closes_during_the_handover_stops_the_install`, `tests/test_deploy_autoupdate_idle_gate.py::test_without_window_only_any_existing_file_still_opens_the_window`, `tests/test_deploy_autoupdate_idle_gate.py::test_both_scripts_read_the_window_file_by_the_same_rule`, `tests/test_deploy_autoupdate_rollback.py::test_window_only_a_rollback_waits_for_the_window`, `tests/test_deploy_autoupdate_no_restart.py::test_window_only_a_broken_broker_still_waits_for_the_window`, `tests/test_deploy_install_live_swap.py::test_validator_timer_run_outside_the_update_window_builds_and_moves_nothing`, `tests/test_deploy_install_live_swap.py::test_validator_timer_run_builds_where_the_window_allows_it`, `tests/test_deploy_install_live_swap.py::test_validator_timer_run_with_no_live_tool_builds_outside_the_window` |
| I29 (no restart and no dispatch hold for a docs/tests/CI/pre-commit/updater-only update, the updater staged fail-closed; any other path, an uncomputable diff, a clone off the installed sha or an unhealthy broker restarts and logs every runtime path; coalescing and the rate limit still apply) | `tests/test_deploy_autoupdate_no_restart.py::test_a_docs_tests_and_ci_only_update_moves_the_tree_and_installed_sha_with_no_restart`, `tests/test_deploy_autoupdate_no_restart.py::test_a_mixed_update_restarts`, `tests/test_deploy_autoupdate_no_restart.py::test_an_update_touching_anything_the_broker_uses_restarts`, `tests/test_deploy_autoupdate_no_restart.py::test_a_diff_that_cannot_be_computed_restarts`, `tests/test_deploy_autoupdate_no_restart.py::test_an_unreadable_installed_sha_restarts`, `tests/test_deploy_autoupdate_no_restart.py::test_a_clone_left_ahead_by_an_unfinished_apply_restarts`, `tests/test_deploy_autoupdate_no_restart.py::test_a_broker_that_is_not_healthy_still_gets_its_restart`, `tests/test_deploy_autoupdate_no_restart.py::test_the_rate_limit_still_gates_a_no_restart_apply`, `tests/test_deploy_autoupdate_no_restart.py::test_a_no_restart_apply_does_not_drain_a_running_job`, `tests/test_deploy_autoupdate_no_restart.py::test_a_pre_commit_config_only_update_does_not_restart`, `tests/test_deploy_autoupdate_no_restart.py::test_a_restart_names_every_runtime_path_it_saw`, `tests/test_deploy_autoupdate_no_restart.py::test_a_restart_caps_the_runtime_path_list`, `tests/test_deploy_autoupdate_no_restart.py::test_the_allowlist_is_the_one_the_spec_names` |
| I31 (per-host apply stagger: FNV-1a of the hostname plus an optional offset, mod the window, 2700 s default, 0 off; added to both coalescing deadlines; deterministic and bounded; a broken broker is not staggered) | `tests/test_deploy_autoupdate_stagger.py::test_the_default_window_is_2700s`, `tests/test_deploy_autoupdate_stagger.py::test_the_stagger_is_deterministic_and_inside_the_window`, `tests/test_deploy_autoupdate_stagger.py::test_a_host_applies_exactly_its_stagger_after_the_branch_settles`, `tests/test_deploy_autoupdate_stagger.py::test_the_stagger_adds_to_the_quiet_period`, `tests/test_deploy_autoupdate_stagger.py::test_a_window_of_0_turns_the_stagger_off`, `tests/test_deploy_autoupdate_stagger.py::test_the_offset_moves_the_slot_by_that_much_mod_the_window`, `tests/test_deploy_autoupdate_stagger.py::test_a_non_number_offset_counts_as_0`, `tests/test_deploy_autoupdate_stagger.py::test_the_offset_does_nothing_when_the_stagger_is_off`, `tests/test_deploy_autoupdate_stagger.py::test_a_broken_broker_is_not_staggered` |
| I32 | `tests/test_apply_host_config_render.py::test_auto_fabric_key_already_in_etc_default_reaches_the_unit_before_the_first_start`, `tests/test_apply_host_config_render.py::test_auto_fabric_in_the_existing_unit_survives_a_re_render`, `tests/test_auto_fabric_setting.py::test_the_installer_reads_the_key_before_it_rewrites_etc_default_and_writes_it_back` |
| I30 (the pin's patches applied to every build, one that does not apply fails it; prefix keyed on SHA plus patch hash) | `tests/test_deploy_install_live_swap.py::test_validator_build_applies_the_pins_patches_under_a_patch_keyed_prefix`, `tests/test_deploy_install_live_swap.py::test_validator_patch_that_does_not_apply_fails_the_build`, `tests/test_deploy_install_live_swap.py::test_validator_changed_patch_builds_a_new_prefix_beside_the_live_one`, `tests/test_deploy_install_live_swap.py::test_host_config_counts_either_build_slot_as_built`, `tests/test_fabric_open_stagger_patch.py` (all), `tests/test_fabric_rtprof_terminate_patch.py` (all) |
| I34 | `tests/test_deploy_autoupdate_rollback.py` (all) |
| I35 | `tests/test_deploy_autoupdate_validator_wait.py` (all) |
| I36 | `tests/test_deploy_tt_smi_pin.py` (all) |
| I33 | `tests/test_deploy_autoupdate_idle_gate.py::test_queued_specs_under_a_live_job_end_mark_do_not_defer_the_lap`, `tests/test_deploy_autoupdate_idle_gate.py::test_queued_specs_with_a_dead_or_stale_job_end_mark_still_defer`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_running_job_still_defers_under_a_live_job_end_mark`, `tests/test_deploy_autoupdate_idle_gate.py::test_the_mark_is_read_again_under_the_lap_s_own_hold`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_busy_deferral_says_the_update_is_ready_and_the_install_clears_it`, `tests/test_deploy_autoupdate_idle_gate.py::test_the_broker_s_own_update_lap_is_no_running_job_under_a_live_mark`, `tests/test_deploy_autoupdate_idle_gate.py::test_only_the_lap_is_excused_under_a_live_mark`, `tests/test_deploy_autoupdate_idle_gate.py::test_the_lap_child_is_counted_without_a_live_mark`, `tests/test_deploy_autoupdate_coalesce.py::test_a_coalescing_lap_says_when_it_applies_and_logs_its_deferral` |
| I30 (the pin's patches applied to every build, one that does not apply fails it; prefix keyed on SHA plus patch hash) | `tests/test_deploy_install_live_swap.py::test_validator_build_applies_the_pins_patches_under_a_patch_keyed_prefix`, `tests/test_deploy_install_live_swap.py::test_validator_patch_that_does_not_apply_fails_the_build`, `tests/test_deploy_install_live_swap.py::test_validator_retry_after_an_interrupted_build_applies_the_patches_again`, `tests/test_deploy_install_live_swap.py::test_validator_changed_patch_builds_a_new_prefix_beside_the_live_one`, `tests/test_deploy_install_live_swap.py::test_host_config_counts_either_build_slot_as_built` |
| Autoupdate flow: one `autoupdate_apply` event per apply (`ts`, `iso`, `kind`, `from_sha`, `to_sha`, `restart_rc`), in the broker's journal dir and schema; `restart_rc` records a failed restart; a failed write only warns | `tests/test_deploy_autoupdate_idle_gate.py::test_apply_appends_one_autoupdate_apply_event_in_the_broker_schema`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_failed_restart_is_recorded_as_failed`, `tests/test_deploy_autoupdate_idle_gate.py::test_the_event_goes_to_the_brokers_journal_dir`, `tests/test_deploy_autoupdate_idle_gate.py::test_a_failed_event_write_only_warns`, `tests/test_deploy_autoupdate_idle_gate.py::test_the_obsolete_pending_defer_marker_is_removed_once` |
| I14 (the validator build runs at idle priority with bounded parallelism: idle CPU and IO class, the lowest weights, `-j` a quarter of the cores) | `tests/test_deploy_autoupdate_idle_gate.py::test_the_validator_build_runs_at_idle_priority_with_bounded_parallelism` |

**Unanchored (the claim stands on the script):** I2 (wheel/venv from this tree —
`install-tt-device-broker.sh`); the installer's flow ordering and lock opt-in; Galaxy detection
from `tt-smi` board_type; `/etc/default` write + `ensure_default` backfill and unit-read
fallbacks; `DEVICE_GROUP` preservation; autoupdate flock
serialization, sha short-circuit, dist-info recovery, eth-venv provisioning (fail-open);
reconcile steps 1–5 other than stray detection (revive predicate, socket perms, symlink repoint,
lock drift, log aging, per-user wiring cadence); the validator build flow and atomic flip
(`install-fabric-validator.sh`); the crash-recorder installer and `tt-crash-recorder.py`
capture logic; login-heal; client-setup's config-file writes; timer schedules (unit files).
