<!--
SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.

SPDX-License-Identifier: Apache-2.0
-->

# Security

Scope: caller identity and authorization — SO_PEERCRED identity on the unix socket
(`peercred.py`, `socket_transport.py`), privilege separation / run-as-submitter (`privsep.py`),
the owner format and ownership checks (kill/cancel), the job-exit-file trust model, the
`tt_device_exec` gate, and the bare-metal device lock (`tt-device-mcp lock`/`unlock`). Transport
wiring and tool schemas are spec 02; the reset gate's holder scan and force semantics are spec 04;
state-file paths and their layout are spec 06; the CLI surface is spec 07.

## Purpose

The broker arbitrates one device among mutually untrusting tenants, so it must know *who* is
asking before it acts: who a job runs as, who may kill it, who may push a diagnostic onto the
device, and who may reset it over someone else's run. The subsystem rests on one asymmetry: the
kernel's SO_PEERCRED on a unix socket is unforgeable, while any owner string in a request body is
a claim. Everything privileged keys off the former; the latter is used for attribution and for
the legacy single-user HTTP transport only. Privilege separation extends the same identity into
execution: a job runs *as* its submitter, in a systemd scope, so job-side privilege is the
submitter's own — and the bare-metal lock closes the flank, denying the device node to anything
that did not come through the broker at all.

## Invariants

- **I1 — Socket callers are identified by the kernel, never by self-report.** Every request over
  the unix socket carries the connecting process's real uid from SO_PEERCRED
  (`read_peer_credentials`), stamped into the ASGI scope at connection time and published
  per-request via the `current_peer_uid` contextvar. When a peer uid is present, `authz_owner`
  resolves the caller from it and ignores the request's `owner` field for authorization.
- **I2 — HTTP carries no identity.** A TCP/HTTP request has no peer credentials;
  `current_peer_uid` stays `None` and `authz_owner` returns the reported owner (or `"unknown"`)
  flagged unauthenticated. No privsep decision may treat that self-report as an identity: under
  active privsep, job submission and `tt_device_exec` over HTTP are refused outright
  (`privsep_identity_error`) and pointed at the socket.
- **I3 — Under privsep a job runs as its submitter, never as root by fallback.** With privsep
  active, every job and every exec runs as its real, non-root submitter via
  `systemd-run --scope --uid=<peer_uid>`. An identity that cannot be honored — no peer uid, or a
  uid with no passwd entry — is refused (`privsep_refusal`) *before* dispatch; the direct-exec
  fallthrough (which would run the work as the broker, root) is never taken for it. A caller who
  genuinely is root is not refused: it already runs as itself.
- **I4 — Privsep activation is conjunctive and explicit.** `should_privsep` requires all of: the
  `TT_DEVICE_MCP_PRIVSEP` opt-in, the daemon running as root (euid 0), and `systemd-run` on PATH.
  Any missing condition logs a warning and disables privsep entirely — jobs then run directly as
  the daemon (the intended legacy mode, where the daemon is not root). There is no partial mode.
- **I5 — Only the owner (or an equivalent identity) kills or cancels a job.** `_kill_job` resolves
  the caller through `authz_owner` and refuses unless `owner_matches(job.owner, caller)`: an exact
  match, or the job tagged `[agent]<caller>` — the agent-submitted job a user may manage under
  their bare name. Every kill/cancel is audited with both the requester and the job's owner
  (log line + `job_killed` health event), so "the broker killed it" is never the whole record.
- **I6 — Owner strings are `<user>` or `[agent]<user>`, and the broker derives both.** Over the
  socket the peer uid names the submitter and the surface the request arrived on decides the tag:
  the MCP endpoint gets `[agent]<user>`, every other route the bare `<user>`. The MCP path is
  matched positively, so a route that is neither reads as the plainer of the two. Nothing the
  caller sends is read — the tools take no `owner` field.

  The tag reads one way only. `[agent]` is proof the submission came through the MCP surface; a
  bare `<user>` is not proof a human typed it, because an agent may shell out to the CLI. Treat it
  as attribution, never as an authorization input — authz is the peer uid, which is the same
  either way. Over HTTP there is no peer identity, so a missing owner honestly stays
  `"unknown"` — untagged, since a label naming no one must not read as an agent's, nor match
  another identity-less caller. A uid with no passwd entry renders as `uid:<n>` rather than
  failing.
- **I7 — The broker's own observation of a job's exit outranks the job's record.** The exit file
  (`<job_id>.exit`, written by the job's own EXIT trap) is consulted only for a job this broker
  did not watch exit — one re-adopted across a broker restart. A broker that reaped the process
  itself uses `proc.returncode` and deletes the file unread. A re-adopted job that left no exit
  status is reported FAILED with an explanation, never COMPLETED; malformed content reads as no
  status. A per-user (redirected) exit directory is never widened world-writable. Each job starts
  on a fresh exit file owned by the uid it runs as, renamed into place in one step, never one another
  user or an earlier job with the same id left; a file that is not one plain regular file owned by
  the broker or the job's submitter reads as no status (spec 01 I8). A re-adopted job's submitter
  is the uid the broker wrote into its own log header at submit, never a value a tenant could
  write; without it the job has no submitter and only a broker-owned file counts.
- **I8 — `tt_device_exec` is gated, and force is scoped to exactly one gate.** Exec refuses:
  (a) under privsep, an identity-less or unhonorable caller (I2/I3); (b) while a job owned by
  someone else is running — unless `force=true`, which admits the diagnostic *alongside* the
  foreign run and puts the override on the record (`exec_forced` event naming caller, job, owner,
  command); (c) whenever the device is degraded for tenants — the same live-probe verdict the job
  runner gates on, including faults that set no in-memory flag (a chip off the bus). `force`
  covers only (b), never (c) or a broker device-op in flight.
- **I9 — The bare-metal lock is root-only, holds against later rules, and never claims more
  than it checked.** `tt-device-mcp lock`/`unlock` refuse without euid 0 and without an installed
  broker unit (the lock applies only to a broker host). The udev rule moves `/dev/tenstorrent` to
  `0660 root:ttdev` with final assignments (`GROUP:=`, `MODE:=`), so no rule read after it — the
  kernel driver package ships one that sorts later and sets `MODE="0666"` — can reopen the node.
  Locked means *every* device node is mode `0660` and group `ttdev`, never node 0 alone. `lock`
  proves both directions on every node before claiming success, with `access()` probes that open
  no chip: an admitted (`nobody:ttdev`) identity must have read and write — else it reverts rather
  than brick the host — and a non-ttdev identity must have neither — else it reverts rather than
  print a false LOCKED. A probe that reaches no verdict is reported as UNVERIFIED, not claimed.
  The group must stay empty: `lock`, reconcile and `/health` name every `ttdev` member with uid
  ≥ 1000 as "lock not effective for <user>" (a member opens the node without the broker).
  `unlock` restores world-rw and durably undoes the opt-in below: it sets `TTDEV_LOCK=0` in
  `/etc/default/tt-device-broker` (a host without the key is left alone) and strips both the
  `TT_DEVICE_MCP_DEVICE_GROUP` and `TT_DEVICE_MCP_DEVICE_LOCK` lines from the unit, so the next
  update's re-render neither re-installs the rule nor re-flips the nodes. `unlock` restarts the
  broker only if it is active; it never starts one that is stopped or disabled. `lock` undoes that
  in full: it adds both unit lines as the host config renders them (a line the unit or a
  drop-in already sets is not added again) and runs `daemon-reload`; it restarts the broker only
  when the group line is new or the running broker lacks it. A flip line added alone takes
  effect at the broker's next restart, so a repeat `lock` on a locked host never restarts the
  broker (a restart reruns the startup gate, fabric pass included, on a healthy device). The
  update's re-render keeps both lines a host's unit has, so a `lock` after an `unlock` survives
  the next update. Both are idempotent.
  *Opt-in through host config.* `TTDEV_LOCK=1` in `/etc/default/tt-device-broker` makes the
  update path's `apply-host-config.sh` install the rule (reload only), render the unit's
  `TT_DEVICE_MCP_DEVICE_GROUP=ttdev` and `TT_DEVICE_MCP_DEVICE_LOCK=1` lines (taken up by the
  update's own restart, never an extra one), keep the read-only smi wrapper, and remove each
  uid ≥ 1000 member from `ttdev` (jobs get the gid through `setpriv --regid`, so none needs membership).
  The mode flip itself (`udevadm trigger --subsystem-match=tenstorrent`) is the broker's, run only
  while no job is running and no re-adopted scope is live: a job started before the restart
  still carries its old gid and would get EACCES on its next open. `TTDEV_LOCK` unset or `0`
  leaves the host exactly as before (an existing unit's `TT_DEVICE_MCP_DEVICE_GROUP` and
  `TT_DEVICE_MCP_DEVICE_LOCK` lines are preserved, nothing is written).
  *Drift.* Once the lock is in effect (every node seen locked), reconcile checks mode and group on
  every node; on drift it re-triggers udev and stats again. Drift that persists is logged, recorded
  as a `device_lock_drift` health event and shown in `/health` (`device_lock`). Nothing reverts
  the host to cooperative on its own.
  *Recovery is untouched.* The ladder, `glx_reset`, power cycle, the startup check and the full
  health check with fabric run as root as before: privsep wraps only tenant jobs, the job
  output-dir preflight and `exec`, never a recovery path.
- **I10 — Read-only telemetry on a locked host stays read-only.** The `smi` path grants no write
  or reset capability: the client CLI rejects non-allowlisted flags before invoking anything, and
  the root-owned NOPASSWD wrapper installed by `lock` re-enforces the same read-only allowlist
  itself (any user may exec it, so it cannot trust its caller). The streaming server-side smi
  applies the same allowlist (`smi_args_ok`) before running as the broker. A sudoers drop-in that
  fails `visudo -c` is not installed. `-f`/`--filename` is not allowlisted: it writes a snapshot to
  a path the caller picks, which is a root write primitive. Workaround: `tt-device-mcp smi -s > file`.
- **I11 — An anonymous caller owns no holder.** Where an action is gated on device holders
  (the reset gate, spec 04), the caller's identity is the socket peer uid. Over HTTP on a privsep
  host there is no identity to scope the gate to, so every tenant holder counts as foreign and the
  gate fails closed; off privsep, HTTP keeps the legacy single-tenant skip. `MIN_TENANT_UID`
  (1000) divides tenants from infrastructure: holders below it (root, telemetry daemons) never
  count as foreign, unless they sit in a broker job or exec scope or their uid is named in
  `TT_DEVICE_MCP_TENANT_UIDS` (`device_holders.is_tenant`, 04 I6).
- **I14 — A UMD lock file never locks the next job out.** Before each job is spawned the broker sets
  every regular file `/dev/shm/TT_UMD_LOCK.*` that is not mode `0666` to `0666`
  (`privsep.make_umd_locks_world_rw`): the first job to open the device creates these under its own
  umask, and under privsep the next job runs as another user. It lstat-skips symlinks and anything
  that is not a regular file, changes the file through an `O_NOFOLLOW` descriptor, skips a file that
  vanishes, logs one INFO line with the count and up to five names, and on a file it may not change
  logs a warning and goes on. It never fails or holds up the job, and touches nothing else.
- **I15 — The broker signals only its own processes.** A device holder is the broker's own when it
  sits in a broker job or exec scope (`ttdev-job-*` / `ttdev-exec-*`), carries in its environment
  the tag of a job the broker is running or still sweeping (`TT_DEVICE_MCP_JOB_TAG`, random per
  run, handed to the job through its environment, never its command line:
  `device_holders.carries_job_tag`), is device work the broker registered
  (`note_broker_internal`), or descends from the broker process (`device_holders.broker_owned`);
  infrastructure (04 I6) never is. The tag is what ties a container a job started to that job:
  its parent is the container runtime, outside the job's scope, and nothing else links it back.
  So a job's container is its own only when the job passes the tag in (`docker run -e
  TT_DEVICE_MCP_JOB_TAG ...`); it is then counted as the job's (`scoped`) on every path below
  and by the job-end sweep (01). A container without a live job's tag (a cluster pod, another
  user's `docker run`, a finished job's container, a tag the broker never issued), or whose
  environment the broker cannot read within `JOB_TAG_READ_SEC` (0.5 s; the read waits on the
  process's mmap lock), stays foreign. Tags live in memory only: after a restart a container of
  a re-adopted job is foreign. Every path that signals a
  device holder asks this first: the pre-reset holder scan (04 I92, I103), the step and in-flight
  reclaims (`reclaim_foreign_holders`) and the dead-chip stop and kill (`_stop_device_users`,
  `_signal_device_holders`). Any other holder (another user's process, a container pod, a root
  tool) is named and left alone: the reclaim logs it, the dead-chip kill journals
  `foreign_holder_not_signalled`, and the pre-reset scan lists it as `foreign` and refuses an
  automatic reset under it. Whatever uid it runs as and whichever escalation is under way, the
  broker sends it no signal. One exception, never automatic: the post-step reclaim, which only a
  root peer declaring the allocation over can trigger, may also signal a holder outside any
  container (`device_holders.step_owned`: that allocation's straggler); a container or cluster pod
  is left alone there too.
- **I16 — Under privsep the broker reads a submitted env file as its submitter.** The daemon is root
  and the file's values come back in the job's log, so opening it as root would hand any submitter
  any file on the host. `_queue_job` reads it through a child running as the peer uid with that
  user's groups and an empty environment (`privsep.read_file_as`), so the kernel decides, on the same
  open that reads it; at most 1 MiB in 5 s. A file the submitter cannot read, or a caller with no
  identity to read as, refuses the submission before anything is read as root. A root caller and a
  broker without privsep read it directly, as before.

## Interfaces

Consumed by other subsystems and by tests:

- **`peercred.py`**: `PeerCredentials(pid, uid, gid)` (frozen; `.username` property),
  `username_for_uid(uid) -> str` (falls back to `uid:<n>`),
  `read_peer_credentials(sock) -> PeerCredentials | None` — `None`, never an exception, when the
  platform or socket cannot supply SO_PEERCRED, so a connection degrades to anonymous rather
  than crash.
- **`socket_transport.py`** (identity attach): a uvicorn `H11Protocol` subclass reads SO_PEERCRED
  at `connection_made` and stamps `("peercred", uid)` into the connection's client tuple, which
  uvicorn copies verbatim into `scope["client"]`; `peer_uid_from_scope(scope)` reads it back
  (TCP `("host", port)` tuples never match the marker); `PeerCredMiddleware` publishes it as the
  `current_peer_uid` contextvar for the request's task, so MCP tool handlers and `/api/*` routes
  see the same value; `current_peer_uid` defaults to `None` (HTTP).
- **`privsep.py`** (consumed by the job runner and `_exec_impl`):
  `privsep_enabled(env)` — the opt-in flag alone; `should_privsep(env)` — flag ∧ root ∧
  systemd-run; `systemd_run_prefix(uid, gid, device_group, unit)` — pure argv builder
  (cooperative: `systemd-run --scope --quiet --collect --uid=<uid> --gid=<gid> [--unit=<name>]`;
  lockdown: `systemd-run --scope --quiet --collect [--unit=<name>] -- setpriv --reuid=<uid>
  --regid=<device group> --groups=<submitter's groups> env HOME=… USER=… LOGNAME=… SHELL=…`,
  from the submitter's passwd entry);
  `privsep_prefix_for(peer_uid, env, unit) -> list | None` — the prefix, or `None` meaning "run
  directly" (privsep off, no peer, caller is root, or no passwd entry);
  `privsep_refusal(peer_uid, env) -> str | None` — the refusal reason when `None` from
  `privsep_prefix_for` must NOT be read as "run it anyway";
  `make_umd_locks_world_rw(lock_dir=None) -> list` — I14, the directory `UMD_LOCK_DIR` read at call time. Env knobs: `TT_DEVICE_MCP_PRIVSEP`
  (opt-in), `TT_DEVICE_MCP_DEVICE_GROUP` (lockdown gid; `DEFAULT_DEVICE_GROUP = "ttdev"`),
  `TT_DEVICE_MCP_DEVICE_LOCK=1` (the broker applies the mode flip between jobs; rendered from
  `TTDEV_LOCK=1`).
- **`server.py` authz helpers**: `authz_owner(reported) -> (owner, authenticated)`;
  `owner_matches(job_owner, caller_owner) -> bool`; `privsep_identity_error() -> dict | None`
  (the transport-level guard); `Job.peer_uid` — the submitter's SO_PEERCRED uid captured at queue
  time, `None` over HTTP, carried in the durable queued-job spec so a restart preserves the
  privsep target.
- **`device_holders.MIN_TENANT_UID`** (= 1000): the tenant/infrastructure boundary, used by the
  reset gate (spec 04) and the health gate's holder checks (spec 03) through
  `device_holders.is_tenant`, which also counts a broker-scoped holder, a holder in a
  container's cgroup (docker, containerd, podman; any uid, except infrastructure such as the
  telemetry server and its pod, which nothing signals, 04 I6) and a `TT_DEVICE_MCP_TENANT_UIDS`
  uid. A container still holding the device after a job ends holds it (`foreign_holder`) until
  the 10-min bound's ladder clears it and a full check passes (04 I103).
- **Lock surface** (`cli.py`): `cmd_lock` / `cmd_unlock` (sudo; `tt-device-mcp lock|unlock`);
  artifacts managed by them: the udev rule (`99-tenstorrent-ttdev.rules`), the
  `TT_DEVICE_MCP_DEVICE_GROUP=ttdev` and `TT_DEVICE_MCP_DEVICE_LOCK=1` lines in the broker unit,
  `TTDEV_LOCK` in `/etc/default/tt-device-broker` (`unlock` sets it to `0`), the read-only smi
  wrapper + its sudoers drop-in, the login banner. `_device_locked()` — group+mode check of every real
  device node (never `by-id/`) — selects the CLI `smi` path.
- **`device_lock.py`**: `device_nodes()`, `node_drift(nodes)` (nodes not `0660` group `ttdev`),
  `human_members()` (uid ≥ 1000 members of `ttdev`), `opted_in(env)`, `health_view()` (the
  `/health` `device_lock` block) and `flip()` (the broker's one mode flip, called only between jobs).
- **`deploy/tt-device-lock.sh`** (installed as `$ROOT/device-lock.sh`): `apply` (rule, group,
  member removal; called by `apply-host-config.sh` under `TTDEV_LOCK=1`) and `check` (reconcile's
  drift and member report).

## Behavior

**Identity resolution.** Unix socket: SO_PEERCRED is read once per connection and rides the ASGI
scope into a per-request contextvar; the caller *is* that uid, and their display name is its
passwd entry. HTTP/TCP: no credentials exist; the reported `owner` field is accepted as an
unauthenticated claim (attribution, queue display, legacy single-user authz). A socket whose
platform cannot supply SO_PEERCRED degrades to the HTTP behavior rather than refusing the
connection.

**Owner derivation at submission.** `_queue_job` derives the label itself (`submitting_owner`):
the peer uid names the user, the request surface decides the tag. No route reads an owner from a
request body, so a caller cannot name anyone — themselves included. Off the socket there is no
identity and the label is `unknown`. `job.peer_uid` is captured separately from the label;
privsep targets the uid, never the label.

**Kill/cancel authorization.** `_kill_job(job_id, owner)` (shared by the REST route and the MCP
tool): resolve `caller_owner` via `authz_owner` (peer uid wins; reported owner only over HTTP);
refuse with "Permission denied: job belongs to \<owner\>" unless `owner_matches`. A RUNNING job is
terminated scope-aware (`_terminate_job`, spec 01 I5 — a privsep job's scope is signalled, not the
wrapper's process group); a QUEUED job, or a RUNNING one before the runner's spawn check (spec 01 I77), is cancelled in place; a RUNNING one past it with no pid and no live scope is refused (spec 01 I77). The requester and the job's owner
are both logged and journalled.

**Privsep job launch.** Before a job flips to RUNNING, the runner evaluates
`privsep_refusal(job.peer_uid)`: any reason terminalizes the job as FAILED with the reason in its
error and log — refusal must never wedge the runner, and the job is never dispatched as root.
Otherwise `privsep_prefix_for(job.peer_uid, unit=job_scope_unit(job_id))` yields either a
`systemd-run` prefix (job runs as the submitter, in a named transient scope that survives — and is
re-adoptable after — a broker restart) or `None` (legacy direct exec: privsep off, or the caller is
root). Cooperative mode keeps the submitter's primary gid; lockdown mode
(`TT_DEVICE_MCP_DEVICE_GROUP` set, node locked to `0660 root:ttdev`) runs the job with the device
group as its *primary* gid so plain DAC admits it while bare shells are denied.

**Exec gating** (`_exec_impl`, shared by the MCP tool and REST route), in order:
1. `privsep_identity_error()` — identity-less exec under privsep is refused toward the socket.
2. Foreign-run check: a RUNNING job not owned by the caller refuses without `force`; with
   `force`, the exec proceeds alongside the run and the override is audited first.
3. Degraded check: `_device_degraded_for_tenant()` — the live-probe verdict, not just in-memory
   flags — refuses with the hold reason. Exec is a short synchronous call, so it refuses and says
   why rather than queueing behind a possibly minutes-long device op.
4. `privsep_refusal(current_peer_uid.get())` — the passwd-less-uid case the step-1 guard cannot
   see; fail closed rather than run as the broker.
5. Launch: under privsep, in its own deterministically named scope (so a timeout reaps the scope,
   not merely the `systemd-run` wrapper); otherwise in its own session (killpg on timeout). Every
   exec lands in the action log under the resolved caller.

**Straggler reclaim.** `reclaim_foreign_holders` signals device holders at or above
`MIN_TENANT_UID` (SIGTERM, grace, SIGKILL). It is reachable only from `post-step`, whose route
refuses a non-root peer (`SO_PEERCRED`), because only a caller that owns the allocation's
lifecycle can assert that a remaining holder is a straggler rather than a tenant. It signals only
pids present in its own first scan — a pid that appears only in a later rescan is a holder that
opened the device after the reclaim began, not a straggler of the allocation that just ended, and
is reported as a survivor rather than escalated onto. Two exclusions are structural: it never
signals a holder `is_tenant` does not count (infrastructure below `MIN_TENANT_UID` that survives a
board reset), and it never
signals itself or its own process group. It has no way to recognize "a broker-owned job" as such
— under privsep that job runs as its submitter's uid and looks like any other tenant holder — so
protecting a live broker job from the reclaim is the in-flight guard's job (`_broker_work_in_flight`,
re-checked after the reclaim returns), not a property of this function. The guard also refuses
while a re-adopted job's scope has not ended, even once the job reads KILLED: its processes may
still be winding down, and a SIGTERM there skips the scope's own graceful stop. A job the broker itself
means to end still terminates through `_kill_job`.

**Job-step routes are root-only.** `/api/tt_device_pre_step` and `/api/tt_device_post_step`
refuse any peer whose `SO_PEERCRED` uid is not 0, including an unauthenticated caller. Both can
reset the device and `post-step` can SIGKILL another user's processes; the authority to declare
an allocation over is not a tenant's.

**Lock mechanics.** `lock`: create the `ttdev` system group; write the device-group line into the
broker unit and restart it *first* (privsep jobs must already carry gid=ttdev before the node
locks, or admitted work is denied in the gap). The restart happens only when it changes something:
when the unit or a drop-in already sets the group and the running broker's env carries it (or the
broker is stopped), `lock` prints "already locked" and leaves the unit and the broker alone.
Then write the udev rule and re-trigger the subsystem;
then self-check every device node with `access(R_OK|W_OK)` (no open, so no chip is touched) —
positive (systemd-run as `nobody:ttdev` must have access to every node; failure reverts via
`unlock`) and negative (same uid without the group must have access to none, the denial told
apart by a dedicated exit code from a probe that never ran; access reverts, an inconclusive probe
is reported unverified); report each `ttdev` member with uid ≥ 1000; finally install the read-only
smi wrapper (root-owned `0700`, validated sudoers `0400 root:root`) and the login banner. `unlock`
removes the rule, re-triggers, strips the unit line, removes banner and wrapper, restarts the
broker.

**Opt-in lock flip.** With `TT_DEVICE_MCP_DEVICE_LOCK=1` and the device group in its env, the broker
checks every 30 s whether any node is not yet `0660 ttdev`; once no job is running and no
re-adopted scope is live, and the device is healthy (no recovery or reset in flight), it runs `udevadm trigger --subsystem-match=tenstorrent`, settles and
stats every node again. All nodes locked marks the lock in effect
(`/run/tt-device-broker/device_lock_applied`, which arms reconcile's re-trigger); any node still
open is recorded once as `device_lock_drift` and the loop stops — it never retries without bound
and never unlocks. A job dispatched during the flip is safe: under the opt-in every job since
the broker started carries the device gid, so only a job re-adopted from before that start could
lose access, and the flip waits for those.

**Read-only smi.** On a locked host `tt-device-mcp smi` execs the wrapper via `sudo -n`; on a
cooperative host it execs `tt-smi` directly. Both the CLI and the wrapper independently enforce
the read-only flag allowlist, so neither trusts the other. The server-side streaming smi applies
the same allowlist and runs as the broker (read-only, parallel to jobs, telemetry never blocks
the queue).

## Design decisions

**Why SO_PEERCRED.** Anything a client sends — an `owner` field, a header — is forgeable by any
process that can reach the endpoint, and localhost HTTP is reachable by every local user. The
kernel's SO_PEERCRED is populated from the connecting process's task credentials and cannot be
faked without already having those credentials. It also costs nothing to deploy: no tokens to
issue, rotate, or leak on a box whose users already have Unix identities.

**Why refuse, not fall back, on an unhonorable identity.** When privsep is active the broker runs
as root, so the only fallthrough from "cannot build a per-user scope" is "exec directly as root" —
a silent privilege *escalation* handed to exactly the callers whose identity is least established
(HTTP, or a uid the host cannot resolve). `privsep_prefix_for` returning `None` is therefore
deliberately ambiguous ("run directly" is correct for root callers and for privsep-off), and
`privsep_refusal` exists as the separate, explicit predicate for "this None means refuse". Callers
consult it before dispatch; a missing consultation would fail open, which is why both the runner
and exec check it independently of the transport guard.

**Why the lock exists.** Serialization by queue only binds tenants who use the queue. On a shared
host, one bare-metal `tt-smi` or stray pytest opens the device under a running job and wedges the
mesh (spec 03/04 exist because of exactly this). The lock moves enforcement from convention to the
kernel: DAC on the device node denies any process not admitted through a broker scope. Group-based
DAC via the job's primary gid was chosen over systemd `DevicePolicy` properties because a
scope rejects transient `-p` exec properties (`SupplementaryGroups` included: a scope has no exec
context), and plain DAC suffices. `systemd-run --uid/--gid` also clears the submitter's
supplementary groups, so a lockdown job is launched through `setpriv`, which sets the device group
as primary gid and keeps the submitter's own groups (`--groups`). The self-checks exist because a
lock that silently fails open is worse than no lock: it converts "unprotected" into "believed
protected".

**Why `MIN_TENANT_UID`.** System uids (< 1000) belong to infrastructure that legitimately holds
the device continuously — telemetry exporters, the broker's own tooling. Treating them as tenants
would make every holder-gated action permanently refusable on any instrumented host. Treating
uids ≥ 1000 as tenants is the conservative default: a human's process is never reset over. A job
submitted by a service account is still a tenant's job: its processes sit in the broker's
`ttdev-job-*.scope`, which they cannot leave, so a straggler that outlives the job's KILLED or
finished status (seconds while the scope winds down) still blocks. A service account that also
runs device work outside the broker is named in `TT_DEVICE_MCP_TENANT_UIDS`. Root is never one,
even if named: its daemons hold the device permanently and would block every gate for good. Spec 04
(I6, I7) defines how the reset gate and the automatic ladder consume the boundary.

**Why the exit file defers to the broker's own reaping.** A record written by the job is the only
exit evidence that survives a broker restart (the scope reports its exit only to whoever spawned
it), but it is also job-side state; preferring the broker's own `waitpid` result whenever the
broker witnessed the exit keeps the authoritative path kernel-sourced and confines reliance on the
job-side record to the one case with no alternative.

## Test anchors

| Claim | Test(s) |
|---|---|
| I1 (credential parse) | `tests/test_peercred.py::TestReadPeerCredentials::test_parses_pid_uid_gid`, `tests/test_peercred.py::TestReadPeerCredentials::test_distinct_uid` |
| I1 (graceful None) | `tests/test_peercred.py::TestReadPeerCredentials::test_returns_none_on_oserror`, `tests/test_peercred.py::TestReadPeerCredentials::test_returns_none_when_attribute_missing`, `tests/test_peercred.py::TestReadPeerCredentials::test_returns_none_on_short_blob` |
| I1 (scope stamp → contextvar) | `tests/test_socket_transport.py::TestPeerUidScope::test_peer_uid_from_unix_scope`, `tests/test_socket_transport.py::TestPeerUidScope::test_middleware_publishes_and_clears_contextvar` |
| I1 (peer uid overrides self-report) | `tests/test_authz.py::TestAuthzOwner::test_socket_overrides_reported_owner` |
| I2 (HTTP anonymous) | `tests/test_socket_transport.py::TestPeerUidScope::test_tcp_scope_has_no_peer_uid`, `tests/test_socket_transport.py::TestPeerUidScope::test_missing_client_is_none`, `tests/test_authz.py::TestAuthzOwner::test_http_uses_reported_owner`, `tests/test_authz.py::TestAuthzOwner::test_http_unknown_when_no_owner` |
| I2 (privsep refuses identity-less) | `tests/test_privsep_guard.py::test_guard_refuses_identity_less_under_privsep`, `tests/test_privsep_guard.py::test_guard_allows_when_peer_uid_present`, `tests/test_privsep_guard.py::test_no_guard_when_privsep_disabled` |
| I3 (refuse, never root fallback) | `tests/test_privsep.py::test_privsep_refusal_refuses_identity_less`, `tests/test_privsep.py::test_privsep_refusal_refuses_uid_without_passwd`, `tests/test_privsep.py::test_privsep_refusal_allows_root`, `tests/test_privsep.py::test_privsep_refusal_allows_resolvable_uid`, `tests/test_privsep.py::test_privsep_refusal_none_when_inactive` |
| I3 (prefix construction) | `tests/test_privsep.py::test_privsep_prefix_for_builds_when_enabled`, `tests/test_privsep.py::test_privsep_prefix_for_skips_root_and_unknown_uid`, `tests/test_privsep.py::test_privsep_prefix_for_returns_none_when_disabled` |
| I4 | `tests/test_privsep.py::test_privsep_enabled_flag`, `tests/test_privsep.py::test_should_privsep_requires_root_and_systemd` |
| I5 (owner matching) | `tests/test_authz.py::TestOwnerMatches::test_exact_match`, `tests/test_authz.py::TestOwnerMatches::test_mismatch`, `tests/test_authz.py::TestOwnerMatches::test_agent_prefixed_job_matches_bare_user`, `tests/test_authz.py::TestOwnerMatches::test_agent_prefix_does_not_match_other_user` |
| I5 (kill audit) | `tests/test_recent_jobs.py::test_an_interrupted_job_names_the_user_who_killed_it` |
| I6 (owner and tag derived, never reported) | `tests/test_device_safety.py::test_the_owner_comes_from_the_peer_uid_and_the_surface`, `tests/test_reset.py::test_a_reset_row_is_owned_by_the_caller_not_by_what_they_posted` |
| I6 (the surface is derived from the request path, not reported) | `tests/test_socket_transport.py::TestPeerUidScope::test_the_middleware_derives_the_surface_from_the_request_path` |
| I6 (end to end: the surface that carried the submit is what tags it) | `tests/test_socket_transport.py::test_the_surface_that_carried_the_submit_is_what_tags_the_owner` |
| I6 (no tool accepts an owner field) | `tests/test_authz.py::test_no_tool_takes_an_owner_field` |
| I6 (no peer identity means no tag) | `tests/test_authz.py::test_without_a_peer_identity_there_is_no_agent_tag` |
| I6 (uid rendering) | `tests/test_peercred.py::TestUsernameForUid::test_root_resolves`, `tests/test_peercred.py::TestUsernameForUid::test_unknown_uid_falls_back`, `tests/test_peercred.py::TestUsernameForUid::test_credentials_username_property` |
| I7 (re-adopted exit recovery) | `tests/test_readopt.py::test_readopted_job_recovers_its_real_exit_code`, `tests/test_readopt.py::test_a_signalled_job_records_a_real_exit_status` |
| I7 (no status ≠ completed) | `tests/test_readopt.py::test_readopted_job_with_no_exit_status_is_not_called_completed` |
| I7 (fresh file per job; a co-tenant's or linked file is no status) | `tests/test_job_exit_file.py::test_a_co_tenant_cannot_win_the_path_while_the_fresh_file_is_made`, `tests/test_job_exit_file.py::test_an_exit_file_another_user_owns_reads_as_unknown`, `tests/test_job_exit_file.py::test_an_exit_file_that_is_not_one_plain_file_reads_as_unknown`, `tests/test_job_exit_file.py::test_a_co_tenants_exit_0_never_releases_a_readopted_job_without_a_reset`, `tests/test_job_exit_file.py::test_a_readopted_privsep_jobs_clean_exit_is_still_its_own`, `tests/test_job_exit_file.py::test_a_co_tenants_file_is_still_unknown_for_a_readopted_job`, `tests/test_job_exit_file.py::test_a_log_another_user_could_have_written_names_no_submitter` |
| I7 (redirected dir not widened) | `tests/test_readopt.py::test_a_redirected_job_exit_dir_is_not_made_world_writable`, `tests/test_readopt.py::test_the_job_exit_dir_is_redirectable` |
| I8 (degraded / live-probe gate) | `tests/test_device_safety.py::test_exec_refuses_the_device_the_broker_is_working_on`, `tests/test_device_safety.py::test_exec_refuses_a_chip_off_the_bus` |
| I8 (force alongside foreign, audited) | `tests/test_device_safety.py::test_exec_force_runs_a_diagnostic_alongside_a_foreign_job` |
| I8 (scoped exec reaping) | `tests/test_device_safety.py::test_exec_timeout_scope_routes_a_privsep_diagnostic`, `tests/test_device_safety.py::test_exec_timeout_kills_the_command_it_gave_up_on` |
| I9 (self-checks decide) | `tests/test_cli.py::test_cmd_lock_locks_when_deny_probe_is_refused`, `tests/test_cli.py::test_cmd_lock_refuses_when_deny_probe_opens_the_node` |
| I9 (final rule beats a later 0666 rule) | `tests/test_device_lock.py::test_the_rule_assigns_group_and_mode_final`, `tests/test_device_lock.py::test_a_later_kmd_rule_cannot_reopen_the_node` |
| I9 (every node, not node 0) | `tests/test_device_lock.py::test_device_locked_checks_every_node`, `tests/test_device_lock.py::test_check_retriggers_and_records_persistent_drift`, `tests/test_device_lock.py::test_check_heals_drift_without_an_event`, `tests/test_device_lock.py::test_check_never_triggers_before_the_lock_is_in_effect` |
| I9 (probes open no chip) | `tests/test_device_lock.py::test_lock_probes_use_access_on_every_node_and_never_open`, `tests/test_device_lock.py::test_lock_reports_unverified_when_the_probe_has_no_verdict` |
| I9 (group must be empty) | `tests/test_device_lock.py::test_human_members_skips_system_accounts`, `tests/test_device_lock.py::test_lock_names_members_it_is_not_effective_for`, `tests/test_device_lock.py::test_check_reports_members`, `tests/test_device_lock.py::test_apply_empties_the_group_and_installs_the_rule` |
| I9 (opt-in via host config; off leaves the host as is) | `tests/test_device_lock.py::test_lock_opt_in_renders_both_unit_lines`, `tests/test_device_lock.py::test_lock_off_renders_no_lock_lines`, `tests/test_device_lock.py::test_lock_off_preserves_an_existing_group_line`, `tests/test_device_lock.py::test_apply_runs_only_under_the_opt_in` |
| I9 (unlock clears the opt-in; an update after it stays unlocked) | `tests/test_device_lock.py::test_unlock_clears_the_opt_in_and_both_unit_lines`, `tests/test_device_lock.py::test_unlock_leaves_a_host_without_the_opt_in_alone`, `tests/test_device_lock.py::test_an_update_after_unlock_renders_no_lock_lines`, `tests/test_device_lock.py::test_unlock_restarts_only_an_active_broker` |
| I9 (broker flips only between jobs; drift shown, never reverted) | `tests/test_device_lock.py::test_flip_waits_for_a_running_job`, `tests/test_device_lock.py::test_flip_waits_for_a_readopted_scope`, `tests/test_device_lock.py::test_flip_marks_the_lock_in_effect`, `tests/test_device_lock.py::test_flip_records_drift_once_and_never_unlocks`, `tests/test_device_lock.py::test_health_shows_drift_and_members` |
| I9 (recovery never wrapped by privsep) | `tests/test_device_lock.py::test_privsep_wraps_no_recovery_path` |
| I9 (repeat lock never restarts the broker) | `tests/test_cli.py::test_cmd_lock_skips_restart_when_already_locked`, `tests/test_cli.py::test_cmd_lock_skips_restart_when_a_drop_in_sets_the_group`, `tests/test_cli.py::test_cmd_lock_skips_restart_when_broker_is_stopped_and_unit_is_set`, `tests/test_cli.py::test_cmd_lock_restarts_when_it_adds_the_group`, `tests/test_cli.py::test_cmd_lock_restarts_when_live_broker_lacks_the_group` |
| I9 (banner tracks state) | `tests/test_cli.py::test_refresh_banner_tracks_lock_state` |
| I10 (wrapper + sudoers) | `tests/test_cli.py::test_install_smi_ro_wrapper_creates_wrapper_and_sudoers`, `tests/test_cli.py::test_install_smi_ro_wrapper_skips_sudoers_on_visudo_failure`, `tests/test_cli.py::test_smi_ro_wrapper_rejects_reset_flag`, `tests/test_cli.py::test_remove_smi_ro_wrapper_is_idempotent` |
| I10 (streaming smi allowlist) | `tests/test_reset.py::test_smi_args_ok_allows_readonly_rejects_reset` |
| I11 (anonymous fails closed) | `tests/test_reset.py::test_privsep_http_reset_refuses_over_a_foreign_holder`, `tests/test_reset.py::test_privsep_http_reset_allows_a_provably_idle_device`, `tests/test_reset.py::test_non_privsep_http_reset_keeps_the_legacy_skip`, `tests/test_reset.py::test_privsep_streaming_reset_refuses_over_a_foreign_holder` |
| I11 (tenant boundary) | `tests/test_reset_gate.py::TestForeignHolders::test_ignores_system_holders`, `tests/test_reset_gate.py::TestForeignHolders::test_foreign_holders_filters_caller` |
| I14 | `tests/test_umd_locks.py::test_a_lock_file_is_made_world_rw_and_one_line_names_it`, `tests/test_umd_locks.py::test_the_log_line_names_at_most_five_files`, `tests/test_umd_locks.py::test_symlinks_directories_and_fifos_are_skipped`, `tests/test_umd_locks.py::test_a_symlink_swapped_in_after_the_lstat_is_not_followed`, `tests/test_umd_locks.py::test_a_file_that_vanishes_is_skipped_quietly`, `tests/test_umd_locks.py::test_permission_denied_warns_and_goes_on`, `tests/test_umd_locks.py::test_the_runner_opens_the_lock_files_before_it_spawns_the_job`, `tests/test_umd_locks.py::test_a_failure_in_the_lock_step_never_fails_the_job` |
| I15 | `tests/test_foreign_holder_never_signalled.py` (all), `tests/test_job_container_owned.py` (all), `tests/test_foreign_holder_power_cycle.py::test_the_pre_cycle_scan_signals_no_foreign_holder_and_refuses_the_reset`, `tests/test_foreign_holder_power_cycle.py::test_every_reset_under_a_foreign_holder_is_refused_and_no_cycle_follows`, `tests/test_late_chips_after_driver_wait.py::test_the_late_chip_second_reset_never_signals_a_foreign_holder` |
| I16 | `tests/test_env_file_as_submitter.py::test_the_submitters_env_file_is_read_as_the_submitter`, `tests/test_env_file_as_submitter.py::test_a_refused_slow_or_oversized_read_is_a_value_error`, `tests/test_env_file_as_submitter.py::test_an_env_file_the_submitter_cannot_read_refuses_the_submission`, `tests/test_env_file_as_submitter.py::test_a_caller_without_identity_has_no_env_file_read_for_it` |
| B-Privsep launch (gid modes) | `tests/test_privsep.py::test_systemd_run_prefix_cooperative_keeps_user_gid`, `tests/test_privsep.py::test_systemd_run_prefix_lockdown_uses_device_gid_and_keeps_groups`, `tests/test_privsep.py::test_lockdown_prefix_for_keeps_the_submitters_groups_and_login_env`, `tests/test_privsep.py::test_groups_for_includes_primary_and_supplementary`, `tests/test_privsep.py::test_cooperative_mode_keeps_user_gid`, `tests/test_privsep.py::test_lockdown_uses_device_gid_via_env` |
| B-Kill (scope-aware terminate) | `tests/test_reset.py::test_a_live_privsep_kill_signals_the_scope_not_the_pgroup`, `tests/test_reset.py::test_terminate_job_falls_back_to_killpg_without_a_scope` |
