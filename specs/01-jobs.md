<!--
SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.

SPDX-License-Identifier: Apache-2.0
-->

# Jobs

Scope: the job subsystem — queue, runner, lifecycle, timeouts, retention, environment
resolution, process-group cleanup, log files, and job survival across a broker restart.
All in `server.py` unless named otherwise.

## Purpose

The broker exists to serialize all tenant access to one Tenstorrent device: every command
runs as a job, jobs run strictly one at a time, and every job leaves a complete durable
record (its log file) regardless of how it ended. The job subsystem is the main loop —
`job_runner` — plus the submission funnel (`_queue_job`) and the persistence that lets both
the queue and a running job outlive the broker process.

## Invariants

- **I1** — At most one job is RUNNING at any time. The runner is a single task that
  dispatches, awaits, and finalizes one job before dequeuing the next, and it MUST wait out
  any job re-adopted from a previous broker instance before dispatching
  (`readopted_scopes`). Killing a re-adopted job does not end that wait: its entry stays
  until its scope has stopped (`_monitor_readopted_scope`).
- **I2** — `MAX_TIMEOUT_SEC` (1500 s / 25 min) is a hard ceiling on `timeout_sec`, clamped
  in `_queue_job` — the single funnel shared by the MCP tools and the REST route — never
  only at a tool schema. At the ceiling, the timeout message MUST NOT offer a way to raise
  it. A no-timeout-except-on-contention job's `timeout_sec` is clamped the same way (I20).
  A yield-at-once job (I73) has the ceiling `YIELD_MAX_TIMEOUT_SEC` (14400 s / 4 h) instead, on every path.
- **I3** — The job log file is created at queue time, before the job is enqueued, so it can
  be tailed immediately; it is the complete, durable record of the run (in-memory capture is
  a bounded tail, `JOB_CAPTURE_MAX_LINES`).
- **I4** — Every job starts in its own session (`os.setsid`), so pid == pgid, and the
  runner's `finally` block sweeps every process the job left behind so no orphaned child
  can hold the device after the job is finalized. A privsep job's scope is stopped
  first, on every end (`_stop_job_scope`): a child that left the job's process group
  survives `killpg` but not its scope. The stop follows I5's ladder (SIGINT, then
  `systemctl stop` after `GRACEFUL_KILL_GRACE_SEC`) and costs one `systemctl is-active`
  when the scope already ended with its job. A scope still active is re-checked for up to
  `_SCOPE_SETTLE_SEC` (systemd sees an emptied cgroup asynchronously) before it counts as a
  leftover. After a kill or a hung reap the SIGINT was already sent, so it is not repeated:
  the stop waits out the grace and then reaps. A leftover that is still active after the
  grace, so it needs the `systemctl stop` reap, marks the device dirty whatever the job's
  exit (an exit-0 job included): the reap kills it without the SIGINT unwind, possibly
  mid-device-op, so the post-job gate runs the full check, fabric pass included, and the
  device is not handed to the next job until it verifies (I5; gate internals spec 03). A
  job the broker's own recovery killed is exempt (I14). The SIGKILL is a sweep of what is
  left once the job has exited or been through the I5 ladder, never the first signal a job
  that may still hold the device receives.
  The sweep (`job_reap.reap_job_survivors`) then takes what is left. A process
  belongs to the job when it shares its process group or session, sits in its scope's
  cgroup, carries the run's `TT_DEVICE_MCP_JOB_TAG` value (exported into every job's shell,
  so a child that started its own session is still found after its parent exits, and so is a
  container the job started with that value passed in: 05 I15), or
  descends from any of those. An empty environ does not rule the tag out: a process inside
  execve reads empty until its new image's is mapped, so a live user process (not a kernel
  thread or zombie) that reads empty is re-read, at most `job_reap.TAG_REREAD_SEC` (0.1 s)
  per scan for all of them together. A process the first scan found stays the job's in the
  re-scan while it lives (same pid and starttime): past exit_mm its tag no longer reads.
  Leftovers get SIGTERM, then SIGKILL after
  `SURVIVOR_TERM_GRACE_SEC` (10 s); with nothing left, the sweep costs one /proc scan and a
  `killpg` backstop. A process still alive after SIGKILL (state D: stuck in the kernel) is
  named in the broker log and the job log, and if it holds or may hold the device, the
  device is marked dirty with the job and pid, so the next job waits until it is gone. A
  broker shutdown that lands mid-sweep lets the sweep and the job's bookkeeping finish first.
- **I5** — A job is never killed with bare SIGKILL first. Termination is the ladder SIGINT
  (`GRACEFUL_KILL_GRACE_SEC` = 60 s) → SIGTERM (`SIGTERM_GRACE_SEC` = 15 s) → SIGKILL,
  because only SIGINT unwinds a Python/ttnn job into the teardown that releases the device.
  The one shorter SIGINT window is the silence reap's (I10, `HUNG_SIGINT_GRACE_SEC` = 10 s).
  A job running in a systemd scope (privsep, or re-adopted) MUST be signalled via the
  scope, never by `killpg` on the wrapper pid (`_terminate_job`). A finished job's
  leftover that outlives SIGINT and needs the `systemctl stop` reap leaves the device
  dirty (I4); `_terminate_scope` reports whether it escalated. The ladder holds on every path that ends
  a running job: timeout, the hung reaper, a user kill, and an error raised in the broker
  itself while the job runs (the runner's exception path). A SIGKILL as the first signal
  skips the runtime's device close, which leaves its chips at the busy clock.
- **I6** — A broker restart loses no job. RUNNING jobs are re-adopted from their
  `ttdev-job-<id>.scope` units; QUEUED jobs are restored from persisted specs in queue
  order: by `queued_at`, then the job id as a number, never by filename (ids wrap, and a
  filename sort runs the `000` that followed `999` first), with an unparseable `queued_at`
  after the rest and an operator verification job back at the head (I21); an unreadable spec is set aside (`.invalid`), never guessed at; a job whose
  process is already live is never revived from its spec (the scope, not the spec, owns
  it from dispatch on), nor is one whose spawn failed (it is terminal: FAILED), nor one
  whose log already carries the `FINISHED:` footer — a spec that outlived its job is set
  aside (`.finished`), not requeued — nor one whose id a live job holds (ids wrap).
  A spec records the host boot it was queued in. A host power-off or reboot ends every
  client that queued or waits on a job, so a spec from an earlier boot is not dispatched
  (one exception follows): it ends `expired` (never run, never failed), its log gets the
  reason and the footer, and the spec is set aside (`.expired`). A restart within one boot keeps every queued job in
  its order, cooperative preemptable ones included; a spec with no recorded boot, or a host
  whose boot cannot be read, is kept. Expiry is queue bookkeeping only: it lifts or shortens
  no hold and settles no owed check, so the next dispatch still passes the startup and
  between-jobs full check with fabric. The exception: a background job (`run-bg`, or the
  `tt_device_job_run_bg` tool; nobody waits on it) from an earlier boot and queued less than
  24 h ago (`QUEUED_REBOOT_MAX_AGE_SEC`) is requeued in order, once, behind the startup full
  check like every job; its spec is rewritten with the current boot and no background flag, so
  a second host reboot expires it; one whose spec cannot be rewritten expires at once. The job that was running when the host went down has no
  queued spec and never comes back.
- **I7** — A re-adopted job keeps its original `timeout_sec` reservation, with time already
  served counted against it (`_readopted_deadline`); re-adoption never grants a fresh
  clock, and the deadline is enforced by `_monitor_readopted_scope`. A re-adopted job that
  deadline, a requested kill or a preemption stopped owes the mesh one reset, then the full check (spec 03
  I69), paid before the next job's door or by the idle relift. A re-adopted
  no-timeout-except-on-contention job (header `PREEMPTABLE: yes`) is held to I20 instead:
  past its deadline it is preempted only once contention has lasted its full grace minute.
  Contention from before the restart (a waiter queued before it) starts a fresh minute at
  re-adoption: the job still gets its full minute with no signal.
- **I8** — A job's exit status comes from the job itself: the shell preamble
  (`_exit_trap_preamble`) traps EXIT/TERM/INT and writes the status to
  `job_exit_file(job_id)`. A re-adopted job with no exit file MUST be reported FAILED,
  never "completed"; a signalled job records a real 128+N status. The file is always the
  current job's: before a job starts the broker creates a new empty file under a random name
  (`O_EXCL|O_NOFOLLOW`), gives it to the uid the job runs as and renames it over the path in one
  step (`prepare_job_exit_file`), replacing whatever an earlier job (ids recycle) or another user
  left there, so the job's trap can write it in the sticky shared dir and no other non-root user
  can claim the path first. A failed prepare is logged once and leaves no file. At startup, after
  re-adoption, the exit files of jobs not re-adopted and any half-made fresh file are removed
  (`sweep_job_exit_files`). A re-adopted job's file is read without following links and only
  against its known start time: missing, unreadable, empty, malformed, not one plain regular file
  (symlink, FIFO, hard link), owned by neither the broker's uid nor the job's submitter, last
  written before the start, or no start time all mean status UNKNOWN. The submitter's uid
  survives a restart only through the broker's own log header: the `SUBMITTER UID` line the
  broker writes right after `JOB ID`, ahead of any text a tenant chose, read only at that line and
  only from a regular log file the broker owns that no other user can write
  (`_job_log_submitter_uid`). A re-adopted job without it (no log, an older header) has no
  submitter, so a file only the submitter could have written reads as UNKNOWN. Unknown is never
  exit 0: the job is reported FAILED and the device is marked dirty, so a reset and the full
  check (fabric included) pass before the next job.
- **I9** — Job ids ("000".."999", recycled) are never reissued while anything still answers
  to them: an in-memory job, a live scope, a reserved action/hold row, or a log among the
  newest `JOB_ID_RECENT_WINDOW` (200) log files. The counter is reseeded from the newest
  log name on restart (`seed_job_counter`).
- **I10** — A running job that produces no output and moves no storage IO for its silence
  limit is reaped as HUNG, with periodic silence notices before the reap. The limit is
  `HUNG_SILENCE_SEC` (default 300 s), or the job's own `hung_silence_sec` set at submit (CLI
  `--hung-silence`, MCP tool and REST field), clamped to `HUNG_SILENCE_MIN_SEC`..
  `HUNG_SILENCE_MAX_SEC` (60..3600 s) on every submit path and kept in the queued spec.
  Storage IO is read_bytes + write_bytes in `/proc/<pid>/io` of every process in the job
  (the I5 sweep's membership), sampled every `HUNG_POLL_SEC`; a counter that grew since the
  last sample restarts the clock. CPU time never counts: a host process busy-polling a hung
  device burns CPU, so a silent, CPU-spinning job with no IO is reaped at its limit as
  before. Unreadable counters are no signal, never liveness. A sample that does not return
  within `min(HUNG_POLL_SEC, HUNG_IO_SAMPLE_SEC)` (10 s) counts as no signal too, so silence
  decides (a /proc read can block for good on a process stuck in D state); at most one sample
  is in flight per job, and a late one is dropped, never counted. IO without output is believed
  only up to `HUNG_IO_CAP_SEC` (1800 s) of output silence, or the job's own limit if longer;
  past it the job is reaped as HUNG whatever its IO. Each silence notice says whether
  storage IO is keeping the job alive, and the reap note and terminal note say which limit
  fired. A reap owes the reset and full check like any broker kill (03 I69). A job whose own output
  declares the device unrecoverable (`DOOMED_PATTERNS`) is reaped `DOOMED_GRACE_SEC`
  (default 45 s) after the declaration rather than waiting out its unwind. Setting either
  env knob to 0 disables that reaper. A no-timeout-except-on-contention job (I20) is not
  reaped for silence while no other job is queued; once one is, the silence reaper applies
  to it as to any job until contention starts (x passed and a job queued): from then on
  the preemption owns the stop, bounded by its grace minute and its kill, and the silence
  reaper neither relabels it HUNG nor signals it inside the minute it was promised.
  The silence reap runs I5's ladder with a
  SIGINT window of `HUNG_SIGINT_GRACE_SEC` (10 s) instead of `GRACEFUL_KILL_GRACE_SEC`: a job
  silent that long is blocked, most often in a device op, and does not unwind on SIGINT (on a
  Galaxy host both silence reaps observed ran the full 60 s and ended at SIGTERM), and a HUNG
  job owes the reset and the full check (fabric included, spec 03 I69) whatever signal ended
  it. SIGINT still goes first; SIGTERM (`SIGTERM_GRACE_SEC`) and SIGKILL follow unchanged.
  Every other stop (timeout, user kill, preemption, the doomed reap, a broker error) keeps the
  full window. Time to recover (hung class), from the reap to the process tree gone: at most
  75 s → 25 s (10 s SIGINT + 15 s SIGTERM); observed 61 s, ~11 s expected for a job that
  ignores SIGINT. The I69 reset and full check that follow are unchanged.
- **I11** — Environment resolution priority is `env_file` > `inherited_env` > workspace
  defaults, and each level REPLACES the one below wholesale — no merging
  (`get_activation_script`). Env vars are resolved and validated once, at queue time; the
  env file is not re-read at dispatch.
- **I12** — Invalid submitter input (missing env file, unparseable env content, non-dict
  content, an explicitly named `PYTHON_ENV_DIR` that does not exist) is returned as a structured refusal `{"error": ...}`, never a 500.
- **I13** — Finished jobs (COMPLETED / FAILED / TIMEOUT / KILLED) are removed from memory
  once older than `JOB_RETENTION_SEC` (300 s, `constants.py`); the log file remains the
  record. Sweeps run at runner events (job end, refusals, hold-loop passes), not on a
  standalone timer.
- **I14** — Every job end is classified for device evidence before the next dispatch: the
  log tail is scanned for runtime fault signatures (`_scan_output_for_device_fault`), and
  a wedge-risk end (KILLED / TIMEOUT / HUNG, or FAILED by signal under either the waitpid
  −N or shell 128+N convention — `_is_wedge_risk_exit`) marks the device dirty. This
  applies equally to re-adopted jobs. A job the broker's own recovery killed is exempt —
  a reset must not justify the next reset.
- **I15** — Job admission is blocking, not advisory: no job is dispatched onto a device the
  admission gate reports degraded, nor while the gate errors instead of reaching a verdict
  (see Queueing and dispatch). By default the job is HELD at the door and re-gated the moment
  the device is released (spec 03 I65), else on `TENANT_HOLD_POLL_SEC` (60 s), until fit, at most `TT_DEVICE_MCP_TENANT_HOLD_MAX_SEC` (I19;
  a kill releases the hold sooner);
  with `TT_DEVICE_MCP_TENANT_HOLD=0` it is refused at the door as FAILED with the reason in
  its log. Gate internals are spec 03. Before the gate, a job waits while a process
  outside the broker holds the device (`_wait_out_foreign_holder`): a holder with uid ≥
  `MIN_TENANT_UID` that is not the broker itself or its children (a holder whose parent
  chain reaches the broker's pid; one reparented away from it still counts). The wait re-scans every
  `_HOLDER_WAIT_POLL_SEC` and ends when the holder exits, so the gate then checks the
  device the holder left. A busy device is not a degraded one: the wait opens no
  `device_held` episode and the hold deadline does not count it. With
  `TT_DEVICE_MCP_TENANT_HOLD=0` the job is refused instead ("device busy"), naming the
  holder. Holders below `MIN_TENANT_UID` (root, service daemons) are ignored, and an
  incomplete scan does not block — a per-user broker cannot see other users' processes,
  and a dispatch, unlike a reset, harms no one it cannot see.
- **I16** — A process a finished job left holding `/dev/tenstorrent` (a *reaped job's
  leftover*) fences the device: no job is dispatched and no reset runs (spec 04 I21) until it
  closes its fds. A holder is a leftover when it sits in a `ttdev-job-<id>.scope` cgroup of a
  job that is not running, being torn down or re-adopted, or when the job's survivor sweep
  named it (same pid and starttime, so a reused pid is not mistaken for it). The check runs
  before the tenant filter of I15 and ignores uid and parentage: a process stuck in the kernel
  is never reaped, so it can still be the broker's child. The fence names each holder (job,
  pid, state, wchan, SIGKILL pending) and says that one stuck in the kernel with SIGKILL
  pending cannot be killed and only a power cycle clears it; the broker requests that host rung
  itself once such a holder has stood for 600 s (spec 04 I70), so the fence never holds open-ended. One
  `reaped_leftover_holds_device` event opens the episode and one `reaped_leftover_released`
  closes it; repeated scans emit nothing. The health gate skips its probes over a leftover and
  keeps the device dirty (`foreign_holder`), so the verify runs once it is gone. A scan error
  reads as no leftover. A hold it keeps past the 10-min bound gets the host rung (spec 04 I76),
  since no reset can run over it. Motivating incident: a reaped job's process stuck in state D with
  SIGKILL pending kept 192 device fds open for about an hour until a host reboot; in that time
  a reset ran over it and a new job was dispatched beside it.
- **I17** — A job's output outlives the broker that spawned it. Its stdout and stderr go to
  spool files in `job_spool_dir()` (outside the unit's RuntimeDirectory, which systemd removes
  on every restart), never to pipes: a pipe's read end dies with the broker, and a job that kept
  printing then failed (Python exits 120 when its last stdout flush hits the broken pipe). The
  broker tails the spool into the job log and its bounded capture, records in a sidecar how far
  it has copied, and frees what it has read (hole punch), so the spool stays near empty while a
  broker runs. A re-adopted job's monitor resumes the copy from that offset, so its log carries
  everything the job printed across the restart, once. A job's spool is removed when the job is
  finalized; at startup, spools of jobs not re-adopted are removed, after what each stream holds
  past the recorded offset (output written while no broker ran) is appended to the job's log: at
  most the last `SPOOL_SALVAGE_MAX_BYTES` (8 MiB) per stream, with a line naming any bytes dropped. A spool that cannot be
  created falls back to pipes (the old behaviour), never to a refused job. The streams end when
  the job's process exits, not when every descendant has closed them; the survivor sweep (I4)
  deals with descendants. The reader wakes on that exit, not on its next poll, so a short job
  ends as promptly as it did on pipes.
- **I18** — The runner starts no job while the autoupdate dispatch hold is held
  (`dispatch_hold()`: a file naming a live pid, younger than `DISPATCH_HOLD_MAX_SEC`). The check
  is the last step before the job flips RUNNING, so the updater's busy check cannot race a
  dispatch into the restart it is about to make (spec 08 I18). A hold whose pid is gone, that
  cannot be read, or that is older than the bound is ignored (and removed), so a dead or stuck
  updater never wedges the queue. A job held there stays QUEUED with its persisted spec (I6).
  The hold can stand for minutes and the device can change under it, so a job it kept waiting
  runs its whole admission (I15: the outside-holder wait, the external-step wait, the gate) again
  once it ends, as if just dequeued, and dispatches only from a pass that ends with no hold.
- **I19** — The I15 hold is bounded; no job is held open-ended. A job is held at most
  `TT_DEVICE_MCP_TENANT_HOLD_MAX_SEC` (default the hold deadline, 2× the escalation ceiling:
  1200 s at the 600 s default), counted from the device's hold episode start, or from the job's
  own hold if no older episode is open, so a queue of jobs cannot stretch one outage to a
  bound per job. Past it the job is refused FAILED at the door, never dispatched onto the
  degraded device, and its error and log name the bound, what was escalated and the degraded
  reason. The hold is not just dropped: a `tenant_hold_bound_exceeded` event is written and,
  if this episode has not yet had a forced run (ceiling window, off-bus one-shot or an earlier
  bound), the forced recovery ladder of spec 03 I23 is started, once per episode. A run
  already spent is not repeated on the job's clock, since that would climb the ladder (warm
  reboot, power cycle) on a short timer. The deadline watchdog keeps escalating per window. No
  value turns the bound off: garbage, non-finite or non-positive reads as the default. With
  `TT_DEVICE_MCP_FORCE_ESCALATE=0` a job failing below the device's 10-min hold bound says
  nothing was escalated and that the watchdog runs the ladder at that bound; past it the
  escalation still starts (spec 04 I76).
- **I20** — A job submitted with `no_timeout_except_on_contention` (CLI
  `--no-timeout-except-on-contention`, alias `--preemptable`; `Job.preemptable`) has no
  timeout except on contention. `timeout_sec` (x) is its time limit: while no other job is
  queued it is never stopped for time or for silence (I10), before or after x, and a job
  queued before x does not preempt it, unless it is of a higher class (I75). Contention means x has passed AND at least one job is
  queued; a queued job of a higher class (I75) is contention from its arrival, inside x too. A pending broker update is contention too: while the auto-updater holds dispatch (I18,
  spec 08 I18/I20; a hold naming a live pid and not overdue under `DISPATCH_HOLD_MAX_SEC`), it
  counts as one more waiter (`_dispatch_hold_waiter`, id `dispatch-hold:<pid>`), arriving when the
  broker first sees that pid's hold, never earlier (the file's epoch is only its last refresh).
  The updater rewrites the hold on every poll; the same pid stays the same waiter and keeps its
  arrival, while a later lap's hold (another pid) is a new waiter and starts a fresh minute. A dead
  or overdue hold is no waiter. A device hold whose I76 bound (spec 04) is blocked by a running
  broker job (`_hold_bound_tenant_blocker` `job_running`, for the episode still open) is contention
  too: a held device refuses tenants, so no job can queue behind the one running and a job past x
  would otherwise hold the bound off with no end (a re-adopted job over a startup hold, spec 03
  I75). It counts as one more waiter (`_hold_bound_waiter`, id `hold-bound:<episode start>`),
  arriving when the broker first sees the blocked bound; a later episode is a new waiter and starts
  a fresh minute, and a bound blocked by a tenant outside every broker job is no waiter (preempting
  the job would not free the device). Neither the update-hold waiter nor the hold-bound waiter is
  ever dispatched, a job, or counted in `/health` `queued` or queue status, and neither makes a
  silent job reapable before x (I10: only a queued job does). Everything else is as for a queued waiter: the minute, the label, the
  kill and what follows it. `/health` and job status name the cause while the label reads
  `PREEMPTING` (`preempt_cause`: `update` when the update hold, alone or with the hold-bound waiter, is the only waiter, `hold_bound` when that waiter is, else `queued`), and
  `/health` gives the seconds left before the running job's x (`preempt_limit_left_sec`, 0 past
  it). The updater writes its hold only after counting an idle box, so it never preempts a busy job;
  over an idle preemptable job (the box's idle command said idle) the hold is the handover and
  the broker's own preempt ends that job (spec 08 I18, I20). The broker sends the job no signal and takes no action until contention has lasted
  `PREEMPT_GRACE_SEC` (60 s) unbroken: that minute is for the job to see the waiter in the
  queue and end itself. The minute starts at the later of x and the earliest current waiter's
  arrival (for a higher-class waiter inside x, of the job's start or re-adoption and that arrival; `_preempt_kill_at`, `Job.contention_since_monotonic`). When every waiter leaves,
  contention ends and the minute is forgotten; a later waiter starts a fresh one. If none of the
  waiters seen at the last poll (`PREEMPT_POLL_SEC`) is still there, a gap may have fallen
  between polls and the minute restarts too: an unsure case gives the running job more time,
  never less. A job that ends itself inside the minute ends as any job does (`completed` or
  `failed` by its exit status), never signalled, except that one returning `EX_TEMPFAIL` (75) under
  contention, the job's own "I handed the device back" code, ends `handed_back` (a label, with one difference: its
  post-job gate, reset debt and fault scans are a `failed` job's, except that an unknown Tensix core read after a clean
  eth read owes it no reset, spec 03 I123; a job re-adopted after a broker restart
  keeps `failed`, as its yield is not tracked across the restart); it takes the ordinary post-job gate, except
  that one returning 0 under contention (`Job.preempt_yielded`) gets no post-job check (below);
  a class D fault it leaves is then found at the next job (spec 03 I69).
  When the minute
  runs out with a job still waiting, the broker kills the job's whole process tree
  (`_preempt_kill`: SIGTERM once, to its scope's cgroup when the scope is live, else to its
  process group, never to both; then SIGKILL to both at most `PREEMPT_KILL_GRACE_SEC` (20 s)
  later). The kill ends at once when the tree is gone. The 20 s are for a worker that closes its
  mesh some 8 s after the SIGTERM and then still runs the runtime's own exit: a SIGKILL there
  costs a mesh reset. The group gets the SIGTERM after the scope only when `systemctl kill`
  reports that it failed. A second SIGTERM would kill a job whose handler already returned 0 while its
  interpreter shuts down (its handlers are back at the default by then), so a clean exit 0 would
  read as a signal death and owe the reset and full check below. A kill once begun completes: the runner awaits
  it, whoever leaves the queue meanwhile, and the reset and full check below still run. Every
  instant is on the monotonic clock (`Job.queued_monotonic`; a job restored from the spool reads
  its `queued_at` once and keeps it as its monotonic arrival; one that does not parse counts as
  arriving at that read), so a wall-clock step or DST change never moves the minute or the kill.
  The field's earlier name `preemptable` is still accepted on submit and still set in job
  status. The job ends `preempted`. Status, wherever job state shows (queue status, job status,
  wait progress, `/health`, the CLI), reads `PREEMPTABLE <x>min` while it runs, `PREEMPTING <s>s`
  (seconds left in the minute, counting down) under contention, and `PREEMPTING 0s` once the kill
  has begun; the countdown clears as soon as the last waiter leaves.
  A preempted job did not end itself. What follows depends on how its tree died, as witnessed
  by the kernel's process events (`exit_witness.ExitWitness`, subscribed before the SIGTERM and
  the tree snapshot, so no exit or fork of the tree is missed). If SIGKILL was not needed and
  every process of the tree (process group and scope, plus anything they forked) was seen to
  exit through its own code (no wait status shows a signal death), the job ended cleanly on
  SIGTERM (`Job.preempt_clean`): nothing was cut mid-flight, so it owes no reset, and the normal
  fast post-job gate runs; a failed fast check holds the device and goes on to the full check
  and the bounded recovery as after any job. In every other case (SIGKILL sent; any process
  died from a signal, SIGTERM's default action included; an exit not witnessed, because the
  connector is unavailable (some kernels allow it only with CAP_NET_ADMIN), events were lost
  (a reader thread drains the socket as they arrive, so a busy host's event rate does not
  overflow it between polls), the tree could not be read, the broker runs in a PID namespace
  below the host's (the connector reports host pids, which never match the tree it reads from
  its own /proc, so the witness declines up front), or witnessing raised any error) it is a wedge risk and a
  broker-side timeout whatever its exit status: it owes the mesh
  one reset, then the full check, fabric included (spec 03 I69), paid by its post-job gate (or,
  re-adopted, before the next job's door) before the waiting job is dispatched. The job's own
  wait status cannot make this call: the bash wrapper turns any SIGTERM into `exit 143`, a
  job's own trap can replace that, and grandchildren are reaped by their parents.
  Where the core-state check runs, a cut that ended at SIGTERM (a process of it that died from the SIGTERM itself counts as ending on it) but was not witnessed clean, or was witnessed clean but left chips at the busy AI clock, takes the quick after-cut check in place
  of that reset when the mesh proves healthy (I76). Before the SIGTERM, a chip reset running in the job's own process tree is
  waited for, at most `PREEMPT_RESET_WAIT_SEC` (60 s) (I76).
  A job that returns 0 gets no check and no reset (`_preempted_exit0_needs_no_check`): either it
  ended itself with 0 under contention, or it ended cleanly on SIGTERM and the kernel's exit
  record of the job's own process shows status 0 (`ExitWitness.exit_status`, which ignores the
  wrapper's TERM-trap 143; `Job.preempt_exit_status`), and the job then reports exit code 0
  (`Job.exit_code`, the job log's `EXIT CODE`), not the wrapper's 143. Its post-job gate is
  skipped. Only a proven 0 counts: an own status
  the witness cannot state, or any non-zero one, takes the fast check as above. The skip never
  lifts a hold: a device held when the job ends (fsm not HEALTHY) or owing an I69 reset for
  another reason still runs its post-job gate, where only a passing full check releases it.
  A failed check keeps the device held and climbs the bounded ladder
  (spec 04 I76: the full ladder at the 10-min mark, then a power cycle), never a release; no
  hold lifts without a just-passed full check (spec 03). A re-adopted job (I6) is not the broker's
  child, so its exits are never witnessed, and it has no post-job gate: its preemption marks the device dirty whatever its exit status: the reset + full
  check, fabric included, passes before the waiting job is dispatched. Preemption adds no wait,
  gate or cooldown to any reset, hold or recovery path. Anyone using the option MUST watch the
  broker (queue status, or the job's own status): once a job queues after the limit (a job of a
  higher class: at any time), they shut down gracefully within one minute or are killed.
- **I21** — An operator verification job runs first and is the one job a fabric-only hold
  admits. A job is one when its submitter is root or a uid in `TT_DEVICE_MCP_OPERATOR_UIDS`
  (comma- or space-separated) and its command runs exactly one broker-shipped check under the
  broker root (`TTDEV_ROOT`, default `/opt/tt-device-broker`): `fabric-check.sh` (kind
  `fabric`) or `eth-heartbeat-probe.py` (kind `eth`), directly or through an interpreter
  installed under that root, with no shell metacharacters. The kind is derived from command and
  submitter on submit and on restore, never read from a spec. Such a job is queued at the head,
  FIFO among its own kind; tenant jobs stay behind it, by class and FIFO inside a class (I75). It is dispatched through a hold only
  when the hold is fabric-only: no broker device op running, the FSM RECOVERING or DOWN with
  `why=fabric_unverified`, nothing dirty, no runtime-reported fault and no chip off the bus now;
  the hold stays latched (`verification_passes_hold`). Every other hold holds it like any job. A
  tenant job held on a fabric-only hold while a verification job waits hands the runner back
  (`HOLD_YIELDED_TO_VERIFICATION`) and goes back first of its class among the tenant jobs (a yield-at-once job: first among them), its hold clock
  carried over (it is per episode, I19). After the job, before the post-job gate, a `fabric` job
  that COMPLETED with exit 0, ran the check with no arguments, while the hold was still
  fabric-only, and with the broker's own `TTDEV_*` environment (the broker's environment plus the
  job's `env_vars`; only the `env_vars` under privsep with a non-root submitter) is the fabric
  half of the full check. The broker then reads enum+ARC itself under its device-op lock (no
  second fabric pass) and lifts the hold as verified (`verification_lifted_hold`,
  `last_fabric_ok` true) only when that read is healthy, no reset ran since the job started (the
  reset clock is taken at dispatch), and the hold is still fabric-only after the read. With no
  reset since it started, the pass is folded in as the monitor's own healthy pass would be: it
  settles the post-reset fabric debt a broker start or a reset left (spec 04 I32) and ends a known
  fabric fault (spec 03 I46). The
  lift is reported only when the release went through. Anything else keeps the hold for the
  bounded recovery (`verification_not_lifted`): a differing environment, an unhealthy read, a reset
  since the start, a fault landing during the read, or a refused release. A
  failed check never releases the device. An `eth` job never lifts it.
- **I66** — A `tt_device_job_run` whose client goes away kills its job. A client cancel
  (`notifications/cancelled`) and a dropped HTTP stream both cancel the tool's handler; the
  handler then stops the job through the same path as `tt_device_job_kill` (a running job gets
  the SIGINT, SIGTERM, SIGKILL ladder on its scope or process group; a queued one is cancelled and
  its spec dropped). The kill runs on its own task, because an await inside the cancelled handler
  is cancelled again before it can act. This holds from the moment the job is registered in the
  job table, also for a cancel during the awaits `_queue_job` still makes after that (its log
  pruning thread). It is logged and journaled (`job_run_client_gone`). A
  caller that wants the job to outlive it sets `keep_running_on_disconnect`; the job then runs to
  its own end or timeout as before. `tt_device_job_run_bg` is unchanged: it returns at once and its
  jobs never belonged to a connection. A job killed this way is a requested kill of a running job,
  so the post-job gate resets the device and runs the full check before release (spec 03 I69);
  one still before the runner's spawn check is cancelled and owes neither, and a kill refused because its spawn is under way is repeated until the job has a process or has ended (I77).
  Time to recover (a job whose client gave up): the device is freed after the kill ladder (at most
  `GRACEFUL_KILL_GRACE_SEC` + `SIGTERM_GRACE_SEC`, 75 s) and the I69 reset and check, instead of
  only at the job's own exit or its timeout (at most `MAX_TIMEOUT_SEC`, 1500 s).
- **I67** — A job process that is still alive `SURVIVOR_KILL_WAIT_SEC` (2 s) after the survivor
  sweep's SIGKILL is not named a survivor that holds the device until the `/dev/tenstorrent`
  holder scan has been polled for up to `HOLDER_RELEASE_WAIT_SEC` (30 s) after that SIGKILL.
  The sweep runs after every job, so this covers the timeout, kill and hung paths, with or
  without a privsep scope. A process that closes its device fds within the window, by exiting
  or not, is no I16 leftover: the post-job gate runs at once, with its forced fabric pass, and
  no hold is opened for it. One still listed as a holder when the window ends takes the I16
  path unchanged (fence, dirty, the leftover names it). The wait is bounded and polls, so a
  job with nothing left costs nothing, and a slow exit adds at most 28 s to the job's teardown,
  in which the queue waits as it already waits for the sweep. The poll is one shared helper,
  `device_holders.wait_device_released`, for every path that SIGKILLs device holders and must
  know they let go before it acts on the device; the dead-chip isolation is the other such path
  (spec 03 I19). Time to recover (class J, a job that timed out or was killed and exits slowly): a
  holder that lets go within the window no longer turns a ~1 min post-job check into a hold that
  waited for the next job or the 600 s ceiling (spec 03 I23).

- **I68** — A job whose tt-metal output dirs its user cannot write is refused at the door,
  before the cooldown, the gate or any hold, and never spawned. tt-metal writes under
  `<logs dir>/generated/` (`watcher/`, `dprint/`, `inspector/`, `fabric/`, `profiler/`,
  `noc_data/`); the logs dir is `TT_METAL_LOGS_PATH` from the job's `env_vars`, else from the
  broker's environment when the job inherits it (not under privsep with a non-root submitter),
  else the job's workspace, where it starts; a relative value is taken from the workspace. Each
  dir is checked for the uid the job runs as (its submitter under privsep, else the broker) and
  that uid's groups: an existing one must be a directory it can write and search, a missing one
  must have a nearest existing ancestor it can write. Checked as the broker's own uid the kernel
  answers (`access`); for another uid the mode bits do, and a dir with a POSIX ACL passes. The
  job ends FAILED with `error` naming each path, owner and mode, and a `[REFUSED at ...]` note in
  its log; its queued spec is forgotten. The check only reads (`stat`, `listxattr`, `access`):
  it creates, chowns and removes nothing and touches no device. It runs off the event loop,
  bounded by `JOB_OUTPUT_PREFLIGHT_TIMEOUT_SEC` (2 s); a check that errors or times out lets the
  job through. It changes no gate, reset, hold or recovery path, so no fault class's
  time-to-recover; the next job is admitted through the normal gate. A command that changes
  directory or sets `TT_METAL_LOGS_PATH` inline is checked where it starts. A missing workspace
  with no `TT_METAL_LOGS_PATH` is not checked: the job fails on its own start error instead. Motivating incident:
  a root-run tt-metal session left a workspace's `generated/` root-owned; the owner's next job
  failed every run on `Permission denied [.../generated/watcher/]` and sat until its 600 s timeout.
- **I69** — A job cancelled while queued (`tt_device_job_kill`, `tt-device-mcp kill`, REST
  kill) shows one status everywhere: `killed`, its `JobStatus`, as the job-status API and the
  outcome metric already report it. The kill reply (`cancelled`) and the `job_killed` event
  (`action=cancelled`) keep saying how it was killed. Since no runner ever picks the job up, the
  kill itself ends its log: a `[CANCELLED before it started] cancelled by <requester>` line, then
  the usual `FINISHED:`/`STATUS: killed` footer. The recent list reads that footer as `killed`,
  wait `-`, with the marker line as its cause, never the `abandoned` it infers for a footerless
  log that never started (kept for logs written before this rule). The marker counts only in a
  log that never reached `[Started at ...]`, so a running job cannot fake it. The kill of a
  running job, and every gate, reset, hold and recovery path, are unchanged, so no fault class's
  time-to-recover changes. A job still before the runner's spawn check takes the same cancel path (I77).
- **I70** — A job the broker's own recovery killed (a dead-chip holder-kill, a reset that took the
  device from it) shows `KILLED` with its kill cause before or with its terminal status, never
  `FAILED` from its signal exit and never with its own stderr as the cause. `_mark_job_device_fault_failed`
  records why recovery killed it (`reset_killed_causes`). When the job's exit makes it terminal, the
  runner, under the one `get_lock()` that sets its status and with no await in between, appends
  `[KILLED by device recovery] <cause>` to its log, sets that cause as its error and the status
  `KILLED`, before the scope stop, the sweep and the footer. Its error keeps the job's own output
  tail, with the kill line last. A re-adopted job's monitor does the same instead of the `FAILED`
  "the broker restarted" verdict its missing exit status would give; a re-adopted job a forced reset
  claimed keeps its `[KILLED by device reset]` line. The recent list reads either line as
  `broker-kill` with the line's cause, and labels a footerless log of a job already terminal in memory
  with that job's status and cause, never `interrupted`. A recovery kill wins over the exit status at
  the flip, so the outcome stats count it `KILLED`. The scope stop still sees the exit's status for
  its interrupted flag, the preemption path (already one step) is unchanged, and no gate, reset, hold
  or recovery step changes, so no fault class's time-to-recover changes.
  The clean gate drops the job's reset-killed marker and cause on every branch, the device-fault
  branch included: ids recycle (001-999), and a leftover marker would end a later job with the same
  id `KILLED` by recovery and excuse it from the reset it owes (spec 03 I69).
  A recovery-killed job that exited 0 is no clean job: it already reads `KILLED` when the clean gate
  runs, so the I46 fabric note reads it as failed (a fabric error in its tail still counts) and
  it is no proof the last release was right, so the 04 I82 hold carry stays open. Reason: recovery
  took the device during this job, and an exit 0 that raced the kill does not show the mesh was fit.
  This only keeps a check or an episode open; it skips none. The job owes no second reset (no I69
  debt, no dirty flag), because recovery's own reset and full check, fabric included, run before
  the device is released. I20's skipped post-job check for a job that returns 0 under contention is
  for preemption only; a recovery kill is not a preemption.
- **I71** — A job's status, logs and wait answer from its log on disk once the job has left
  the in-memory table, whether a broker restart or host reboot emptied it or the
  `JOB_RETENTION_SEC` cleanup purged it. Never "Job not found" while its log exists. The log is
  the durable job record: it is written under the log dir while the job runs, and the footer is
  flushed and fsynced when written. The footer holds the end time, status, exit code, wait time and
  runtime, plus `SIGNAL` when the exit code names one: a negative code is the signal, and 129-192
  is given as derived from 128+N. A lookup takes the newest log of that exact id (ids recycle), and
  an id with glob or path characters matches none. A running job or broker action answers only
  for its own log: an older footerless log with the same id never reads `running` or `queued`. A
  log with no footer whose job had started
  reads `interrupted` with the health journal's cause, or failing that `lost: the broker restarted
  while the job ran; its final status was never recorded`. A job never started reads `abandoned`
  (unchanged). A log read decodes undecodable bytes (binary output, a write cut mid-character) as
  replacement characters and never raises. A half-written footer is no final status. Wait on such
  a job returns its final record and output tail at once. Retention: when a job is submitted, the
  oldest job logs past 2000 logs or
  512 MB in total, whichever bound is reached first, are deleted.
  A log of a job still tracked, or one modified in the last hour, is never deleted and counts
  toward neither bound. Only job-log names are matched; `server.log` and the queued-spec dir are
  never touched. A failed prune is logged and never fails the submit. Reason: every self-update
  restarts the broker, and a client that asked for a job's result after it got "Job not found"
  while the log was intact on disk. This adds no device access and changes no gate, hold, reset
  or recovery step.

- **I72 — With the automatic fabric pass off by setting, an explicit fabric request runs only on an
  idle box.** Under `TT_DEVICE_MCP_AUTO_FABRIC=0` (spec 03 I119) an operator verification job asking
  for `fabric` runs only when nothing else wants the device. The runner already waits out a running
  job, a re-adopted scope and a foreign device holder before it dispatches; on top of that, a fabric
  request with other jobs queued fails before it starts with `fabric pass not run — job not
  dispatched: other jobs are queued`, the log says `Resubmit when the box is idle.`, a
  `fabric_request_refused` health event is recorded, and nothing else changes (no reset, no hold, no
  release). With the setting unset the request runs as before. Reason: an explicit pass is the one
  fabric open such a site still wants, and it must not land beside a job or stream.

- **I73 — A yield-at-once job gives the device back within seconds when a job that does not yield
  queues.** A job submitted with `yield_at_once` (CLI `--yield-at-once`; `Job.yield_at_once`;
  header `YIELD AT ONCE: yes`) is a preemptable job (I20) for work that may run on a device only
  while nothing else wants it. Its `timeout_sec` is not a limit: contention starts when a job that
  is not itself yield-at-once is queued, a pending broker update or an open hold's blocked
  10-min bound (I20) included, and the grace is 0 s instead of `PREEMPT_GRACE_SEC`. The runner
  sees it within one `PREEMPT_POLL_SEC` and runs the I20 kill: SIGTERM once, then SIGKILL after
  `PREEMPT_KILL_GRACE_SEC` at the latest, so the device is free at most about 20 s after the waiter
  arrives. Another yield-at-once job in the queue is no waiter for it: such jobs run in turn and
  never end each other. A queued yield-at-once job is also no waiter for a plain preemptable
  job, a serving worker above all, unless the operator's idle command says its holder is idle:
  `TTDEV_GUEST_IDLE_CMD` (run as root through `bash`, 15 s limit, asked at most every 5 s and
  only while such a guest is queued behind such a job; exit 0 = idle; unset, non-zero, a timeout
  or a verdict older than 10 s = busy). While idle, the guest is contention for that job even
  inside its limit (an ordinary waiter is still only past it, unless of a higher class, I75) and the job keeps its
  `PREEMPT_GRACE_SEC` to end itself, counted from the idle verdict that let the guest count
  (never from the guest's older arrival; busy again ends it, the next idle verdict starts a
  fresh one). A guest therefore never evicts a worker that is serving. When every waiter leaves before the kill begins, nothing happens. Only
  a yield-at-once job is shortened: an ordinary job or a plain preemptable one keeps its limit
  and its minute, so a long-lived serving job is never stopped sooner than before, except for a queued job of a higher class (I75), and no job
  that is not preemptable is ever stopped for a waiter. What follows a kill is I20's, unchanged:
  a job that ends itself with 0, or whose clean end on SIGTERM the exit witness proves to be 0,
  gets no post-job check or reset; any other end keeps its check path (I69, spec 03). Status
  reads `PREEMPTABLE <x>min`, then `PREEMPTING 0s` once the kill has begun. A job re-adopted
  after a broker restart is shortened the same way. An ordinary job queues ahead of the
  queued yield-at-once jobs (never ahead of a verification job), so the job that ended one is
  not made to wait behind the others. Reason: other projects may use a serving
  box between its own jobs, but the box must go back to its own work at once, not after the
  limit and a minute.

- **I75 — A job carries a priority class; a queued higher class runs first, and may end a
  running lower-class preemptable job early.** A job is submitted with a class: `low`, `normal`,
  `high` or `serving` (CLI `--class`, `job_class` in the REST and MCP submit; `Job.job_class`;
  default `normal`; any other value is refused at submit with an error naming the four). The
  class is the order an operator sets for one box: serving above a high-priority run above an
  ordinary one above a low one, and a yield-at-once job (I73) below all of them. (1) Queue
  order: verification jobs stay at the head (I21); then queued jobs run by class, highest
  first, and first in, first out inside a class; a job handed back to the runner (I21) is the first of its class, and a
  yield-at-once one first among the tenant jobs, as before. A queued yield-at-once job ranks below `low`, whatever its
  class. With no `--class` every job is `normal` and the order is the one it always was. The
  class is written to the log header (`CLASS: <class>`, only when not `normal`) and to the
  queued-spec spool (`job_class`), read back after a broker restart (re-adoption and restore, I6) and
  shown in the job status when not `normal`; a missing or unknown value reads as `normal`.
  (2) Early end: a queued job of a higher class than a running preemptable job (I20) counts as
  contention for it from its arrival, even inside the job's `timeout_sec`, with the same
  `PREEMPT_GRACE_SEC` to end itself, counted from the later of that arrival and the job's start (or its
  re-adoption), then I20's SIGTERM and SIGKILL. A job of the same or a
  lower class is a waiter only past the limit, as before. A job that is not preemptable is
  never ended for a waiter, whatever the class. What follows a kill or a self-yield is I20's, except that a job that ends itself with 0 while a
  higher-class job waits keeps its post-job check (it may not have yielded). Under class contention
  the preemption owns the stop, as past x: its grace minute sends no signal and the silence reaper
  (I10) waits. (3) Reported place: the `position` of a submit reply, of the queue status and of a waiting
  `tt_device_job_wait` is the job's place in the queue's own dispatch order (`JobQueue.queued_in_order`), a job the runner
  holds back first, so a serving job queued behind three ordinary ones reports 1, not 4. The class is declared by the
  submitter, like `--preemptable`; the broker does not authorize it. Reason: a box runs a
  serving worker, a high-priority run and benches side by side, and the operator needs the
  more important job to go first without an ad hoc order from outside the broker.

- **I74 — A pending update gets its lap at a natural job end, and the next dispatch waits for it,
  for a bounded time.** A worker that resubmits within seconds of each job end leaves no idle moment
  for the once-a-minute update lap (spec 08 I24), so such a box would never update. When a job ends
  on its own (status `COMPLETED` or `FAILED`; never one the broker stopped: a cancel, a preempt, a
  timeout, a hang, a recovery kill) and an update is ready (`<broker root>/update-ready`, written by the updater's
  busy deferral (spec 08 I33), names a sha that differs from `<broker root>/installed.sha`: the sha has passed
  the quiet period and the rate limit and waits only for an idle moment), the broker, once the job's post-job health
  gate has finished (so the full check has already run and the lap meets no device
  op in flight), starts the update lap at once (`systemctl start tt-device-reconcile.service`, the
  command the reconcile timer runs) and holds the next dispatch while it runs. `TTDEV_UPDATE_JOB_END_HOLD_SEC`
  bounds the hold (default 90 s; `0` turns the whole feature off; garbage, non-finite or negative reads as the default; at
  most `DISPATCH_HOLD_MAX_SEC`). It ends when the lap returns (the update installed, the lap deferred or
  failed, or had nothing to do) or at the bound, whichever comes first, and dispatch resumes in the
  normal order, a user job first. A hold keeps its jobs `QUEUED` with their specs on disk (I6), so a
  broker restart by the update loses none; it runs them after the startup gate (spec 03 I4). While it
  stands the broker writes `<dispatch-hold dir>/update-job-end-hold` (`<broker pid> <epoch>`, whole by rename), the one
  mark by which the updater tells a job queued under this hold from an ordinary queued job
  (spec 08 I33); the file is removed first when the hold ends and at startup, and a mark whose pid is
  dead or that is older than `DISPATCH_HOLD_MAX_SEC` is no mark. On a box set to install only inside the
  owner's update window (spec 08 I24, `TTDEV_UPDATE_WINDOW_ONLY`) a lap outside it removes
  `update-ready`, so no sha is pending and the broker starts and keeps no hold.
  The lap is the broker's own child while it runs, and the updater does not count it as a running job
  (spec 08 I33). The hold is no waiter (I20): no job
  runs during it, so there is nothing to preempt. It never ends a running job, opens an update window, or lifts a
  device hold, and every later release still passes the full health check (spec 03 I12). The broker
  logs the start and the end with its reason (`installed`, `lap_deferred`, `lap_failed`, `bound`, `cancelled`)
  and records `update_job_end_hold_start` and `update_job_end_hold_end` health events. Reason: the
  one moment such a box is quiet is the few seconds after a job end, and the lap must be in it. A sha still
  in its quiet period or rate limit is not ready (a lap would only defer it again), so a job end holds nothing for it.

- **I76 — A preempt cut that left healthy chips takes a quick after-cut check, not a reset; a cut waits up to
  `PREEMPT_RESET_WAIT_SEC` (60 s) for a chip reset running in the job's own tree.**
  (a) Only where the core-state check runs (spec 03 I123: no `TT_DEVICE_MCP_ETH_HEARTBEAT_CMD`, and the post-job gate holds the
  finished job's core-state facts), a preempted job whose kill ended at SIGTERM (no SIGKILL, `Job.stopped_clean`; every process of its tree exited, and
  none died from a signal other than the SIGTERM itself: `Job.cut_sigterm`, true for a witnessed clean end, for a death from the
  SIGTERM and for a witness that saw nothing; a SIGKILL or any other signal the exit witness saw, such as a crash or an OOM kill, is not this; and no process
  of it, killed process, outside holder or off-bus chip left after the spec 03 I89 settle), and whose chip reset, if it was running one, had ended
  before the cut (b), gets the quick check in place of the reset (on a mesh of 16 or more chips: the size the spec 03 I89 settle covers). The device must carry no debt, hold or episode but the one this job's own
  end opened. The check passes only when every reading is a positive one: all expected chips present with ARC healthy, the chip
  heartbeats advancing, the eth heartbeats advancing (the passive read, not the fabric pass) and no Tensix core still running. A
  pass closes the job's own episode (the one lift that needs no fabric pass: spec 03 I78 guards a hold whose cause the check did
  not read, so the exception covers only the episode whose record is dirty, `job_killed` and names this job, checked again just before the release: any other hold or episode opened meanwhile stays held), takes no reset, runs no fabric pass, logs `CLEAN-GATE job N cut: after-cut check passed (32 chips, heartbeats, eth
  heartbeats, cores idle): no reset` and records `cut_quick_check_passed`. A reading that is not positive (a chip missing, ARC bad,
  a frozen or unsupported chip heartbeat, an eth read with no verdict, a core still running) is `cut_quick_check_failed` with the
  reading named, and the cut takes today's path: one reset, then the full check with the fabric pass, before release; a chip
  missing, ARC bad or a frozen chip heartbeat leaves the pass unhealthy, so the failed-check ladder takes the device (its own
  rung, not the present-mesh reset), and a frozen eth core keeps its hold with no reset (spec 03 I28). The job's exit status (143 whenever the witness cannot prove the job's own 0), the signal a process of it died from while
  the SIGTERM reached it, and the busy AI clock a cut leaves on its chips (spec 03 B-post-job clock check) are no exclusion: the clock's debt is the cut's own, and the
  reading "no Tensix core still running" decides whether the cores are idle. A settle that finds an outside holder keeps today's path: nothing
  names it, an unnamed process that holds a device node may be a tenant, and the broker never acts over one (spec 03 I13); the
  `post_kill_settle` line names each such holder (pid, user, command) so a holder that is none can be ruled on. The one holder
  ruled on is the data centre's telemetry reader: an infrastructure holder (spec 03 I13's uid floor, no job scope) whose executable
  basename is exactly one of `INFRA_HOLDER_EXES` (`tt_telemetry_server`). It reads the chips and runs no cores, so for a cut job
  that may take this check it neither keeps the reset nor holds the spec 03 I89 settle wait. The reset path, the full-check-first
  deferral and every other job still count it as a holder. A preempted cut
  whose debt does not take the check logs `CLEAN-GATE job N cut: no after-cut check (<why>)` naming the first condition not met.
  A kill that needed SIGKILL, a job whose chip reset was still running when the cut was sent (b), a device that already
  owed a reset or was held, a settle that found a survivor, and a host where the core-state check is off, all keep today's path
  unchanged (spec 03 I69); where the core-state check runs, a job whose chip reset was still running when the cut was sent, and a preempted job whose end met a
  debt or hold that was already open before it (`debt_before` in the debt's job record), never take the
  full-check-first deferral either: the reset comes first. (b) At the preempt instant the broker looks at the job's own scope or process tree, and only there: it
  reads no job-side marker, socket or API. If a chip reset runs in it (tt-smi given `-r`, `-r0,1`, `--reset`, `--reset=0,1` or `-glx_reset`, behind any launcher such as
  `sudo -E env A=1`, or `tt_smi_rescan.sh`; a shell that only names tt-smi in its command string is none), it holds the SIGTERM and the scope stop until that process has exited, for `PREEMPT_RESET_WAIT_SEC` at most
  (60 s), and logs when the wait starts and when it ends. A reset that
  ends inside the bound is followed by the cut, and the quick check (a) decides; one still running at the bound is cut and
  the job counts as one that was resetting chips (a): reset as before. Reason: every cut
  of a healthy mesh cost a reset of about 2.5 min whether or not anything was wrong, and a cut inside a job's own reset is the
  one that does leave the mesh wedged.

- **I77 — A kill requested between dequeue and spawn is never lost; a job the kill never reached is not marked killed.**
  (a) A dequeued job is RUNNING, but its process (and scope) exist only once the runner has spawned it. A kill that finds
  the job before the runner's spawn check, `Job.spawn_pending`, finds nothing live to stop: it takes the cancel path of a queued job (status KILLED,
  no start time, `[CANCELLED before it started]` footer in the log, action `cancelled`), and sets no `request_killed_job_ids` entry.
  The runner reads the job's status under the same lock as `_kill_job`, as the last step before `systemd-run` / the shell spawn:
  seeing the kill, it spawns nothing, opens no device, closes its spool, drops the job's spool and exit file, and ends the job
  with no survivor sweep, no gate debt (spec 03 I69), no post-job check and no restart of the cooldown clock. The hold-carry
  "job started" edge (spec 04 I82) and the busy device state are set at that same lock, only when the job is to spawn.
  A setup step that fails after the cancel leaves the job cancelled, not FAILED.
  (b) A kill that finds the job past that lock with no pid yet, no live scope and no re-adoption (the PCIe start snapshot, the
  start marker and the spawn itself) can send no signal. It is refused (`no signal was sent`), is not recorded in
  `request_killed_job_ids`, and leaves the status alone: the job ends by its own exit, so an exit 0 is COMPLETED and takes the
  clean exit-0 path with no owed reset. A caller that gets the refusal asks again (the kill of a gone `tt_device_job_run` client repeats itself every 0.5 s for up to 2 min); a kill with a live scope is signalled as before.
  (c) A job that really got SIGTERM or SIGKILL keeps every rule it had: the kill-reset debt (spec 03 I69), the quick after-cut check for a SIGTERM cut (I76), the reset
  after SIGKILL, the check or reset after a non-zero exit, and the hold with its bounded recovery when the post-job check fails.
  No new place runs the fabric traffic pass. Reason: a kill lost in that window left the spawn running, the job exited 0 but
  was recorded killed, and the gate then owed a reset and a full check for a job no signal had reached.

## Interfaces

Other subsystems and tenants may rely on:

- **Job states** (`JobStatus`): `queued`, `running`, `completed`, `failed`, `timeout`,
  `hung`, `killed`, `preempted`, `handed_back`. Terminal: all but `queued`/`running`. `completed` means
  exit code 0; a non-zero exit is `failed`; `preempted` is a no-timeout-except-on-contention job
  stopped on contention (I20); `handed_back` is one that ended itself with exit 75 inside the
  contention minute (I20).
- **`Job` fields and properties**: `id`, `owner`, `workspace`, `command`, `queued_at`,
  `started_at`, `finished_at`, `exit_code`, `timeout_sec`, `log_file`, `env_vars`,
  `preemptable`; computed `runtime_sec`, `wait_sec`.
- **MCP/REST surface** (schemas and routes are spec 02; names only):
  `tt_device_job_run` (queue + block, streams progress), `tt_device_job_run_bg`,
  `tt_device_job_status`, `tt_device_job_wait`, `tt_device_job_logs`,
  `tt_device_job_kill`, `tt_device_queue_status`, `tt_device_recent_jobs`. The REST
  routes the CLI uses call the same shared helpers (`_queue_job`, `_kill_job`,
  `_get_queue_status`, `_recent_jobs`).
- **Functions other specs consume**: `job_scope_unit` / `list_active_job_scopes`
  (recovery quiesce, deploy checks), `job_exit_file` / `read_job_exit_code`,
  `_terminate_job` (scope-aware kill, used by recovery), `write_job_log_footer`,
  `cleanup_finished_jobs`, module state `jobs`, `current_job_id`, `current_process`,
  `readopted_scopes`.
- **Job log format**: header block (`JOB ID`/`SUBMITTER UID` (socket submits only, I8)/
  `OWNER`/`WORKSPACE`/`COMMAND`/`ENV FILE`/
  `TIMEOUT`/`QUEUED` + `ENVIRONMENT VARIABLES`), a `[Started at <iso>]` marker, and a
  footer (`FINISHED`/`STATUS`/`EXIT CODE`/`WAIT TIME`/`RUNTIME`/`DEVICE IDLE`, and `SIGNAL`
  when the exit code names one, I71). `_recent_jobs` and `_job_from_log` parse it; the footer may sit up to `FOOTER_TAIL_LINES` (512) from the
  end because the post-job gate appends after it. Log names are
  `<YYYY-MM-DD_HHMMSS>_<id>.log`, so name order is time order.
- Owner format and kill authorization are spec 05. One jobs-side fact: submissions carry no
  owner; `_queue_job` derives it from the peer uid and the request surface.

## Behavior

```mermaid
flowchart LR
  Q["QUEUED: id assigned,<br>log file created,<br>spec persisted"] --> D["job_runner dequeues<br>(skips cancelled; waits out any<br>re-adopted job; optional<br>mesh-rest cooldown)"]
  D --> G{"admission gate:<br>device fit for a tenant?<br>(a dirty device gets<br>reset+verify, max 2 passes)"}
  G -->|"degraded, hold (default)"| H["HELD, gate re-run every 60s;<br>no clock bound — a kill<br>or recovery releases it"] --> G
  G -->|"degraded, hold opted out<br>(or hold released by kill)"| RF["refused at the door<br>→ FAILED, reason in log"]
  G -->|"privsep identity<br>unusable"| RF
  G -->|fit| R["RUNNING in own session (setsid);<br>privsep: systemd scope as submitter;<br>output streamed to log;<br>queued spec dropped after spawn"]
  R --> E{end}
  E -->|exit code| C["COMPLETED (0) / FAILED (≠0)"]
  E -->|"timeout_sec, or 300s silence"| K["TIMEOUT / HUNG:<br>scope-aware SIGINT→SIGTERM→SIGKILL"]
  E -->|"user kill"| KD["KILLED"]
  E -->|"runtime says device<br>unrecoverable"| DM["doomed reap: 45s grace,<br>then reaped as HUNG —<br>not a 24-min unwind"]
  E -->|"broker shutdown"| A["left alive in its scope;<br>next broker re-adopts it and<br>enforces the REMAINING timeout"]
  C --> P
  K --> P
  KD --> P
  DM --> P
  P["finally: stop privsep scope, killpg leftovers,<br>exit file cleared,<br>footer written; classify device evidence:<br>fault-signature scan / recovery-kill exemption /<br>wedge-risk exit → device marked dirty"] --> PJ["post-job gate:<br>snapshot always,<br>fabric pass on failure,<br>not on a clean software exit (03 I36)"]
  PJ --> D
```

### Submission

- All submit paths — `tt_device_job_run`, `tt_device_job_run_bg`, and the REST route the
  CLI and tt-run use — MUST funnel through `_queue_job`. Ceiling clamp
  (`max(1, min(timeout_sec, MAX_TIMEOUT_SEC))`), owner derivation, burst cap,
  and env validation all live there and nowhere else.
- Env resolution failures (I12) return `{"error": str}`; the job is not created.
- An optional per-owner burst cap (`TT_DEVICE_MCP_JOB_BURST_MAX`, default 0 = off) refuses
  a submission when the owner already has that many admitted inside
  `TT_DEVICE_MCP_JOB_BURST_WINDOW_SEC`, returning `retry_after_sec`. The attempt counts
  even if the submission later fails validation.
- On success `_queue_job` assigns the id (excluding ids held by live scopes), writes the
  log header (including the full resolved `ENVIRONMENT VARIABLES` block and the clamped
  `TIMEOUT`), creates the `Job`, persists its queued spec, enqueues it, and returns
  `job_id`, `status` (`starting` iff nothing is running and the device is not blocked,
  else `queued`), `position`, `log_file`, `owner`, `env_vars`, and `warning` when the resolved `TT_METAL_HOME` does not
  exist (also in the job log's header and shown by the CLI and `tt_device_job_run`; never a refusal, since a job's command may set its own tree). `tt_device_job_run` then
  blocks on completion, streaming log progress.

### Environment resolution

- Priority (I11): an `env` file (YAML dict or shell-style `KEY=VAL` lines, path relative to the workspace or absolute,
  values stringified; `KEY=VAL` files may hold `#` comments, blank lines and an `export `
  prefix) replaces everything; else `inherited_env` as passed by the client;
  else workspace defaults (`TT_METAL_HOME`, `TT_METAL_CACHE`, `PYTHONPATH`,
  `PYTHON_ENV_DIR`, `TT_METAL_ENV=dev`, `VLLM_TARGET_DEVICE=tt` derived from
  `<workspace>/tt-metal`).
- The CLI (`cli.py`) sends `inherited_env` only when no `-e` env file is given, and it
  captures only the `CAPTURED_ENV_VARS` allowlist (TT_METAL_*, PYTHONPATH,
  PYTHON_ENV_DIR, VIRTUAL_ENV, MESH_DEVICE, HF_HUB_CACHE, TT_CACHE_PATH, VLLM_*), not the
  whole caller environment.
- The venv to activate is chosen in order: `PYTHON_ENV_DIR` (from env file or inherited);
  `VIRTUAL_ENV` from inherited env only (never honored from an env file);
  `{TT_METAL_HOME}/python_env`; `{workspace}/tt-metal/python_env`. At queue time
  (`validate=True`) a missing venv is a refusal only when `PYTHON_ENV_DIR` was named
  explicitly (env file or inherited); a missing default venv just skips the `source` line,
  so a host without one still runs the job.
- The generated activation script exports every resolved var except `VIRTUAL_ENV`,
  sources `<python_env>/bin/activate` (when it exists), and `cd`s to the workspace. At dispatch the script
  is rebuilt from the env vars resolved at queue time; the env file is not re-read.

### Queueing and dispatch

- The queue is first in, first out inside a priority class (I75; `asyncio.Queue` of job ids). Each queued job's spec is persisted as
  `<log_dir>/queued/<id>.json` (I6) and forgotten only after its process is live — a
  broker dying between dispatch and spawn must not lose the job; one dying after spawn
  must not run it twice. A spawn that fails with an error is terminal (FAILED) and
  forgets the spec too; a shutdown (cancellation) mid-spawn keeps it. Restore is the
  safety net for a spec that outlives its job: one whose log has the `FINISHED:` footer
  is moved aside to `<id>.finished`, never requeued.
- A job cancelled while queued becomes KILLED (terminal); the runner skips it at dequeue
  and forgets its spec. It checks again under the lock where it marks the job RUNNING: a kill
  that took that lock first has already cancelled the job and replied, so the runner skips it
  there too and never starts it.
- Before dispatch the runner, in order: waits out any re-adopted job; sleeps out the
  optional mesh-rest cooldown (`TT_DEVICE_MCP_JOB_COOLDOWN_SEC`, default 0; only the
  unspent remainder since the last job's device work ended); waits out a process outside
  the broker holding the device (I15); awaits an external scheduler's step reservation if
  one is held (`get_external_step_free_event` — a Slurm pre-step/post-step gate call in
  progress; spec 03 I29 owns the mechanism); runs the admission gate (I15). Two failure
  shapes there are distinct and both fail closed: a gate pass that runs but cannot verify
  records the device unverified — "tried and could not tell" is an
  affirmative hold; an exception *escaping* the admission predicate (a gate bug) MUST NOT
  dispatch the job either. The job stays queued at the door and the predicate is retried after
  a short backoff (`ADMISSION_GATE_RETRY_SEC`: 1 s, then 2 s). After
  `ADMISSION_GATE_MAX_ERRORS` (3) errors in a row the job takes I15's degraded path (held by
  default and bounded by I19, its hold polls retried the same way; refused with
  `TT_DEVICE_MCP_TENANT_HOLD=0`), and
  a device with no episode open gets a `gate_error` hold (an open episode keeps its own `why`).
  Spec 03's generic escalation lifts that hold, so a gate bug costs a held queue that recovery
  bounds, never an ungated dispatch. A job cancelled while the gate runs or retries is never
  dispatched. Finally the runner
  refuses the job if privsep is active but the submitter identity cannot
  be honored (running it as root instead is forbidden — spec 05).
- Refusals at the door (degraded device, device busy, privsep) terminalize the job as FAILED, append a
  `[REFUSED ...]` note and footer to its log, and record completion stats.

### Execution

- The command runs under `/bin/bash` as: exit-trap preamble (I8) + `set -e` + activation
  script + the command. Under privsep it runs inside a transient systemd scope named
  `job_scope_unit(job_id)` (`ttdev-job-<id>.scope`) as the submitting uid; otherwise
  directly. Both paths use `preexec_fn=os.setsid` (I4).
- Every step from the `[Started at]` log line on — the activation script, the privsep
  prefix, the spawn — runs inside the runner's `try`. If one raises
  (a full disk is enough), the job ends FAILED with an `[EXCEPTION: ...]` note, its queued
  spec is forgotten, and the runner goes on to the next job; it never dies with the job
  left RUNNING. A footer write that fails is logged, not raised. A job the exception path walked
  down the ladder (I5) keeps its exit status (its own code, or -9 after SIGKILL): the runner waits,
  bounded by `RUNNER_ERROR_REAP_WAIT_SEC` (5 s), for the loop to learn it, since the group can be
  gone before the child watcher posts the returncode.
- stdout/stderr are streamed line-by-line to the log file (timestamped, `[stdout]` /
  `[stderr]` prefixed) through a single line-buffered handle, and into bounded in-memory
  deques. Broker-side annotations use a `[broker]` prefix. Every line resets the silence
  clock; the clock starts at spawn so a job that never speaks is still measured.
- `asyncio.wait_for(..., timeout=job.timeout_sec)` bounds the run. On expiry the job is
  terminated via `_terminate_job` (scope-aware, I5) and becomes TIMEOUT, with
  `timeout_hint()` explaining the limit — actionable below the ceiling, non-negotiable at
  it. A no-timeout-except-on-contention job is not bounded by `wait_for`; a
  `preempt_watchdog` polls every `PREEMPT_POLL_SEC`; `_preempt_kill_at` advances the job's
  contention clock and returns the end of its grace minute (or None without contention). Once
  that instant passes it sets `preempt_killed_monotonic` and awaits `_preempt_kill` (I20).
  The job stays `running` through the minute so status shows the countdown; it becomes
  `preempted` at exit.
- The hung watchdog (I10) announces silence every `HUNG_NOTICE_SEC` (60 s) in the job's
  log, then reaps at the job's silence limit (no output and no storage IO) or at the IO cap
  as HUNG; the doomed reap fires first if the
  runtime declared the device unrecoverable. Both kill the process so the streams hit EOF
  and the normal completion path runs; neither may relabel a verdict already reached
  (e.g. a user kill). A reap's ladder (I5) runs to the end even when the streams close
  first: the shell often dies long before a child that is still unwinding.
- A user kill of a RUNNING job (`_kill_job`) sets KILLED, then terminates outside the
  lock via `_terminate_job` so the job can release the device before SIGKILL.

### Completion

- Exit code semantics: preserved verdicts (KILLED, HUNG) win; otherwise exit 0 →
  COMPLETED, anything else → FAILED. The bounded capture is materialized into
  `job.output` / `job.error` and the deques dropped.
- The job log is best effort. A log write that fails (for example a full disk) stops the
  file copy for that job, keeps the bounded in-memory capture, and never ends the job or
  the runner. The start marker and the footer are written the same way.
- The runner never ends on an error, only on a cancel. An error that escapes a job's run or
  its cleanup fails closed: the job, if not yet terminal, becomes FAILED, the device is
  marked dirty, and the post-job gate runs (fabric pass forced) before the next dequeue.
  A device that gate does not prove fit is refused to the next job by the admission gate.
- The `finally` block: stop a privsep job's scope and sweep the job's leftover processes (I4), clear the
  job's exit file (this broker saw the exit itself), stamp `finished_at`, record stats, classify device evidence
  (I14), write the log footer, run the post-job health gate
  (`_verify_device_after_job` — snapshot always, fabric open forced on any
  non-success; internals spec 03), on a non-success record any chip still at the busy
  clock (spec 03, B-post-job clock check), mark the mesh-rest clock, and sweep retention (I13).
  The finished job's caller is released before the post-job gate, so the gate never
  bills the finished job.
- A job killed by the broker's own recovery gets the real cause, the reason recovery killed
  it, written into its error and log (`[KILLED by device recovery] killed by device recovery
  (<reason>): ...`) in the same step that marks it `KILLED`, instead of being read as its own
  crash (I70).

### Broker shutdown and re-adoption

- On broker shutdown (CancelledError in the runner) a RUNNING job is left alive in its
  scope — no kill, no footer — for the next broker to re-adopt.
- That cancel always ends the runner, even when it lands as a job ends. Before Python 3.12,
  `asyncio.wait_for` returns the inner result and drops a cancel that arrives in the same loop
  step (bpo-42130); the runner then went back to the queue and waited forever, so shutdown
  never finished. The timed waits the runner makes (the output-dir preflight, the job's output
  readers, the preempt ladder, the tenant hold wait and, between jobs, the eth
  read, subprocess probes, reset wait and poller stop/start) and the startup eth self-test use
  `aio.wait_for`, which has `asyncio.wait_for`'s contract but is built on `asyncio.wait`. Only
  request handlers may keep a plain `asyncio.wait_for` in `server.py`.
- At startup, `reconcile_running_scopes` re-adopts every active `ttdev-job-*.scope`:
  the job is reconstructed from its log header (`_job_from_log` — owner, submitter uid,
  command, queued/started, TIMEOUT), registered RUNNING, and `_monitor_readopted_scope` polls the
  scope, enforcing the remaining timeout (I7) and finalizing from the job's exit file
  (I8). The finalize path mirrors the normal evidence classification (I14) and writes the
  footer. `_restore_queued_jobs` then re-queues persisted specs in order (I6).
- While `readopted_scopes` is non-empty the runner dispatches nothing (I1).

### Retention and ids

- `cleanup_finished_jobs` removes finished jobs older than `JOB_RETENTION_SEC` from
  `jobs`; history beyond that is served from log files (`_recent_jobs`).
- Id assignment (I9): monotonic 3-digit counter, wrapping, skipping every id still in
  use; reseeded from the newest log name across restarts so ids never run backwards.

## Design decisions

- **One funnel for submission.** The ceiling, burst cap, and owner derivation are enforced
  in `_queue_job` because the REST path passes `timeout_sec` through raw; clamping only
  at the MCP schema left the limit unenforced on the path people actually submit
  through. Rejected: per-transport enforcement.
- **The hard ceiling has no knob.** A run that cannot fit in 25 minutes on a shared
  device is reshaped (move off-device work off, split the selector), not granted more.
  The at-ceiling message deliberately refuses to name a bigger number so agents don't
  learn to ask for one.
- **SIGINT-first termination.** Python installs no SIGTERM handler: SIGTERM kills the
  interpreter without unwinding, atexit/fixture teardown never runs, ttnn never closes
  the mesh, and the eth cores are left mid-transaction — for a Python job SIGTERM is no
  gentler than SIGKILL. The 60 s SIGINT window covers a real Galaxy mesh teardown; at
  10 s every timeout escalated to SIGKILL and wedged eth cores. Rejected: TERM-first
  and short grace windows, except for the silence reap (I10), whose job is not unwinding
  and owes the reset anyway.
- **Scope-aware kill.** systemd reparents a privsep payload into the scope's cgroup, so
  `killpg` on the broker-held pid hits only the systemd-run wrapper and leaves the real
  job running mid-CCL (observed: exit code None on a wedged fabric). Signal the scope;
  fall back to the process group only for unscoped jobs.
- **Jobs self-report exit status.** A scope reports its exit only to its spawner, and
  the spawner may be a dead broker. The EXIT-trap file is the only honest record across
  a restart; before it, every re-adopted job was reported "completed". The signal traps
  exist because `$?` in an EXIT trap after a signal death would read 0 — the same lie by
  a different road.
- **Queue persistence as spec files, not a database.** Restarts are routine
  (auto-update deploys on idle windows); an in-memory queue silently ate waiting jobs.
  One JSON file per queued job, dropped at spawn, keeps the restore path trivial and
  the failure mode legible (`.invalid` set-asides).
- **Short recycled ids.** 3-digit ids are typeable; safety comes from the in-use
  exclusion set (memory + scopes + recent logs + reserved rows), not from uniqueness.
  Rejected: UUIDs (hostile to humans reading `status`/logs).
- **Bounded in-memory capture.** String `+=` accumulation is O(n) per line and starved
  the event loop under chatty jobs; capped deques keep appends O(1) while the log file
  keeps everything.
- **Log file as source of truth from queue time.** Tailable immediately, survives the
  broker, and is the substrate for re-adoption (`_job_from_log`) and history
  (`_recent_jobs`).
- **Admission errors fail closed.** A gate bug used to dispatch the job ungated, on the theory
  that a stuck queue was the worse outcome. But the ungated job lands on exactly the device
  nobody could verify, and the hold is now bounded by the recovery ladder, so a stuck queue is
  no longer unbounded. A short retry absorbs a one-off error; a persistent one holds the device.
- **Hold-by-default admission.** A queue should hold jobs while the device recovers, not
  bounce them; the hold became the default once the recovery ladder bounded it. The
  fail-fast refusal remains as opt-out. The hold re-runs the full gate each pass because
  a passive predicate can never clear the dirty flag it is waiting on.

## Test anchors

| Claim | Test(s) |
|---|---|
| I1 | `tests/test_readopt.py::test_reconcile_readopts_running_scope`, `tests/test_readopt.py::test_startup_waits_for_a_readopted_job_before_touching_the_fabric`, `tests/test_reset.py::test_killing_a_readopted_job_holds_the_device_until_its_scope_ends`, `tests/test_reset.py::test_a_killed_readopted_job_frees_the_device_once_its_scope_ends` |
| I2 | `tests/test_device_safety.py::test_rest_submit_clamps_timeout_to_the_hard_ceiling`, `tests/test_device_safety.py::test_max_timeout_is_25_minutes_and_is_a_hard_ceiling`, `tests/test_device_safety.py::test_hitting_the_ceiling_does_not_offer_a_bigger_number`, `tests/test_server.py::test_timeout_hint_is_actionable`, `tests/test_preemptable.py::test_only_a_yield_at_once_job_may_ask_for_4_hours` |
| I3 (bounded capture) | `tests/test_server.py::test_job_output_capture_is_bounded` |
| I4 | `tests/test_device_safety.py::test_a_completed_privsep_job_stops_its_scope`, `tests/test_device_safety.py::test_a_scope_that_ended_with_its_job_is_not_signalled`, `tests/test_device_safety.py::test_a_scope_that_settles_after_its_job_is_not_signalled`, `tests/test_device_safety.py::test_an_interrupted_scope_is_reaped_without_a_second_sigint`, `tests/test_device_safety.py::test_a_scope_reaped_after_a_clean_exit_marks_the_device_dirty`, `tests/test_device_safety.py::test_a_scope_that_ends_on_sigint_leaves_the_device_clean`, `tests/test_device_safety.py::test_a_reaped_scope_of_a_recovery_killed_job_is_not_flagged`, `tests/test_device_safety.py::test_a_completed_non_privsep_job_only_killpgs_its_group` |
| I4 (survivor sweep) | `tests/test_job_reap.py`, `tests/test_device_safety.py::test_a_child_that_left_the_session_does_not_outlive_its_job`, `tests/test_device_safety.py::test_a_survivor_holding_the_device_is_logged_and_marks_it_dirty`, `tests/test_device_safety.py::test_a_survivor_known_not_to_hold_the_device_does_not_mark_it_dirty`, `tests/test_device_safety.py::test_a_shutdown_during_the_sweep_still_finishes_the_job` |
| I5 | `tests/test_server.py::TestCleanDeviceGate::test_graceful_terminate_on_sigterm`, `tests/test_server.py::TestCleanDeviceGate::test_graceful_escalates_to_sigkill`, `tests/test_server.py::TestCleanDeviceGate::test_graceful_terminate_already_dead`, `tests/test_reset.py::test_terminate_job_signals_the_scope_for_a_privsep_job`, `tests/test_reset.py::test_terminate_job_falls_back_to_killpg_without_a_scope`, `tests/test_reset.py::test_a_live_privsep_kill_signals_the_scope_not_the_pgroup`, `tests/test_device_safety.py::test_a_broker_error_mid_job_walks_the_kill_ladder`, `tests/test_device_safety.py::test_a_hung_reap_runs_its_ladder_to_the_end`, `tests/test_device_safety.py::test_a_runner_error_keeps_the_exit_status_the_loop_learns_after_the_reap` |
| I6 | `tests/test_device_safety.py::test_a_queued_job_survives_the_broker_restarting_under_it`, `tests/test_device_safety.py::test_an_unreadable_queued_spec_is_set_aside_not_guessed_at`, `tests/test_device_safety.py::test_a_started_job_is_not_revived_by_a_restart`, `tests/test_device_safety.py::test_a_job_whose_spawn_raised_is_not_revived_by_a_restart`, `tests/test_device_safety.py::test_a_spec_whose_job_already_finished_is_set_aside_not_requeued`, `tests/test_device_safety.py::test_a_still_waiting_job_is_restored_beside_a_finished_one`, `tests/test_device_safety.py::test_a_refused_job_whose_spec_survived_is_not_revived_by_a_restart`, `tests/test_device_safety.py::test_a_spec_colliding_with_a_live_job_id_is_not_revived`, `tests/test_device_safety.py::test_a_job_queued_before_the_host_rebooted_is_expired_not_requeued`, `tests/test_device_safety.py::test_live_clients_keep_their_order_and_only_the_previous_boots_jobs_expire`, `tests/test_device_safety.py::test_a_restore_that_cannot_tell_the_boot_keeps_the_job`, `tests/test_device_safety.py::test_expiry_lifts_no_hold_and_settles_no_owed_check`, `tests/test_device_safety.py::test_a_background_job_survives_one_host_reboot_and_expires_at_the_second`, `tests/test_device_safety.py::test_a_background_job_older_than_a_day_expires_after_a_reboot`, `tests/test_device_safety.py::test_a_background_job_whose_spec_cannot_be_rewritten_expires`, `tests/test_device_safety.py::test_a_background_job_killed_by_recovery_is_still_dropped`, `tests/test_device_safety.py::test_only_run_bg_sends_background`, `tests/test_device_safety.py::test_a_submit_stores_the_background_flag_in_its_spec`, `tests/test_readopt.py::test_reconcile_readopts_running_scope`, `tests/test_readopt.py::test_reconcile_skips_already_tracked`, `tests/test_readopt.py::test_a_restored_queue_survives_when_main_already_started_the_runner`, `tests/test_verification_jobs.py::test_restore_orders_by_queue_time_then_id_across_the_wrap`, `tests/test_verification_jobs.py::test_restore_puts_a_verification_job_back_at_the_head` |
| I17 | `tests/test_restart_drain.py::test_a_job_writes_its_output_to_a_spool_not_a_pipe`, `tests/test_restart_drain.py::test_a_readopted_job_keeps_printing_and_its_log_gets_every_line_once`, `tests/test_restart_drain.py::test_the_spool_frees_what_the_broker_has_copied`, `tests/test_restart_drain.py::test_an_unusable_spool_dir_falls_back_to_pipes`, `tests/test_restart_drain.py::test_startup_sweeps_spools_of_jobs_not_readopted`, `tests/test_restart_drain.py::test_startup_copies_the_uncopied_spool_tail_into_the_log_before_the_sweep`, `tests/test_restart_drain.py::test_a_spool_line_with_no_newline_is_still_bounded`, `tests/test_restart_drain.py::test_a_spool_reader_ends_as_the_job_exits_not_a_poll_later` |
| I18 | `tests/test_restart_drain.py::test_no_job_dispatches_while_the_update_holds_dispatch`, `tests/test_restart_drain.py::test_a_dead_or_overdue_hold_is_ignored`, `tests/test_restart_drain.py::test_a_job_held_by_the_update_is_gated_again_before_it_runs`, `tests/test_restart_drain.py::test_a_step_that_reserves_the_device_during_the_hold_is_waited_out` |
| I7 | `tests/test_readopt.py::test_readopted_deadline_counts_time_already_served`, `tests/test_readopt.py::test_readopted_job_past_its_deadline_is_terminated`, `tests/test_readopt.py::test_readopted_job_inside_its_deadline_is_left_alone`, `tests/test_readopt.py::test_job_from_log_recovers_the_deadline`, `tests/test_readopt.py::test_job_from_log_without_a_timeout_header_still_gets_a_deadline` |
| I8 | `tests/test_readopt.py::test_readopted_job_recovers_its_real_exit_code`, `tests/test_readopt.py::test_readopted_job_that_passed_is_reported_as_passed`, `tests/test_readopt.py::test_readopted_job_with_no_exit_status_is_not_called_completed`, `tests/test_readopt.py::test_a_signalled_job_records_a_real_exit_status`, `tests/test_readopt.py::test_the_job_exit_dir_is_redirectable`, `tests/test_job_exit_file.py::test_a_stale_exit_file_is_replaced_and_given_to_the_jobs_uid`, `tests/test_job_exit_file.py::test_a_file_the_job_could_not_write_is_not_left_behind`, `tests/test_job_exit_file.py::test_the_runner_starts_every_job_on_a_fresh_exit_file_its_trap_writes`, `tests/test_job_exit_file.py::test_the_startup_sweep_removes_orphans_and_keeps_readopted_jobs_files`, `tests/test_job_exit_file.py::test_a_readopted_job_with_no_usable_exit_status_gets_reset_and_full_check`, `tests/test_job_exit_file.py::test_an_unknown_exit_status_really_flags_the_device`, `tests/test_job_exit_file.py::test_a_stale_exit_0_from_an_earlier_job_is_never_this_jobs_status`, `tests/test_job_exit_file.py::test_an_exit_file_is_read_only_against_a_known_start`, `tests/test_job_exit_file.py::test_a_co_tenant_cannot_win_the_path_while_the_fresh_file_is_made`, `tests/test_job_exit_file.py::test_a_failed_prepare_warns_once_and_leaves_nothing`, `tests/test_job_exit_file.py::test_the_sweep_removes_fresh_files_a_dead_broker_never_renamed`, `tests/test_job_exit_file.py::test_an_exit_file_that_is_not_one_plain_file_reads_as_unknown`, `tests/test_job_exit_file.py::test_an_exit_file_another_user_owns_reads_as_unknown`, `tests/test_job_exit_file.py::test_a_co_tenants_exit_0_never_releases_a_readopted_job_without_a_reset`, `tests/test_job_exit_file.py::test_a_readopted_privsep_jobs_clean_exit_is_still_its_own`, `tests/test_job_exit_file.py::test_a_co_tenants_file_is_still_unknown_for_a_readopted_job`, `tests/test_job_exit_file.py::test_a_readopted_job_with_no_log_has_no_uid_and_its_status_stays_unknown`, `tests/test_job_exit_file.py::test_a_uid_anywhere_but_the_brokers_own_header_line_is_ignored`, `tests/test_job_exit_file.py::test_the_brokers_header_line_names_the_submitter`, `tests/test_job_exit_file.py::test_a_log_another_user_could_have_written_names_no_submitter` |
| I9 | `tests/test_server.py::test_next_job_id_is_3_digit_and_wraps`, `tests/test_server.py::test_next_job_id_skips_live_ids`, `tests/test_server.py::test_seed_job_counter_resumes_across_restart`, `tests/test_server.py::test_seed_job_counter_wraps_at_999`, `tests/test_server.py::test_a_restart_does_not_reissue_an_id_a_log_still_holds`, `tests/test_server.py::test_no_id_in_the_recent_window_is_ever_reissued`, `tests/test_recent_jobs.py::test_a_reserved_action_id_is_not_handed_to_another_job` |
| I10 | `tests/test_device_safety.py::test_a_silent_job_is_reaped_as_hung`, `tests/test_device_safety.py::test_hung_silence_of_zero_disables_the_reaper`, `tests/test_device_safety.py::test_the_doomed_grace_lets_the_backtrace_land`, `tests/test_device_safety.py::test_doomed_grace_of_zero_disables_the_doomed_reaper`, `tests/test_preemptable.py::test_a_silent_preemptable_job_is_not_reaped_while_nobody_waits`, `tests/test_preemptable.py::test_a_silent_preemptable_job_is_reaped_once_a_job_waits`, `tests/test_preemptable.py::test_a_silent_job_past_its_limit_is_preempted_not_reaped`, `tests/test_job_kill_reset.py::test_a_hung_reap_gives_sigint_the_short_window`, `tests/test_job_kill_reset.py::test_a_runner_timeout_keeps_the_full_sigint_window`, `tests/test_job_kill_reset.py::test_the_hung_sigint_window_is_short_and_the_rest_of_the_ladder_unchanged`, `tests/test_hung_io_liveness.py` (IO liveness, CPU not liveness, per-job limit and bounds, IO cap, reset owed after a reap, a blocked sample bounded and never joined by another, the short SIGINT window on both the limit and the cap reap) |
| I11 | `tests/test_core_state_post_job.py::test_a_missing_tt_metal_home_is_a_warning_at_submit_not_a_refusal`, `tests/test_server.py::TestActivationScript::test_activation_script_default`, `tests/test_server.py::TestActivationScript::test_activation_script_with_env_file`, `tests/test_server.py::TestActivationScript::test_activation_script_inherited_env`, `tests/test_server.py::TestActivationScript::test_activation_script_python_env_dir_over_virtual_env`, `tests/test_server.py::TestActivationScript::test_activation_script_virtual_env_fallback`, `tests/test_server.py::TestEnvFile::test_load_env_file_converts_to_strings`, `tests/test_server.py::TestEnvFile::test_load_env_file_key_val_lines`, `tests/test_server.py::TestEnvFile::test_load_env_file_yaml_value_with_equals_stays_yaml`, `tests/test_server.py::TestActivationScript::test_activation_script_missing_default_env_skips_activation` |
| I12 | `tests/test_device_safety.py::test_rest_submit_bad_env_file_is_a_refusal_not_a_500`, `tests/test_server.py::TestEnvFile::test_load_env_file_not_found`, `tests/test_server.py::TestEnvFile::test_load_env_file_invalid_format`, `tests/test_server.py::TestActivationScript::test_activation_script_validate_missing_env` |
| I14 | `tests/test_server.py::TestCleanDeviceGate::test_wedge_risk_truth_table`, `tests/test_device_safety.py::test_a_hung_job_is_treated_as_a_wedge_risk`, `tests/test_server.py::test_scan_output_detects_eth_core_fault`, `tests/test_server.py::test_scan_output_finds_signature_in_tail_of_large_log`, `tests/test_readopt.py::test_a_readopted_job_that_wedged_the_mesh_flags_the_device` |
| I15 | `tests/test_device_safety.py::test_hold_mode_holds_a_degraded_device_then_dispatches_when_fit`, `tests/test_device_safety.py::test_hold_mode_self_heals_a_dirty_device_by_re_running_the_gate`, `tests/test_device_safety.py::test_exhausting_the_verify_budget_does_not_dispatch`, `tests/test_device_safety.py::test_tenant_gate_writes_one_held_and_one_released_per_episode`, `tests/test_device_safety.py::test_a_tenant_holder_blocks_dispatch`, `tests/test_device_safety.py::test_a_tenant_holder_holds_the_job_until_it_exits`, `tests/test_device_safety.py::test_broker_owned_holders_do_not_block_dispatch`, `tests/test_device_safety.py::test_an_incomplete_holder_scan_does_not_block_dispatch` |
| I16 | `tests/test_reaped_leftover.py::test_the_leftover_is_named_and_the_event_fires_once_per_episode`, `tests/test_reaped_leftover.py::test_the_fence_lifts_and_the_release_event_fires_once_the_holder_is_gone`, `tests/test_reaped_leftover.py::test_dispatch_is_refused_even_when_the_leftover_descends_from_the_broker`, `tests/test_reaped_leftover.py::test_a_running_jobs_own_scope_is_not_a_leftover`, `tests/test_reaped_leftover.py::test_an_ordinary_holder_behaves_as_before`, `tests/test_reaped_leftover.py::test_a_swept_survivor_outside_a_scope_is_a_leftover_only_with_the_same_starttime`, `tests/test_reaped_leftover.py::test_a_survivor_record_is_dropped_once_a_complete_scan_no_longer_sees_it`, `tests/test_reaped_leftover.py::test_a_scan_error_never_fences_a_free_device`, `tests/test_reaped_leftover.py::test_a_leftover_without_pending_sigkill_is_named_but_not_called_unkillable`, `tests/test_reaped_leftover.py::test_the_health_gate_runs_no_probe_and_keeps_the_device_dirty` |
| I19 | `tests/test_device_safety.py::test_held_job_fails_past_the_hold_bound_and_escalates`, `tests/test_device_safety.py::test_hold_bound_counts_from_the_episode_and_reuses_a_spent_escalation`, `tests/test_device_safety.py::test_tenant_hold_max_sec_has_no_unbounded_value` |
| I20 | `tests/test_preemptable.py::test_a_preemptable_job_runs_past_its_limit_while_nobody_waits`, `tests/test_preemptable.py::test_an_ordinary_job_still_times_out_at_its_limit`, `tests/test_preemptable.py::test_contention_inside_the_limit_does_not_preempt`, `tests/test_preemptable.py::test_no_signal_before_the_minute_then_the_whole_tree_is_killed`, `tests/test_preemptable.py::test_a_job_that_ends_itself_inside_the_minute_is_a_normal_end`, `tests/test_preemptable.py::test_exit_75_with_no_job_waiting_is_failed`, `tests/test_preemptable.py::test_a_handed_back_job_is_counted_and_logged_under_its_own_label`, `tests/test_preemptable.py::test_a_waiter_that_leaves_inside_the_minute_causes_no_preemption`, `tests/test_preemptable.py::test_preempt_labels`, `tests/test_preemptable.py::test_queue_status_and_cli_show_the_preempt_label`, `tests/test_preemptable.py::test_preempted_wedge_risk`, `tests/test_preemptable.py::test_rest_submit_carries_the_option_into_the_job_and_its_log`, `tests/test_preemptable.py::test_a_readopted_preemptable_job_past_its_limit_is_left_alone_while_nobody_waits`, `tests/test_preemptable.py::test_a_readopted_preemptable_job_is_killed_a_full_minute_after_a_job_waits`, `tests/test_preemptable.py::test_a_preempted_readopted_job_never_releases_the_device_clean`, `tests/test_preemptable.py::test_no_kill_instant_while_nobody_waits_even_long_past_the_limit`, `tests/test_preemptable.py::test_no_kill_instant_before_the_limit_even_with_a_waiter`, `tests/test_preemptable.py::test_the_grace_minute_starts_at_the_later_of_the_limit_and_the_waiter`, `tests/test_preemptable.py::test_the_earliest_waiter_sets_the_minute`, `tests/test_preemptable.py::test_a_waiter_after_the_limit_shows_the_countdown_then_sigkills_at_the_minute`, `tests/test_preemptable.py::test_a_waiter_before_the_limit_starts_the_countdown_at_the_limit`, `tests/test_preemptable.py::test_the_full_post_job_gate_runs_before_the_waiting_job_gets_the_device`, `tests/test_preemptable.py::test_health_shows_the_label_only_for_a_running_preemptable_job`, `tests/test_preemptable.py::test_the_cli_flag_reads_no_timeout_except_on_contention`, `tests/test_preemptable.py::test_the_option_is_documented_under_its_name`, `tests/test_preemptable.py::test_a_silent_preemptable_job_is_not_reaped_while_nobody_waits`, `tests/test_preemptable.py::test_a_silent_preemptable_job_is_reaped_once_a_job_waits`, `tests/test_preemptable.py::test_a_wall_clock_step_moves_no_deadline`, `tests/test_preemptable.py::test_a_waiter_that_leaves_after_the_kill_started_does_not_stop_it`, `tests/test_preemptable.py::test_the_earlier_field_name_is_still_accepted`, `tests/test_preemptable.py::test_a_silent_job_past_its_limit_is_preempted_not_reaped`, `tests/test_preemptable.py::test_a_restored_waiter_is_read_from_its_queued_at_only_once`, `tests/test_preemptable.py::test_an_unparsable_restored_waiter_starts_the_minute_at_its_first_read`, `tests/test_preemptable.py::test_a_readopted_job_with_a_waiter_from_before_the_restart_still_gets_its_minute`, `tests/test_preemptable.py::test_a_later_waiter_does_not_restart_a_running_minute`, `tests/test_preemptable.py::test_the_minute_restarts_with_a_new_waiter_after_the_last_one_left`, `tests/test_preemptable.py::test_a_waiter_swap_between_polls_restarts_the_minute`, `tests/test_preemptable.py::test_the_kill_instant_ignores_the_wall_clock`, `tests/test_preemptable.py::test_an_ordinary_job_row_has_no_preempt_label`, `tests/test_preemptable.py::test_a_readopted_job_whose_waiter_leaves_inside_the_minute_is_left_alone`, `tests/test_preemptable.py::test_a_log_without_the_header_is_an_ordinary_job`, `tests/test_preemptable.py::test_sigkill_comes_twenty_seconds_after_sigterm_and_the_docs_say_so`, `tests/test_preemptable.py::test_a_witness_error_keeps_the_reset_debt_and_the_kill_completes`, `tests/test_preemptable.py::test_closing_the_witness_unsubscribes_first`, `tests/test_preemptable.py::test_the_witness_reports_the_jobs_own_exit_status`, `tests/test_preemptable.py::test_a_preempted_job_that_returns_0_on_sigterm_gets_no_check_and_no_reset`, `tests/test_preemptable.py::test_a_preempted_job_that_ends_cleanly_on_sigterm_takes_the_fast_check`, `tests/test_preemptable.py::test_a_preempted_exit_0_on_a_held_or_owing_device_keeps_its_gate`, `tests/test_preemptable.py::test_a_preempted_exit_0_that_left_chips_at_the_busy_clock_still_owes_the_reset`, `tests/test_preemptable.py::test_the_witness_keeps_up_with_a_busy_host_between_polls`, `tests/test_preemptable.py::test_the_real_job_wrapper_reports_a_handled_sigterm_by_the_jobs_own_status`, `tests/test_preemptable.py::test_the_witness_fails_safe_in_a_pid_namespace`, `tests/test_preemptable.py::test_the_witness_matches_a_real_tree_against_injected_events`, `tests/test_preemptable.py::test_a_preemption_witnessed_from_a_pid_namespace_is_reset_and_fully_checked`, `tests/test_preemptable.py::test_sigterm_reaches_a_preempted_job_once_never_by_scope_and_group_both`, `tests/test_preemptable.py::test_a_plain_python_handler_that_exits_0_ends_with_0_and_takes_the_skip`, `tests/test_preemptable.py::test_a_job_in_a_live_scope_that_needs_sigkill_is_reset_and_fully_checked`, `tests/test_preemptable.py::test_a_live_update_hold_past_the_limit_starts_the_minute`, `tests/test_preemptable.py::test_no_live_update_hold_is_no_contention`, `tests/test_preemptable.py::test_an_update_hold_before_the_limit_is_no_contention`, `tests/test_preemptable.py::test_a_refreshed_hold_keeps_the_minute_and_a_new_holder_starts_a_fresh_one`, `tests/test_preemptable.py::test_a_pending_update_is_not_counted_as_queued`, `tests/test_preemptable.py::test_a_pending_update_never_makes_a_silent_job_reapable_before_its_limit`, `tests/test_preemptable.py::test_an_update_hold_preempts_a_job_past_its_limit_then_sigkills`, `tests/test_preemptable.py::test_an_update_hold_preemption_shows_the_cause_and_waits_the_minute`, `tests/test_preemptable.py::test_a_clean_sigterm_end_on_an_update_keeps_the_fast_check`, `tests/test_preemptable.py::test_a_job_that_ends_itself_with_0_on_an_update_is_a_yield`, `tests/test_preemptable.py::test_a_readopted_preemptable_job_is_killed_a_full_minute_after_an_update_holds`, `tests/test_preemptable.py::test_a_readopted_preemptable_job_is_left_alone_with_no_live_hold`, `tests/test_preemptable.py::test_health_shows_the_seconds_left_before_a_preemptable_jobs_limit`, `tests/test_preemptable.py::test_a_job_blocked_hold_bound_past_the_limit_starts_the_minute`, `tests/test_preemptable.py::test_no_job_blocked_hold_bound_is_no_contention`, `tests/test_preemptable.py::test_a_new_hold_episode_starts_a_fresh_minute`, `tests/test_preemptable.py::test_an_update_beside_the_hold_bound_is_named_update`, `tests/test_preemptable.py::test_the_bound_blocker_names_the_preemption`, `tests/test_preemptable.py::test_one_hold_bound_tick_ends_a_readopted_preemptable_job_end_to_end` |
| I21 | `tests/test_verification_jobs.py::test_only_an_operator_running_exactly_one_shipped_check_is_a_verification_job`, `tests/test_verification_jobs.py::test_a_verification_job_queues_at_the_head_and_tenants_stay_fifo`, `tests/test_verification_jobs.py::test_a_job_handed_back_goes_first_among_the_tenants_behind_the_head`, `tests/test_verification_jobs.py::test_only_a_fabric_only_hold_counts`, `tests/test_verification_jobs.py::test_a_held_tenant_yields_to_a_verification_job_that_lifts_the_hold`, `tests/test_verification_jobs.py::test_a_verification_job_passes_no_other_hold`, `tests/test_verification_jobs.py::test_a_held_tenant_does_not_yield_without_a_waiting_verification_job`, `tests/test_verification_jobs.py::test_a_passing_fabric_check_lifts_the_hold`, `tests/test_verification_jobs.py::test_a_passing_check_without_the_full_check_after_the_last_reset_does_not_lift`, `tests/test_verification_jobs.py::test_a_passing_check_settles_the_post_reset_debt_and_lifts`, `tests/test_verification_jobs.py::test_a_refused_release_is_not_reported_as_a_lift`, `tests/test_verification_jobs.py::test_nothing_else_lifts_the_hold`, `tests/test_verification_jobs.py::test_a_check_run_with_another_environment_does_not_lift`, `tests/test_verification_jobs.py::test_under_privsep_the_job_env_is_only_its_env_vars`, `tests/test_verification_jobs.py::test_restore_puts_a_verification_job_back_at_the_head` |
| I66 (a job_run client cancel or disconnect kills its job, whole process group; opt-out keeps it; a queued job is cancelled; job_run_bg unchanged) | `tests/test_job_kill_reset.py::test_a_disconnect_kills_the_whole_process_group`, `tests/test_job_kill_reset.py::test_keep_running_on_disconnect_leaves_the_job_running`, `tests/test_job_kill_reset.py::test_a_cancel_while_queued_cancels_the_job`, `tests/test_job_kill_reset.py::test_the_kill_runs_on_its_own_task_outside_the_cancelled_scope`, `tests/test_job_kill_reset.py::test_a_cancel_while_the_log_prune_runs_still_kills_the_job` |
| I69 (a job cancelled while queued: footer `STATUS: killed` after a marker; the recent list says killed, not abandoned) | `tests/test_recent_jobs.py::test_a_job_cancelled_while_queued_gets_a_footer_and_reads_killed_everywhere`, `tests/test_recent_jobs.py::test_a_running_job_that_prints_the_cancel_marker_is_not_read_as_cancelled` |
| I70 (a recovery-killed job is `KILLED` with recovery's cause, its log line written, before the sweep; a re-adopted one too, not "the broker restarted"; the recent list reads both kill lines as `broker-kill` and a footerless terminal job by its in-memory status; the per-test reset drops the causes; every clean-gate branch drops the marker; a recovery-killed exit 0 is no clean job) | `tests/test_job_kill_reset.py::test_a_recovery_kill_is_killed_with_its_cause_before_the_sweep`, `tests/test_job_kill_reset.py::test_a_recycled_id_after_a_fault_branch_recovery_kill_owes_its_reset`, `tests/test_job_kill_reset.py::test_a_recovery_killed_job_that_exited_0_is_no_clean_job`, `tests/test_reset.py::test_a_readopted_job_recovery_killed_ends_killed_with_its_cause`, `tests/test_recent_jobs.py::test_job_killed_by_a_device_reset_gets_broker_kill_status_and_cause`, `tests/test_recent_jobs.py::test_a_terminal_job_before_its_footer_shows_its_status_and_cause`, `tests/test_recent_jobs.py::test_job_killed_by_recovery_gets_broker_kill_status_and_cause`, `tests/test_test_isolation.py::test_the_per_test_reset_clears_every_hold_bound_and_escalation_global` |
| I71 (status, logs and wait answer from the log after a restart or the retention purge; running-at-restart reads lost; a truncated or binary log reads; newest log per recycled id; SIGNAL in the footer; retention by count and size spares tracked and fresh logs) | `tests/test_job_log_store.py::test_status_and_logs_of_a_job_from_before_the_restart`, `tests/test_job_log_store.py::test_job_wait_returns_the_final_record_of_a_pre_restart_job`, `tests/test_job_log_store.py::test_a_job_purged_after_retention_still_answers`, `tests/test_job_log_store.py::test_a_job_running_when_the_broker_stopped_reads_lost`, `tests/test_job_log_store.py::test_the_journals_cause_beats_the_generic_lost`, `tests/test_job_log_store.py::test_a_queued_job_never_started_reads_abandoned_not_lost`, `tests/test_job_log_store.py::test_a_truncated_or_unflushed_log_still_reads`, `tests/test_job_log_store.py::test_an_in_memory_job_with_binary_output_reads_too`, `tests/test_job_log_store.py::test_a_recycled_id_answers_with_its_newest_log`, `tests/test_job_log_store.py::test_an_older_log_with_a_recycled_id_never_reads_live`, `tests/test_job_log_store.py::test_an_unknown_id_is_still_not_found`, `tests/test_job_log_store.py::test_the_footer_names_the_signal_and_is_parsed_back`, `tests/test_job_log_store.py::test_retention_keeps_the_newest_n`, `tests/test_job_log_store.py::test_retention_bounds_bytes_and_keeps_only_the_newest`, `tests/test_job_log_store.py::test_retention_never_prunes_a_tracked_or_fresh_log` |
| I72 | `tests/test_auto_fabric_setting.py::test_idle_box_runs_the_explicit_fabric_pass`, `tests/test_auto_fabric_setting.py::test_a_queued_job_refuses_the_explicit_fabric_pass`, `tests/test_auto_fabric_setting.py::test_the_busy_check_ignores_every_job_with_the_setting_on_and_non_fabric_jobs`, `tests/test_auto_fabric_setting.py::test_a_refused_fabric_request_fails_the_job_and_changes_nothing_else` |
| I73 | `tests/test_preemptable.py::test_a_yield_at_once_job_is_ended_when_a_job_queues_inside_its_limit_and_with_no_minute`, `tests/test_preemptable.py::test_a_yield_at_once_job_is_not_ended_by_another_yield_at_once_job`, `tests/test_preemptable.py::test_only_a_yield_at_once_job_is_shortened`, `tests/test_preemptable.py::test_the_label_of_a_yield_at_once_job_counts_down_from_no_minute`, `tests/test_preemptable.py::test_yield_at_once_implies_preemptable_in_the_queue`, `tests/test_preemptable.py::test_the_cli_flag_reads_yield_at_once`, `tests/test_preemptable.py::test_an_ordinary_job_queues_ahead_of_yield_at_once_jobs`, `tests/test_preemptable.py::test_a_waiting_guest_counts_against_a_serving_job_only_while_its_holder_is_idle`, `tests/test_preemptable.py::test_the_idle_command_runs_only_for_a_queued_guest_behind_a_serving_job`, `tests/test_preemptable.py::test_the_idle_command_is_idle_only_on_exit_0_inside_its_limit`, `tests/test_preemptable.py::test_a_guest_ends_a_serving_job_only_when_the_holder_is_idle`, `tests/test_preemptable.py::test_a_serving_job_gets_its_full_minute_from_the_first_idle_verdict_whatever_the_guest_waited`, `tests/test_preemptable.py::test_a_readopted_serving_job_reads_the_idle_verdict_and_is_ended_for_a_guest_a_minute_later` |
| I75 | `tests/test_job_classes.py::test_queue_order_follows_the_class_then_arrival`, `tests/test_job_classes.py::test_a_verification_job_stays_ahead_of_every_class`, `tests/test_job_classes.py::test_no_class_orders_the_queue_as_before`, `tests/test_job_classes.py::test_a_handed_back_job_is_first_of_its_class`, `tests/test_job_classes.py::test_the_class_round_trips_through_the_header_and_the_spool`, `tests/test_job_classes.py::test_an_unknown_class_is_refused_and_a_stored_one_reads_as_normal`, `tests/test_job_classes.py::test_the_cli_flag_carries_the_class`, `tests/test_job_classes.py::test_a_higher_class_waiter_ends_a_preemptable_job_inside_its_limit`, `tests/test_job_classes.py::test_a_same_or_lower_class_waiter_waits_for_the_limit`, `tests/test_job_classes.py::test_a_waiter_queued_before_the_job_began_never_cuts_its_grace`, `tests/test_job_classes.py::test_the_runner_ends_a_preemptable_job_inside_its_limit_for_a_higher_class_after_the_grace`, `tests/test_job_classes.py::test_a_same_or_lower_class_waiter_never_ends_a_job_inside_its_limit`, `tests/test_job_classes.py::test_a_job_that_is_not_preemptable_is_never_ended_early`, `tests/test_job_classes.py::test_a_restored_spool_keeps_each_jobs_class_and_order`, `tests/test_job_classes.py::test_a_reported_position_is_the_dispatch_position`, `tests/test_job_classes.py::test_submit_status_and_wait_report_the_dispatch_position`, `tests/test_job_classes.py::test_a_clean_end_while_only_a_higher_class_waits_keeps_its_post_job_check` |
| I74 | `tests/test_update_job_end_hold.py::test_a_pending_update_and_a_natural_job_end_hold_dispatch_and_start_the_lap`, `tests/test_update_job_end_hold.py::test_no_pending_update_means_no_hold`, `tests/test_update_job_end_hold.py::test_a_killed_or_preempted_job_end_starts_no_hold`, `tests/test_update_job_end_hold.py::test_the_hold_lifts_at_the_bound`, `tests/test_update_job_end_hold.py::test_the_hold_lifts_when_the_install_finishes`, `tests/test_update_job_end_hold.py::test_a_job_queued_under_the_hold_survives_a_restart`, `tests/test_update_job_end_hold.py::test_setting_zero_turns_the_hold_off`, `tests/test_update_job_end_hold.py::test_a_failed_lap_lifts_the_hold_and_logs_why`, `tests/test_update_job_end_hold.py::test_the_next_job_waits_out_the_hold_then_runs` |
| I76 | `tests/test_cut_quick_check.py::test_healthy_chips_and_idle_cores_after_a_cut_take_no_reset_and_no_fabric_pass`, `tests/test_cut_quick_check.py::test_a_missing_chip_keeps_the_failed_check_ladder`, `tests/test_cut_quick_check.py::test_an_arc_that_is_not_healthy_keeps_the_failed_check_ladder`, `tests/test_cut_quick_check.py::test_a_frozen_chip_heartbeat_keeps_the_failed_check_ladder`, `tests/test_cut_quick_check.py::test_a_core_still_running_keeps_the_reset_and_the_full_check`, `tests/test_cut_quick_check.py::test_an_unsupported_chip_heartbeat_is_no_pass`, `tests/test_cut_quick_check.py::test_a_frozen_eth_heartbeat_is_no_pass_and_keeps_todays_hold`, `tests/test_cut_quick_check.py::test_an_eth_read_with_no_verdict_is_no_pass`, `tests/test_cut_quick_check.py::test_a_cut_that_needed_sigkill_keeps_the_reset_and_the_full_check`, `tests/test_cut_quick_check.py::test_a_cut_that_was_resetting_chips_keeps_the_reset_and_the_full_check`, `tests/test_cut_quick_check.py::test_a_device_that_already_owed_a_reset_keeps_it`, `tests/test_cut_quick_check.py::test_a_device_that_was_already_held_or_dirty_keeps_the_reset`, `tests/test_cut_quick_check.py::test_a_hold_opened_between_the_cut_check_and_the_release_stays_held`, `tests/test_cut_quick_check.py::test_the_cut_exemption_lifts_no_episode_but_the_cut_jobs_own`, `tests/test_cut_quick_check.py::test_with_the_operators_own_eth_command_the_cut_takes_todays_path`, `tests/test_cut_quick_check.py::test_with_no_core_state_read_asked_for_the_cut_takes_todays_path`, `tests/test_cut_quick_check.py::test_the_runner_marks_an_unwitnessed_sigterm_cut_as_a_quick_check_candidate`, `tests/test_cut_quick_check.py::test_the_runner_marks_a_cut_after_an_open_debt_as_no_candidate`, `tests/test_cut_quick_check.py::test_the_runner_marks_a_cut_after_an_open_episode_as_no_candidate`, `tests/test_cut_quick_check.py::test_which_command_lines_are_a_chip_reset`, `tests/test_cut_quick_check.py::test_a_chip_reset_in_the_jobs_own_tree_is_found_and_a_sibling_job_is_not`, `tests/test_cut_quick_check.py::test_a_cut_waits_for_the_chip_reset_to_end_and_then_cuts`, `tests/test_cut_quick_check.py::test_a_cut_stops_waiting_at_the_bound_and_kills_as_today`, `tests/test_cut_quick_check.py::test_a_cut_with_no_reset_in_flight_waits_not_at_all`, `tests/test_cut_quick_check.py::test_the_wait_for_a_reset_never_exceeds_sixty_seconds`, `tests/test_cut_quick_check.py::test_the_preempt_watchdog_holds_its_cut_for_a_reset_in_the_jobs_tree`, `tests/test_cut_quick_check.py::test_a_sigterm_cut_with_a_process_dying_from_the_signal_and_a_passing_check_skips_the_reset`, `tests/test_cut_quick_check.py::test_the_same_cut_with_the_core_state_not_proven_keeps_the_reset`, `tests/test_cut_quick_check.py::test_a_cut_that_needed_sigkill_keeps_the_reset_through_the_runner`, `tests/test_cut_quick_check.py::test_a_cut_that_was_resetting_chips_keeps_the_reset_through_the_runner`, `tests/test_cut_quick_check.py::test_a_debt_before_the_cut_takes_no_quick_check_through_the_runner`, `tests/test_cut_quick_check.py::test_a_process_that_died_from_another_signal_is_no_sigterm_cut`, `tests/test_cut_quick_check.py::test_a_witnessed_clean_cut_that_left_a_busy_clock_takes_the_quick_check`, `tests/test_cut_quick_check.py::test_a_busy_clock_cut_passes_the_quick_check_and_releases`, `tests/test_cut_quick_check.py::test_a_declined_cut_check_logs_why`, `tests/test_cut_quick_check.py::test_the_post_kill_holder_rows_name_the_holder`, `tests/test_cut_quick_check.py::test_a_telemetry_reader_holding_the_device_does_not_keep_the_reset`, `tests/test_cut_quick_check.py::test_any_other_holder_after_the_cut_keeps_the_reset`, `tests/test_cut_quick_check.py::test_the_settle_wait_skips_a_telemetry_reader_only_when_asked`, `tests/test_cut_quick_check.py::test_the_gate_ignores_the_telemetry_reader_only_where_the_cut_may_take_the_check`, `tests/test_preemptable.py::test_the_witness_tells_a_death_from_the_sigterm_from_any_other_signal` |
| I77 | `tests/test_job_kill_reset.py::test_a_kill_between_dequeue_and_spawn_cancels_the_job_and_owes_nothing`, `tests/test_job_kill_reset.py::test_a_kill_with_nothing_live_while_the_spawn_is_under_way_is_not_recorded`, `tests/test_job_kill_reset.py::test_a_setup_step_failing_after_the_cancel_does_not_turn_it_into_a_failure`, `tests/test_job_kill_reset.py::test_a_kill_of_a_job_whose_scope_is_up_but_whose_pid_is_not_yet_recorded_still_signals_it`, `tests/test_job_kill_reset.py::test_a_gone_client_whose_job_is_mid_spawn_has_its_kill_repeated_until_the_job_has_a_process`, `tests/test_job_kill_reset.py::test_a_kill_of_a_live_job_still_signals_it_and_owes_the_reset` |
| I68 | `tests/test_job_preflight.py::test_a_root_owned_existing_dir_is_refused_with_its_owner_and_mode`, `tests/test_job_preflight.py::test_a_writable_dir_passes`, `tests/test_job_preflight.py::test_a_missing_dir_with_a_writable_parent_passes_and_is_not_created`, `tests/test_job_preflight.py::test_a_missing_dir_with_an_unwritable_parent_is_refused_naming_the_parent`, `tests/test_job_preflight.py::test_tt_metal_logs_path_overrides_the_workspace`, `tests/test_job_preflight.py::test_a_missing_workspace_is_left_to_the_job_not_called_an_output_dir_problem`, `tests/test_job_preflight.py::test_the_override_is_what_gets_checked`, `tests/test_job_preflight.py::test_the_runner_fails_the_job_at_the_door_and_spawns_nothing`, `tests/test_job_preflight.py::test_the_runner_checks_as_the_privsep_submitter_with_only_its_env`, `tests/test_job_preflight.py::test_a_preflight_that_errors_or_hangs_lets_the_job_through` |
| B-Submission (burst cap) | `tests/test_device_safety.py::test_an_armed_burst_cap_refuses_one_owners_flood_but_not_another`, `tests/test_device_safety.py::test_the_default_off_burst_cap_admits_every_submit`, `tests/test_device_safety.py::test_job_burst_decision_prunes_the_window_and_gates_on_the_cap[2-60.0-recent2-110.0-False-50.0-expect_kept2]` |
| B-Submission (owner derived from the peer uid and the surface) | `tests/test_device_safety.py::test_the_owner_comes_from_the_peer_uid_and_the_surface` |
| B-Submission (blocking run) | `tests/test_server.py::test_a_blocking_job_run_reports_progress_through_the_mcp_layer` |
| B-Queueing (cooldown) | `tests/test_device_safety.py::test_an_armed_cooldown_rests_the_mesh_before_the_next_job`, `tests/test_device_safety.py::test_the_default_off_cooldown_never_delays_a_job`, `tests/test_device_safety.py::test_job_cooldown_remaining_is_only_the_unspent_rest[30.0-100.0-110.0-20.0]` |
| B-Queueing (gate errored → device held) | `tests/test_device_safety.py::test_a_gate_that_errored_holds` |
| B-Queueing (admission error fails closed) | `tests/test_device_safety.py::test_an_admission_check_error_retries_instead_of_dispatching`, `tests/test_device_safety.py::test_three_admission_check_errors_in_a_row_hold_the_device`, `tests/test_device_safety.py::test_a_held_job_stays_held_while_the_admission_check_keeps_erroring`, `tests/test_device_safety.py::test_admission_check_errors_leave_an_open_episode_alone[off_bus]`, `tests/test_device_safety.py::test_admission_check_errors_leave_an_open_episode_alone[job_killed]`, `tests/test_device_safety.py::test_a_job_cancelled_during_admission_retries_never_dispatches` |
| B-Queueing (a cancel that takes the lock before the runner marks the job RUNNING wins; the job never starts) | `tests/test_job_kill_reset.py::test_a_kill_queued_on_the_lock_ahead_of_the_runner_wins` |
| B-Queueing (malformed fsm.json never poisons the gate) | `tests/test_device_safety.py::test_a_malformed_field_on_disk_never_poisons_the_gate` |
| B-Execution (setup error fails the job, not the runner) | `tests/test_device_safety.py::test_a_setup_error_after_running_fails_the_job_not_the_runner` |
| B-Log format | `tests/test_recent_jobs.py::test_recent_jobs_parses_and_limits`, `tests/test_recent_jobs.py::test_the_footer_survives_a_reset_worth_of_gate_output`, `tests/test_recent_jobs.py::test_a_job_printing_status_of_its_own_is_still_unfinished` |
| B-Completion (job log is best effort) | `tests/test_device_safety.py::test_a_full_log_disk_ends_neither_the_job_nor_the_runner`, `tests/test_device_safety.py::test_a_full_log_disk_still_gates_a_failed_job_before_the_next` |
| B-Completion (runner fails closed) | `tests/test_device_safety.py::test_an_error_escaping_job_cleanup_fails_closed` |
| B-Ids/`Job` basics | `tests/test_server.py::TestJob::test_job_status_values`, `tests/test_server.py::TestJob::test_runtime_sec_property`, `tests/test_server.py::TestJob::test_wait_sec_property` |
| Re-adoption scope naming | `tests/test_readopt.py::test_scope_unit_roundtrip`, `tests/test_readopt.py::test_list_active_job_scopes_parses` |
| B-Shutdown (a cancel that lands as a job ends still ends the runner) | `tests/test_aio.py::test_a_cancel_that_lands_as_the_inner_work_ends_is_not_dropped`, `tests/test_aio.py::test_cancel_also_cancels_the_inner_work`, `tests/test_aio.py::test_timeout_cancels_the_inner_work_and_raises_timeout`, `tests/test_aio.py::test_the_broker_tasks_that_shutdown_cancels_use_aio_wait_for`, `tests/test_job_preflight.py::test_a_cancel_that_lands_as_the_preflight_ends_is_not_dropped` |
| I67 (a SIGKILLed holder that lets go within the window is no leftover; one still holding when it ends is; the wait is bounded) | `tests/test_holder_release_wait.py::test_a_holder_that_releases_within_the_window_is_not_a_leftover`, `tests/test_holder_release_wait.py::test_a_holder_still_holding_after_the_window_is_named`, `tests/test_holder_release_wait.py::test_wait_device_released_with_nothing_to_wait_for_scans_nothing`, `tests/test_holder_release_wait.py::test_wait_device_released_returns_once_the_pids_let_go`, `tests/test_holder_release_wait.py::test_wait_device_released_gives_up_at_the_timeout` |
