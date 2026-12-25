<div align="center">

# tt-device-mcp

### Share a Tenstorrent device between developers and AI agents.

[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

</div>

---

## Overview

A Tenstorrent device runs one job at a time. `tt-device-mcp` queues jobs and runs
them in order. Between jobs it checks the device and recovers it if needed, so
every job starts on a healthy device.

## Getting Started

#### Requirements

- Linux with a Tenstorrent device ([tt-kmd](https://github.com/tenstorrent/tt-kmd) installed)
- Python 3.10+
- [tt-smi](https://github.com/tenstorrent/tt-smi) on `PATH`
- for a shared host: `systemd` and `root`

#### Your own box, or a container

```bash
git clone https://github.com/tenstorrent/tt-device-mcp.git
./tt-device-mcp/install.sh
```

A per-user daemon: no root, your jobs only. Pass `--user` to force this on a
host that would otherwise install the broker.

#### A shared host

```bash
git clone https://github.com/tenstorrent/tt-device-mcp.git
sudo ./tt-device-mcp/install.sh
```

One system broker for everyone; jobs run as the user who submitted them. Pass
`--broker` to force this.

Never run a per-user daemon on a host where a system broker already serves the
same device.

## Usage

```bash
tt-device-mcp run "pytest tests/test_foo.py -v"   # queue, wait, stream output
tt-device-mcp run-bg "pytest ..."                 # queue, return now
tt-device-mcp wait 042                            # wait on a background job
tt-device-mcp status                              # running, queued, recent
tt-device-mcp logs -f 042                         # tail a job's logs
tt-device-mcp kill 042                            # kill or cancel your own job
tt-device-mcp watch                               # live status, redraws in place
```

Job ids are three digits, `000`–`999`, reused once nothing live holds one.

### No timeout except on contention

```bash
tt-device-mcp run-bg --no-timeout-except-on-contention -t 600 "python serve.py"
```

`-t` (x) is the job's time limit. While no other job is waiting, the job is never
stopped for time, before or after x. Once x has passed and another job is waiting (or at any time, a job of a higher `--class`),
the job has one minute to see the waiter and end itself; the broker sends it no
signal in that minute. The minute starts at the later of x and the waiting job's
arrival (inside x: the later of the job's start and that arrival). If a job is still waiting when the minute runs out, the broker kills the
job's whole process tree (SIGTERM, then SIGKILL at most 10 s later). The job ends
`preempted`. If the job returns 0, either by ending itself inside the minute or by
handling SIGTERM so that every process exits through its own code with status 0 (read from
the kernel's exit records, past the job wrapper's own `exit 143`; the job then reports exit
code 0), no health check and no reset run before the next job (unless the device was already held or owed a reset for
another reason). A frozen eth core left by such a job is then caught by the next job,
within its runtime or the 300 s silent-hang limit; a fault the health sampler or the output
scan sees still holds the device. If every process of the job exits through its own code on SIGTERM with
another exit status, or one the broker cannot prove (it reads this from the kernel's exit
records, which may need root), the usual fast between-jobs check runs. Otherwise (SIGKILL needed, any process killed by a
signal, or the exits could not be witnessed) the device is reset and passes the full
health check, fabric included, before the waiting job starts. A job that ends itself
inside the minute with exit code 75 (`EX_TEMPFAIL`) ends `handed_back`, not `failed`; it
gets the same checks before the next job as a failed job. If every waiting job
leaves inside the minute, nothing happens and a later one starts a fresh minute. A job
that queues before x waits until x, unless its `--class` is higher.

Status (`tt-device-mcp status`, the job's status, `/health`) shows the job as
`PREEMPTABLE <x>min` while it runs, and `PREEMPTING <s>s`, the seconds left before
the kill, during that minute.

**If you use this option, you must watch the broker** (`tt-device-mcp status` or the
job's status). As soon as a job queues after the limit (a job of a higher `--class`: at any time), shut down
gracefully within one minute or be killed. The MCP/REST field is `no_timeout_except_on_contention`
(its earlier name `preemptable` is still accepted); `--preemptable` is a short alias for
the flag.

### Hung jobs

A running job with no output and no storage IO for 300 s is reaped as `hung`: the broker
kills its whole process tree, resets the device and runs the full health check, fabric
included, before the next job starts. Storage IO by the job's processes (bytes read from
or written to disk) keeps a silent job alive for up to 30 minutes without output; CPU use
never does, since a process spinning on a hung device looks busy. A job that is silent
for long stretches by design can set its own limit, from 60 s to 3600 s:

```bash
tt-device-mcp run-bg --hung-silence 1200 "python convert_weights.py"
```

The MCP/REST field is `hung_silence_sec`. The job's log notes the silence every minute
and says whether storage IO is keeping the job alive.

`tt-device-mcp help` lists the rest: `reset`, `exec`, `smi`, `timezone`,
`lock`/`unlock`.

## MCP clients

The installer wires the user who ran it. Everyone else registers it once:

```bash
claude mcp add tt-device-mcp -s user -- tt-device-mcp   # Claude Code, then restart it
codex mcp add tt-device-mcp -- tt-device-mcp            # Codex
```

**Cursor** (`~/.cursor/mcp.json`), **Pi** (`~/.pi/agent/mcp.json`), and any other client
that reads an `mcpServers` config:

```json
{ "mcpServers": { "tt-device-mcp": { "command": "tt-device-mcp" } } }
```

The same binary is the CLI and the MCP adapter: with a piped stdin it speaks
MCP and finds the broker socket on its own.

To point an agent at the queue, copy [add-to-AGENTS.md](add-to-AGENTS.md) into
your project's `AGENTS.md`.

### Tools

| Tool | Description |
|------|-------------|
| `tt_device_job_run` | Queue and wait |
| `tt_device_job_run_bg` | Queue, return now |
| `tt_device_job_status` | Job status and result |
| `tt_device_job_wait` | Wait for completion |
| `tt_device_job_logs` | Job logs |
| `tt_device_job_kill` | Kill or cancel a job |
| `tt_device_queue_status` | Running and queued jobs |
| `tt_device_exec` | Run a command directly (`tt-smi`, etc.) |
| `tt_device_reset` | Reset the device; refuses while a job runs or another user holds it |
| `tt_device_recent_jobs` | Recent job history |

## How it works

Every submission enters one queue. The runner takes one job at a time.

Before a job starts, the broker checks that the job's user can write the
dirs tt-metal will write (`generated/` and its subdirs), and fails the job at
once if not.

Between jobs a gate probes the device (chip count, ARC heartbeat, ethernet
links, fabric traffic). If the device is unfit, the gate holds the queue and
climbs a reset ladder until the device recovers. It never resets while another
user's process holds the device.

Which rungs of the ladder a host gets depends on what the broker can run there;
it logs them at startup.

`specs/` states the rules in full, and the tests check the code against them.
Start with [00-overview](specs/00-overview.md).

## Configuration

Environment variables set paths, timeouts, and health thresholds. The full index
is in [06-state-paths](specs/06-state-paths.md).

The power-cycle cooldown also counts cycles that did not reboot the host (for example a BMC power
cycle). An out-of-band tool can append them to `power_cycle_history.jsonl` in the broker's state dir
(`/var/lib/tt-device-broker/`), one JSON object per line: `{"at_epoch": <seconds>, "cause": "<text>"}`.
`TT_DEVICE_MCP_POWER_CYCLE_HISTORY_FILE` names another file. A missing file or a malformed line is
ignored.

If other workloads share the host, an automatic power cycle cuts them too. The
full reset ladder runs first. The cycle itself comes after a clean OS shutdown,
with the reason in `TT_DEVICE_MCP_POWER_CYCLE_REASON`; if that cannot start,
nothing fires and the device stays held (spec 04 I88).

### Updates on a busy box

When a job ends on its own and the updater has an update ready (it deferred only for a busy box), the
broker starts the update lap at once and holds the next dispatch while it runs, at most
`TTDEV_UPDATE_JOB_END_HOLD_SEC` seconds (default 90; `0` turns it off). Queued jobs stay queued and run
after the update's restart; a running job is never ended. Spec 01 I74. A box that gives the updater a window
(`TTDEV_UPDATE_WINDOW_FILE`) can set `TTDEV_UPDATE_WINDOW_ONLY=1` so that it installs only while that
file is root's and under 60 minutes old; outside it no update runs and no job end is held. Spec 08 I24.

## Reading chip state from other tools

A read of a chip's sysfs telemetry (`/sys/class/tenstorrent/*/tt_*`) is a PCIe
read of the chip. On a chip that has left the bus, hung, or is being reset, it
can stall a CPU core, and many such reads can take the host down. Tools that
poll those files should check the broker's published chip state first:
`/run/tt-device-broker/chip-state.json` (world-readable, replaced atomically).

```json
{"version": 1, "pid": 1234, "recovering": false, "lost": ["7"],
 "chips": {"0": {"lost": false, "recovering": false},
           "7": {"lost": true, "recovering": false,
                 "lost_since": "2026-01-01T12:00:00", "lost_reason": "..."}}}
```

- Do not read a chip whose `lost` or `recovering` is true. While the top-level
  `recovering` is true, a reset owns every chip: read none of them.
- Trust the file only while the process `pid` is alive; a stale file from a
  stopped broker says nothing about the chips now.
- The same fields are on `/health` (`lost_chips`, `recovering`,
  `resetting_chips`).

## Power-cycle warning for other users

When the broker's resets cannot heal a chip, or a whole tray drops off the bus,
its last step is a power cycle of the whole host. Before that can happen, the
broker writes `/run/tt-device-broker/power-cycle-pending.json` (world-readable,
replaced atomically), so other users of the box can save their work:

```json
{"version": 1, "state": "possible", "fault_class": "partial_offbus",
 "chips": [{"index": 0, "bdf": "0000:01:00.0"}],
 "reason": "last-chance ladder before the power cycle",
 "hold_since": "2026-01-01T12:00:00-08:00",
 "earliest_cycle_at": "2026-01-01T12:10:05-08:00",
 "updated_at": "2026-01-01T12:10:05-08:00"}
```

- `state` is `possible` while the broker runs a step that can end in a power
  cycle, and `requested` once it has asked for the cycle.
- No file means no cycle is pending. The broker removes it when the device is
  healthy again, systemd removes it when the broker stops, and `/run` is empty
  after a reboot.
- `fault_class` is what the broker saw: `whole_tray`, `all_off`,
  `tray_partial`, `partial_offbus`, `present_mesh` (no chip off the bus) or
  `unknown`. `chips` lists the chips off the bus; `bdf` is empty when the PCI
  address is not known.
- `earliest_cycle_at` is the time of the write: the cycle can follow at once.
- The file is a warning only. The broker never waits on it.

When the cycle starts, the broker logs why in one line, for example:

```
POWER CYCLE TRIGGER (unit tt-device-mcp-power-cycle-fallback-1767297005): class=partial_offbus chips=[0 (0000:01:00.0)] reason=idle escalation: 1/32 chip(s) off the bus after the reset ladder hold=2026-01-01T12:00:00
```

Find it with `journalctl -u tt-device-broker | grep 'POWER CYCLE TRIGGER'`.

## Slurm

The health gate is also reachable from outside the queue, as two root-only REST
calls over the broker's unix socket: `pre-step` (read-only; exits 0 if the
device is fit and free) and `post-step` (reclaims the allocation's leftover
processes, runs the full gate; exits 0 iff the device ends fit).

```
Prolog=/opt/tt-device-broker/slurm/prolog.sh
Epilog=/opt/tt-device-broker/slurm/epilog.sh
```

See [deploy/README.md](deploy/README.md) for the timeout arithmetic
(`PrologEpilogTimeout` vs. the steps' own deadlines).

## Troubleshooting

**A job is queued and nothing runs.**

- `tt-device-mcp status` names the running job and its owner.
- A held queue means the gate found the device unfit. The daemon log has the
  evidence.

**The device is hung.**

- `tt-device-mcp reset`. It scans for processes holding the device first, and
  refuses if another user is on it. It also refuses while a broker job is
  running, since a reset would kill it. Wait for the job, kill your own job
  first, or pass `--force` (the job it stops is logged).
- Never run `tt-smi -r` by hand while the broker is up.

**`pytest` cannot open the device.**

- A shared host can lock direct device access with `TTDEV_LOCK=1` at install,
  and require users to go through `tt-device-mcp run`.
- Under the lock a job keeps its submitter's groups. A container the job starts needs
  `--group-add` for any group it must keep.
- Hosts are unlocked by default and stay cooperative. A direct run works, and
  collides with whatever the queue is running.

**A job failed at once with "tt-metal output dir not writable".**

- tt-metal writes under `generated/` in the job's working directory, or under
  `$TT_METAL_LOGS_PATH`. A run as root there leaves it root-owned, and the
  broker refuses jobs that could not write it rather than let them fail later.
- The error names each path, its owner and mode. Give the dirs back to your
  user, move them aside, or set `TT_METAL_LOGS_PATH` in the job's env file.

**A job died with no output.**

- Check whether something else touched the device. A run started outside the
  queue is the usual cause.

## Development

```bash
git clone https://github.com/tenstorrent/tt-device-mcp.git && cd tt-device-mcp
pip install -e ".[dev]"
pytest -v                       # no device required
```

The suite needs no device, and must stay that way. See
[CONTRIBUTING.md](CONTRIBUTING.md).

The daemon does not run from your checkout. It runs from its own install, so
editing the code changes nothing until you reinstall:

```bash
./install.sh                    # your own box
sudo ./install.sh               # shared host
```

Then restart any open Claude or Cursor session, since the reinstall replaces the
binary they are running.

## Contributing

Report bugs through
[GitHub Issues](https://github.com/tenstorrent/tt-device-mcp/issues), and send
changes as pull requests.

A change in behavior starts with a spec change. [CONTRIBUTING.md](CONTRIBUTING.md)
has the workflow, and [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) applies.

## License

[Apache 2.0](LICENSE), except where noted otherwise. Documentation and images
are licensed under [CC BY 4.0](LICENSE-DOCS).

[LICENSE_understanding.txt](LICENSE_understanding.txt) states what the license
does and does not cover for Tenstorrent hardware, models, and IP.
