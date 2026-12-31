#!/usr/bin/env bash
# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Keep the broker current by tracking a branch of this project's own public
# repository. Invoked once a minute from the reconcile timer. Config in
# /etc/default/tt-device-broker:
#
#   TTDEV_AUTOUPDATE=1                 # master switch
#   TTDEV_BRANCH=<branch>              # branch to track (main in prod)
#   TTDEV_VENV=/path/to/broker/venv    # venv we pip-install into
#   TTDEV_MIN_APPLY_INTERVAL_SEC=1800  # optional: min seconds between applies (default 1800; 0 = off)
#   TTDEV_UPDATE_IDLE_CMD='<command>'  # optional: exit 0 = the preemptable job's holder is idle (see Idle-only)
#   TTDEV_UPDATE_WINDOW_FILE=/path     # optional: while this file exists, an update may end a warm worker (see Idle-only)
#   TTDEV_UPDATE_WINDOW_ONLY=1         # optional, needs the window file: install only while it is fresh and root's (see Idle-only)
#
# A new sha also waits for its branch to go quiet (600 s) or for the oldest unapplied sha to
# have waited 3600 s, whichever comes first (spec 08 I21, burst coalescing). Code defaults.
#
# THE SOURCE IS NOT CONFIGURABLE (spec 08 I16). It is the constant below, and the only
# lever an operator has is which branch of it to track. That is what keeps this path
# credential-free by construction rather than by convention: a source that can be set can
# be set to a private repository, and a private source needs a credential — a key for root
# to hold, or somebody else's to borrow. There is none here, and no way to configure the
# need for one back into existence.
#
# So root fetches the public repo itself, into a root-owned clone: code that is about to be
# installed as root has no business sitting anywhere else on the way in.
#
# The one other source is also fixed in code: a bare repository at "$ROOT/mirror.git", used
# instead of the public repo when root alone can have filled it (it and $ROOT are real
# directories owned by root, writable by no group or other user, and the mirror is bare). An
# operator who fills it does so as root, e.g. `git push --receive-pack='sudo -n git receive-pack'`
# over ssh; root reads it as a local file, so no credential lands on the box either way.
#
# Idle-only: an update applies at an idle moment and never otherwise. It never interrupts an
# in-flight device op, and it never takes the dispatch hold, drains, preempts or restarts the broker
# while a non-preemptable job runs (a child, a job scope or a device holder), any job is queued (but
# for a job the broker itself holds back at a job end, below), or
# a running preemptable job's holder does not say it is idle (spec 08 I24). The holder says so through
# an optional command, TTDEV_UPDATE_IDLE_CMD in /etc/default/tt-device-broker: run as root through
# bash with a 15 s limit, exit 0 = no work in flight and nothing holds the box; any other exit, a
# timeout, or no command set = busy. A busy lap logs `decision=deferred reason=busy` and which test
# said so, and does nothing else, so a live job never feels the updater; the next lap looks again,
# and no time bound forces an apply on a busy box. A running job is handed over only inside a window
# its owner gives (TTDEV_UPDATE_WINDOW_FILE), and the idle command still gates it (spec 08 I24).
# With TTDEV_UPDATE_WINDOW_ONLY=1 the window counts only while its file is a regular file owned by root and
# under 60 minutes old, and it gates every install: an idle box, a job-end lap, a retry, a broken broker's
# early apply and a rollback too. Outside the window the lap defers (`outside the owner's update window`), takes no hold and
# removes $ROOT/update-ready, so the broker starts no job-end hold either; inside it the idle command,
# when set, is asked on an idle box as well. Unset, the rules are as before. Only
# on an idle box does the lap hold dispatch
# (spec 08 I18: the broker starts no queued job while the hold names a live pid, so a job queued
# behind the restart waits, persisted, for the new broker), and it counts again under that hold (with the
# window-only setting it checks the window and asks the idle command again too): a job that appeared in
# between, or a window that closed, releases the hold at once and defers. A preemptable job that is idle is then handed over by the broker's own preempt.
# A box whose worker resubmits seconds after every job end is never idle at a timer lap, so the broker
# starts this lap itself at a natural job end while an update is ready (a busy deferral writes
# $ROOT/update-ready), and holds dispatch for a bounded time (spec 01 I74), marking that in $HOLD's
# directory as update-job-end-hold. A job queued under a live mark is not busy: it stays queued,
# persisted, and the new broker runs it (spec 08 I33).
set -u

[ -r /etc/default/tt-device-broker ] && . /etc/default/tt-device-broker
[ "${TTDEV_AUTOUPDATE:-0}" = "1" ] || exit 0

# The one and only update source. Deliberately a literal and not read from config —
# see the header. Changing it is a code change, reviewed and shipped like any other.
readonly REPO="https://github.com/tenstorrent/tt-device-mcp.git"

BR="${TTDEV_BRANCH:-}"; VENV="${TTDEV_VENV:-}"; ROOT="${TTDEV_ROOT:-}"
[ -n "$BR" ] && [ -n "$VENV" ] && [ -n "$ROOT" ] || exit 0

# The clone lives under the broker's own root, 0700 and root-owned, never in a user's
# home: what lands here is installed as root on the next lap, so anywhere an
# unprivileged user could write to it would be a way to choose what root installs.
CLONE="$ROOT/src"
STATE="$ROOT/installed.sha"
# The sha that has passed every gate and waits only for an idle moment (spec 08 I33). Written by a
# busy deferral, so the broker holds dispatch at a job end only for an update a lap could install; gone
# when a gate defers again, when the sha is installed and when it is current.
READY="$ROOT/update-ready"
# Pinned to the version validated on hardware (40 active-eth cores, 0.5s read).
ETH_EXALENS_VERSION="0.3.20"

# Serialize: two pip installs racing into the same venv leave a dist-info with no
# RECORD, which pip can then never uninstall — auto-update stays wedged forever.
# The timer fires every 60s and an admin may run this by hand, so overlap is real.
exec 9>"$ROOT/.autoupdate.lock"
flock -n 9 || { echo "autoupdate: another run holds the lock; skipping" >&2; exit 0; }

# The serving owner's window (spec 08 I24): open while TTDEV_UPDATE_WINDOW_FILE exists. Opt-in with
# TTDEV_UPDATE_WINDOW_ONLY=1: nothing installs outside the window, and the file must also be fresh (below).
# With the setting on and no window file named, the window is always closed.
WINDOW_FILE="${TTDEV_UPDATE_WINDOW_FILE:-}"
WINDOW_ONLY="${TTDEV_UPDATE_WINDOW_ONLY:-0}"
if [ "$WINDOW_ONLY" = "1" ] && [ -z "$WINDOW_FILE" ]; then
    echo "autoupdate: TTDEV_UPDATE_WINDOW_ONLY=1 needs TTDEV_UPDATE_WINDOW_FILE; no update installs until it is set" >&2
fi
# A regular file (no link) owned by root, last touched under 60 minutes ago and not in the future; anything
# that cannot be read is no. The same function is in install-fabric-validator.sh.
window_file_fresh() {  # <file> [<max age, s>]
    local kind uid mtime now
    IFS='|' read -r kind uid mtime < <(LC_ALL=C stat -c '%F|%u|%Y' -- "$1" 2>/dev/null) || return 1
    [[ $kind == regular* ]] && [ "$uid" = 0 ] && [[ $mtime =~ ^[0-9]+$ ]] || return 1
    printf -v now '%(%s)T' -1
    [ "$mtime" -le "$now" ] && [ $(( now - mtime )) -lt "${2:-3600}" ]
}
# Until the install starts, the last 10 minutes do not count: a window that ran out between the install and the
# restart would leave the old broker on the new code. From the install on, the full 60 minutes do.
WINDOW_MAX_AGE=3000
window_open() {
    [ -n "$WINDOW_FILE" ] || return 1
    if [ "$WINDOW_ONLY" = "1" ]; then window_file_fresh "$WINDOW_FILE" "$WINDOW_MAX_AGE"; else [ -e "$WINDOW_FILE" ]; fi
}
# True when the setting is on and the window is closed: the lap may not install now.
outside_window() { [ "$WINDOW_ONLY" = "1" ] && ! window_open; }
# Outside a window-only window nothing is ready to install: drop a marker an earlier lap left, so the
# broker holds no job end for it (spec 08 I33).
if outside_window && [ -e "$READY" ]; then rm -f "$READY" 2>/dev/null || true; fi
# The dispatch hold's path, set here because the idle command's scratch file sits beside it.
HOLD=/run/tt-device-broker/dispatch-hold
# The optional TTDEV_UPDATE_IDLE_CMD (spec 08 I24): run as root through bash, with a 15 s limit, once a
# preemptable job runs (with the window-only setting also on an idle box and before the install's last
# look). Exit 0 says its holder has no work in flight and nothing holds the box. Any other exit, a
# timeout, or no command set, says busy: the safe default.
IDLE_CMD="${TTDEV_UPDATE_IDLE_CMD:-}"
IDLE_CMD_TIMEOUT=15
# The first line of the command's stdout, printable characters only and at most 200, is kept in
# $idle_verdict and logged with the lap's decision, so the log says why the holder said busy or idle.
idle_verdict=""
idle_cmd_says_idle() {  # sets $idle_why when it does not, and $idle_verdict from its output
    local rc=0 out="${HOLD}.idle.$$"
    idle_verdict=""
    [ -n "$IDLE_CMD" ] || { idle_why="no idle command is set"; return 1; }
    timeout -k 2 "$IDLE_CMD_TIMEOUT" bash -c "$IDLE_CMD" >"$out" 2>/dev/null </dev/null || rc=$?
    { IFS= read -r idle_verdict || :; } 2>/dev/null < "$out"
    rm -f "$out" 2>/dev/null || true
    idle_verdict="$(printf '%s' "$idle_verdict" | tr -cd '[:print:]')"
    idle_verdict="${idle_verdict:0:200}"
    case "$rc" in
        0) return 0 ;;
        124|137) idle_why="the idle command timed out after ${IDLE_CMD_TIMEOUT}s" ;;
        *) idle_why="the idle command exited $rc" ;;
    esac
    return 1
}

# The clock: whole seconds since the epoch, into the variable named $1, by the shell itself (a
# lap reads it at each decision). Every time a lap decides on comes from here, so it is the one
# seam a test replaces; defined after the config is sourced, so nothing on a box can.
au_now() { printf -v "$1" '%(%s)T' -1; }
# A command's stdout, less its trailing newlines, into the variable named $1, and its exit status:
# `au_cap v cmd args` is `v="$(cmd args)"`, the same one process for a command. The second seam a
# test replaces: its stand-ins for systemd, pgrep and curl are shell functions; captured without a
# subshell, they cost the suite no process.
au_cap() { local _au_o _au_rc=0; _au_o="$("${@:2}")" || _au_rc=$?; printf -v "$1" '%s' "$_au_o"; return "$_au_rc"; }
# Epoch seconds $2 as local time, the way the decision log writes it, into the variable named $1.
au_time() { printf -v "$1" '%(%Y-%m-%dT%H:%M:%S%z)T' "$2"; }
# The uid that must own the local mirror and $ROOT, into the variable named $1: root's. The seam a
# test replaces with its own uid, so the mirror checks run unprivileged.
au_root_uid() { printf -v "$1" '%s' 0; }

# Decision log (spec 08 I22). Every lap that has an update to make records what it decided
# (deferred, applied, failed), when, and from which sha to which, in the broker's log dir and
# the journal under a stable tag. The stderr lines above and below land in the reconcile unit's
# journal, which may not survive a reboot; this file does, so an operator can match a broker
# restart (and the startup pass after it) to the update that caused it. Kept to about 1 MiB.
AU_LOG="${TTDEV_LOG_DIR:-/var/log/tt-device-broker}/autoupdate.log"
au_logged=0
au_log() {  # <decision> <reason>
    local line t size
    au_now t; au_time line "$t"
    line="$line decision=$1 branch=$BR old=${installed_sha:-none} new=$remote_sha reason=$2"
    au_logged=1
    logger -t tt-device-autoupdate -- "$line" 2>/dev/null || true
    {
        [ -d "${AU_LOG%/*}" ] || mkdir -p "${AU_LOG%/*}"
        au_cap size stat -c %s "$AU_LOG" 2>/dev/null || size=0
        if [ "$size" -ge 1048576 ]; then
            mv -f "$AU_LOG" "$AU_LOG.1"
        fi
        echo "$line" >> "$AU_LOG"
    } 2>/dev/null || true
}

# The source this lap (I16): the local mirror when root alone can have filled it, else the public repo.
# Nothing falls back from one to the other within a lap: a mirror that cannot be read is reported like
# an unreachable repo, so a box never quietly fetches from a source other than the one it named.
MIRROR="$ROOT/mirror.git"
# Whether "$MIRROR" is one root alone can have filled: it and $ROOT real directories, not links, owned
# by root, writable by no group or other user, and the mirror a bare repository. A box with no mirror
# pays one test and no process.
mirror_ok() {
    local d out uid mode root_uid
    [ -d "$MIRROR" ] || return 1
    au_root_uid root_uid
    for d in "$ROOT" "$MIRROR"; do
        [ -d "$d" ] && [ ! -L "$d" ] || return 1
    done
    au_cap out stat -c '%u %a' -- "$ROOT" "$MIRROR" 2>/dev/null || return 1
    [ "${out//[!$'\n']/}" = $'\n' ] || return 1
    while read -r uid mode; do
        [ "$uid" = "$root_uid" ] && [[ $mode =~ ^[0-7]+$ ]] && (( (8#$mode & 8#022) == 0 )) || return 1
    done <<< "$out"
    au_cap out env GIT_TERMINAL_PROMPT=0 GIT_ASKPASS=true git -C "$MIRROR" rev-parse --is-bare-repository 2>/dev/null \
        && [ "$out" = true ]
}
src="$REPO"
if mirror_ok; then src="file://$MIRROR"; fi
src_desc="$src ($BR)"

# A source that fails stays failing for minutes or days, and a lap runs every minute: each no-op lap
# below says why on the first lap of an outage only. The marker holds when it began and what failed;
# a different failure is a new line, and the first good fetch says how long it lasted.
DOWN="$ROOT/.source-unreachable"
src_down() {  # <what>: print it, unless this outage already did
    local t was="" since=""
    { read -r since was < "$DOWN"; } 2>/dev/null || true
    [ "$was" = "$1" ] && return 0
    au_now t
    echo "${since:-$t} $1" > "$DOWN" 2>/dev/null || true
    echo "autoupdate: $1" >&2
}

# Fetch as root, from that source. Every failure below is a no-op lap that says why: a host that cannot
# reach the network, or a branch nobody has pushed, is a thing to report and retry next minute, not a
# reason to install anything.
#
# Credentials are refused explicitly, not merely unavailable. Neither source needs one, so a fetch
# that wants a username is a fetch aimed somewhere it should not be — a URL that has changed
# under us, or a host carrying a credential helper someone configured for other work. Under
# systemd there is no terminal for git to prompt on, so it would fail anyway, but only by
# accident of having no tty; these two say so on purpose, and keep a stored credential from
# quietly making the fetch succeed.
clone="$CLONE"; remote_sha=""
if [ ! -d "$CLONE/.git" ]; then
    # A leftover that is not a repository (an interrupted first clone) would fail every lap
    # forever, because git will not clone into a non-empty directory.
    rm -rf "$CLONE" 2>/dev/null || true
    # umask in the subshell so the tree is 0700 from creation, never briefly world-readable.
    ( umask 077 && GIT_TERMINAL_PROMPT=0 GIT_ASKPASS=true git clone -q -b "$BR" "$src" "$CLONE" ) \
        || { src_down "cannot clone $src ($BR)"; rm -rf "$CLONE" 2>/dev/null; exit 0; }
else
    # The clone follows the source: origin is pointed at this lap's choice before the fetch, both ways.
    origin=""
    au_cap origin env GIT_TERMINAL_PROMPT=0 GIT_ASKPASS=true git -C "$CLONE" config --get remote.origin.url 2>/dev/null
    if [ "$origin" != "$src" ]; then
        GIT_TERMINAL_PROMPT=0 GIT_ASKPASS=true git -C "$CLONE" remote set-url origin "$src" \
            || { src_down "cannot point the clone at $src"; exit 0; }
        echo "autoupdate: source ${origin:-none} -> $src" >&2
        # Not a decision about this lap's update: a failed apply later in the lap still logs its own.
        au_log source "origin ${origin:-none} -> $src"; au_logged=0
    fi
fi
GIT_TERMINAL_PROMPT=0 GIT_ASKPASS=true git -C "$CLONE" fetch -q origin "$BR" \
    || { src_down "cannot reach $src"; exit 0; }
# --verify -q, because a bare `rev-parse <missing ref>` echoes its own argument to stdout
# and exits non-zero, which a plain non-empty test would take for a sha.
remote_sha="$(git -C "$CLONE" rev-parse --verify -q "refs/remotes/origin/$BR" || true)"
[ -n "$remote_sha" ] \
    || { src_down "$src has no branch $BR"; exit 0; }
if [ -e "$DOWN" ]; then
    since=""; { read -r since was < "$DOWN"; } 2>/dev/null || true
    au_now now
    case "$since" in ''|*[!0-9]*) since=$now ;; esac
    echo "autoupdate: $src reachable again after $(( now - since ))s" >&2
    rm -f "$DOWN" 2>/dev/null || true
fi

# Read as $(cat) would, without a process: the whole file, less its trailing newlines.
installed_sha=""; { IFS= read -r -d '' installed_sha < "$STATE"; } 2>/dev/null
while [ "${installed_sha%$'\n'}" != "$installed_sha" ]; do installed_sha="${installed_sha%$'\n'}"; done

# Rollback of a build whose start check failed (spec 08 I34). The broker, after an update restart onto a
# device that was healthy with every chip on the bus, holds the device and writes the failing sha to
# rollback-request instead of resetting anything (spec 03 I129). This lap then reinstalls the build that ran
# before (previous.sha, written by every restarting apply) and restarts onto it: that build's own start check
# decides the release (spec 03 I4/I11). The failing head is remembered in bad-head, so the branch's own tip
# is not applied again until the branch moves past it. The coalescing, the rate limit, the recovery deferral,
# and the queued-job bar do not wait for this lap: the device is held and nothing runs on it. The device-op
# bar, a running job, a window-only box's window (spec 08 I24) and the last look before the restart still do.
ROLLBACK_REQUEST="$ROOT/rollback-request"
PREVIOUS_SHA="$ROOT/previous.sha"
BAD_HEAD="$ROOT/bad-head"
rollback=0
bad_sha=""; { read -r bad_sha < "$BAD_HEAD"; } 2>/dev/null || true
if [ -n "$bad_sha" ] && [ "$bad_sha" != "$remote_sha" ]; then
    rm -f "$BAD_HEAD" 2>/dev/null || true   # the branch moved past the bad head
    bad_sha=""
fi
if [ -e "$ROLLBACK_REQUEST" ]; then
    rb_bad=""; { read -r rb_bad < "$ROLLBACK_REQUEST"; } 2>/dev/null || true
    prev_sha=""; { read -r prev_sha < "$PREVIOUS_SHA"; } 2>/dev/null || true
    if [ "$rb_bad" != "$installed_sha" ] || [ -z "$rb_bad" ]; then
        rm -f "$ROLLBACK_REQUEST" 2>/dev/null || true   # not about the build that is installed now
    elif [ -z "$prev_sha" ] || [ "$prev_sha" = "$installed_sha" ] || [[ "$prev_sha" == *[!0-9a-f]* ]] \
            || ! git -C "$CLONE" cat-file -e "${prev_sha}^{commit}" 2>/dev/null; then
        rm -f "$ROLLBACK_REQUEST" 2>/dev/null || true
        echo "autoupdate: rollback of ${rb_bad:0:9} requested but no usable previous build is recorded; the device stays held" >&2
        au_log failed "rollback of ${rb_bad:0:9} requested, no usable previous build recorded"
    else
        rollback=1
        bad_sha="$rb_bad"
        remote_sha="$prev_sha"
        echo "autoupdate: rolling back ${rb_bad:0:9} -> ${prev_sha:0:9}: the broker's start check failed on a healthy device" >&2
    fi
fi
# Whether the venv has another tt-smi than the box's TTDEV_TT_SMI_PINNED asks for (spec 08 I36): then a lap at the
# installed sha is not current, and it applies through every gate below like an update. TT_SMI_PENDING: an install
# that swapped the tt-smi has not reached its restart.
TT_SMI_PENDING="$ROOT/tt-smi.pending"
tt_smi_differs() {
    [ -e "$TT_SMI_PENDING" ] && return 0
    [ -r "${CLONE:-}/deploy/tt-smi-pin.sh" ] || return 1
    . "$CLONE/deploy/tt-smi-pin.sh"
    ! tt_smi_current "$VENV"
}
tt_smi_stale=""
if [ "$rollback" = 0 ] && tt_smi_differs; then tt_smi_stale="TTDEV_TT_SMI_PINNED=${TTDEV_TT_SMI_PINNED:-1} asks for another tt-smi than the installed one"; fi
if [ "$rollback" = 0 ] && [ -n "$bad_sha" ] && [ -n "$tt_smi_stale" ]; then
    remote_sha="$installed_sha"   # the build stays; only its tt-smi changes
elif [ "$rollback" = 0 ] && [ -n "$bad_sha" ]; then
    echo "autoupdate: head ${remote_sha:0:9} failed its start check and was rolled back; waiting for the branch to move past it" >&2
    exit 0
fi
# A recorded validator wait that no lap will finish (spec 08 I35): its build is stopped, the validator timer that
# the build start stopped runs again, and the record goes.
validator_abandon() {
    local k=""
    read -r k _ < "$ROOT/validator.defer" 2>/dev/null || true
    rm -f "$ROOT/validator.defer" 2>/dev/null || true
    [[ "$k" =~ ^[0-9a-f-]+$ ]] || return 0
    systemctl stop "tt-device-fabric-validator-$k.service" 2>/dev/null || true
    systemctl start tt-device-fabric-validator.timer 2>/dev/null || true
}
# Already current. A coalescing record (I21, below) belongs to an unapplied sha: with none left, it goes.
# Tested first: the rm is the only process an idle lap would start.
if [ "$installed_sha" = "$remote_sha" ] && [ -z "${tt_smi_stale:-}" ]; then
    if [ -e "$ROOT/pending-head" ] || [ -L "$ROOT/pending-head" ]; then rm -f "$ROOT/pending-head" 2>/dev/null; fi
    if [ -e "$READY" ]; then rm -f "$READY" 2>/dev/null; fi
    if [ -e "$ROOT/validator.defer" ]; then validator_abandon; fi
    exit 0
fi

echo "autoupdate: $BR ${installed_sha:0:9} -> ${remote_sha:0:9} via $src_desc" >&2

# Apply rate limit (spec 08 I21), ON by default (1800 s). Every apply but a docs/tests/CI-only one
# (I29, below) restarts the broker, and every start runs the full startup check, fabric traffic
# pass included (spec 03 I4) -- a burst of pushes is a burst of restarts and fabric passes, each
# holding the queue. A new sha waits until
# TTDEV_MIN_APPLY_INTERVAL_SEC (0 = off) has passed since the last apply, so the burst becomes one
# restart onto its newest sha.
# Checked before the device-op bar and the dispatch hold: a lap that will not apply holds nothing.
# Only the timing of an apply moves; the startup check after it is never skipped or shortened.
# The stamp is written just before the restart, so a failed apply retries on the next lap.
# The limit is for a healthy broker only: a broker that is not running, restarts itself, holds the
# device or fails its health check may be broken by the last apply, and the next sha may be its
# fix, so it applies at once (broker_broken below). A broker still in its startup check is booting,
# not broken, and stays limited, for a bounded time. Escape by hand: rm "$ROOT/last-apply" (the
# config file sourced above wins over an env override on the command line).
LAST_APPLY="$ROOT/last-apply"
LAST_APPLY_NRESTARTS="$ROOT/last-apply-nrestarts"
MIN_APPLY="${TTDEV_MIN_APPLY_INTERVAL_SEC:-1800}"
# Every start opens RECOVERING(startup_unverified) and holds the device until the startup check
# passes: the hugepage wait (STARTUP_HUGEPAGES_WAIT_SEC, 120 s, spec 03 I33) and then one full gate
# pass with its fabric check (436 s at most, spec 04 reset duration bound). That is a broker
# booting, not a broken one, so it stays limited for STARTUP_BOUND from the last apply: 120 + 436
# s plus 44 s for the restart itself. Past the bound it counts as broken. A failed startup check
# names its fault in fsm_why (and a dirty episode is held as one), so it is broken at once.
STARTUP_BOUND=600
# Why the broker is not a healthy one to rate-limit, or nothing; $1 is the seconds since the last
# apply. Not active (failed, activating, inactive); systemd restarted it since the last apply
# (NRestarts grew past the count saved right after that apply's restart: a crash loop); /health
# silent; or an FSM that is recovering/down or holds the device, unless that is the startup check
# above, within STARTUP_BOUND, held for nothing but that check.
broker_broken() {
    local st n base h age="${1:-0}" re rest
    broken=""
    au_cap st systemctl is-active tt-device-broker 2>/dev/null
    if [ "$st" != active ]; then broken="is ${st:-unknown}, not active"; return; fi
    au_cap n systemctl show tt-device-broker -p NRestarts --value 2>/dev/null
    base=""; { read -r base < "$LAST_APPLY_NRESTARTS"; } 2>/dev/null || true
    case "$n" in ''|*[!0-9]*) n=0 ;; esac
    case "$base" in ''|*[!0-9]*) base=0 ;; esac
    if [ $(( 10#$n )) -gt $(( 10#$base )) ]; then
        broken="restarted itself since the last apply (NRestarts $(( 10#$base )) -> $(( 10#$n )))"; return
    fi
    au_cap h curl -s --max-time 5 --unix-socket /run/tt-device-broker/broker.sock http://localhost/health 2>/dev/null
    if [ -z "$h" ]; then broken="does not answer /health"; return; fi
    # The shell's own ERE matching, where a `printf | grep -E` per question cost two processes. None
    # of these patterns can match across a newline, so the whole answer reads as grep reads its lines.
    local recovering='"fsm_state": *"recovering"' unverified='"fsm_why": *"startup_unverified"'
    local held='"held": *true' booting='"held_reason": *"device unverified: ' bad='"fsm_state": *"(recovering|down)"'
    if [[ $h =~ $recovering ]] && [[ $h =~ $unverified ]]; then
        if [ "$age" -gt "$STARTUP_BOUND" ]; then
            broken="is still in its startup check ${age}s after the last apply (bound ${STARTUP_BOUND}s)"; return
        fi
        if ! [[ $h =~ $held ]] || [[ $h =~ $booting ]]; then
            return   # booting: the startup check is running
        fi
    fi
    if [[ $h =~ $held ]]; then broken="holds the device"; return; fi
    if [[ $h =~ $bad ]]; then
        # Every state named, one per line, as `grep -Eo` lists them.
        re='"fsm_state": *"([a-z]*)"'; rest="$h"; st=""
        while [[ $rest =~ $re ]]; do
            st="${st:+$st$'\n'}${BASH_REMATCH[1]}"
            rest="${rest#*"${BASH_REMATCH[0]}"}"
        done
        broken="fails its health check (fsm $st)"
    fi
}
# Burst coalescing (spec 08 I21). The interval above paces restarts but not bursts: a branch that
# moves every few minutes for hours finds a new sha each time the interval ends, so every box
# restarts (and runs its full startup check, fabric included) once per interval for the whole
# burst. So a new sha also waits for the branch to go quiet: it applies once the head has stayed
# the same for APPLY_QUIET, or once the oldest sha not yet applied has waited APPLY_BOUND,
# whichever comes first. A lone push waits APPLY_QUIET; a burst becomes one restart per
# APPLY_BOUND at most, then one onto its last sha APPLY_QUIET after it ends. The interval, the
# gates below and the startup check after the restart are unchanged; a broken broker (I21's
# reasons) applies at once. Every lap records the head it saw before any gate can exit, so a sha
# seen while the interval or another gate defers still counts its time. The record is
# "<first_seen> <sha> <sha_seen>" in $ROOT/pending-head, removed by an apply and when the branch
# is back at the installed sha; a missing, bad or future time counts from now.
# Defaults: 600 s quiet sits above the gap between merges in a landing burst (a few minutes), so
# a burst is one apply, and adds 10 min to a lone fix; 3600 s bound is twice the interval, so a
# continuous burst restarts at most once an hour, and no sha waits longer than that plus a lap and
# the idle wait (the interval counts from the last apply, before the first sha was seen, so it ends
# within the bound). TTDEV_APPLY_QUIET_SEC=0 turns coalescing off.
# Stagger (spec 08 I31): boxes that follow one branch see a push within a lap of each other, so
# without it they all restart (and run the startup check with fabric) at the same minute. Each box
# adds its own fixed delay to both deadlines: a hash of its hostname into [0, APPLY_STAGGER). The
# same host always gets the same delay, so its laps agree on when the sha applies. A broken broker
# still applies at once. TTDEV_APPLY_STAGGER_SEC=0 turns it off; 2700 s spreads the boxes over 45
# min, so a lone push applies 10-55 min after it lands and no sha waits past APPLY_BOUND + 45 min.
# TTDEV_APPLY_STAGGER_OFFSET_SEC (default 0) is added to the hash delay, mod the window, so an
# operator can move one box's slot when two hash close together; a non-number counts as 0.
PENDING_HEAD="$ROOT/pending-head"
APPLY_QUIET="${TTDEV_APPLY_QUIET_SEC:-600}"
APPLY_BOUND="${TTDEV_APPLY_BOUND_SEC:-3600}"
APPLY_STAGGER="${TTDEV_APPLY_STAGGER_SEC:-2700}"
APPLY_STAGGER_OFFSET="${TTDEV_APPLY_STAGGER_OFFSET_SEC:-0}"
if [ "${rollback:-0}" = 1 ]; then APPLY_QUIET=0; APPLY_STAGGER=0; MIN_APPLY=0; fi
# The delay for host $2 in a window of $3 s, into the variable named $1: FNV-1a (32 bit) of the
# name, mod the window. Builtins only, no process.
au_stagger() {
    local _h=2166136261 _i _c
    for (( _i = 0; _i < ${#2}; _i++ )); do
        printf -v _c '%d' "'${2:_i:1}"
        _h=$(( ((_h ^ (_c & 255)) * 16777619) & 4294967295 ))
    done
    printf -v "$1" '%s' $(( _h % $3 ))
}
stagger=0
if [ "$APPLY_STAGGER" -gt 0 ] 2>/dev/null; then
    au_stagger stagger "${HOSTNAME:-}" "$APPLY_STAGGER"
    case "$APPLY_STAGGER_OFFSET" in
        ''|*[!0-9]*) ;;
        *) stagger=$(( (stagger + 10#$APPLY_STAGGER_OFFSET) % APPLY_STAGGER )) ;;
    esac
fi
if [ "$APPLY_QUIET" -gt 0 ] 2>/dev/null || [ "$stagger" -gt 0 ]; then
    [ "$APPLY_QUIET" -gt 0 ] 2>/dev/null || APPLY_QUIET=0
    [ "$APPLY_BOUND" -gt 0 ] 2>/dev/null || APPLY_BOUND=3600
    au_now now
    p_first=""; p_sha=""; p_seen=""; p_raw=""
    { read -r p_first p_sha p_seen < "$PENDING_HEAD"; } 2>/dev/null || true
    { IFS= read -r -d '' p_raw < "$PENDING_HEAD"; } 2>/dev/null
    case "$p_first" in ''|*[!0-9]*) p_first=$now ;; *) p_first=$(( 10#$p_first )) ;; esac
    case "$p_seen" in ''|*[!0-9]*) p_seen=$now ;; *) p_seen=$(( 10#$p_seen )) ;; esac
    [ "$p_first" -le "$now" ] || p_first=$now
    [ "$p_seen" -le "$now" ] || p_seen=$now
    [ "$p_sha" = "$remote_sha" ] || p_seen=$now
    # A record that already holds these exact bytes, as a plain file, is left as it is: no mv.
    if [ "$p_raw" != "$p_first $remote_sha $p_seen"$'\n' ] || [ -L "$PENDING_HEAD" ] || [ ! -f "$PENDING_HEAD" ]; then
        { echo "$p_first $remote_sha $p_seen" > "$PENDING_HEAD.$$" && mv -f "$PENDING_HEAD.$$" "$PENDING_HEAD"; } 2>/dev/null || true
    fi
    quiet_left=$(( p_seen + APPLY_QUIET + stagger - now ))
    bound_left=$(( p_first + APPLY_BOUND + stagger - now ))
    if [ "$quiet_left" -gt 0 ] && [ "$bound_left" -gt 0 ]; then
        la=""; { read -r la < "$LAST_APPLY"; } 2>/dev/null || true
        case "$la" in ''|*[!0-9]*) age=0 ;; *) age=$(( now - 10#$la )) ;; esac
        [ "$age" -ge 0 ] || age=0
        broker_broken "$age"
        if [ -z "$broken" ]; then
            left=$quiet_left; [ "$bound_left" -lt "$left" ] && left=$bound_left
            echo "autoupdate: coalescing: head ${remote_sha:0:9} seen $(( now - p_seen ))s ago (quiet ${APPLY_QUIET}s), oldest unapplied $(( now - p_first ))s ago (bound ${APPLY_BOUND}s), host stagger ${stagger}s; applies in ${left}s if the branch stays put" >&2
            au_time apply_by $(( now + left ))
            rm -f "$READY" 2>/dev/null || true
            au_log deferred "burst coalescing: head unchanged $(( now - p_seen ))s (quiet ${APPLY_QUIET}s), oldest unapplied $(( now - p_first ))s (bound ${APPLY_BOUND}s), stagger ${stagger}s; apply_by=$apply_by"
            exit 0
        fi
        echo "autoupdate: coalescing skipped: the broker $broken; ${remote_sha:0:9} goes on to the rate limit" >&2
    fi
fi

if [ "$MIN_APPLY" -gt 0 ] 2>/dev/null; then
    last=""; { read -r last < "$LAST_APPLY"; } 2>/dev/null || true
    au_now now
    # A stamp that is not a number, or lies in the future (the clock stepped back), bars nothing.
    # Read base 10, so a hand-written leading zero is not taken for octal.
    case "$last" in ''|*[!0-9]*) last="" ;; *) last=$(( 10#$last )) ;; esac
    if [ -n "$last" ] && [ "$last" -le "$now" ] && [ $(( now - last )) -lt "$MIN_APPLY" ]; then
        broker_broken "$(( now - last ))"
        if [ -z "$broken" ]; then
            echo "autoupdate: rate-limited: last apply $(( now - last ))s ago (min ${MIN_APPLY}s); ${remote_sha:0:9} applies in $(( last + MIN_APPLY - now ))s" >&2
            au_time apply_by $(( last + MIN_APPLY ))
            rm -f "$READY" 2>/dev/null || true
            au_log deferred "apply rate limit: last apply $(( now - last ))s ago (min ${MIN_APPLY}s); apply_by=$apply_by"
            exit 0
        fi
        echo "autoupdate: rate limit skipped: the broker $broken; ${remote_sha:0:9} goes on to the next gates (last apply $(( now - last ))s ago)" >&2
    fi
fi

# No-restart apply (spec 08 I29). A diff from the installed sha that touches only files no running
# broker, job subprocess, staged script or host config ever reads moves the tree and installed.sha
# and restarts nothing: every restart reruns the full startup check, fabric pass included, and a
# restart that changes no loaded byte buys nothing for that exposure. It holds nothing either: it
# runs here, after the coalescing and the rate limit above but before the device-op bar, the
# dispatch hold and the idle gate below, since nothing it touches is read by a job, an op or the
# broker. An explicit allowlist, and fail-safe: any other path, a path git has to quote (no pattern
# matches it), a diff that cannot be computed, a clone not at the installed sha (an earlier apply
# that stopped after its reset may have left the venv or a staged script newer than the running
# broker), or a broker that is not healthy (I21's reasons; the restart may be its fix) takes the
# full apply and restart below. last-apply is left alone, so the rate limit counts from the last
# restart. This script is on the list too: no broker process reads it (the reconcile timer runs
# the staged copy, and the broker never runs either), so a change to it is staged below and runs
# from the next lap on. The sibling deploy scripts are not: the broker, its checks or reconcile
# run them. A restart names every runtime path that caused it (the first RUNTIME_SHOWN, then a
# count), not only the first in sort order.
NO_RESTART_PATHS='docs/** tests/** .github/** *.md (outside src/) .pre-commit-config.yaml deploy/tt-device-autoupdate.sh'
RUNTIME_SHOWN=20
# Prints why this apply needs the restart, or nothing when it does not.
restart_needed() {
    local p head paths la age now n=0 list=""
    case "$installed_sha" in
        ''|*[!0-9a-f]*) echo "installed sha '${installed_sha}' is not a commit"; return ;;
    esac
    head="$(git -C "$clone" rev-parse --verify -q HEAD 2>/dev/null)"
    [ "$head" = "$installed_sha" ] || { echo "the clone is at ${head:0:9}, not the installed ${installed_sha:0:9}"; return; }
    paths="$(git -C "$clone" diff --name-only --no-renames "$installed_sha" "$remote_sha" 2>/dev/null)" \
        || { echo "cannot diff ${installed_sha:0:9}..${remote_sha:0:9}"; return; }
    while IFS= read -r p; do
        [ -n "$p" ] || continue
        case "$p" in
            src/*) ;;   # package data: never by extension
            docs/*|tests/*|.github/*|*.md|.pre-commit-config.yaml|deploy/tt-device-autoupdate.sh) continue ;;
        esac
        n=$(( n + 1 ))
        [ "$n" -gt "$RUNTIME_SHOWN" ] || list="${list:+$list, }$p"
    done <<< "$paths"
    if [ "$n" -gt 0 ]; then
        [ "$n" -le "$RUNTIME_SHOWN" ] || list="$list and $(( n - RUNTIME_SHOWN )) more"
        echo "changes $list"; return
    fi
    la=""; { read -r la < "$LAST_APPLY"; } 2>/dev/null || true
    au_now now
    case "$la" in ''|*[!0-9]*) age=0 ;; *) age=$(( now - 10#$la )) ;; esac
    [ "$age" -ge 0 ] || age=0
    broker_broken "$age"
    [ -z "$broken" ] || { echo "the broker $broken"; return; }
}
# Decided before any reset: restart_needed reads where the clone was left.
why_restart="$(restart_needed)"
[ "${rollback:-0}" = 0 ] || why_restart="rolling back ${installed_sha:0:9}, whose start check failed, to ${remote_sha:0:9}"
[ -n "$why_restart" ] || why_restart="${tt_smi_stale:-}"
changed_paths=""
if [ -z "$why_restart" ]; then
    # For the event: restart_needed ran in a subshell, so its list is listed again here.
    changed_paths="$(git -C "$clone" diff --name-only --no-renames "$installed_sha" "$remote_sha" 2>/dev/null)" \
        || why_restart="cannot diff ${installed_sha:0:9}..${remote_sha:0:9}"
fi
if [ -z "$why_restart" ] && outside_window; then
    # Window-only: the no-restart apply moves the tree and installed.sha, which is an install too.
    au_log deferred "outside the owner's update window; no hold, the next lap retries"
    exit 0
fi
if [ -z "$why_restart" ] && [ "$WINDOW_ONLY" = "1" ] && [ -n "$IDLE_CMD" ] && ! idle_cmd_says_idle; then
    # The window is open but its holder is back at work: the no-restart apply waits for the idle command too.
    au_log deferred "$idle_why; no hold, the next lap retries${idle_verdict:+; idle_verdict=$idle_verdict}"
    exit 0
fi
if [ -z "$why_restart" ]; then
    # Nothing to install: the venv, the other staged scripts and the host config already match
    # the new tree, which is now the one on disk. A new copy of this script is staged before
    # installed.sha moves, as the full apply stages it (fail-closed): a failed copy leaves
    # installed.sha on the old sha with the clone ahead of it, so the next lap takes the full
    # apply and restart.
    git -C "$clone" reset --hard -q "$remote_sha" \
        || { echo "autoupdate: reset failed" >&2; au_log failed "no-restart apply: reset failed; installed.sha unchanged"; exit 1; }
    staged=""
    case $'\n'"$changed_paths"$'\n' in
        *$'\n'deploy/tt-device-autoupdate.sh$'\n'*)
            install -m 0755 "$clone/deploy/tt-device-autoupdate.sh" "$ROOT/autoupdate.sh" \
                || { echo "autoupdate: staging autoupdate.sh failed (required); not marking current" >&2; au_log failed "no-restart apply: staging autoupdate.sh failed; installed.sha unchanged, the next lap restarts"; exit 1; }
            staged="; staged the new autoupdate.sh for the next lap" ;;
    esac
    printf '%s\n' "$remote_sha" > "$STATE"
    # I23: the deferral clock belongs to an update not yet applied; a later one starts its own.
    rm -f "$ROOT/recovery.defer" 2>/dev/null || true
    rm -f "$ROOT/pending-head" "$READY" 2>/dev/null || true   # I21 coalescing: so does the bound
    echo "autoupdate: ${installed_sha:0:9} -> ${remote_sha:0:9} changes only ${NO_RESTART_PATHS}; tree and installed.sha moved, no drain, broker not restarted${staged}" >&2
    EVENTS="${TT_DEVICE_MCP_HEALTH_DIR:-/var/lib/tt-device-broker/health}/health_events.jsonl"
    au_cap now date +%s.%N
    au_cap iso date -u -d "@${now%.*}" +%Y-%m-%dT%H:%M:%SZ
    # Each non-empty line, \ and " escaped, quoted and joined by commas: what
    # `sed -e '/^$/d' -e 's/\\/\\\\/g' -e 's/"/\\"/g' -e 's/.*/"&"/' | paste -sd, -` printed, in the shell.
    paths_json=""; bs='\'; dq='"'   # quoted replacements: bash 5.2's patsub_replacement leaves them as is
    while IFS= read -r path; do
        [ -n "$path" ] || continue
        path="${path//"$bs"/"$bs$bs"}"; path="${path//"$dq"/"$bs$dq"}"
        paths_json="${paths_json:+$paths_json,}\"$path\""
    done <<< "$changed_paths"
    printf '{"ts": %s, "iso": "%s", "kind": "autoupdate_applied_no_restart", "from_sha": "%s", "to_sha": "%s", "changed_paths": [%s]}\n' \
        "$now" "$iso" "$installed_sha" "$remote_sha" "$paths_json" \
        >> "$EVENTS" 2>/dev/null \
        || echo "autoupdate: warning: could not append autoupdate_applied_no_restart to $EVENTS" >&2
    au_log applied "no restart: changes only ${NO_RESTART_PATHS}${staged}"
    exit 0
fi
# Logged before any gate below, so the journal says what the restart is for.
echo "autoupdate: restart needed: $why_restart" >&2

# An in-flight device operation is an ABSOLUTE bar — not the bounded defer below.
# Restarting the broker mid-reset lets KillMode=control-group SIGTERM the running
# tt-smi, leaving 32 ASICs half-reset, which is the state that costs a power-cycle.
# A device op is not bounded by the broker: a reset scope that outlives its timeout is
# left running. The update never restarts over one; it is left to the next lap.
INHIBIT=/run/tt-device-broker/device-op.lock
if [ -f "$INHIBIT" ]; then
    op_pid=""; op_name=""
    read -r op_pid op_name < "$INHIBIT" 2>/dev/null || true
    if [ -n "${op_pid:-}" ] && kill -0 "$op_pid" 2>/dev/null; then
        echo "autoupdate: device op in flight (${op_name:-unknown}, pid $op_pid); deferring" >&2
        au_log deferred "device op in flight (${op_name:-unknown}); apply_by=when the op ends (bounded)"
        exit 0
    fi
    rm -f "$INHIBIT" 2>/dev/null || true   # stale: the broker that held it is gone
fi
# A reset outlives the broker by design (it runs in its own scope), so the lock file
# above can be absent while a reset is still in flight. Ask systemd, not the broker.
if au_cap reset_units systemctl list-units --type=scope --state=running --no-legend --no-pager 'ttdev-reset-*' 2>/dev/null
        [[ $reset_units == *ttdev-reset-* ]]; then
    echo "autoupdate: a device reset scope is still running; deferring" >&2
    au_log deferred "device reset scope running; apply_by=when the reset ends (bounded)"
    exit 0
fi

# Recovery deferral (spec 08 I23). The device-op bar above covers a rung while it runs, not the
# hold around it: between rungs (a settle, a backoff, the wait for the hold deadline) no op is in
# flight, and a restart there throws the episode back to the startup check, a forced fabric pass
# on a mesh the broker already knows is bad, and can turn a heal in progress into a longer one.
# So while the broker's /health reports a hold, or its FSM is recovering or down, the update
# waits, bounded: it applies once the hold has lasted RECOVERY_DEFER (above every fault class's
# own time-to-recover budget, so a recovery still over it is over budget and the update may be
# its fix; a hold waiting out the power-cycle cooldown can be longer, and its durable anchors
# keep the cycle's deadline across the restart), or once this pending update has waited
# RECOVERY_DEFER in all, so a hold that keeps coming back cannot starve a box of a fix. Never
# more than 30 min; 0 turns it off. A broker that does not answer /health is not deferred for:
# an update may be what it needs. Every recovery deferral comes before the install: once pip has
# run, the lap restarts. The deferral delays only the restart; no rung, reset, power cycle or
# escalation waits on it.
RECOVERY_DEFER="${TTDEV_RECOVERY_DEFER_SEC:-1200}"
[ "$RECOVERY_DEFER" -le 1800 ] 2>/dev/null || RECOVERY_DEFER=1800
[ "${rollback:-0}" = 0 ] || RECOVERY_DEFER=0
RECOVERY_PENDING="$ROOT/recovery.defer"
VALIDATOR_PENDING="$ROOT/validator.defer"  # spec 08 I35: "<key> <epoch>", written by the lap that starts the build
VALIDATOR_WAIT_SEC="${TTDEV_VALIDATOR_WAIT_SEC:-7200}"
[ "$VALIDATOR_WAIT_SEC" -le 7200 ] 2>/dev/null || VALIDATOR_WAIT_SEC=7200  # the build unit's own timeout
SOCK=/run/tt-device-broker/broker.sock
broker_hold() {  # prints "<held 0|1> <fsm_state> <held_age_sec, -1 unknown>", nothing if no answer
    curl -fsS --max-time 5 --unix-socket "$SOCK" http://localhost/health 2>/dev/null \
        | "$VENV/bin/python" -I -c 'import json, sys
h = json.load(sys.stdin)
age = h.get("held_age_sec")
print(int(bool(h.get("held"))), h.get("fsm_state") or "unknown", age if isinstance(age, int) else -1)' 2>/dev/null
}
# Succeeds (and names why in $recovery_why) while the update should wait for the recovery.
recovery_gate() {
    local held="" state="" age="" now since="" sha="" waited apply_by out
    recovery_why=""
    au_cap out broker_hold
    read -r held state age <<EOF
$out
EOF
    case "${held:-0}:${state:-}" in
        1:*|*:recovering|*:down) ;;
        *) return 1 ;;
    esac
    [ "$RECOVERY_DEFER" -gt 0 ] 2>/dev/null || return 1
    au_now now
    [ -f "$RECOVERY_PENDING" ] && read -r sha since < "$RECOVERY_PENDING" 2>/dev/null
    # Clocked from the FIRST deferral of a pending update: a newer commit does not restart it.
    [ -n "${since:-}" ] || since="$now"
    echo "$remote_sha $since" > "$RECOVERY_PENDING"
    waited=$(( now - since ))
    # The deadline this deferral runs to: the bound from the first deferral, or from the hold's
    # start if that comes sooner.
    deadline=$(( since + RECOVERY_DEFER ))
    [ "${age:--1}" -ge 0 ] 2>/dev/null && [ $(( now - age + RECOVERY_DEFER )) -lt "$deadline" ] \
        && deadline=$(( now - age + RECOVERY_DEFER ))
    au_time apply_by "$deadline"
    recovery_why="fsm=$state held=$held hold_age=${age:--1}s waited=${waited}s bound=${RECOVERY_DEFER}s apply_by=$apply_by"
    [ "${age:--1}" -lt "$RECOVERY_DEFER" ] 2>/dev/null || return 1
    [ "$waited" -lt "$RECOVERY_DEFER" ] || return 1
    return 0
}
if recovery_gate; then
    echo "autoupdate: broker recovery in progress ($recovery_why); deferring" >&2
    au_log deferred "broker recovery in progress ($recovery_why)"
    exit 0
fi
[ -n "$recovery_why" ] && echo "autoupdate: broker recovery past the deferral bound ($recovery_why); applying" >&2
# Drops the dispatch hold on every exit of an applying lap, and records an apply that stopped.
au_exit() {
    local rc=$?
    rm -f "$HOLD" "$HOLD.$$" 2>/dev/null || true
    [ "$rc" -eq 0 ] || [ "$au_logged" -eq 1 ] \
        || au_log failed "apply stopped before the restart (exit $rc); installed.sha unchanged, the next lap retries"
}

# A pin change (spec 08 I35): the new broker's startup check runs the tool under validator/current, and the
# build of the new key takes a long while. Restarting before it has landed leaves the check on the previous
# pin's tool, or on none (exit 77, the device held for the whole build). So the build starts first, from the
# pulled tree and with its own installer, without moving `current` (the broker still running keeps its tool),
# and the lap that starts it installs nothing: it records the wait and ends. The install and the restart come
# in one pass on the first lap that finds the key built in either slot, and `current` moves inside that pass,
# right before the restart. Nothing is drained or preempted, and past VALIDATOR_WAIT_SEC the lap installs and
# restarts anyway.
pin_key() {  # <sha>: the pin key of that commit's deploy tree, nothing if unreadable
    # The commit's own installer names its key, so the key waited for is the key it builds; the staged one
    # only where the commit's lacks `--key` (an older one would run as an install).
    local d key="" inst
    d="$(mktemp -d)" || return 0
    if git -C "${clone:-}" archive "$1" deploy 2>/dev/null | tar -x -C "$d" 2>/dev/null; then
        inst="$d/deploy/install-fabric-validator.sh"
        { [ -f "$inst" ] && grep -q -e '= --key ]' "$inst"; } || inst="$ROOT/install-fabric-validator.sh"
        key="$(command bash "$inst" "$d/deploy/fabric-validator.pin" --key 2>/dev/null)"
    fi
    rm -rf "$d"
    printf '%s' "$key"
}
validator_ready() {  # <key>, the new pin's: `current` is in either build slot of it, or the key is built beside `current`
    local vroot="${TTDEV_VALIDATOR_ROOT:-/opt/tt-device-broker/validator}" cur d rc=1 inst
    cur="$(readlink -f "$vroot/current" 2>/dev/null)" || cur=""
    if [ -n "$cur" ] && { [ "$cur" = "$(readlink -f "$vroot/$1")" ] || [ "$cur" = "$(readlink -f "$vroot/$1.build")" ]; }; then
        return 0
    fi
    # The build leaves `current` alone (--no-flip); the pulled tree's installer, which knows it, says if the slot is done.
    d="$(mktemp -d)" || return 1
    if git -C "${clone:-}" archive "${remote_sha:-}" deploy 2>/dev/null | tar -x -C "$d" 2>/dev/null; then
        inst="$d/deploy/install-fabric-validator.sh"
        { [ -f "$inst" ] && grep -q -e '--no-flip' "$inst"; } \
            && TTDEV_VALIDATOR_ROOT="$vroot" command bash "$inst" "$d/deploy/fabric-validator.pin" --built 2>/dev/null && rc=0
    fi
    rm -rf "$d"
    return $rc
}
validator_unbuilt() {  # succeeds, naming $new_key, when this update changes the pin and the new key is not ready
    [ "${rollback:-0}" = 0 ] || return 1
    au_cap new_key pin_key "${remote_sha:-}"
    au_cap old_key pin_key "${installed_sha:-}"
    [ -n "$new_key" ] && [ -n "$old_key" ] && [ "$new_key" != "$old_key" ] && ! validator_ready "$new_key"
}
validator_waited() {  # sets $v_waited to the seconds this key's build has been awaited; fails if no usable record
    local v_key="" v_since="" now
    [ -f "$VALIDATOR_PENDING" ] && read -r v_key v_since < "$VALIDATOR_PENDING" 2>/dev/null
    au_now now
    [ "$v_key" = "$new_key" ] && [[ "$v_since" =~ ^[1-9][0-9]{0,14}$ ]] && [ "$v_since" -le "$now" ] || return 1
    v_waited=$(( now - v_since ))
}
validator_defer() {  # <why>: the lap ends here, installing and restarting nothing
    rm -f "$HOLD" "$READY" 2>/dev/null || true
    echo "autoupdate: not restarting, not marking current (pinned fabric validator not built yet)" >&2
    au_log deferred "pinned fabric validator not built yet ($new_key); $1; no drain, preempt or restart, the next lap retries"
    exit 0
}
validator_unit() { printf 'tt-device-fabric-validator-%s' "$new_key"; }
# Once a lap has recorded the wait, a later one waits before the busy gates, so it takes no dispatch hold and
# preempts nothing. It waits only while that key's build runs: a build that ended without landing falls
# through to the gates, and validator_start restarts it on an idle or handover lap.
validator_wait() {
    local v_waited
    validator_unbuilt || return 0
    validator_waited && [ "$v_waited" -lt "$VALIDATOR_WAIT_SEC" ] \
        && systemctl is-active --quiet "$(validator_unit).service" 2>/dev/null \
        && validator_defer "waited=${v_waited}s bound=${VALIDATOR_WAIT_SEC}s"
    return 0
}
[ ! -e "$VALIDATOR_PENDING" ] || validator_wait

# The build's start, run on an idle lap, or on a handover lap before it hands over (below), and in either case before the install. The pulled tree's
# deploy files are extracted beside the build, which outlives the lap (the pin finds its patches next to
# itself), and its own installer runs the build: the staged one belongs to the installed commit and may not
# read the new pin. It builds in its own slot and leaves `current` on the old key (`--no-flip`), as the old
# broker and the fabric check still use it. The unit runs at the priority of
# tt-device-fabric-validator.service and is bounded by its timeout. The old pin's hourly timer is stopped
# meanwhile, so no second run of the installer competes for the build lock. The install's apply-host-config
# enables it again.
VALIDATOR_PIN_DIR="$ROOT/validator-pin"
validator_build() {  # <unit>: a build of $remote_sha's pin is running or started; fails if it could not start
    systemctl is-active --quiet "$1.service" && return 0
    rm -rf "$VALIDATOR_PIN_DIR" && mkdir "$VALIDATOR_PIN_DIR" \
        && git -C "$clone" archive "$remote_sha" deploy | tar -x -C "$VALIDATOR_PIN_DIR" \
        && [ -f "$VALIDATOR_PIN_DIR/deploy/fabric-validator.pin" ] \
        && grep -q -e '--no-flip' "$VALIDATOR_PIN_DIR/deploy/install-fabric-validator.sh" || return 1
    systemctl stop tt-device-fabric-validator.timer 2>/dev/null || true
    systemd-run --quiet --no-block --collect --unit="$1" \
            -p Nice=19 -p CPUSchedulingPolicy=idle -p IOSchedulingClass=idle -p CPUWeight=1 -p IOWeight=1 \
            -p RuntimeMaxSec=7200 \
            bash "$VALIDATOR_PIN_DIR/deploy/install-fabric-validator.sh" "$VALIDATOR_PIN_DIR/deploy/fabric-validator.pin" --no-flip
}
validator_other_build() {  # prints a validator build unit that is running, other than this key's
    systemctl list-units --state=active,activating --no-legend --plain 'tt-device-fabric-validator*.service' 2>/dev/null \
        | while read -r u _; do [ "$u" = "$(validator_unit).service" ] || { echo "$u"; break; }; done
}
VALIDATOR_DECIDED=0
VALIDATOR_STOP=0  # set where the lap decided to install past a recorded wait; the install's start stops that build (below)
validator_start() {
    local v_waited now unit v_key="" other
    [ "$VALIDATOR_DECIDED" = 0 ] || return 0  # the handover look below has decided it: never a second decision after a preempt
    VALIDATOR_DECIDED=1
    [ ! -e "$VALIDATOR_PENDING" ] || read -r v_key _ < "$VALIDATOR_PENDING" 2>/dev/null || true
    if ! validator_unbuilt; then  # a wait recorded for a build this lap will not wait for ends with it
        [ -z "$v_key" ] || { [ "$v_key" = "${new_key:-}" ] && validator_ready "$v_key"; } || validator_abandon
        return 0
    fi
    [ -z "$v_key" ] || [ "$v_key" = "$new_key" ] || validator_abandon  # the branch moved to another pin
    unit="$(validator_unit)"
    if validator_waited; then  # an earlier lap recorded the wait
        if [ "$v_waited" -ge "$VALIDATOR_WAIT_SEC" ]; then
            VALIDATOR_STOP=1
            echo "autoupdate: pinned fabric validator $new_key still not built after ${v_waited}s (bound ${VALIDATOR_WAIT_SEC}s); installing" >&2
        elif au_cap other validator_other_build && [ -n "$other" ]; then
            validator_defer "another validator build runs ($other); waited=${v_waited}s bound=${VALIDATOR_WAIT_SEC}s"
        elif validator_build "$unit" 2>/dev/null; then  # its build ended without landing: again, same clock
            validator_defer "build restarted ($unit); waited=${v_waited}s bound=${VALIDATOR_WAIT_SEC}s"
        else
            VALIDATOR_STOP=1
            echo "autoupdate: pinned fabric validator $new_key build did not restart; installing" >&2
        fi
        return 0
    fi
    # One build at a time (the installer's lock): a second would end at once and be taken for a failed start.
    if au_cap other validator_other_build && [ -n "$other" ]; then
        validator_defer "another validator build runs ($other); not started"
    fi
    au_now now
    # A start that cannot be recorded would restart the clock every lap: install instead of waiting for ever.
    if echo "$new_key $now" > "$VALIDATOR_PENDING" 2>/dev/null && validator_build "$unit" 2>/dev/null; then
        validator_defer "build started ($unit); waited=0s bound=${VALIDATOR_WAIT_SEC}s"
    fi
    validator_abandon
    echo "autoupdate: pinned fabric validator $new_key build did not start; installing" >&2
    return 0
}

# Dispatch hold (spec 08 I18, spec 01 I18), taken only once the box has been seen idle. An applying
# lap keeps it until `systemctl restart` returns (the trap drops it on every exit, and systemd removes
# it with the RuntimeDirectory anyway). Written whole under a temporary name and renamed into place:
# the broker removes a hold it cannot parse, so it must never see this one empty or half-written.
# A live hold is one more waiting job to the broker (spec 01 I20), so it is never held over a busy
# job: that would preempt it. Over an idle preemptable job that preempt is the handover.
hold_write() {
    [ -d "${HOLD%/*}" ] || return 0
    local t; au_now t
    { echo "$$ $t" > "$HOLD.$$" && mv -f "$HOLD.$$" "$HOLD"; } 2>/dev/null || true
}
[ ! -d "${HOLD%/*}" ] || trap 'rm -f "$HOLD" "$HOLD.$$" "$HOLD.idle.$$" 2>/dev/null || true' EXIT

# The broker's job-end mark (spec 01 I74, 08 I33): "<broker pid> <epoch>". Live while the pid is alive
# and the mark is no older than the broker's own bound on any dispatch hold (900 s); a dead, stale or
# unreadable mark is none. Read-only here: the broker writes and removes it.
JOBEND_MARK="${HOLD%/*}/update-job-end-hold"
jobend_mark_live() {
    local m="" mp="" me="" now
    { IFS= read -r m < "$JOBEND_MARK"; } 2>/dev/null || return 1
    read -r mp me _ <<< "$m"
    [[ $mp =~ ^[0-9]+$ && $me =~ ^[0-9]+$ ]] || return 1
    [ "$mp" -gt 0 ] || return 1
    kill -0 "$mp" 2>/dev/null || [ -d "/proc/$mp" ] || return 1
    au_now now
    [ $(( now - me )) -le 900 ] && [ $(( now - me )) -ge -5 ]
}

# Idle gate (spec 08 I24), always on. A running job is re-adopted across a restart
# (tests/test_readopt.py), but the restart still costs it: the socket drops for seconds under a
# polling client, a client that reads the drop as a failure kills the job (and owes a kill reset),
# and the new broker holds the queue for its startup checks until the re-adopted job ends. Holding
# dispatch over a running job is worse: the broker counts a live hold as a waiting job (spec 01 I20)
# and preempts a no-time-limit job for it. So an update waits for an idle moment: nothing running and
# nothing queued, or only a preemptable job that its holder's idle command (below) says has no work
# in flight. The lap that finds the box busy touches nothing and tries again a minute later; no time
# bound forces an apply, so a box busy around the clock simply updates at its next idle gap. The
# in-flight device-op bar above is separate, and absolute.
count_busy() {
    local mp p uu q out cg l marklive=0
    jobend_mark_live && marklive=1
    au_cap mp systemctl show tt-device-broker -p MainPID --value 2>/dev/null
    # A stopped broker reads MainPID 0, and `pgrep -P 0` lists init and kthreadd: count no kids.
    kids=0
    if [ "${mp:-0}" -gt 0 ] 2>/dev/null; then
        # One "<pid> <command line>" a line. Under a live job-end mark the broker's own update lap (the
        # command it starts at the job end, spec 01 I74) is the very lap asking: it is no running job.
        # Matched on its whole command line; any other child counts.
        au_cap out pgrep -P "$mp" -a 2>/dev/null
        while IFS= read -r l; do
            [ -n "$l" ] || continue
            [ "$marklive" = 1 ] && [[ $l =~ ^[0-9]+\ systemctl\ start\ tt-device-reconcile\.service$ ]] && continue
            kids=$((kids+1))
        done <<< "$out"
    fi
    holders=0; jobholders=0
    for p in /proc/[0-9]*; do
        au_cap out ls -l "$p/fd" 2>/dev/null
        if [[ $out == *tenstorrent* ]]; then
            au_cap uu stat -c %u "$p" 2>/dev/null
            if [ "${uu:-0}" -ge 1000 ]; then
                holders=$((holders+1))
                # A process cannot leave its job's scope cgroup: a holder in one is a broker job's,
                # re-adopted ones included, even when the scope list below cannot be read.
                cg=""; { IFS= read -r -d '' cg < "$p/cgroup"; } 2>/dev/null
                [[ $cg == *ttdev-job-* ]] && jobholders=$((jobholders+1))
            fi
        fi
    done
    # A re-adopted job is no child of this broker, and a queued job is about to be one: a job
    # scope still running and a persisted queued spec both count as busy.
    au_cap out systemctl list-units --type=scope --state=running --no-legend --no-pager 'ttdev-job-*' 2>/dev/null
    scopes=0   # the lines naming a job scope, as `grep -c` counts them
    while IFS= read -r l; do [[ $l == *ttdev-job-* ]] && scopes=$((scopes+1)); done <<< "$out"
    queued=0; queued_held=""
    for q in "${TTDEV_LOG_DIR:-/var/log/tt-device-broker}"/queued/*.json; do
        [ -e "$q" ] && queued=$((queued+1))
    done
    # Specs the broker itself holds back under its live job-end mark are no busy signal (spec 08 I33).
    if [ "$queued" -gt 0 ] && [ "$marklive" = 1 ]; then queued_held=$queued; queued=0; fi
    busy=$(( kids + holders + ${scopes:-0} + queued ))
}
# The device-op bar above, asked again before the restart: the broker can start a device op (a
# gate pass, a reset) on its own while dispatch is held, and the apply must not restart over it.
# op_lock_live: the broker itself runs the op (the device-op lock names a live pid), inside its own
# cgroup, so a restart SIGTERMs it. reset_scope_listed: a ttdev-reset-* scope, its own systemd unit,
# which a broker restart does not stop; a new broker's startup waits it out (await_foreign_scope)
# before anything touches the device.
op_lock_live() {
    local op_pid="" op_name=""
    [ -f "$INHIBIT" ] || return 1
    read -r op_pid op_name < "$INHIBIT" 2>/dev/null || true
    [ -n "${op_pid:-}" ] && kill -0 "$op_pid" 2>/dev/null
}
reset_scope_listed() {
    local out
    au_cap out systemctl list-units --type=scope --state=running --no-legend --no-pager 'ttdev-reset-*' 2>/dev/null
    [[ $out == *ttdev-reset-* ]]
}
op_in_flight() { op_lock_live || reset_scope_listed; }
# Whether the running job is one the broker may preempt, from /health's "preempt" field (set only for a
# running no-timeout-except-on-contention job): none | preemptable | preempting (a waiter is handing it over).
read_preempt() {
    local h pg='"preempt": *"PREEMPTING' pb='"preempt": *"PREEMPTABLE'
    au_cap h curl -s --max-time 5 --unix-socket "$SOCK" http://localhost/health 2>/dev/null
    preempt_state=none
    if [[ $h =~ $pg ]]; then preempt_state=preempting; elif [[ $h =~ $pb ]]; then preempt_state=preemptable; fi
}
# A busy box defers: no drain, preempt or restart, and a hold taken is released (spec 08 I20, I24).
defer_busy() {  # <where> <which test said busy>
    rm -f "$HOLD" 2>/dev/null || true
    # Outside a window-only window nothing is ready to install: no marker, so the broker holds no job end.
    if outside_window; then rm -f "$READY" 2>/dev/null || true; else echo "$remote_sha" > "$READY" 2>/dev/null || true; fi
    echo "autoupdate: $1: busy ($2; children=$kids holders=$holders scopes=${scopes:-0} queued=$queued${queued_held:+ queued_held=$queued_held}); nothing drained or restarted, any hold released, the next lap retries" >&2
    au_log deferred "busy (children=$kids holders=$holders scopes=${scopes:-0} queued=$queued${queued_held:+ queued_held=$queued_held}) $1: $2; no drain, preempt or restart, any hold released, the next lap retries${idle_verdict:+; idle_verdict=$idle_verdict}"
    exit 0
}
# The busy test, on the counts count_busy just made. Idle: returns with handover=0. A running job the
# broker may preempt, with the update window open and the idle command passing: handover=1 (the broker's own preempt hands it
# over, below). Anything else defers, without a drain or a preempt.
busy_gate() {  # <where>
    local running=$(( kids + holders + ${scopes:-0} ))
    handover=0
    if outside_window; then defer_busy "$1" "outside the owner's update window"; fi
    if [ "$queued" -gt 0 ] && [ "${rollback:-0}" = 0 ]; then defer_busy "$1" "a job is queued"; fi
    if [ "$running" -eq 0 ]; then
        # Idle. With the window-only setting the idle command still has to pass, except for a rollback: the
        # device is held, so no holder is at work on it.
        if [ "$WINDOW_ONLY" = "1" ] && [ -n "$IDLE_CMD" ] && [ "${rollback:-0}" = 0 ]; then
            idle_cmd_says_idle || defer_busy "$1" "$idle_why"
        fi
        return 0
    fi
    if [ "$kids" -eq 0 ] && [ "${scopes:-0}" -eq 0 ] && [ "$jobholders" -eq 0 ]; then
        defer_busy "$1" "a device holder outside any broker job"
    fi
    read_preempt
    [ "$preempt_state" != none ] || defer_busy "$1" "a non-preemptable job is running"
    window_open || defer_busy "$1" "a job is running and no update window is open"
    idle_cmd_says_idle || defer_busy "$1" "$idle_why"
    handover=1
}
# The wait for a preemptable job to end under the hold: the broker preempts it for the hold (the job
# gets PREEMPT_GRACE_SEC to end itself, then SIGTERM, PREEMPT_KILL_GRACE_SEC later SIGKILL). Until the
# preempt starts, the window and the idle command are asked again every poll: a window that closed, a
# job that became busy, or a queued job, releases the hold and defers with no preempt. Counted in polls, about POLL_SEC apart.
# The job is gone when no job scope or device holder is left, not when no broker child is: the broker
# then runs its post-job gate (probe children, a device op under the device-op lock) and, after a
# SIGKILL, a kill reset. Before the gate takes the device-op lock the broker, with no child and no
# lock, ends the job's leftover processes (SURVIVOR_TERM_GRACE_SEC, then SURVIVOR_KILL_WAIT_SEC after a
# SIGKILL) and reads the PCIe counts (PCIE_SNAPSHOT_TIMEOUT_SEC) and the tenant heartbeats
# (JOB_END_HEARTBEAT_READ_SEC), a span that looks quiet. The lap waits it out under the hold
# until the broker has been quiet for QUIET_POLLS polls (each at least POLL_SEC, more than that span),
# and for at most POST_GATE_SEC from the job's end: past it the hold is released and the
# lap defers, never restarting over an op (I7). POST_GATE_SEC is a kill reset, DEVICE_RESET_TIMEOUT_SEC (600)
# and 60 s for its kill, then the full check with fabric, FABRIC_CHECK_TIMEOUT_SEC (180) plus
# FULL_CHECK_PER_CHIP_SEC (3) on 32 chips: 660 + 276.
POLL_SEC=2
START_POLLS=15   # the preempt starts about 10 s after the hold; defer if it has not by ~30 s
END_POLLS=50     # then the job ends within the broker's grace (60 s) and kill grace (20 s): ~100 s
POST_GATE_SEC=936
QUIET_POLLS=15
await_handover() {
    local started=0 polls=0 quiet=0 gone="" now
    while :; do
        sleep "$POLL_SEC"
        # The broker drops a hold older than DISPATCH_HOLD_MAX_SEC (900 s), less than this wait can
        # last: written afresh at each poll, it ages from the last one, and a hung updater still lets go.
        hold_write
        count_busy
        if [ $(( holders + ${scopes:-0} )) -eq 0 ]; then
            au_now now
            [ -n "$gone" ] || gone="$now"
            if [ "$kids" -eq 0 ] && ! op_in_flight; then
                quiet=$((quiet+1))
                [ "$quiet" -lt "$QUIET_POLLS" ] || return 0
            else
                quiet=0
                [ $(( now - gone )) -lt "$POST_GATE_SEC" ] \
                    || defer_busy "while waiting for the broker's post-job gate" "still running ${POST_GATE_SEC}s after the job ended"
            fi
            continue
        fi
        gone=""; quiet=0
        polls=$((polls+1))
        if [ "$started" -eq 0 ]; then
            read_preempt
            if [ "$preempt_state" = preempting ]; then
                started=1; polls=0
            else
                [ "$queued" -eq 0 ] || defer_busy "while waiting for the handover" "a job was queued"
                window_open || defer_busy "while waiting for the handover" "the update window closed"
                idle_cmd_says_idle || defer_busy "while waiting for the handover" "$idle_why"
                [ "$polls" -lt "$START_POLLS" ] || defer_busy "while waiting for the handover" "the broker did not start the preempt in time"
            fi
        elif [ "$polls" -ge "$END_POLLS" ]; then
            defer_busy "while waiting for the handover" "the preempted job did not end in time"
        fi
    done
}
count_busy
busy_gate "before the dispatch hold"
# Idle, or a preemptable job whose holder says it is idle: take the dispatch hold, then count again
# under it. A short settle first, so a dispatch already past the broker's check shows up as a child. A
# job that appeared in between releases the hold now, well inside the broker's preempt trigger, and the
# lap defers.
hold_write
sleep "${TTDEV_HOLD_SETTLE_SEC:-2}"
count_busy
busy_gate "under the dispatch hold"
# A handover preempts a job, and a pin change whose validator is not ready would then wait behind it. The window is
# open and the holder's idle command says idle, so this lap decides the wait as an idle lap does (spec 08 I35): it
# records the wait and starts the build, or, past the bound, goes on to the handover.
if [ "$handover" -ne 0 ]; then validator_start; fi
[ "$handover" -eq 0 ] || await_handover

# The recovery deferral once more, and for the last time (spec 08 I23): the broker starts holds on
# its own meanwhile. Nothing is installed yet. From the install on, pip and apply-host-config change
# the broker's venv, units and timer, and a lap that stopped after them would leave the old broker
# running on the new code (it imports some modules lazily, at a fault's onset) until a later lap.
# So a lap defers for recovery here or not at all (the validator wait below ends before the install too), and one that defers drops the dispatch hold and leaves the
# tree and installed.sha alone.
if recovery_gate; then
    rm -f "$HOLD" 2>/dev/null || true
    echo "autoupdate: broker recovery began before the install ($recovery_why); deferring" >&2
    au_log deferred "broker recovery in progress before the install ($recovery_why)"
    exit 0
fi
[ -n "$recovery_why" ] && echo "autoupdate: broker recovery past the deferral bound ($recovery_why); applying" >&2

# The window once more, right before the install: the handover above can take minutes.
if outside_window; then defer_busy "right before the install" "outside the owner's update window"; fi
# A pin change whose validator is not built starts its build and ends the lap here, before the install (spec 08 I35).
validator_start
WINDOW_MAX_AGE=3600
# From here the lap installs: the install's own flipping build owns the slot, so this key's --no-flip build ends first
# (a lap that deferred above kept it and its record).
[ "$VALIDATOR_STOP" = 0 ] || validator_abandon

echo "autoupdate: applying ${remote_sha:0:9}" >&2
trap au_exit EXIT

# Reset to the sha this lap decided on, NOT to origin/$BR: a branch that moved meanwhile would
# otherwise install something this lap never looked at and never announced — and installed.sha
# would then name the wrong commit.
git -C "$clone" reset --hard -q "$remote_sha" \
    || { echo "autoupdate: reset failed" >&2; exit 1; }

# The deploy scripts the full apply stages, deploy/<source>:<name under $ROOT>. The eth-heartbeat
# probe is one of them: its resolution/classification lives in-package (health.monitors.eth) and
# runs this script via the broker-owned eth-venv; a probe the deploy does not carry is a rung that
# silently rots. The retired wrapper at $ROOT/eth-heartbeat-check.sh is cleaned up by
# apply-host-config.sh below.
REQUIRED_STAGES=(
    tt-device-reconcile.sh:reconcile.sh
    tt-device-client-setup.sh:client-setup.sh
    tt-device-autoupdate.sh:autoupdate.sh
    tt-device-fabric-check.sh:fabric-check.sh
    tt-device-eth-heartbeat-probe.py:eth-heartbeat-probe.py
)
# Preflight: every source the apply below stages or runs is in the pulled tree before anything
# changes. A source found missing only at its copy would leave the new venv and the scripts staged
# before it beside the old broker and the old installed.sha until a later lap finished the apply.
for stage in "${REQUIRED_STAGES[@]}"; do
    [ -f "$clone/deploy/${stage%%:*}" ] \
        || { echo "autoupdate: deploy/${stage%%:*} missing from the pulled tree (required); nothing changed, not marking current" >&2; exit 1; }
done
[ -x "$clone/deploy/apply-host-config.sh" ] \
    || { echo "autoupdate: deploy/apply-host-config.sh missing from the pulled tree or not executable (required); nothing changed, not marking current" >&2; exit 1; }

# The box's tt-smi first (spec 08 I36): a pin that cannot be fetched or built ends the lap with nothing changed. A tree
# from before the pin (a rollback, another branch) has a broker that knows only a released tt-smi.
if [ -r "$clone/deploy/tt-smi-pin.sh" ]; then
    . "$clone/deploy/tt-smi-pin.sh"
    tt_smi_current "$VENV" || : > "$TT_SMI_PENDING"
    tt_smi_apply "$VENV" \
        || { echo "autoupdate: the tt-smi TTDEV_TT_SMI_PINNED=${TTDEV_TT_SMI_PINNED:-1} asks for could not be installed; not marking current" >&2; exit 1; }
elif grep -qs '"commit_id"' "$VENV"/lib/python*/site-packages/tt_smi-*.dist-info/direct_url.json; then
    "$VENV/bin/pip" install -q --force-reinstall tt-smi \
        || { echo "autoupdate: the released tt-smi could not be put back for a tree from before the pin; not marking current" >&2; exit 1; }
fi
if ! "$VENV/bin/pip" install -q "$clone"; then
    # Recover from a venv left half-installed by an earlier crash/race: pip refuses
    # to uninstall a dist-info it can't inventory ("no RECORD file"), which would
    # wedge every future update. Drop the broken metadata and install over the top.
    echo "autoupdate: pip failed — clearing broken package metadata and retrying" >&2
    rm -rf "$VENV"/lib/python*/site-packages/tt_device_mcp-*.dist-info \
           "$VENV"/lib/python*/site-packages/~t_device_mcp-*.dist-info
    "$VENV/bin/pip" install -q --ignore-installed "$clone" \
        || { echo "autoupdate: pip install failed" >&2; exit 1; }
fi
# Staging the deploy scripts is REQUIRED: a swallowed copy would leave the host running
# the prior version's script while installed.sha below marks it current — a silent
# degrade that no later reconcile would retry. Fail closed instead: surface it and leave
# the host on the last-known-good sha so the next reconcile tries again.
for stage in "${REQUIRED_STAGES[@]}"; do
    install -m 0755 "$clone/deploy/${stage%%:*}" "$ROOT/${stage#*:}" \
        || { echo "autoupdate: staging ${stage#*:} failed (required); not marking current" >&2; exit 1; }
done
# The reader's interpreter, broker-owned. Pinning a developer's tt-metal python_env makes a
# health rung die the moment that user rebuilds or moves their tree; tt-exalens ships manylinux
# wheels on PyPI, so the box owns its own copy at a pinned version. Idempotent, and fail-OPEN:
# a box that cannot build it reports the rung OFF at startup, which is loud enough on its own.
if ! "$ROOT/eth-venv/bin/python" -c 'import ttexalens' >/dev/null 2>&1; then
    python3 -m venv "$ROOT/eth-venv" >/dev/null 2>&1
    if "$ROOT/eth-venv/bin/pip" install -q "tt-exalens==$ETH_EXALENS_VERSION" >/dev/null 2>&1; then
        chmod -R a+rX "$ROOT/eth-venv" 2>/dev/null || true
        echo "autoupdate: provisioned eth-venv (tt-exalens $ETH_EXALENS_VERSION)" >&2
        # Check and warm it once before the broker restart below, so the restarted broker's
        # startup self-test finds an importable ttexalens (a running broker picks it up on its
        # paced retry, spec 03 I28). Fail-open, as above, but never silent.
        if ! timeout 60 "$ROOT/eth-venv/bin/python" -c 'import ttexalens' >/dev/null 2>&1; then
            echo "autoupdate: WARNING eth-venv installed but 'import ttexalens' FAILS; eth-heartbeat rung will report OFF" >&2
        fi
    else
        echo "autoupdate: eth-venv provisioning failed; eth-heartbeat rung will report OFF" >&2
    fi
fi
# Reconcile host config (systemd unit + watchdog, sudoers, smi wrapper, reconcile
# units, profile.d) from the pulled tree. This is what makes a deploy-surface
# change propagate on auto-update, not just the python package — so no host ever
# needs a manual installer re-run for a unit/sudoers change.
#
# REQUIRED and fail-closed: a failed apply leaves the new python package running
# against stale units/sudoers — a split-version state no later reconcile would retry
# once installed.sha marks the sha current. On failure (or an unrunnable script)
# leave installed.sha on the last-known-good so the next reconcile retries, and do
# not restart onto a half-applied host config.
bash "$clone/deploy/apply-host-config.sh" "$clone" \
    || { echo "autoupdate: host-config apply failed (required); not marking current" >&2; exit 1; }
# Nothing slow runs between the last busy look and the restart, so this goes first.
chmod -R a+rX "$VENV" 2>/dev/null || true
# The old defer marker is obsolete; removed once, fine if absent.
rm -f "$ROOT/pending.defer"
# Last look before the restart (spec 08 I24). The install ran under the dispatch hold, but a job can
# still be running here: a tenant that opened the device on its own, or a dispatch after an install
# slow enough for the broker to drop the hold as overdue. Nothing is drained or waited for: the lap
# releases the hold and restarts nothing, leaving installed.sha on the old sha, so the next lap
# applies again at an idle moment. The hold is rewritten first (it only stands overdue after a long
# install) and the look comes after it, so a job that starts in between is seen; a hold left up for
# a moment preempts nothing, the broker waits its grace first.
hold_write
count_busy
if [ $(( kids + holders + ${scopes:-0} )) -ne 0 ] || op_in_flight; then
    rm -f "$HOLD" 2>/dev/null || true
    echo "autoupdate: not restarting, not marking current" >&2
    au_log deferred "busy (children=$kids holders=$holders scopes=${scopes:-0}) at the restart point; no drain, preempt or restart, the next lap retries"
    exit 0
fi
# Window-only: the install can take minutes, so the window and the idle command are asked once more.
# The idle command's 15 s bound keeps "nothing slow between the last look and the restart" true.
if outside_window; then
    rm -f "$HOLD" "$READY" 2>/dev/null || true
    echo "autoupdate: not restarting, not marking current (outside the owner's update window)" >&2
    au_log deferred "outside the owner's update window at the restart point; no drain, preempt or restart, the next lap retries"
    exit 0
fi
if [ "$WINDOW_ONLY" = "1" ] && [ -n "$IDLE_CMD" ] && [ "${rollback:-0}" = 0 ] && ! idle_cmd_says_idle; then
    rm -f "$HOLD" 2>/dev/null || true
    echo "autoupdate: not restarting, not marking current ($idle_why)" >&2
    au_log deferred "$idle_why at the restart point; no drain, preempt or restart, the next lap retries${idle_verdict:+; idle_verdict=$idle_verdict}"
    exit 0
fi
# No recovery deferral from here on (spec 08 I23): the install has already changed the broker's
# code, and an old broker left running on it is worse than a restart. A hold that began during the
# install is named and the restart goes ahead; the new broker's startup check (I20, fabric
# included) holds the device again until it passes.
recovery_gate || :
[ -n "$recovery_why" ] \
    && echo "autoupdate: broker recovery began during the install ($recovery_why); restarting, the install has changed the broker's code" >&2
if [ "${rollback:-0}" = 1 ]; then
    # Marked before installed.sha moves, so a lap that dies between the two never applies the bad head again.
    printf '%s\n' "$bad_sha" > "$BAD_HEAD" || echo "autoupdate: warning: could not write $BAD_HEAD" >&2
    rm -f "$ROLLBACK_REQUEST" 2>/dev/null || true
elif [ "$installed_sha" != "$remote_sha" ] && [[ "$installed_sha" =~ ^[0-9a-f]{7,64}$ ]]; then
    # The build that ran until this restart, for a rollback if the new one's start check fails.
    printf '%s\n' "$installed_sha" > "$PREVIOUS_SHA" 2>/dev/null || true
fi
echo "$remote_sha" > "$STATE"
rm -f "$ROOT/pending-head" "$READY" "${TT_SMI_PENDING:-}" 2>/dev/null || true   # I21 coalescing: the next sha starts its own bound

# A pin change moves `current` to the key the build left beside it (spec 08 I35): the old broker kept the old tool
# through the wait, and the one that starts next finds the new one. Nothing is built, and only an installer that
# knows `--flip` is run (an older one would build inline); a key that is not built (the wait ran out) leaves
# `current` on the old tool, as before. The install's apply-host-config re-arms the validator timer, whose run
# finds the key built and may flip first, a few seconds earlier in this same pass.
if [ "${rollback:-0}" = 0 ] && [ -n "${new_key:-}" ] && [ -n "${old_key:-}" ] && [ "$new_key" != "$old_key" ]; then
    { grep -q -e '--flip' "$ROOT/install-fabric-validator.sh" \
        && command bash "$ROOT/install-fabric-validator.sh" "$ROOT/fabric-validator.pin" --flip 2>/dev/null; } \
        || echo "autoupdate: pinned fabric validator $new_key not built; current stays on the previous tool" >&2
fi
date +%s > "$LAST_APPLY" 2>/dev/null || true   # I21: the rate limit counts from this restart
systemctl restart tt-device-broker
restart_rc=$?
rm -f "$RECOVERY_PENDING" "${VALIDATOR_PENDING:-}" 2>/dev/null || true
# I21: the crash-loop baseline, read after the restart (an explicit restart may zero NRestarts).
systemctl show tt-device-broker -p NRestarts --value > "$LAST_APPLY_NRESTARTS" 2>/dev/null || true
if [ "$restart_rc" -eq 0 ]; then
    echo "autoupdate: broker restarted at ${remote_sha:0:9} (via $src_desc)" >&2
    au_log applied "broker restarted${recovery_why:+ (into a recovery: $recovery_why)}; restart needed: ${why_restart:-unknown}${idle_verdict:+; idle_verdict=$idle_verdict}"
else
    echo "autoupdate: broker restart at ${remote_sha:0:9} failed (rc=$restart_rc, via $src_desc); reconcile starts it" >&2
    au_log failed "broker restart failed (exit $restart_rc)"
fi

# One line in the broker's event journal (same fields as health_event(): ts, iso, kind), so a restart
# the update caused is traceable without the systemd journal. restart_rc is the restart's exit code:
# a failed restart is recorded as such, not as a clean apply. Same journal dir as the broker
# (TT_DEVICE_MCP_HEALTH_DIR, else root's default). A single O_APPEND write of one short line, by
# root like the broker; a failed write only warns, the apply is already done.
EVENTS="${TT_DEVICE_MCP_HEALTH_DIR:-/var/lib/tt-device-broker/health}/health_events.jsonl"
au_cap now date +%s.%N
au_cap iso date -u -d "@${now%.*}" +%Y-%m-%dT%H:%M:%SZ
printf '{"ts": %s, "iso": "%s", "kind": "autoupdate_apply", "from_sha": "%s", "to_sha": "%s", "restart_rc": %s}\n' \
    "$now" "$iso" "$installed_sha" "$remote_sha" "$restart_rc" \
    >> "$EVENTS" 2>/dev/null \
    || echo "autoupdate: warning: could not append autoupdate_apply to $EVENTS" >&2
