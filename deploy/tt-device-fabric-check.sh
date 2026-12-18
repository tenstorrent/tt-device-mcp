#!/usr/bin/env bash
# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Fabric traffic health check for the tt-device-broker health gate.
#
# The broker resolves and runs the pinned validator directly when
# TT_DEVICE_MCP_FABRIC_CHECK_CMD is unset (see health.monitors.fabric.build_command), so
# this script is no longer required on a stock host. It stays as a template for an operator
# who wants their own wrapper — a different validator invocation, extra checks bolted on, a
# non-default layout — set TT_DEVICE_MCP_FABRIC_CHECK_CMD to it (or a copy) and the broker
# runs it unconditionally in place of the built-in path, judged on its exit code alone:
#
#   exit 0   => fabric verified healthy.
#   exit 77  => the check could not run at all (binary/descriptor absent, or the
#               descriptor does not describe this host). The broker records this and
#               SKIPS — it does not reset, because nothing about the device was learned.
#   exit 78  => HARDWARE FAULT: the cabling descriptor's links are missing with none extra (a cable
#               absent or dead) and the traffic-only rerun gave no verdict. The broker holds it as a
#               known fabric fault and pages once; it never resets or climbs the ladder for it.
#   exit *   => fabric UNHEALTHY -> the broker resets the device.
#
# The distinction between 0 and 77 is the whole contract. This script used to
# `exit 0` whenever it failed to build or could not find its inputs, which reports
# a mesh it never looked at as healthy — a check that cannot fail is not a check.
# "I did not run" and "I ran and the fabric is fine" must never share an exit code.
#
# The same line divides 77 from UNHEALTHY, and it is drawn at a single question: could
# a board reset possibly fix this? A dead link, yes. A descriptor that describes other
# hardware, never — so routing that to the reset path resets after every job, forever,
# and converges on nothing. "I cannot check this host" is not "this host is broken".
#
# It pushes one round of packets across every inter-chip ethernet link via
# tt-metal's run_cluster_validation — the only check that proves the fabric moves
# data, where tt-smi only proves chips enumerate. ~20-45s.
#
# The validator comes from the pinned build published under /opt by
# install-fabric-validator.sh (deploy/fabric-validator.pin), so every host validates
# with identical code. This script never builds anything: a build takes tens of
# minutes, and a health check that can block for tens of minutes is not a health
# check. If the pinned build has not landed yet, we report CANNOT CHECK and the
# broker leaves the device alone.
#
# A tenant runs it as an ordinary broker job (`tt-device-mcp run "/opt/tt-device-broker/fabric-check.sh"`).
# The pinned tree is root-owned, so a run that is not root, or cannot write that tree, runs the
# validator against a private per-run tree under $TMPDIR (removed at exit) and, if none can be made,
# exits 77 before the device is opened.
#
# Config (env):
#   TTDEV_VALIDATOR_ROOT      pinned-build root (default /opt/tt-device-broker/validator)
#   TTDEV_FABRIC_BIN          override the validator binary outright
#   TTDEV_FABRIC_DESCRIPTOR   cabling descriptor textproto — OPTIONAL, and only set it to one that
#                             describes THIS machine. Unset (the default) = traffic-only, which is
#                             what makes the check work on every machine config.
#   TTDEV_FABRIC_ITERS        traffic iterations (default 1)
set -u

EXIT_CANNOT_CHECK=77
EXIT_HARDWARE_FAULT=78

# Spec 03 I115: the broker's post-job fabric check runs light — the fabric is opened and every
# inter-chip link is counted against the cabling, without the all-link traffic pass (which
# power-cycled these very hosts). Only a wrapper the broker can signal with
# TT_DEVICE_MCP_FABRIC_LIGHT=1 gets here; anything else runs the full traffic pass.
LIGHT="${TT_DEVICE_MCP_FABRIC_LIGHT:-}"

# Once $OUT exists, every log line also goes to $LAST: a file overwritten each run that keeps the last
# run's verdict and its whole output where an operator can read it after the journal rotated.
LAST=""
log() {
    echo "fabric-check: $*" >&2
    [ -n "$LAST" ] && echo "fabric-check: $*" >>"$LAST"
    return 0
}
cannot_check() { log "$* -> CANNOT CHECK (exit $EXIT_CANNOT_CHECK; broker will not reset on this)"; exit "$EXIT_CANNOT_CHECK"; }

VROOT="${TTDEV_VALIDATOR_ROOT:-/opt/tt-device-broker/validator}"
CURRENT="$VROOT/current"
ITERS="${TTDEV_FABRIC_ITERS:-1}"

# Dedicated firmware/kernel cache so the (root-run) check never depends on $HOME
# and never pollutes a user's cache.
export TT_METAL_CACHE="${TTDEV_FABRIC_CACHE:-/var/cache/tt-device-broker/fabric-tt-metal-cache}"
mkdir -p "$TT_METAL_CACHE" 2>/dev/null || true

BIN="${TTDEV_FABRIC_BIN:-$CURRENT/build/tools/scaleout/run_cluster_validation}"
[ -x "$BIN" ] || cannot_check "pinned validator not built yet ('$BIN'); see tt-device-fabric-validator.service"

# run_cluster_validation resolves its kernels from the runtime root and has an RPATH
# into its own build tree, so it must run against the checkout it was built from —
# not against whatever tt-metal happens to be on the host.
RUNTIME_ROOT="${TTDEV_FABRIC_RUNTIME_ROOT:-$CURRENT}"
[ -d "$RUNTIME_ROOT" ] || cannot_check "validator runtime root '$RUNTIME_ROOT' missing"

# tt-metal writes generated/{fabric,inspector,watcher} under the runtime root as it runs. The pinned
# tree is root-owned, so a run as another user (a tenant's broker job) dies on the first of them with
# "Failed to open output file" and reads as a fabric fault. A run that is not root, or whose runtime
# root cannot be written, runs against a private per-run tree instead: a symlink to every top-level
# entry of the pinned tree except generated/, which is a real directory of its own (fabric/, inspector/
# and watcher/ made), with the kernel cache there too when the configured one is not writable. Removed
# at exit. A root run that can write its tree is not touched. If the tree cannot be made, say so
# before the device is opened: nothing was measured.
SCRATCH=""
cleanup() {
    rm -f "${RUNLOG:-}" "${DOUT:-}"
    [ -z "$SCRATCH" ] || rm -rf "$SCRATCH"
}
trap cleanup EXIT
writable() { [ -w "$1" ] && [ -x "$1" ]; }
unwritable="$RUNTIME_ROOT/generated"
[ -d "$unwritable" ] || unwritable="$RUNTIME_ROOT"
if [ "$(id -u)" -ne 0 ] || ! writable "$unwritable"; then
    SCRATCH="$(mktemp -d "${TMPDIR:-/tmp}/fabric-check.XXXXXX")" ||
        cannot_check "cannot run without a writable output dir: no private tree could be made under '${TMPDIR:-/tmp}'"
    trap 'exit 143' HUP INT TERM
    mkdir -p "$SCRATCH/root/generated"/{fabric,inspector,watcher} || cannot_check "cannot create a private runtime tree under '$SCRATCH'"
    shopt -s dotglob nullglob
    for e in "$RUNTIME_ROOT"/*; do
        [ "${e##*/}" = generated ] || ln -s "$e" "$SCRATCH/root/${e##*/}" || cannot_check "cannot link '$e' into the private runtime tree"
    done
    shopt -u dotglob nullglob
    log "running as uid $(id -u) against a private runtime tree under $SCRATCH instead of '$RUNTIME_ROOT'"
    RUNTIME_ROOT="$SCRATCH/root"
    export TT_METAL_LOGS_PATH="$RUNTIME_ROOT"
    if ! writable "$TT_METAL_CACHE"; then
        mkdir "$SCRATCH/cache" || cannot_check "cannot create a private kernel cache under '$SCRATCH'"
        export TT_METAL_CACHE="$SCRATCH/cache"
    fi
fi
export TT_METAL_RUNTIME_ROOT="$RUNTIME_ROOT"
export TT_METAL_HOME="$RUNTIME_ROOT"

# The cabling descriptor is OPTIONAL, and that is what makes this check portable.
#
# It buys one thing: comparing the discovered topology against a golden one, which catches a link
# that is missing entirely (traffic can only test links discovery FOUND). It is not what proves the
# fabric moves data. The validator derives validate_connectivity purely from whether a descriptor was
# passed (run_cluster_validation.cpp:232), skips the whole FSD path when it was not (:298), and runs
# generate_link_metrics on the DISCOVERED topology either way (:426) — so --send-traffic --hard-fail
# still pushes packets over every real link and still fails on a bad one.
#
# Defaulting it to the galaxy descriptor made this check galaxy-only for no reason: on any other
# machine the FSD-vs-GSD comparison aborts on hardware it does not describe (a loudbox is a P150_LB,
# motherboard H13DSG-O-CPU; the galaxy descriptor declares S7T-MB), taking the traffic pass down with
# it. So the descriptor is now opt-in per host, and every machine gets the traffic check.
DESC="${TTDEV_FABRIC_DESCRIPTOR:-}"
desc_argv=()
if [ -n "$DESC" ]; then
    [ -f "$DESC" ] || cannot_check "cabling descriptor '$DESC' missing"
    desc_argv=(--cabling-descriptor-path "$DESC")
    log "descriptor: $DESC (adds golden-topology validation)"
else
    log "no descriptor configured: traffic-only check over every discovered inter-chip link"
fi

OUT="${TTDEV_FABRIC_OUTPUT:-$TT_METAL_CACHE/cluster_validation_logs}"
mkdir -p "$OUT" 2>/dev/null || true
# A private run whose output dir cannot be written (the validator dies writing --output-path) keeps it,
# and so its last-run.log, in the private tree.
if [ -n "$SCRATCH" ] && ! writable "$OUT"; then
    OUT="$SCRATCH/out"
    mkdir "$OUT" || cannot_check "cannot create a private output dir under '$SCRATCH'"
fi
# The whole output of each run, so a 77 shows its cause and not only its last line. Overwritten each
# run; a run whose output passes TTDEV_FABRIC_LAST_RUN_MAX_BYTES (default 4 MiB) keeps both ends.
if : >"$OUT/last-run.log" 2>/dev/null; then
    LAST="$OUT/last-run.log"
    echo "fabric-check: run started $(date -Is)" >>"$LAST"
fi
# A cap that is not a plain byte count (e.g. "4M") would break the arithmetic below after the
# validator ran and turn its verdict into a fault: say so and use the default.
LAST_MAX="${TTDEV_FABRIC_LAST_RUN_MAX_BYTES:-4194304}"
if ! [[ "$LAST_MAX" =~ ^[0-9]{1,15}$ ]] || [ "$LAST_MAX" -lt 1024 ]; then
    log "TTDEV_FABRIC_LAST_RUN_MAX_BYTES='$LAST_MAX' is not a byte count >= 1024; using 4194304"
    LAST_MAX=4194304
fi
save_to_last() {
    [ -n "$LAST" ] && [ -r "$1" ] || return 0
    local size
    size="$(wc -c <"$1")"
    if [ "$size" -le "$LAST_MAX" ]; then
        cat "$1" >>"$LAST"
    else
        head -c "$((LAST_MAX / 2))" "$1" >>"$LAST"
        printf '\nfabric-check: ... %s bytes cut ...\n' "$((size - LAST_MAX))" >>"$LAST"
        tail -c "$((LAST_MAX / 2))" "$1" >>"$LAST"
    fi
    return 0
}

# The 1G hugepage pool. A Tenstorrent function behind an identity-mapped IOMMU, or none, cannot be
# opened until its 1G hugepage exists (one per function), and boot fills the pool late
# (tenstorrent-hugepages.service), after the hugetlbfs mount is up with 0 pages. A validator run then
# dies with "Failed to pin pages for hugepage" having tested no link, so say why without running it.
# An unreadable pool, or no function that needs a page, waits for nothing (as the broker's own check).
# The same walk groups the functions by PCI host bridge (a tray) for the dispatch stage below.
HP_NR="${TTDEV_HUGEPAGES_1G_NR:-/sys/kernel/mm/hugepages/hugepages-1048576kB/nr_hugepages}"
PCI_DEVICES="${TTDEV_PCI_DEVICES_DIR:-/sys/bus/pci/devices}"
hp_need=0
declare -A tray=()
no_tray=""
for fn in "$PCI_DEVICES"/*; do
    [ "$(cat "$fn/vendor" 2>/dev/null)" = "0x1e52" ] || continue
    if [ ! -e "$fn/iommu_group" ] || [ "$(cat "$fn/iommu_group/type" 2>/dev/null)" = "identity" ]; then
        hp_need=$((hp_need + 1))
    fi
    root="$(readlink -f "$fn" | sed -n 's#.*/\(pci[0-9a-f]\{4\}:[0-9a-f]\{2\}\)/.*#\1#p')"
    if [ -n "$root" ]; then tray[$root]="${tray[$root]:+${tray[$root]},}${fn##*/}"; else no_tray=1; fi
done
hp_have="$(cat "$HP_NR" 2>/dev/null)"
if [ "$hp_need" -gt 0 ] && [[ "$hp_have" =~ ^[0-9]+$ ]] && [ "$hp_have" -lt "$hp_need" ]; then
    cannot_check "hugepage pool not ready: $hp_have/$hp_need 1G pages allocated ($HP_NR)"
fi

cd "$RUNTIME_ROOT" || cannot_check "cannot cd to '$RUNTIME_ROOT'"
RUNLOG="$(mktemp)" || cannot_check "cannot create a temp file for the validator output"
run_validator() {
    # Light mode (TT_DEVICE_MCP_FABRIC_LIGHT=1): the broker's post-job check opens the fabric
    # and counts every inter-chip link against the cabling without pushing traffic — the traffic
    # pass is what has been power-cycling these hosts (spec 03 I115). With no descriptor the
    # light run is meaningless (nothing left to check), so it falls back to the traffic pass.
    light_ran=""
    if [ -n "$LIGHT" ] && [ "$#" -gt 0 ]; then
        light_ran=1
        log "running run_cluster_validation (light: no traffic pass)"
        "$BIN" "$@" --output-path "$OUT" --hard-fail >"$RUNLOG" 2>&1
    else
        log "running run_cluster_validation --num-iterations $ITERS"
        "$BIN" "$@" --output-path "$OUT" --hard-fail --send-traffic --num-iterations "$ITERS" >"$RUNLOG" 2>&1
    fi
    rc=$?
    cat "$RUNLOG" >&2
    save_to_last "$RUNLOG"
}
run_validator "${desc_argv[@]}"

# TOPOLOGY MISMATCH: the links the validator discovered are not the ones the descriptor names. Its
# tray ids come from PCI bus numbers, so a tray whose uplink lands on another bus, or a cable that is
# not there, mismatches on every run. Not a measurement by itself:
# rerun once without the descriptor so traffic still crosses every discovered link, and classify
# that run with the chain below. A pass carries the marker as the last line before exit 0.
TOPO=""
n_missing=0 n_extra=0
if [ "$rc" -ne 0 ] && [ -n "$DESC" ] && grep -q "Connection mismatch detected" "$RUNLOG"; then
    read -r n_missing n_extra < <(awk '
        /found [0-9]+ missing port\/cable connections/ { s = "m"; next }
        /found [0-9]+ extra port\/cable connections/   { s = "e"; next }
        /Physical Discovery found|connections:/        { s = ""; next }
        s != "" && /PhysicalPortEndpoint/              { c[s]++ }
        END { printf "%d %d\n", c["m"], c["e"] }' "$RUNLOG")
    TOPO="TOPOLOGY MISMATCH vs $DESC: $n_missing missing, $n_extra extra port connections (tray ids come from PCI bus numbers)"
    log "$TOPO"
    log "rerunning once without the descriptor: traffic over every discovered link"
    run_validator
fi
topo_ok() { [ -z "$TOPO" ] || log "$TOPO"; }


# UNHEALTHY is a VERDICT, and only the validator can return one. It reaches that verdict in exactly
# one place — generate_link_metrics comes back with an unhealthy link and --hard-fail turns it into
#   TT_THROW("Encountered unhealthy ethernet connections, listed above")   (run_cluster_validation.cpp:440)
# — and that is the only outcome a board reset can act on.
#
# Every OTHER non-zero exit means the validator never finished measuring: the descriptor did not
# describe this host, a directory was not writable, the binary was killed, it aborted somewhere in
# setup. Treating those as UNHEALTHY resets the board over something no reset can fix, which is how a
# health gate turns into a reset loop. Both real failures were of exactly this shape: the galaxy
# descriptor aborting in FSD-vs-GSD on hardware it does not describe, and a permission error while
# creating the watcher's kernel file. Neither one had touched a link.
#
# So: measured-bad is UNHEALTHY; did-not-measure is CANNOT CHECK. Anything the script cannot place in
# the first bucket belongs in the second.
if [ "$rc" -eq 0 ]; then
    log "fabric healthy${light_ran:+ (light: links counted, no traffic pass)}"
elif grep -q "unhealthy ethernet connections" "$RUNLOG"; then
    log "fabric UNHEALTHY (rc=$rc): the validator measured bad links -> the broker will reset"
    [ "$rc" -eq "$EXIT_CANNOT_CHECK" ] && rc=1   # never collide with the cannot-check sentinel
elif grep -qE "waiting for active ethernet core|Try resetting the board" "$RUNLOG"; then
    # A wedged eth core stalls the validator's OWN device init before it can measure a link —
    # so it never reaches the "unhealthy ethernet connections" verdict and would otherwise fall
    # to CANNOT CHECK. But this one IS resettable (the firmware says so), and skipping it leaves
    # the wedge riding on: the check that would trigger recovery is the one the wedge blocks.
    log "fabric UNHEALTHY (rc=$rc): a wedged ethernet core stalled the validator's device init before any link was measured -> resettable, the broker will reset"
    [ "$rc" -eq "$EXIT_CANNOT_CHECK" ] && rc=1
elif grep -qE "Workload execution timed out after [0-9]+ seconds" "$RUNLOG"; then
    # The validator's own per-iteration watchdog: traffic went out and no link ever reported
    # back, so it never reaches the "unhealthy ethernet connections" verdict and would fall to
    # CANNOT CHECK. But a stalled traffic pass IS a measurement — the validator calls it "the
    # cluster is in an unhealthy state" — and it is the dominant reason this host learns nothing
    # about its fabric. Skipping it leaves the wedge riding on, exactly like the eth-core case.
    log "fabric UNHEALTHY (rc=$rc): traffic stalled until the validator's watchdog fired; no link reported back -> resettable"
    [ "$rc" -eq "$EXIT_CANNOT_CHECK" ] && rc=1
elif grep -q "Encountered unrecoverable state" "$RUNLOG"; then
    # Links the descriptor expects are still missing after the validator's own link retrains. Only
    # reachable with a descriptor set, and one is set only on a host it describes: a measured fault.
    log "fabric UNHEALTHY (rc=$rc): links the cabling descriptor expects are still missing after the validator's retrains -> resettable"
    [ "$rc" -eq "$EXIT_CANNOT_CHECK" ] && rc=1
else
    # The validator's FIRST error line, most specific first (same order as fabric.first_reason):
    # "terminate called after throwing ..." sits on the line ABOVE "  what():  <cause>", so a single
    # first-match grep kept the exception type and dropped the cause — a missing hugepage pool read
    # as a bare UmdException.
    reason=""
    for pat in 'what\(\):.*' 'filesystem error:.*' \
        '(\|\s*(critical|fatal|error)\s*\||\[(critical|error)\]|TT_THROW|TT_FATAL).*' 'terminate called.*'; do
        hit="$(grep -m1 -noiE "$pat" "$RUNLOG" | head -1)"
        [ -n "$hit" ] || continue
        reason="${hit#*:}"
        # A TT_FATAL/TT_THROW header names only the source line and the failed condition; metal
        # prints the message itself on the line after a bare "info:" right below it.
        info=""
        if printf '%s' "$reason" | grep -qE 'TT_(FATAL|THROW) @ '; then
            info="$(awk -v n="${hit%%:*}" 'NR == n + 1 && !/^[ \t]*info:[ \t]*$/ { exit }
                NR == n + 2 { sub(/^[ \t]+/, ""); print; exit }' "$RUNLOG")"
        fi
        if [ -n "$info" ]; then
            reason="$(printf '%s' "$reason" | cut -c1-200) -- $(printf '%s' "$info" | cut -c1-200)"
        else
            reason="$(printf '%s' "$reason" | cut -c1-300)"
        fi
        break
    done
    [ -n "$reason" ] || reason="last output: $(grep -vE '^\s*$' "$RUNLOG" | sed -n '$p' | cut -c1-200)"
    # The pool emptied or was short of free pages after the check above: the same not-yet-ready, by name.
    grep -q "Failed to pin pages for hugepage" "$RUNLOG" && reason="hugepage pool not ready: $reason"
    # The reason goes on the FINAL line: an operator's wrapper is summarized by its last line, and
    # a cause printed above it was dropped from every log that quoted the check.
    log "no link was tested, so this says nothing about the fabric -- $([ -n "$SCRATCH" ] && [ "${OUT#"$SCRATCH"/}" != "$OUT" ] && echo "the whole output is above (this run's log is removed with its private tree)" || echo "see $OUT/last-run.log")"
    [ -z "$TOPO" ] || reason="topology mismatch, traffic-only rerun: $reason"
    if [ -n "$TOPO" ] && [ "$n_missing" -gt 0 ] && [ "$n_extra" -eq 0 ]; then
        # Links the descriptor names are missing and nothing extra was found, so no tray moved: a
        # cable is absent or dead. That is a hardware verdict, not "cannot check": a reset, a tray
        # re-power or a power cycle cannot bring it back, and a 77 sends the broker round its ladder.
        log "HARDWARE FAULT: $n_missing port/cable connection(s) of $DESC missing and none extra (a cable is absent or dead; no reset can fix it, needs an operator); $reason (exit $EXIT_HARDWARE_FAULT; broker holds without a reset)"
        exit "$EXIT_HARDWARE_FAULT"
    fi
    cannot_check "validator did not complete a measurement (rc=$rc): $reason"
fi
# A measured-bad verdict must never collide with the cannot-check or hardware-fault sentinels.
case "$rc" in "$EXIT_CANNOT_CHECK" | "$EXIT_HARDWARE_FAULT") rc=1 ;; esac
[ "$rc" -eq 0 ] || exit "$rc"

# ---- dispatch ----------------------------------------------------------------------------------
# A green fabric is not a usable mesh. The validator drives inter-chip ETHERNET traffic and never
# enqueues a program, so it returns 0 on a mesh whose DISPATCH path is dead — measured: exit 0
# seventy seconds before a cold worker hung in warmup, and again with all 8 chips throwing at
# program.cpp:260 while the ARC heartbeat read healthy. A reset can leave the bus fine and dispatch
# wedged, which is how a queue spends hours failing every job at the operation timeout.
#
# Folded in here rather than made its own check: this runs only where the broker already pays for a
# fabric pass, and a second entry point would mean a second device open for one more verdict.
# Runs LAST and only on a green fabric — the gentler, cheaper measurement first, and a fabric that
# already failed has its answer.
#
# The probe is the pinned build's own mesh example, not a python snippet: it opens the whole mesh in
# ONE process and dispatches to every chip in 14s, where opening eight chips one at a time from
# python costs ~14s EACH. That difference is the whole design. The first version of this check was
# the python loop, and on a healthy mesh it took ~120s, tripped its own cap, and was read as a wedge
# — it reset the box repeatedly for being slow. A probe that cannot finish comfortably inside its
# cap cannot be trusted to say anything.
DBIN="${TTDEV_DISPATCH_BIN:-$CURRENT/build/programming_examples/distributed/distributed_program_dispatch}"
[ -x "$DBIN" ] || {
    log "pinned dispatch probe not built ('$DBIN'); fabric verdict stands on its own"
    topo_ok
    exit 0
}
DTMO="${TTDEV_DISPATCH_TIMEOUT:-90}"
[[ "$DTMO" =~ ^[0-9]+$ ]] || DTMO=90  # whole seconds: the shared cap below counts them
DOUT="$(mktemp)" || cannot_check "cannot create a temp file for the dispatch probe"

# One run of the probe. $1: the TT_VISIBLE_DEVICES list of one tray; none = the whole mesh.
# Every run shares one cap of DTMO seconds and gets the time left of it, so the stage never outlasts
# DTMO however many trays it runs; a run with no time left is capped without starting.
# The operation timeout is what turns a hang into a verdict. Without it a wedged core sits in
# metal's own 180s-per-device wait, outlasts the cap, and all we learn is that we timed out; with
# it metal throws by name and the probe exits non-zero having actually measured something.
dispatch_end=$((SECONDS + DTMO))
dispatch() {
    local left=$((dispatch_end - SECONDS))
    if [ "$left" -le 0 ]; then
        : >"$DOUT"
        drc=137
        return
    fi
    (
        [ "$#" -eq 0 ] || export TT_VISIBLE_DEVICES="$1"
        TT_METAL_OPERATION_TIMEOUT_SECONDS="${TTDEV_DISPATCH_OP_TIMEOUT:-25}" \
            exec timeout --signal=KILL "$left" "$DBIN" >"$DOUT" 2>&1
    )
    drc=$?
}

# Tray by tray: the probe runs once per PCI host bridge (a tray) with only that bridge's chips visible,
# one run after another, so at most 8 chips come up together and every chip still runs a program. The
# links were measured above with the whole mesh open. Within a tray the 8 chips come up together: the
# pinned build's probe opens a fixed 2x4 mesh and has no per-chip start delay, and opening chips one at
# a time costs ~14s each (above). Anything but 2+ bridges of exactly the probe's 8 chips dispatches to
# the whole mesh.
PROBE_CHIPS=8
groups=()
[ -n "$no_tray" ] || mapfile -t groups < <(for root in "${!tray[@]}"; do echo "$root ${tray[$root]}"; done | sort)
split=""
uneven=""
for g in "${groups[@]}"; do
    IFS=, read -ra chips <<<"${g#* }"
    n="${#chips[@]}"
    split="${split:+$split, }${g%% *}:$n"
    [ "$n" = "$PROBE_CHIPS" ] || uneven=1
done
if [ "${#groups[@]}" -lt 2 ] || [ -n "$uneven" ]; then
    log "tray-by-tray dispatch needs >= 2 PCI host bridges of $PROBE_CHIPS chips each, found ${split:-none}; dispatching to the whole mesh"
    groups=()
fi

where=""
if [ "${#groups[@]}" -eq 0 ]; then
    log "fabric healthy; dispatching a program to every chip via the mesh (typ 14s, cap ${DTMO}s)"
    dispatch
else
    log "fabric healthy; dispatching a program to every chip, ${#groups[@]} trays one at a time (cap ${DTMO}s for all)"
    for g in "${groups[@]}"; do
        where=" on tray ${g%% *}"
        log "dispatch${where}: ${g#* }"
        dispatch "${g#* }"
        [ "$drc" -eq 0 ] || break
        log "dispatch OK${where}"
    done
    [ "$drc" -eq 0 ] && where=" (${#groups[@]} trays one at a time)"
fi

case "$drc" in
    0)   log "dispatch OK: every chip ran a program${where}"; topo_ok; exit 0 ;;
    # Killed at the cap. We did NOT measure a wedge — we failed to measure at all, and this is the
    # exact verdict that reset this host in a loop when the probe itself was the slow thing. A real
    # dispatch hang comes back through the operation timeout as a non-zero exit above, so nothing
    # is lost by refusing to guess here. GNU timeout exits 137 here (it kills its own process group);
    # uutils timeout (Ubuntu 26.04 and later) kills only the probe and exits 124.
    124|137) save_to_last "$DOUT"
         log "dispatch probe last output: $(grep -vE '^\s*$' "$DOUT" | sed -n '$p' | cut -c1-160)"
         cannot_check "dispatch probe hit its ${DTMO}s cap without a verdict${where} (typical is 14s)" ;;
    *)   # what() carries the cause; "terminate called" sits above it and names only the type.
         reason=""
         for pat in 'what\(\):.*' 'TT_THROW.*' 'Timed out.*' 'terminate called.*'; do
             reason="$(grep -m1 -oE "$pat" "$DOUT")"
             [ -n "$reason" ] && break
         done
         grep -vE '^\s*$' "$DOUT" | sed -n '1,40p' | sed 's/^/fabric-check|  /' >&2
         echo "fabric-check|  ... last 20 lines:" >&2
         grep -vE '^\s*$' "$DOUT" | tail -n 20 | sed 's/^/fabric-check|  /' >&2
         save_to_last "$DOUT"
         log "the bus and the links are fine and the mesh still cannot run a program -> UNHEALTHY, the broker will reset"
         log "dispatch FAILED on a green fabric${where} (rc=$drc)${reason:+: $reason}"
         exit 1 ;;
esac
