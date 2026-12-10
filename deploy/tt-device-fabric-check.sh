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
#   exit 79  => PARTIAL: a run the operator narrowed with --stages or --dispatch-trays (below) finished with
#               nothing failing. It measured only part of the check, so it is no verdict: the broker never
#               treats it as a pass (it lifts no hold, stamps no fresh full pass) and never resets on it.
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
# Config (env):
#   TTDEV_VALIDATOR_ROOT      pinned-build root (default /opt/tt-device-broker/validator)
#   TTDEV_FABRIC_BIN          override the validator binary outright
#   TTDEV_FABRIC_DESCRIPTOR   cabling descriptor textproto — OPTIONAL, and only set it to one that
#                             describes THIS machine. Unset (the default) = traffic-only, which is
#                             what makes the check work on every machine config.
#   TTDEV_FABRIC_ITERS        traffic iterations (default 1)
#   TTDEV_FABRIC_STAGE_GAP_SEC  idle seconds after the validator closes the chips before the dispatch stage (or its
#                             descriptor-less rerun) reopens them (default 1). Counted from that close.
#   TTDEV_FABRIC_TRAY_GAP_SEC idle seconds after one tray's dispatch closes its chips before the next tray's opens
#                             (default 1). The gaps before and between the dispatches come out of the dispatch cap
#                             (TTDEV_DISPATCH_TIMEOUT), never past it: 1 + 3 x 1 = 4 s on a four-tray, 32-chip mesh.
#                             The descriptor-less rerun's gap (a topology mismatch only) is a further 1 s before it.
#
# Options (command line only, never env: what the broker's own check runs must not change by environment). The
# broker's own call sites pass none, so they run both stages, validator first, over every tray in root-complex order.
#   --stages validator|dispatch|all   run only the validator stage, only the dispatch stage (the validator, its
#                             descriptor and the topology rerun are left out), or both (default).
#   --dispatch-trays <list>   dispatch only these trays, in this order: PCI root complexes (pci0000:80), comma
#                             separated. Each must hold exactly the probe's 8 chips; no whole-mesh fallback.
# A run that leaves a stage out or names trays says `PARTIAL run` and exits 79 when nothing failed; a failure
# keeps its own exit code (1 unhealthy, 77 cannot check).
#
# Each stage prints `fabric-check: step <UTC time> <stage> stage: <what>` (validator, each tray's dispatch, each gap;
# the tray is named where the step is one tray's, `every tray` or `whole mesh` where it is all), and the
# tt-metal binaries run line-buffered (stdbuf, where installed) into $OUT/validator.out and $OUT/dispatch.out, so a
# check killed mid-run shows where it was and leaves what the tool had printed. The validator's traffic launch is a
# step too (`traffic started`). Every failed run's log is kept as $OUT/fabric-fail-<UTC stamp>.log, the newest 20.
set -u

EXIT_CANNOT_CHECK=77
EXIT_HARDWARE_FAULT=78
EXIT_PARTIAL=79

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
# A timestamped stage line: what a killed check shows as the last thing it did.
step() { log "step $(date -u +%Y-%m-%dT%H:%M:%SZ) $*"; }
cannot_check() { log "$* -> CANNOT CHECK (exit $EXIT_CANNOT_CHECK; broker will not reset on this)"; exit "$EXIT_CANNOT_CHECK"; }

STAGES=all
DISPATCH_TRAYS=""
while [ "$#" -gt 0 ]; do
    case "$1" in
        --stages=* | --dispatch-trays=*) set -- "${1%%=*}" "${1#*=}" "${@:2}" ;;
        --stages | --dispatch-trays)
            [ "$#" -ge 2 ] || cannot_check "option $1 needs a value (usage: --stages validator|dispatch|all, --dispatch-trays pci0000:80,pci0000:00)"
            if [ "$1" = --stages ]; then STAGES="$2"; else DISPATCH_TRAYS="$2"; fi
            shift 2 ;;
        *) cannot_check "unknown option '$1' (usage: --stages validator|dispatch|all, --dispatch-trays pci0000:80,pci0000:00)" ;;
    esac
done
case "$STAGES" in all | validator | dispatch) ;; *) cannot_check "--stages '$STAGES' is none of validator, dispatch, all" ;; esac
if [ -n "$DISPATCH_TRAYS" ]; then
    [ "$STAGES" != validator ] || cannot_check "--dispatch-trays with --stages validator: no dispatch stage runs"
    [[ "$DISPATCH_TRAYS" =~ ^pci[0-9a-f]{4}:[0-9a-f]{2}(,pci[0-9a-f]{4}:[0-9a-f]{2})*$ ]] ||
        cannot_check "--dispatch-trays '$DISPATCH_TRAYS' is not a comma list of PCI root complexes like pci0000:80"
fi
# A run that does less than the whole check never reads as a pass (spec 03 I8/I11).
PARTIAL=""
[ "$STAGES" = all ] && [ -z "$DISPATCH_TRAYS" ] || PARTIAL="stages $STAGES${DISPATCH_TRAYS:+, trays $DISPATCH_TRAYS}"
partial_exit() {
    log "PARTIAL run ($PARTIAL): part of the check, not a verdict on the fabric -> exit $EXIT_PARTIAL (the broker never reads it as a pass: no hold lifts, no fresh full pass)"
    exit "$EXIT_PARTIAL"
}
# The end of a run in which nothing failed.
finish_ok() { [ -z "$PARTIAL" ] || partial_exit; exit 0; }

VROOT="${TTDEV_VALIDATOR_ROOT:-/opt/tt-device-broker/validator}"
CURRENT="$VROOT/current"
ITERS="${TTDEV_FABRIC_ITERS:-1}"

# Dedicated firmware/kernel cache so the (root-run) check never depends on $HOME
# and never pollutes a user's cache.
export TT_METAL_CACHE="${TTDEV_FABRIC_CACHE:-/var/cache/tt-device-broker/fabric-tt-metal-cache}"
mkdir -p "$TT_METAL_CACHE" 2>/dev/null || true

BIN="${TTDEV_FABRIC_BIN:-$CURRENT/build/tools/scaleout/run_cluster_validation}"
[ "$STAGES" = dispatch ] || [ -x "$BIN" ] || cannot_check "pinned validator not built yet ('$BIN'); see tt-device-fabric-validator.service"

# run_cluster_validation resolves its kernels from the runtime root and has an RPATH
# into its own build tree, so it must run against the checkout it was built from —
# not against whatever tt-metal happens to be on the host.
RUNTIME_ROOT="${TTDEV_FABRIC_RUNTIME_ROOT:-$CURRENT}"
[ -d "$RUNTIME_ROOT" ] || cannot_check "validator runtime root '$RUNTIME_ROOT' missing"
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
if [ "$STAGES" = dispatch ]; then
    log "validator stage left out (--stages dispatch)"
elif [ -n "$DESC" ]; then
    [ -f "$DESC" ] || cannot_check "cabling descriptor '$DESC' missing"
    desc_argv=(--cabling-descriptor-path "$DESC")
    log "descriptor: $DESC (adds golden-topology validation)"
else
    log "no descriptor configured: traffic-only check over every discovered inter-chip link"
fi

OUT="${TTDEV_FABRIC_OUTPUT:-$TT_METAL_CACHE/cluster_validation_logs}"
mkdir -p "$OUT" 2>/dev/null || true
# The whole output of each run, so a 77 shows its cause and not only its last line. Overwritten each
# run; a run whose output passes TTDEV_FABRIC_LAST_RUN_MAX_BYTES (default 4 MiB) keeps both ends.
# Spec 03 I125: a failed run's whole log is kept as fabric-fail-<UTC stamp>.log beside last-run.log, the
# newest FAIL_KEEP of them. A run copies its own on any exit but 0 and 79 (on_exit). A run SIGKILLed by
# the broker's dead-chip isolation runs no trap and writes no "run exit" line: the next run keeps its
# log here, before overwriting it, with the tt-metal output it left (run_file).
FAIL_KEEP=20
keep_fail_log() {  # $1: UTC stamp, $2: the log; any file not older than it was written after its last line
    local dst="$OUT/fabric-fail-$1.log" f extra=()
    for f in "$OUT/validator.out" "$OUT/dispatch.out"; do
        [ -s "$f" ] && ! [ "$f" -ot "$2" ] && extra+=("$f")
    done
    cat "$2" ${extra[@]+"${extra[@]}"} >"$dst" 2>/dev/null || return 0
    ls -1 "$OUT"/fabric-fail-????????T??????Z.log 2>/dev/null | sort -r | tail -n +$((FAIL_KEEP + 1)) | while IFS= read -r f; do rm -f -- "$f"; done
    return 0
}
if [ -s "$OUT/last-run.log" ] && ! grep -q '^fabric-check: run exit ' "$OUT/last-run.log" 2>/dev/null; then
    keep_fail_log "$(date -u -r "$OUT/last-run.log" +%Y%m%dT%H%M%SZ)" "$OUT/last-run.log"
fi
if : >"$OUT/last-run.log" 2>/dev/null; then
    LAST="$OUT/last-run.log"
    echo "fabric-check: run started $(date -Is)" >>"$LAST"
fi
RUNLOG="" DOUT=""
on_exit() {
    if [ -n "$LAST" ]; then
        echo "fabric-check: run exit $1 $(date -Is)" >>"$LAST"
        case "$1" in 0 | "$EXIT_PARTIAL") ;; *) keep_fail_log "$(date -u +%Y%m%dT%H%M%SZ)" "$LAST" ;; esac
    fi
    rm -f ${RUNLOG:+"$RUNLOG"} ${DOUT:+"$DOUT"}
}
trap 'on_exit $?' EXIT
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
all_bdfs=""
for fn in "$PCI_DEVICES"/*; do
    [ "$(cat "$fn/vendor" 2>/dev/null)" = "0x1e52" ] || continue
    all_bdfs="${all_bdfs:+$all_bdfs,}${fn##*/}"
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

# --dispatch-trays: refused here, before any stage opens a chip, when a named tray is absent or is not the probe's 8
# chips (a named tray never falls back to the whole mesh).
PROBE_CHIPS=8
sel=()
if [ -n "$DISPATCH_TRAYS" ]; then
    found="${!tray[*]}"
    IFS=, read -ra want <<<"$DISPATCH_TRAYS"
    for w in "${want[@]}"; do
        [ -n "${tray[$w]:-}" ] || cannot_check "--dispatch-trays names $w, which has no Tenstorrent chip here (trays found: ${found:-none})"
        IFS=, read -ra chips <<<"${tray[$w]}"
        [ "${#chips[@]}" = "$PROBE_CHIPS" ] || cannot_check "--dispatch-trays: $w holds ${#chips[@]} chips, not the probe's $PROBE_CHIPS; no whole-mesh fallback on a named tray"
        sel+=("$w ${tray[$w]}")
    done
fi

cd "$RUNTIME_ROOT" || cannot_check "cannot cd to '$RUNTIME_ROOT'"
# The gaps below are counted in microseconds from the close, never in whole $SECONDS, which tick on the wall clock's
# second and would read a second already idle right after a close. dispatch_end is the dispatch stage's shared cap, in
# microseconds on the same clock (unset until it starts, so the rerun's gap, which comes before it, is not cut by it);
# last_close is when the chips were last closed by a tt-metal run here.
STAGE_GAP="${TTDEV_FABRIC_STAGE_GAP_SEC:-1}"
[[ "$STAGE_GAP" =~ ^[0-9]+$ ]] || STAGE_GAP=1
TRAY_GAP="${TTDEV_FABRIC_TRAY_GAP_SEC:-1}"
[[ "$TRAY_GAP" =~ ^[0-9]+$ ]] || TRAY_GAP=1
dispatch_end=""
# Sets now to the wall clock in microseconds.
now_us() { now=${EPOCHREALTIME/[.,]/}; }
now_us
last_close=$now
# Line-buffered output, so lines are not lost when the run is killed.
LINEBUF=()
command -v stdbuf >/dev/null 2>&1 && LINEBUF=(stdbuf -oL -eL)
# Waits what is left of $1 seconds since the chips were last closed, never past the dispatch cap. $2 names what
# waits, $3 its stage (validator or dispatch) for the step line.
settle() {
    now_us
    local us=$(($1 * 1000000 - (now - last_close)))
    [ -z "$dispatch_end" ] || [ "$us" -le $((dispatch_end - now)) ] || us=$((dispatch_end - now))
    [ "$us" -gt 0 ] || return 0
    step "$3 stage: settling $(((us + 999999) / 1000000))s before $2"
    sleep "$((us / 1000000)).$(printf %06d $((us % 1000000)))"
}
# A tt-metal run's output goes to a fixed file under $OUT (a temp file when $OUT is not writable), so a check killed
# mid-run leaves the line-buffered output where an operator can read it; the next run overwrites it.
run_file() {
    if [ -n "$LAST" ] && : >"$OUT/$1" 2>/dev/null; then echo "$OUT/$1"; else mktemp; fi
}
RUNLOG="$(run_file validator.out)" || cannot_check "cannot create a file for the validator output"
# Spec 03 I125: the traffic round runs inside the validator, so no step line marked it and a killed check
# could not say whether traffic was out. The patched launch loop (fabric-validator-ramp.patch) prints one
# "Traffic start ramp:" line once every chip's traffic is launched: echo it as a step while the run goes.
traffic_watch() {
    local line=""
    while kill -0 "$1" 2>/dev/null; do
        line="$(grep -m1 -o 'Traffic start ramp:.*' "$RUNLOG" 2>/dev/null)" && break
        sleep 0.2
    done
    [ -n "$line" ] && step "validator stage: traffic started on every tray (${line#Traffic start ramp: })"
    return 0
}
run_validator() {
    # Light mode (TT_DEVICE_MCP_FABRIC_LIGHT=1): the broker's post-job check opens the fabric
    # and counts every inter-chip link against the cabling without pushing traffic — the traffic
    # pass is what has been power-cycling these hosts (spec 03 I115). With no descriptor the
    # light run is meaningless (nothing left to check), so it falls back to the traffic pass.
    light_ran=""
    step "validator stage: run_cluster_validation started on every tray"
    if [ -n "$LIGHT" ] && [ "$#" -gt 0 ]; then
        light_ran=1
        log "running run_cluster_validation (light: no traffic pass)"
        ${LINEBUF[@]+"${LINEBUF[@]}"} "$BIN" "$@" --output-path "$OUT" --hard-fail >"$RUNLOG" 2>&1
    else
        log "running run_cluster_validation --num-iterations $ITERS"
        ${LINEBUF[@]+"${LINEBUF[@]}"} "$BIN" "$@" --output-path "$OUT" --hard-fail --send-traffic --num-iterations "$ITERS" >"$RUNLOG" 2>&1 &
        traffic_watch $!
        wait $!
    fi
    rc=$?
    now_us
    last_close=$now
    step "validator stage: run_cluster_validation ended on every tray (exit $rc)"
    cat "$RUNLOG" >&2
    save_to_last "$RUNLOG"
}
TOPO=""
topo_ok() { [ -z "$TOPO" ] || log "$TOPO"; }
# The validator stage runs down to the closing fi below (not indented, to keep the diff readable).
if [ "$STAGES" != dispatch ]; then
run_validator "${desc_argv[@]}"

# TOPOLOGY MISMATCH: the links the validator discovered are not the ones the descriptor names. Its
# tray ids come from PCI bus numbers, so a tray whose uplink lands on another bus, or a cable that is
# not there, mismatches on every run. Not a measurement by itself:
# rerun once without the descriptor so traffic still crosses every discovered link, and classify
# that run with the chain below. A pass carries the marker as the last line before exit 0.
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
    settle "$STAGE_GAP" "the descriptor-less rerun" validator
    run_validator
fi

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
    log "no link was tested, so this says nothing about the fabric -- see $OUT/last-run.log"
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
fi
if [ "$STAGES" = validator ]; then
    topo_ok
    partial_exit
fi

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
    [ "$STAGES" != dispatch ] && [ -z "$DISPATCH_TRAYS" ] || cannot_check "pinned dispatch probe not built ('$DBIN'), and this run was asked to dispatch"
    log "pinned dispatch probe not built ('$DBIN'); fabric verdict stands on its own"
    topo_ok
    finish_ok
}
DTMO="${TTDEV_DISPATCH_TIMEOUT:-90}"
[[ "$DTMO" =~ ^[0-9]+$ ]] || DTMO=90  # whole seconds, counted to the microsecond below
DOUT="$(run_file dispatch.out)" || cannot_check "cannot create a file for the dispatch probe"

# One run of the probe. $1: the TT_VISIBLE_DEVICES list of one tray; none = the whole mesh.
# Every run shares one cap of DTMO seconds and gets the time left of it, so the stage never outlasts
# DTMO however many trays it runs; a run with no time left is capped without starting.
# The operation timeout is what turns a hang into a verdict. Without it a wedged core sits in
# metal's own 180s-per-device wait, outlasts the cap, and all we learn is that we timed out; with
# it metal throws by name and the probe exits non-zero having actually measured something.
#
# --foreground keeps the probe in THIS script's process group. Plain GNU timeout puts itself and the
# probe in a new group, out of reach of the broker's AER guard (03 I118), which SIGSTOPs and, on a
# second rise, kills the check's group: a dispatch under it ran unguarded. The cap is still enforced
# on the probe itself; its own helper processes are not signalled by it.
#
# AER watch. The broker's guard reacts in seconds and cannot tell this stage from the link test, so the
# ramp below would be over before it acted. The script therefore watches itself: it reads the AER
# counters of every chip and of its root port (sysfs, no device access) once before the first tray
# and again once per ramp gap while a probe runs and once after it. It stops on a rise in any
# uncorrectable counter on a chip or its root port (the broker's guard stops on these too, 03 I92, I118);
# on a counted corrected record (Advisory Non-Fatal) on a root port; and on AER_STOP_COUNT of them on
# a chip. Two cases are deliberately stricter than the guard: one uncorrectable record on a chip stops
# here at once, and the counts accumulate over the whole stage, not over the guard's short window.
# Routine corrected link noise (RxErr, BadTLP, ...) and fewer corrected records on a chip are the broker's
# to pause on and resume from (03 I118), so a box with steady background
# noise still passes. A stop kills the probe, fails the check (exit 1, unhealthy: the broker holds and
# recovers) and names the chip and its root port. Dispatch is never skipped and a stop is never read as a pass.
RAMP_GAP_MS="${TTDEV_FABRIC_RAMP_GAP_MS:-100}"
[[ "$RAMP_GAP_MS" =~ ^[0-9]+$ ]] || RAMP_GAP_MS=100
[ "$RAMP_GAP_MS" -ge 20 ] || RAMP_GAP_MS=20  # a poll loop with no pause is a busy loop
RAMP_POLL="$((RAMP_GAP_MS / 1000)).$(printf %03d $((RAMP_GAP_MS % 1000)))"
aer_dirs=()
declare -A aer_owner=() aer_base=() aer_now=() port_of=()
declare -A aer_root=()
aer_hit=""
aer_killed=""
# Mirrors telemetry.AER_STOP_COUNT; tests/test_fabric_dispatch_ramp.py pins the two equal. On a root
# port one counted record is enough (telemetry.AER_CHECK_ROOT_STOP_COUNT).
AER_STOP_COUNT=4

# What each directory given counts, as the broker reads it (health/monitors/pci.py): "dir unc adv" per
# line. unc is every uncorrectable record: aer_dev_nonfatal and aer_dev_fatal (a TOTAL_ERR_* line if
# present, else the sum of the lines) plus a root port's aer_rootport_total_err_*. adv is the one
# counted corrected row, NonFatalErr (Advisory Non-Fatal), in aer_dev_correctable.
aer_read() {
    local d f files=()
    for d in "$@"; do
        for f in aer_dev_correctable aer_dev_nonfatal aer_dev_fatal aer_rootport_total_err_nonfatal aer_rootport_total_err_fatal; do
            [ -r "$d/$f" ] && files+=("$d/$f")
        done
    done
    [ "${#files[@]}" -gt 0 ] || return 0
    awk '{ f = FILENAME; d = f; sub(/\/[^\/]*$/, "", d); b = f; sub(/.*\//, "", b); dirs[d] = 1
           if (b == "aer_dev_correctable") { if ($1 == "NonFatalErr") adv[d] += $2 }
           else if (b ~ /^aer_dev_(non)?fatal$/) { files[f] = d; s[f] += $2; if ($1 ~ /^TOTAL_ERR_/) { t[f] = $2; tot[f] = 1 } }
           else unc[d] += $1 }
         END { for (f in files) unc[files[f]] += tot[f] ? t[f] : s[f]; for (d in dirs) print d, unc[d] + 0, adv[d] + 0 }' "${files[@]}" 2>/dev/null
}

# The directories to watch for the chips of list $1: each chip and its root port, if it has one.
# The root port is the first PCI function above the chip in the chip's own domain (as the broker's
# pcie_guard reads it: behind a switch it is not the chip's direct parent, and under Intel VMD the
# VMD controller, in another domain, comes first on the path). aer_owner[dir] is the chip a rise
# there is reported for. Taken once, before the first tray, so every counter is compared with the
# value it had when the dispatch stage began, whichever tray is dispatching.
aer_watch_start() {
    local bdf real part parts prefix domain port_dir chips
    aer_dirs=(); aer_owner=(); aer_base=(); port_of=(); aer_root=(); aer_hit=""
    IFS=, read -ra chips <<<"$1"
    for bdf in "${chips[@]}"; do
        aer_dirs+=("$PCI_DEVICES/$bdf"); aer_owner["$PCI_DEVICES/$bdf"]="$bdf"
        real="$(readlink -f "$PCI_DEVICES/$bdf")"
        domain="${bdf%:*:*}"
        prefix=""; port_dir=""
        IFS=/ read -ra parts <<<"$real"
        for part in "${parts[@]}"; do
            prefix="$prefix/$part"
            [ "$part" = "$bdf" ] && break
            if [[ "$part" =~ ^[0-9a-f]{4,}:[0-9a-f]{2}:[0-9a-f]{2}\.[0-7]$ ]] && [ "${part%:*:*}" = "$domain" ]; then
                port_dir="$prefix"; port_of["$bdf"]="$part"
                break
            fi
        done
        if [ -n "$port_dir" ] && [ -z "${aer_owner[$port_dir]:-}" ]; then aer_dirs+=("$port_dir"); aer_owner["$port_dir"]="$bdf"; aer_root["$port_dir"]=1; fi
    done
    aer_snapshot base
}
aer_snapshot() {
    local -n into="aer_$1"
    local d n
    into=()
    while read -r d n; do into["$d"]="$n"; done < <(aer_read "${aer_dirs[@]}")
}
# Sets aer_hit to the first directory whose rise since the start is a stop, and returns 0 if there is one.
aer_rise() {
    local d bu ba nu na
    aer_snapshot now
    for d in "${aer_dirs[@]}"; do
        read -r bu ba <<<"${aer_base[$d]:-0 0}"
        read -r nu na <<<"${aer_now[$d]:-0 0}"
        if [ "$nu" -gt "$bu" ] || { [ "$((na - ba))" -ge 1 ] && [ -n "${aer_root[$d]:-}" ]; } || [ "$((na - ba))" -ge "$AER_STOP_COUNT" ]; then
            aer_hit="chip ${aer_owner[$d]} (root port ${port_of[${aer_owner[$d]}]:-unknown}): AER errors on ${d##*/} rose (uncorrectable $bu to $nu, advisory non-fatal $ba to $na)"
            return 0
        fi
    done
    return 1
}
kill_tree() {
    local c
    kill -STOP "$1" 2>/dev/null  # so it starts nothing while its children are killed
    for c in $(pgrep -P "$1" 2>/dev/null); do kill_tree "$c"; done
    kill -KILL "$1" 2>/dev/null
    return 0
}

aer_watch_start "$all_bdfs"
now_us
dispatch_end=$((now + DTMO * 1000000))
dispatch() {
    local pid killed="" left
    now_us
    left=$((dispatch_end - now))
    if [ "$left" -le 0 ]; then
        : >"$DOUT"
        drc=137
        return
    fi
    (
        [ "$#" -eq 0 ] || export TT_VISIBLE_DEVICES="$1"
        TT_METAL_OPERATION_TIMEOUT_SECONDS="${TTDEV_DISPATCH_OP_TIMEOUT:-25}" \
            exec timeout --foreground --signal=KILL "$((left / 1000000)).$(printf %06d $((left % 1000000)))" ${LINEBUF[@]+"${LINEBUF[@]}"} "$DBIN" >"$DOUT" 2>&1
    ) &
    pid=$!
    while kill -0 "$pid" 2>/dev/null; do
        sleep "$RAMP_POLL"
        if aer_rise; then kill_tree "$pid"; killed=1; break; fi
    done
    wait "$pid"
    drc=$?
    # one last look: a rise in the final gap, or after the probe's last program, is still a rise
    [ -n "$aer_hit" ] || aer_rise
    if [ -n "$aer_hit" ]; then drc=1; aer_killed="$killed"; fi
    now_us
    last_close=$now
}

# Tray by tray: the probe runs once per PCI host bridge (a tray) with only that bridge's chips visible,
# one run after another, so at most 8 chips come up together and every chip still runs a program. The
# links were measured above with the whole mesh open. Within a tray the 8 chips come up together: the
# pinned build's probe opens a fixed 2x4 mesh in one process (opening chips one at a time costs ~14s
# each, above) and, patched (fabric-validator-dispatch-ramp.patch), enqueues the chips' programs one
# per TTDEV_FABRIC_RAMP_GAP_MS step (default 100 ms), and the AER watch above looks at the counters once per
# step, so a rise stops the dispatch before every chip has started.
# Anything but 2+ bridges of exactly the probe's 8 chips dispatches to the whole mesh.
groups=()
if [ -n "$DISPATCH_TRAYS" ]; then
    groups=("${sel[@]}")
elif [ -z "$no_tray" ]; then
    mapfile -t groups < <(for root in "${!tray[@]}"; do echo "$root ${tray[$root]}"; done | sort)
fi
split=""
uneven=""
for g in "${groups[@]}"; do
    IFS=, read -ra chips <<<"${g#* }"
    n="${#chips[@]}"
    split="${split:+$split, }${g%% *}:$n"
    [ "$n" = "$PROBE_CHIPS" ] || uneven=1
done
if [ -z "$DISPATCH_TRAYS" ] && { [ "${#groups[@]}" -lt 2 ] || [ -n "$uneven" ]; }; then
    log "tray-by-tray dispatch needs >= 2 PCI host bridges of $PROBE_CHIPS chips each, found ${split:-none}; dispatching to the whole mesh"
    groups=()
fi

where=""
gap=$STAGE_GAP
if [ "${#groups[@]}" -eq 0 ]; then
    log "fabric healthy; dispatching a program to every chip via the mesh (typ 14s, cap ${DTMO}s)"
    settle "$STAGE_GAP" "the dispatch stage" dispatch
    step "dispatch stage: dispatch started (whole mesh)"
    dispatch
    step "dispatch stage: dispatch ended (whole mesh, exit $drc)"
else
    lead="fabric healthy;"
    [ -z "$PARTIAL" ] || lead="PARTIAL run ($PARTIAL):"
    log "$lead dispatching a program to every chip, ${#groups[@]} trays one at a time (cap ${DTMO}s for all)"
    for g in "${groups[@]}"; do
        where=" on tray ${g%% *}"
        settle "$gap" "the dispatch${where}" dispatch
        gap=$TRAY_GAP
        log "dispatch${where}: ${g#* }"
        step "dispatch stage: dispatch started${where}"
        dispatch "${g#* }"
        step "dispatch stage: dispatch ended${where} (exit $drc)"
        [ "$drc" -eq 0 ] || break
        log "dispatch OK${where}"
    done
    [ "$drc" -eq 0 ] && where=" (${#groups[@]} trays one at a time)"
fi

[ -n "$aer_hit" ] || aer_rise  # also covers a stage that ran out of time before its probe
if [ -n "$aer_hit" ]; then
    save_to_last "$DOUT"
    log "dispatch STOPPED${where} on new PCIe AER errors: $aer_hit"
    if [ -n "$aer_killed" ]; then log "the probe was killed and no later tray is dispatched -> UNHEALTHY, the broker keeps the hold and recovers"
    else log "the errors came as the probe ended -> UNHEALTHY, the broker keeps the hold and recovers"; fi
    exit 1
fi

case "$drc" in
    0)   log "dispatch OK: every chip ran a program${where}"; topo_ok; finish_ok ;;
    # Killed at the cap. We did NOT measure a wedge — we failed to measure at all, and this is the
    # exact verdict that reset this host in a loop when the probe itself was the slow thing. A real
    # dispatch hang comes back through the operation timeout as a non-zero exit above, so nothing
    # is lost by refusing to guess here. With --foreground, GNU and uutils timeout (Ubuntu 26.04 and
    # later) both exit 124 here; 137 is kept for a timeout that reports the kill instead.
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
