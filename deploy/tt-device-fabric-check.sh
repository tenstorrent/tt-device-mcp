#!/usr/bin/env bash
# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Fabric health check for the tt-device-broker health gate: one FABRIC_1D open (4x8 on a 32-chip galaxy, otherwise
# the system mesh with exactly the expected chip count), a synchronize, a close. Nothing else touches the chips.
#
# The check is the fabric step of the tray test, as a small tool built into the pinned tt-metal tree
# (deploy/fabric-validator-tray-open.patch): ttnn's get_num_devices, set_fabric_config(FABRIC_1D),
# open_mesh_device(MeshShape(4, 8)) on a 32-chip galaxy (the system mesh on a host that declares another count),
# synchronize_device, close_mesh_device, set_fabric_config(DISABLED), as the same tt-metal calls. A host that does
# not show its own chip count (TT_DEVICE_MCP_EXPECTED_CHIPS; unset: 32 on a galaxy, else the chips the tool finds)
# fails without opening anything. The
# open's own strict link check fails it when a cabled link is down or untrained. There is no traffic round, no per-chip program
# and no per-tray dispatch, and no option or setting turns one on.
#
# The broker runs this script when TT_DEVICE_MCP_FABRIC_CHECK_CMD names it (the installer sets that), and the same
# tool directly when it is unset (health.monitors.fabric.build_command); either way one tool opens the mesh. Judged
# on the exit code alone:
#
#   exit 0   => fabric verified healthy.
#   exit 77  => the check could not run at all (tool absent, runtime root absent, no private runtime tree, 1G hugepage
#               pool not ready, or the tool hit its time cap without a verdict). The broker records this and SKIPS —
#               it does not reset, because nothing about the device was learned.
#   exit 78  => HARDWARE FAULT, for an operator's own wrapper to report: the broker holds it as a known fabric
#               fault and pages once. This script never returns it.
#   exit *   => fabric UNHEALTHY -> the broker holds the device and recovers it.
#
# One non-zero end of the tool is a pass: it printed "fabric-open: OK closed", so the open, the synchronize and the
# close all worked, and then glibc aborted it on a damaged heap while the process exited (see exit_crash).
#
# The distinction between 0 and 77 is the whole contract: "I did not run" and "I ran and the fabric is fine" must
# never share an exit code. 77 is also kept for what no board reset could fix.
#
# Around the open, the script does what the broker's own guards do for a chip that is dropping off the bus:
#   * every chip and its root port are watched for new PCIe AER errors; a rise kills the open at once (so no
#     further read goes to a chip that is falling off the bus) and fails the check, naming the chip and its root
#     port;
#   * after the open, the PCI tree is read again; a chip that was there when the check began and is not now
#     fails it, naming the chip, its PCI address and its tray (PCI root complex).
# Both are reads of sysfs only.
#
# The tool comes from the pinned build published under /opt by install-fabric-validator.sh
# (deploy/fabric-validator.pin), so every host runs identical code. This script never builds anything: a build takes
# tens of minutes, and a health check that can block for tens of minutes is not a health check. If the pinned build
# has not landed yet, we report CANNOT CHECK and the broker leaves the device alone.
#
# Config (env):
#   TTDEV_VALIDATOR_ROOT       pinned-build root (default /opt/tt-device-broker/validator)
#   TTDEV_FABRIC_BIN        override the tool binary outright
#   TTDEV_FABRIC_OPEN_TIMEOUT  seconds the open may take before the check reports CANNOT CHECK (default 180)
#   TMPDIR                     where a tenant run's private runtime tree goes (default /tmp)
#   TTDEV_FABRIC_POLL_MS       how often the AER counters are read while the open runs (default 100, at least 20)
#
# No command-line options: what the broker's own check runs must not change by environment or flag.
#
# The step lines are `fabric-check: step <UTC time> open stage: <what>`, and the tool runs line-buffered (stdbuf, where
# installed) into $OUT/open.out, so a check killed mid-run shows where it was and leaves what the tool had printed.
# Every failed run's log is kept as $OUT/fabric-fail-<UTC stamp>.log, the newest 20.
set -u

EXIT_CANNOT_CHECK=77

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

RUNLOG=""
SCRATCH=""
on_exit() {
    if [ -n "$LAST" ]; then
        echo "fabric-check: run exit $1 $(date -Is)" >>"$LAST"
        [ "$1" = 0 ] || keep_fail_log "$(date -u +%Y%m%dT%H%M%SZ)" "$LAST"
    fi
    rm -f ${RUNLOG:+"$RUNLOG"}
    [ -z "$SCRATCH" ] || rm -rf "$SCRATCH"
}
trap 'on_exit $?' EXIT

[ "$#" -eq 0 ] || cannot_check "unknown option '$1' (this check takes none)"

VROOT="${TTDEV_VALIDATOR_ROOT:-/opt/tt-device-broker/validator}"
CURRENT="$VROOT/current"

# Dedicated firmware/kernel cache so the (root-run) check never depends on $HOME
# and never pollutes a user's cache.
export TT_METAL_CACHE="${TTDEV_FABRIC_CACHE:-/var/cache/tt-device-broker/fabric-tt-metal-cache}"
mkdir -p "$TT_METAL_CACHE" 2>/dev/null || true

# The log dir stays under the configured cache: a private cache below must not take the run's logs with it.
OUT="${TTDEV_FABRIC_OUTPUT:-$TT_METAL_CACHE/cluster_validation_logs}"
mkdir -p "$OUT" 2>/dev/null || true

BIN="${TTDEV_FABRIC_BIN:-$CURRENT/build/programming_examples/distributed/fabric_open_probe}"
[ -x "$BIN" ] || cannot_check "pinned fabric open tool not built yet ('$BIN'); see tt-device-fabric-validator.service"

# The tool resolves its kernels from the runtime root and has an RPATH into its own build tree, so it must run
# against the checkout it was built from — not against whatever tt-metal happens to be on the host.
RUNTIME_ROOT="${TTDEV_FABRIC_RUNTIME_ROOT:-$CURRENT}"
[ -d "$RUNTIME_ROOT" ] || cannot_check "runtime root '$RUNTIME_ROOT' missing"
# Not root, or a runtime root tt-metal cannot write: a private per-run tree under $TMPDIR (spec 03 I114).
writable() { [ -w "$1" ] && [ -x "$1" ]; }
gen="$RUNTIME_ROOT/generated"
[ -d "$gen" ] || gen="$RUNTIME_ROOT"
if [ "$(id -u)" -ne 0 ] || ! writable "$gen"; then
    SCRATCH="$(mktemp -d "${TMPDIR:-/tmp}/fabric-check.XXXXXX")" ||
        cannot_check "no private runtime tree could be made under '${TMPDIR:-/tmp}'"
    mkdir "$SCRATCH/root" "$SCRATCH/root/generated" ||
        cannot_check "cannot create a private runtime tree under '$SCRATCH'"
    shopt -s dotglob nullglob
    for e in "$RUNTIME_ROOT"/*; do
        [ "${e##*/}" = generated ] || ln -s "$e" "$SCRATCH/root/${e##*/}" ||
            cannot_check "cannot link '$e' into the private runtime tree"
    done
    shopt -u dotglob nullglob
    RUNTIME_ROOT="$SCRATCH/root"
    export TT_METAL_LOGS_PATH="$RUNTIME_ROOT"
    if ! writable "$TT_METAL_CACHE"; then
        mkdir "$SCRATCH/cache" || cannot_check "cannot create a private kernel cache under '$SCRATCH'"
        export TT_METAL_CACHE="$SCRATCH/cache"
    fi
fi
export TT_METAL_RUNTIME_ROOT="$RUNTIME_ROOT"
export TT_METAL_HOME="$RUNTIME_ROOT"

# The whole output of each run, so a 77 shows its cause and not only its last line. Overwritten each
# run; a run whose output passes TTDEV_FABRIC_LAST_RUN_MAX_BYTES (default 4 MiB) keeps both ends.
# Spec 03 I125: a failed run's whole log is kept as fabric-fail-<UTC stamp>.log beside last-run.log, the
# newest FAIL_KEEP of them. A run copies its own on any exit but 0 (on_exit). A run SIGKILLed by the broker's
# dead-chip isolation runs no trap and writes no "run exit" line: the next run keeps its log here, before
# overwriting it, with the tool output it left.
FAIL_KEEP=20
keep_fail_log() {  # $1: UTC stamp, $2: the log; any file not older than it was written after its last line
    local dst="$OUT/fabric-fail-$1.log" f extra=()
    f="$OUT/open.out"
    [ -s "$f" ] && ! [ "$f" -ot "$2" ] && extra+=("$f")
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
# A cap that is not a plain byte count (e.g. "4M") would break the arithmetic below after the
# tool ran and turn its verdict into a fault: say so and use the default.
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
# (tenstorrent-hugepages.service), after the hugetlbfs mount is up with 0 pages. An open then
# dies with "Failed to pin pages for hugepage" having tested no link, so say why without running it.
# An unreadable pool, or no function that needs a page, waits for nothing (as the broker's own check).
# The same walk lists the chips, and the tray (PCI root complex) each sits on, for the checks around the open.
HP_NR="${TTDEV_HUGEPAGES_1G_NR:-/sys/kernel/mm/hugepages/hugepages-1048576kB/nr_hugepages}"
PCI_DEVICES="${TTDEV_PCI_DEVICES_DIR:-/sys/bus/pci/devices}"
hp_need=0
declare -A tray_of=()
all_bdfs=""
for fn in "$PCI_DEVICES"/*; do
    [ "$(cat "$fn/vendor" 2>/dev/null)" = "0x1e52" ] || continue
    all_bdfs="${all_bdfs:+$all_bdfs,}${fn##*/}"
    if [ ! -e "$fn/iommu_group" ] || [ "$(cat "$fn/iommu_group/type" 2>/dev/null)" = "identity" ]; then
        hp_need=$((hp_need + 1))
    fi
    tray_of["${fn##*/}"]="$(readlink -f "$fn" | sed -n 's#.*/\(pci[0-9a-f]\{4\}:[0-9a-f]\{2\}\)/.*#\1#p')"
done
hp_have="$(cat "$HP_NR" 2>/dev/null)"
if [ "$hp_need" -gt 0 ] && [[ "$hp_have" =~ ^[0-9]+$ ]] && [ "$hp_have" -lt "$hp_need" ]; then
    cannot_check "hugepage pool not ready: $hp_have/$hp_need 1G pages allocated ($HP_NR)"
fi

cd "$RUNTIME_ROOT" || cannot_check "cannot cd to '$RUNTIME_ROOT'"
OPEN_TMO="${TTDEV_FABRIC_OPEN_TIMEOUT:-180}"
[[ "$OPEN_TMO" =~ ^[0-9]+$ ]] && [ "$OPEN_TMO" -gt 0 ] || OPEN_TMO=180
# Line-buffered output, so lines are not lost when the run is killed.
LINEBUF=()
command -v stdbuf >/dev/null 2>&1 && LINEBUF=(stdbuf -oL -eL)
# The tool's output goes to a fixed file under $OUT (a temp file when $OUT is not writable), so a check killed
# mid-run leaves the line-buffered output where an operator can read it; the next run overwrites it.
if [ -n "$LAST" ] && : >"$OUT/open.out" 2>/dev/null; then RUNLOG="$OUT/open.out"; else RUNLOG="$(mktemp)" || cannot_check "cannot create a file for the tool output"; fi

POLL_MS="${TTDEV_FABRIC_POLL_MS:-100}"
[[ "$POLL_MS" =~ ^[0-9]+$ ]] || POLL_MS=100
[ "$POLL_MS" -ge 20 ] || POLL_MS=20  # a poll loop with no pause is a busy loop
POLL="$((POLL_MS / 1000)).$(printf %03d $((POLL_MS % 1000)))"
aer_dirs=()
declare -A aer_owner=() aer_base=() aer_now=() port_of=()
declare -A aer_root=()
aer_hit=""
# Mirrors telemetry.AER_STOP_COUNT; the test for this script pins the two equal. On a root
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
# there is reported for. Taken once, before the open, so every counter is compared with the value it had
# when the open began.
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
            aer_hit="chip ${aer_owner[$d]} (tray ${tray_of[${aer_owner[$d]}]:-unknown}, root port ${port_of[${aer_owner[$d]}]:-unknown}): AER errors on ${d##*/} rose (uncorrectable $bu to $nu, advisory non-fatal $ba to $na)"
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
START=$SECONDS
run_open() {
    step "open stage: fabric open started (FABRIC_1D, cap ${OPEN_TMO}s)"
    (
        exec timeout --foreground --signal=KILL "$OPEN_TMO" ${LINEBUF[@]+"${LINEBUF[@]}"} "$BIN" >"$RUNLOG" 2>&1
    ) &
    pid=$!
    killed=""
    while kill -0 "$pid" 2>/dev/null; do
        sleep "$POLL"
        if aer_rise; then kill_tree "$pid"; killed=1; break; fi
    done
    wait "$pid"
    rc=$?
    # one last look: a rise in the final gap, or after the close, is still a rise
    [ -n "$aer_hit" ] || aer_rise
    step "open stage: fabric open ended (exit $rc, $((SECONDS - START)) s)"
}
run_open

# Spec 03 I128: a host of cards has no declared count (spec 08 I28 cannot tell it), and the tool then asks for a
# galaxy's 32 and opens nothing. Hand it the count it found itself, unless this host has shown more before (an n300
# that lost its second chip still has its one PCI device). A galaxy never gets this: fewer chips is its fault.
kind="${TT_DEVICE_MCP_RESET_MODE:-} $(cat "${TTDEV_DMI_PRODUCT_FILE:-/sys/class/dmi/id/product_name}" 2>/dev/null)"
if [ "$rc" -eq 2 ] && [ -z "$aer_hit" ] && [ -z "${TT_DEVICE_MCP_EXPECTED_CHIPS:-}" ] && [[ "${kind,,}" != *galaxy* ]] &&
    found="$(sed -n 's/^fabric-open: FAILED: expected 32 devices, found \([1-9][0-9]*\); nothing opened$/\1/p' "$RUNLOG")" &&
    [ -n "$found" ]; then
    most="$(cat "$OUT/chips-found" 2>/dev/null)"
    [[ "$most" =~ ^[0-9]{1,4}$ ]] || most=0
    if [ "$found" -lt "$most" ]; then
        log "the tool found $found chip(s); this host has shown $most before ($OUT/chips-found; delete it if chips were taken out)"
    else
        [ "$found" -eq "$most" ] || echo "$found" 2>/dev/null >"$OUT/chips-found" || log "cannot record the chip count in $OUT/chips-found"
        log "no chip count is declared for this host (TT_DEVICE_MCP_EXPECTED_CHIPS) and it is no galaxy: opening the $found chip(s) the tool found"
        export TT_DEVICE_MCP_EXPECTED_CHIPS="$found"
        run_open
    fi
fi

if [ -n "$aer_hit" ]; then
    save_to_last "$RUNLOG"
    log "fabric open STOPPED $((SECONDS - START)) s into the check on new PCIe AER errors: $aer_hit"
    if [ -n "$killed" ]; then log "the open was killed -> UNHEALTHY, the broker keeps the hold and recovers"
    else log "the errors came as the open ended -> UNHEALTHY, the broker keeps the hold and recovers"; fi
    exit 1
fi

# The PCIe tree after the open: a chip that was on the bus when the check began and is not now.
gone=""
IFS=, read -ra chips <<<"$all_bdfs"
for bdf in ${chips[@]+"${chips[@]}"}; do
    [ "$(cat "$PCI_DEVICES/$bdf/vendor" 2>/dev/null)" = "0x1e52" ] ||
        gone="${gone:+$gone, }chip $bdf (tray ${tray_of[$bdf]:-unknown})"
done
if [ -n "$gone" ]; then
    save_to_last "$RUNLOG"
    log "PCI tree after the open: $gone no longer on the bus, $((SECONDS - START)) s into the check -> UNHEALTHY, the broker holds and recovers"
    exit 1
fi

# Spec 03 I133: the open tool refused chips that run different firmware bundles before it touched the fabric. That
# measured nothing, and no reset or power cycle changes a chip's firmware.
if [ "$rc" -ne 0 ] && fw="$(grep -m1 -oE '[Ff]irmware bundle version mismatch.*' "$RUNLOG")"; then
    save_to_last "$RUNLOG"
    cannot_check "$fw (the chips run different firmware bundles; no link was tested, no reset fixes it)"
fi

# Prints glibc's message when the tool died on a damaged heap while it exited, after it had closed the mesh: a fault of
# the tool's own memory, which no reset fixes. Any other end is no exit crash: another signal (a bus error is a chip
# that stopped answering), an abort for another reason, an error printed after the close, or no "OK closed" line. Nor is
# one with a chip in the wrong IOMMU mode: the host cannot pin memory for that chip, so it must not go to a job.
exit_crash() {
    local after
    [ "$rc" -eq 134 ] || return 1
    grep -q 'IOMMU state mismatch for chip' "$RUNLOG" && return 1
    after="$(sed -n '/^fabric-open: OK closed$/,$p' "$RUNLOG")"
    grep -qE 'fabric-open: FAILED|terminate called|what\(\)|TT_THROW|TT_FATAL|\| *(error|critical) ' <<<"$after" && return 1
    grep -m1 -E '^(double free or corruption|corrupted (size|double-linked)|(malloc|free|realloc|munmap_chunk|malloc_consolidate)\(\): )' <<<"$after"
}
if crash="$(exit_crash)"; then
    save_to_last "$RUNLOG"
    log "fabric open OK: open, synchronize and close worked; the tool then crashed on exit (rc=$rc: $crash), which is no device fault"
    exit 0
fi

case "$rc" in
    0)   save_to_last "$RUNLOG"; log "fabric open OK: FABRIC_1D open, synchronize and close"; exit 0 ;;
    # Killed at the cap. We did NOT measure a fault — we failed to measure at all, and this is the verdict that
    # reset hosts in a loop when the probe itself was the slow thing. A real hang comes back through tt-metal's
    # operation timeout as a non-zero exit below, so nothing is lost by refusing to guess here. With --foreground,
    # GNU and uutils timeout both exit 124 here; 137 is kept for a timeout that reports the kill instead.
    124|137) save_to_last "$RUNLOG"
         log "fabric open last output: $(grep -vE '^\s*$' "$RUNLOG" | sed -n '$p' | cut -c1-160)"
         cannot_check "the fabric open hit its ${OPEN_TMO}s cap without a verdict" ;;
    125|126|127) save_to_last "$RUNLOG"
         cannot_check "the open tool could not be started (exit $rc)" ;;
    *)   # what() carries the cause; "terminate called" sits above it and names only the type.
         reason=""
         for pat in 'fabric-open: FAILED.*' 'what\(\):.*' 'TT_THROW.*' 'Timed out.*' 'terminate called.*' \
                    'IOMMU state mismatch for chip.*'; do
             reason="$(grep -m1 -oE "$pat" "$RUNLOG")"
             [ -n "$reason" ] && break
         done
         grep -vE '^\s*$' "$RUNLOG" | sed -n '1,40p' | sed 's/^/fabric-check|  /' >&2
         echo "fabric-check|  ... last 20 lines:" >&2
         grep -vE '^\s*$' "$RUNLOG" | tail -n 20 | sed 's/^/fabric-check|  /' >&2
         save_to_last "$RUNLOG"
         log "fabric open FAILED $((SECONDS - START)) s into the check (rc=$rc)${reason:+: $reason} -> UNHEALTHY, the broker holds and recovers"
         exit 1 ;;
esac
