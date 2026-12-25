#!/usr/bin/env bash
# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Build the fabric validator from the pinned tt-metal commit (deploy/fabric-validator.pin)
# and publish it under /opt, so every host validates its fabric with identical code.
#
# Idempotent and SHA-keyed: each pin gets its own prefix (and a second slot beside it for a
# repair under a live `current`), and `current` flips to it only once the build succeeds (`--no-flip` leaves it). Re-running for an already-built pin is a no-op, so the reconcile
# timer can call this freely.
#
# Runs OUT OF BAND (a systemd oneshot), never inside the health gate or the auto-updater:
# a tt-metal build takes tens of minutes, and a health check that might block for tens of
# minutes is not a health check. Until a build lands, the fabric check reports CANNOT CHECK
# and the broker simply does not use it — it never guesses.
#
# The whole checkout+build tree is kept, not just the binary: the fabric open tool has an
# RPATH into the build tree (libtt_metal, libtt-umd, libtt_stl, libtracy) and resolves its
# kernels from the runtime root, so a lone binary is useless.
set -euo pipefail

# Second argument, one of:
#   --key       print the pin's prefix name (see PREFIX below); builds nothing
#   --no-flip   build (or find the built slot) and leave `current` where it is
#   --built     exit 0 if the pin is built in either slot, 1 if not; builds and moves nothing
#   --timer     the unit's own run: as with no argument, but where updates install only inside the owner's
#               window (spec 08 I24) it does nothing while that window is closed and a built tool is live
#   --flip      point `current` at the pin's built slot and stop; exit 1 if none is built, builds nothing
# The updater builds the next pin ahead of its restart with `--no-flip`, so the broker still running keeps the
# tool it started on, and moves `current` once, right before that restart, with `--flip`.
PIN="${1:-/opt/tt-device-broker/fabric-validator.pin}"
[ -r "$PIN" ] || { echo "install-fabric-validator: no pin at $PIN" >&2; exit 1; }
# shellcheck disable=SC1090
. "$PIN"

ROOT="${TTDEV_VALIDATOR_ROOT:-/opt/tt-device-broker/validator}"
SHA="${TTDEV_VALIDATOR_SHA:?pin is missing TTDEV_VALIDATOR_SHA}"
# The pin's patches, from the pin's own directory, applied in order to the checkout before the build.
# They are part of the build's identity: the prefix is keyed on the SHA plus a hash of the patches, so
# a changed patch builds a new prefix and flips to it exactly like a new pin does.
PATCHES=()
# Absolute, because `git -C "$BUILD" apply` resolves a relative name from the checkout.
PIN_DIR="$(cd -- "$(dirname -- "$PIN")" && pwd)"
for p in ${TTDEV_VALIDATOR_PATCHES:-}; do
    p="$PIN_DIR/$p"
    [ -r "$p" ] || { echo "install-fabric-validator: pinned patch $p missing" >&2; exit 1; }
    PATCHES+=("$p")
done
KEY="$SHA"
[ "${#PATCHES[@]}" -eq 0 ] || KEY="$SHA-$(cat -- "${PATCHES[@]}" | sha256sum | cut -c1-12)"
if [ "${2:-}" = --key ]; then echo "$KEY"; exit 0; fi
PREFIX="$ROOT/$KEY"
CURRENT="$ROOT/current"
LOCK="$ROOT/.build.lock"
NOFLIP=0
[ "${2:-}" != --no-flip ] || NOFLIP=1

log() { echo "fabric-validator: $*" >&2; }

built() {
    [ -x "$1/$TTDEV_VALIDATOR_BIN_REL" ]
}
# Flip atomically, so a health check can never observe a half-built prefix. `--no-flip` moves nothing.
flip() { [ "$NOFLIP" = 1 ] || { ln -sfn "$1" "$CURRENT.tmp" && mv -Tf "$CURRENT.tmp" "$CURRENT"; }; }

case "${2:-}" in
    --built | --flip)
        # No lock and no build: a finished slot is complete, and the flip is one atomic rename.
        CUR_NOW="$(readlink -f -- "$CURRENT" 2>/dev/null)" || CUR_NOW=""
        for slot in "$PREFIX" "$PREFIX.build"; do
            if [ "$CUR_NOW" = "$(readlink -m -- "$slot")" ] && built "$slot"; then exit 0; fi  # already live
        done
        for slot in "$PREFIX" "$PREFIX.build"; do
            built "$slot" || continue
            [ "$2" = --built ] || [ "$CUR_NOW" = "$(readlink -m -- "$slot")" ] || flip "$slot"
            exit 0
        done
        exit 1
        ;;
esac

# The same function is in tt-device-autoupdate.sh.
window_file_fresh() {  # <file> [<max age, s>]
    local kind uid mtime now
    IFS='|' read -r kind uid mtime < <(LC_ALL=C stat -c '%F|%u|%Y' -- "$1" 2>/dev/null) || return 1
    [[ $kind == regular* ]] && [ "$uid" = 0 ] && [[ $mtime =~ ^[0-9]+$ ]] || return 1
    printf -v now '%(%s)T' -1
    [ "$mtime" -le "$now" ] && [ $(( now - mtime )) -lt "${2:-3600}" ]
}
# A host with no live tool still builds: its broker cannot check the fabric, so it serves nothing.
may_build() (  # a subshell: the host's other settings stay out of the build
    set +eu
    [ ! -r /etc/default/tt-device-broker ] || . /etc/default/tt-device-broker
    [ "${TTDEV_UPDATE_WINDOW_ONLY:-0}" != 1 ] || window_file_fresh "${TTDEV_UPDATE_WINDOW_FILE:-}"
)
if [ "${2:-}" = --timer ] && built "$CURRENT" && ! may_build; then
    log "outside the owner's update window; nothing built or moved"
    exit 0
fi

mkdir -p "$ROOT"
# One build at a time. Two concurrent tt-metal builds in the same tree corrupt it, and the
# reconcile timer can fire again long before a build finishes.
exec 9>"$LOCK"
if ! flock -n 9; then
    log "another build is already running; nothing to do"
    exit 0
fi

# Spec 08 I27: each pin has two build slots, $KEY and $KEY.build, and a build only ever runs in the
# slot `current` does not point at. A built tree cannot be renamed into place afterwards (its RPATH
# and runtime root are absolute paths into the tree it was built in), so the slot is its final path.
# A same-pin repair therefore builds beside the live prefix, never in it: the fabric checks keep the
# old tree until the flip.
# Slots are told apart by resolved path, not by the link's text: a root spelled differently from
# the run that wrote `current` (a trailing slash, a symlinked parent) must still find the live slot,
# or the build below would land in it. LIVE keeps this run's spelling for the comparisons below.
LIVE=""
CUR_REAL=""
if [ -e "$CURRENT" ]; then
    CUR_REAL="$(readlink -f -- "$CURRENT")" || CUR_REAL=""
    [ -n "$CUR_REAL" ] || { log "cannot resolve live $CURRENT; refusing to build"; exit 1; }
    for slot in "$PREFIX" "$PREFIX.build"; do
        if [ "$CUR_REAL" = "$(readlink -m -- "$slot")" ]; then LIVE="$slot"; fi
    done
fi
for slot in ${LIVE:+"$LIVE"} "$PREFIX" "$PREFIX.build"; do
    built "$slot" || continue
    if [ "$slot" != "$LIVE" ]; then
        # Already built for this pin. Make sure `current` points at it (a previous run could
        # have died between the build and the symlink flip) and stop. `--no-flip` leaves it.
        flip "$slot"
    elif [ $(( $(date +%s) - $(stat -c %Y "$CURRENT") )) -ge 3600 ]; then
        # Live for an hour (the link's own mtime is its last flip), far longer than any fabric
        # check, so no check still runs from the other slot: a stale repair source, removed.
        for other in "$PREFIX" "$PREFIX.build"; do
            [ "$other" = "$slot" ] || rm -rf "$other"
        done
        # Slots of superseded pins are never reused, and a tt-metal tree each adds up. This run holds the
        # build lock, so none is a build in progress; one touched within a day may be the next pin, built
        # with --no-flip and waiting for its flip, and stays.
        for stale in "$ROOT"/*/; do
            stale="${stale%/}"
            { [ -d "$stale" ] && [ ! -L "$stale" ]; } || continue
            name="${stale##*/}"
            case "${name%.build}" in "" | *[!0-9a-f-]*) continue ;; esac  # slots are named <hex key>[.build]; the root may hold more
            real="$(readlink -m -- "$stale")"
            case "$CUR_REAL" in "$real" | "$real"/*) continue ;; esac
            [ -z "$(find "$stale" -maxdepth 0 -mtime -1)" ] || continue
            rm -rf -- "$stale"
        done
    fi
    log "pin $KEY already built at $slot"
    exit 0
done
if [ "$LIVE" = "$PREFIX" ]; then BUILD="$PREFIX.build"; else BUILD="$PREFIX"; fi
# The live tree must never be the build slot or inside it, whatever `current` points at.
BUILD_REAL="$(readlink -m -- "$BUILD")"
case "$CUR_REAL" in
    "$BUILD_REAL" | "$BUILD_REAL"/*)
        log "live $CURRENT resolves into build slot $BUILD; refusing to build over it"
        exit 1
        ;;
esac

log "building validator from tt-metal $SHA in $BUILD (this takes tens of minutes; until it lands and current points at it, the fabric check uses the previous tool, or reports CANNOT CHECK if there is none)"

if [ ! -d "$BUILD/.git" ]; then
    rm -rf "$BUILD"
    mkdir -p "$BUILD"
    git -C "$BUILD" init -q
    git -C "$BUILD" remote add origin "$TTDEV_VALIDATOR_REPO"
fi
git -C "$BUILD" fetch -q --depth 1 origin "$SHA"
# A retry finds the previous attempt's patches half applied: modified tracked files, in a submodule
# too, and files the patches added. Both must go before the patches apply again.
git -C "$BUILD" checkout -q -f --detach FETCH_HEAD
git -C "$BUILD" clean -qfd
git -C "$BUILD" submodule update -q --init --recursive --depth 1
git -C "$BUILD" submodule foreach -q --recursive 'git checkout -q -f . && git clean -qfd'
for p in ${PATCHES[@]+"${PATCHES[@]}"}; do
    git -C "$BUILD" apply "$p" || { log "pinned patch $p does not apply to tt-metal $SHA; not building"; exit 1; }
    log "applied $p"
done

TOOLCHAIN="$BUILD/${TTDEV_VALIDATOR_TOOLCHAIN:?pin is missing TTDEV_VALIDATOR_TOOLCHAIN}"
[ -f "$TOOLCHAIN" ] || { log "toolchain '$TOOLCHAIN' not in the checkout"; exit 1; }

# Fail on a missing compiler here, with its name, rather than letting cmake fall back
# to the distro default (GCC-11 on these hosts) and die 30 lines into a configure log.
for c in $(sed -n 's/^set(CMAKE_C\(XX\)\?_COMPILER \([^ ]*\).*/\2/p' "$TOOLCHAIN"); do
    command -v "$c" >/dev/null || { log "toolchain needs '$c', which is not on this host"; exit 1; }
done

# Configure from scratch, and that means the dependency cache too, not just the build
# dir. A configure that is interrupted mid-download (a timeout, a reboot, an OOM kill)
# leaves a CPM package half-populated; the next run then finds it "cached", adds the
# truncated source, and fails with a target that does not exist — reproducibly, forever,
# because nothing ever re-downloads it. Likewise a failed configure leaves a CMakeCache
# pinning the compiler it chose. Both caches are worthless without a build to show for
# them, so a retry starts clean.
rm -rf "$BUILD/build" "$BUILD/.cpmcache"
# Ninja, not the cmake default. tt-metal builds its HALs as object libraries, and the
# Unix Makefiles generator does not emit rules for their objects when you ask for one
# target rather than `all` — the build dies on "No rule to make target wh_hal.cpp.o".
# Ninja is what tt-metal's own build uses, and it gets this right.
command -v ninja >/dev/null || { log "ninja is required to build tt-metal and is not installed"; exit 1; }
# BUILD_PROGRAMMING_EXAMPLES is off by default and the fabric open tool is one of them: without it
# the target is not configured at all and the build fails with "no rule to make target".
cmake -S "$BUILD" -B "$BUILD/build" -G Ninja \
    -DCMAKE_TOOLCHAIN_FILE="$TOOLCHAIN" \
    -DBUILD_PROGRAMMING_EXAMPLES=ON \
    -DCMAKE_BUILD_TYPE=Release >&2

# tt-metal's hw_toolchain writes its linker scripts into the SOURCE tree, but for the
# wormhole/erisc scripts it creates the output directory with a path relative to the
# build tree — so the directory never appears where the compiler writes, and a clean
# checkout dies with "unable to open output file .../erisc-b0-kernel.ld". A tree that
# has been built before already has the directory and never sees this, which is why it
# reproduces only here. Create what the build is about to write into.
archs="$(sed -n '/^set(ARCHS/,/^)/p' "$BUILD/tt_metal/hw/CMakeLists.txt" | sed -n 's/^[[:space:]]\{1,\}\([a-z0-9_]\{1,\}\)[[:space:]]*$/\1/p')"
[ -n "$archs" ] || { log "could not read ARCHS from tt_metal/hw/CMakeLists.txt"; exit 1; }
for arch in $archs; do
    mkdir -p "$BUILD/runtime/hw/toolchain/$arch"
done
log "prepared runtime/hw/toolchain for: $(echo $archs | tr '\n' ' ')"

# Named targets only — a full tt-metal build is far more than we need. Bounded parallelism, a quarter
# of the cores by default (TTDEV_VALIDATOR_JOBS overrides): the build runs on a box that serves, and
# the unit's idle scheduling class only yields a core, not the memory and cache a wide build fills.
JOBS="${TTDEV_VALIDATOR_JOBS:-$(( ($(nproc) + 3) / 4 ))}"
cmake --build "$BUILD/build" \
    --target "$TTDEV_VALIDATOR_TARGET" \
    -j "$JOBS" >&2

[ -x "$BUILD/$TTDEV_VALIDATOR_BIN_REL" ] || { log "build finished but $TTDEV_VALIDATOR_BIN_REL is missing"; exit 1; }

flip "$BUILD"
if [ "$NOFLIP" = 1 ]; then
    log "validator built in $BUILD (tt-metal $KEY); $CURRENT not moved"
else
    log "validator ready: $CURRENT/$TTDEV_VALIDATOR_BIN_REL (tt-metal $KEY)"
fi
