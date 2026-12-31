#!/usr/bin/env bash
# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# One-command installer for the tt-device broker. Run once per host from a
# checkout of this repo, as a sudoer:
#
#     sudo deploy/install-tt-device-broker.sh            # locks the device (hard exclusion)
#     sudo TTDEV_NO_LOCK=1 deploy/install-tt-device-broker.sh   # cooperative (no udev lock)
#
# Idempotent. Builds a self-contained venv, installs the broker as a systemd
# service (socket-only, privsep), puts `tt-device-mcp` on every user's PATH, wires
# the login self-heal, and (unless TTDEV_NO_LOCK) applies the udev lock — but only
# after a self-check proves an admitted job can still open the device; if it
# can't, the lock is reverted and the host stays cooperative rather than bricked.
set -euo pipefail

[ "$(id -u)" = 0 ] || { echo "error: run with sudo" >&2; exit 1; }
REPO="$(cd "$(dirname "$0")/.." && pwd)"
R=/opt/tt-device-broker
GROUP=ttdev
SOCK=/run/tt-device-broker/broker.sock

echo "==> build venv + install broker from $REPO"
# Spec 08 I26: a broker already serving keeps its venv (its tt-smi and its lazy imports) until the
# restart below. The new venv is built and verified beside it, $R/venv is flipped to it just before
# apply-host-config (which renders the unit from, and probes, $R/venv), and the old one is removed
# only once the restarted broker answers /health.
# shellcheck source=deploy/broker-venv.sh
. "$REPO/deploy/broker-venv.sh"
mkdir -p "$R"
# The tt-smi the new venv gets (spec 08 I36): the caller's TTDEV_TT_SMI_PINNED, else the box's own, kept below.
[ -n "${TTDEV_TT_SMI_PINNED:-}" ] || [ ! -r /etc/default/tt-device-broker ] \
    || TTDEV_TT_SMI_PINNED="$(. /etc/default/tt-device-broker >/dev/null 2>&1; printf %s "${TTDEV_TT_SMI_PINNED:-}")"
NEW_VENV="$(venv_build "$R" "$REPO")" || exit 1
rm -rf "$R/wheel"; "$NEW_VENV/bin/pip" wheel -q --no-deps -w "$R/wheel" "$REPO"
chmod -R a+rX "$R"

echo "==> CLI on PATH"
# One binary: a CLI for humans and, when spawned by an MCP client with a piped
# stdin, the stdio adapter. The plugin's mcpServers entry is the bare
# "tt-device-mcp"; this symlink is what makes that resolve.
ln -sf "$R/venv/bin/tt-device-mcp" /usr/local/bin/tt-device-mcp

# Device locking is OPT-IN — shared hosts only. Default is cooperative: the device
# stays world-rw and bare-metal works, which is correct for reserved/single-user
# boxes (most of the fleet). Lock a shared host with TTDEV_LOCK=1; it's applied
# after the broker is up via the idempotent `tt-device-mcp lock` (self-checks and
# reverts if an admitted job can't open the node).
LOCK="${TTDEV_LOCK:-0}"
[ "${TTDEV_NO_LOCK:-}" = "1" ] && LOCK=0   # back-compat: forces cooperative

echo "==> detect machine type (reset mode + fabric check)"
# Reset command is machine-type-specific: a Galaxy needs -glx_reset (all ASICs);
# loudbox / n150 / n300 use -r on targets. Detect from tt-smi's authoritative
# board_type (the device is healthy at install time). Persisted to /etc/default so
# the unit renders identically from the installer and from auto-update.
# The same snapshot's board types also give apply-host-config the box's expected chip count (spec 08
# I28): the TYPE of any chip that answers, never how many answer, so a tray already off the bus does
# not lower the bar. Taken only when one of the two still needs it; a failed snapshot leaves it empty.
RESET_MODE="${TT_DEVICE_MCP_RESET_MODE:-}"
BOARD_TYPES=""
if [ -z "$RESET_MODE" ] || [ -z "${TTDEV_EXPECTED_CHIPS:-}" ]; then
    BOARD_TYPES="$(timeout 30 "$NEW_VENV/bin/tt-smi" -s 2>/dev/null | "$NEW_VENV/bin/python" -c "
import sys, json
try: d = json.load(sys.stdin)
except Exception: sys.exit(2)
for x in d.get('device_info', []): print((x.get('board_info') or {}).get('board_type') or '')" 2>/dev/null || true)"
fi
if [ -z "$RESET_MODE" ] && printf '%s\n' "$BOARD_TYPES" | grep -qi galaxy; then
    RESET_MODE=galaxy
fi
[ "$RESET_MODE" = galaxy ] && echo "    machine: Galaxy (board_type) -> reset uses -glx_reset"
export TTDEV_BOARD_TYPES="$BOARD_TYPES"

echo "==> preflight: 1G hugepage pool"
# A function behind no IOMMU or an identity one needs one 1G page; with too few and nothing set up to
# fill them at boot, the startup and fabric checks can only report cannot-check and the device stays
# held. The broker's own rule (the one its startup wait and fabric-check.sh apply), from the new venv.
# A warning, not a failure: the install itself is fine, and the operator decides how to set the pool up.
HP_WARN="$("$NEW_VENV/bin/python" -c '
from tt_device_mcp.health.monitors.hostpci import hugepages_install_warning
print(hugepages_install_warning() or "")')" \
    || HP_WARN="the 1G hugepage preflight could not run; check the pool by hand"
[ -n "$HP_WARN" ] && echo "warn: $HP_WARN" >&2

# Post-job fabric check (one fabric open of the whole mesh) — EVERY machine. Chip liveness cannot see an
# ethernet core that never retrained, and with no fabric evidence the health gate falls back to a full
# board reset after every abnormal exit. A host that cannot run the check reports CANNOT CHECK
# and the gate leaves the device alone.
# Required validator: a failed stage is fatal under `set -e`, not swallowed — a broker
# with no fabric-check falls back to a full board reset after every abnormal exit.
install -m 0755 "$REPO/deploy/tt-device-fabric-check.sh" "$R/fabric-check.sh"
FABRIC_CHECK_CMD="$R/fabric-check.sh"

# Passive eth-heartbeat pre-read (runs before the traffic pass; frozen core -> hold, not reset).
# The resolution/classification logic that used to be a staged wrapper script now lives
# in-package (health.monitors.eth) and runs built-in, same as the fabric check — only the
# ttexalens probe itself still needs staging, since it imports a native package tt-metal
# builds, never the broker's own venv. Deliberately NOT wired to a verdict yet: the probe
# self-blocks (TTDEV_ETH_CHECK_ALLOW_KNOWN_BROKEN) until a root ttexalens env is provisioned
# and the read's device-attach is validated on a reserved box.
# Optional pre-read (doctrine): staging is best-effort, so a failure is not fatal — but
# it is loud, never a silent swallow, so an operator arming the heartbeat later can see
# the artifact is missing.
install -m 0755 "$REPO/deploy/tt-device-eth-heartbeat-probe.py" "$R/eth-heartbeat-probe.py" \
    || echo "warn: eth-heartbeat probe not staged (optional pre-read unavailable): $R/eth-heartbeat-probe.py" >&2
# Remove the retired wrapper a host installed before it was retired may still have on disk
# (apply-host-config.sh, run on every auto-update, also scrubs this and any /etc/default value
# still pointing at it — this covers the manual re-install path too).
rm -f "$R/eth-heartbeat-check.sh"

# Slurm hooks: staged so deploy/README.md's Prolog=/Epilog= paths actually exist on the host.
# Required (like fabric-check.sh above): a site pointing slurm.conf at a path the installer
# never created gets a Prolog that exits 127 on every node, indistinguishable from every node
# being unfit.
install -d -m 0755 "$R/slurm"
install -m 0755 "$REPO/deploy/slurm/prolog.sh" "$R/slurm/prolog.sh"
install -m 0755 "$REPO/deploy/slurm/epilog.sh" "$R/slurm/epilog.sh"

echo "==> write config + per-user client wiring"
# Auto-update tracks main; a host on a dev branch overrides TTDEV_BRANCH here. The source
# itself is not configurable — it is a constant in autoupdate.sh and only the branch is
# settable (spec 08 I16) — so a host can never be pointed at a fork, and therefore never at
# a private one, which is the only thing that would need a credential. Root fetches the
# public repo itself; there is no deploy identity to configure.
TTDEV_BRANCH="${TTDEV_BRANCH:-main}"
# On by default. An operator who does not want a self-updating host says so outright:
#
#     sudo TTDEV_AUTOUPDATE=0 ./install.sh
#
# The assignment goes AFTER sudo. sudo resets the environment (env_reset), so a variable
# exported in the caller's shell is dropped before this script runs and the default wins —
# the host would self-update while the operator believed they had declined.
AUTOUPDATE="${TTDEV_AUTOUPDATE:-1}"
# TTDEV_BRANCH goes through printf %q, not quote characters: this file is sourced, and a branch
# containing an apostrophe would close the literal and have the rest of the value parsed as
# shell. It is only ever sourced by bash (nothing reads it as a systemd EnvironmentFile), so
# bash's own escaping is what it must round-trip through.
# The automatic-fabric-pass opt-in (spec 08 I32) survives this rewrite: read from the caller's environment,
# else from the file about to be replaced, and written back below. apply-host-config.sh then renders it into
# the unit before the restart this install ends in, so the new build's first startup check already honours it.
# The guest-idle command (spec 01 I73) survives it the same way. It is a %q-quoted command, so it is read by
# sourcing the old file in a subshell, which leaves this script's own settings (TTDEV_BRANCH) as they are.
GUEST_IDLE="${TTDEV_GUEST_IDLE_CMD:-}"
[ -z "$GUEST_IDLE" ] && [ -r /etc/default/tt-device-broker ] \
    && GUEST_IDLE="$(. /etc/default/tt-device-broker >/dev/null 2>&1; printf %s "${TTDEV_GUEST_IDLE_CMD:-}")"
# The owner's update window settings (spec 08 I24) survive it too: without them the host would update at any time.
# So does the tt-smi choice (I36).
UPDATE_WINDOW="$(
    for k in TTDEV_UPDATE_WINDOW_FILE TTDEV_UPDATE_WINDOW_ONLY TTDEV_UPDATE_IDLE_CMD TTDEV_TT_SMI_PINNED; do
        v="${!k:-}"
        [ -n "$v" ] || [ ! -r /etc/default/tt-device-broker ] \
            || v="$(unset "$k"; . /etc/default/tt-device-broker >/dev/null 2>&1; printf %s "${!k:-}")"
        [ -z "$v" ] || printf '%s=%q\n' "$k" "$v"
    done
)"
AUTO_FABRIC="${TTDEV_AUTO_FABRIC:-}"
[ -z "$AUTO_FABRIC" ] && [ -r /etc/default/tt-device-broker ] \
    && AUTO_FABRIC="$(sed -n 's/^TTDEV_AUTO_FABRIC=//p' /etc/default/tt-device-broker | head -1)"
cat > /etc/default/tt-device-broker <<CONF
TTDEV_ROOT=$R
TTDEV_VENV=$R/venv
TTDEV_RESET_MODE=$RESET_MODE
TTDEV_FABRIC_CHECK_CMD=$FABRIC_CHECK_CMD
TTDEV_AUTOUPDATE=$AUTOUPDATE
TTDEV_BRANCH=$(printf %q "$TTDEV_BRANCH")
CONF
[ -n "$AUTO_FABRIC" ] && echo "TTDEV_AUTO_FABRIC=$(printf %q "$AUTO_FABRIC")" >> /etc/default/tt-device-broker
[ -n "$GUEST_IDLE" ] && echo "TTDEV_GUEST_IDLE_CMD=$(printf %q "$GUEST_IDLE")" >> /etc/default/tt-device-broker
[ -n "$UPDATE_WINDOW" ] && printf '%s\n' "$UPDATE_WINDOW" >> /etc/default/tt-device-broker
# `cat >` keeps the mode of a file that exists and takes the caller's umask for a new one.
chmod 0644 /etc/default/tt-device-broker
install -m 0755 "$REPO/deploy/tt-device-client-setup.sh" "$R/client-setup.sh"
install -m 0755 "$REPO/deploy/tt-device-reconcile.sh" "$R/reconcile.sh"
install -m 0755 "$REPO/deploy/tt-device-autoupdate.sh" "$R/autoupdate.sh"

echo "==> apply host config (unit + watchdog + sudoers + reconcile units + hooks)"
# Single source of truth, shared with auto-update — so a change to the unit,
# sudoers, or reconcile units reaches every host on the next version bump with no
# manual installer re-run.
venv_flip "$R" "$NEW_VENV"
bash "$REPO/deploy/apply-host-config.sh" "$REPO"

# Spec 08 I25: the broker's first start comes only after the pinned fabric validator is built. A
# broker started without it gets a 77 from its startup fabric pass and holds the device
# fabric-unverified until the build lands, so a fresh install never comes up verified. On an
# upgrade the old `current` stays in place until the new build flips it, so only a host whose
# `current` has no open tool waits here. apply-host-config kicked the build with --no-block; this `start`
# joins that run (or starts one) and returns when it ends. A failed build fails the install, and
# the broker is not (re)started on a host whose fabric it cannot check.
validator_built() {
    local cur="$R/validator/current"
    [ -x "$cur/build/programming_examples/distributed/fabric_open_probe" ]
}
if ! validator_built; then
    echo "==> build the pinned fabric validator before the broker starts (first install: can take tens of minutes)"
    systemctl start tt-device-fabric-validator.service \
        || { echo "install: fabric validator build failed — broker NOT started. Check: journalctl -u tt-device-fabric-validator -e" >&2; exit 1; }
    validator_built \
        || { echo "install: fabric validator build finished but $R/validator/current is incomplete — broker NOT started. Check: journalctl -u tt-device-fabric-validator -e" >&2; exit 1; }
fi

# `enable --now` does not restart an already-active unit, so an upgrade needs the explicit restart
# to leave the rebuilt venv running.
systemctl enable tt-device-broker
systemctl restart tt-device-broker
systemctl enable --now tt-device-reconcile.timer >/dev/null 2>&1 \
    || { echo "install: could not enable tt-device-reconcile.timer — agent wiring and config reconcile will not run" >&2; exit 1; }
# A unit that 'enabled' cleanly can still be masked/unarmed, leaving users unwired and
# config drift unreconciled; confirm it is armed before declaring the install done.
systemctl is-active --quiet tt-device-reconcile.timer \
    || { echo "install: tt-device-reconcile.timer enabled but not active — agent wiring and config reconcile will not run" >&2; exit 1; }
# Wire the invoking user now (don't make them wait for login/timer).
[ -n "${SUDO_USER:-}" ] && [ "${SUDO_USER}" != "root" ] \
    && sudo -u "$SUDO_USER" bash -lc "$R/client-setup.sh" >/dev/null 2>&1 || true

echo "==> wait for broker /health"
# `enable --now` returns once the unit launched, not once the socket serves — the broker
# may still be binding, or may have started and then crashed. On a locked host a dead broker
# is a total device outage, so a broker that never answers /health is a failed install, not a
# warning: poll until it answers, then hard-fail with where to look.
BROKER_UP=0
for _ in $(seq 1 30); do
    if curl -sf --max-time 5 --unix-socket "$SOCK" http://localhost/health >/dev/null 2>&1; then
        BROKER_UP=1; break
    fi
    sleep 1
done
[ "$BROKER_UP" = 1 ] \
    || { echo "install: broker did not answer /health after enable — check: journalctl -u tt-device-broker -e" >&2; exit 1; }
echo "==> health:"; curl -s --max-time 5 --unix-socket "$SOCK" http://localhost/health
# The restarted broker runs from the new venv; only now may the old one go.
venv_prune "$R"

MODE="COOPERATIVE (bare-metal allowed; route runs through tt-device-mcp)"
if [ "$LOCK" = "1" ]; then
    echo "==> locking device (shared host)"
    if "$R/venv/bin/tt-device-mcp" lock; then
        MODE="LOCKED (bare-metal denied; all device work via the broker)"
    else
        echo "    !! lock failed — host stays cooperative. Re-run: sudo tt-device-mcp lock" >&2
    fi
fi
echo
echo "DONE — mode: $MODE"
echo "  Shell (any user, no setup): tt-device-mcp run \"pytest ...\""
echo "  Claude/Cursor: wired automatically — at login, and within ~1 min for already-logged-in"
echo "                 users (reconcile timer). Restart an open Claude/Cursor to pick it up."
echo "  Lock policy: cooperative by default; lock a SHARED host with: sudo tt-device-mcp lock"
