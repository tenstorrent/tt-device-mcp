#!/usr/bin/env bash
# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Install the link guard alone (spec 03 I132) on a host with no broker: its own venv under $R and
# tt-device-link-guard.service, enabled and (re)started. Idempotent. Run only by `install.sh --link-guard`.
set -euo pipefail
[ "$(id -u)" = 0 ] || { echo "install-link-guard: must run as root" >&2; exit 1; }
REPO="$(cd "$(dirname "$0")/.." && pwd)"
R=/opt/tt-device-link-guard

if systemctl is-active --quiet tt-device-broker.service || systemctl is-enabled --quiet tt-device-broker.service; then
    echo "install-link-guard: tt-device-broker is active or enabled here; the guard runs only where no broker does" >&2
    exit 1
fi

install -d -m 0755 "$R"
# shellcheck source=deploy/broker-venv.sh
. "$REPO/deploy/broker-venv.sh"
NEW_VENV="$(venv_build "$R" "$REPO")" || exit 1
venv_flip "$R" "$NEW_VENV"
install -m 0644 "$REPO/deploy/tt-device-link-guard.service" /etc/systemd/system/tt-device-link-guard.service
systemctl daemon-reload
systemctl enable tt-device-link-guard.service
systemctl restart tt-device-link-guard.service
venv_prune "$R"
echo "install-link-guard: done on $(hostname)"
