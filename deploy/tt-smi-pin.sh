# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# The tt-smi in the broker's venv, sourced by broker-venv.sh (the installer) and tt-device-autoupdate.sh
# (spec 08 I36): exactly TT_SMI_PIN. TTDEV_TT_SMI_PINNED=0 in /etc/default/tt-device-broker: a released tt-smi.
# The repo is a literal, like the updater's own source (I16).
#
# Full 40-char SHA: pip fetches it by hash.
TT_SMI_PIN=d32d4d9cc3c7f9cfe5028c4fdbf77fd5473f97c6
TT_SMI_PIN_REPO=https://github.com/tenstorrent/tt-smi

# Whether venv $1 already has the tt-smi the setting asks for. The version does not tell a pinned commit from the
# release it was cut from; the commit pip records does (a release has none). Builtins only: every idle lap asks.
tt_smi_current() {
    local f s="" have="" re='"commit_id": *"([0-9a-f]+)"'
    for f in "$1"/lib/python*/site-packages/tt_smi-*.dist-info/direct_url.json; do
        [ ! -r "$f" ] || IFS= read -r -d '' s < "$f" || true
    done
    if [[ $s =~ $re ]]; then have="${BASH_REMATCH[1]}"; fi
    if [ "${TTDEV_TT_SMI_PINNED:-1}" = 0 ]; then [ -z "$have" ]; else [ "$have" = "$TT_SMI_PIN" ]; fi
}

tt_smi_stock() {
    "$1/bin/pip" install -q --force-reinstall tt-smi && TTDEV_TT_SMI_PINNED=0 tt_smi_current "$1"
}

# Put the tt-smi the setting asks for into venv $1; nothing runs when it is there. pip builds and resolves before it
# removes anything, so a bad or unreachable pin leaves the installed tt-smi working. The first install brings the
# pin's dependencies; pip skips the package itself when its version is the installed one, so the second swaps it.
tt_smi_apply() {
    local want="tt-smi @ git+$TT_SMI_PIN_REPO@$TT_SMI_PIN"
    tt_smi_current "$1" && return 0
    if [ "${TTDEV_TT_SMI_PINNED:-1}" = 0 ]; then tt_smi_stock "$1"; return; fi
    "$1/bin/pip" install -q "$want" || return 1
    tt_smi_current "$1" || "$1/bin/pip" install -q --force-reinstall --no-deps "$want" || return 1
    if tt_smi_current "$1" && timeout 120 "$1/bin/tt-smi" --help >/dev/null; then return 0; fi
    echo "tt-smi: the pinned commit $TT_SMI_PIN does not run; putting the released tt-smi back" >&2
    tt_smi_stock "$1"
    return 1
}
