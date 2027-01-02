#!/usr/bin/env bash
# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Template for TT_DEVICE_MCP_MANUAL_RECOVERY_CMD (spec 04 I27): is an operator recovering this
# host right now? The broker stands back from its own off-bus power cycle while this says yes.
#
# Looks in the sudo journal and in auth.log (TT_MANUAL_RECOVERY_AUTHLOG, default /var/log/auth.log,
# skipped only when absent; read from its end, as far back as the window) for a sudo-run reboot,
# poweroff, shutdown, halt, kexec or an ipmitool power action within the last
# TT_MANUAL_RECOVERY_WINDOW_MIN minutes (default 30). The ipmitool actions are chassis power
# cycle/reset/off/on/soft, mc reset, and a raw chassis-control or BMC reset. Read-only BMC queries
# (sensor, sdr, fru, chassis power status, dcmi power reading) do not count.
#
#   exit 0   an operator recovery was seen (stand back); the matching line is printed
#   exit 1   none seen
#   exit 2   the journal or an existing auth.log could not be read, or the journal hides other
#            users' entries (the broker stands back on this too: unknown is not "none")
#
# Usage: tt-manual-recovery-check.sh [window-minutes]
set -u
now="$(date +%s)"
# The check cannot answer: the broker stands back on exit 2, since unknown is not "none".
unreadable() {
    echo "$1 unreadable: $2" >&2
    exit 2
}
window="${1:-${TT_MANUAL_RECOVERY_WINDOW_MIN:-30}}"
case "$window" in '' | *[!0-9]*) echo "bad window: $window" >&2; exit 2 ;; esac
journal="${TT_MANUAL_RECOVERY_JOURNALCTL:-journalctl}"
# No -q: a caller outside the journal's groups gets only its own entries and a warning, which -q
# would hide; that warning is an unreadable journal, not an empty one.
if ! out="$("$journal" _COMM=sudo --since "-${window}min" --no-pager -o short-iso 2>&1)"; then
    unreadable journal "${out: -200}"
fi
hidden='insufficient permissions|not seeing messages from other users|no journal files'
if printf '%s\n' "$out" | grep -qiE "$hidden"; then
    unreadable journal "${out: -200}"
fi
recovery() {
    grep -aE 'COMMAND=' | grep -aE \
        -e '(^|[/ =])(reboot|poweroff|shutdown|halt|kexec)( |$)' \
        -e 'systemctl +(reboot|poweroff|halt|kexec)' \
        -e 'ipmitool .*power +(cycle|reset|off|on|soft)( |$)' \
        -e 'ipmitool .*mc +reset( |$)' \
        -e 'ipmitool .*raw +(0x)?0*6 +(0x)?0*[23]( |$)' \
        -e 'ipmitool .*raw +(0x)?0*0 +(0x)?0*2( |$)'
}
hit="$(printf '%s\n' "$out" | recovery | tail -n 1)"
authlog="${TT_MANUAL_RECOVERY_AUTHLOG:-/var/log/auth.log}"
if [ -z "$hit" ] && [ -e "$authlog" ] && [ ! -r "$authlog" ]; then
    unreadable auth.log "$authlog"
fi
# Epoch seconds of an auth.log line's stamp; auth.log stamps lines either RFC 3339
# (2026-10-13T19:34:12.5+00:00) or syslog style (Oct 13 19:34:12). Fails when the stamp does not parse.
# A syslog stamp has no year and date reads it in this one, so a time more than a day ahead of now
# (a December line read in early January) is the year before.
line_epoch() {
    local -a f
    local t
    # Split into words without glob expansion: a '*' in a line must not expand to file names.
    read -ra f <<< "$1"
    case "${f[0]:-}" in
    [0-9]*) date -d "${f[0]}" +%s 2>/dev/null ;;
    *)
        t="$(date -d "${f[0]:-} ${f[1]:-} ${f[2]:-}" +%s 2>/dev/null)" || return 1
        [ "$t" -le $((now + 86400)) ] || t="$(date -d "${f[0]} ${f[1]} ${f[2]} 1 year ago" +%s 2>/dev/null)" || return 1
        echo "$t"
        ;;
    esac
}
if [ -z "$hit" ] && [ -e "$authlog" ]; then
    # auth.log can be hundreds of MB and the broker allows this check only a few seconds, so read it
    # from the end: start with a few MB and grow the read until its first whole line is older than the
    # window (or it is the whole file). A line whose stamp does not parse is skipped; a failed read
    # leaves the answer unknown.
    cutoff=$((now - window * 60))
    size="$(stat -c %s "$authlog")" || unreadable auth.log "$authlog"
    chunk=$(( 4 * 1024 * 1024 ))
    while :; do
        text="$(tail -c "$chunk" "$authlog")" || unreadable auth.log "$authlog"
        [ "$chunk" -ge "$size" ] && break
        # The first line of a partial read is cut short: judge the window by the lines after it.
        while IFS= read -r line; do
            t="$(line_epoch "$line")" && break
        done < <(head -n 51 <<< "$text" | tail -n +2)
        [ -n "${t:-}" ] && [ "$t" -lt "$cutoff" ] && break
        t=""
        chunk=$(( chunk * 4 ))
    done
    # The first line of a partial read is cut short, so a stamp left in it could read as a recent time.
    [ "$chunk" -lt "$size" ] && text="${text#*$'\n'}"
    sudo_lines="$(printf '%s\n' "$text" | grep -a 'sudo')"
    while IFS= read -r line; do
        t="$(line_epoch "$line")" || continue
        [ "$t" -ge "$cutoff" ] && hit="$line"
    done < <(printf '%s\n' "$sudo_lines" | recovery | tail -n 50)
fi
if [ -n "$hit" ]; then
    echo "$hit"
    exit 0
fi
exit 1
