# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Shared shell-script assertions for the test_deploy_* fail-closed suites."""

import os
from pathlib import Path


def _statements(script: Path) -> list[str]:
    """Logical shell statements: backslash-continued source lines joined into one string,
    so an `... || { ...; exit 1; }` spread over two lines reads as a single unit."""
    out: list[str] = []
    buf = ""
    for line in script.read_text().splitlines():
        stripped = line.rstrip()
        if stripped.endswith("\\"):
            buf += stripped[:-1] + " "
            continue
        buf += stripped
        out.append(buf)
        buf = ""
    if buf:
        out.append(buf)
    return out


def _one(script: Path, *needles: str) -> str:
    """The single logical statement containing every needle."""
    hits = [s for s in _statements(script) if all(n in s for n in needles)]
    assert len(hits) == 1, f"expected exactly one statement matching {needles} in {script.name}, got {hits}"
    return hits[0]


# Shell stand-ins for the lap simulations, which run the autoupdate script's own lines hundreds of
# times per test. Each saves a process per call and changes nothing a lap can see:
# - mv: the script writes a small file whole as `echo ... > "$f.$$" && mv -f "$f.$$" "$f"` on
#   every lap or poll. This writes the same bytes to "$f" with builtins; "$f.$$" stays behind,
#   which the script never reads (its exit trap removes the hold's). Any other mv, or a target
#   that is a link or not a plain file, is the real one. The tests that pin the rename itself
#   (no half-written hold, no temporary left) define their own mv over this one.
# - rm: `rm -f` of paths none of which exist does nothing, as rm would; otherwise the real one.
# - au_cap: the script's capture seam, `au_cap v cmd args` for `v="$(cmd args)"`. The stand-ins for
#   systemd, pgrep and curl are shell functions, so each $(...) of one is a subshell, several on every
#   poll of a drain. This runs the command in the shell itself, its stdout through a file beside
#   $ROOT, and keeps what $(...) keeps: the output less its trailing newlines, and the exit status.
#   tests/test_deploy_autoupdate_forks.py holds it to the script's own au_cap.
LAP_STAND_INS = r"""au_cap() {
    local _cap_f="${ROOT%/*}/au-cap.${#FUNCNAME[@]}" _cap_o="" _cap_rc=0
    "${@:2}" > "$_cap_f" || _cap_rc=$?
    IFS= read -r -d '' _cap_o < "$_cap_f"
    while [ "${_cap_o%$'\n'}" != "$_cap_o" ]; do _cap_o="${_cap_o%$'\n'}"; done
    printf -v "$1" '%s' "$_cap_o"
    return "$_cap_rc"
}
mv() {
    if [ "$#" -eq 3 ] && [ "$1" = -f ] && [ "$2" = "$3.$$" ] && [ -f "$2" ] && [ ! -L "$2" ] \
        && { [ ! -e "$3" ] && [ ! -L "$3" ] || { [ -f "$3" ] && [ ! -L "$3" ]; }; }; then
        local _mv_b=""
        IFS= read -r -d '' _mv_b < "$2"
        printf '%s' "$_mv_b" > "$3"
    else
        command mv "$@"
    fi
}
rm() {
    if [ "${1-}" = -f ]; then
        local _rm_p
        for _rm_p in "${@:2}"; do
            if [ -e "$_rm_p" ] || [ -L "$_rm_p" ]; then
                command rm "$@"
                return
            fi
        done
        return 0
    fi
    command rm "$@"
}
"""


def _own_window(text):
    """The window-only setting takes only a window file of root's (spec 08 I24); here, one of the test's own user."""
    root = '[ "$uid" = 0 ]'
    assert text.count(root) == 1
    return text.replace(root, f'[ "$uid" = {os.getuid()} ]')


def _clock(text):
    """The script's seams (au_now, au_cap, au_time, au_root_uid) and its decision log (au_log) as it
    defines them, ahead of the source: the lap reads the real clock. The log's journal line goes to a
    no-op logger, never the host's journal; a test that checks it defines its own logger after this."""
    i = text.index("au_now() {")
    return text[i : text.index("\n}\n", text.index("au_log() {", i)) + 3] + "logger() { :; }\n"
