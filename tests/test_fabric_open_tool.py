# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""The fabric check is one tool: one FABRIC_1D open of the 4x8 mesh, a synchronize, a close.

The broker's built-in command and the shipped wrapper both run that tool with no arguments. Nothing
here touches a device: the tool is a tiny stand-in script, and the PCI tree is a stand-in directory.
"""

import re
import subprocess
from pathlib import Path

import pytest

from tt_device_mcp import telemetry
from tt_device_mcp.constants import FABRIC_CHECK_CANNOT_CHECK_RC
from tt_device_mcp.health.monitors import fabric

_ROOT = Path(__file__).resolve().parent.parent
_WRAPPER = _ROOT / "deploy" / "tt-device-fabric-check.sh"
_TOOL_REL = "build/programming_examples/distributed/fabric_open_probe"

# Wrapper runs are fork-heavy: one xdist worker runs them all (conftest: --dist loadgroup).
pytestmark = pytest.mark.xdist_group("forks")


def run_wrapper(tmp_path, tool_body, *, extra_env=None, args=()):
    """Run the wrapper against a stand-in tool script (``None`` = no tool at all); ``(result, argv_log)``.

    The tool records its own arguments, one per line, in ``argv_log`` and then runs ``tool_body``."""
    root = tmp_path / "root"
    root.mkdir(exist_ok=True)
    argv_log = tmp_path / "argv.log"
    tool = tmp_path / "fabric_open_probe"
    if tool_body is not None:
        tool.write_text(f"#!/bin/bash\nprintf '%s\\n' \"$#\" \"$@\" > '{argv_log}'\n{tool_body}\n")
        tool.chmod(0o755)
    env = {
        "PATH": "/usr/local/bin:/usr/bin:/bin",
        "TTDEV_FABRIC_BIN": str(tool),
        "TTDEV_FABRIC_RUNTIME_ROOT": str(root),
        "TTDEV_FABRIC_CACHE": str(tmp_path / "cache"),
        "TTDEV_PCI_DEVICES_DIR": str(tmp_path / "no-pci"),
        **(extra_env or {}),
    }
    r = subprocess.run(["bash", str(_WRAPPER), *args], env=env, capture_output=True, text=True, timeout=60)
    return r, argv_log


# --- (a) the broker's own command ------------------------------------------------------------------


def test_build_command_runs_the_tool_with_no_arguments(tmp_path, monkeypatch):
    vroot = tmp_path / "validator"
    tool = vroot / "current" / _TOOL_REL
    tool.parent.mkdir(parents=True)
    tool.write_text("#!/bin/sh\n")
    tool.chmod(0o755)
    monkeypatch.setenv("TTDEV_VALIDATOR_ROOT", str(vroot))
    monkeypatch.delenv("TTDEV_FABRIC_BIN", raising=False)
    monkeypatch.delenv("TT_DEVICE_MCP_FABRIC_CHECK_CMD", raising=False)
    monkeypatch.setattr(fabric.privileges, "is_root", lambda: True)
    built = fabric.build_command()
    assert built is not None
    argv, _env = built
    assert argv == [str(tool)]


def test_the_wrapper_runs_the_tool_with_no_arguments_and_passes_on_exit_0(tmp_path):
    r, argv_log = run_wrapper(tmp_path, "echo 'fabric-open: OK'\nexit 0")
    assert r.returncode == 0, r.stderr
    assert argv_log.read_text().splitlines() == ["0"], "the tool was handed arguments"


def test_the_wrapper_hands_the_hosts_chip_count_to_the_tool_and_passes_an_8_chip_host(tmp_path):
    body = 'echo "expected=$TT_DEVICE_MCP_EXPECTED_CHIPS"\n[ "$TT_DEVICE_MCP_EXPECTED_CHIPS" = 8 ] || exit 2\nexit 0'
    r, _ = run_wrapper(tmp_path, body, extra_env={"TT_DEVICE_MCP_EXPECTED_CHIPS": "8"})
    assert r.returncode == 0, r.stderr
    assert "fabric open OK" in r.stderr
    assert "32 devices" not in r.stderr, "an 8-chip host's pass must not claim a galaxy open"


# The tool's own count rule: 32 when none is declared, and a host that shows another number opens nothing.
_COUNTING_TOOL = """e="${TT_DEVICE_MCP_EXPECTED_CHIPS:-32}"; echo "run expected=$e" >>"$RUNS"
[ "$e" = "$FOUND" ] && exit 0
echo "fabric-open: FAILED: expected $e devices, found $FOUND; nothing opened"; exit 2"""


def _counting_run(tmp_path, found, dmi="X570", **env):
    (tmp_path / "dmi").write_text(dmi + "\n")
    extra = {"FOUND": found, "RUNS": str(tmp_path / "runs"), "TTDEV_DMI_PRODUCT_FILE": str(tmp_path / "dmi"), **env}
    r, _ = run_wrapper(tmp_path, _COUNTING_TOOL, extra_env=extra)
    return r, (tmp_path / "runs").read_text().splitlines()


@pytest.mark.parametrize("found", ["1", "2", "4", "8"])
def test_a_card_host_with_no_declared_count_opens_the_chips_it_has(tmp_path, found):
    r, runs = _counting_run(tmp_path, found)
    assert r.returncode == 0, r.stderr
    assert runs == ["run expected=32", f"run expected={found}"]
    assert f"opening the {found} chip(s) the tool found" in r.stderr


@pytest.mark.parametrize(
    ("found", "env"),
    [
        ("24", {"dmi": "Galaxy Blackhole"}),
        ("24", {"TT_DEVICE_MCP_RESET_MODE": " Galaxy"}),
        ("3", {"TT_DEVICE_MCP_EXPECTED_CHIPS": "4"}),
        ("24", {"TT_DEVICE_MCP_EXPECTED_CHIPS": "32"}),
        ("0", {}),
    ],
)
def test_a_host_whose_count_is_known_is_never_judged_by_the_chips_found(tmp_path, found, env):
    r, runs = _counting_run(tmp_path, found, **env)
    assert r.returncode == 1, r.stderr
    assert len(runs) == 1
    assert "nothing opened -> UNHEALTHY" in r.stderr


def test_a_card_host_that_shows_fewer_chips_than_before_fails(tmp_path):
    assert _counting_run(tmp_path, "2")[0].returncode == 0
    r, runs = _counting_run(tmp_path, "1")
    assert r.returncode == 1, r.stderr
    assert runs[2:] == ["run expected=32"], "the mesh of the chips left must not be opened"
    assert "found 1 chip(s); this host has shown 2 before" in r.stderr
    assert _counting_run(tmp_path, "4")[0].returncode == 0, "more chips than before raises the mark"
    assert _counting_run(tmp_path, "2")[0].returncode == 1


def test_the_wrapper_refuses_an_option(tmp_path):
    r, argv_log = run_wrapper(tmp_path, "exit 0", args=("--stages",))
    assert r.returncode == FABRIC_CHECK_CANNOT_CHECK_RC
    assert not argv_log.exists(), "an option must stop the check before the tool runs"


def test_the_wrapper_fails_a_tool_that_reports_failure(tmp_path):
    r, _ = run_wrapper(tmp_path, "echo 'fabric-open: FAILED: 31 devices, expected 32'\nexit 1")
    assert r.returncode not in (0, FABRIC_CHECK_CANNOT_CHECK_RC)
    assert "fabric-open: FAILED: 31 devices, expected 32" in r.stderr


def test_the_failure_line_names_the_cause_not_the_device_count_line(tmp_path):
    r, _ = run_wrapper(tmp_path, "echo 'fabric-open: devices 32'\necho 'fabric-open: FAILED: link down'\nexit 1")
    assert r.returncode == 1
    assert "(rc=1): fabric-open: FAILED: link down ->" in r.stderr


def test_the_wrapper_cannot_check_when_the_tool_cannot_be_started(tmp_path):
    r, _ = run_wrapper(tmp_path, "exit 126")
    assert r.returncode == FABRIC_CHECK_CANNOT_CHECK_RC


def test_the_wrapper_cannot_check_when_the_tool_is_missing(tmp_path):
    r, argv_log = run_wrapper(tmp_path, None)
    assert r.returncode == FABRIC_CHECK_CANNOT_CHECK_RC
    assert "CANNOT CHECK" in r.stderr
    assert not argv_log.exists()


# --- (c) a crash of the tool on exit ----------------------------------------------------------------

_CLOSED = "echo 'fabric-open: OK closed'\n"
_HEAP = "echo 'double free or corruption (fasttop)' >&2\n"
_ABORT = "ulimit -c 0; kill -ABRT $$"


@pytest.mark.parametrize(
    "message",
    [
        "double free or corruption (fasttop)",
        "malloc(): unaligned fastbin chunk detected",
        "corrupted size vs. prev_size in fastbins",
        "free(): invalid pointer",
    ],
)
def test_a_heap_abort_on_exit_after_a_clean_close_passes_and_says_so(tmp_path, message):
    r, _ = run_wrapper(tmp_path, f"{_CLOSED}echo '{message}' >&2\n{_ABORT}")
    assert r.returncode == 0, r.stderr
    lines = [line for line in r.stderr.splitlines() if "crashed on exit" in line]
    assert len(lines) == 1 and f"(rc=134: {message})" in lines[0]


def test_an_exit_crash_with_a_chip_in_the_wrong_iommu_mode_fails_and_names_it(tmp_path):
    mismatch = "IOMMU state mismatch for chip 28: expected enabled, got disabled"
    r, _ = run_wrapper(tmp_path, f"echo '{mismatch}'\n{_CLOSED}{_HEAP}{_ABORT}")
    assert r.returncode == 1, r.stderr
    assert f"(rc=134): {mismatch} -> UNHEALTHY" in r.stderr and "crashed on exit" not in r.stderr


@pytest.mark.parametrize(
    "body",
    [
        _HEAP + _ABORT,  # never closed
        _HEAP + _CLOSED + _ABORT,  # the heap message came before the close
        _CLOSED + _ABORT,  # an abort for another reason
        _CLOSED + _HEAP + "exit 1",  # no abort
        _CLOSED + _HEAP + "ulimit -c 0; kill -BUS $$",  # a chip that stopped answering
        _CLOSED + "echo 'fabric-open: FAILED: x'\n" + _HEAP + _ABORT,
        _CLOSED + "echo \"terminate called after throwing an instance of 'x'\"\n" + _HEAP + _ABORT,
        _CLOSED + "echo '2026-01-02 03:04:05.678 | error    |  UMD | read failed'\n" + _HEAP + _ABORT,
    ],
)
def test_any_other_crash_still_fails(tmp_path, body):
    r, _ = run_wrapper(tmp_path, body)
    assert r.returncode == 1, r.stderr
    assert "UNHEALTHY" in r.stderr and "crashed on exit" not in r.stderr


@pytest.mark.parametrize(
    "fault, said",
    [
        ("rm -r '{chip}'", "no longer on the bus"),
        ("echo 'TOTAL_ERR_NONFATAL 1' > '{chip}/aer_dev_nonfatal'", "new PCIe AER errors"),
    ],
)
def test_an_exit_crash_never_hides_a_chip_gone_or_new_aer_errors(tmp_path, fault, said):
    chip = tmp_path / "pci" / "0000:01:00.0"
    chip.mkdir(parents=True)
    (chip / "vendor").write_text("0x1e52\n")
    (chip / "aer_dev_nonfatal").write_text("TOTAL_ERR_NONFATAL 0\n")
    pool = tmp_path / "nr_hugepages"
    pool.write_text("1\n")  # the wrapper wants one 1G page per chip; a CI host has none
    env = {"TTDEV_PCI_DEVICES_DIR": str(chip.parent), "TTDEV_HUGEPAGES_1G_NR": str(pool)}
    r, _ = run_wrapper(tmp_path, _CLOSED + _HEAP + _ABORT, extra_env=env)
    assert r.returncode == 0, r.stderr
    r, _ = run_wrapper(tmp_path, _CLOSED + fault.format(chip=chip) + "\n" + _HEAP + _ABORT, extra_env=env)
    assert r.returncode == 1, r.stderr
    assert said in r.stderr


def test_an_exit_crash_at_the_cap_is_still_no_verdict(tmp_path):
    r, _ = run_wrapper(tmp_path, _CLOSED + _HEAP + "exec sleep 30", extra_env={"TTDEV_FABRIC_OPEN_TIMEOUT": "1"})
    assert r.returncode == FABRIC_CHECK_CANNOT_CHECK_RC


# --- (d) one AER stop count ------------------------------------------------------------------------


def test_the_wrappers_aer_stop_count_is_the_brokers():
    m = re.search(r"^AER_STOP_COUNT=(\d+)$", _WRAPPER.read_text(), re.M)
    assert m is not None, "the wrapper no longer sets AER_STOP_COUNT"
    assert int(m.group(1)) == telemetry.AER_STOP_COUNT
