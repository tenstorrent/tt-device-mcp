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


def test_build_command_takes_no_parameters():
    import inspect

    assert list(inspect.signature(fabric.build_command).parameters) == []


# --- (b) the wrapper ------------------------------------------------------------------------------


def test_the_wrapper_runs_the_tool_with_no_arguments_and_passes_on_exit_0(tmp_path):
    r, argv_log = run_wrapper(tmp_path, "echo 'fabric-open: OK'\nexit 0")
    assert r.returncode == 0, r.stderr
    assert argv_log.read_text().splitlines() == ["0"], "the tool was handed arguments"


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


# --- (c) one AER stop count ------------------------------------------------------------------------


def test_the_wrappers_aer_stop_count_is_the_brokers():
    m = re.search(r"^AER_STOP_COUNT=(\d+)$", _WRAPPER.read_text(), re.M)
    assert m is not None, "the wrapper no longer sets AER_STOP_COUNT"
    assert int(m.group(1)) == telemetry.AER_STOP_COUNT


# --- (d) nothing but the open remains --------------------------------------------------------------

_GONE = (
    "--stages",
    "--dispatch-trays",
    "TTDEV_FABRIC_ITERS",
    "TTDEV_FABRIC_DESCRIPTOR",
    "TT_DEVICE_MCP_FABRIC_LIGHT",
    "run_cluster_validation",
    "distributed_program_dispatch",
)


@pytest.mark.parametrize(
    "path",
    [
        _WRAPPER,
        _ROOT / "src" / "tt_device_mcp" / "health" / "monitors" / "fabric.py",
        _ROOT / "src" / "tt_device_mcp" / "constants.py",
    ],
    ids=lambda p: p.name,
)
def test_no_option_or_setting_for_traffic_programs_or_tray_dispatch_remains(path):
    text = path.read_text()
    assert [s for s in _GONE if s in text] == []
