# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""The fabric-check wrapper's ``--stages`` and ``--dispatch-trays`` options (spec 03 I124).

An operator running one stage or some trays gets a PARTIAL verdict and exit 79 when nothing failed. The broker's own call
sites pass neither option and run both stages as before. A partial run is part of the check: it never lifts a hold and
never counts as the fresh full pass the lift needs. No device is opened: the validator, the probe and the PCI tree are
stand-ins (tests/test_fabric_tray_dispatch.py)."""

import subprocess

import pytest

from tests.test_fabric_tray_dispatch import _SCRIPT, _pci_tree
from tests.test_post_job_fabric_reuse import _post_job, _reused, gate  # noqa: F401  (fixture)
from tests.test_post_reset_gate import mesh  # noqa: F401  (fixture)
from tt_device_mcp import server as srv
from tt_device_mcp.constants import FABRIC_CHECK_CANNOT_CHECK_RC, FABRIC_CHECK_PARTIAL_RC
from tt_device_mcp.health import monitor as monitor_mod
from tt_device_mcp.health.monitor import HealthMonitor
from tt_device_mcp.health.monitors import fabric
from tt_device_mcp.health.post_reset import FABRIC_DEBT, FabricDebt

# Fork-heavy deploy-script laps: one xdist worker runs them all (conftest: --dist loadgroup).
pytestmark = pytest.mark.xdist_group("forks")


def _wrapper(tmp_path, bus, *args, validator_rc=0, probe_rc=0, validator_body="echo validator-ran", **env_extra):
    """The wrapper with ``args``. The stand-in validator and probe each append their name to ``ran`` and the probe records
    the TT_VISIBLE_DEVICES of each call; returns ``(result, who ran, dispatch calls)``."""
    root = tmp_path / "root"
    root.mkdir(exist_ok=True)
    ran = tmp_path / "ran"
    calls = tmp_path / "dispatch-calls"
    validator = tmp_path / "run_cluster_validation"
    validator.write_text(f'#!/bin/sh\necho validator >>"{ran}"\n{validator_body}\nexit {validator_rc}\n')
    probe = tmp_path / "distributed_program_dispatch"
    probe.write_text(
        f'#!/bin/bash\necho probe >>"{ran}"\necho "${{TT_VISIBLE_DEVICES-UNSET}}" >>"{calls}"\n'
        f'echo "  what():  TT_THROW: chip did not run the program"\nexit {probe_rc}\n'
        if probe_rc
        else f'#!/bin/bash\necho probe >>"{ran}"\necho "${{TT_VISIBLE_DEVICES-UNSET}}" >>"{calls}"\nexit 0\n'
    )
    for f in (validator, probe):
        f.chmod(0o755)
    env = {
        "PATH": "/usr/local/bin:/usr/bin:/bin",
        "TTDEV_FABRIC_STAGE_GAP_SEC": "0",
        "TTDEV_FABRIC_TRAY_GAP_SEC": "0",
        "TTDEV_FABRIC_BIN": str(validator),
        "TTDEV_FABRIC_RUNTIME_ROOT": str(root),
        "TTDEV_FABRIC_CACHE": str(tmp_path / "cache"),
        "TTDEV_DISPATCH_BIN": str(probe),
        "TTDEV_PCI_DEVICES_DIR": str(bus),
        "TTDEV_HUGEPAGES_1G_NR": str(tmp_path / "no-pool"),
        **env_extra,
    }
    r = subprocess.run(["bash", str(_SCRIPT), *args], env=env, capture_output=True, text=True, timeout=30)
    return (
        r,
        ran.read_text().split() if ran.exists() else [],
        calls.read_text().splitlines() if calls.exists() else [],
    )


@pytest.fixture
def galaxy(tmp_path):
    bus, bdfs = _pci_tree(tmp_path, [8, 8, 8, 8])
    return bus, bdfs, sorted(bdfs)


def test_the_brokers_own_call_runs_both_stages_over_every_tray_and_is_no_partial_run(tmp_path, galaxy):
    bus, bdfs, roots = galaxy
    r, ran, calls = _wrapper(tmp_path, bus)
    assert r.returncode == 0, r.stderr
    assert ran == ["validator", "probe", "probe", "probe", "probe"]
    assert calls == [",".join(bdfs[root]) for root in roots]
    assert "PARTIAL" not in r.stderr


def test_dispatch_stage_alone_on_one_tray_is_partial_and_runs_nothing_else(tmp_path, galaxy):
    bus, bdfs, _ = galaxy
    r, ran, calls = _wrapper(tmp_path, bus, "--stages", "dispatch", "--dispatch-trays", "pci0000:80")
    assert r.returncode == FABRIC_CHECK_PARTIAL_RC, r.stderr
    assert ran == ["probe"], "no validator run, one dispatch"
    assert calls == [",".join(bdfs["pci0000:80"])]
    assert "PARTIAL run (stages dispatch, trays pci0000:80)" in r.stderr
    assert (
        "dispatch started on tray pci0000:80" in r.stderr and "dispatch ended on tray pci0000:80 (exit 0)" in r.stderr
    )
    assert "fabric healthy" not in r.stderr and "dispatch OK: every chip" in r.stderr
    last = (tmp_path / "cache" / "cluster_validation_logs" / "last-run.log").read_text()
    assert "PARTIAL run" in last.splitlines()[-2] and last.splitlines()[-1].startswith("fabric-check: run exit 79 ")


def test_dispatch_trays_pick_and_order_the_trays(tmp_path, galaxy):
    bus, bdfs, _ = galaxy
    r, ran, calls = _wrapper(tmp_path, bus, "--dispatch-trays=pci0000:c0,pci0000:00", "--stages=dispatch")
    assert r.returncode == FABRIC_CHECK_PARTIAL_RC, r.stderr
    assert calls == [",".join(bdfs["pci0000:c0"]), ",".join(bdfs["pci0000:00"])]


def test_both_stages_with_a_tray_list_runs_the_validator_then_only_those_trays(tmp_path, galaxy):
    bus, bdfs, _ = galaxy
    r, ran, calls = _wrapper(tmp_path, bus, "--dispatch-trays", "pci0000:40")
    assert r.returncode == FABRIC_CHECK_PARTIAL_RC, r.stderr
    assert ran == ["validator", "probe"]
    assert calls == [",".join(bdfs["pci0000:40"])]


def test_validator_stage_alone_never_dispatches_and_is_partial(tmp_path, galaxy):
    bus, _, _ = galaxy
    r, ran, calls = _wrapper(tmp_path, bus, "--stages", "validator")
    assert r.returncode == FABRIC_CHECK_PARTIAL_RC, r.stderr
    assert ran == ["validator"] and calls == []
    assert "PARTIAL run (stages validator)" in r.stderr


def test_a_partial_run_that_fails_keeps_its_failure_exit(tmp_path, galaxy):
    bus, _, _ = galaxy
    r, ran, _ = _wrapper(tmp_path, bus, "--stages", "dispatch", "--dispatch-trays", "pci0000:80", probe_rc=1)
    assert r.returncode == 1, r.stderr
    assert "dispatch FAILED on a green fabric on tray pci0000:80" in r.stderr


@pytest.mark.parametrize(
    "args",
    [
        ["--stages", "both"],
        ["--stages"],
        ["--dispatch-trays", "pci0000:99"],
        ["--dispatch-trays", "tray4"],
        ["--stages", "validator", "--dispatch-trays", "pci0000:80"],
        ["--env-stage", "dispatch"],
    ],
    ids=["bad-stage", "no-value", "no-such-tray", "not-a-root-complex", "trays-without-dispatch", "unknown-option"],
)
def test_a_bad_option_is_cannot_check_and_runs_nothing(tmp_path, galaxy, args):
    bus, _, _ = galaxy
    r, ran, _ = _wrapper(tmp_path, bus, *args)
    assert r.returncode == FABRIC_CHECK_CANNOT_CHECK_RC, r.stderr
    assert ran == []


def test_a_named_tray_that_is_not_the_probes_eight_chips_never_falls_back_to_the_whole_mesh(tmp_path):
    bus, _ = _pci_tree(tmp_path, [8, 8, 8, 7])
    r, ran, calls = _wrapper(tmp_path, bus, "--stages", "dispatch", "--dispatch-trays", "pci0000:c0")
    assert r.returncode == FABRIC_CHECK_CANNOT_CHECK_RC, r.stderr
    assert calls == [] and "no whole-mesh fallback" in r.stderr


def test_the_environment_cannot_narrow_the_run(tmp_path, galaxy):
    """Spec 03 I124: what the broker's own check runs never changes by environment."""
    bus, _, _ = galaxy
    r, ran, _ = _wrapper(
        tmp_path, bus, TTDEV_FABRIC_STAGES="dispatch", TTDEV_FABRIC_DISPATCH_TRAYS="pci0000:80", STAGES="dispatch"
    )
    assert r.returncode == 0 and ran == ["validator", "probe", "probe", "probe", "probe"]


# ---- a partial verdict is never a pass -------------------------------------------------------------


@pytest.fixture
def override_monitor(monkeypatch, health_deps, tmp_path):
    """A HealthMonitor whose operator wrapper (the override path, judged on its exit code alone) exits ``state['rc']``."""
    m = HealthMonitor(health_deps)
    state = {"rc": FABRIC_CHECK_PARTIAL_RC, "events": []}

    async def check(argv, env, **kw):
        return state["rc"], "fabric-check: PARTIAL run (stages dispatch, trays pci0000:80): not a verdict\n"

    monkeypatch.setattr(m, "_fabric_check_cmd", lambda: "fabric-check.sh --stages dispatch")
    monkeypatch.setattr(m, "_begin_action_row", lambda *a, **k: None)
    monkeypatch.setattr(m, "_write_action_log", lambda *a, **k: None)
    monkeypatch.setattr(fabric, "build_command", lambda **kw: (["fabric-check.sh"], {}))
    monkeypatch.setattr(fabric, "check", check)
    monkeypatch.setattr(monitor_mod, "health_dir", lambda: tmp_path)
    monkeypatch.setattr(monitor_mod, "capture_incident", lambda *a, **k: None)
    monkeypatch.setattr(monitor_mod, "health_event", lambda ev, **f: state["events"].append((ev, f)))
    return m, state


@pytest.mark.asyncio
async def test_a_partial_exit_is_neither_the_true_a_lift_needs_nor_the_false_that_resets(override_monitor):
    m, state = override_monitor
    ok, detail = await m._verify_fabric_health_body(60)
    assert ok is None
    assert "PARTIAL" in detail
    state["rc"] = 0
    ok, _ = await m._verify_fabric_health_body(60)
    assert ok is True, "the control: exit 0 is still a pass"
    state["rc"] = 1
    ok, _ = await m._verify_fabric_health_body(60)
    assert ok is False, "and a failure is still a failure"


def test_a_partial_verdict_stamps_no_fresh_full_pass():
    debt = FabricDebt()
    debt.note_fabric(None)
    assert debt.pass_monotonic == 0.0 and not debt.passed_since_start
    debt.note_reset("tt-smi -glx_reset")
    debt.note_fabric(None)
    assert debt.owed, "a partial run settles no reset's fabric debt"
    debt.note_fabric(True)
    assert debt.pass_monotonic > 0.0 and not debt.owed, "the control: a full pass does"


@pytest.mark.asyncio
async def test_a_partial_run_cannot_lift_a_hold_after_the_job(gate, monkeypatch):  # noqa: F811
    """The pass the post-job gate reuses (spec 03 I122/I78) is stale; a partial verdict that follows does not refresh it,
    so the hold keeps its own full check."""
    monkeypatch.setattr(FABRIC_DEBT, "pass_monotonic", gate["now"] - srv.HOLD_LIFT_PASS_FRESH_SEC - 1)
    FABRIC_DEBT.note_fabric(None)
    await _post_job(gate)
    assert gate["ran"] == [True] and not _reused(gate)
