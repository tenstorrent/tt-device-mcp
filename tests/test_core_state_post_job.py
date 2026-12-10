# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Spec 03 I123: a Tensix core a job left running owes the post-job reset.

The probe's core pass reads every core's run signal in the eth-heartbeat attach and prints one line; the monitor
records a hit, or an error (cores it could not read), as no verdict; the gate pays either with the existing
present-mesh reset, and only the full check with fabric after it releases the device. The real probe pass and the real gate run here; only the device reads are scripted.
"""

import pytest

from tests.test_eth_heartbeat_probe import CTX, LOC, FakeContext, FakeDevice, _fast_window, probe
from tests.test_eth_timeout_retry import ADVANCING, mesh  # noqa: F401 (fixture)
from tt_device_mcp import constants
from tt_device_mcp import server as srv
from tt_device_mcp.fsm import ServerState
from tt_device_mcp.health import monitor as monitor_mod
from tt_device_mcp.health.core import Verdict
from tt_device_mcp.health.monitors import eth

DONE = 0
GO = 0x80 << probe.GO_SIGNAL_SHIFT
INIT = 0x40 << probe.GO_SIGNAL_SHIFT

# ---------------------------------------------------------------- the probe's core pass


class _Cores(FakeDevice):
    def __init__(self, dev_id, locs, arch="blackhole"):
        super().__init__(dev_id, arch, [])
        self._workers = locs

    def get_block_locations(self, block_type):
        assert block_type == "functional_workers"
        return self._workers


def _words(monkeypatch, per_core):
    """read_word_from_device for the go_msg address: ``per_core[loc]`` is a word, or a list read one per call (the last
    one repeats), or an exception to raise."""
    seen = {"reads": 0}

    def read(loc, addr, context=None):
        assert addr == probe.GO_MSG_ADDR_BLACKHOLE == 1008, "the go_msg word of the pinned layout, read only"
        seen["reads"] += 1
        v = per_core[loc]
        if isinstance(v, list):
            v = v.pop(0) if len(v) > 1 else v[0]
        if isinstance(v, Exception):
            raise v
        return v

    monkeypatch.setattr(probe, "read_word_from_device", read)
    return seen


@pytest.fixture
def slept(monkeypatch):
    calls = []
    monkeypatch.setattr(probe.time, "sleep", calls.append)
    return calls


def _sweep(devices, deadline=4.0, skip=frozenset(), workers=1):
    return probe.core_state_sweep(devices, CTX, deadline, skip=skip, workers=workers)


def _fields(line):
    head, *rest = line.split()
    assert head == "core_state"
    return dict(kv.split("=") for kv in rest)


def test_every_core_done_is_ok_with_no_second_read(monkeypatch, slept):
    seen = _words(monkeypatch, {"a": DONE, "b": DONE, "c": DONE})
    f = _fields(_sweep([_Cores(0, ["a", "b"]), _Cores(1, ["c"])]))
    assert (f["chips"], f["cores"], f["not_done"], f["verdict"]) == ("2", "3", "0", "ok")
    assert slept == [] and seen["reads"] == 3, "a clean first read costs no wait and no second read"


def test_the_signal_is_the_top_byte_of_the_word(monkeypatch, slept):
    _words(monkeypatch, {"a": 0x00FFFFFF})
    assert _fields(_sweep([_Cores(0, ["a"])]))["verdict"] == "ok", "the low bytes are not the run signal"
    assert probe.go_signal(GO) == 0x80 and probe.go_signal(DONE) == probe.RUN_MSG_DONE


def test_a_core_done_on_the_second_read_is_not_a_hit(monkeypatch, slept):
    _words(monkeypatch, {"a": [GO, DONE], "b": DONE})
    f = _fields(_sweep([_Cores(0, ["a", "b"])]))
    assert (f["not_done"], f["verdict"]) == ("0", "ok")
    assert slept == [1.0]


@pytest.mark.parametrize("word", [GO, INIT], ids=["go", "init"])
def test_a_core_not_done_on_two_reads_one_second_apart_is_a_hit(monkeypatch, slept, capsys, word):
    _words(monkeypatch, {"a": word, "b": DONE})
    f = _fields(_sweep([_Cores(0, ["a", "b"])]))
    assert (f["cores"], f["not_done"], f["verdict"]) == ("2", "1", "hit")
    assert slept == [1.0]
    assert "go_msg signal not done" in capsys.readouterr().out


@pytest.mark.parametrize("bad", [OSError("gone"), probe.OFF_BUS], ids=["error", "offbus"])
def test_unreadable_cores_are_an_error_never_a_hit_and_never_ok(monkeypatch, slept, bad):
    _words(monkeypatch, {"a": bad, "b": DONE, "c": DONE})
    f = _fields(_sweep([_Cores(0, ["a", "b"]), _Cores(1, ["c"])]))
    assert (f["cores"], f["not_done"], f["verdict"]) == ("1", "0", "error")


def test_a_core_not_done_whose_second_read_fails_is_an_error_never_ok(monkeypatch, slept):
    _words(monkeypatch, {"a": [GO, OSError("gone")], "b": DONE})
    assert _fields(_sweep([_Cores(0, ["a", "b"])]))["verdict"] == "error"


def test_a_hit_elsewhere_stands_beside_unreadable_cores(monkeypatch, slept):
    _words(monkeypatch, {"a": OSError("gone"), "b": GO})
    assert _fields(_sweep([_Cores(0, ["a"]), _Cores(1, ["b"])]))["verdict"] == "hit"


def test_a_pass_past_its_deadline_is_an_error_never_ok(monkeypatch, slept):
    _words(monkeypatch, {"a": DONE})
    assert _fields(_sweep([_Cores(0, ["a"])], deadline=-1.0))["verdict"] == "error"


def test_a_chip_absent_from_pci_is_not_read(monkeypatch, slept):
    """A chip the eth sweep found off-bus is never read; a chip whose first go word comes back off-bus gets no more."""
    seen = _words(monkeypatch, {"a": DONE, "b": DONE, "c": probe.OFF_BUS, "d": DONE, "e": DONE})
    line = _sweep(
        [_Cores(0, ["a", "b"]), _Cores(1, ["c", "d"]), _Cores(2, ["e"])],
        skip={0},
    )
    f = _fields(line)
    assert (f["chips"], f["cores"], f["verdict"]) == ("2", "1", "error")
    assert seen["reads"] == 2, "chip 0 skipped (zero reads); chip 1 stopped at its first off-bus word; chip 2 read"


def test_a_chip_that_drops_off_the_bus_mid_pass_is_not_read_again_for_its_suspects(monkeypatch, slept):
    seen = _words(monkeypatch, {"a": GO, "b": probe.OFF_BUS, "c": GO})
    line = _sweep([_Cores(0, ["a", "b"]), _Cores(1, ["c"])])
    f = _fields(line)
    assert (f["not_done"], f["verdict"]) == ("1", "hit"), "chip 1's core is a hit; chip 0 is an error beside it"
    assert seen["reads"] == 4, "a, b, c once each and c again; chip 0's suspect a is not read a second time"


def test_chips_are_read_at_once_and_each_by_one_thread_only(monkeypatch, slept):
    import threading

    owner: dict = {}
    clash: list = []

    def read(loc, addr, context=None):
        chip, _ = loc
        me = threading.get_ident()
        if owner.setdefault(chip, me) != me:
            clash.append(loc)
        return DONE

    monkeypatch.setattr(probe, "read_word_from_device", read)
    chips = [_Cores(i, [(i, c) for c in range(20)]) for i in range(8)]
    f = _fields(_sweep(chips, workers=4))
    assert (f["chips"], f["cores"], f["verdict"]) == ("8", "160", "ok")
    assert clash == [] and len(set(owner.values())) > 1, "chips spread over threads, a chip never shared by two"


def test_main_reads_with_the_workers_the_broker_names(monkeypatch, slept, capsys):
    monkeypatch.setenv("TTDEV_CORE_STATE_CHECK", "1")
    monkeypatch.setenv("TTDEV_CORE_STATE_WORKERS", "3")
    seen = {}
    real = probe.core_state_sweep
    monkeypatch.setattr(probe, "core_state_sweep", lambda *a, **k: seen.update(k) or real(*a, **k))
    _main(monkeypatch, {"a": DONE})
    assert seen["workers"] == 3


def test_every_chip_skipped_reads_nothing(monkeypatch, slept):
    seen = _words(monkeypatch, {"a": DONE})
    assert _fields(_sweep([_Cores(0, ["a"])], skip={0}))["verdict"] == "error", "unread is not unknown"
    assert seen["reads"] == 0


def test_no_blackhole_core_to_read_gives_no_verdict(monkeypatch, slept):
    _words(monkeypatch, {"a": DONE})
    assert _fields(_sweep([_Cores(0, ["a"], arch="wormhole")]))["verdict"] == "unknown"


_ETH = {probe.BLACKHOLE.port_status: 1, probe.BLACKHOLE.rx_link_up: 0x1, probe.BLACKHOLE.heartbeat: lambda n: 100 + n}


def _main(monkeypatch, per_core_go, devices_cores=("a",)):
    """probe.main() on one chip with one up eth core and the given Tensix cores."""

    dev = _Cores(0, list(devices_cores))
    dev.active_eth_block_locations = [LOC]
    monkeypatch.setattr(probe, "init_ttexalens", lambda *_a, **_k: FakeContext([dev]))
    n = {"i": 0}

    def read(loc, addr, context=None):
        n["i"] += 1
        if addr == probe.GO_MSG_ADDR_BLACKHOLE:
            return per_core_go[loc]
        v = _ETH[addr]
        return v(n["i"]) if callable(v) else v

    monkeypatch.setattr(probe, "read_word_from_device", read)
    _fast_window(monkeypatch)
    return probe.main()


def test_the_core_pass_is_off_unless_asked(monkeypatch, slept, capsys):
    monkeypatch.delenv("TTDEV_CORE_STATE_CHECK", raising=False)
    assert _main(monkeypatch, {"a": GO}) == probe.EXIT_OK
    assert "core_state" not in capsys.readouterr().out


def test_a_hit_prints_its_line_and_leaves_the_eth_exit_code_alone(monkeypatch, slept, capsys):
    monkeypatch.setenv("TTDEV_CORE_STATE_CHECK", "1")
    assert _main(monkeypatch, {"a": GO}) == probe.EXIT_OK, "a hit is not an eth fault"
    out = capsys.readouterr().out
    assert eth.parse_core_state(out) is not None and eth.parse_core_state(out)["state"] == "hit"
    assert out.splitlines()[-1] == "all 1 active-eth core heartbeat(s) advancing", "the eth verdict stays last"


def test_a_core_pass_with_no_time_left_in_the_probes_bound_is_an_error(monkeypatch, slept, capsys):
    monkeypatch.setenv("TTDEV_CORE_STATE_CHECK", "1")
    monkeypatch.setenv("TTDEV_CORE_STATE_BUDGET_SEC", "1.5")
    assert _main(monkeypatch, {"a": GO}) == probe.EXIT_OK
    assert eth.parse_core_state(capsys.readouterr().out)["state"] == "error", "1 s re-read wait + margin leave none"


def test_a_crashing_core_pass_is_an_error_and_keeps_the_eth_verdict(monkeypatch, slept, capsys):
    monkeypatch.setenv("TTDEV_CORE_STATE_CHECK", "1")
    monkeypatch.setattr(probe, "core_state_sweep", lambda *a, **k: 1 / 0)
    assert _main(monkeypatch, {"a": GO}) == probe.EXIT_OK
    assert eth.parse_core_state(capsys.readouterr().out)["state"] == "error"


def test_main_never_reads_the_cores_of_a_chip_whose_eth_reads_came_back_off_bus(monkeypatch, slept, capsys):
    monkeypatch.setenv("TTDEV_CORE_STATE_CHECK", "1")
    dev = _Cores(0, ["a", "b"])
    dev.active_eth_block_locations = [LOC]
    monkeypatch.setattr(probe, "init_ttexalens", lambda *_a, **_k: FakeContext([dev]))
    go_reads = []

    def read(loc, addr, context=None):
        if addr == probe.GO_MSG_ADDR_BLACKHOLE:
            go_reads.append(loc)
            return DONE
        return probe.OFF_BUS

    monkeypatch.setattr(probe, "read_word_from_device", read)
    _fast_window(monkeypatch)
    probe.main()
    assert go_reads == [], "a chip that left the bus is never read for its cores"
    assert eth.parse_core_state(capsys.readouterr().out)["state"] == "error"


# ---------------------------------------------------------------- the parser and the monitor


def test_the_parser_reads_the_line_and_none_for_no_line():
    line = "eth-links: measured=3 down=0 unreadable=0\ncore_state chips=32 cores=4480 not_done=2 ms=950 verdict=hit\n"
    assert eth.parse_core_state(line) == {"state": "hit", "chips": 32, "cores": 4480, "not_done": 2, "ms": 950}
    err = "core_state chips=1 cores=0 not_done=0 ms=4 verdict=error\n"
    assert eth.parse_core_state(err)["state"] == "error"
    assert eth.parse_core_state("eth-links: measured=3 down=0 unreadable=0\n") is None
    assert eth.parse_core_state("core_state chips=x") is None


@pytest.fixture
def core_read(mesh, monkeypatch):  # noqa: F811
    """The mesh whose eth read advances and reports ``st['core']`` (a state dict, or None) only on a read that asked."""
    mon = srv.health_monitor
    monkeypatch.setattr(mon, "last_core_state", None)  # restored after the test; the fake assigns it
    mesh["core"] = {"state": "hit", "chips": 32, "cores": 4480, "not_done": 3, "ms": 900}
    mesh["asked"] = []
    mesh["timeouts"] = []

    async def eth_read(timeout_sec=None, *, core_state=False):
        mesh["asked"].append(core_state)
        mesh["timeouts"].append(timeout_sec)
        mon.last_core_state = mesh["core"] if core_state else None
        mesh["eth_reads"] += 1
        return mesh["eth"]

    monkeypatch.setattr(mon, "verify_eth_heartbeat", eth_read)
    mesh["eth"] = ADVANCING
    return mesh


async def _gate():
    await srv._device_health_gate(None, phase="post-job", run_fabric=False)


@pytest.mark.asyncio
async def test_a_hit_is_recorded_with_no_verdict_and_the_pass_stays_healthy(core_read):
    state = await srv.health_monitor.update("post-job", expected=32, run_fabric=False, run_eth=True)
    obs = state.of("core_state")
    assert obs.verdict is Verdict.SKIPPED and obs.evidence["not_done"] == 3
    assert state.healthy, "the gate decides, not the probe"
    assert core_read["asked"] == [True]


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["idle", "pre-job", "startup"])
async def test_only_the_post_job_read_asks_for_the_core_pass(core_read, phase):
    state = await srv.health_monitor.update(phase, expected=32, run_fabric=False, run_eth=True)
    assert core_read["asked"] in ([False], []), "no core read outside the post-job gate"
    assert state.of("core_state") is None


@pytest.mark.asyncio
async def test_the_read_that_also_reads_the_cores_gets_the_longer_bound(core_read):
    await srv.health_monitor.update("post-job", expected=32, run_fabric=False, run_eth=True)
    await srv.health_monitor.update("idle", expected=32, run_fabric=False, run_eth=True)
    assert core_read["timeouts"] == [constants.ETH_POST_JOB_CORE_TIMEOUT_SEC, constants.ETH_POST_JOB_TIMEOUT_SEC]
    assert (
        constants.CORE_STATE_POST_JOB_TIMEOUT_SEC < constants.ETH_POST_JOB_CORE_TIMEOUT_SEC * 0.9 - 6.0 - 1.0 - 1.0
    ), "the measured 6 s attach, the eth sweep's own second, the re-read and the cap all fit inside the probe's bound"


@pytest.mark.asyncio
async def test_a_clean_core_pass_is_a_healthy_observation(core_read):
    core_read["core"] = {"state": "ok", "chips": 32, "cores": 4480, "not_done": 0, "ms": 120}
    state = await srv.health_monitor.update("post-job", expected=32, run_fabric=False, run_eth=True)
    assert state.of("core_state").verdict is Verdict.HEALTHY


@pytest.fixture
def probe_env(monkeypatch):
    """The env the built-in reader is spawned with, per read; the reader itself answers one clean line."""
    seen = []

    async def check(argv, env, **_kw):
        seen.append(dict(env))
        return 0, "core_state chips=1 cores=1 not_done=0 ms=1 verdict=ok\nall 1 active-eth core heartbeat(s) advancing"

    mon = srv.health_monitor
    monkeypatch.setattr(mon, "last_core_state", None)  # the real read assigns it: restored after the test
    monkeypatch.setattr(mon, "_eth_heartbeat_cmd", lambda: "")
    monkeypatch.setattr(monitor_mod.chip_state, "unreadable_lost", lambda: [])
    monkeypatch.setattr(monitor_mod.eth, "build", lambda: (["probe"], {"BASE": "1"}))
    monkeypatch.setattr(monitor_mod.eth, "check", check)
    return mon, seen


@pytest.mark.asyncio
async def test_the_asked_read_hands_the_built_in_probe_its_switch_and_deadline(probe_env, monkeypatch):
    mon, seen = probe_env
    await mon.verify_eth_heartbeat(timeout_sec=10.0, core_state=True)
    assert seen[0]["TTDEV_CORE_STATE_CHECK"] == "1"
    assert float(seen[0]["TTDEV_CORE_STATE_DEADLINE_SEC"]) == constants.CORE_STATE_POST_JOB_TIMEOUT_SEC
    assert 0 < float(seen[0]["TTDEV_CORE_STATE_BUDGET_SEC"]) <= 10.0, "the probe's own bound, under the caller's"
    assert int(seen[0]["TTDEV_CORE_STATE_WORKERS"]) == constants.CORE_STATE_WORKERS
    assert mon.last_core_state["state"] == "ok"


@pytest.mark.asyncio
@pytest.mark.parametrize("rc,text", [(77, "eth-heartbeat-probe: crashed, cannot check: boom"), (None, "")])
async def test_a_probe_that_printed_no_core_line_is_an_error(probe_env, monkeypatch, rc, text):
    mon, _seen = probe_env

    async def check(argv, env, **_kw):
        return rc, text

    monkeypatch.setattr(monitor_mod.eth, "check", check)
    await mon.verify_eth_heartbeat(timeout_sec=10.0, core_state=True)
    assert mon.last_core_state["state"] == "error"


@pytest.mark.asyncio
async def test_an_unasked_read_sets_no_switch_and_keeps_no_core_line(probe_env, monkeypatch):
    mon, seen = probe_env
    monkeypatch.setattr(mon, "last_core_state", {"state": "hit"})
    await mon.verify_eth_heartbeat(timeout_sec=10.0)
    assert "TTDEV_CORE_STATE_CHECK" not in seen[0]
    assert mon.last_core_state is None, "a stale line never carries into the next read"


@pytest.mark.asyncio
async def test_an_operators_own_reader_is_never_asked_for_the_core_pass(probe_env, monkeypatch):
    mon, seen = probe_env
    monkeypatch.setattr(mon, "_eth_heartbeat_cmd", lambda: "my-reader")
    await mon.verify_eth_heartbeat(timeout_sec=10.0, core_state=True)
    assert "TTDEV_CORE_STATE_CHECK" not in seen[0]
    assert mon.last_core_state is None


def test_the_core_state_probe_has_a_metric_name():
    assert "core_state" in monitor_mod.metrics.PROBES


# ---------------------------------------------------------------- the gate


@pytest.mark.asyncio
async def test_a_core_the_job_left_running_resets_once_then_the_full_check_releases(core_read):
    await _gate()
    assert core_read["resets"] == [["tt-smi", "-glx_reset"]], "the existing present-mesh reset, once"
    assert core_read["fabric"] == [1], "no fabric pass before the reset; the one full check ran after it"
    assert core_read["events"].count("kill_mesh_reset") == 1
    assert srv.fsm.state is ServerState.HEALTHY, "the full check after the reset released it"
    assert srv._dispatch_reset_spent is True
    assert "core-state: 3 of 4480 Tensix core(s) still not done" in core_read["log"].text()
    assert core_read["asked"][0] is True and not any(core_read["asked"][1:]), "the post-reset check reads no cores"


@pytest.mark.asyncio
async def test_a_hit_names_its_cause_in_the_journal(core_read, monkeypatch):
    rows = []
    from tests.conftest import patch_health_event

    patch_health_event(monkeypatch, lambda name, *a, **k: rows.append((name, k)))
    await _gate()
    (row,) = [k for n, k in rows if n == "kill_mesh_reset"]
    assert row["cause"] == "core_state"


@pytest.mark.asyncio
async def test_a_failed_check_after_the_core_reset_never_releases(core_read):
    core_read["reset_heals"] = False
    await _gate()
    assert core_read["resets"][0] == ["tt-smi", "-glx_reset"]
    assert core_read["fabric"] and min(core_read["fabric"]) >= 1, "no fabric pass ran before the reset"
    assert srv.fsm.state is ServerState.RECOVERING
    assert srv._device_unavailable_for_tenant()


@pytest.mark.asyncio
async def test_an_error_is_paid_like_a_hit_never_released_as_it_stands(core_read):
    core_read["core"] = {"state": "error", "chips": 32, "cores": 4000, "not_done": 0, "ms": 4100}
    await _gate()
    assert core_read["resets"] == [["tt-smi", "-glx_reset"]]
    assert core_read["events"].count("kill_mesh_reset") == 1
    assert "could not all be read" in core_read["log"].text()


@pytest.mark.asyncio
async def test_an_error_with_the_reset_unavailable_is_not_healthy(core_read, monkeypatch):
    monkeypatch.setattr(srv, "_dispatch_reset_spent", True)
    core_read["core"] = {"state": "error", "chips": 32, "cores": 0, "not_done": 0, "ms": 9}
    core_read["reset_heals"] = False
    await _gate()
    assert "core_state_unhealthy" in core_read["events"]
    assert srv.fsm.state is not ServerState.HEALTHY


@pytest.mark.asyncio
async def test_a_bare_hit_skips_the_pre_reset_pass_only_when_the_reset_guards_hold(core_read):
    """The monitor is told whether the gate's reset guards hold; without them a bare hit keeps the pass it would
    otherwise skip."""
    mon = srv.health_monitor
    core_read["eth"] = (None, "eth-heartbeat reader gave no verdict")
    bare = await mon.update("post-job", expected=32, run_fabric=False, run_eth=True)
    assert bare.of("core_state") is not None and bare.of("fabric") is not None
    guarded = await mon.update("post-job", expected=32, run_fabric=False, run_eth=True, core_reset_ok=True)
    assert guarded.of("core_state") is not None and guarded.of("fabric") is None


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["ok", "unknown"])
async def test_no_hit_runs_no_reset_and_releases(core_read, state):
    core_read["core"] = {"state": state, "chips": 32, "cores": 4480, "not_done": 0, "ms": 120}
    await _gate()
    assert core_read["resets"] == [] and core_read["fabric"] == []
    assert srv.fsm.state is ServerState.HEALTHY
    assert "kill_mesh_reset" not in core_read["events"]


@pytest.mark.asyncio
async def test_a_hit_with_the_reset_unavailable_is_not_healthy_and_not_released_unchecked(core_read, monkeypatch):
    """With the reset latch already spent the gate has no present-mesh reset to give: the device is not healthy and
    the failed-check ladder decides; nothing releases it on the hit's own pass."""
    monkeypatch.setattr(srv, "_dispatch_reset_spent", True)
    core_read["reset_heals"] = False
    await _gate()
    assert "core_state_unhealthy" in core_read["events"]
    assert "kill_mesh_reset" not in core_read["events"]
    assert srv.fsm.state is not ServerState.HEALTHY
