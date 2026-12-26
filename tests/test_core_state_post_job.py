# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Spec 03 I123: a Tensix core a job left running owes the post-job reset.

The probe's core pass reads every core's run signal in the eth-heartbeat attach and prints one line; the monitor
records a hit, or an error (cores it could not read), as no verdict; the gate pays either with the existing
present-mesh reset, and only the full check with fabric after it releases the device. The real probe pass and the real
gate run here; only the device reads are scripted. The address a core is read at follows the finished job's tt-metal
layout class (``ring``, ``flat144``, ``flat112``), so every class is read here at its own address.
"""

import asyncio
import json
import os
from pathlib import Path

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


def _block(layout, v):
    """The words one core's go_msg read returns: ``v`` is the live word (the one a flat layout has, slot 0 of a ring);
    every other slot of a ring holds DONE."""
    return [v] + [DONE] * (probe.CORE_STATE_LAYOUTS[layout][1] - 1)


def _words(monkeypatch, per_core, layout="flat112"):
    """read_words_from_device for the layout's go_msg address: ``per_core[loc]`` is a word, or a list read one per call
    (the last one repeats), or an exception to raise. ``seen["reads"]`` counts reads, ``seen["spans"]`` their
    ``(address, word count)``, ``seen["safe"]`` their ``(core, safe_mode)``."""
    seen = {"reads": 0, "spans": [], "safe": []}

    def read(loc, addr, word_count=1, context=None, safe_mode=None):
        assert (addr, word_count) == probe.CORE_STATE_LAYOUTS[layout], "the go_msg block of the class, read only"
        seen["reads"] += 1
        seen["spans"].append((addr, word_count))
        seen["safe"].append((loc, safe_mode))
        v = per_core[loc]
        if isinstance(v, list):
            v = v.pop(0) if len(v) > 1 else v[0]
        if isinstance(v, Exception):
            raise v
        return _block(layout, v)

    monkeypatch.setattr(probe, "read_words_from_device", read)
    return seen


@pytest.fixture
def slept(monkeypatch):
    calls = []
    monkeypatch.setattr(probe.time, "sleep", calls.append)
    return calls


def _sweep(devices, deadline=4.0, skip=frozenset(), workers=1, layout="flat112"):
    return probe.core_state_sweep(devices, CTX, deadline, skip=skip, workers=workers, layout=layout)


def _fields(line):
    head, *rest = line.split()
    assert head == "core_state"
    return dict(kv.split("=", 1) for kv in rest)


def test_every_core_done_is_ok_with_no_second_read(monkeypatch, slept):
    seen = _words(monkeypatch, {"a": DONE, "b": DONE, "c": DONE})
    f = _fields(_sweep([_Cores(0, ["a", "b"]), _Cores(1, ["c"])]))
    assert (f["chips"], f["cores"], f["not_done"], f["verdict"]) == ("2", "3", "0", "ok")
    assert slept == [] and seen["reads"] == 3, "a clean first read costs no wait and no second read"


def test_only_each_chips_first_core_read_is_address_checked(monkeypatch, slept):
    """ttexalens builds a core's memory map to check a read's address, 12 s of host time for a galaxy. The go_msg words
    sit in L1, mapped the same on every Tensix core: the first core of each chip is checked, the rest read the same
    address unchecked, the recheck too."""
    seen = _words(monkeypatch, {"a": DONE, "b": [GO, DONE], "c": DONE, "d": DONE})
    f = _fields(_sweep([_Cores(0, ["a", "b"]), _Cores(1, ["c", "d"])]))
    assert (f["cores"], f["verdict"]) == ("4", "ok")
    assert seen["safe"] == [("a", None), ("b", False), ("c", None), ("d", False), ("b", False)]
    assert set(seen["spans"]) == {probe.CORE_STATE_LAYOUTS["flat112"]}, "the same read, checked or not"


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

    together = threading.Barrier(4)

    def read(loc, addr, word_count=1, context=None, safe_mode=None):
        chip, core = loc
        if chip < 4 and core == 0:
            together.wait(timeout=10)  # the first four chips are in flight at once
        me = threading.get_ident()
        if owner.setdefault(chip, me) != me:
            clash.append(loc)
        return [DONE] * word_count

    monkeypatch.setattr(probe, "read_words_from_device", read)
    chips = [_Cores(i, [(i, c) for c in range(20)]) for i in range(8)]
    f = _fields(_sweep(chips, workers=4))
    assert (f["chips"], f["cores"], f["verdict"]) == ("8", "160", "ok")
    assert clash == [] and len(set(owner.values())) > 1, "chips spread over threads, a chip never shared by two"


def test_main_reads_with_the_workers_the_broker_names(monkeypatch, slept, capsys):
    monkeypatch.setenv("TTDEV_CORE_STATE_CHECK", "1")
    monkeypatch.setenv("TTDEV_CORE_STATE_WORKERS", "3")
    monkeypatch.setenv("TTDEV_CORE_STATE_LAYOUT", "flat112")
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


def _main(monkeypatch, per_core_go, devices_cores=("a",), layout="flat112"):
    """probe.main() on one chip with one up eth core and the given Tensix cores, whose job's layout is ``layout``."""
    if layout is None:
        monkeypatch.delenv("TTDEV_CORE_STATE_LAYOUT", raising=False)
    else:
        monkeypatch.setenv("TTDEV_CORE_STATE_LAYOUT", layout)

    dev = _Cores(0, list(devices_cores))
    dev.active_eth_block_locations = [LOC]
    monkeypatch.setattr(probe, "init_ttexalens", lambda *_a, **_k: FakeContext([dev]))
    n = {"i": 0}

    def read(loc, addr, context=None):
        n["i"] += 1
        v = _ETH[addr]
        return v(n["i"]) if callable(v) else v

    def read_go(loc, addr, word_count=1, context=None, safe_mode=None):
        assert layout in probe.CORE_STATE_LAYOUTS, "an unknown layout reads no core"
        assert (addr, word_count) == probe.CORE_STATE_LAYOUTS[layout]
        return _block(layout, per_core_go[loc])

    monkeypatch.setattr(probe, "read_word_from_device", read)
    monkeypatch.setattr(probe, "read_words_from_device", read_go)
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
    monkeypatch.setenv("TTDEV_CORE_STATE_LAYOUT", "ring")
    dev = _Cores(0, ["a", "b"])
    dev.active_eth_block_locations = [LOC]
    monkeypatch.setattr(probe, "init_ttexalens", lambda *_a, **_k: FakeContext([dev]))
    go_reads = []

    def read(loc, addr, context=None):
        return probe.OFF_BUS

    def read_go(loc, addr, word_count=1, context=None, safe_mode=None):
        go_reads.append(loc)
        return [DONE] * word_count

    monkeypatch.setattr(probe, "read_word_from_device", read)
    monkeypatch.setattr(probe, "read_words_from_device", read_go)
    _fast_window(monkeypatch)
    probe.main()
    assert go_reads == [], "a chip that left the bus is never read for its cores"
    assert eth.parse_core_state(capsys.readouterr().out)["state"] == "error"


# ---------------------------------------------------------------- the layout classes


@pytest.mark.parametrize(
    "layout,addr,words",
    [("ring", 1264, 72), ("flat144", 1264, 1), ("flat112", 1008, 1)],
)
def test_every_class_is_read_at_its_own_address_with_one_read_per_core(monkeypatch, slept, layout, addr, words):
    """MEM_MAILBOX_BASE 96 plus the go_messages offset of the class: +1168 (ring, flat 144-byte) or +912 (flat
    112-byte); a ring is read as one 72-word block (9 rows of 8 slots), a flat layout as its one word."""
    seen = _words(monkeypatch, {"a": DONE, "b": DONE}, layout)
    f = _fields(_sweep([_Cores(0, ["a", "b"])], layout=layout))
    assert (f["cores"], f["verdict"]) == ("2", "ok")
    assert seen["spans"] == [(addr, words)] * 2, "one read per core, nothing else"


@pytest.mark.parametrize("layout", ["ring", "flat144", "flat112"])
def test_a_core_not_done_is_a_hit_in_every_class_with_two_reads_only(monkeypatch, slept, layout):
    seen = _words(monkeypatch, {"a": GO, "b": DONE}, layout)
    f = _fields(_sweep([_Cores(0, ["a", "b"])], layout=layout))
    assert (f["not_done"], f["verdict"]) == ("1", "hit")
    assert seen["reads"] == 3, "a and b once, then the suspect a once more: at most two reads of any core"


def _ring(live=None, **slots):
    """The 72 words of a ring: every slot DONE, with the live signal in row ``live[0]`` slot ``live[1]``, and
    ``slots`` (``r<row>s<slot>``) as words that are DONE in their signal byte but carry other bytes."""
    block = [DONE] * probe.RING_SLOTS
    for name, word in slots.items():
        row, slot = name[1:].split("s")
        block[int(row) * 8 + int(slot)] = word
    if live is not None:
        block[live[0] * 8 + live[1]] = GO
    return block


@pytest.mark.parametrize("live", [(0, 0), (0, 7), (4, 3), (8, 7)], ids=["first", "row0-last", "middle", "last"])
def test_the_live_slot_of_a_ring_is_seen_wherever_the_firmware_put_it(monkeypatch, slept, live):
    """The live word is go_messages[go_message_index].slot[launch_msg_rd_ptr % 8] (firmware_common.h:230-232): the
    block read needs neither pointer, so it sees the live signal in any row and slot."""
    monkeypatch.setattr(probe, "read_words_from_device", lambda loc, addr, word_count=1, context=None, **_: _ring(live))
    assert _fields(_sweep([_Cores(0, ["a"])], layout="ring"))["verdict"] == "hit"


def test_the_unused_slots_of_a_ring_never_false_hit(monkeypatch, slept):
    """Slots the firmware never made live hold RUN_MSG_DONE with whatever dispatch offset or master x/y sits in the
    low bytes; only byte 3 of a word is a signal."""
    block = _ring(r0s0=0x00FFFFFF, r3s5=0x0001_0203, r8s7=0x00_7F_7F_7F)
    seen = {"reads": 0}

    def read(loc, addr, word_count=1, context=None, safe_mode=None):
        seen["reads"] += 1
        return block

    monkeypatch.setattr(probe, "read_words_from_device", read)
    f = _fields(_sweep([_Cores(0, ["a", "b"])], layout="ring"))
    assert (f["not_done"], f["verdict"]) == ("0", "ok")
    assert seen["reads"] == 2 and slept == [], "no suspect, so no second read and no wait"


def test_a_ring_whose_live_slot_is_done_on_the_second_read_is_not_a_hit(monkeypatch, slept):
    blocks = [_ring((2, 1)), _ring()]
    monkeypatch.setattr(probe, "read_words_from_device", lambda *a, **k: blocks.pop(0))
    assert _fields(_sweep([_Cores(0, ["a"])], layout="ring"))["verdict"] == "ok"
    assert slept == [1.0]


@pytest.mark.parametrize("bad", ["short", "offbus", "error"])
def test_a_ring_block_that_is_short_off_bus_or_fails_is_an_error_never_ok(monkeypatch, slept, bad):
    def read(loc, addr, word_count=1, context=None, safe_mode=None):
        if bad == "error":
            raise OSError("gone")
        return [DONE] * 71 if bad == "short" else [DONE] * 71 + [probe.OFF_BUS]

    monkeypatch.setattr(probe, "read_words_from_device", read)
    assert _fields(_sweep([_Cores(0, ["a"])], layout="ring"))["verdict"] == "error"


@pytest.mark.parametrize("layout", [None, "", "ring2", "RING"])
def test_an_unknown_layout_reads_no_core_and_is_unknown(monkeypatch, slept, capsys, layout):
    seen = _words(monkeypatch, {"a": GO})
    f = _fields(_sweep([_Cores(0, ["a"]), _Cores(1, ["a"])], layout=layout))
    assert (f["chips"], f["cores"], f["not_done"], f["verdict"]) == ("2", "0", "0", "unknown")
    assert seen["reads"] == 0 and slept == []
    assert "no core was read" in capsys.readouterr().out


@pytest.mark.parametrize("env", [None, ""], ids=["unset", "empty"])
def test_main_with_no_layout_from_the_broker_reads_no_core(monkeypatch, slept, capsys, env):
    monkeypatch.setenv("TTDEV_CORE_STATE_CHECK", "1")
    assert _main(monkeypatch, {"a": GO}, layout=env) == probe.EXIT_OK
    assert eth.parse_core_state(capsys.readouterr().out)["state"] == "unknown"


@pytest.mark.parametrize("layout", ["ring", "flat144", "flat112"])
def test_main_reads_the_class_the_broker_names(monkeypatch, slept, capsys, layout):
    monkeypatch.setenv("TTDEV_CORE_STATE_CHECK", "1")
    assert _main(monkeypatch, {"a": GO}, layout=layout) == probe.EXIT_OK
    assert eth.parse_core_state(capsys.readouterr().out)["state"] == "hit"


# ---------------------------------------------------------------- the broker's classification of a job's tt-metal tree

_HEADERS = {
    "ring": "constexpr uint32_t GO_RING_DEPTH = 8;\nstruct go_ring_t { go_msg_t slot[GO_RING_DEPTH]; };\n"
    "struct mailboxes_t { go_ring_t go_messages[9]; uint32_t go_message_index; };\n",
    "flat144": "struct launch_msg_t { uint32_t cross_node_dfb_offset; };\nstruct mailboxes_t { go_msg_t go_messages[1]; };\n",
    "flat112": "struct launch_msg_t { uint32_t kernel_config_base; };\nstruct mailboxes_t { go_msg_t go_messages[1]; };\n",
}


def _tree(tmp_path, text):
    inc = tmp_path / "tt_metal" / "hw" / "inc" / "hostdev"
    inc.mkdir(parents=True)
    (inc / "dev_msgs.h").write_text(text)
    return tmp_path


@pytest.mark.parametrize("layout", ["ring", "flat144", "flat112"])
def test_the_broker_classifies_a_tt_metal_tree_by_its_dev_msgs_header(tmp_path, layout):
    assert eth.classify_core_state_layout(_tree(tmp_path, _HEADERS[layout])) == layout
    assert eth.classify_core_state_layout(str(tmp_path)) == layout, "a string path as an env value is"


@pytest.mark.parametrize(
    "text", ["", "struct mailboxes_t { int x; };\n", "go_messages only\n", "go_msg_t only\n"], ids=str
)
def test_a_header_with_no_go_messages_is_unclassified(tmp_path, text):
    assert eth.classify_core_state_layout(_tree(tmp_path, text)) is None


def test_a_header_that_is_a_named_pipe_is_unclassified_and_never_blocks(tmp_path):
    inc = tmp_path / "tt_metal" / "hw" / "inc" / "hostdev"
    inc.mkdir(parents=True)
    os.mkfifo(inc / "dev_msgs.h")
    assert eth.classify_core_state_layout(tmp_path) is None


@pytest.mark.parametrize("target", ["regular", "fifo"])
def test_a_header_that_is_a_symlink_is_unclassified_and_its_target_never_opened(tmp_path, monkeypatch, target):
    inc = tmp_path / "tree" / "tt_metal" / "hw" / "inc" / "hostdev"
    inc.mkdir(parents=True)
    elsewhere = tmp_path / "elsewhere"
    if target == "regular":
        elsewhere.write_text(_HEADERS["ring"])
    else:
        os.mkfifo(elsewhere)
    (inc / "dev_msgs.h").symlink_to(elsewhere)
    opened = []
    real_open = os.open

    def spy(path, flags, *a):
        fd = real_open(path, flags, *a)
        opened.append(path)
        return fd

    monkeypatch.setattr(eth.os, "open", spy)
    assert eth.classify_core_state_layout(tmp_path / "tree") is None
    assert opened == [], "a symlinked header is refused at the open, so root never opens what it points to"


@pytest.mark.asyncio
async def test_a_direct_job_falls_back_to_the_brokers_tt_metal_home_and_a_scoped_one_does_not(tmp_path, monkeypatch):
    monkeypatch.setenv("TT_METAL_HOME", str(_tree(tmp_path, _HEADERS["flat144"])))
    monkeypatch.delenv("TTDEV_GUEST_IDLE_CMD", raising=False)
    job = srv.Job(id="j", owner="u", workspace="/tmp", command="x", queued_at="t", timeout_sec=10)
    monkeypatch.setattr(srv, "privsep_prefix_for", lambda uid: None)
    assert (await srv._core_state_job(job)).layout == "flat144"
    monkeypatch.setattr(srv, "privsep_prefix_for", lambda uid: ["sudo"])
    assert (await srv._core_state_job(job)).layout is None


@pytest.mark.asyncio
async def test_the_tree_the_jobs_processes_ran_from_comes_before_the_one_its_environment_names(tmp_path, monkeypatch):
    monkeypatch.setattr(srv, "privsep_prefix_for", lambda uid: ["sudo"])
    job = srv.Job(id="j", owner="u", workspace="/tmp", command="x", queued_at="t", timeout_sec=10)
    job.env_vars = {"TT_METAL_HOME": str(tmp_path / "gone")}
    monkeypatch.setitem(srv._job_ran_layout, "j", "ring")
    assert (await srv._core_state_job(job)).layout == "ring"
    assert "j" not in srv._job_ran_layout
    monkeypatch.setitem(srv._job_ran_layout, "j", None)
    core_job = await srv._core_state_job(job)
    assert core_job.layout is None and "missing" in core_job.layout_why, "not seen: the environment's tree, as before"
    job.env_vars = {"TT_METAL_HOME": str(_tree(tmp_path, _HEADERS["flat112"]))}
    assert (await srv._core_state_job(job)).layout == "flat112"


def test_no_tree_or_no_header_is_unclassified(tmp_path):
    assert eth.classify_core_state_layout(None) is None
    assert eth.classify_core_state_layout("") is None
    assert eth.classify_core_state_layout(tmp_path) is None, "a tree with no dev_msgs.h"
    assert eth.classify_core_state_layout(tmp_path / "nowhere") is None


@pytest.mark.parametrize(
    "state,layout,guest,owes",
    [
        ("hit", "ring", False, True),
        ("error", None, False, True),
        ("ok", "ring", True, False),
        ("unknown", None, True, True),
        ("unknown", None, False, False),
        ("unknown", "ring", True, False),
        ("unknown", "ring", False, False),
    ],
)
def test_only_a_hit_an_error_or_an_unclassified_guest_job_owes_the_reset(state, layout, guest, owes):
    job = eth.CoreStateJob(layout=layout, guest=guest)
    assert eth.core_owes_reset({"state": state}, job) is owes
    assert eth.core_owes_reset({"state": state}, None) is (state in ("hit", "error"))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "idle_cmd,yield_at_once,guest", [("/x/idle", True, True), ("", True, False), ("/x", False, False)]
)
async def test_the_runner_hands_the_gate_the_jobs_layout_and_guest_flag(
    tmp_path, monkeypatch, idle_cmd, yield_at_once, guest
):
    monkeypatch.setenv("TTDEV_GUEST_IDLE_CMD", idle_cmd)
    job = srv.Job(
        id="j", owner="u", workspace="/tmp", command="x", queued_at="t", timeout_sec=10, yield_at_once=yield_at_once
    )
    job.env_vars = {"TT_METAL_HOME": str(_tree(tmp_path, _HEADERS["ring"]))}
    assert await srv._core_state_job(job) == eth.CoreStateJob(layout="ring", guest=guest)
    job.env_vars = {}
    assert await srv._core_state_job(job) == eth.CoreStateJob(layout=None, guest=guest)


# ---------------------------------------------------------------- admission of a guest job at submit


async def _submit(monkeypatch, tmp_path, env_vars, *, yield_at_once=True, scoped=False, broker_home=None):
    """Submit one job over the socket path with ``env_vars`` as its resolved environment; the runner is stubbed out, so
    nothing runs and the reply is the submit's own."""
    from tt_device_mcp.socket_transport import current_peer_uid, current_via_mcp

    srv.device_op_lock = None
    monkeypatch.setattr(srv, "job_log_dir", tmp_path)
    monkeypatch.setattr(srv, "get_activation_script", lambda *a, **k: ("", dict(env_vars)))
    monkeypatch.setattr(srv, "privsep_prefix_for", lambda uid: ["sudo"] if scoped else None)
    monkeypatch.setattr(srv, "job_runner_task", None)
    monkeypatch.setattr(srv, "job_runner", lambda: asyncio.Event().wait())
    monkeypatch.delenv("TT_METAL_HOME", raising=False)
    if broker_home is not None:
        monkeypatch.setenv("TT_METAL_HOME", str(broker_home))
    mcp = srv.create_mcp_server()
    tok, mtok = current_peer_uid.set(os.geteuid()), current_via_mcp.set(False)
    try:
        res = await mcp.call_tool(
            "tt_device_job_run_bg",
            {"params": {"workspace": str(tmp_path), "command": "true", "yield_at_once": yield_at_once}},
        )
    finally:
        current_peer_uid.reset(tok)
        current_via_mcp.reset(mtok)
    return json.loads(res.content[0].text)


@pytest.mark.asyncio
@pytest.mark.parametrize("scoped", [False, True], ids=["direct", "scoped"])
async def test_a_guest_job_with_no_readable_tree_is_refused_at_submit_with_one_line(
    monkeypatch, tmp_path, clear_job_state, scoped
):
    """Spec 03 I123: the refusal names TT_METAL_HOME, comes before the job exists, and leaves no log."""
    monkeypatch.setenv("TTDEV_GUEST_IDLE_CMD", "/x/idle")
    reply = await _submit(monkeypatch, tmp_path, {}, scoped=scoped)
    assert reply == {"error": srv.GUEST_LAYOUT_REFUSAL}
    assert "\n" not in srv.GUEST_LAYOUT_REFUSAL and "TT_METAL_HOME" in srv.GUEST_LAYOUT_REFUSAL
    assert "env_vars" in srv.GUEST_LAYOUT_REFUSAL
    assert srv.jobs == {} and srv.get_job_queue().empty()
    assert [p for p in tmp_path.iterdir() if p.is_file()] == [], "no log was created"


@pytest.mark.asyncio
async def test_a_guest_job_naming_a_tree_with_no_header_is_refused(monkeypatch, tmp_path, clear_job_state):
    monkeypatch.setenv("TTDEV_GUEST_IDLE_CMD", "/x/idle")
    reply = await _submit(monkeypatch, tmp_path, {"TT_METAL_HOME": str(tmp_path / "nowhere")})
    assert reply == {"error": srv.GUEST_LAYOUT_REFUSAL} and srv.jobs == {}


@pytest.mark.asyncio
async def test_a_scoped_guest_job_gets_no_fallback_to_the_brokers_tree(monkeypatch, tmp_path, clear_job_state):
    """The broker's own TT_METAL_HOME rescues a direct job, never a scoped one (it runs with only its env_vars)."""
    monkeypatch.setenv("TTDEV_GUEST_IDLE_CMD", "/x/idle")
    broker_tree = _tree(tmp_path / "broker", _HEADERS["ring"])
    reply = await _submit(monkeypatch, tmp_path, {}, scoped=True, broker_home=broker_tree)
    assert reply == {"error": srv.GUEST_LAYOUT_REFUSAL} and srv.jobs == {}
    reply = await _submit(monkeypatch, tmp_path, {}, scoped=False, broker_home=broker_tree)
    assert "error" not in reply and reply["job_id"] in srv.jobs


@pytest.mark.asyncio
@pytest.mark.parametrize("layout", sorted(_HEADERS))
async def test_a_guest_job_with_a_readable_tree_is_admitted(monkeypatch, tmp_path, clear_job_state, layout):
    monkeypatch.setenv("TTDEV_GUEST_IDLE_CMD", "/x/idle")
    tree = _tree(tmp_path / "tree", _HEADERS[layout])
    reply = await _submit(monkeypatch, tmp_path, {"TT_METAL_HOME": str(tree)})
    assert "error" not in reply and reply["job_id"] in srv.jobs
    assert srv.jobs[reply["job_id"]].yield_at_once is True


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "idle_cmd,yield_at_once",
    [("/x/idle", False), ("", True), (" ", True)],
    ids=["not-yielding", "no-idle-cmd", "blank"],
)
async def test_a_job_that_is_not_a_guest_is_admitted_with_no_tree(
    monkeypatch, tmp_path, clear_job_state, idle_cmd, yield_at_once
):
    monkeypatch.setenv("TTDEV_GUEST_IDLE_CMD", idle_cmd)
    reply = await _submit(monkeypatch, tmp_path, {}, yield_at_once=yield_at_once)
    assert "error" not in reply and reply["job_id"] in srv.jobs


@pytest.mark.asyncio
async def test_a_missing_tt_metal_home_is_a_warning_at_submit_not_a_refusal(monkeypatch, tmp_path, clear_job_state):
    gone = str(tmp_path / "gone")
    reply = await _submit(monkeypatch, tmp_path, {"TT_METAL_HOME": gone}, yield_at_once=False)
    assert reply["job_id"] in srv.jobs and gone in reply["warning"]
    assert f"WARNING: {reply['warning']}" in Path(reply["log_file"]).read_text()
    for env in ({}, {"TT_METAL_HOME": str(tmp_path)}):
        assert "warning" not in await _submit(monkeypatch, tmp_path, env, yield_at_once=False)


# ---------------------------------------------------------------- the parser and the monitor


def test_the_parser_reads_the_line_and_none_for_no_line():
    line = "eth-links: measured=3 down=0 unreadable=0\ncore_state chips=32 cores=4480 not_done=2 ms=950 verdict=hit\n"
    assert eth.parse_core_state(line) == {"state": "hit", "chips": 32, "cores": 4480, "not_done": 2, "ms": 950}
    err = "core_state chips=1 cores=0 not_done=0 ms=4 verdict=error\n"
    assert eth.parse_core_state(err)["state"] == "error"
    assert eth.parse_core_state("eth-links: measured=3 down=0 unreadable=0\n") is None
    assert eth.parse_core_state("core_state chips=x") is None


def _not_done_lines(n):
    return "".join(
        f"core-state-probe: dev{i}@0000:0{i}:00.0:(x=1,y=2) go_msg signal not done (0x80)\n" for i in range(n)
    )


def test_the_parser_keeps_the_not_done_core_lines_and_caps_them():
    head = "eth-links: measured=3 down=0 unreadable=0\n"
    tail = "core_state chips=32 cores=4480 not_done={n} ms=950 verdict=hit\n"
    few = eth.parse_core_state(head + _not_done_lines(2) + tail.format(n=2))
    assert few["not_done_cores"] == [
        "dev0@0000:00:00.0:(x=1,y=2) go_msg signal not done (0x80)",
        "dev1@0000:01:00.0:(x=1,y=2) go_msg signal not done (0x80)",
    ]
    assert (few["state"], few["not_done"]) == ("hit", 2)
    cap = eth.CORE_NOT_DONE_LINES_MAX
    assert cap == 64
    many = eth.parse_core_state(_not_done_lines(cap) + tail.format(n=cap))
    assert len(many["not_done_cores"]) == cap and "more" not in many["not_done_cores"][-1]
    over = eth.parse_core_state(_not_done_lines(cap + 36) + tail.format(n=cap + 36))
    assert len(over["not_done_cores"]) == cap + 1 and over["not_done_cores"][-1] == "+36 more"
    assert "not_done_cores" not in eth.parse_core_state(tail.format(n=0)), "no line, no key"


@pytest.fixture
def core_read(mesh, monkeypatch):  # noqa: F811
    """The mesh whose eth read advances and reports ``st['core']`` (a state dict, or None) only on a read that asked."""
    mon = srv.health_monitor
    monkeypatch.setattr(mon, "last_core_state", None)  # restored after the test; the fake assigns it
    mesh["core"] = {"state": "hit", "chips": 32, "cores": 4480, "not_done": 3, "ms": 900}
    mesh["asked"] = []
    mesh["jobs"] = []
    mesh["timeouts"] = []

    async def eth_read(timeout_sec=None, *, core_job=None):
        mesh["asked"].append(core_job is not None)
        mesh["jobs"].append(core_job)
        mesh["timeouts"].append(timeout_sec)
        mon.last_core_state = mesh["core"] if core_job is not None else None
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
async def test_a_hit_logs_each_core_under_its_verdict_and_keeps_it_in_the_evidence(core_read):
    text = _not_done_lines(70) + "core_state chips=32 cores=4480 not_done=70 ms=900 verdict=hit\nall 8 advancing"
    core_read["core"] = eth.parse_core_state(text)
    logged = []
    state = await srv.health_monitor.update("post-job", expected=32, run_fabric=False, run_eth=True, log=logged.append)
    obs = state.of("core_state")
    assert obs.verdict is Verdict.SKIPPED and obs.evidence["not_done"] == 70, "the verdict is what it was"
    verdict_at = next(i for i, m in enumerate(logged) if m.startswith("core-state: HIT"))
    cores = logged[verdict_at + 1 :]
    assert len(cores) == eth.CORE_NOT_DONE_LINES_MAX + 1 and cores[-1] == "core-state: +6 more"
    assert cores[0] == "core-state: dev0@0000:00:00.0:(x=1,y=2) go_msg signal not done (0x80)"
    assert (
        state.as_evidence()["core_state"]["not_done_cores"] == obs.evidence["not_done_cores"]
    ), "it reaches incident.json"


@pytest.mark.asyncio
async def test_the_asked_read_hands_the_built_in_probe_its_switch_and_deadline(probe_env, monkeypatch):
    mon, seen = probe_env
    await mon.verify_eth_heartbeat(timeout_sec=10.0, core_job=eth.CoreStateJob(layout="ring"))
    assert seen[0]["TTDEV_CORE_STATE_CHECK"] == "1"
    assert seen[0]["TTDEV_CORE_STATE_LAYOUT"] == "ring"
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
    await mon.verify_eth_heartbeat(timeout_sec=10.0, core_job=eth.CoreStateJob(layout="ring"))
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
    await mon.verify_eth_heartbeat(timeout_sec=10.0, core_job=eth.CoreStateJob(layout="ring"))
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
async def test_a_hit_with_its_core_lines_takes_the_same_reset_and_logs_them(core_read):
    core_read["core"] = {
        **core_read["core"],
        "not_done_cores": ["dev0@0000:00:00.0:(x=1,y=2) go_msg signal not done (0x80)"],
    }
    await _gate()
    assert core_read["resets"] == [["tt-smi", "-glx_reset"]], "the lines change no decision"
    assert core_read["fabric"] == [1] and srv.fsm.state is ServerState.HEALTHY
    assert "core-state: dev0@0000:00:00.0:(x=1,y=2) go_msg signal not done (0x80)" in core_read["log"].text()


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


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "job,resets",
    [(eth.CoreStateJob(guest=True), 1), (eth.CoreStateJob(), 0), (None, 0)],
    ids=["guest", "other-job", "no-job-given"],
)
async def test_an_unclassified_guest_job_takes_the_existing_reset_and_no_other_job_does(core_read, job, resets):
    """Spec 03 I123: a guest job on a serving box whose tt-metal layout is unknown cannot be proven clean, so it takes
    the post-job present-mesh reset; any other job with an unknown layout gets no core verdict and no reset."""
    core_read["core"] = {"state": "unknown", "chips": 32, "cores": 0, "not_done": 0, "ms": 3}
    kw = {} if job is None else {"core_job": job}
    await srv._device_health_gate(None, phase="post-job", run_fabric=False, **kw)
    assert len(core_read["resets"]) == resets
    assert core_read["events"].count("kill_mesh_reset") == resets
    assert core_read["fabric"] == ([1] if resets else []), "only the one full check after the reset ran the fabric pass"
    assert srv.fsm.state is ServerState.HEALTHY
    if resets:
        assert "layout is unknown" in core_read["log"].text()


@pytest.mark.asyncio
async def test_the_gate_hands_the_probe_the_jobs_layout(core_read):
    job = eth.CoreStateJob(layout="ring")
    core_read["core"] = {"state": "ok", "chips": 32, "cores": 4480, "not_done": 0, "ms": 120}
    await srv._device_health_gate(None, phase="post-job", run_fabric=False, core_job=job)
    assert core_read["jobs"][0] == job and core_read["resets"] == []


def test_an_unknown_layout_says_why(tmp_path):
    """The reason is log text only: the class is the same as before, and the reason never takes part in equality."""
    header = tmp_path / "tt_metal" / "hw" / "inc" / "hostdev" / "dev_msgs.h"
    assert eth.core_state_layout_and_why(None) == (None, "no TT_METAL_HOME")
    assert eth.core_state_layout_and_why(tmp_path) == (None, f"dev_msgs.h missing at {header}")
    _tree(tmp_path, "struct nothing_here {};\n")
    assert eth.core_state_layout_and_why(tmp_path) == (None, f"unknown layout version ({header} has no go_messages)")
    header.unlink()
    header.symlink_to(tmp_path / "elsewhere")
    layout, why = eth.core_state_layout_and_why(tmp_path)
    assert layout is None and why.startswith(f"dev_msgs.h refused at {header} (")
    assert eth.core_state_layout_and_why(_tree(tmp_path / "t", _HEADERS["ring"])) == ("ring", "")
    assert eth.CoreStateJob(layout_why="no TT_METAL_HOME") == eth.CoreStateJob()


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["unknown", "ok"])
async def test_an_unknown_core_read_logs_why_the_layout_was_not_known(core_read, state):
    core_read["core"] = {"state": state, "chips": 32, "cores": 4480 * (state == "ok"), "not_done": 0, "ms": 0}
    job = eth.CoreStateJob(layout_why="no TT_METAL_HOME")
    await srv._device_health_gate(None, phase="post-job", run_fabric=False, core_job=job)
    lines = [ln for ln in core_read["log"].text().splitlines() if "core-state: " + state.upper() in ln]
    assert len(lines) == 1
    assert lines[0].endswith(" ms) — no TT_METAL_HOME") is (state == "unknown")
    assert core_read["resets"] == [], "the reason decides nothing: an unknown read of a job that did not fail owes none"


def test_the_deadline_is_serial_safe_for_a_full_galaxy():
    """One reader, measured fastest, so the whole pass is the serial time: 12.4 s for 32 chips before the address check
    was cut to one core per chip, 1.0 s after. The deadline still holds the old time with a margin of half again, and
    the probe's bound holds the deadline after the attach, the eth sweep and the re-read."""
    assert constants.CORE_STATE_WORKERS == 1
    assert constants.CORE_STATE_POST_JOB_TIMEOUT_SEC >= 1.5 * 12.4
    assert constants.ETH_POST_JOB_CORE_TIMEOUT_SEC * 0.9 - 6.0 - 2.0 >= constants.CORE_STATE_POST_JOB_TIMEOUT_SEC


# ---------------------------------------------------------------- cores the broker's own fabric check left running

BDF_A, BDF_B = "0000:01:00.0", "0000:02:00.0"


def _hit_text(by_chip, total=None):
    total = sum(by_chip.values()) if total is None else total
    field = ",".join(f"{k}={n}" for k, n in by_chip.items())
    return f"core_state chips=32 cores=4480 not_done={total} ms=900 verdict=hit chips_not_done={field}\nall 8 advancing"


def test_the_probe_names_the_chips_that_hold_not_done_cores_on_its_line(monkeypatch, slept, capsys):
    monkeypatch.setenv("TTDEV_CORE_STATE_CHECK", "1")
    _main(monkeypatch, {"a": GO})
    out = capsys.readouterr().out
    assert eth.parse_core_state(out)["not_done_by_chip"] == {"dev0": 1}, "a chip with no PCI address keeps its id"


def test_the_parser_reads_the_per_chip_counts_only_when_they_add_up():
    core = eth.parse_core_state(_hit_text({BDF_A: 2, "dev4": 1}))
    assert core["not_done_by_chip"] == {BDF_A: 2, "dev4": 1} and core["not_done"] == 3
    for bad in (
        _hit_text({BDF_A: 2}, total=3),  # counts short of the total
        _hit_text({BDF_A: 4}, total=3),  # counts over it
        "core_state chips=1 cores=9 not_done=1 ms=9 verdict=hit chips_not_done=junk\n",
        "core_state chips=1 cores=9 not_done=2 ms=9 verdict=hit chips_not_done=a=1,a=1\n",
        "core_state chips=1 cores=9 not_done=1 ms=9 verdict=hit chips_not_done=a=-1\n",
    ):
        core = eth.parse_core_state(bad)
        assert core["state"] == "hit" and "not_done_by_chip" not in core, "a count that cannot be trusted is unused"
    old = "core_state chips=1 cores=9 not_done=1 ms=9 verdict=hit\n"
    assert "not_done_by_chip" not in eth.parse_core_state(old), "an older probe prints none"


def _hit(by_chip):
    return eth.parse_core_state(_hit_text(by_chip))


def test_a_hit_from_a_pass_that_could_not_read_every_core_says_so_and_is_never_excused_to_ok(monkeypatch, slept):
    _words(monkeypatch, {"a": OSError("gone"), "b": GO})
    line = _sweep([_Cores(0, ["a"]), _Cores(1, ["b"])])
    assert _fields(line)["verdict"] == "hit" and line.endswith(" incomplete=1")
    core = eth.parse_core_state(_hit_text({BDF_B: 3}).replace("\nall", " incomplete=1\nall", 1))
    assert core["incomplete"] is True and eth.parse_core_state(line)["incomplete"] is True
    # The not-done core sits on a chip the job never opened, but an unread core may sit on one it did.
    excused, n = eth.excuse_unopened_chips(core, eth.CoreStateJob(opened=frozenset({BDF_A})))
    assert n == 1 and excused["state"] == "error" and eth.core_owes_reset(excused, eth.CoreStateJob())
    whole = eth.parse_core_state(_hit_text({BDF_B: 3}))
    assert whole["incomplete"] is False


def test_cores_on_chips_the_job_did_not_open_are_excused_and_the_rest_still_count():
    job = eth.CoreStateJob(opened=frozenset({BDF_A}))
    core, excused = eth.excuse_unopened_chips(_hit({BDF_A: 2, BDF_B: 5}), job)
    assert excused == 1 and core["state"] == "hit" and core["not_done"] == 2, "the opened chip's cores count"
    assert eth.core_owes_reset(core, job)
    core, excused = eth.excuse_unopened_chips(_hit({BDF_B: 31}), job)
    assert excused == 1 and core["state"] == "ok" and core["not_done"] == 0
    assert not eth.core_owes_reset(core, job)


@pytest.mark.parametrize(
    "core, job",
    [
        (_hit({BDF_B: 31}), eth.CoreStateJob()),  # the job's chip set is unknown
        (_hit({BDF_B: 31}), None),
        (_hit({"dev4": 31}), eth.CoreStateJob(opened=frozenset({BDF_A}))),  # a chip with no address of its own
        (_hit({"02:00.0": 31}), eth.CoreStateJob(opened=frozenset({BDF_A}))),  # an address in another form
        (_hit({BDF_A: 31}), eth.CoreStateJob(opened=frozenset({BDF_A}))),  # the job opened it
        (eth.parse_core_state(_hit_text({BDF_B: 1}, total=2)), eth.CoreStateJob(opened=frozenset({BDF_A}))),
        ({"state": "error", "chips": 1, "cores": 0, "not_done": 0, "ms": 1}, eth.CoreStateJob(opened=frozenset())),
    ],
)
def test_a_count_the_broker_cannot_place_off_the_job_stays_counted_as_before(core, job):
    assert eth.excuse_unopened_chips(core, job) == (core, 0)


def _read(monkeypatch, probe_env, text, *, fabric, opened=frozenset({BDF_A})):
    """One post-job read of the real monitor whose probe prints ``text``, after a fabric pass or not."""
    mon, seen = probe_env

    async def check(argv, env, **_kw):
        return 0, text

    monkeypatch.setattr(monitor_mod.eth, "check", check)
    monkeypatch.setattr(mon, "_opened_since_fabric", None)
    if fabric:
        mon._note_fabric_ok()
    return mon.verify_eth_heartbeat(timeout_sec=10.0, core_job=eth.CoreStateJob(layout="ring", opened=opened))


@pytest.mark.asyncio
async def test_cores_the_fabric_check_left_on_chips_the_job_never_opened_are_not_a_hit(probe_env, monkeypatch):
    mon = probe_env[0]
    await _read(monkeypatch, probe_env, _hit_text({BDF_B: 31}), fabric=True)
    assert mon.last_core_state["state"] == "ok" and mon.last_core_state["excused_chips"] == 1
    assert mon._opened_since_fabric == set(), "still the fabric check's, so the next job is not blamed either"
    await _read(monkeypatch, probe_env, _hit_text({BDF_B: 31}), fabric=False)
    assert mon.last_core_state["state"] == "hit", "with no fabric check since the last clean read, as today"


@pytest.mark.asyncio
@pytest.mark.parametrize("job_a", [frozenset({BDF_A}), None], ids=["a-known-set", "a-set-not-known"])
async def test_a_chip_an_earlier_job_opened_since_the_fabric_check_is_not_excused_for_a_later_job(
    probe_env, monkeypatch, job_a
):
    """Job A opens chip Y and leaves cores running; its read is unknown and it is released. Job B opens only chip Z and
    reads a hit on Y: Y is counted, so the gate resets then runs the full check."""
    mon, _ = probe_env

    async def check(argv, env, **_kw):
        return 0, _hit_text({BDF_A: 7})

    monkeypatch.setattr(monitor_mod.eth, "check", check)
    mon._note_fabric_ok()
    mon.note_job_opened(job_a)
    mon.note_job_opened(frozenset({BDF_B}))
    await mon.verify_eth_heartbeat(
        timeout_sec=10.0, core_job=eth.CoreStateJob(layout="ring", opened=frozenset({BDF_B}))
    )
    assert mon.last_core_state["state"] == "hit" and mon.last_core_state["not_done"] == 7
    assert "excused_chips" not in mon.last_core_state
    assert eth.core_owes_reset(mon.last_core_state, eth.CoreStateJob(layout="ring"))


@pytest.mark.asyncio
async def test_cores_on_a_chip_the_job_opened_still_hit_after_a_fabric_check(probe_env, monkeypatch):
    mon = probe_env[0]
    await _read(monkeypatch, probe_env, _hit_text({BDF_A: 2, BDF_B: 31}), fabric=True)
    assert mon.last_core_state["state"] == "hit" and mon.last_core_state["not_done"] == 2
    await _read(monkeypatch, probe_env, _hit_text({BDF_B: 31}), fabric=True, opened=None)
    assert mon.last_core_state["state"] == "hit" and mon.last_core_state["not_done"] == 31, "no chip set, no excuse"


@pytest.mark.asyncio
async def test_a_clean_core_read_ends_the_fabric_checks_claim(probe_env, monkeypatch):
    mon = probe_env[0]
    clean = "core_state chips=32 cores=4480 not_done=0 ms=9 verdict=ok\nall 8 advancing"
    await _read(monkeypatch, probe_env, clean, fabric=True)
    assert mon.last_core_state["state"] == "ok" and mon._opened_since_fabric is None
    await _read(monkeypatch, probe_env, _hit_text({BDF_B: 3}), fabric=False)
    assert mon.last_core_state["state"] == "hit", "cores left since the clean read are not the fabric check's"


@pytest.mark.asyncio
async def test_the_gate_logs_one_info_line_with_the_chip_count_instead_of_a_hit(core_read):
    core_read["core"] = {
        **eth.parse_core_state(_hit_text({BDF_B: 31})),
        "state": "ok",
        "not_done": 0,
        "excused_chips": 1,
    }
    core_read["core"]["not_done_by_chip"] = {}
    await _gate()
    text = core_read["log"].text()
    assert "core-state: OK" in text and "core-state: HIT" not in text
    assert text.count("core-state: INFO — 1 chip(s) the job did not open") == 1
    assert core_read["resets"] == [], "nothing to pay for"
