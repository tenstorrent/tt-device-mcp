# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""The fabric validator's staggered BUSY step at device open (deploy/fabric-validator-open-stagger.patch,
spec 03 I121, spec 08 I30).

The pinned tt-metal source is not in the test environment, so the patch is checked against the pre-image
its own hunks require, with a real `git apply`, and its added code is compiled against small stubs of the
UMD types and run: the stubs record the order chips go BUSY in and the sleeps between them. Set
TTDEV_RAMP_PATCH_TT_METAL to a tt-metal checkout at the pinned SHA to also check it against that."""

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

_DEPLOY = Path(__file__).resolve().parent.parent / "deploy"
_PATCH = _DEPLOY / "fabric-validator-open-stagger.patch"
_FILE = "tt_metal/third_party/umd/device/cluster.cpp"
_GIT = shutil.which("git", path=os.defpath)
_CXX = shutil.which("g++", path=os.defpath) or shutil.which("clang++", path=os.defpath)
_NO_ENV = {"PATH": os.defpath}


def _hunks(text: str) -> list[list[str]]:
    hunks: list[list[str]] = []
    for line in text[text.index("--- a/") :].splitlines():
        if line.startswith("@@"):
            hunks.append([])
        elif hunks and line[:1] in (" ", "-", "+"):
            hunks[-1].append(line)
    return hunks


def _pre_image(text: str) -> str:
    """A file holding exactly what each hunk needs, at the line numbers its header names."""
    lines: list[str] = []
    for header, body in zip(re.findall(r"^@@ -(\d+)", text, re.M), _hunks(text)):
        start = int(header) - 1
        lines += ["// filler"] * (start - len(lines))
        lines += [ln[1:] for ln in body if ln[0] in " -"]
    return "\n".join(lines + ["// end"]) + "\n"


def _post_image(text: str) -> str:
    return "\n".join(ln[1:] for h in _hunks(text) for ln in h if ln[0] in " +")


def _added(text: str) -> str:
    return "\n".join(ln[1:] for h in _hunks(text) for ln in h if ln[0] == "+")


def _apply_check(tree: Path) -> subprocess.CompletedProcess:
    return subprocess.run([_GIT, "-C", str(tree), "apply", "--check", str(_PATCH)], capture_output=True, text=True)


def test_open_stagger_patch_is_built_and_installed_with_the_validator():
    pin = (_DEPLOY / "fabric-validator.pin").read_text()
    names = re.search(r'^TTDEV_VALIDATOR_PATCHES="([^"]*)"', pin, re.M).group(1).split()
    assert _PATCH.name in names
    installer = (_DEPLOY / "apply-host-config.sh").read_text()
    assert f'"$DEPLOY/{_PATCH.name}" "$ROOT/{_PATCH.name}"' in installer


def test_open_stagger_patch_applies_to_the_source_lines_it_needs(tmp_path):
    text = _PATCH.read_text()
    assert re.findall(r"^--- a/(\S+)$", text, re.M) == [_FILE], "one file, UMD's cluster"
    (tmp_path / _FILE).parent.mkdir(parents=True)
    (tmp_path / _FILE).write_text(_pre_image(text))
    res = _apply_check(tmp_path)
    assert res.returncode == 0, res.stderr
    # And it really needs them: one changed context line and it no longer applies.
    changed = _pre_image(text).replace("void Cluster::set_power_state(", "void Cluster::set_power_states(")
    (tmp_path / _FILE).write_text(changed)
    assert _apply_check(tmp_path).returncode != 0


@pytest.mark.skipif(not os.environ.get("TTDEV_RAMP_PATCH_TT_METAL"), reason="no tt-metal checkout at the pin")
def test_open_stagger_patch_applies_to_the_pinned_tt_metal():
    res = _apply_check(Path(os.environ["TTDEV_RAMP_PATCH_TT_METAL"]))
    assert res.returncode == 0, res.stderr


def test_open_stagger_changes_only_the_loop_over_the_chips():
    text = _PATCH.read_text()
    removed = [ln[1:].strip() for h in _hunks(text) for ln in h if ln[0] == "-"]
    assert removed == ["for (auto& [_, chip] : chips_) {", "chip->set_power_state(device_state);"]
    added = _added(text)
    assert set(re.findall(r'getenv\("(\w+)"\)', added)) == {"TTDEV_FABRIC_OPEN_GAP_MS"}, "one knob"
    # The stock loop stays for every state but BUSY, and for a gap of 0.
    assert "if (device_state != DevicePowerState::BUSY || gap_ms == 0) {" in added
    for name in ("hard_fail", "validate_", "link_metrics", "timeout", "throw", "abort"):
        assert name not in added, name


_STUBS = r"""
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <limits>
#include <map>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

using ChipId = int;
enum class DevicePowerState { BUSY, LONG_IDLE };
struct PciInfo { uint16_t pci_domain; uint16_t pci_bus; };
struct PCIDevice { PciInfo info; const PciInfo& get_device_info() const { return info; } };
struct TTDevice { PCIDevice* pci; PCIDevice* get_pci_device() const { return pci; } };

static std::vector<std::string> events;
static void fake_sleep_for(std::chrono::milliseconds ms) { events.push_back("sleep " + std::to_string(ms.count())); }

struct Chip {
    ChipId id;
    TTDevice* dev;
    TTDevice* get_tt_device() const { return dev; }
    void set_power_state(DevicePowerState s) {
        events.push_back(std::string(s == DevicePowerState::BUSY ? "busy " : "idle ") + std::to_string(id));
    }
};
struct Cluster {
    std::unordered_map<ChipId, std::unique_ptr<Chip>> chips_;
    void set_power_state(DevicePowerState device_state);
};

@CODE@

// argv: busy|idle, then chips as id:domain:bus (bus -1: no PCI device)
int main(int argc, char** argv) {
    Cluster cluster;
    std::vector<std::unique_ptr<PCIDevice>> pcis;
    std::vector<std::unique_ptr<TTDevice>> devs;
    for (int i = 2; i < argc; i++) {
        int id = 0, domain = 0, bus = 0;
        std::sscanf(argv[i], "%d:%d:%d", &id, &domain, &bus);
        TTDevice* dev = nullptr;
        if (bus >= 0) {
            pcis.push_back(std::make_unique<PCIDevice>(PCIDevice{{static_cast<uint16_t>(domain), static_cast<uint16_t>(bus)}}));
            devs.push_back(std::make_unique<TTDevice>(TTDevice{pcis.back().get()}));
            dev = devs.back().get();
        }
        cluster.chips_[id] = std::make_unique<Chip>(Chip{id, dev});
    }
    cluster.set_power_state(std::string(argv[1]) == "busy" ? DevicePowerState::BUSY : DevicePowerState::LONG_IDLE);
    for (const auto& e : events) std::printf("%s\n", e.c_str());
}
"""


@pytest.fixture(scope="module")
def stub_binary(tmp_path_factory):
    if not _CXX:
        pytest.skip("no C++ compiler")
    post = _post_image(_PATCH.read_text())
    code = post[post.index("// The trays of a set of chips") :]
    code = code.replace("std::this_thread::sleep_for(", "fake_sleep_for(")
    assert "fake_sleep_for(" in code
    work = tmp_path_factory.mktemp("open_stagger")
    (work / "t.cpp").write_text(_STUBS.replace("@CODE@", code))
    build = subprocess.run(
        [_CXX, "-std=c++17", "-Wall", "-Werror", "-o", str(work / "t"), str(work / "t.cpp")],
        capture_output=True,
        text=True,
    )
    assert build.returncode == 0, build.stderr
    return work / "t"


def _run(binary, chips, state="busy", gap=None):
    """(events on stdout, step lines on stderr) of one set_power_state; chips are (id, domain, bus)."""
    env = dict(_NO_ENV)
    if gap is not None:
        env["TTDEV_FABRIC_OPEN_GAP_MS"] = gap
    argv = [str(binary), state] + [f"{c}:{d}:{b}" for c, d, b in chips]
    res = subprocess.run(argv, capture_output=True, text=True, env=env)
    assert res.returncode == 0, res.stderr
    return res.stdout.split("\n")[:-1], res.stderr.splitlines()


def _busy_order(events):
    return [int(e.split()[1]) for e in events if e.startswith("busy ")]


def _sleeps(events):
    return [int(e.split()[1]) for e in events if e.startswith("sleep ")]


# A Galaxy: 4 trays of 8 chips, a tray a PCI bus group, listed in a scrambled order.
_GALAXY = [(t * 8 + i, 0, 0x10 * (t + 1) + i) for i in range(8) for t in range(4)][::-1]
_TRAY = [(i, 0, 0x40 + i) for i in range(8)][::-1]


def test_galaxy_open_interleaves_the_trays_at_75_ms(stub_binary):
    events, _ = _run(stub_binary, _GALAXY)
    assert _busy_order(events) == [t * 8 + i for i in range(8) for t in range(4)]
    assert _sleeps(events) == [75] * 31
    # A pause before every chip but the first, none after the last.
    assert events[0].startswith("busy ") and events[1] == "sleep 75" and events[-1].startswith("busy ")


def test_tray_open_goes_one_chip_at_a_time_at_250_ms(stub_binary):
    events, _ = _run(stub_binary, _TRAY)
    assert _busy_order(events) == list(range(8)), "one tray: chip id order"
    assert _sleeps(events) == [250] * 7


def test_a_full_check_adds_under_10_seconds_by_default(stub_binary):
    mesh = sum(_sleeps(_run(stub_binary, _GALAXY)[0]))
    trays = [[c for c in _GALAXY if c[2] & 0xF0 == 0x10 * (t + 1)] for t in range(4)]
    assert all(len(t) == 8 for t in trays)
    probes = sum(sum(_sleeps(_run(stub_binary, t)[0])) for t in trays)
    assert (mesh, probes) == (2325, 7000)
    assert mesh + probes <= 10_000, "the budget of the stagger: ~10 s on a four-tray Galaxy"


@pytest.mark.parametrize(
    "gap,expected",
    [("0", 0), ("40", 40), ("60000", 60000), ("007", 7)],
)
def test_the_gap_can_be_set_and_zero_is_the_stock_loop(stub_binary, gap, expected):
    events, steps = _run(stub_binary, _GALAXY, gap=gap)
    assert len(_busy_order(events)) == 32 and sorted(_busy_order(events)) == list(range(32))
    if expected == 0:
        # The stock loop: every chip, no pause, no step lines.
        assert _sleeps(events) == [] and steps == []
    else:
        assert _sleeps(events) == [expected] * 31 and all(f"gap {expected} ms)" in s for s in steps)


@pytest.mark.parametrize("gap", ["", "abc", "-5", "70000", "60001", "5ms", "1.5"])
def test_an_unusable_gap_falls_back_to_the_default(stub_binary, gap):
    assert _sleeps(_run(stub_binary, _GALAXY, gap=gap)[0]) == [75] * 31
    assert _sleeps(_run(stub_binary, _TRAY, gap=gap)[0]) == [250] * 7


def test_every_chip_is_clocked_up_once_and_logged_with_its_time_and_tray(stub_binary):
    chips = [(i, 0, 0x40 + i) for i in range(6)][::-1] + [
        (9, 1, 0x20),
        (10, 0, -1),
    ]  # one in another PCI domain, one with no PCI device
    events, steps = _run(stub_binary, chips)
    order = _busy_order(events)
    assert sorted(order) == sorted(c[0] for c in chips) and len(set(order)) == 8
    # Trays 0x40, 0x120 (domain 1) and the one with no PCI device, interleaved: first chip of each, then the rest.
    assert order == [0, 9, 10, 1, 2, 3, 4, 5]
    pat = re.compile(
        r"^fabric-check: step \d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z chip (\d+) BUSY "
        r"\(tray ([0-9a-f]+), (\d+) of 8, gap 250 ms\)$"
    )
    parsed = [pat.match(s) for s in steps]
    assert all(parsed), steps
    assert [int(m.group(1)) for m in parsed] == order and [int(m.group(3)) for m in parsed] == list(range(1, 9))
    trays = {int(m.group(1)): m.group(2) for m in parsed}
    assert trays[0] == "40" and trays[9] == "120" and trays[10] == "ffffffff"


def test_a_chip_with_no_pci_device_goes_after_the_trays(stub_binary):
    chips = [(7, 0, -1), (3, 0, 0x20), (4, 0, 0x20), (5, 0, 0x40)]
    # Rounds: the first chip of each tray (the chip with no device is the last tray), then the second.
    assert _busy_order(_run(stub_binary, chips)[0]) == [3, 5, 7, 4]


def test_other_power_states_keep_the_stock_loop_with_no_pause_and_no_log(stub_binary):
    events, steps = _run(stub_binary, _GALAXY, state="idle")
    assert len(events) == 32 and all(e.startswith("idle ") for e in events)
    assert steps == []
