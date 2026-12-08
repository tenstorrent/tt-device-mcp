# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""The dispatch probe's program ramp (deploy/fabric-validator-dispatch-ramp.patch, specs 03 I117, 08 I30).

The pinned tt-metal source is not in the test environment, so the patch is checked against the
pre-image its own hunks require, with a real `git apply`. The patched body is then compiled against a
stand-in for the few metal calls it makes, which record when each chip's program is enqueued, so the
gap, the step size and the coverage of every chip are measured, not read off the text."""

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from tests.test_fabric_ramp_patch import _added, _hunks, _pre_image

_PATCH = Path(__file__).resolve().parent.parent / "deploy" / "fabric-validator-dispatch-ramp.patch"
_FILE = "tt_metal/programming_examples/distributed/1_distributed_program_dispatch/distributed_program_dispatch.cpp"
_GIT = shutil.which("git", path=os.defpath)
_CXX = shutil.which("clang++", path=os.defpath) or shutil.which("g++", path=os.defpath)

_STUB = r"""
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <vector>
#include <thread>
#include <algorithm>
#include <cstdlib>
namespace tt::tt_metal {
struct CoreCoord { size_t x, y; };
struct CoreRange { CoreCoord a, b; };
struct Program {};
inline Program CreateProgram() { return {}; }
struct ComputeConfig { std::vector<uint32_t> compile_args; };
using KernelHandle = int;
inline KernelHandle CreateKernel(Program&, const char*, CoreRange, ComputeConfig) { return 0; }
inline void SetRuntimeArgs(Program&, KernelHandle, CoreRange, std::vector<uint32_t>&) {}
namespace distributed {
struct MeshShape { int r, c; };
struct MeshCoordinate { int i; };
struct MeshCoordinateRange {
    explicit MeshCoordinateRange(MeshShape s) : b(0), e(s.r * s.c) {}
    explicit MeshCoordinateRange(MeshCoordinate c) : b(c.i), e(c.i + 1) {}
    struct It {
        int i;
        MeshCoordinate operator*() const { return {i}; }
        It& operator++() { ++i; return *this; }
        bool operator!=(const It& o) const { return i != o.i; }
    };
    It begin() const { return {b}; }
    It end() const { return {e}; }
    int b, e;
};
struct MeshWorkload {
    MeshWorkload() = default;
    MeshWorkload(MeshWorkload&&) = default;
    MeshWorkload& operator=(MeshWorkload&&) = default;
    void add_program(const MeshCoordinateRange& r, Program&&) { for (auto c : r) chips.push_back(c.i); }
    std::vector<int> chips;
};
struct MeshCommandQueue {};
struct MeshDeviceConfig { MeshShape s; };
struct MeshDevice {
    static std::shared_ptr<MeshDevice> create(MeshDeviceConfig) { return std::make_shared<MeshDevice>(); }
    MeshShape shape() const { return {2, 4}; }
    MeshCommandQueue& mesh_command_queue() { return cq; }
    MeshCommandQueue cq;
};
static auto t0 = std::chrono::steady_clock::now();
inline void EnqueueMeshWorkload(MeshCommandQueue&, MeshWorkload& w, bool) {
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
    std::printf("%lld", static_cast<long long>(ms));
    for (int c : w.chips) std::printf(" %d", c);
    std::printf("\n");
}
inline void Finish(MeshCommandQueue&) {}
}  // namespace distributed
}  // namespace tt::tt_metal
int main() {
    using namespace tt::tt_metal;
    using namespace tt::tt_metal::distributed;
"""


def _apply(tree: Path, *flags: str) -> subprocess.CompletedProcess:
    return subprocess.run([_GIT, "-C", str(tree), "apply", *flags, str(_PATCH)], capture_output=True, text=True)


def test_dispatch_ramp_patch_applies_to_the_source_lines_it_needs(tmp_path):
    text = _PATCH.read_text()
    assert re.findall(r"^--- a/(\S+)$", text, re.M) == [_FILE], "one file, the dispatch example"
    (tmp_path / _FILE).parent.mkdir(parents=True)
    (tmp_path / _FILE).write_text(_pre_image(text))
    res = _apply(tmp_path, "--check")
    assert res.returncode == 0, res.stderr
    # And it really needs them: one changed context line and it no longer applies.
    (tmp_path / _FILE).write_text(_pre_image(text).replace("mesh_command_queue", "mesh_command_queues"))
    assert _apply(tmp_path, "--check").returncode != 0


@pytest.mark.skipif(not os.environ.get("TTDEV_RAMP_PATCH_TT_METAL"), reason="no tt-metal checkout at the pin")
def test_dispatch_ramp_patch_applies_to_the_pinned_tt_metal():
    tree = Path(os.environ["TTDEV_RAMP_PATCH_TT_METAL"])
    res = subprocess.run([_GIT, "-C", str(tree), "apply", "--check", str(_PATCH)], capture_output=True, text=True)
    assert res.returncode == 0, res.stderr


def test_dispatch_ramp_knobs_are_the_link_ramps_with_the_same_defaults():
    added = _added(_PATCH.read_text())
    assert 'ramp_env("TTDEV_FABRIC_RAMP_CHIPS", 1)' in added
    assert 'ramp_env("TTDEV_FABRIC_RAMP_GAP_MS", 100)' in added
    assert set(re.findall(r"getenv\((\w+)\)", added)) == {"name"}, "no other knob"


def test_dispatch_ramp_keeps_every_chips_program_and_the_finish():
    removed = [ln[1:].strip() for h in _hunks(_PATCH.read_text()) for ln in h if ln[0] == "-"]
    assert "EnqueueMeshWorkload(cq, mesh_workload, false /* blocking */);" in removed
    assert "Finish(cq);" not in removed and "MeshDevice::create" not in " ".join(removed)
    added = _added(_PATCH.read_text())
    assert "MeshCoordinateRange(mesh_device->shape())" in added, "the same chips as the stock probe"
    assert "CoreCoord{1, 1}" in added and "void_kernel.cpp" in added, "the same program"


@pytest.fixture(scope="module")
def ramp_probe(tmp_path_factory):
    """The patched example's body compiled against the stand-in metal: runs it and returns the enqueues
    as (ms since start, [chips]) lines."""
    if not _CXX or not _GIT:
        pytest.skip("no C++ compiler or git")
    tmp = tmp_path_factory.mktemp("ramp")
    text = _PATCH.read_text()
    (tmp / _FILE).parent.mkdir(parents=True)
    (tmp / _FILE).write_text(_pre_image(text))
    assert _apply(tmp).returncode == 0
    body = (tmp / _FILE).read_text().split("auto mesh_device", 1)[1]
    body = "auto mesh_device" + body.split("\n    // end", 1)[0]
    # The hunk ends at `Finish(cq);`; close the function the way the stock file does.
    (tmp / "probe.cpp").write_text(_STUB + "    " + body.rstrip() + "\n    return 0;\n}\n")
    build = subprocess.run(
        [_CXX, "-std=c++20", "-Wall", "-Werror", "-o", str(tmp / "probe"), str(tmp / "probe.cpp")],
        capture_output=True,
        text=True,
    )
    assert build.returncode == 0, build.stderr

    def run(**env):
        out = subprocess.run(
            [str(tmp / "probe")], env={"PATH": os.defpath, **env}, capture_output=True, text=True, check=True
        ).stdout
        rows = [list(map(int, ln.split())) for ln in out.splitlines()]
        return [(r[0], r[1:]) for r in rows]

    return run


def test_the_dispatch_gives_each_chip_its_own_step_one_gap_apart_by_default(ramp_probe):
    steps = ramp_probe()
    assert [chips for _, chips in steps] == [[i] for i in range(8)], "every chip once, one per step"
    gaps = [b[0] - a[0] for a, b in zip(steps, steps[1:])]
    assert all(g >= 95 for g in gaps), gaps


def test_the_dispatch_honours_the_gap_and_step_knobs(ramp_probe):
    steps = ramp_probe(TTDEV_FABRIC_RAMP_GAP_MS="250", TTDEV_FABRIC_RAMP_CHIPS="3")
    assert [chips for _, chips in steps] == [[0, 1, 2], [3, 4, 5], [6, 7]]
    assert all(b[0] - a[0] >= 245 for a, b in zip(steps, steps[1:]))


def test_a_zero_gap_enqueues_back_to_back_and_garbage_falls_back_to_the_defaults(ramp_probe):
    steps = ramp_probe(TTDEV_FABRIC_RAMP_GAP_MS="0")
    assert len(steps) == 8 and steps[-1][0] - steps[0][0] < 50
    steps = ramp_probe(TTDEV_FABRIC_RAMP_GAP_MS="soon", TTDEV_FABRIC_RAMP_CHIPS="-2")
    assert [chips for _, chips in steps] == [[i] for i in range(8)]
    assert steps[-1][0] - steps[0][0] >= 6 * 95, "the 100 ms default"
