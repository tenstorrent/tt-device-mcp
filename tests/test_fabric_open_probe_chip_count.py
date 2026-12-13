# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
# SPDX-License-Identifier: Apache-2.0
"""The fabric open tool judges a host by its own chip count (spec 03 I128).

The pinned tt-metal source is not in the test environment, so the tool's source is cut out of
deploy/fabric-validator-tray-open.patch, compiled against small stubs of the tt-metal calls it makes, and run:
the stubs report how many devices the host shows, what mesh the system holds, and whether an open was made."""

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

_PATCH = Path(__file__).resolve().parent.parent / "deploy" / "fabric-validator-tray-open.patch"
_CXX = shutil.which("g++", path=os.defpath) or shutil.which("clang++", path=os.defpath)

pytestmark = pytest.mark.skipif(_CXX is None, reason="no C++ compiler")

_STUBS = {
    "tt-metalium/host_api.hpp": """
#pragma once
#include <cstdlib>
#include <cstddef>
namespace tt::tt_metal {
inline size_t GetNumAvailableDevices() { return std::strtoul(std::getenv("STUB_DEVICES"), nullptr, 10); }
}
""",
    "tt-metalium/distributed.hpp": """
#pragma once
#include <cstdlib>
#include <cstddef>
#include <iostream>
#include <memory>
#include <optional>
#include <stdexcept>
namespace tt::tt_metal::distributed {
struct MeshShape {
    size_t r, c;
    MeshShape(size_t r_, size_t c_) : r(r_), c(c_) {}
    size_t mesh_size() const { return r * c; }
    friend std::ostream& operator<<(std::ostream& os, const MeshShape& s) { return os << s.r << "x" << s.c; }
};
struct MeshDeviceConfig {
    MeshShape shape;
    explicit MeshDeviceConfig(MeshShape s) : shape(s) {}
};
struct MeshDevice {
    static std::unique_ptr<MeshDevice> create(const MeshDeviceConfig& cfg) {
        std::cout << "stub: open " << cfg.shape << std::endl;
        if (std::getenv("STUB_OPEN_FAILS")) throw std::runtime_error("a cabled link is down");
        return std::make_unique<MeshDevice>();
    }
    void close() {}
};
template <class T>
void Synchronize(MeshDevice*, T) {}
}
""",
    "tt-metalium/mesh_device.hpp": "#pragma once\n",
    "tt-metalium/system_mesh.hpp": """
#pragma once
#include <cstdlib>
#include <tt-metalium/distributed.hpp>
namespace tt::tt_metal::distributed {
struct SystemMesh {
    static SystemMesh& instance() { static SystemMesh m; return m; }
    const MeshShape& shape() const {
        static MeshShape s(std::strtoul(std::getenv("STUB_MESH_ROWS"), nullptr, 10),
                           std::strtoul(std::getenv("STUB_MESH_COLS"), nullptr, 10));
        return s;
    }
};
}
""",
    "tt-metalium/experimental/fabric/fabric.hpp": """
#pragma once
namespace tt::tt_fabric {
enum class FabricConfig { DISABLED, FABRIC_1D };
inline void SetFabricConfig(FabricConfig) {}
}
""",
}


def _probe_source() -> str:
    text = _PATCH.read_text()
    m = re.search(r"^\+\+\+ b/\S*fabric_open_probe\.cpp\n@@ [^\n]*\n(.*?)(?=^diff --git)", text, re.M | re.S)
    assert m is not None, "the patch no longer adds fabric_open_probe.cpp"
    return "\n".join(ln[1:] for ln in m.group(1).splitlines() if ln.startswith("+")) + "\n"


@pytest.fixture(scope="module")
def probe(tmp_path_factory):
    d = tmp_path_factory.mktemp("probe")
    for rel, body in _STUBS.items():
        f = d / "inc" / rel
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(body)
    src = d / "fabric_open_probe.cpp"
    src.write_text(_probe_source())
    exe = d / "fabric_open_probe"
    r = subprocess.run(
        [_CXX, "-std=c++17", "-Wall", "-Werror", "-I", str(d / "inc"), str(src), "-o", str(exe)],
        capture_output=True,
        text=True,
    )
    assert r.returncode == 0, r.stderr
    return exe


def _run(probe, devices, expected=None, mesh=(2, 4), **extra):
    env = {
        "PATH": os.defpath,
        "STUB_DEVICES": str(devices),
        "STUB_MESH_ROWS": str(mesh[0]),
        "STUB_MESH_COLS": str(mesh[1]),
    }
    if expected is not None:
        env["TT_DEVICE_MCP_EXPECTED_CHIPS"] = str(expected)
    env.update({k: str(v) for k, v in extra.items()})
    r = subprocess.run([str(probe)], env=env, capture_output=True, text=True, timeout=30)
    return r.returncode, r.stdout


def test_a_host_that_shows_its_expected_count_opens_its_system_mesh(probe):
    rc, out = _run(probe, 8, expected=8, mesh=(2, 4))
    assert rc == 0, out
    assert "stub: open 2x4" in out
    assert "expected 32" not in out


def test_a_32_chip_galaxy_keeps_the_4x8_open(probe):
    for expected in (None, 32):
        rc, out = _run(probe, 32, expected=expected, mesh=(8, 4))
        assert rc == 0, out
        assert "stub: open 4x8" in out, "the galaxy open must be the 4x8 mesh whatever the system mesh reports"


def test_a_host_with_no_declared_count_still_requires_32(probe):
    rc, out = _run(probe, 8, expected=None)
    assert rc == 2
    assert "expected 32 devices, found 8; nothing opened" in out
    assert "stub: open" not in out


@pytest.mark.parametrize("expected", ["abc", "0", "-8", "8x", "", "+8"])
def test_an_unusable_count_is_the_galaxy_default(probe, expected):
    rc, out = _run(probe, 8, expected=expected)
    assert rc == 2
    assert "expected 32 devices" in out


@pytest.mark.parametrize(("found", "expected"), [(7, 8), (31, 32), (0, 8), (9, 8), (32, 8)])
def test_a_host_that_shows_other_than_its_expected_count_fails_without_opening(probe, found, expected):
    rc, out = _run(probe, found, expected=expected)
    assert rc == 2
    assert f"expected {expected} devices, found {found}; nothing opened" in out
    assert "stub: open" not in out


def test_a_system_mesh_of_another_size_fails_the_open(probe):
    rc, out = _run(probe, 8, expected=8, mesh=(4, 4))
    assert rc == 1
    assert "FAILED: the system mesh holds 16 devices, not 8" in out
    assert "stub: open" not in out


def test_a_failed_open_on_a_non_galaxy_host_is_unhealthy(probe):
    rc, out = _run(probe, 8, expected=8, STUB_OPEN_FAILS=1)
    assert rc == 1
    assert "FAILED: a cabled link is down" in out
