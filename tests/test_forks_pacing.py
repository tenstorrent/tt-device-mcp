# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0
"""The fork-heavy test group is paced by the CPU time its tests use, not by time spent waiting."""

import subprocess
import sys
import time

from .conftest import FORKS_PACE, cpu_seconds, fork_pace_pause


def _measure(body):
    start, cpu_start = time.monotonic(), cpu_seconds()
    body()
    return time.monotonic() - start, cpu_seconds() - cpu_start


def test_a_test_that_mostly_waits_pauses_for_far_less_than_its_wall_time():
    wall, cpu = _measure(lambda: time.sleep(1.0))
    assert wall >= 1.0
    assert fork_pace_pause(wall, cpu) < FORKS_PACE * wall / 3


def test_cpu_used_by_finished_child_processes_is_paced():
    spin = "import time\nt = time.process_time()\nwhile time.process_time() - t < 0.3:\n    pass\n"
    wall, cpu = _measure(lambda: subprocess.run([sys.executable, "-c", spin], check=True))
    pause = fork_pace_pause(wall, cpu)
    assert pause >= FORKS_PACE * 0.3
    assert pause <= FORKS_PACE * wall


def test_the_pause_is_never_longer_than_wall_time_pacing():
    assert fork_pace_pause(1.0, 10.0) == FORKS_PACE * 1.0
    assert fork_pace_pause(10.0, 1.0) == FORKS_PACE * 1.0
    assert fork_pace_pause(1.0, -0.1) == 0.0
