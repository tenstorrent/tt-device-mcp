# SPDX-FileCopyrightText: © 2026 Tenstorrent USA, Inc.
#
# SPDX-License-Identifier: Apache-2.0

"""Spec 05 I15: the broker signals only its own processes. A device holder outside every broker job or exec scope
that is neither the broker's own device work nor its descendant (another user's process, a container pod) is named
and left alone on every path that signals: the pre-reset scan, the step reclaim and the dead-chip stop and kill."""

import pytest

from tests.test_pre_reset_holder_scan import READER, _Box
from tests.test_telemetry_server_never_signalled import OTHER_POD_ROOT, TENANT, dead_chip, node  # noqa: F401
from tt_device_mcp import device_holders as dh
from tt_device_mcp.device_holders import DeviceHolder

POD = DeviceHolder(pid=15497, uid=1001, contained=True)  # a container process: uid 1001, no broker scope


@pytest.fixture(autouse=True)
def _no_descendants(monkeypatch):
    """No staged pid descends from the test process (the real /proc is never read for them)."""
    monkeypatch.setattr(dh, "descends_from", lambda pid, ancestor: pid == ancestor)


def test_only_a_scoped_internal_or_descendant_holder_is_the_brokers(monkeypatch):
    assert not dh.broker_owned(POD) and not dh.broker_owned(READER)
    assert dh.broker_owned(DeviceHolder(pid=4303, uid=1001, scoped=True))
    assert dh.broker_owned(DeviceHolder(pid=4404, uid=0), own_pid=4404)
    assert not dh.broker_owned(DeviceHolder(pid=4404, uid=0, infra=True), own_pid=4404)
    monkeypatch.setattr(dh, "is_broker_internal", lambda pid: pid == 4505)
    assert dh.broker_owned(DeviceHolder(pid=4505, uid=0))


@pytest.mark.asyncio
async def test_an_operator_reset_records_a_foreign_holder_and_signals_it_not(monkeypatch):
    """The operator's own gate has ruled on holders (04 I6/I7): the reset goes on, and the foreign holder is listed."""
    box = _Box(monkeypatch, [POD, READER], tenants=[POD])
    result = await box.run(tenants_block=False)
    assert box.sent == {} and not result.refusal()
    assert sorted(r["pid"] for r in result.foreign) == [READER.pid]
    assert [r["pid"] for r in result.tenants] == [POD.pid]


@pytest.mark.parametrize("select", [None, lambda h: True], ids=["tenant-rule", "select-everything"])
def test_reclaim_leaves_every_foreign_holder_alone(node, select):  # noqa: F811
    signals = []
    res = dh.reclaim_foreign_holders(
        grace_sec=0,
        select=select,
        kill=lambda pid, sig: signals.append(pid),
        sleep=lambda _: None,
        rescan=lambda: node,
        read_starttime=lambda pid: "fixed",
        getpgid=lambda pid: pid,
    )
    assert signals == [] and res.signalled == []


def test_the_dead_chip_stop_and_kill_signal_no_foreign_holder_and_journal_it(dead_chip, monkeypatch):  # noqa: F811
    from tt_device_mcp import server as srv

    journal = []
    stopped = srv._stop_device_users("chip 16 left the bus")
    killed, survivors = srv._signal_device_holders(
        "chip 16 left the bus", tuple(stopped), journal=lambda kind, **f: journal.append((kind, f))
    )
    assert dead_chip == [] and stopped == [] and killed == [] and survivors == []
    rows = [f for kind, f in journal if kind == "foreign_holder_not_signalled"]
    assert len(rows) == 1 and sorted(r["pid"] for r in rows[0]["foreign_left"]) == [OTHER_POD_ROOT, TENANT]


def test_the_post_step_reclaim_takes_a_straggler_but_never_a_pod():
    """The root-declared post-step reclaim may signal the allocation's uncontained straggler, never a container."""
    straggler = DeviceHolder(pid=4606, uid=1001)
    assert dh.step_owned(straggler) and not dh.broker_owned(straggler)
    assert not dh.step_owned(POD) and not dh.step_owned(DeviceHolder(pid=4707, uid=0, infra=True))
    scan = dh.HolderScan(holders=[straggler, POD], complete=True)
    signals = []
    dh.reclaim_foreign_holders(
        grace_sec=0,
        owned=dh.step_owned,
        kill=lambda pid, sig: signals.append(pid),
        sleep=lambda _: None,
        rescan=lambda: scan,
        read_starttime=lambda pid: "fixed",
        getpgid=lambda pid: pid,
    )
    assert set(signals) == {straggler.pid}
