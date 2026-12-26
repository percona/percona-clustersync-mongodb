# pylint: disable=missing-docstring,redefined-outer-name
"""PCSM killed between the shards' copies of one DDL (PCSM-497).

Every shard emits its own change event for a DDL on a sharded collection. Copies
that share a cluster time also share their resume position, the "_data" of the
token, so a stream reopened after the first copy never delivers the others.
"""

import os
import time

import pytest
from pymongo import MongoClient
from testing import Testing

from ha import PCSMCluster, PCSMInstance
from pcsm import PCSM

PORT = int(os.getenv("TEST_PCSM_HA_PORTS", "2252").split(",", maxsplit=1)[0])

DB, COLL, MARKER = "shop", "orders", "marker"
INDEXES = 5

# Longer than the test needs to kill PCSM while the command is blocked.
BLOCK_MS = 5_000


@pytest.fixture
def instance(
    pcsm_bin: str,
    source_conn: MongoClient,
    target_conn: MongoClient,
    source_uri_str: str,
    target_uri_str: str,
    suspend_managed_pcsm,  # noqa: ARG001 - this test kills and restarts its own process
    drop_all_database,  # noqa: ARG001 - ordering dep: wipe runs before PCSM starts
):
    if not pcsm_bin:
        pytest.skip("TEST_PCSM_BIN not set; the test runs its own PCSM process")
    if source_conn["config"]["shards"].count_documents({}) < 2:
        pytest.skip("needs at least two source shards")
    if not target_conn.admin.command("getParameter", 1, enableTestCommands=1)["enableTestCommands"]:
        pytest.skip("requires failCommand support on the target mongos")

    group = PCSMCluster(pcsm_bin, source_uri_str, target_uri_str, [PORT])
    group.reset_state()
    inst = group.instances[0].start()
    try:
        yield inst
    finally:
        group.stop()


def _wait_for_state(inst: PCSMInstance, *states: str, timeout: float = 40.0) -> dict:
    """Wait for one of states. The timeout covers the killed instance's lease."""
    deadline = time.monotonic() + timeout
    status = None
    while time.monotonic() < deadline:
        status = inst.try_status()
        if status and status.get("state") in states:
            return status
        time.sleep(0.2)
    raise AssertionError(f"state not in {states} within {timeout}s: {status}")


def _wait_for_document(target: MongoClient, coll: str, _id, timeout: float = 30.0):
    deadline = time.monotonic() + timeout
    while target[DB][coll].find_one({"_id": _id}) is None:
        assert time.monotonic() < deadline, f"{DB}.{coll} {_id} not replicated within {timeout}s"
        time.sleep(0.1)


def _next_event(stream, predicate, timeout: float = 30.0):
    """Return the next event of a change stream that satisfies predicate."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        event = stream.try_next()
        if event is not None and predicate(event):
            return event
    raise AssertionError(f"expected change event not seen within {timeout}s")


def _wait_until_behind(target: MongoClient, ddl: dict, timeout: float = 30.0):
    """Wait until PCSM has saved a pending DDL right behind ddl, or is past it.

    It reads the checkpoint itself: a change stream on an idle sharded cluster
    can deliver the save long after the pending command has run.
    """
    checkpoints = target["percona_clustersync_mongodb"]["checkpoints"]
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        repl = ((checkpoints.find_one() or {}).get("data") or {}).get("repl") or {}
        if repl.get("checkpointOpTS", ddl["clusterTime"]) > ddl["clusterTime"]:
            return
        token = repl.get("resumeToken") or {}
        if "pendingDDL" in repl and token.get("_data") == ddl["_id"]["_data"]:
            return
        time.sleep(0.02)
    raise AssertionError(f"no checkpoint behind {ddl['_id']} within {timeout}s")


def _drop_indexes_run(target: MongoClient) -> int:
    """Count the dropIndexes commands mongos has run, without a blocked one."""
    metrics = target.admin.command("serverStatus")["metrics"]
    return int(metrics["commands"]["dropIndexes"]["total"])


def _block_drop_indexes(target: MongoClient, mode):
    target.admin.command(
        {
            "configureFailPoint": "failCommand",
            "mode": mode,
            "data": {
                "failCommands": ["dropIndexes"],
                "blockConnection": True,
                "blockTimeMS": BLOCK_MS,
            },
        }
    )


@pytest.mark.timeout(180)
def test_kill_between_shard_copies_of_a_ddl(t: Testing, instance: PCSMInstance):
    source, target = t.source, t.target
    source.admin.command("shardCollection", f"{DB}.{COLL}", key={"_id": "hashed"})
    source[DB][COLL].insert_many([{"_id": i, "x": i} for i in range(100)])
    for i in range(INDEXES):
        source[DB][COLL].create_index([("x", 1), (f"f{i}", 1)], name=f"idx_{i}")
    source[DB].create_collection(MARKER)

    _wait_for_state(instance, PCSM.State.IDLE)
    instance.client.start()
    _wait_for_state(instance, PCSM.State.RUNNING)

    for i in range(INDEXES):
        # An earlier round can have left PCSM blocked: it must catch up before
        # the fail point counts the commands of this round.
        source[DB][MARKER].insert_one({"_id": i})
        _wait_for_document(target, MARKER, i)
        drops = _drop_indexes_run(target)

        with source.watch(show_expanded_events=True, max_await_time_ms=200) as events:
            _block_drop_indexes(target, {"skip": 1})
            try:
                source[DB][COLL].drop_index(f"idx_{i}")
                first, second = (
                    _next_event(events, lambda e: e["operationType"] == "dropIndexes")
                    for _ in range(2)
                )
                if first["_id"]["_data"] != second["_id"]["_data"]:
                    continue  # the shards ran it at different cluster times

                # PCSM gets to this DDL only if it doesn't send the second copy.
                source[DB][MARKER].create_index(f"m{i}")
                _wait_until_behind(target, first)
                instance.kill()
                assert _drop_indexes_run(target) == drops + 1, (
                    "the second copy also ran before the kill: nothing is left to recover from"
                )
                break
            finally:
                _block_drop_indexes(target, "off")
    else:
        pytest.skip("no dropIndexes ran at one cluster time on two shards")

    instance.start()
    _wait_for_state(instance, PCSM.State.RUNNING, PCSM.State.FAILED)

    # A migration waiting for the lost copy fails on the first event it reads.
    source[DB][COLL].insert_one({"_id": "after restart"})
    deadline = time.monotonic() + 30
    while target[DB][COLL].find_one({"_id": "after restart"}) is None:
        status = instance.try_status()
        assert status is None or status["state"] == PCSM.State.RUNNING, status
        assert time.monotonic() < deadline, f"change replication didn't continue: {status}"
        time.sleep(0.1)
    assert target[DB][COLL].index_information().keys() == (
        source[DB][COLL].index_information().keys()
    )
