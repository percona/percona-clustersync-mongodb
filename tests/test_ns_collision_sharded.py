"""Collision and database release behavior specific to mongos."""

import pytest
from testing import Testing

from pcsm import PCSM, Runner


@pytest.fixture(autouse=True)
def _require_sharded(t: Testing):
    if not t.source.is_mongos or not t.target.is_mongos:
        pytest.skip("requires sharded source and target")


@pytest.mark.timeout(120)
@pytest.mark.parametrize(
    "managed_pcsm_args", [["--log-no-color", "--log-json=false"]], indirect=True
)
def test_collision_two_shard_source_drop_releases_target_once(
    t: Testing,
    capfd,
    managed_pcsm_args,  # noqa: ARG001 - capture release logs from a fresh server
):
    shards = sorted(s["_id"] for s in t.source.admin.command("listShards")["shards"])
    if len(shards) < 2:
        pytest.skip("requires two source shards")
    t.source.admin.command("enableSharding", "shop", primaryShard=shards[0])
    t.source.admin.command("shardCollection", "shop.orders", key={"_id": 1})
    t.source["config"]["collections"].update_one(
        {"_id": "shop.orders"}, {"$set": {"noBalance": True}}
    )
    t.source.admin.command("split", "shop.orders", middle={"_id": 0})
    t.source.admin.command("moveChunk", "shop.orders", find={"_id": 1}, to=shards[1])
    t.source["shop"]["orders"].insert_many([{"_id": -1}, {"_id": 1}])
    stats = list(t.source["shop"]["orders"].aggregate([{"$collStats": {"count": {}}}]))
    assert {s["shard"] for s in stats if s["count"] > 0} == set(shards[:2]), stats
    t.source["control"].create_collection("marker")

    with t.run(
        Runner.Phase.APPLY,
        wait_timeout=60,
        options={"include_namespaces": ["shop.orders", "control.marker"]},
    ) as r:
        r.wait_for_initial_sync()
        t.target["shop"]["sentinel"].insert_one({"_id": "foreign"})
        t.source.drop_database("shop")
        t.source["control"]["marker"].insert_one({"_id": "after-drop"})
        t.wait_target_count("control", "marker", 1)
        assert t.target["control"]["marker"].find_one({"_id": "after-drop"}) is not None
        assert "shop" not in t.target.list_database_names()

        t.source["shop"]["orders"].insert_one({"_id": "recreated"})
        t.wait_target_count("shop", "orders", 1)
        assert list(t.target["shop"]["orders"].find()) == [{"_id": "recreated"}]

    t.compare_all()
    captured = capfd.readouterr()
    lines = (captured.out + captured.err).splitlines()
    assert sum('Target database "shop" dropped and released' in line for line in lines) == 1


def test_collision_empty_sharded_target_database_keeps_primary(t: Testing):
    shards = sorted(s["_id"] for s in t.target.admin.command("listShards")["shards"])
    primary = shards[-1]
    t.target.admin.command("enableSharding", "shop", primaryShard=primary)
    assert "shop" not in t.target.list_database_names()
    assert t.target["config"]["databases"].find_one({"_id": "shop"})["primary"] == primary
    t.source["shop"]["orders"].insert_one({"_id": "source"})

    with t.run(Runner.Phase.APPLY) as r:
        r.wait_for_initial_sync()
        assert t.pcsm.status()["nsCollisionResolution"] == "fail"
        assert t.target["config"]["databases"].find_one({"_id": "shop"})["primary"] == primary
        assert list(t.target["shop"]["orders"].find()) == [{"_id": "source"}]

    t.compare_all()


def test_collision_system_views_only_sharded_target_fails_start(t: Testing):
    t.source["shop"]["orders"].insert_one({"_id": "source"})
    t.target["shop"].create_collection("foreign_view", viewOn="orders", pipeline=[])
    t.target["shop"].drop_collection("foreign_view")
    assert t.target["shop"].list_collection_names() == ["system.views"]
    r = t.run(Runner.Phase.MANUAL, wait_timeout=30)

    r.start()
    r.wait_for_state(PCSM.State.FAILED)
    _, status = t.pcsm.raw_status()
    assert status["state"] == PCSM.State.FAILED, status
    assert "namespace collision" in status["error"] and "shop" in status["error"], status
    assert t.target["shop"].list_collection_names() == ["system.views"]

    t.target.drop_database("shop")
    t.pcsm.start()
    r.wait_for_initial_sync()
    r.finalize()
    t.compare_all()
