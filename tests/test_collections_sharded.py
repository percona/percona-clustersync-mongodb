# pylint: disable=missing-docstring,redefined-outer-name
import threading
import time

import pytest
import testing
from testing import Testing

from pcsm import PCSM, Runner


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_shard_collection(t: Testing, phase: Runner.Phase):
    with t.run(phase):
        t.source["db_1"].create_collection("coll_1")
        t.source.admin.command("shardCollection", "db_1.coll_1", key={"_id": 1})
        t.source.admin.command("shardCollection", "db_1.coll_2", key={"_id": "hashed"})
        t.source.admin.command("shardCollection", "db_1.coll_3", key={"a": 1, "b": 1})
        t.source.admin.command("shardCollection", "db_1.coll_4", key={"a": "hashed", "b": 1})

    t.compare_all_sharded()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_shard_unique_collection(t: Testing, phase: Runner.Phase):
    with t.run(phase):
        t.source["db_1"].create_collection("coll_1")
        t.source.admin.command("shardCollection", "db_1.coll_1", key={"a": 1}, unique=True)
        t.source.admin.command("shardCollection", "db_1.coll_2", key={"a": 1, "b": 1}, unique=True)

    t.compare_all_sharded()


def test_shard_collection_on_failed_index(t: Testing):
    """The target refuses idx_2 while it has idx_1, which is created non-unique."""
    t.source["db_1"]["coll_1"].insert_many({"_id": i, "a": i} for i in range(100))
    t.source["db_1"]["coll_1"].create_index({"a": 1}, name="idx_1", unique=True)
    t.source["db_1"]["coll_1"].create_index({"a": 1}, name="idx_2")

    with t.run(Runner.Phase.APPLY):
        t.source["db_1"]["coll_1"].drop_index("idx_1")
        t.source.admin.command("shardCollection", "db_1.coll_1", key={"a": 1})

    t.compare_all_sharded()


def test_shard_collection_without_index_on_target(t: Testing):
    """A refused shardCollection fails the migration, and a resume applies it again."""
    t.source["db_1"]["coll_1"].insert_many({"_id": i, "a": i} for i in range(100))
    t.source["db_1"]["coll_1"].create_index({"a": 1}, name="idx_1")

    runner = t.run(Runner.Phase.MANUAL)
    runner.start()
    runner.wait_for_initial_sync()

    t.target["db_1"]["coll_1"].drop_index("idx_1")
    t.source.admin.command("shardCollection", "db_1.coll_1", key={"a": 1})

    runner.wait_for_state(PCSM.State.FAILED)
    error = t.pcsm.raw_status()[1]["error"]
    assert "shardCollection" in error
    assert "InvalidOptions" in error

    t.target["db_1"]["coll_1"].create_index({"a": 1}, name="idx_1")
    t.pcsm.resume(from_failure=True)
    runner.finalize()

    t.compare_all_sharded()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_drop_sharded(t: Testing, phase: Runner.Phase):
    t.source["db_1"].drop_collection("coll_1")
    t.source["db_1"].create_collection("coll_1")
    t.source.admin.command("shardCollection", "db_1.coll_1", key={"_id": 1})

    with t.run(phase):
        t.source["db_1"].drop_collection("coll_1")

    assert "coll_1" not in t.target["db_1"].list_collection_names()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_rename_sharded(t: Testing, phase: Runner.Phase):
    with t.run(phase):
        t.source["db_1"].create_collection("coll_1")
        t.source.admin.command("shardCollection", "db_1.coll_1", key={"_id": 1})
        t.source["db_1"]["coll_1"].rename("coll_2")

    t.compare_all()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_create_collection_with_collation(t: Testing, phase: Runner.Phase):
    with t.run(phase):
        t.source["db_1"].create_collection("coll_1", collation={"locale": "en", "strength": 2})
        t.source.admin.command(
            "shardCollection", "db_1.coll_1", key={"name": 1}, collation={"locale": "simple"}
        )
        t.source["db_1"]["coll_1"].insert_many([{"name": "n3"}, {"name": "n2"}, {"name": "n3"}])

        t.source["db_1"].create_collection("coll_2", collation={"locale": "en", "strength": 2})
        t.source.admin.command(
            "shardCollection", "db_1.coll_2", key={"_id": "hashed"}, collation={"locale": "simple"}
        )
        t.source["db_1"]["coll_2"].insert_many([{"_id": 11}, {"_id": 22}, {"_id": 33}])

        if phase == Runner.Phase.APPLY:
            t.wait_target_count("db_1", "coll_1", 3)
            t.wait_target_count("db_1", "coll_2", 3)

    t.compare_all_sharded()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_create_collection_with_collation_with_shard_key_index_prefix(
    t: Testing, phase: Runner.Phase
):
    with t.run(phase):
        t.source["db_1"].create_collection("coll_2", collation={"locale": "en", "strength": 2})
        t.source["db_1"]["coll_2"].create_index(
            [("name", 1), ("date", 1), ("age", 1)], collation={"locale": "simple"}
        )
        t.source.admin.command(
            "shardCollection",
            "db_1.coll_1",
            key={"name": 1, "date": 1},
            collation={"locale": "simple"},
        )

    t.compare_all_sharded()


@pytest.mark.parametrize("phase", [Runner.Phase.CLONE])
def test_clone_document_sharded(t: Testing, phase: Runner.Phase):
    with t.run(phase):
        t.source["db_1"].create_collection("coll_1")
        t.source.admin.command("shardCollection", "db_1.coll_1", key={"_id": "hashed"})
        t.source["db_1"]["coll_1"].insert_one({"name": "Alice", "age": 30})

    t.compare_all_sharded()


@pytest.mark.parametrize("phase", [Runner.Phase.CLONE])
def test_clone_document_sharded_with_varying_sizes(t: Testing, phase: Runner.Phase):
    with t.run(phase):
        t.source["db_1"].create_collection("coll_1")
        t.source.admin.command("shardCollection", "db_1.coll_1", key={"_id": "hashed"})
        # insert documents with varying sizes to produce fractional avgObjSize
        docs = [
            {"_id": 1, "name": "Alice", "age": 30, "data": "x" * 15},
            {"_id": 2, "name": "Bob", "age": 25, "data": "y" * 47},
            {"_id": 3, "name": "Charlie", "age": 35, "data": "z" * 73},
            {"_id": 4, "name": "Diana", "age": 28, "data": "a" * 22},
            {"_id": 5, "name": "Eve", "age": 32, "data": "b" * 91},
        ]
        t.source["db_1"]["coll_1"].insert_many(docs)
    t.compare_all_sharded()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY])
def test_shard_key_update_duplicate_key_error(t: Testing, phase: Runner.Phase):
    """
    Test to reproduce pcsm duplicate key error when handling shard key updates
    """
    db_name = "test_db"
    collection_name = "test_collection"
    coll = t.source[db_name][collection_name]
    t.source.admin.command("shardCollection", f"{db_name}.{collection_name}", key={"key_id": 1})
    coll.insert_one({"key_id": 0, "name": "item_0", "value": "value_0"})
    for i in range(1, 10):
        key_id = 100 + i
        coll.insert_one({"key_id": key_id, "name": f"pre_sync_doc_{i}", "value": f"value_{key_id}"})

    stop_event = threading.Event()

    def perform_shard_key_updates():
        num_updates = 500
        for i in range(1, num_updates + 1):
            if stop_event.is_set():
                break

            key_id = 200 + i
            new_key_id = 5000 + i
            coll.insert_one({"key_id": key_id, "name": f"test_doc_{i}", "value": f"value_{key_id}"})
            coll.update_one(
                {"key_id": key_id}, {"$set": {"key_id": new_key_id, "shard_key_updated": True}}
            )
            time.sleep(0.05)

    update_thread = threading.Thread(target=perform_shard_key_updates)
    update_thread.start()
    time.sleep(3)

    with t.run(phase):
        stop_event.set()
        update_thread.join(timeout=5)


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_shard_collection_with_namespace_mapping(t: Testing, phase: Runner.Phase):
    ns_mapping = {"db_1": "dst_1"}
    # An unsharded collection in the source-named target database: a shardCollection sent
    # there would give it a config.collections entry without changing its contents.
    t.target["db_1"]["coll_1"].insert_one({"_id": "decoy"})
    decoy = testing.database_state(t.target, "db_1")

    with t.run(phase, options={"namespace_mapping": ns_mapping}):
        t.source["db_1"].create_collection("coll_1")
        t.source.admin.command("shardCollection", "db_1.coll_1", key={"_id": 1})
        t.source.admin.command("shardCollection", "db_1.coll_2", key={"_id": "hashed"})
        t.source.admin.command("shardCollection", "db_1.coll_3", key={"a": 1, "b": 1})
        t.source.admin.command("shardCollection", "db_1.coll_4", key={"a": "hashed", "b": 1})

    t.compare_all_sharded(db_map=ns_mapping, decoys={"db_1"})
    assert testing.database_state(t.target, "db_1") == decoy


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_create_view_on_sharded_with_namespace_mapping(t: Testing, phase: Runner.Phase):
    ns_mapping = {"db_1": "dst_1"}
    t.source.admin.command("shardCollection", "db_1.coll_1", key={"_id": 1})
    t.source["db_1"]["coll_1"].insert_many([{"_id": i, "i": i} for i in range(-3, 3)])
    t.target["db_1"]["coll_1"].insert_many([{"_id": i, "decoy": True} for i in range(3)])
    decoy = testing.database_state(t.target, "db_1")

    with t.run(phase, options={"namespace_mapping": ns_mapping}):
        t.source["db_1"].create_collection(
            "view_1",
            viewOn="coll_1",
            pipeline=[{"$match": {"i": {"$gte": 0}}}],
        )

    t.compare_all_sharded(db_map=ns_mapping, decoys={"db_1"})
    assert testing.database_state(t.target, "db_1") == decoy


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_rename_sharded_with_namespace_mapping(t: Testing, phase: Runner.Phase):
    ns_mapping = {"db_1": "dst_1"}
    # The decoy holds both names of the rename.
    for coll in ("coll_1", "coll_2"):
        t.target["db_1"][coll].insert_one({"_id": f"decoy_{coll}"})
    decoy = testing.database_state(t.target, "db_1")
    docs = [{"_id": i, "a": i, "b": -i} for i in range(5)]

    with t.run(phase, options={"namespace_mapping": ns_mapping}):
        t.source["db_1"].create_collection("coll_1")
        t.source.admin.command("shardCollection", "db_1.coll_1", key={"a": 1, "b": 1})
        t.source["db_1"]["coll_1"].insert_many(docs)
        if phase == Runner.Phase.APPLY:
            # The rename must find the mapped collection sharded, or the case proves
            # nothing about a sharded rename.
            wait_sharded(t, "dst_1.coll_1")
        t.source["db_1"]["coll_1"].rename("coll_2")

    assert set(testing.list_collections(t.target, "dst_1")) == {"coll_2"}
    assert list(t.target["dst_1"]["coll_2"].find(sort=[("_id", 1)])) == docs
    entry = t.target["config"]["collections"].find_one({"_id": "dst_1.coll_2"})
    assert testing.is_sharded(entry), entry
    assert testing.shard_key(entry) == [("a", 1), ("b", 1)], entry
    assert "dst_1.coll_1" not in testing.tracked_namespaces(t.target, "dst_1")
    t.compare_all_sharded(db_map=ns_mapping, decoys={"db_1"})
    assert testing.database_state(t.target, "db_1") == decoy


def wait_sharded(t: Testing, ns: str, timeout: int = 30):
    """Wait until the target holds ns as a sharded collection."""
    db, coll = ns.split(".", 1)
    for _ in range(timeout * 2):
        if coll in t.target[db].list_collection_names() and testing.is_sharded(
            t.target["config"]["collections"].find_one({"_id": ns})
        ):
            return
        time.sleep(0.5)
    raise AssertionError(f"{ns} is not sharded on the target after {timeout}s")


# moveCollection is a resharding operation: five minutes at least by default.
@pytest.mark.timeout(600)
def test_moved_unsharded_collection_with_namespace_mapping(t: Testing):
    # MongoDB 8.0 tracks a collection moveCollection moved in config.collections, with key
    # {_id: 1} and unsplittable: true, without sharding it. The clone copies it unsharded,
    # held to the unsharded limit: its mapped namespace is 241 bytes, over the sharded limit
    # (235) and under the unsharded one (255). A database name is at most 63 bytes, so the
    # length comes from the collection name.
    if not t.source.is_mongos or not t.target.is_mongos:
        pytest.skip("requires sharded source and target")
    versions = [int(c.server_info()["version"].split(".")[0]) for c in (t.source, t.target)]
    src_shards = sorted(s["_id"] for s in t.source.admin.command("listShards")["shards"])
    tgt_shards = sorted(s["_id"] for s in t.target.admin.command("listShards")["shards"])
    if min(versions) < 8 or len(src_shards) < 2 or len(tgt_shards) < 2:
        pytest.skip("requires MongoDB 8.0+ source and target with two shards each")

    target_db = "shop_" + "x" * 25
    ns_mapping = {"shop": target_db}
    coll = "c" * 210
    assert len(f"{target_db}.{coll}".encode()) == 241

    t.source.admin.command("enableSharding", "shop", primaryShard=src_shards[0])
    docs = [{"_id": i, "sku": f"sku-{i}"} for i in range(10)]
    t.source["shop"][coll].insert_many(docs)
    t.source["shop"][coll].create_index("sku", unique=True)
    t.source.admin.command("moveCollection", f"shop.{coll}", toShard=src_shards[1])

    entry = t.source["config"]["collections"].find_one({"_id": f"shop.{coll}"})
    assert entry is not None and entry.get("unsplittable") is True, entry
    chunks = list(t.source["config"]["chunks"].find({"uuid": entry["uuid"]}))
    assert chunks and {c["shard"] for c in chunks} == {src_shards[1]}, chunks
    print(f"source config.collections entry: {entry}")

    # The target database named like the source one must stay as it is.
    t.target["shop"]["decoy"].insert_one({"_id": "decoy"})
    decoy = testing.database_state(t.target, "shop")

    with t.run(Runner.Phase.CLONE, wait_timeout=60, options={"namespace_mapping": ns_mapping}):
        pass

    # A collection missing at the destination is a failure, not an unsharded clone.
    dest = t.target[target_db][coll]
    assert list(dest.find(sort=[("_id", 1)])) == docs
    sku = dest.index_information().get("sku_1")
    assert sku is not None and sku.get("unique") is True, dest.index_information()
    assert not testing.is_sharded(
        t.target["config"]["collections"].find_one({"_id": f"{target_db}.{coll}"})
    )
    t.compare_all_sharded(db_map=ns_mapping, decoys={"shop"})
    assert testing.database_state(t.target, "shop") == decoy


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_drop_database_sharded_with_namespace_mapping(t: Testing, phase: Runner.Phase):
    ns_mapping = {"db_1": "dst_1"}
    t.target["db_1"]["coll_1"].insert_one({"_id": "decoy"})
    decoy = testing.database_state(t.target, "db_1")

    with t.run(phase, options={"namespace_mapping": ns_mapping}):
        t.source.admin.command("shardCollection", "db_2.coll_1", key={"_id": 1})
        t.source["db_2"]["coll_1"].insert_one({"_id": 1})  # not mapped, not dropped
        t.source.admin.command("shardCollection", "db_1.coll_1", key={"_id": 1})
        t.source["db_1"]["coll_1"].insert_one({"_id": 1})
        if phase == Runner.Phase.APPLY:
            # The migration must have written into dst_1 for the drop to remove something.
            t.wait_target_count("dst_1", "coll_1", 1)
        t.source.drop_database("db_1")

    t.compare_all_sharded(db_map=ns_mapping, decoys={"db_1"})
    assert "dst_1" not in t.target.list_database_names()
    assert testing.tracked_namespaces(t.target, "dst_1") == set()
    assert testing.database_state(t.target, "db_1") == decoy
