# pylint: disable=missing-docstring,redefined-outer-name
import random
import time
from datetime import datetime

import pymongo
import pytest
import testing
from bson.decimal128 import Decimal128
from pymongo import MongoClient
from testing import Testing

from pcsm import PCSM, Runner


def ensure_collection(source: MongoClient, db: str, coll: str, **kwargs):
    """Create a collection in the source MongoDB."""
    source[db].drop_collection(coll)
    source[db].create_collection(coll, **kwargs)


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_create_implicitly(t: Testing, phase: Runner.Phase):
    with t.run(phase):
        t.source["db_1"]["coll_1"].insert_one({})

    t.compare_all()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_create(t: Testing, phase: Runner.Phase):
    with t.run(phase):
        t.source["db_1"].create_collection("coll_1")

    t.compare_all()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_create_with_collation(t: Testing, phase: Runner.Phase):
    with t.run(phase):
        t.source["db_1"].create_collection("coll_1", collation={"locale": "en_US"})

    t.compare_all()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_create_diff_uuid(t: Testing, phase: Runner.Phase):
    with t.run(phase):
        t.source["db_1"].create_collection("coll_1")

    t.compare_all()

    source_info = next(t.source["db_1"].list_collections(filter={"name": "coll_1"}))
    target_info = next(t.target["db_1"].list_collections(filter={"name": "coll_1"}))
    assert source_info["name"] == "coll_1" == target_info["name"]

    if source_info["info"]["uuid"] == target_info["info"]["uuid"]:
        # pcsm does not use applyOps. no possible to preserveUUID
        pytest.xfail("colllection UUID should not be equal")


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_create_clustered(t: Testing, phase: Runner.Phase):
    with t.run(phase):
        t.source["db_1"].create_collection(
            "coll_1",
            clusteredIndex={"key": {"_id": 1}, "unique": True},
        )

    t.compare_all()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_create_clustered_ttl_ignored(t: Testing, phase: Runner.Phase):
    with t.run(phase):
        t.source["db_1"].create_collection(
            "coll_1",
            clusteredIndex={"key": {"_id": 1}, "unique": True},
            expireAfterSeconds=1,
        )

    source_options = t.source["db_1"]["coll_1"].options()
    target_options = t.target["db_1"]["coll_1"].options()

    assert source_options["clusteredIndex"] == target_options["clusteredIndex"]
    assert source_options["expireAfterSeconds"] == 1
    assert "expireAfterSeconds" not in target_options


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_create_capped(t: Testing, phase: Runner.Phase):
    with t.run(phase):
        t.source["db_1"].create_collection("coll_1", capped=True, size=54321, max=12345)
        t.source["db_1"]["coll_1"].insert_many({"i": i} for i in range(10))

    t.compare_all()


def test_capped_preserves_insertion_order(t: Testing):
    """Verify documents replicated via change stream into a capped collection
    preserve their $natural insertion order on the target."""
    t.source["db_1"].create_collection("coll_1", capped=True, size=10_000_000)

    with t.run(Runner.Phase.APPLY):
        for batch in range(20):
            t.source["db_1"]["coll_1"].insert_many(
                [{"seq": batch * 100 + i, "pad": "x" * 100} for i in range(100)]
            )

    t.compare_all(sort=[("$natural", pymongo.ASCENDING)])


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_create_view(t: Testing, phase: Runner.Phase):
    t.source["db_1"]["coll_1"].insert_many([{"i": i} for i in range(-3, 3)])
    t.target["db_1"]["coll_1"].insert_many([{"i": i} for i in range(-3, 3)])

    with t.run(phase, options={"ns_collision_resolution": "dropColls"}):
        t.source["db_1"].create_collection(
            "view_1",
            viewOn="coll_1",
            pipeline=[{"$match": {"i": {"$gte": 0}}}],
        )

    t.compare_all()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_create_view_with_collation(t: Testing, phase: Runner.Phase):
    t.source["db_1"]["coll_1"].insert_many([{"i": i} for i in range(-3, 3)])
    t.source["db_1"]["coll_1"].insert_many([{"i": i} for i in range(-3, 3)])

    with t.run(phase):
        t.source["db_1"].create_collection(
            "view_1",
            viewOn="coll_1",
            pipeline=[{"$match": {"i": {"$gte": 0}}}],
            collation={"locale": "en_US"},
        )

    t.compare_all()


@pytest.mark.timeout(40)
@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_create_timeseries_ignored(t: Testing, phase: Runner.Phase):
    with t.run(phase):
        t.source["db_1"].create_collection(
            "coll_1",
            timeseries={"timeField": "ts", "metaField": "meta"},
        )
        t.source["db_1"]["coll_1"].insert_many(
            {"ts": datetime.now(), "meta": {"i": i}} for i in range(10)
        )

    assert t.target["db_1"].list_collection_names() == []


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_create_with_storage_options(t: Testing, phase: Runner.Phase):
    with t.run(phase):
        options = {
            "storageEngine": {"wiredTiger": {"configString": "block_compressor=snappy"}},
            "indexOptionDefaults": {
                "storageEngine": {"wiredTiger": {"configString": "block_compressor=zlib"}},
            },
        }
        t.source["db_1"].create_collection("coll_1", **options)
        assert t.source["db_1"]["coll_1"].options() == options

    t.compare_all()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_create_with_pre_post_images(t: Testing, phase: Runner.Phase):
    with t.run(phase):
        options = {
            "changeStreamPreAndPostImages": {"enabled": True},
        }
        t.source["db_1"].create_collection("coll_1", **options)
        assert t.source["db_1"]["coll_1"].options() == options

    t.compare_all()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_create_with_validation(t: Testing, phase: Runner.Phase):
    create_options = {
        "validator": {
            "$jsonSchema": {
                "bsonType": "object",
                "required": ["name"],
                "properties": {"name": {"bsonType": "string", "description": "must be a string"}},
            }
        },
        "validationLevel": "moderate",
        "validationAction": "warn",
    }

    with t.run(phase):
        t.source["db_1"].create_collection("coll_1", **create_options)
        assert t.source["db_1"]["coll_1"].options() == create_options

    t.compare_all()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_drop_collection(t: Testing, phase: Runner.Phase):
    ensure_collection(t.source, "db_1", "coll_1")

    with t.run(phase):
        t.source["db_1"].drop_collection("coll_1")

    assert "coll_1" not in t.target["db_1"].list_collection_names()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_drop_capped_collection(t: Testing, phase: Runner.Phase):
    t.source["db_1"].create_collection("coll_1", capped=True, size=54321, max=12345)
    t.source["db_1"]["coll_1"].insert_many({"i": i} for i in range(10))

    with t.run(phase):
        t.source["db_1"].drop_collection("coll_1")

    assert "coll_1" not in t.target["db_1"].list_collection_names()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_drop_view(t: Testing, phase: Runner.Phase):
    ensure_collection(t.source, "db_1", "coll_1")
    ensure_collection(
        t.source,
        "db_1",
        "view_1",
        viewOn="coll_1",
        pipeline=[{"$match": {"i": {"$gt": 3}}}],
    )

    with t.run(phase):
        t.source["db_1"].drop_collection("view_1")

    assert "view_1" not in t.target["db_1"].list_collection_names()
    assert "coll_1" in t.target["db_1"].list_collection_names()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_drop_view_source_collection(t: Testing, phase: Runner.Phase):
    ensure_collection(t.source, "db_1", "coll_1")
    ensure_collection(
        t.source,
        "db_1",
        "view_1",
        viewOn="coll_1",
        pipeline=[{"$match": {"i": {"$gt": 3}}}],
    )

    with t.run(phase):
        t.source["db_1"].drop_collection("coll_1")

    assert "view_1" in t.target["db_1"].list_collection_names()
    assert "coll_1" not in t.target["db_1"].list_collection_names()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_drop_database(t: Testing, phase: Runner.Phase):
    with t.run(phase):
        t.source["db_1"].create_collection("coll_1")
        t.source["db_1"].create_collection(
            "view_1",
            viewOn="coll_1",
            pipeline=[{"$match": {"i": {"$gte": 0}}}],
        )
        t.source.drop_database("db_1")

    if phase == Runner.Phase.CLONE:
        # clone started after view has been dropped
        assert t.target["db_1"].list_collection_names() == []
    else:
        # The post-clone database drop removes system.views too.
        assert t.target["db_1"].list_collection_names() == []


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_modify_clustered_ttl_ignored(t: Testing, phase: Runner.Phase):
    t.source["db_1"].create_collection(
        "coll_1",
        clusteredIndex={"key": {"_id": 1}, "unique": True},
        expireAfterSeconds=123,
    )

    expected_index_options = {"name": "_id_", "key": {"_id": 1}, "unique": True, "v": 2}
    assert t.source["db_1"]["coll_1"].options() == {
        "clusteredIndex": expected_index_options,
        "expireAfterSeconds": 123,
    }

    with t.run(phase):
        t.source["db_1"].command({"collMod": "coll_1", "expireAfterSeconds": 444})

    assert t.source["db_1"]["coll_1"].options() == {
        "clusteredIndex": expected_index_options,
        "expireAfterSeconds": 444,
    }
    assert t.target["db_1"]["coll_1"].options() == {"clusteredIndex": expected_index_options}


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_modify_capped_size(t: Testing, phase: Runner.Phase):
    ensure_collection(t.source, "db_1", "coll_1", capped=True, size=1111, max=222)
    ensure_collection(t.source, "db_1", "coll_2", capped=True, size=1111, max=222)
    ensure_collection(t.source, "db_1", "coll_3", capped=True, size=1111, max=222)

    with t.run(phase):
        t.source["db_1"].command({"collMod": "coll_1", "cappedSize": 3333, "cappedMax": 444})
        t.source["db_1"].command({"collMod": "coll_2", "cappedSize": 3333})
        t.source["db_1"].command({"collMod": "coll_3", "cappedMax": 444})

    t.compare_all()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_modify_view(t: Testing, phase: Runner.Phase):
    create_options = {
        "viewOn": "coll_1",
        "pipeline": [{"$match": {"i": {"$gte": 0}}}],
    }
    t.source["db_1"].create_collection("view_1", **create_options)

    options = t.source["db_1"]["view_1"].options()
    assert options == create_options

    with t.run(phase):
        modify_options = {
            "viewOn": "coll_2",
            "pipeline": [{"$match": {"j": {"$gte": 0}}}],
        }

        t.source["db_1"].command({"collMod": "view_1", **modify_options})
        assert t.source["db_1"]["view_1"].options() == modify_options

    t.compare_all()


@pytest.mark.timeout(40)
@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_modify_timeseries_options_ignored(t: Testing, phase: Runner.Phase):
    t.source["db_1"].create_collection(
        "coll_1",
        timeseries={"timeField": "ts", "metaField": "meta", "granularity": "seconds"},
    )

    with t.run(phase):
        t.source["db_1"].command({"collMod": "coll_1", "expireAfterSeconds": 123})

    assert "db_1" not in t.target.list_database_names()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_modify_pre_post_images_set(t: Testing, phase: Runner.Phase):
    t.source["db_1"].create_collection("coll_1")

    with t.run(phase):
        t.source["db_1"].command(
            {
                "collMod": "coll_1",
                "changeStreamPreAndPostImages": {"enabled": True},
            }
        )

        options = t.source["db_1"]["coll_1"].options()
        assert options["changeStreamPreAndPostImages"] == {"enabled": True}

    t.compare_all()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_modify_pre_post_images_unset(t: Testing, phase: Runner.Phase):
    t.source["db_1"].create_collection("coll_1", changeStreamPreAndPostImages={"enabled": True})

    with t.run(phase):
        t.source["db_1"].command(
            {
                "collMod": "coll_1",
                "changeStreamPreAndPostImages": {"enabled": False},
            }
        )

        options = t.source["db_1"]["coll_1"].options()
        assert "changeStreamPreAndPostImages" not in options

    t.compare_all()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_modify_validation_set(t: Testing, phase: Runner.Phase):
    t.source["db_1"].create_collection("coll_1")

    validator = {
        "$jsonSchema": {
            "bsonType": "object",
            "required": ["name"],
            "properties": {"name": {"bsonType": "string", "description": "must be a string"}},
        }
    }

    with t.run(phase):
        t.source["db_1"].command({"collMod": "coll_1", "validator": validator})
        assert t.source["db_1"]["coll_1"].options() == {
            "validator": validator,
            "validationLevel": "strict",  # default
            "validationAction": "error",  # default
        }

    t.compare_all()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_modify_validation_unset(t: Testing, phase: Runner.Phase):
    create_options = {
        "validator": {
            "$jsonSchema": {
                "bsonType": "object",
                "required": ["name"],
                "properties": {"name": {"bsonType": "string", "description": "must be a string"}},
            }
        },
        "validationLevel": "strict",
        "validationAction": "error",
    }

    t.source["db_1"].create_collection("coll_1", **create_options)
    assert t.source["db_1"]["coll_1"].options() == create_options

    with t.run(phase):
        t.source["db_1"].command({"collMod": "coll_1", "validator": {}})

        modified_options = create_options.copy()
        del modified_options["validator"]
        assert t.source["db_1"]["coll_1"].options() == modified_options

    t.compare_all()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_modify_capped_size_with_validation(t: Testing, phase: Runner.Phase):
    ensure_collection(t.source, "db_1", "coll_1", capped=True, size=1111)

    with t.run(phase):
        t.source["db_1"].command(
            {
                "collMod": "coll_1",
                "cappedSize": 3333,
                "validator": {
                    "$jsonSchema": {
                        "bsonType": "object",
                        "required": ["name"],
                        "properties": {
                            "name": {"bsonType": "string", "description": "must be a string"}
                        },
                    }
                },
            }
        )

    t.compare_all()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_modify_clustered_ttl_with_validation(t: Testing, phase: Runner.Phase):
    validator = {
        "$jsonSchema": {
            "bsonType": "object",
            "required": ["name"],
            "properties": {"name": {"bsonType": "string", "description": "must be a string"}},
        }
    }

    expected_index_options = {"name": "_id_", "key": {"_id": 1}, "unique": True, "v": 2}

    with t.run(phase):
        t.source["db_1"].create_collection(
            "coll_1",
            clusteredIndex={"key": {"_id": 1}, "unique": True},
            expireAfterSeconds=123,
        )
        assert t.source["db_1"]["coll_1"].options() == {
            "clusteredIndex": expected_index_options,
            "expireAfterSeconds": 123,
        }

        t.source["db_1"].command(
            {
                "collMod": "coll_1",
                "expireAfterSeconds": 444,
                "validator": validator,
            }
        )

    assert t.source["db_1"]["coll_1"].options() == {
        "clusteredIndex": expected_index_options,
        "expireAfterSeconds": 444,
        "validator": validator,
        "validationLevel": "strict",
        "validationAction": "error",
    }
    assert t.target["db_1"]["coll_1"].options() == {
        "clusteredIndex": expected_index_options,
        "validator": validator,
        "validationLevel": "strict",
        "validationAction": "error",
    }


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_modify_pre_post_images_with_validation(t: Testing, phase: Runner.Phase):
    validator = {
        "$jsonSchema": {
            "bsonType": "object",
            "required": ["name"],
            "properties": {"name": {"bsonType": "string", "description": "must be a string"}},
        }
    }

    with t.run(phase):
        t.source["db_1"].create_collection("coll_1")
        t.source["db_1"].command(
            {
                "collMod": "coll_1",
                "changeStreamPreAndPostImages": {"enabled": True},
                "validator": validator,
            }
        )

        assert t.source["db_1"]["coll_1"].options() == {
            "changeStreamPreAndPostImages": {"enabled": True},
            "validator": validator,
            "validationLevel": "strict",
            "validationAction": "error",
        }

    t.compare_all()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_rename(t: Testing, phase: Runner.Phase):
    with t.run(phase):
        t.source["db_1"].create_collection("coll_1")
        t.source["db_1"]["coll_1"].rename("coll_2")

    t.compare_all()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_rename_created(t: Testing, phase: Runner.Phase):
    t.source["db_1"].create_collection("coll_1")

    with t.run(phase):
        t.source["db_1"]["coll_1"].rename("coll_2")

    t.compare_all()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_rename_with_drop_target(t: Testing, phase: Runner.Phase):
    t.source["db_1"].create_collection("coll_1")
    t.source["db_1"].create_collection("coll_2")
    t.source["db_1"].create_collection("target_coll_1")

    with t.run(phase):
        t.source["db_1"]["coll_1"].rename("target_coll_1", dropTarget=True)
        t.source["db_1"]["coll_2"].rename("target_coll_2", dropTarget=True)

    t.compare_all()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_pcsm_120_capped_size_overflow(t: Testing, phase: Runner.Phase):
    with t.run(phase):
        t.source["db_1"].create_collection("coll_1", capped=True, size=2147483648, max=2147483647)

    t.compare_all()


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_pcsm_109_rename_complex(t: Testing, phase: Runner.Phase):
    payload = random.randbytes(1000)
    for i in range(10):
        t.source["db_1"][f"coll_{i}"].insert_many({"payload": payload} for _ in range(1000))

    with t.run(phase):
        for ns in testing.list_all_namespaces(t.source):
            t.source.admin.command({"renameCollection": ns, "to": ns + "_renamed"})
        for ns in testing.list_all_namespaces(t.source):
            db, coll = ns.split(".", 1)
            t.source[db][coll].insert_many({"payload": payload} for _ in range(500))

        for ns in testing.list_all_namespaces(t.source):
            t.source.admin.command({"renameCollection": ns, "to": ns + "_again"})
        for ns in testing.list_all_namespaces(t.source):
            db, coll = ns.split(".", 1)
            t.source[db][coll].insert_many({"payload": payload} for _ in range(500))

    t.compare_all()


@pytest.mark.timeout(30)
def test_pcsm_110_rename_during_clone_and_repl(t: Testing):
    payload = random.randbytes(1000)
    for i in range(10):
        t.source["db_1"][f"coll_{i}"].insert_many({"payload": payload} for _ in range(500))

    with t.run(phase=Runner.Phase.MANUAL) as r:
        r.start()
        r.wait_for_state(PCSM.State.RUNNING)

        time.sleep(1)  # allow time for the initial clone to start; not a readiness check

        for ns in testing.list_all_namespaces(t.source):
            t.source.admin.command({"renameCollection": ns, "to": ns + "_renamed"})
        for ns in testing.list_all_namespaces(t.source):
            db, coll = ns.split(".", 1)
            t.source[db][coll].insert_many({"payload": payload} for _ in range(500))

        for ns in testing.list_all_namespaces(t.source):
            t.source.admin.command({"renameCollection": ns, "to": ns + "_again"})
        for ns in testing.list_all_namespaces(t.source):
            db, coll = ns.split(".", 1)
            t.source[db][coll].insert_many({"payload": payload} for _ in range(500))

        r.wait_for_clone_completed()

        for ns in testing.list_all_namespaces(t.source):
            t.source.admin.command({"renameCollection": ns, "to": ns + "_+1"})
        for ns in testing.list_all_namespaces(t.source):
            db, coll = ns.split(".", 1)
            t.source[db][coll].insert_many({"payload": payload} for _ in range(500))

        for ns in testing.list_all_namespaces(t.source):
            t.source.admin.command({"renameCollection": ns, "to": ns[:-1] + "2"})
        for ns in testing.list_all_namespaces(t.source):
            db, coll = ns.split(".", 1)
            t.source[db][coll].insert_many({"payload": payload} for _ in range(500))

    t.compare_all()


def test_clone_with_nan_id_document(t: Testing):
    t.source["db_1"]["coll_1"].insert_one({"_id": float("nan"), "i": 100})
    t.source["db_1"]["coll_1"].insert_many(
        [{"_id": random.uniform(1e5, 1e10), "i": i} for i in range(50)]
    )

    with t.run(phase=Runner.Phase.MANUAL) as r:
        r.start()
        r.wait_for_clone_completed()

    sourceDocCount = t.source["db_1"]["coll_1"].count_documents({})
    targetDocCount = t.target["db_1"]["coll_1"].count_documents({})
    assert sourceDocCount == targetDocCount


def test_clone_with_nan_id_document_multi_id_types(t: Testing):
    t.source["db_1"]["coll_1"].insert_one({"_id": Decimal128("NaN"), "i": 200})
    t.source["db_1"]["coll_1"].insert_many(
        [{"_id": random.uniform(1e5, 1e10), "i": i} for i in range(50)]
    )
    t.source["db_1"]["coll_1"].insert_many(
        [{"_id": Decimal128(str(random.uniform(1e5, 1e10))), "i": i} for i in range(50)]
    )
    t.source["db_1"]["coll_1"].insert_many(
        [{"_id": str(random.uniform(1e5, 1e10)), "i": i} for i in range(50)]
    )

    with t.run(phase=Runner.Phase.MANUAL) as r:
        r.start()
        r.wait_for_clone_completed()

    sourceDocCount = t.source["db_1"]["coll_1"].count_documents({})
    targetDocCount = t.target["db_1"]["coll_1"].count_documents({})
    assert sourceDocCount == targetDocCount


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_create_view_with_namespace_mapping(t: Testing, phase: Runner.Phase):
    ns_mapping = {"db_1": "dst_1"}
    t.source["db_1"]["coll_1"].insert_many([{"i": i} for i in range(-3, 3)])
    # The target database named like the source one is out of scope and must stay as it is.
    t.target["db_1"]["coll_1"].insert_many([{"_id": i, "decoy": True} for i in range(3)])
    decoy = testing.database_contents(t.target, "db_1")

    with t.run(phase, options={"namespace_mapping": ns_mapping}):
        t.source["db_1"].create_collection(
            "view_1",
            viewOn="coll_1",
            pipeline=[{"$match": {"i": {"$gte": 0}}}],
        )

    t.compare_all(db_map=ns_mapping, decoys={"db_1"})
    assert testing.database_contents(t.target, "db_1") == decoy


@pytest.mark.parametrize("resolution", ["failDbs", "failColls"])
@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_rename_with_namespace_mapping(t: Testing, phase: Runner.Phase, resolution: str):
    ns_mapping = {"db_1": "dst_1"}
    # The decoy holds every name a rename touches, so a rename sent to the source-named
    # target database would move or overwrite one of its collections.
    for coll in ("coll_1", "coll_2", "coll_3", "target_coll_3"):
        t.target["db_1"][coll].insert_one({"_id": f"decoy_{coll}"})
    decoy = testing.database_contents(t.target, "db_1")

    options = {"namespace_mapping": ns_mapping, "ns_collision_resolution": resolution}
    with t.run(phase, options=options):
        t.source["db_1"]["coll_1"].insert_one({"_id": 1})
        t.source["db_1"]["coll_3"].insert_one({"_id": 3})
        t.source["db_1"]["target_coll_3"].insert_one({"_id": "overwritten"})
        t.source["db_1"]["coll_1"].rename("coll_2")
        t.source["db_1"]["coll_3"].rename("target_coll_3", dropTarget=True)

    assert set(testing.list_collections(t.target, "dst_1")) == {"coll_2", "target_coll_3"}
    t.compare_all(db_map=ns_mapping, decoys={"db_1"})
    assert testing.database_contents(t.target, "db_1") == decoy


@pytest.mark.parametrize("resolution", ["failDbs", "failColls"])
@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_drop_database_with_namespace_mapping(t: Testing, phase: Runner.Phase, resolution: str):
    ns_mapping = {"db_1": "dst_1"}
    # A dropDatabase sent to the source-named target database would remove the decoy.
    t.target["db_1"]["coll_1"].insert_one({"_id": "decoy"})
    decoy = testing.database_contents(t.target, "db_1")

    # In the CLONE phase the source drop is made before the migration starts: the case then
    # proves the clone neither copies the dropped database nor touches the decoy, not that
    # a replicated drop addresses dst_1.
    options = {"namespace_mapping": ns_mapping, "ns_collision_resolution": resolution}
    with t.run(phase, options=options):
        t.source["db_2"]["coll_1"].insert_one({"_id": 1})  # not mapped, not dropped
        t.source["db_1"]["coll_1"].insert_one({"_id": 1})
        t.source["db_1"].create_collection(
            "view_1",
            viewOn="coll_1",
            pipeline=[{"$match": {"i": {"$gte": 0}}}],
        )
        if phase == Runner.Phase.APPLY:
            # The migration must have written into dst_1 for the drop to remove something.
            t.wait_target_count("dst_1", "coll_1", 1)
        t.source.drop_database("db_1")

    if resolution == "failColls":
        # failColls never sends dropDatabase: the migration's collection and view in dst_1 are
        # dropped by their guards, and a system.views the view left keeps dst_1 listed
        # (pcsm/README.md, "Source `dropDatabase` and disownment").
        assert list(testing.list_collections(t.target, "dst_1")) == []
        leftover = {"dst_1"} & set(t.target.list_database_names())
        t.compare_all(db_map=ns_mapping, decoys={"db_1"} | leftover)
    else:
        # Only db_2 is left on the source: the target holds it and the decoy, and dst_1 is
        # gone together with its system.views.
        t.compare_all(db_map=ns_mapping, decoys={"db_1"})
        assert "dst_1" not in t.target.list_database_names()
    assert testing.database_contents(t.target, "db_1") == decoy
