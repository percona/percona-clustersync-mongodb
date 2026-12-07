# pylint: disable=missing-docstring,redefined-outer-name
import pytest
import testing
from pymongo import MongoClient

from pcsm import Runner


def perform_with_options(
    source,
    target,
    pcsm,
    phase: Runner.Phase,
    include_ns=None,
    exclude_ns=None,
    ns_mapping: dict[str, str] | None = None,
):
    """Perform the PCSM operation with the given options."""
    pcsm_options = {}
    if include_ns:
        pcsm_options["include_namespaces"] = include_ns
    if exclude_ns:
        pcsm_options["exclude_namespaces"] = exclude_ns
    if ns_mapping:
        pcsm_options["namespace_mapping"] = ns_mapping

    return Runner(source, target, pcsm, phase, pcsm_options)


def check_if_target_is_subset(
    source: MongoClient,
    target: MongoClient,
    db_map: dict[str, str] | None = None,
    decoys: set[str] | None = None,
):
    """Check if the target MongoDB is a subset of the source MongoDB.

    db_map is the run's namespace mapping (source database -> target database): a target
    database is compared with the source database that resolves to it. decoys are
    target-only databases the run must leave alone; they are skipped here and their
    contents are asserted by the test.
    """
    resolved_dbs = testing.resolve_databases(testing.list_databases(source), db_map)
    target_dbs = set(testing.list_databases(target)) - set(decoys or ())
    assert set(target_dbs).issubset(resolved_dbs)

    for target_db in target_dbs:
        db = resolved_dbs[target_db]
        source_colls = set(testing.list_collections(source, db))
        target_colls = set(testing.list_collections(target, target_db))
        assert set(target_colls).issubset(source_colls)

        for coll in target_colls:
            testing.compare_namespace(source, target, db, coll, target_db=target_db)


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_create_collection_with_include_only(t: testing.Testing, phase: Runner.Phase):
    with perform_with_options(
        t.source,
        t.target,
        t.pcsm,
        phase,
        include_ns=["db_0.*", "db_1.coll_0", "db_1.coll_1", "db_2.coll_0", "db_2.coll_1"],
    ):
        for db in range(3):
            for coll in range(3):
                t.source["db_1"]["coll_1"].create_index({"i": 1})
                t.source.admin.command("shardCollection", f"db_{db}.coll_{coll}", key={"_id": 1})
                t.source[f"db_{db}"][f"coll_{coll}"].insert_one({})

    expected = {
        "db_0.coll_0",
        "db_0.coll_1",
        "db_0.coll_2",
        "db_1.coll_0",
        "db_1.coll_1",
        # "db_1.coll_2",
        "db_2.coll_0",
        "db_2.coll_1",
        # "db_2.coll_2",
    }

    assert expected == set(testing.list_all_namespaces(t.target))
    check_if_target_is_subset(t.source, t.target)


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_create_collection_with_exclude_only(t: testing.Testing, phase: Runner.Phase):
    with perform_with_options(
        t.source, t.target, t.pcsm, phase, exclude_ns=["db_0.*", "db_1.coll_0", "db_1.coll_1"]
    ):
        for db in range(3):
            for coll in range(3):
                t.source["db_1"]["coll_1"].create_index({"i": 1})
                t.source.admin.command("shardCollection", f"db_{db}.coll_{coll}", key={"_id": 1})
                t.source[f"db_{db}"][f"coll_{coll}"].insert_one({})

    expected = {
        # "db_0.coll_0",
        # "db_0.coll_1",
        # "db_0.coll_2",
        # "db_1.coll_0",
        # "db_1.coll_1",
        "db_1.coll_2",
        "db_2.coll_0",
        "db_2.coll_1",
        "db_2.coll_2",
    }

    assert expected == set(testing.list_all_namespaces(t.target))
    check_if_target_is_subset(t.source, t.target)


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_create_collection_with_both_include_exclude(t: testing.Testing, phase: Runner.Phase):
    with perform_with_options(
        t.source,
        t.target,
        t.pcsm,
        phase,
        include_ns=["db_0.*", "db_1.coll_0", "db_1.coll_1", "db_2.coll_0", "db_2.coll_1"],
        exclude_ns=["db_0.*", "db_1.coll_0", "db_3.coll_1"],
    ):
        for db in range(4):
            for coll in range(3):
                t.source["db_1"]["coll_1"].create_index({"i": 1})
                t.source.admin.command("shardCollection", f"db_{db}.coll_{coll}", key={"_id": 1})
                t.source[f"db_{db}"][f"coll_{coll}"].insert_one({})

    expected = {
        # "db_0.coll_0",
        # "db_0.coll_1",
        # "db_0.coll_2",
        # "db_1.coll_0",
        "db_1.coll_1",
        # "db_1.coll_2",
        "db_2.coll_0",
        "db_2.coll_1",
        # "db_2.coll_2",
        # "db_3.coll_0",
        # "db_3.coll_1",
        # "db_3.coll_2",
    }

    assert expected == set(testing.list_all_namespaces(t.target))
    check_if_target_is_subset(t.source, t.target)


@pytest.mark.parametrize("phase", [Runner.Phase.APPLY, Runner.Phase.CLONE])
def test_create_collection_with_include_and_namespace_mapping(
    t: testing.Testing, phase: Runner.Phase
):
    """The filter matches source names; selected collections land in the mapped database."""
    ns_mapping = {"db_0": "dst_0", "db_1": "dst_1"}

    # Target databases named like the mapped source databases are out of scope: the run
    # writes into dst_0 and dst_1 and must leave these alone.
    t.target["db_0"]["coll_0"].insert_one({"_id": "decoy"})
    t.target["db_1"]["coll_1"].insert_one({"_id": "decoy"})
    decoys = {db: testing.database_contents(t.target, db) for db in ("db_0", "db_1")}

    with perform_with_options(
        t.source,
        t.target,
        t.pcsm,
        phase,
        include_ns=["db_0.*", "db_1.coll_0", "db_1.coll_1", "db_2.coll_0", "db_2.coll_1"],
        ns_mapping=ns_mapping,
    ):
        for db in range(3):
            for coll in range(3):
                t.source["db_1"]["coll_1"].create_index({"i": 1})
                t.source.admin.command("shardCollection", f"db_{db}.coll_{coll}", key={"_id": 1})
                t.source[f"db_{db}"][f"coll_{coll}"].insert_one({})

    assert t.pcsm.status()["namespaceMapping"] == ns_mapping

    expected = {
        "db_0.coll_0",  # decoy
        "db_1.coll_1",  # decoy
        "dst_0.coll_0",
        "dst_0.coll_1",
        "dst_0.coll_2",
        "dst_1.coll_0",
        "dst_1.coll_1",
        # "dst_1.coll_2",
        "db_2.coll_0",  # db_2 is not mapped and keeps its name
        "db_2.coll_1",
        # "db_2.coll_2",
    }

    assert expected == set(testing.list_all_namespaces(t.target))
    check_if_target_is_subset(t.source, t.target, db_map=ns_mapping, decoys=set(decoys))
    # Every source collection is sharded: the target shards them under the mapped names
    # only, and nothing under a decoy's name.
    for db in ("dst_0", "dst_1", "db_2"):
        assert testing.sharded_namespaces(t.target, db) == {
            ns for ns in expected if ns.startswith(f"{db}.")
        }
    for db in decoys:
        assert testing.sharded_namespaces(t.target, db) == set()
    for db, contents in decoys.items():
        assert testing.database_contents(t.target, db) == contents, db
