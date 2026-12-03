"""Namespace collision policy through the HTTP API and replicated data."""

import pytest
import testing
from testing import Testing

from pcsm import PCSM, PCSMServerError, Runner


def test_collision_default_fails_before_clone_and_allows_fresh_start(t: Testing):
    t.source["shop"]["orders"].insert_one({"_id": 1, "value": "source"})
    foreign = {"_id": 1, "value": "foreign"}
    t.target["shop"]["orders"].insert_one(foreign)
    r = t.run(Runner.Phase.MANUAL, wait_timeout=30)

    r.start()
    r.wait_for_state(PCSM.State.FAILED)
    code, status = t.pcsm.raw_status()
    assert code == 200, status
    assert status["state"] == PCSM.State.FAILED, status
    assert "namespace collision" in status["error"] and "shop" in status["error"], status
    assert status["nsCollisionResolution"] == "fail", status
    assert list(t.target["shop"]["orders"].find()) == [foreign]

    t.target.drop_database("shop")
    assert t.pcsm.start()["ok"]
    r.wait_for_initial_sync()
    r.finalize()
    t.compare_all()


def test_collision_drop_dbs_removes_foreign_collection(t: Testing):
    t.source["shop"]["orders"].insert_one({"_id": 1})
    t.target["shop"]["foreign"].insert_one({"_id": "foreign"})

    with t.run(Runner.Phase.CLONE, options={"ns_collision_resolution": "dropDbs"}):
        pass

    t.compare_all()
    assert "foreign" not in t.target["shop"].list_collection_names()


def test_collision_drop_colls_replaces_selected_and_preserves_foreign_collection(t: Testing):
    t.source["shop"]["orders"].insert_one({"_id": 1, "value": "source"})
    t.target["shop"]["orders"].insert_one({"_id": "obsolete"})
    foreign = {"_id": "foreign"}
    t.target["shop"]["foreign"].insert_one(foreign)

    with t.run(
        Runner.Phase.APPLY,
        options={"ns_collision_resolution": "dropColls", "include_namespaces": ["shop.orders"]},
    ) as r:
        r.wait_for_initial_sync()
        t.source["shop"]["orders"].insert_one({"_id": "marker"})
        t.wait_target_count("shop", "orders", 2)
        assert t.target["shop"]["orders"].find_one({"_id": "marker"}) == {"_id": "marker"}
        assert list(t.target["shop"]["foreign"].find()) == [foreign]
        testing.compare_namespace(t.source, t.target, "shop", "orders")


@pytest.mark.parametrize("resolution", ["fail", "dropDbs"])
def test_collision_runtime_create_and_resume_from_failure(t: Testing, resolution: str):
    foreign = {"_id": 1, "value": "foreign"}
    t.target["shop"]["orders"].insert_one(foreign)
    r = t.run(
        Runner.Phase.MANUAL,
        wait_timeout=30,
        options={"ns_collision_resolution": resolution},
    )
    r.start()
    r.wait_for_initial_sync()

    t.source["shop"]["orders"].insert_one({"_id": 1, "value": "source"})
    if resolution == "fail":
        r.wait_for_state(PCSM.State.FAILED)
        _, status = t.pcsm.raw_status()
        assert status["state"] == PCSM.State.FAILED, status
        assert "namespace collision" in status["error"] and "shop" in status["error"], status
        assert list(t.target["shop"]["orders"].find()) == [foreign]
        t.target.drop_database("shop")
        assert t.pcsm.resume(from_failure=True)["ok"]

    r.wait_for_state(PCSM.State.RUNNING)
    r.wait_for_current_optime()
    r.finalize()
    t.compare_all()


def test_collision_runtime_rename_without_selected_create_fails(t: Testing):
    t.source["shop"]["audit"].insert_one({"_id": 0})
    foreign = {"_id": 1, "value": "foreign"}
    t.target["shop"]["orders"].insert_one(foreign)
    r = t.run(
        Runner.Phase.MANUAL,
        wait_timeout=30,
        options={"include_namespaces": ["shop.orders"]},
    )
    r.start()
    r.wait_for_initial_sync()

    t.source["shop"]["audit"].rename("orders")
    t.source["shop"]["orders"].insert_one({"_id": 1, "value": "source"})
    r.wait_for_state(PCSM.State.FAILED)
    _, status = t.pcsm.raw_status()
    assert status["state"] == PCSM.State.FAILED, status
    assert "namespace collision" in status["error"] and "shop" in status["error"], status
    assert list(t.target["shop"]["orders"].find()) == [foreign]

    # The clone finished, so only resume --from-failure recovers the run. The
    # document renamed in from the excluded name is not replicated (rename
    # filtering is unchanged), so the namespaces are not compared.
    t.target.drop_database("shop")
    assert t.pcsm.resume(from_failure=True)["ok"]
    r.wait_for_state(PCSM.State.RUNNING)
    r.finalize()
    assert t.target["shop"]["orders"].find_one({"_id": 1}) == {"_id": 1, "value": "source"}


@pytest.mark.parametrize("resolution", ["fail", "dropDbs"])
def test_collision_recorded_database_drop_removes_sentinel_and_allows_recreation(
    t: Testing, resolution: str
):
    t.source["shop"]["orders"].insert_one({"_id": "old"})
    t.source["control"].create_collection("marker")
    with t.run(
        Runner.Phase.APPLY,
        options={
            "include_namespaces": ["shop.orders", "control.marker"],
            "ns_collision_resolution": resolution,
        },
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


def test_collision_unrecorded_database_drop_preserves_sentinel_after_marker(t: Testing):
    t.source["shop"]["audit"].insert_one({"_id": "excluded"})
    t.source["control"].create_collection("marker")
    foreign = {"_id": "foreign"}
    t.target["shop"]["sentinel"].insert_one(foreign)

    with t.run(
        Runner.Phase.APPLY,
        options={"include_namespaces": ["shop", "control.marker"]},
    ) as r:
        r.wait_for_initial_sync()
        t.source.drop_database("shop")
        t.source["control"]["marker"].insert_one({"_id": "after-drop"})
        t.wait_target_count("control", "marker", 1)
        assert t.target["control"]["marker"].find_one({"_id": "after-drop"}) is not None
        assert list(t.target["shop"]["sentinel"].find()) == [foreign]


@pytest.mark.parametrize("resolution", ["fail", "dropDbs", "dropColls"])
def test_mapping_collision_at_start_fails_before_any_write(t: Testing, resolution: str):
    """Two selected source databases resolving to one target database fail the run before
    the clone, under every collision resolution, without a command to the target."""
    t.source["shop"]["orders"].insert_one({"_id": 1, "value": "shop"})
    t.source["store"]["orders"].insert_one({"_id": 1, "value": "store"})
    # A mapping collision is decided before the occupied target database is looked at:
    # it is not reported as a namespace collision and dropDbs does not drop it.
    t.target["store"]["orders"].insert_one({"_id": 1, "value": "foreign"})
    foreign = testing.database_contents(t.target, "store")
    r = t.run(
        Runner.Phase.MANUAL,
        wait_timeout=30,
        options={"namespace_mapping": {"shop": "store"}, "ns_collision_resolution": resolution},
    )

    r.start()
    r.wait_for_state(PCSM.State.FAILED)
    code, status = t.pcsm.raw_status()
    assert code == 200, status
    assert status["state"] == PCSM.State.FAILED, status
    assert "mapping collision" in status["error"], status
    assert "shop" in status["error"] and "store" in status["error"], status
    assert status["namespaceMapping"] == {"shop": "store"}, status
    assert status["nsCollisionResolution"] == resolution, status
    assert set(testing.list_databases(t.target)) == {"store"}
    assert testing.database_contents(t.target, "store") == foreign

    # The clone never started, so a new start that separates the two source databases is
    # accepted. The target database "store" is then used for source "shop" only.
    separated = {"shop": "store", "store": "depot"}
    t.target.drop_database("store")
    assert t.pcsm.start(namespace_mapping=separated, ns_collision_resolution=resolution)["ok"]
    r.wait_for_initial_sync()
    r.finalize()
    t.compare_all(db_map=separated)


# The run ends failed for good: it cannot be resumed and a new start is refused. It runs on
# its own server, so the session server never sees it.
@pytest.mark.parametrize("managed_pcsm_args", [[]], indirect=True, ids=["own-server"])
@pytest.mark.parametrize("resolution", ["fail", "dropDbs", "dropColls"])
def test_mapping_collision_during_replication_fails_and_cannot_resume(
    t: Testing,
    managed_pcsm_args,
    resolution: str,
):
    """A source database created during replication that resolves to a target database
    used for another source database fails the run at that event and on every resume."""
    owner = {"_id": 1, "value": "shop"}
    t.source["shop"]["orders"].insert_one(owner)
    r = t.run(
        Runner.Phase.MANUAL,
        wait_timeout=30,
        options={"namespace_mapping": {"shop": "store"}, "ns_collision_resolution": resolution},
    )
    r.start()
    r.wait_for_initial_sync()
    assert list(t.target["store"]["orders"].find()) == [owner]
    owned = testing.database_contents(t.target, "store")

    # Same collection and _id as the owner's document: a write for source "store" would
    # replace it, and dropDbs or dropColls would drop it.
    t.source["store"]["orders"].insert_one({"_id": 1, "value": "store"})

    def assert_failed_with_owner_data_intact():
        r.wait_for_state(PCSM.State.FAILED)
        _, status = t.pcsm.raw_status()
        assert status["state"] == PCSM.State.FAILED, status
        assert "mapping collision" in status["error"], status
        assert "shop" in status["error"] and "store" in status["error"], status
        assert status["namespaceMapping"] == {"shop": "store"}, status
        assert set(testing.list_databases(t.target)) == {"store"}
        assert testing.database_contents(t.target, "store") == owned

    assert_failed_with_owner_data_intact()

    # Resuming replays the same event and fails the same way.
    assert t.pcsm.resume(from_failure=True)["ok"]
    assert_failed_with_owner_data_intact()

    # The clone finished, so a new start is refused too: the run is over.
    with pytest.raises(PCSMServerError):
        t.pcsm.start()
