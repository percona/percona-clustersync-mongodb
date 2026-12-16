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
    assert status["nsCollisionResolution"] == "failDbs", status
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


@pytest.mark.parametrize("resolution", ["failDbs", "dropDbs"])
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
    if resolution == "failDbs":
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


# The migration ends failed after its clone finished, which requires a full reset:
# it runs on a server of its own, stopped afterwards.
@pytest.mark.parametrize("managed_pcsm_args", [[]], indirect=True)
def test_collision_runtime_rename_into_scope_fails(t: Testing, managed_pcsm_args):  # noqa: ARG001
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
    assert "shop.audit" in status["error"] and "into its scope" in status["error"], status
    assert list(t.target["shop"]["orders"].find()) == [foreign]

    # The document renamed in from the excluded name was never copied. Resuming
    # replays the same rename and fails again: recovery requires a new migration.
    assert t.pcsm.resume(from_failure=True)["ok"]
    r.wait_for_state(PCSM.State.FAILED)
    _, status = t.pcsm.raw_status()
    assert "into its scope" in status["error"], status
    assert list(t.target["shop"]["orders"].find()) == [foreign]


@pytest.mark.parametrize("resolution", ["failDbs", "dropDbs"])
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


@pytest.mark.parametrize("resolution", ["failDbs", "failColls", "dropDbs", "dropColls"])
def test_mapping_collision_at_start_fails_before_any_write(t: Testing, resolution: str):
    """Two selected source databases resolving to one target database fail the migration
    before the clone, under every collision resolution, without a command to the target."""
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


# The failed migration cannot continue: resume replays the mapping collision, and
# a new start requires a full reset. Its separate server isolates the session server.
@pytest.mark.parametrize("managed_pcsm_args", [[]], indirect=True, ids=["own-server"])
@pytest.mark.parametrize("resolution", ["failDbs", "failColls", "dropDbs", "dropColls"])
def test_mapping_collision_during_replication_fails_and_cannot_resume(
    t: Testing,
    managed_pcsm_args,
    resolution: str,
):
    """A source database created during change replication that resolves to a target
    database used for another source database is a first-use mapping collision: the
    migration fails, also on every resume, and the owner's data is untouched. Which event
    the migration refuses is pinned by the Go claimant case (pcsm/repl,
    competing_dml_*_existing_collection)."""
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

    # The clone finished, so a new start is refused until a full reset.
    with pytest.raises(PCSMServerError):
        t.pcsm.start()


def test_collision_out_under_exact_include_reaches_target(t: Testing):
    t.source["shop"]["src"].insert_many([{"_id": 1}, {"_id": 2}])
    t.source["shop"]["report"].insert_one({"_id": "stale"})

    with t.run(
        Runner.Phase.APPLY,
        options={"include_namespaces": ["shop.report"]},
    ) as r:
        r.wait_for_initial_sync()
        # $out builds its result in a server temporary collection, then
        # renames it onto shop.report. Under the failing resolutions the
        # temporary collection is in scope, so the rename stays inside it.
        list(t.source["shop"]["src"].aggregate([{"$out": "report"}]))
        t.wait_target_count("shop", "report", 2)

    testing.compare_namespace(t.source, t.target, "shop", "report")
    assert sorted(t.target["shop"].list_collection_names()) == ["report"]


@pytest.mark.parametrize("resolution", ["failDbs", "failColls", "dropDbs"])
def test_collision_rename_out_of_scope(t: Testing, resolution: str):
    t.source["shop"]["orders"].insert_one({"_id": 1})
    t.source["control"].create_collection("marker")

    with t.run(
        Runner.Phase.APPLY,
        options={
            "include_namespaces": ["shop.orders", "control.marker"],
            "ns_collision_resolution": resolution,
        },
    ) as r:
        r.wait_for_initial_sync()
        t.source["shop"]["orders"].rename("archive")
        t.source["control"]["marker"].insert_one({"_id": "after-rename"})
        t.wait_target_count("control", "marker", 1)

    if resolution in ("failDbs", "failColls"):
        # The migration drops its own copy and writes nothing at the rename's new name.
        assert t.target["shop"].list_collection_names() == []
    else:
        assert t.target["shop"].list_collection_names() == ["archive"]


def test_collision_fail_colls_reuses_database_next_to_foreign_collection(t: Testing):
    t.source["shop"]["orders"].insert_one({"_id": 1})
    foreign = {"_id": "foreign"}
    t.target["shop"]["foreign"].insert_one(foreign)

    with t.run(Runner.Phase.APPLY, options={"ns_collision_resolution": "failColls"}) as r:
        r.wait_for_initial_sync()
        t.source["shop"]["orders"].insert_one({"_id": 2})
        t.source["shop"]["created"].insert_one({"_id": 1})
        t.wait_target_count("shop", "created", 1)

    testing.compare_namespace(t.source, t.target, "shop", "orders")
    testing.compare_namespace(t.source, t.target, "shop", "created")
    assert list(t.target["shop"]["foreign"].find()) == [foreign]


def test_collision_fail_colls_same_name_fails_before_clone(t: Testing):
    t.source["shop"]["orders"].insert_one({"_id": 1, "value": "source"})
    t.source["shop"]["items"].insert_one({"_id": 1})
    foreign = {"_id": 1, "value": "foreign"}
    t.target["shop"]["orders"].insert_one(foreign)
    r = t.run(Runner.Phase.MANUAL, wait_timeout=30)

    assert t.pcsm.start(ns_collision_resolution="failColls")["ok"]
    r.wait_for_state(PCSM.State.FAILED)
    _, status = t.pcsm.raw_status()
    assert 'target collection "shop.orders" already exists' in status["error"], status
    assert list(t.target["shop"]["orders"].find()) == [foreign]
    assert t.target["shop"].list_collection_names() == ["orders"], "nothing is copied"

    t.target["shop"].drop_collection("orders")
    assert t.pcsm.start(ns_collision_resolution="failColls")["ok"]
    r.wait_for_initial_sync()
    r.finalize()
    t.compare_all()


def test_collision_fail_colls_runtime_create_onto_foreign_collection_fails(t: Testing):
    t.source["shop"]["orders"].insert_one({"_id": 1})
    foreign = {"_id": "foreign"}

    r = t.run(
        Runner.Phase.MANUAL,
        wait_timeout=30,
        options={"ns_collision_resolution": "failColls"},
    )
    r.start()
    r.wait_for_initial_sync()
    t.target["shop"]["late"].insert_one(foreign)
    t.source["shop"]["late"].insert_one({"_id": 1})
    r.wait_for_state(PCSM.State.FAILED)
    _, status = t.pcsm.raw_status()
    assert 'target collection "shop.late" already exists' in status["error"], status
    assert list(t.target["shop"]["late"].find()) == [foreign]

    # Recovery: remove the foreign collection, resume from the failure.
    t.target["shop"].drop_collection("late")
    assert t.pcsm.resume(from_failure=True)["ok"]
    r.wait_for_state(PCSM.State.RUNNING)
    r.finalize()
    t.compare_all()
