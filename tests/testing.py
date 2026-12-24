# pylint: disable=missing-docstring,redefined-outer-name
import contextlib
import hashlib
import re
import time
from collections.abc import Callable

import bson
from pymongo import ASCENDING, MongoClient
from pymongo.collection import Collection
from pymongo.errors import PyMongoError

from pcsm import PCSM, Runner


class Testing:
    __test__ = False

    def __init__(self, source: MongoClient, target: MongoClient, pcsm: PCSM):
        self.source: MongoClient = source
        self.target: MongoClient = target
        self.pcsm: PCSM = pcsm

    def run(self, phase: Runner.Phase, wait_timeout=None, options=None):
        """Perform the PCSM operation for the given phase."""
        return Runner(
            self.source, self.target, self.pcsm, phase, options or {}, wait_timeout=wait_timeout
        )

    def compare_all(
        self,
        sort=None,
        db_map: dict[str, str] | None = None,
        decoys: set[str] | None = None,
    ):
        """Compare all databases and collections between source and target MongoDB.

        db_map is the migration's namespace mapping (source database -> target database):
        each source database is compared with the target database it resolves to. decoys
        are target-only databases the migration must leave alone: the target must hold
        exactly the resolved databases plus the decoys. A decoy is not compared here; assert
        its contents with database_contents.
        """
        resolved_dbs = resolve_databases(list_databases(self.source), db_map)
        expected_dbs = expected_target_databases(resolved_dbs, decoys)
        target_dbs = set(list_databases(self.target))
        assert expected_dbs == target_dbs, f"{expected_dbs} != {target_dbs}"

        for target_db, db in resolved_dbs.items():
            source_colls = set(list_collections(self.source, db))
            target_colls = set(list_collections(self.target, target_db))
            assert source_colls == target_colls, f"{db} :: {source_colls} != {target_colls}"

            for coll in source_colls:
                compare_namespace(self.source, self.target, db, coll, sort, target_db)

    def compare_all_sharded(
        self,
        sort=None,
        db_map: dict[str, str] | None = None,
        decoys: set[str] | None = None,
    ):
        """Compare all databases and collections between source and target MongoDB.

        db_map and decoys are as in compare_all. The target's config.collections entry is
        read by the resolved namespace.
        """
        resolved_dbs = resolve_databases(list_databases(self.source), db_map)
        expected_dbs = expected_target_databases(resolved_dbs, decoys)
        target_dbs = set(list_databases(self.target))
        assert expected_dbs == target_dbs, f"{expected_dbs} != {target_dbs}"

        for target_db, db in resolved_dbs.items():
            source_colls = set(list_collections(self.source, db))
            target_colls = set(list_collections(self.target, target_db))
            assert source_colls == target_colls, f"{db} :: {source_colls} != {target_colls}"

            for coll in source_colls:
                # Check if collection is sharded and compare shard keys
                source_config = self.source["config"]["collections"].find_one(
                    {"_id": f"{db}.{coll}"}
                )
                target_config = self.target["config"]["collections"].find_one(
                    {"_id": f"{target_db}.{coll}"}
                )

                source_sharded = is_sharded(source_config)
                target_sharded = is_sharded(target_config)
                assert source_sharded == target_sharded, (
                    f"{db}.{coll}: sharded={source_sharded} != {target_sharded}"
                )

                if source_sharded:
                    assert source_config is not None
                    assert target_config is not None
                    # A compound key is ordered: compare its fields as ordered pairs.
                    source_key = shard_key(source_config)
                    target_key = shard_key(target_config)
                    assert source_key == target_key, (
                        f"{db}.{coll}: shard key {source_key} != {target_key}"
                    )
                    src_unique = source_config.get("unique", False)
                    tgt_unique = target_config.get("unique", False)
                    assert src_unique == tgt_unique, f"{db}.{coll}: unique mismatch"

                compare_namespace(self.source, self.target, db, coll, sort, target_db)

    def wait_target_count(self, db: str, coll: str, expected: int, timeout: int = 30):
        for _ in range(timeout * 2):
            if self.target[db][coll].count_documents({}) >= expected:
                return
            time.sleep(0.5)
        actual = self.target[db][coll].count_documents({})
        raise AssertionError(
            f"target {db}.{coll}: expected {expected} docs, got {actual} after {timeout}s"
        )

    def wait_target_index(
        self,
        db: str,
        coll: str,
        index_name: str,
        predicate: Callable[[dict[str, object]], bool] | None = None,
        timeout: int = 30,
    ):
        last_index: dict[str, object] | None = None
        last_exc = None

        for _ in range(timeout * 2):
            try:
                last_index = self.target[db][coll].index_information().get(index_name)
                if last_index is not None and (predicate is None or predicate(last_index)):
                    return last_index
            except PyMongoError as exc:
                last_exc = exc
            time.sleep(0.5)

        raise AssertionError(
            f"target {db}.{coll}: index {index_name} not ready after {timeout}s; "
            f"last_index={last_index!r}; last_exc={last_exc!r}"
        )


def drop_all_database(source: MongoClient):
    """Drop all databases in the MongoDB."""
    for db in list_databases(source):
        source.drop_database(db)


def list_databases(client: MongoClient):
    """List all databases in the given MongoClient."""
    for name in client.list_database_names():
        if name not in ("admin", "config", "local", "percona_clustersync_mongodb"):
            yield name


def list_collections(client: MongoClient, db: str):
    """List all namespaces in the given database."""
    for name in client[db].list_collection_names():
        if not name.startswith("system."):
            yield name


def list_all_namespaces(client: MongoClient):
    """Return all namespaces in the target MongoDB."""
    for db in list_databases(client):
        for coll in list_collections(client, db):
            yield f"{db}.{coll}"


def resolve_databases(source_dbs, db_map: dict[str, str] | None = None) -> dict[str, str]:
    """Return {target database: source database} for the given source databases.

    db_map is the migration's namespace mapping (source database -> target database). A
    source database missing from it keeps its name, so without a map every database pairs
    with itself. Two source databases must not resolve to one target database.
    """
    db_map = db_map or {}
    resolved: dict[str, str] = {}
    for db in source_dbs:
        target_db = db_map.get(db, db)
        assert target_db not in resolved, (
            f"source databases {resolved.get(target_db)} and {db} both resolve to {target_db}"
        )
        resolved[target_db] = db

    return resolved


def expected_target_databases(
    resolved_dbs: dict[str, str], decoys: set[str] | None = None
) -> set[str]:
    """Return the databases the target must hold: the resolved ones plus the declared decoys.

    A decoy is a target-only database the migration must leave alone, so it cannot also be
    a database the migration replicates into.
    """
    decoys = set(decoys or ())
    overlap = decoys & set(resolved_dbs)
    assert not overlap, f"decoy databases {overlap} are also replicated into"

    return set(resolved_dbs) | decoys


def database_contents(client: MongoClient, db: str):
    """Return everything the database holds, to assert that a migration left it unchanged.

    Every collection is listed, system ones included, with its type, options, UUID,
    indexes and documents. The UUID changes when a collection is dropped and recreated.
    """
    contents = {}
    for info in client[db].list_collections():
        coll = client[db][info["name"]]
        is_view = info["type"] == "view"
        contents[info["name"]] = {
            "type": info["type"],
            "options": info["options"],
            "uuid": info.get("info", {}).get("uuid"),
            "indexes": None if is_view else coll.index_information(),
            "documents": list(coll.find(sort=[("_id", ASCENDING)])),
        }

    return contents


def is_sharded(entry: dict | None) -> bool:
    """Return whether a config.collections entry is of a sharded collection.

    MongoDB 8.0+ also tracks unsharded collections there, such as one moveCollection moved:
    with a key ({_id: 1}) and unsplittable: true.
    """
    return entry is not None and entry.get("key") is not None and not entry.get("unsplittable")


def shard_key(entry: dict) -> list[tuple[str, object]]:
    """Return the shard key of a config.collections entry as ordered (field, value) pairs."""
    return list(entry["key"].items())


def tracking_entries(client: MongoClient, db: str) -> dict[str, dict]:
    """Return the config.collections entries of the database by namespace.

    An entry means the collection is tracked by the sharding catalog: sharded, or on
    MongoDB 8.0+ tracked unsharded (see is_sharded).
    """
    return {
        entry["_id"]: entry
        for entry in client["config"]["collections"].find(
            {"_id": {"$regex": f"^{re.escape(db)}\\."}}
        )
    }


def tracked_namespaces(client: MongoClient, db: str) -> set[str]:
    """Return the namespaces of the database that have a config.collections entry."""
    return set(tracking_entries(client, db))


def sharded_namespaces(client: MongoClient, db: str) -> set[str]:
    """Return the sharded namespaces of the database (see is_sharded)."""
    return {ns for ns, entry in tracking_entries(client, db).items() if is_sharded(entry)}


def database_state(client: MongoClient, db: str):
    """Return what a database holds and how the sharding catalog tracks it.

    A database the migration must leave alone is compared before and after the migration:
    its contents (see database_contents) and its config.collections entries.
    """
    return {"contents": database_contents(client, db), "tracked": tracking_entries(client, db)}


def compare_namespace(
    source: MongoClient,
    target: MongoClient,
    db: str,
    coll: str,
    sort=None,
    target_db: str | None = None,
):
    """Compare the given source namespace with the same collection on the target MongoDB.

    target_db is the target database a mapped source database resolves to; by default the
    target database has the source database's name.
    """
    if target_db is None:
        target_db = db

    ns = f"{db}.{coll}" if target_db == db else f"{db}.{coll} (target {target_db}.{coll})"

    source_options = source[db][coll].options()
    target_options = target[target_db][coll].options()
    assert source_options == target_options, f"{ns}: {source_options=} != {target_options=}"

    if "viewOn" not in source_options:
        source_indexes = source[db][coll].index_information()
        target_indexes = target[target_db][coll].index_information()
        assert source_indexes == target_indexes, f"{ns}: {source_indexes=} != {target_indexes=}"

    source_count, source_hash = _coll_content(source[db][coll], sort)
    target_count, target_hash = _coll_content(target[target_db][coll], sort)
    assert source_count == target_count, f"{ns}: {source_count=} != {target_count=}"
    assert source_hash == target_hash, f"{ns}: {source_hash=} != {target_hash=}"


def _replset_member_uris(client: MongoClient):
    """Return mongodb:// URIs for every member of the replica set."""
    hello = client.admin.command("hello")
    return [f"mongodb://{h}" for h in hello.get("hosts", [])]


@contextlib.contextmanager
def enable_profiling(client: MongoClient, db: str, level: int = 2):
    """Enable the MongoDB profiler on every replica-set member for `db`.

    Yields one direct-connection MongoClient per profiled mongod. Profiling
    is reset and clients are closed on exit.
    """
    members: list[MongoClient] = [
        MongoClient(uri, directConnection=True) for uri in _replset_member_uris(client)
    ]
    try:
        for m in members:
            m[db].command("profile", level)
        yield members
    finally:
        for m in members:
            try:
                m[db].command("profile", 0)
            except Exception:  # noqa: BLE001 - best-effort cleanup
                pass
            m.close()


def find_profile_entries(clients: list[MongoClient], db: str, filt: dict):
    """Search system.profile across all given mongod clients."""
    results = []
    for c in clients:
        results.extend(c[db]["system.profile"].find(filt))
    return results


def _coll_content(coll: Collection, sort=None):
    """Get the content and hash of the given collection."""
    if not sort:
        sort = [("_id", ASCENDING)]

    count, md5 = 0, hashlib.md5()
    for data in coll.find_raw_batches(sort=sort):
        md5.update(data)
        count += len(bson.decode_all(data))
    return count, md5.hexdigest()
