# pylint: disable=missing-docstring,redefined-outer-name
"""Users and roles sync (`syncUsersAndRoles`).

The local clusters run without authentication, but the server still verifies
credentials a client presents, so logging in to the target with a source
password proves the credentials were copied.
"""

import time

import pytest
from pymongo import MongoClient
from pymongo.errors import OperationFailure
from testing import Testing

from pcsm import PCSM, Runner

PREFIX = "pcsm_ur_"
DB = "pcsm_ur_app"
WAIT_SECONDS = 30

SYNC = {"sync_users_and_roles": True, "users_and_roles_sync_interval": "1s"}
# Passes run only at start, on resume, and at finalization.
SYNC_ON_TRANSITIONS_ONLY = {"sync_users_and_roles": True, "users_and_roles_sync_interval": "1h"}


def drop_test_users_and_roles(client: MongoClient):
    for doc in client.admin["system.users"].find({"user": {"$regex": f"^{PREFIX}"}}):
        client[doc["db"]].command("dropUser", doc["user"])
    for doc in client.admin["system.roles"].find({"role": {"$regex": f"^{PREFIX}"}}):
        client[doc["db"]].command("dropRole", doc["role"])


@pytest.fixture(autouse=True)
def clean_users_and_roles(source_conn: MongoClient, target_conn: MongoClient):
    """Users and roles survive dropDatabase; remove the test ones around each test."""
    drop_test_users_and_roles(source_conn)
    drop_test_users_and_roles(target_conn)
    yield
    drop_test_users_and_roles(source_conn)
    drop_test_users_and_roles(target_conn)


def can_login(uri: str, db: str, user: str, password: str) -> bool:
    client = MongoClient(
        uri, username=user, password=password, authSource=db, serverSelectionTimeoutMS=5000
    )
    try:
        client.admin.command("ping")
        return True
    except OperationFailure as e:
        if e.code == 18:  # AuthenticationFailed
            return False
        raise
    finally:
        client.close()


def wait_until(predicate, what: str, timeout: float = WAIT_SECONDS):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out after {timeout}s waiting for {what}")
        time.sleep(0.25)


def user_doc(client: MongoClient, db: str, name: str):
    return client.admin["system.users"].find_one({"_id": f"{db}.{name}"})


def role_def(client: MongoClient, db: str, name: str):
    """The definition of a role, in an order-independent form; None if missing."""
    res = client[db].command(
        {
            "rolesInfo": {"role": name, "db": db},
            "showPrivileges": True,
            "showAuthenticationRestrictions": True,
        }
    )
    if not res["roles"]:
        return None

    r = res["roles"][0]
    return {
        "privileges": sorted(
            repr(sorted(p["resource"].items())) + repr(sorted(p["actions"]))
            for p in r["privileges"]
        ),
        "roles": sorted((x["db"], x["role"]) for x in r["roles"]),
        "authenticationRestrictions": repr(r.get("authenticationRestrictions", [])),
    }


def same_user(t: Testing, db: str, name: str) -> bool:
    src = user_doc(t.source, db, name)
    return src is not None and src == user_doc(t.target, db, name)


def same_role(t: Testing, db: str, name: str) -> bool:
    src = role_def(t.source, db, name)
    return src is not None and src == role_def(t.target, db, name)


def users_and_roles_status(t: Testing) -> dict:
    status = t.pcsm.status()
    assert "usersAndRoles" in status, status
    return status["usersAndRoles"]


def privilege(coll: str, *actions: str) -> dict:
    return {"resource": {"db": DB, "collection": coll}, "actions": list(actions)}


@pytest.mark.timeout(90)
def test_users_and_roles_copied_on_start(t: Testing, target_uri_str: str):
    reader, writer = f"{PREFIX}copy_reader", f"{PREFIX}copy_writer"
    alice, legacy, ops = f"{PREFIX}copy_alice", f"{PREFIX}copy_legacy", f"{PREFIX}copy_ops"

    with t.run(Runner.Phase.CLONE, options=SYNC):
        src = t.source[DB]
        src.command("createRole", reader, privileges=[privilege("", "find")], roles=[])
        src.command(
            "createRole",
            writer,
            privileges=[privilege("orders", "insert", "update")],
            roles=[{"role": reader, "db": DB}],
            authenticationRestrictions=[{"clientSource": ["0.0.0.0/0"]}],
        )
        src.command(
            "createUser",
            alice,
            pwd="alicePw",
            roles=[{"role": writer, "db": DB}],
            customData={"team": "orders"},
        )
        src.command(
            "createUser", legacy, pwd="legacyPw", roles=["read"], mechanisms=["SCRAM-SHA-1"]
        )
        t.source.admin.command("createUser", ops, pwd="opsPw", roles=["clusterMonitor"])

    assert t.pcsm.status()["state"] == PCSM.State.FINALIZED

    for name in (reader, writer):
        assert same_role(t, DB, name), name
    for db, name in ((DB, alice), (DB, legacy), ("admin", ops)):
        assert same_user(t, db, name), name

    assert can_login(target_uri_str, DB, alice, "alicePw")
    assert can_login(target_uri_str, DB, legacy, "legacyPw")
    assert can_login(target_uri_str, "admin", ops, "opsPw")
    assert not can_login(target_uri_str, DB, alice, "wrong")

    status = users_and_roles_status(t)
    assert status["users"] >= 3, status
    assert status["roles"] >= 2, status
    assert status.get("lastSyncTime"), status
    assert "error" not in status, status


@pytest.mark.timeout(60)
def test_user_created_during_replication(t: Testing, target_uri_str: str):
    alice = f"{PREFIX}live_alice"

    with t.run(Runner.Phase.APPLY, options=SYNC):
        t.source[DB].command("createUser", alice, pwd="pw", roles=["read"])

        wait_until(lambda: can_login(target_uri_str, DB, alice, "pw"), "the new user on the target")
        assert same_user(t, DB, alice)


@pytest.mark.timeout(60)
def test_password_change(t: Testing, target_uri_str: str):
    alice = f"{PREFIX}pw_alice"
    t.source[DB].command("createUser", alice, pwd="oldPw", roles=["read"])

    with t.run(Runner.Phase.APPLY, options=SYNC):
        wait_until(lambda: can_login(target_uri_str, DB, alice, "oldPw"), "the initial password")

        t.source[DB].command("updateUser", alice, pwd="newPw")

        wait_until(lambda: can_login(target_uri_str, DB, alice, "newPw"), "the new password")
        assert not can_login(target_uri_str, DB, alice, "oldPw")
        assert same_user(t, DB, alice)


@pytest.mark.timeout(60)
def test_user_dropped(t: Testing, target_uri_str: str):
    alice, bob = f"{PREFIX}drop_alice", f"{PREFIX}drop_bob"
    t.source[DB].command("createUser", alice, pwd="pw", roles=["read"])
    t.source[DB].command("createUser", bob, pwd="pw", roles=["read"])

    with t.run(Runner.Phase.APPLY, options=SYNC):
        wait_until(lambda: can_login(target_uri_str, DB, alice, "pw"), "the user on the target")

        t.source[DB].command("dropUser", alice)

        wait_until(lambda: user_doc(t.target, DB, alice) is None, "the user dropped on the target")
        assert not can_login(target_uri_str, DB, alice, "pw")
        assert can_login(target_uri_str, DB, bob, "pw"), "other users stay"


@pytest.mark.timeout(60)
def test_user_roles_changed(t: Testing):
    alice = f"{PREFIX}grant_alice"
    t.source[DB].command("createUser", alice, pwd="pw", roles=["read"])

    with t.run(Runner.Phase.APPLY, options=SYNC):
        wait_until(lambda: same_user(t, DB, alice), "the user on the target")

        t.source[DB].command("grantRolesToUser", alice, roles=["readWrite", "dbAdmin"])
        wait_until(lambda: same_user(t, DB, alice), "granted roles on the target")
        roles = {r["role"] for r in user_doc(t.target, DB, alice)["roles"]}
        assert roles == {"read", "readWrite", "dbAdmin"}, roles

        t.source[DB].command("revokeRolesFromUser", alice, roles=["read", "dbAdmin"])
        wait_until(lambda: same_user(t, DB, alice), "revoked roles on the target")
        roles = {r["role"] for r in user_doc(t.target, DB, alice)["roles"]}
        assert roles == {"readWrite"}, roles


@pytest.mark.timeout(60)
def test_role_changed(t: Testing):
    base, app_role = f"{PREFIX}chg_base", f"{PREFIX}chg_role"

    with t.run(Runner.Phase.APPLY, options=SYNC):
        src = t.source[DB]
        src.command("createRole", base, privileges=[privilege("", "find")], roles=[])
        src.command("createRole", app_role, privileges=[privilege("a", "find")], roles=[])
        wait_until(lambda: same_role(t, DB, app_role), "the new role on the target")

        src.command("grantPrivilegesToRole", app_role, privileges=[privilege("orders", "insert")])
        wait_until(lambda: same_role(t, DB, app_role), "granted privileges on the target")

        src.command("grantRolesToRole", app_role, roles=[{"role": base, "db": DB}])
        src.command("revokePrivilegesFromRole", app_role, privileges=[privilege("a", "find")])
        src.command(
            "updateRole", base, authenticationRestrictions=[{"clientSource": ["0.0.0.0/0"]}]
        )
        wait_until(
            lambda: same_role(t, DB, app_role) and same_role(t, DB, base),
            "inheritance, revoked privileges and restrictions on the target",
        )
        assert role_def(t.target, DB, app_role)["roles"] == [(DB, base)]


@pytest.mark.timeout(60)
def test_role_dropped(t: Testing):
    writer, alice = f"{PREFIX}rdrop_writer", f"{PREFIX}rdrop_alice"
    t.source[DB].command("createRole", writer, privileges=[privilege("o", "insert")], roles=[])
    t.source[DB].command("createUser", alice, pwd="pw", roles=[{"role": writer, "db": DB}, "read"])

    with t.run(Runner.Phase.APPLY, options=SYNC):
        wait_until(lambda: same_user(t, DB, alice), "the user on the target")
        assert role_def(t.target, DB, writer) is not None

        # The server also removes the role from every user that holds it.
        t.source[DB].command("dropRole", writer)

        wait_until(lambda: role_def(t.target, DB, writer) is None, "the role dropped on the target")
        wait_until(lambda: same_user(t, DB, alice), "the user without the dropped role")


@pytest.mark.timeout(60)
def test_target_only_users_and_roles_kept(t: Testing, target_uri_str: str):
    local_role, local_user = f"{PREFIX}local_role", f"{PREFIX}local_user"
    t.target[DB].command("createRole", local_role, privileges=[], roles=["read"])
    t.target[DB].command(
        "createUser", local_user, pwd="localPw", roles=[{"role": local_role, "db": DB}]
    )

    with t.run(Runner.Phase.APPLY, options=SYNC):
        alice = f"{PREFIX}local_alice"
        t.source[DB].command("createUser", alice, pwd="pw", roles=["read"])
        wait_until(lambda: can_login(target_uri_str, DB, alice, "pw"), "the source user")

    assert can_login(target_uri_str, DB, local_user, "localPw")
    assert role_def(t.target, DB, local_role) is not None


@pytest.mark.timeout(60)
def test_conflicting_target_user_not_overwritten(t: Testing, target_uri_str: str):
    alice = f"{PREFIX}conflict_alice"
    t.target[DB].command("createUser", alice, pwd="targetPw", roles=["read"])
    t.source[DB].command("createUser", alice, pwd="sourcePw", roles=["readWrite"])

    with t.run(Runner.Phase.APPLY, options=SYNC):
        wait_until(
            lambda: f"{DB}.{alice}" in users_and_roles_status(t).get("userConflicts", []),
            "the conflict reported in the status",
        )
        assert can_login(target_uri_str, DB, alice, "targetPw"), "the target user is kept"
        assert not can_login(target_uri_str, DB, alice, "sourcePw")

        # Dropping the target user resolves the conflict.
        t.target[DB].command("dropUser", alice)
        wait_until(lambda: same_user(t, DB, alice), "the source user copied after the drop")

    assert can_login(target_uri_str, DB, alice, "sourcePw")


@pytest.mark.timeout(60)
def test_disabled_by_default(t: Testing):
    alice = f"{PREFIX}off_alice"

    with t.run(Runner.Phase.APPLY):
        t.source[DB].command("createUser", alice, pwd="pw", roles=["read"])
        assert "usersAndRoles" not in t.pcsm.status()

    assert t.pcsm.status()["state"] == PCSM.State.FINALIZED
    assert user_doc(t.target, DB, alice) is None


@pytest.mark.timeout(60)
def test_resume_syncs_changes_made_while_paused(t: Testing, target_uri_str: str):
    alice = f"{PREFIX}resume_alice"
    t.source[DB].command("createUser", alice, pwd="pw1", roles=["read"])

    with t.run(Runner.Phase.APPLY, options=SYNC_ON_TRANSITIONS_ONLY) as runner:
        assert can_login(target_uri_str, DB, alice, "pw1"), "the pass before the clone"
        runner.wait_for_initial_sync()

        t.pcsm.pause()
        runner.wait_for_state(PCSM.State.PAUSED)
        t.source[DB].command("updateUser", alice, pwd="pw2")
        time.sleep(1)
        assert can_login(target_uri_str, DB, alice, "pw1"), "nothing is synced while paused"

        t.pcsm.resume()
        wait_until(lambda: can_login(target_uri_str, DB, alice, "pw2"), "the pass on resume")


@pytest.mark.timeout(60)
def test_finalize_syncs_changes_made_while_paused(t: Testing, target_uri_str: str):
    alice, bob = f"{PREFIX}final_alice", f"{PREFIX}final_bob"
    t.source[DB].command("createUser", alice, pwd="pw1", roles=["read"])

    with t.run(Runner.Phase.APPLY, options=SYNC_ON_TRANSITIONS_ONLY) as runner:
        assert can_login(target_uri_str, DB, alice, "pw1")
        runner.wait_for_initial_sync()

        t.pcsm.pause()
        runner.wait_for_state(PCSM.State.PAUSED)
        t.source[DB].command("updateUser", alice, pwd="pw2")
        t.source[DB].command("createUser", bob, pwd="pw", roles=["read"])

        t.pcsm.finalize()
        runner.wait_for_state(PCSM.State.FINALIZED)

    assert can_login(target_uri_str, DB, alice, "pw2")
    assert not can_login(target_uri_str, DB, alice, "pw1")
    assert can_login(target_uri_str, DB, bob, "pw")

    status = users_and_roles_status(t)
    assert status.get("lastSyncTime"), status
    assert "error" not in status, status
