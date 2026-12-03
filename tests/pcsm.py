# pylint: disable=missing-docstring,redefined-outer-name
import time
from enum import StrEnum

import bson
import requests
from pymongo import MongoClient

# default HTTP request read timeout (in seconds)
DFL_REQ_TIMEOUT = 5


class WaitTimeoutError(Exception):
    """Exception raised when a wait operation times out."""


class PCSMServerError(Exception):
    """Exception raised when there is an error with the PCSM service."""

    def __init__(self, message):
        super().__init__(message)

    def __str__(self):
        return self.args[0]


class PCSM:
    """PCSM provides methods to interact with the PCSM service."""

    class State(StrEnum):
        """State represents the state of the PCSM service."""

        FAILED = "failed"
        IDLE = "idle"
        RUNNING = "running"
        PAUSING = "pausing"
        PAUSED = "paused"
        FINALIZING = "finalizing"
        FINALIZED = "finalized"

    def __init__(self, uri: str):
        """Initialize PCSM with the given URI."""
        self.uri = uri

    def status(self):
        """Get the current status. Strict: raises on non-2xx (a STANDBY returns
        409) or a failed payload. HA callers polling mixed-role instances use
        raw_status instead."""
        res = requests.get(f"{self.uri}/status", timeout=DFL_REQ_TIMEOUT)
        res.raise_for_status()

        payload = res.json()
        if not payload["ok"]:
            raise PCSMServerError(payload["error"])

        return payload

    def raw_status(self):
        """Get /status as (status_code, body) without raising. A STANDBY's 409
        body still carries role and the group member list."""
        res = requests.get(f"{self.uri}/status", timeout=DFL_REQ_TIMEOUT)
        return res.status_code, res.json()

    def role(self):
        """Return the HA role advertised in the /status envelope (ACTIVE/STANDBY)."""
        return self.status().get("role")

    def start_expect_conflict(self):
        """Attempt /start and return (status_code, body) without raising, to
        assert a STANDBY rejects writes with 409."""
        res = requests.post(f"{self.uri}/start", json={}, timeout=DFL_REQ_TIMEOUT)
        return res.status_code, res.json()

    def start(
        self,
        include_namespaces=None,
        exclude_namespaces=None,
        pause_on_initial_sync=False,
        clone_segment_size=None,
        clone_num_read_workers=None,
        clone_num_parallel_collections=None,
        clone_num_insert_workers=None,
        clone_skip_presplit=None,
        repl_num_workers=None,
        repl_bulk_ops_size=None,
        target_write_concern: str | None = None,
        ns_collision_resolution: str | None = None,
        namespace_mapping: dict[str, str] | None = None,
    ):
        """Start the PCSM service with the given parameters."""
        options: dict[str, bool | str | int | list[str] | dict[str, str]] = {
            "pauseOnInitialSync": pause_on_initial_sync
        }
        if target_write_concern is not None:
            options["targetWriteConcern"] = target_write_concern
        if ns_collision_resolution is not None:
            options["nsCollisionResolution"] = ns_collision_resolution
        if namespace_mapping is not None:
            # source database -> target database; an unmapped database keeps its name
            options["namespaceMapping"] = namespace_mapping
        if include_namespaces:
            options["includeNamespaces"] = include_namespaces
        if exclude_namespaces:
            options["excludeNamespaces"] = exclude_namespaces
        if clone_segment_size is not None:
            options["cloneSegmentSize"] = clone_segment_size
        if clone_num_read_workers is not None:
            options["cloneNumReadWorkers"] = clone_num_read_workers
        if clone_num_parallel_collections is not None:
            options["cloneNumParallelCollections"] = clone_num_parallel_collections
        if clone_num_insert_workers is not None:
            options["cloneNumInsertWorkers"] = clone_num_insert_workers
        if clone_skip_presplit is not None:
            options["cloneSkipPresplit"] = clone_skip_presplit
        if repl_num_workers is not None:
            options["replNumWorkers"] = repl_num_workers
        if repl_bulk_ops_size is not None:
            options["replBulkOpsSize"] = repl_bulk_ops_size

        res = requests.post(f"{self.uri}/start", json=options, timeout=DFL_REQ_TIMEOUT)
        res.raise_for_status()

        payload = res.json()
        if not payload["ok"]:
            raise PCSMServerError(payload["error"])

        return payload

    def pause(self):
        """Pause the PCSM service."""
        res = requests.post(f"{self.uri}/pause", timeout=DFL_REQ_TIMEOUT)
        res.raise_for_status()

        payload = res.json()
        if not payload["ok"]:
            raise PCSMServerError(payload["error"])

        return payload

    def resume(self, from_failure: bool = False):
        """Resume the PCSM service."""
        body = {"fromFailure": True} if from_failure else None
        res = requests.post(f"{self.uri}/resume", json=body, timeout=DFL_REQ_TIMEOUT)
        res.raise_for_status()

        payload = res.json()
        if not payload["ok"]:
            raise PCSMServerError(payload["error"])

        return payload

    def finalize(self):
        """Finalize the PCSM service."""
        res = requests.post(f"{self.uri}/finalize", timeout=DFL_REQ_TIMEOUT)
        res.raise_for_status()

        payload = res.json()
        if not payload["ok"]:
            raise PCSMServerError(payload["error"])

        return payload


class Runner:
    """Runner manages the lifecycle of the PCSM service."""

    class Phase(StrEnum):
        """Phase represents the phase of the PCSM service."""

        CLONE = "phase:clone"
        APPLY = "phase:apply"
        MANUAL = "manual"  # manual mode

    def __init__(
        self,
        source: MongoClient,
        target: MongoClient,
        pcsm: PCSM,
        phase: Phase,
        options: dict,
        wait_timeout=None,
    ):
        self.source: MongoClient = source
        self.target: MongoClient = target
        self.pcsm = pcsm
        self.phase = phase
        self.options = options
        self.wait_timeout = wait_timeout or 10

    def __enter__(self):
        if self.phase == self.Phase.APPLY:
            self.start()
            self.wait_for_clone_completed()

        return self

    def __exit__(self, _t, exc, _tb):
        if exc:
            self.finalize(fast=True)
            return

        if self.phase == self.Phase.CLONE:
            self.start(pause_on_initial_sync=True)

        self.finalize()

    def start(self, pause_on_initial_sync=False):
        """Start the PCSM service."""
        self.finalize(fast=True)

        # Wait for PCSM to reach FINALIZED state if it's currently finalizing
        state = self.pcsm.status()["state"]
        if state == PCSM.State.FINALIZING:
            self.wait_for_state(PCSM.State.FINALIZED)

        self.pcsm.start(pause_on_initial_sync=pause_on_initial_sync, **self.options)

    def finalize(self, *, fast=False):
        """Finalize the PCSM service."""
        state = self.pcsm.status()

        if state["state"] in (PCSM.State.PAUSING, PCSM.State.PAUSED):
            if state["initialSync"]["cloneCompleted"]:
                self.pcsm.resume()
                # After resuming, wait briefly to ensure the replication stream is fully active
                # before attempting to sync to current optime. This prevents race conditions
                # where wait_for_current_optime() is called before the change stream starts.
                time.sleep(0.5)
                state = self.pcsm.status()

        if state["state"] == PCSM.State.RUNNING:
            # First, always wait for initial sync to complete
            self.wait_for_initial_sync()

            if not fast:
                # Refresh state after initial sync completes
                state = self.pcsm.status()

                # For CLONE phase: if initial sync completed, PCSM has caught up and might
                # not be actively processing new oplogs. Skip wait_for_current_optime().
                # For APPLY/MANUAL phase: always wait to ensure real-time operations are replicated.
                skip_wait = self.phase == self.Phase.CLONE and state["initialSync"]["completed"]

                if not skip_wait:
                    self.wait_for_current_optime()
                else:
                    # CLONE phase with initial sync done - just ensure metadata is visible
                    for retry in range(6):
                        self.target.admin.command("ping")
                        time.sleep(min(0.05 * (2**retry), 0.2))

            self.pcsm.finalize()
            state = self.pcsm.status()

        if state["state"] == PCSM.State.FINALIZING:
            if not fast:
                self.wait_for_state(PCSM.State.FINALIZED)

    def wait_for_state(self, state: PCSM.State):
        """Wait for the PCSM service to reach the specified state."""

        def get_status():
            if state == PCSM.State.FAILED:
                return self.pcsm.raw_status()[1]
            return self.pcsm.status()

        payload = get_status()
        if payload["state"] == state:
            return

        for _ in range(self.wait_timeout * 2):
            time.sleep(0.5)
            payload = get_status()
            if payload["state"] == state:
                return

        raise WaitTimeoutError(f"expected state {state}, last status: {payload}")

    def wait_for_current_optime(self):
        """Wait for the current operation time to be applied."""
        status = self.pcsm.status()
        assert status["state"] == PCSM.State.RUNNING, status

        result = self.source.admin.command(
            {"appendOplogNote": 1, "data": {"msg": "test:sync_point"}}
        )
        curr_optime = result["$clusterTime"]["clusterTime"]

        for _ in range(self.wait_timeout * 2):
            last_applied = self.last_applied_op
            if curr_optime <= last_applied:
                # Even though PCSM has processed the oplog entry, MongoDB metadata updates
                # (like collection/database creation) may not be immediately visible to other
                # connections. Poll the target with exponential backoff to ensure visibility.
                for retry in range(12):
                    self.target.admin.command("ping")
                    time.sleep(min(0.05 * (2**retry), 0.5))

                return

            time.sleep(0.5)

        raise WaitTimeoutError()

    def wait_for_initial_sync(self):
        """Wait for the PCSM service to be finalizable."""
        status = self.pcsm.status()
        assert status["state"] != PCSM.State.IDLE, status

        if status["initialSync"]["completed"]:
            return

        assert status["state"] == PCSM.State.RUNNING, status

        for _ in range(self.wait_timeout * 2):
            if status["initialSync"]["completed"]:
                return

            time.sleep(0.5)
            status = self.pcsm.status()

        raise WaitTimeoutError()

    def wait_for_clone_completed(self):
        """Wait for the PCSM service completed clone."""
        status = self.pcsm.status()
        assert status["state"] != PCSM.State.IDLE, status

        for _ in range(self.wait_timeout * 2):
            if status["initialSync"]["cloneCompleted"]:
                return

            time.sleep(0.5)
            status = self.pcsm.status()

        raise WaitTimeoutError()

    @property
    def last_applied_op(self):
        """Get the last applied operation time."""
        status = self.pcsm.status()
        last_replicated_op_time = status.get("lastReplicatedOpTime", {}).get("ts")
        if last_replicated_op_time:
            t_s, i_s = last_replicated_op_time.split(".")
            return bson.Timestamp(int(t_s), int(i_s))

        return bson.Timestamp(0, 0)
