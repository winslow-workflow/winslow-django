"""The database store gives back what the file store of winslow gives back."""

import asyncio
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace

import pytest
from django.db import connection, connections
from winslow.state import FileStateStore, StatusSnapshot

from tests.records import (
    build_batch,
    build_manifest,
    build_outcome,
    build_phase,
    build_span,
)
from winslow_django.models import Batch, ConstraintSpan, Phase, TaskExecution

OUTCOMES = {
    "extract-1": build_outcome(
        "extract",
        0,
        build_phase("runnability", 0.5, spans=[build_span("HasSpace", 0.25)]),
        build_phase("run", 2.0, "ERROR"),
        status="ERROR",
        parameters={"region": "emea"},
        last_log="no route to host",
        signal_message="failed",
        signal_context={"code": 7},
    ),
    "load-1": build_outcome("load", 1, status="BLOCKED", is_noop=True),
}
LOGS = {"extract-1": ["started", "", "no route to host"]}


@pytest.fixture
def files(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    store = FileStateStore(None)
    store.open_directory = tmp_path / "open"
    store.ended_directory = tmp_path / "ended"
    store.error_directory = tmp_path / "error"
    return store


@pytest.fixture
def stores(files, store):
    return files, store


def build_detail(key):
    return {
        "info": {"key": key, "attributes": [["path", "/data"]]},
        "phases": OUTCOMES[key]["phases"],
        "transient_snapshots": {"run": {"rows": 3}},
        "cache_snapshots": {},
    }


def read_all(store, uuid="b1"):
    return {
        "manifests": store.list_open_manifests(),
        "snapshots": store.load_status_snapshots("s1"),
        "batches": store.load_batches("s1"),
        "logs": {key: store.load_batch_log("s1", uuid, key) for key in OUTCOMES},
        "details": {key: store.load_batch_detail("s1", uuid, key) for key in OUTCOMES},
    }


def test_a_session_reads_back_like_from_files(stores):
    for store in stores:
        store.save_manifest(build_manifest("s2"))
        store.save_manifest(build_manifest(parameters={"day": 1}, user="ada"))
        for checked_at in (1000.0, 2000.0):
            store.save_status_snapshot("s1", StatusSnapshot("k", "FAILED", checked_at))
        closed = build_batch("b1", OUTCOMES, force_run=True)
        opened = replace(closed, closed_status=None, completed_at=None, outcomes=None)
        store.save_batch(opened)
        assert store.load_batches("s1") == [opened]
        # Winslow repeats a close that failed.
        for _ in range(2):
            store.save_batch(closed)
            store.save_batch_logs("s1", "b1", LOGS)
            store.save_batch_details(
                "s1", "b1", {key: build_detail(key) for key in OUTCOMES}
            )
        # A save of the batch alone keeps its logs and its details.
        store.save_batch(closed)
    from_files, from_database = map(read_all, stores)
    assert from_database == from_files
    assert from_database["batches"] == [closed]
    assert list(from_database["batches"][0].tasks) == list(OUTCOMES)
    counts = [kind.objects.count() for kind in (Batch, TaskExecution, Phase)]
    assert (counts, ConstraintSpan.objects.count()) == ([1, 2, 2], 1)


@pytest.mark.parametrize("outcome", ["ended", "error"])
def test_a_closed_session_leaves_the_open_ones(store, outcome):
    store.save_manifest(build_manifest())
    if outcome == "ended":
        store.mark_ended("s1", "ada")
    else:
        store.mark_errored("s1")
    assert store.list_open_manifests() == []
    assert store.load_manifest("s1").outcome == outcome


def test_an_unknown_record_reads_as_missing(store):
    assert store.load_manifest("s9") is None
    assert store.load_batches("s9") == []
    assert store.load_batch_log("s9", "b9", "k") == []
    assert store.load_batch_detail("s9", "b9", "k") is None


def test_a_value_that_postgres_refuses_does_not_lose_the_batch(store):
    odd = build_outcome("odd", 0, last_log="a\x00b", parameters={"x": float("nan")})
    store.save_manifest(build_manifest())
    store.save_batch(build_batch("b1", {"k": odd}))
    (batch,) = store.load_batches("s1")
    assert batch.outcomes["k"]["last_log"] == "a\ufffdb"
    assert batch.outcomes["k"]["parameters"] == {"x": "nan"}


def test_an_undecodable_file_name_does_not_lose_the_batch(store):
    odd = build_outcome("odd", 0, last_log="caf\udce9", parameters={"x": "\udce9"})
    store.save_manifest(build_manifest())
    store.save_batch(build_batch("b1", {"k": odd}))
    (batch,) = store.load_batches("s1")
    assert batch.outcomes["k"]["last_log"] == "caf\ufffd"
    assert batch.outcomes["k"]["parameters"] == {"x": "\ufffd"}


def test_an_interrupted_batch_keeps_the_order_of_its_tasks(store):
    keys = ["extract-1", "load-1", "a-1"]
    closed = build_batch("b1", {key: build_outcome(key, 0) for key in keys})
    store.save_manifest(build_manifest())
    store.save_batch(replace(closed, closed_status=None, outcomes=None))
    (batch,) = store.load_batches("s1")
    assert list(batch.tasks) == keys


def test_a_batch_of_a_newer_winslow_is_left_out(store):
    store.save_manifest(build_manifest())
    for uuid in ("b1", "b2"):
        store.save_batch(build_batch(uuid, OUTCOMES))
    Batch.objects.filter(uuid="b1").update(schema_version=99)
    assert [batch.batch_uuid for batch in store.load_batches("s1")] == ["b2"]


def disconnect_all():
    """What a restart of the database does to the connections of the store."""
    with connection.cursor() as cursor:
        cursor.execute(
            "select pg_terminate_backend(pid) from pg_stat_activity"
            " where datname = current_database() and pid <> pg_backend_pid()"
        )


def test_a_restart_of_the_database_loses_no_write(store, monkeypatch):
    monkeypatch.setitem(connections.settings["default"], "CONN_MAX_AGE", None)
    store.save_manifest(build_manifest())
    with ThreadPoolExecutor(8) as pool:
        list(pool.map(store.load_manifest, ["s1"] * 40))
        disconnect_all()
        found = list(pool.map(store.load_manifest, ["s1"] * 40))
    disconnect_all()
    assert found == [build_manifest()] * 40


class OtherRouter:
    def db_for_read(self, model, **hints):
        return "other"

    db_for_write = db_for_read


@pytest.mark.django_db(transaction=True, databases=["default", "other"])
def test_a_router_picks_the_database(store, settings, monkeypatch):
    settings.DATABASE_ROUTERS = [OtherRouter()]
    store.save_manifest(build_manifest())
    store.save_batch(build_batch("b1", OUTCOMES))
    assert Batch.objects.using("other").count() == 1
    assert Batch.objects.using("default").count() == 0
    (found,) = store.load_performance_workflows()
    assert found.workflow == "etl"

    def fail(*args, **kwargs):
        raise RuntimeError("no space left")

    # A save that fails in the middle leaves nothing behind.
    monkeypatch.setattr(ConstraintSpan.objects, "bulk_create", fail)
    with pytest.raises(RuntimeError):
        store.save_batch(build_batch("b2", OUTCOMES))
    assert [batch.batch_uuid for batch in store.load_batches("s1")] == ["b1"]


def test_the_logging_of_the_project_leaves_winslow_alone():
    code = """
import logging
from django.conf import settings
settings.configure(
    INSTALLED_APPS=["winslow_django"],
    LOGGING={"version": 1},
)
logger = logging.getLogger("winslow")
from winslow_django.store import DatabaseStateStore
DatabaseStateStore(None)
print(logger.disabled)
"""
    run = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert (run.stdout.strip(), run.stderr) == ("False", "")


def test_a_call_works_inside_an_event_loop(store):
    async def save():
        store.save_manifest(build_manifest())
        return store.load_manifest("s1")

    assert asyncio.run(save()) == build_manifest()
