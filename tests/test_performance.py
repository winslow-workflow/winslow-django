"""The performance reads on handwritten batches with known answers."""

from datetime import timedelta

import pytest
from winslow.performance import BatchFilter, BatchOrder, BatchPage

from tests.records import (
    START,
    build_batch,
    build_manifest,
    build_outcome,
    build_phase,
    build_span,
)
from winslow_django import models, performance


@pytest.fixture
def history(store):
    """Four batches of session s1, one batch of session s2, which has no parameters."""
    store.save_manifest(build_manifest("s1", "perf", {"day": 1}))
    store.save_manifest(build_manifest("s2", "perf"))

    def save(uuid, hours, outcomes, session_id="s1", **values):
        at = START + timedelta(hours=hours)
        store.save_batch(build_batch(uuid, outcomes, session_id, at, **values))

    checked = build_phase("pre_run_check", 1)
    loaded = build_outcome(
        "load", 0, checked, build_phase("run", 10), build_phase("post_run_check", 3)
    )
    raised = build_outcome(
        "load", 1, checked, build_phase("run", 20, "ERROR"), status="FAILED"
    )
    total = build_outcome("sum", 2, build_phase("run", 7))
    save("a", 0, {"load-a": loaded, "load-b": raised, "sum": total})
    save(
        "b",
        1,
        {"load-a": build_outcome("load", 0, build_phase("check", 5))},
        action="CHECK",
    )
    # The task never started, so it has no phase. The next one is a dry run that raised.
    save("c", 2, {"load-a": build_outcome("load", 0, status="BLOCKED")})
    dry = build_outcome("load", 4, build_phase("run", 40, "ERROR"))
    save("d", 2, {"load-a": dry}, dry_run=True)
    spans = [build_span("SignOff", 0.5), build_span("SignOff", 1.5, "rejected")]
    gate = build_phase("runnability", 2, spans=spans)
    save("e", 3, {"load-a": build_outcome("load", 1, gate)}, session_id="s2")
    return store


def get_values(row):
    return (
        row.executions,
        row.check_seconds,
        row.run_seconds,
        row.full_seconds,
        row.attempts,
        row.errors,
    )


def test_the_workflows_with_their_parameters(history):
    (found,) = history.load_performance_workflows()
    assert (found.workflow, found.parameters) == ("perf", ({}, {"day": 1}))


def test_the_medians_and_errors_of_the_tasks(history):
    # load: checks 1 3 1 5, runs 10 20 40, whole executions 14 21 5 40 2.
    load, total = history.load_performance_tasks(BatchFilter("perf"))
    assert (load.task, load.batches, get_values(load)) == (
        "load",
        5,
        (6, 2, 20, 14, 4, 1),
    )
    assert load.error_rate == 1 / 4
    assert (total.task, get_values(total)) == ("sum", (1, None, 7, 7, 1, 0))

    # The place comes from the newest batch: 1 in e, and 4 in d once the parameters leave e out.
    assert load.index == 1
    assert [
        (row.task, row.index)
        for row in history.load_performance_tasks(BatchFilter("perf", {"day": 1}))
    ] == [
        ("sum", 2),
        ("load", 4),
    ]
    (bare,) = history.load_performance_tasks(BatchFilter("perf", {}))
    assert (bare.executions, bare.full_seconds) == (1, 2)
    assert (
        history.load_performance_tasks(BatchFilter("perf", {"day": 1, "extra": 2}))
        == []
    )


def test_the_order_and_the_pages_of_the_batches(history):
    def names(
        order=BatchOrder.CREATED_AT, descending=True, limit=50, offset=0, **bounds
    ):
        page = BatchPage(order, descending, limit, offset)
        found = history.load_performance_batches(
            BatchFilter("perf", **bounds), "load", page
        )
        return found.total, "".join(row.batch_uuid for row in found.batches)

    # Both ends of the interval are included. c and d have the same time, and the later save comes first.
    assert names() == (5, "edcba")
    assert names(
        since=START + timedelta(hours=1), until=START + timedelta(hours=2)
    ) == (3, "dcb")
    assert names(limit=2, offset=1) == (5, "dc")
    assert names(offset=9) == (5, "")
    # A batch without a value comes last in both directions, the newest of them first.
    assert names(BatchOrder.FULL) == (5, "dabec")
    assert names(BatchOrder.FULL, descending=False) == (5, "ebadc")
    assert names(BatchOrder.ERROR_RATE) == (5, "aebdc")


def test_the_steps_of_a_batch_with_their_usual_times(history):
    steps = history.load_performance_steps("perf", "e", "load")
    ((only,),) = [execution.phases for execution in steps.executions]
    assert [(item.name, item.result) for item in only.constraints] == [
        ("SignOff", "passed"),
        ("SignOff", "rejected"),
    ]
    usual = {
        (row.phase, row.constraint): (row.samples, row.seconds) for row in steps.usual
    }
    assert usual == {("runnability", None): (1, 2), ("runnability", "SignOff"): (2, 1)}
    assert history.load_performance_steps("perf", "e", "sum") is None
    assert history.load_performance_steps("other", "e", "load") is None
    assert history.load_performance_steps("perf", "missing", "load") is None


def test_a_project_without_time_zones_gives_utc(history, settings):
    settings.TIME_ZONE, settings.USE_TZ = "America/New_York", False
    page = BatchPage(BatchOrder.CREATED_AT, False, 1, 0)
    (first,) = history.load_performance_batches(
        BatchFilter("perf"), "load", page
    ).batches
    steps = history.load_performance_steps("perf", "a", "load")
    assert first.created_at == START and first.created_at.utcoffset() == timedelta(0)
    assert steps.executions[0].phases[0].started_at == START


def test_a_query_that_takes_too_long_asks_for_a_shorter_interval(db, monkeypatch):
    monkeypatch.setattr(performance, "PLANNER", "set local statement_timeout = '50ms'")
    monkeypatch.setattr(performance, "WORKFLOWS", "select pg_sleep(5)")
    with pytest.raises(TimeoutError, match="shorter interval"):
        performance.PerformanceReader(models).workflows()
