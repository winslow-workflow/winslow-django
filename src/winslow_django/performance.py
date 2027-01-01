"""The performance reads of the database store: medians and errors over the stored phases."""

import json
from datetime import UTC

from django.db import OperationalError, connections, router
from django.db.models import Prefetch
from psycopg.errors import QueryCanceled
from psycopg.types.json import Jsonb
from winslow.performance import (
    BatchOrder,
    BatchPerformance,
    ConstraintTiming,
    ExecutionTiming,
    PhaseTiming,
    TaskBatches,
    TaskPerformance,
    TaskSteps,
    UsualTime,
    WorkflowHistory,
)

# For one transaction: the queries read many small index ranges, and compiling them costs more than it saves.
# The timeout frees the thread and the database when a query is too large.
PLANNER = """
set local random_page_cost = 1.1; set local work_mem = '64MB'; set local jit = off; set local statement_timeout = '20s'
"""

WORKFLOWS = """
select s.workflow, coalesce(s.parameters, '{}') as parameters
from winslow_session s
where exists (
    select 1 from winslow_batch b join winslow_taskexecution e on e.batch_id = b.id where b.session_id = s.id
)
group by 1, 2 order by 1, 2
"""

# One row per execution of the picked batches.
EXECUTIONS = """
with picked as (
    select b.* from winslow_batch b join winslow_session s on s.id = b.session_id
    where s.workflow = %(workflow)s
      and (%(parameters)s::jsonb is null or coalesce(s.parameters, '{}') = %(parameters)s::jsonb)
      and (%(since)s::timestamptz is null or b.created_at >= %(since)s)
      and (%(until)s::timestamptz is null or b.created_at <= %(until)s)
),
execution as (
    select e.id, e.name, e.index, e.batch_id, picked.created_at, picked.dry_run,
        array_agg(p.duration) filter (where p.phase in ('check', 'pre_run_check', 'post_run_check')) as checks,
        array_agg(p.duration) filter (where p.phase = 'run') as runs,
        sum(p.duration) as full_seconds,
        count(p.id) > 0 and not picked.dry_run as is_attempt,
        coalesce(bool_or(p.status = 'ERROR'), false) and not picked.dry_run as is_error
    from picked
    join winslow_taskexecution e on e.batch_id = picked.id
    left join winslow_phase p on p.execution_id = e.id
    where %(task)s::text is null or e.name = %(task)s
    group by e.id, picked.id, picked.created_at, picked.dry_run
),
measured as (
    -- One aggregate over the three kinds of time. A join of three aggregates has no row estimate and becomes quadratic.
    select {group}, count(distinct batch_id) as batches, count(*) filter (where kind = 'full') as executions,
        (array_agg(index order by created_at desc, batch_id desc, index))[1] as index,
        percentile_cont(0.5) within group (order by seconds) filter (where kind = 'check') as check_seconds,
        percentile_cont(0.5) within group (order by seconds) filter (where kind = 'run') as run_seconds,
        percentile_cont(0.5) within group (order by seconds) filter (where kind = 'full') as full_seconds,
        count(*) filter (where kind = 'full' and is_attempt) as attempts,
        count(*) filter (where kind = 'full' and is_error) as errors,
        (count(*) filter (where kind = 'full' and is_error))::float
            / nullif(count(*) filter (where kind = 'full' and is_attempt), 0) as error_rate
    from execution cross join lateral (
        select 'full' as kind, full_seconds as seconds
        union all select 'check', unnest(checks)
        union all select 'run', unnest(runs)
    ) as time
    group by 1
)
"""

TASKS = (
    EXECUTIONS.replace("{group}", "name")
    + """
select name as task, index, batches, executions, check_seconds, run_seconds, full_seconds, attempts, errors, error_rate
from measured
order by index, name
"""
)

BATCHES = (
    EXECUTIONS.replace("{group}", "batch_id")
    + """
select b.uuid as batch_uuid, b.created_at, coalesce(s.parameters, '{}') as parameters, b.code_version, b.action,
    b.dry_run, b.force_run, b.force_success,
    executions, check_seconds, run_seconds, full_seconds, attempts, errors, error_rate
from measured
join winslow_batch b on b.id = batch_id join winslow_session s on s.id = b.session_id
order by {order} {direction} nulls last, b.created_at desc, b.id desc
limit %(limit)s offset %(offset)s
"""
)

COUNT = """
select count(distinct b.id)
from winslow_batch b
join winslow_session s on s.id = b.session_id
join winslow_taskexecution e on e.batch_id = b.id
where s.workflow = %(workflow)s
  and (%(parameters)s::jsonb is null or coalesce(s.parameters, '{}') = %(parameters)s::jsonb)
  and (%(since)s::timestamptz is null or b.created_at >= %(since)s)
  and (%(until)s::timestamptz is null or b.created_at <= %(until)s)
  and e.name = %(task)s
"""

USUAL = """
with phase as (
    select p.id, p.phase, p.duration
    from winslow_session s
    join winslow_batch b on b.session_id = s.id
    join winslow_taskexecution e on e.batch_id = b.id and e.name = %(task)s
    join winslow_phase p on p.execution_id = e.id
    where s.workflow = %(workflow)s and coalesce(s.parameters, '{}') = %(parameters)s::jsonb
),
step as (
    select phase, null as "constraint", duration from phase where duration is not null
    union all
    select phase.phase, c.name, c.duration from phase join winslow_constraintspan c on c.phase_id = phase.id
)
select phase, "constraint", count(*) as samples, percentile_cont(0.5) within group (order by duration) as seconds
from step group by 1, 2 order by 1, 2 nulls first
"""

ORDER_COLUMNS = {
    BatchOrder.CREATED_AT: "b.created_at",
    BatchOrder.CHECK: "check_seconds",
    BatchOrder.RUN: "run_seconds",
    BatchOrder.FULL: "full_seconds",
    BatchOrder.ERROR_RATE: "error_rate",
}


class PerformanceReader:
    """Runs inside the transaction of the caller."""

    def __init__(self, models):
        self.db = models

    def _rows(self, sql, **values):
        alias = router.db_for_write(self.db.Session)
        with connections[alias].cursor() as cursor:
            cursor.execute(PLANNER)
            try:
                cursor.execute(sql, values)
            except OperationalError as error:
                if isinstance(error.__cause__, QueryCanceled):
                    raise TimeoutError(
                        "the history query took too long - pick a shorter interval."
                    ) from error
                raise
            names = [column.name for column in cursor.description]
            return [dict(zip(names, row)) for row in cursor.fetchall()]

    @classmethod
    def _values(cls, batches, task=None):
        return {
            "workflow": batches.workflow,
            "parameters": None
            if batches.parameters is None
            else Jsonb(batches.parameters),
            "since": batches.since,
            "until": batches.until,
            "task": task,
        }

    def workflows(self):
        found = {}
        for row in self._rows(WORKFLOWS):
            found.setdefault(row["workflow"], []).append(as_json(row["parameters"]))
        return [
            WorkflowHistory(name, tuple(parameters))
            for name, parameters in found.items()
        ]

    def tasks(self, batches):
        return [
            TaskPerformance(**row) for row in self._rows(TASKS, **self._values(batches))
        ]

    def batches(self, batches, task, page):
        values = self._values(batches, task)
        # The order comes from the table above and never from the request.
        direction = "desc" if page.descending else "asc"
        sql = BATCHES.replace("{order}", ORDER_COLUMNS[page.order]).replace(
            "{direction}", direction
        )
        rows = self._rows(sql, **values, limit=page.limit, offset=page.offset)
        total = self._rows(COUNT, **values)[0]["count"]
        found = [
            BatchPerformance(
                **{
                    **row,
                    "parameters": as_json(row["parameters"]),
                    "created_at": as_utc(row["created_at"]),
                }
            )
            for row in rows
        ]
        return TaskBatches(total, tuple(found))

    def steps(self, workflow, batch_uuid, task):
        db = self.db
        spans = Prefetch(
            "constraint_spans", db.ConstraintSpan.objects.order_by("position")
        )
        phases = Prefetch(
            "phases", db.Phase.objects.order_by("position").prefetch_related(spans)
        )
        found = db.TaskExecution.objects.filter(
            batch__uuid=batch_uuid, batch__session__workflow=workflow, name=task
        ).order_by("id")
        rows = list(found.select_related("batch__session").prefetch_related(phases))
        if not rows:
            return None
        session = rows[0].batch.session
        usual = self._rows(
            USUAL,
            workflow=session.workflow,
            task=task,
            parameters=Jsonb(session.parameters or {}),
        )
        return TaskSteps(
            workflow=session.workflow,
            batch_uuid=batch_uuid,
            task=task,
            executions=tuple(to_execution(row) for row in rows),
            usual=tuple(UsualTime(**row) for row in usual),
        )


def as_utc(moment):
    """With USE_TZ off, Django gives a local time without an offset."""
    return moment.astimezone(UTC)


def as_json(value):
    """Django leaves a JSON column of a raw query as text."""
    return json.loads(value) if isinstance(value, str) else value


def to_execution(row):
    return ExecutionTiming(
        key=row.key,
        label=row.label,
        parameters=row.parameters or {},
        status=row.status,
        message=row.message,
        phases=tuple(to_phase(phase) for phase in row.phases.all()),
    )


def to_phase(row):
    constraints = tuple(
        ConstraintTiming(span.name, span.result, as_utc(span.started_at), span.duration)
        for span in row.constraint_spans.all()
    )
    return PhaseTiming(
        row.phase, row.status, as_utc(row.started_at), row.duration, constraints
    )
