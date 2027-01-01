"""The state store of winslow over the tables of winslow_django."""

import logging
import math
import re
from concurrent.futures import ThreadPoolExecutor
from dataclasses import fields, replace
from datetime import UTC, datetime
from functools import wraps

from django.apps import apps
from django.conf import settings
from django.db import close_old_connections, connections, router, transaction
from django.db.models import Prefetch
from winslow.exceptions import SerializationError
from winslow.model import StatusSnapshot
from winslow.state import BatchRecord, SessionManifest, StateStore
from winslow.task.context import BatchOptions

from winslow_django.performance import PerformanceReader

OPTIONS = tuple(field.name for field in fields(BatchOptions))
OUTCOME_FIELDS = (
    "status",
    "duration",
    "last_log",
    "parameters",
    "name",
    "index",
    "is_noop",
)
SPAN_FIELDS = ("name", "result", "duration")
# A NUL character, and one half of a surrogate pair: Python makes it from a
# file name that it cannot decode.
REFUSED = re.compile("[\x00\ud800-\udfff]")
LOGGER = logging.getLogger(__name__)


def at(epoch):
    return None if epoch is None else datetime.fromtimestamp(epoch, UTC)


def epoch(moment):
    return None if moment is None else moment.timestamp()


def clean(value):
    """The value without what Postgres refuses: a NUL character in a text, and a NaN or an infinity in JSON."""
    if isinstance(value, str):
        return REFUSED.sub("\ufffd", value)
    if isinstance(value, float):
        return value if math.isfinite(value) else str(value)
    if isinstance(value, dict):
        return {clean(key): clean(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [clean(item) for item in value]
    return value


def clean_filter(batches):
    return replace(
        batches, workflow=clean(batches.workflow), parameters=clean(batches.parameters)
    )


def pick(values, names):
    return {name: values[name] for name in names}


def on_threads(pool):
    """Run the method on a thread of the named pool, in one transaction: Django refuses a query on an event loop."""

    def decorate(method):
        @wraps(method)
        def call(self, *args, **kwargs):
            return (
                getattr(self, pool)
                .submit(self._transact, method, *args, **kwargs)
                .result()
            )

        return call

    return decorate


on_orm_thread = on_threads("_orm")
# The history has threads of its own, so a slow query does not hold back the writes of a running batch.
on_history_thread = on_threads("_history")


class DatabaseStateStore(StateStore):
    """Name it in the STATE_STORE setting of winslow. DJANGO_SETTINGS_MODULE
    names the Django settings that hold the database."""

    def __init__(self, orchestrator_config):
        super().__init__(orchestrator_config)
        if not apps.ready:
            # django.setup() would also apply LOGGING, and that can silence winslow.
            apps.populate(settings.INSTALLED_APPS)
        # Django loads the models only after the setup.
        from winslow_django import models

        self.db = models
        self.performance = PerformanceReader(models)
        self._orm = ThreadPoolExecutor(max_workers=8, thread_name_prefix="state-orm")
        self._history = ThreadPoolExecutor(
            max_workers=4, thread_name_prefix="state-history"
        )

    def _transact(self, method, *args, **kwargs):
        """Django closes old connections around a request. A thread of a pool
        has no request, so each call does the same."""
        close_old_connections()
        alias = router.db_for_write(self.db.Session)
        connection = connections[alias]
        # After a restart of the database, each thread holds a dead connection.
        if connection.connection is not None and not connection.is_usable():
            connection.close()
        try:
            with transaction.atomic(using=alias):
                return method(self, *args, **kwargs)
        finally:
            close_old_connections()

    # --- sessions

    @on_orm_thread
    def save_manifest(self, manifest):
        values = {
            "workflow": manifest.workflow_class,
            "parameters": manifest.workflow_values,
            "overrides": manifest.orchestrator_overrides,
            "user": manifest.user,
            "started_at": at(manifest.started_at),
            "ended_at": at(manifest.ended_at),
            "ended_by": manifest.ended_by,
            "outcome": manifest.outcome,
        }
        self.db.Session.objects.update_or_create(
            session_id=manifest.session_id, defaults=clean(values)
        )

    @classmethod
    def _manifest(cls, row):
        # Winslow reads neither the namespace nor the origin back. Each environment has its own database.
        return SessionManifest(
            session_id=row.session_id,
            workflow_class=row.workflow,
            workflow_namespace=None,
            origin=None,
            orchestrator_overrides=row.overrides,
            workflow_values=row.parameters,
            started_at=epoch(row.started_at),
            ended_at=epoch(row.ended_at),
            ended_by=row.ended_by,
            outcome=row.outcome,
            user=row.user,
        )

    @on_orm_thread
    def load_manifest(self, session_id):
        row = self.db.Session.objects.filter(session_id=session_id).first()
        return row and self._manifest(row)

    @on_orm_thread
    def list_open_manifests(self):
        return [
            self._manifest(row)
            for row in self.db.Session.objects.filter(ended_at=None).order_by(
                "session_id"
            )
        ]

    @on_orm_thread
    def mark_ended(self, session_id, ended_by=None):
        self._mark(session_id, "ended", ended_by)

    @on_orm_thread
    def mark_errored(self, session_id):
        self._mark(session_id, "error")

    def _mark(self, session_id, outcome, ended_by=None):
        self.db.Session.objects.filter(session_id=session_id).update(
            outcome=outcome, ended_by=ended_by, ended_at=datetime.now(UTC)
        )

    @on_orm_thread
    def save_status_snapshot(self, session_id, entry):
        session = self.db.Session.objects.only("id").get(session_id=session_id)
        self.db.StatusSnapshot.objects.update_or_create(
            session=session,
            key=entry.key,
            defaults={"status": entry.status, "checked_at": at(entry.checked_at)},
        )

    @on_orm_thread
    def load_status_snapshots(self, session_id):
        return {
            row.key: StatusSnapshot(
                key=row.key, status=row.status, checked_at=epoch(row.checked_at)
            )
            for row in self.db.StatusSnapshot.objects.filter(
                session__session_id=session_id
            )
        }

    # --- batches

    @on_orm_thread
    def save_batch(self, record):
        """Winslow saves a batch when it starts and again when it closes, and repeats a save that failed.
        A repeated save updates the executions, so their logs and details stay."""
        versions = [
            outcome["code_version"] for outcome in (record.outcomes or {}).values()
        ]
        values = {
            "session": self.db.Session.objects.only("id").get(
                session_id=record.session_id
            ),
            "action": record.action,
            "closed_status": record.closed_status,
            "code_version": versions[0] if versions else None,
            **pick(record.execution_options or dict.fromkeys(OPTIONS, False), OPTIONS),
            "roster": clean(record.tasks and list(record.tasks.items())),
            "user": clean(record.user),
            "credential": record.credential,
            "credential_id": clean(record.credential_id),
            "error": clean(record.error),
            "schema_version": record.schema_version,
            "created_at": at(record.created_at),
            "completed_at": at(record.completed_at),
        }
        batch, _ = self.db.Batch.objects.update_or_create(
            uuid=record.batch_uuid, defaults=values
        )
        if record.outcomes is not None:
            self._save_executions(batch, record)

    def _save_executions(self, batch, record):
        db, outcomes = self.db, record.outcomes
        rows = [
            db.TaskExecution(
                batch=batch,
                key=key,
                label=clean((record.tasks or {}).get(key, key)),
                started_at=at(outcome["started_at"]),
                message=clean(outcome["signal_message"]),
                context=clean(outcome["signal_context"]),
                **clean(pick(outcome, OUTCOME_FIELDS)),
            )
            for key, outcome in outcomes.items()
        ]
        executions = db.TaskExecution.objects.bulk_create(
            rows,
            update_conflicts=True,
            unique_fields=["batch", "key"],
            update_fields=[
                *OUTCOME_FIELDS,
                "label",
                "started_at",
                "message",
                "context",
            ],
        )
        db.TaskExecutionDetail.objects.bulk_create(
            [db.TaskExecutionDetail(execution=row) for row in executions],
            ignore_conflicts=True,
        )
        db.Phase.objects.filter(execution__batch=batch).delete()
        stored_phases = [
            (execution, position, phase)
            for execution, outcome in zip(executions, outcomes.values())
            for position, phase in enumerate(outcome["phases"])
        ]
        phases = db.Phase.objects.bulk_create(
            db.Phase(
                execution=execution,
                position=position,
                started_at=at(phase["started_at"]),
                completed_at=at(phase["completed_at"]),
                **pick(phase, ("phase", "status", "duration")),
            )
            for execution, position, phase in stored_phases
        )
        db.ConstraintSpan.objects.bulk_create(
            db.ConstraintSpan(
                phase=row,
                position=position,
                started_at=at(span["started_at"]),
                completed_at=at(span["completed_at"]),
                **pick(span, SPAN_FIELDS),
            )
            for row, (_, _, phase) in zip(phases, stored_phases)
            for position, span in enumerate(phase["constraint_spans"])
        )

    @on_orm_thread
    def load_batches(self, session_id):
        batches = self.db.Batch.objects.filter(session__session_id=session_id).order_by(
            "created_at", "id"
        )
        records = (
            self._readable_record(session_id, row)
            for row in batches.prefetch_related(self._ordered_executions())
        )
        return [record for record in records if record is not None]

    @classmethod
    def _readable_record(cls, session_id, row):
        """None for a batch of a newer winslow, so the other batches load."""
        try:
            return cls._record(session_id, row)
        except SerializationError:
            LOGGER.error(f"Batch {row.uuid} is left out.", exc_info=True)
            return None

    def _ordered_phases(self):
        spans = Prefetch(
            "constraint_spans", self.db.ConstraintSpan.objects.order_by("position")
        )
        return self.db.Phase.objects.order_by("position").prefetch_related(spans)

    def _ordered_executions(self):
        phases = Prefetch("phases", self._ordered_phases())
        return Prefetch(
            "executions",
            self.db.TaskExecution.objects.order_by("id").prefetch_related(phases),
        )

    @classmethod
    def _phase(cls, row):
        spans = [
            {
                **{name: getattr(span, name) for name in SPAN_FIELDS},
                "started_at": epoch(span.started_at),
                "completed_at": epoch(span.completed_at),
            }
            for span in row.constraint_spans.all()
        ]
        return {
            "phase": row.phase,
            "status": row.status,
            "started_at": epoch(row.started_at),
            "completed_at": epoch(row.completed_at),
            "duration": row.duration,
            "constraint_spans": spans,
        }

    @classmethod
    def _record(cls, session_id, row):
        outcomes = {
            execution.key: {
                **{name: getattr(execution, name) for name in OUTCOME_FIELDS},
                "started_at": epoch(execution.started_at),
                "signal_message": execution.message,
                "signal_context": execution.context,
                "code_version": row.code_version,
                "phases": [cls._phase(phase) for phase in execution.phases.all()],
            }
            for execution in row.executions.all()
        }
        return BatchRecord.from_stored(
            batch_uuid=row.uuid,
            session_id=session_id,
            action=row.action,
            created_at=epoch(row.created_at),
            execution_options={name: getattr(row, name) for name in OPTIONS},
            tasks=row.roster and dict(row.roster),
            closed_status=row.closed_status,
            completed_at=epoch(row.completed_at),
            user=row.user,
            credential=row.credential,
            credential_id=row.credential_id,
            error=row.error,
            outcomes=outcomes or None,
            schema_version=row.schema_version,
        )

    # --- the log and the detail of each execution

    def _details(self, batch_uuid, keys):
        rows = self.db.TaskExecutionDetail.objects.filter(
            execution__batch__uuid=batch_uuid, execution__key__in=keys
        )
        return rows.select_related("execution")

    def _update_details(self, batch_uuid, field, values_by_key):
        rows = list(self._details(batch_uuid, list(values_by_key)))
        for row in rows:
            setattr(row, field, values_by_key[row.execution.key])
        self.db.TaskExecutionDetail.objects.bulk_update(rows, [field], batch_size=500)

    @on_orm_thread
    def save_batch_logs(self, session_id, batch_uuid, logs_by_key):
        self._update_details(
            batch_uuid,
            "log",
            {key: clean("\n".join(lines)) for key, lines in logs_by_key.items()},
        )

    @on_orm_thread
    def load_batch_log(self, session_id, batch_uuid, task_key):
        row = self._details(batch_uuid, [task_key]).first()
        return row.log.split("\n") if row and row.log else []

    @on_orm_thread
    def save_batch_details(self, session_id, batch_uuid, details_by_key):
        """The phases of a detail have their own table, so the detail leaves them out."""
        captured = {
            key: clean(
                {name: value for name, value in detail.items() if name != "phases"}
            )
            for key, detail in details_by_key.items()
        }
        self._update_details(batch_uuid, "captured", captured)

    @on_orm_thread
    def load_batch_detail(self, session_id, batch_uuid, task_key):
        row = self._details(batch_uuid, [task_key]).first()
        if row is None or row.captured is None:
            return None
        phases = self._ordered_phases().filter(execution_id=row.execution_id)
        return {**row.captured, "phases": [self._phase(phase) for phase in phases]}

    # --- the performance history

    @on_history_thread
    def load_performance_workflows(self):
        return self.performance.workflows()

    @on_history_thread
    def load_performance_tasks(self, batches):
        return self.performance.tasks(clean_filter(batches))

    @on_history_thread
    def load_performance_batches(self, batches, task, page):
        return self.performance.batches(clean_filter(batches), clean(task), page)

    @on_history_thread
    def load_performance_steps(self, workflow, batch_uuid, task):
        return self.performance.steps(clean(workflow), clean(batch_uuid), clean(task))
