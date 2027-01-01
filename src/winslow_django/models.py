"""The winslow state as tables: one model per dataclass, one row per object.

Session <- SessionManifest       TaskExecution <- TaskOutcome and TaskInfo    Phase <- PhaseInfo
Batch <- BatchRecord             TaskExecutionDetail <- RecordDetail and the log      ConstraintSpan <- ConstraintInfo
StatusSnapshot <- StatusSnapshot
"""

from django.db import models


class Session(models.Model):
    session_id = models.CharField(max_length=200)
    workflow = models.CharField(max_length=200)
    parameters = models.JSONField(null=True)
    overrides = models.JSONField(null=True)
    # In raw SQL, user is the name of the database role.
    user = models.TextField(null=True, db_column="user_name")
    started_at = models.DateTimeField()
    ended_at = models.DateTimeField(null=True)
    ended_by = models.TextField(null=True)
    outcome = models.CharField(max_length=20, null=True)

    class Meta:
        # A constraint has one index. unique=True on the field would add a second one, for LIKE.
        constraints = [
            models.UniqueConstraint(
                fields=["session_id"], name="winslow_one_session_per_id"
            )
        ]
        indexes = [
            models.Index(
                fields=["workflow", "started_at"], name="winslow_session_by_workflow"
            )
        ]


class StatusSnapshot(models.Model):
    session = models.ForeignKey(
        Session, models.CASCADE, related_name="snapshots", db_index=False
    )
    key = models.CharField(max_length=200)
    status = models.CharField(max_length=30)
    checked_at = models.DateTimeField()

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["session", "key"], name="winslow_one_snapshot_per_key"
            )
        ]


class Batch(models.Model):
    uuid = models.CharField(max_length=64)
    session = models.ForeignKey(Session, models.CASCADE, related_name="batches")
    action = models.CharField(max_length=20)
    # Null while the batch runs.
    closed_status = models.CharField(max_length=20, null=True)
    code_version = models.TextField(null=True)
    dry_run = models.BooleanField(default=False)
    force_run = models.BooleanField(default=False)
    force_success = models.BooleanField(default=False)
    disable_concurrency = models.BooleanField(default=False)
    # [[task key, label]] in run order. A batch that never closed has no executions,
    # and restore needs its tasks.
    roster = models.JSONField(null=True)
    # In raw SQL, user is the name of the database role.
    user = models.TextField(null=True, db_column="user_name")
    credential = models.CharField(max_length=20, null=True)
    credential_id = models.TextField(null=True)
    error = models.TextField(null=True)
    schema_version = models.IntegerField(default=1)
    created_at = models.DateTimeField(db_index=True)
    completed_at = models.DateTimeField(null=True)

    class Meta:
        verbose_name_plural = "batches"
        constraints = [
            models.UniqueConstraint(fields=["uuid"], name="winslow_one_batch_per_uuid")
        ]


class TaskExecution(models.Model):
    """One task instance in one batch."""

    batch = models.ForeignKey(
        Batch, models.CASCADE, related_name="executions", db_index=False
    )
    key = models.CharField(max_length=200)
    # Every instance of a parameterized task shares the name.
    name = models.CharField(max_length=200)
    label = models.TextField()
    parameters = models.JSONField(null=True)
    # The place in the run order.
    index = models.IntegerField()
    is_noop = models.BooleanField(default=False)
    status = models.CharField(max_length=30)
    message = models.TextField(blank=True)
    context = models.JSONField(null=True)
    last_log = models.TextField(blank=True)
    started_at = models.DateTimeField(null=True)
    # First phase start to last phase end, waits included. Null when no phase ran.
    duration = models.FloatField(null=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["batch", "key"], name="winslow_one_execution_per_key"
            ),
            models.CheckConstraint(
                condition=~models.Q(name=""), name="winslow_execution_has_name"
            ),
        ]
        indexes = [
            models.Index(fields=["name", "batch"], name="winslow_execution_by_name")
        ]


class Phase(models.Model):
    execution = models.ForeignKey(
        TaskExecution, models.CASCADE, related_name="phases", db_index=False
    )
    position = models.PositiveSmallIntegerField()
    phase = models.CharField(max_length=30)
    # The task status at the end of the phase. Null while the phase is open.
    status = models.CharField(max_length=30, null=True)
    started_at = models.DateTimeField()
    completed_at = models.DateTimeField(null=True)
    duration = models.FloatField(null=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["execution", "position"], name="winslow_one_phase_per_position"
            )
        ]


class ConstraintSpan(models.Model):
    """One constraint of a phase, or the hook of the task."""

    phase = models.ForeignKey(
        Phase, models.CASCADE, related_name="constraint_spans", db_index=False
    )
    position = models.PositiveSmallIntegerField()
    name = models.CharField(max_length=200)
    result = models.CharField(max_length=10)
    started_at = models.DateTimeField()
    completed_at = models.DateTimeField()
    duration = models.FloatField()

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["phase", "position"], name="winslow_one_constraint_per_position"
            )
        ]


class TaskExecutionDetail(models.Model):
    """The large values of an execution, which only the detail view reads."""

    execution = models.OneToOneField(
        TaskExecution, models.CASCADE, primary_key=True, related_name="detail"
    )
    # RecordDetail without its phases, which have their own table.
    captured = models.JSONField(null=True)
    log = models.TextField(blank=True)
