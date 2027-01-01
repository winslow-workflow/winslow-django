"""Builders of the records that winslow gives to a state store."""

from datetime import UTC, datetime

from winslow.state import BatchRecord, SessionManifest

START = datetime(2026, 1, 5, 9, tzinfo=UTC)
OPTIONS = {
    "dry_run": False,
    "force_run": False,
    "force_success": False,
    "disable_concurrency": False,
}


def build_times(seconds):
    at = START.timestamp()
    return {"started_at": at, "completed_at": at + seconds, "duration": seconds}


def build_span(name, seconds, result="passed"):
    return {"name": name, "result": result, **build_times(seconds)}


def build_phase(name, seconds, status="RUNNING", spans=()):
    times = build_times(seconds)
    return {"phase": name, "status": status, "constraint_spans": list(spans), **times}


def build_outcome(name, index, *phases, status="COMPLETED", **overrides):
    values = {
        "status": status,
        "duration": sum(phase["duration"] for phase in phases) if phases else None,
        "last_log": "",
        "parameters": None,
        "name": name,
        "index": index,
        "is_noop": False,
        "started_at": phases[0]["started_at"] if phases else None,
        "signal_message": "",
        "signal_context": None,
        "code_version": "r1",
        "phases": list(phases),
    }
    return {**values, **overrides}


def build_manifest(session_id="s1", workflow="etl", parameters=None, **overrides):
    values = {
        "session_id": session_id,
        "workflow_class": workflow,
        "workflow_namespace": None,
        "origin": None,
        "orchestrator_overrides": None,
        "workflow_values": parameters,
        "started_at": START.timestamp(),
        "ended_at": None,
    }
    return SessionManifest(**{**values, **overrides})


def build_batch(uuid, outcomes, session_id="s1", at=START, action="RUN", **options):
    """A closed batch."""
    return BatchRecord(
        batch_uuid=uuid,
        session_id=session_id,
        action=action,
        created_at=at.timestamp(),
        execution_options={**OPTIONS, **options},
        tasks={key: f"{key} label" for key in outcomes},
        closed_status="COMPLETED",
        completed_at=at.timestamp() + 60,
        outcomes=outcomes,
    )
