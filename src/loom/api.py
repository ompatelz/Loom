"""Trusted-local HTTP API for starting, inspecting and signalling runs."""

from typing import Annotated, Any
from uuid import UUID

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, field_validator

from loom.replay import canonical_json
from loom.store import Conflict, RecordedEvent, Store

# Reconcile these tables with the store/replay owner's event kinds.
TERMINAL = {
    "completed": "completed",
    "failed": "failed",
    "cancelled": "cancelled",
    "timed_out": "timed_out",
}
WAITS = {
    "activity_scheduled": "activity",
    "activity_retry_scheduled": "activity",
    "timer_scheduled": "timer",
    "approval_requested": "signal",
}
RESOLVED = {"activity_completed", "timer_fired", "signal_received"}


Identifier = Annotated[str, Field(pattern=r"\S")]


def json_value(value: Any) -> Any:
    try:
        canonical_json(value)  # rejects NaN/Infinity and non-JSON types
    except (TypeError, ValueError) as error:
        raise ValueError(f"Not a finite JSON value: {error}") from error
    return value


class StartRequest(BaseModel):
    workflow_id: Identifier
    workflow_type: Identifier
    queue: Identifier = "default"
    input: Any = None

    _check_input = field_validator("input")(json_value)


class SignalRequest(BaseModel):
    signal_id: Identifier
    payload: Any = None

    _check_payload = field_validator("payload")(json_value)


def describe(run_id: UUID, history: list[RecordedEvent]) -> dict[str, Any]:
    """Derive a run summary from history alone."""
    last = history[-1]
    status, waiting_for, outcome = "running", None, None
    if last.kind in TERMINAL:
        status, outcome = TERMINAL[last.kind], last.payload
    elif last.kind in WAITS:
        status = "waiting"
        waiting_for = {"type": WAITS[last.kind]}
        if isinstance(last.payload, dict):
            waiting_for |= {
                k: last.payload[k] for k in ("step_id", "name") if k in last.payload
            }
    return {
        "run_id": str(run_id),
        "status": status,
        "last_sequence": last.sequence,
        "input": history[0].payload,
        "waiting_for": waiting_for,
        "outcome": outcome,
    }


def create_app(store: Store) -> FastAPI:
    app = FastAPI(title="Loom", version="0.1.0")

    @app.exception_handler(RequestValidationError)
    def invalid(_: Request, error: RequestValidationError) -> JSONResponse:
        # Drop "input"/"ctx": echoing a rejected NaN back is itself unserializable.
        detail = [
            {"loc": e["loc"], "msg": e["msg"], "type": e["type"]}
            for e in error.errors()
        ]
        return JSONResponse({"detail": detail}, status_code=422)

    def events(run_id: UUID) -> list[RecordedEvent]:
        history = store.history(run_id)
        if not history:
            raise HTTPException(404, f"Run {run_id} not found")
        return history

    @app.post("/runs")
    def start(body: StartRequest) -> dict[str, str]:
        try:
            run_id = store.start(
                body.workflow_id, body.workflow_type, body.queue, body.input
            )
        except Conflict as error:
            raise HTTPException(409, str(error)) from error
        return {"run_id": str(run_id)}

    @app.get("/runs/{run_id}")
    def get_run(run_id: UUID) -> dict[str, Any]:
        return describe(run_id, events(run_id))

    @app.get("/runs/{run_id}/history")
    def get_history(run_id: UUID) -> dict[str, Any]:
        return {
            "run_id": str(run_id),
            "events": [
                {"sequence": e.sequence, "kind": e.kind, "payload": e.payload}
                for e in events(run_id)
            ],
        }

    @app.post("/runs/{run_id}/signals/approval")
    def approve(run_id: UUID, body: SignalRequest) -> dict[str, int]:
        events(run_id)
        try:
            sequence = store.signal(run_id, body.signal_id, "approval", body.payload)
        except Conflict as error:
            raise HTTPException(409, str(error)) from error
        return {"sequence": sequence}

    return app
