"""Trusted-local HTTP API for starting, inspecting and signalling runs."""

import re
from collections.abc import Iterable
from pathlib import Path
from typing import Annotated, Any
from uuid import UUID

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse, Response
from pydantic import BaseModel, Field, field_validator
from starlette.concurrency import run_in_threadpool
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from loom.documents import MAX_UPLOAD
from loom.local_worker import DEMO_TYPE, approval_timer
from loom.recovery_monitor import RecoveryMonitor
from loom.replay import InvalidWorkflowInput, canonical_json
from loom.store import Conflict, RecordedEvent, Store

TERMINAL = {"completed", "failed", "replay_error"}
# Event kinds that open a wait, keyed by the ID the matching resolver carries.
OPENS = {
    "activity_scheduled": ("activity", "step_id"),
    "activity_retry_scheduled": ("activity", "step_id"),
    "timer_scheduled": ("timer", "timer_id"),
    "signal_wait_scheduled": ("signal", "wait_id"),
}
CLOSES = {
    "activity_completed": ("activity", "step_id"),
    "timer_fired": ("timer", "timer_id"),
    "signal_consumed": ("signal", "wait_id"),
}


TOO_LARGE = "Send a request body no larger than 1 MiB."

MAX_BODY = (
    1024 * 1024
)  # JSON bodies (runs, signals, demo start); uploads have their own
LOCAL_HOSTS = ("127.0.0.1", "localhost", "[::1]")
_LIMITED = re.compile(r"/(runs(/[^/]+/signals/[^/]+)?|recovery/start)")
_SECURITY_HEADERS = (
    (b"x-frame-options", b"DENY"),
    (b"x-content-type-options", b"nosniff"),
    (b"referrer-policy", b"no-referrer"),
)


class LocalGuard:
    """Reject foreign Host headers (DNS rebinding) and oversized JSON bodies.

    Sends anti-framing headers. The body is counted as it streams, so an
    oversized body is cut off at the limit instead of buffered.
    """

    def __init__(self, app: ASGIApp, hosts: Iterable[str] | None) -> None:
        self.app = app
        self.hosts = None if hosts is None else {h.lower() for h in hosts}

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        headers = dict(scope["headers"])
        host = headers.get(b"host", b"").decode("latin-1").lower()
        host = (
            host[: host.find("]") + 1]
            if host.startswith("[")
            else host.split(":")[0].rstrip(".")
        )
        if self.hosts is not None and host not in self.hosts:
            return await self._reply(send, 421, "Unrecognized Host header.")
        limited = scope["method"] == "POST" and _LIMITED.fullmatch(scope["path"])
        declared = headers.get(b"content-length", b"")
        if limited and declared.isdigit() and int(declared) > MAX_BODY:
            return await self._reply(send, 413, TOO_LARGE)

        seen, exceeded, answered = 0, False, False

        async def counted() -> Message:
            nonlocal seen, exceeded
            message = await receive()
            if limited and message["type"] == "http.request":
                seen += len(message.get("body", b""))
                if seen > MAX_BODY:
                    exceeded = True
                    return {"type": "http.disconnect"}
            return message

        async def guarded(message: Message) -> None:
            nonlocal answered
            if exceeded:  # FastAPI turns the cut-off body into a 400; say 413 instead
                if not answered:
                    answered = True
                    await self._reply(send, 413, TOO_LARGE)
                return
            if message["type"] == "http.response.start":
                message["headers"] = [*message.get("headers", []), *_SECURITY_HEADERS]
            await send(message)

        await self.app(scope, counted, guarded)

    async def _reply(self, send: Send, status: int, detail: str) -> None:
        response = JSONResponse(
            {"detail": detail},
            status_code=status,
            headers={k.decode(): v.decode() for k, v in _SECURITY_HEADERS},
        )
        await response({"type": "http"}, None, send)  # type: ignore[arg-type]


# PostgreSQL text cannot hold NUL, and keys over the unique-index row limit fail.
Identifier = Annotated[
    str, Field(pattern=r"^[^\x00]*[^\s\x00][^\x00]*$", max_length=255)
]


MAX_JSON_DEPTH = 64  # deeper values are stored but cannot be serialized in responses


def json_value(value: Any) -> Any:
    level, depth = [value], 0
    while level:
        depth += 1
        if depth > MAX_JSON_DEPTH:
            raise ValueError(f"JSON is nested more than {MAX_JSON_DEPTH} levels")
        level = [
            child
            for item in level
            for child in (
                item.values()
                if isinstance(item, dict)
                else item
                if isinstance(item, list)
                else ()
            )
        ]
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


class RecoveryRequest(BaseModel):
    document: str = Field(min_length=1, max_length=120, pattern=r"\S")


class SignalRequest(BaseModel):
    signal_id: Identifier
    payload: Any = None

    _check_payload = field_validator("payload")(json_value)


def describe(run_id: UUID, history: list[RecordedEvent]) -> dict[str, Any]:
    """Derive a run summary from history alone."""
    waits: dict[tuple[str, str], dict[str, Any]] = {}
    unconsumed: dict[str, str] = {}
    terminal = None
    for event in history:
        payload = event.payload if isinstance(event.payload, dict) else {}
        if event.kind in OPENS:
            kind, key = OPENS[event.kind]
            waits[kind, payload[key]] = {"type": kind, "id": payload[key]} | {
                k: payload[k] for k in ("name", "seconds") if k in payload
            }
        elif event.kind in CLOSES:
            kind, key = CLOSES[event.kind]
            waits.pop((kind, payload[key]), None)
            if event.kind == "signal_consumed":
                unconsumed.pop(payload["signal_id"], None)
        elif event.kind == "signal_received":
            unconsumed[payload["signal_id"]] = payload["name"]
        elif event.kind in TERMINAL and terminal is None:
            terminal = event
    status = terminal.kind if terminal else "waiting" if waits else "running"
    return {
        "run_id": str(run_id),
        "status": status,
        "last_sequence": history[-1].sequence,
        "input": history[0].payload,
        "waiting_for": None if terminal or not waits else next(iter(waits.values())),
        "pending_signals": [{"signal_id": i, "name": n} for i, n in unconsumed.items()],
        "outcome": terminal.payload if terminal else None,
    }


def create_app(
    store: Store, allowed_hosts: Iterable[str] | None = LOCAL_HOSTS
) -> FastAPI:
    """Build the API. `allowed_hosts=None` accepts any Host header."""
    app = FastAPI(title="Loom", version="0.1.0")
    app.add_middleware(LocalGuard, hosts=allowed_hosts)

    @app.get("/", response_class=FileResponse, include_in_schema=False)
    def timeline() -> FileResponse:
        return FileResponse(
            Path(__file__).with_name("timeline.html"), media_type="text/html"
        )

    monitor = RecoveryMonitor()

    @app.get("/recovery", response_class=FileResponse, include_in_schema=False)
    def recovery_page() -> FileResponse:
        return FileResponse(
            Path(__file__).with_name("recovery.html"), media_type="text/html"
        )

    @app.get("/recovery/status")
    def recovery_status():
        return monitor.snapshot()

    @app.post("/recovery/upload", status_code=202)
    async def upload(request: Request, filename: str):
        if request.headers.get("content-type") != "application/octet-stream":
            raise HTTPException(415, "Use a binary upload.")
        if not 1 <= len(filename) <= 160 or Path(filename).suffix.lower() not in {
            ".pdf",
            ".txt",
            ".md",
        }:
            raise HTTPException(422, "Choose a PDF, TXT or Markdown document.")
        data = bytearray()
        async for chunk in request.stream():
            if len(data) + len(chunk) > MAX_UPLOAD:
                raise HTTPException(413, "Choose a document no larger than 2 MiB.")
            data.extend(chunk)
        if not data:
            raise HTTPException(422, "The document is empty.")
        if not await run_in_threadpool(monitor.start, store, Path(filename).name, data):
            raise HTTPException(409, "A recovery run is already active.")
        return {"accepted": True}

    @app.get("/recovery/artifacts/{artifact_id}")
    def open_artifact(artifact_id: str):
        content = monitor.artifact(artifact_id)
        if content is None:
            raise HTTPException(404, "Report unavailable for this run.")
        return Response(
            content,
            media_type="text/plain; charset=utf-8",
            headers={
                "Content-Disposition": 'inline; filename="document-review.txt"',
                "Cache-Control": "no-store",
                "X-Content-Type-Options": "nosniff",
                "Content-Security-Policy": "sandbox; default-src 'none'",
            },
        )

    @app.post("/recovery/start", status_code=202)
    def recovery_start(body: RecoveryRequest):
        if not monitor.start(store, body.document):
            raise HTTPException(409, "A recovery run is already active.")
        return {"accepted": True}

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
        if body.workflow_type == DEMO_TYPE:
            try:
                approval_timer(body.input)
            except InvalidWorkflowInput as error:
                raise HTTPException(422, str(error)) from error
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
        try:
            sequence = store.signal(run_id, body.signal_id, "approval", body.payload)
        except LookupError as error:  # also covers a run unknown to this store
            raise HTTPException(404, f"Run {run_id} not found") from error
        except Conflict as error:
            raise HTTPException(409, str(error)) from error
        return {"sequence": sequence}

    return app
