"""Demonstrate recovery after a separate worker exits after committing an effect."""

import argparse
import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from dataclasses import asdict
from datetime import timedelta
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from uuid import UUID, uuid4

from loom.demo import review
from loom.documents import make_report
from loom.recovery_monitor import record
from loom.replay import Activity, JSONValue, canonical_json
from loom.store import Lease, Store
from loom.worker import work_once

CRASH_EXIT_CODE = 77


def _generate(
    path: Path, lease: Lease, activity: Activity, crash: bool, journal: Path | None
) -> JSONValue:
    actor = "Worker A" if crash else "Worker B"
    record(journal, actor, "claimed", task=activity.name, attempt=lease.attempt)
    request = canonical_json(activity.arguments)
    key = (str(lease.run_id), activity.step_id)
    with closing(sqlite3.connect(path)) as db, db:
        inserted = db.execute(
            "INSERT INTO effects (run_id, step_id, request, artifact_id) VALUES (?, ?, ?, ?) ON CONFLICT (run_id, step_id) DO NOTHING",
            (*key, request, uuid4().hex),
        ).rowcount
        saved_request, artifact_id = db.execute(
            "SELECT request, artifact_id FROM effects WHERE run_id = ? AND step_id = ?",
            key,
        ).fetchone()
        uploaded = journal is not None and (journal.parent / "upload.bin").is_file()
        if inserted and uploaded:
            try:
                content = make_report(
                    activity.arguments["document"],
                    (journal.parent / "upload.bin").read_bytes(),
                )
            except Exception as error:
                record(
                    journal,
                    actor,
                    "document_error",
                    message="Cannot extract text. Use UTF-8 text or an unencrypted text PDF of up to 100 pages.",
                )
                raise ValueError("Document processing failed") from error
            db.execute(
                "UPDATE effects SET report = ?, digest = ? WHERE artifact_id = ?",
                (content, sha256(content).hexdigest(), artifact_id),
            )
        if request != saved_request:
            raise ValueError("The effect key already has a different request")

    record(
        journal,
        actor,
        "saved" if inserted else "reused",
        artifact_id=artifact_id,
        attempt=lease.attempt,
        has_report=uploaded,
    )
    print(
        json.dumps(
            {
                "attempt": lease.attempt,
                "created": bool(inserted),
                "artifact_id": artifact_id,
            }
        ),
        flush=True,
    )
    if crash:
        os._exit(CRASH_EXIT_CODE)
    return {"artifact_id": artifact_id}


def _worker(
    store: Store,
    queue: str,
    run_id: UUID,
    path: Path,
    crash: bool,
    journal: Path | None,
) -> None:
    actor = "Worker A" if crash else "Worker B"
    record(journal, actor, "online", queue=queue)

    def record_review(lease: Lease, activity: Activity):
        record(
            journal,
            actor,
            "reviewing",
            task=activity.name,
            attempt=lease.attempt,
            artifact_id=activity.arguments["artifact_id"],
        )
        if journal is not None and (journal.parent / "upload.bin").is_file():
            with closing(sqlite3.connect(path)) as db:
                content, digest = db.execute(
                    "SELECT report, digest FROM effects WHERE artifact_id = ?",
                    (activity.arguments["artifact_id"],),
                ).fetchone()
            if sha256(content).hexdigest() != digest:
                raise ValueError("Saved report digest mismatch")
            record(journal, actor, "report_checked", sha256=digest, size=len(content))
        return {"reviewed": True}

    activities = {
        "generate_artifact": lambda lease, activity: _generate(
            path, lease, activity, crash, journal
        ),
        "record_review": record_review,
    }
    deadline = monotonic() + 15
    while monotonic() < deadline:
        if not work_once(
            store, queue, {"review": review}, activities, lease_for=timedelta(seconds=3)
        ):
            sleep(0.1)
        history = store.history(run_id)
        if history[-1].kind in {"completed", "failed"}:
            return
    raise TimeoutError("Recovery demo worker did not finish before its deadline")


def run_demo(
    store: Store, *, document: str = "review-me.txt", journal: Path | None = None
) -> dict:
    store.migrate()
    queue = f"recovery-{uuid4()}"
    review_input = {"document": document}
    run_id = store.start(queue, "review", queue, review_input)
    with TemporaryDirectory(prefix="loom-effects-") as tmp:
        path = (journal.parent if journal else Path(tmp)) / "effects.sqlite"
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("""CREATE TABLE effects (run_id TEXT, step_id TEXT, request TEXT,
                         artifact_id TEXT UNIQUE, report BLOB, digest TEXT, PRIMARY KEY (run_id, step_id))""")
        command = [
            sys.executable,
            "-m",
            "loom.recovery_demo",
            "--worker",
            queue,
            "--run-id",
            str(run_id),
            "--effects",
            str(path),
        ]
        record(journal, "Application", "queued", run_id=str(run_id), document=document)
        if journal is not None:
            command.extend(["--journal", str(journal)])
        env = {**os.environ, "LOOM_DSN": store.dsn}
        crashed = subprocess.run(
            [*command, "--crash"], capture_output=True, text=True, timeout=20, env=env
        )
        if crashed.returncode != CRASH_EXIT_CODE:
            raise RuntimeError(
                f"Expected worker crash after effect commit: {crashed.stderr}"
            )
        before_history = store.history(run_id)
        before = [event.kind for event in before_history]
        if before != ["started", "activity_scheduled"]:
            raise RuntimeError(
                f"An unexpected event committed before the crash: {before}"
            )
        first_attempt = json.loads(crashed.stdout)
        expected_effect = (
            str(run_id),
            "generate",
            canonical_json(review_input),
            first_attempt["artifact_id"],
        )
        with closing(sqlite3.connect(path)) as db:
            before_effects = db.execute(
                "SELECT run_id, step_id, request, artifact_id FROM effects"
            ).fetchall()
        if before_effects != [expected_effect]:
            raise RuntimeError(
                "A committed effect was missing or incorrect after the crash"
            )

        record(
            journal,
            "Supervisor",
            "crashed",
            exit_code=crashed.returncode,
            rows=len(before_effects),
            artifact_id=first_attempt["artifact_id"],
        )
        recovered = subprocess.run(
            command, check=True, capture_output=True, text=True, timeout=20, env=env
        )
        attempts = [first_attempt, json.loads(recovered.stdout)]
        history = store.history(run_id)
        with closing(sqlite3.connect(path)) as db:
            effects = db.execute(
                "SELECT run_id, step_id, request, artifact_id FROM effects"
            ).fetchall()
        if (
            effects != before_effects
            or [row["attempt"] for row in attempts] != [1, 2]
            or [row["created"] for row in attempts] != [True, False]
            or attempts[0]["artifact_id"] != attempts[1]["artifact_id"]
        ):
            raise RuntimeError("Recovery did not produce two attempts and one effect")
        artifact = {"artifact_id": first_attempt["artifact_id"]}
        expected_recovery = [
            ("activity_completed", {"step_id": "generate", "result": artifact}),
            (
                "activity_scheduled",
                {"step_id": "review", "name": "record_review", "arguments": artifact},
            ),
            ("activity_completed", {"step_id": "review", "result": {"reviewed": True}}),
            ("completed", {"reviewed": True}),
        ]
        if (
            history[:2] != before_history
            or [(event.kind, event.payload) for event in history[2:]]
            != expected_recovery
        ):
            raise RuntimeError(
                "The committed recovery history did not use the saved effect"
            )
        return {
            "run_id": str(run_id),
            "crash_exit_code": crashed.returncode,
            "history_before_recovery": [asdict(event) for event in before_history],
            "effect_rows_after_crash": len(before_effects),
            "effect_rows": len(effects),
            "attempts": attempts,
            "history": [asdict(event) for event in history],
        }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker", help=argparse.SUPPRESS)
    parser.add_argument("--run-id", type=UUID, help=argparse.SUPPRESS)
    parser.add_argument("--effects", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--journal", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--crash", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    dsn = os.environ.get("LOOM_DSN")
    if not dsn:
        parser.error("Set LOOM_DSN to a PostgreSQL database for the demo")
    if args.worker and args.run_id and args.effects:
        _worker(
            Store(dsn), args.worker, args.run_id, args.effects, args.crash, args.journal
        )
    elif args.worker or args.run_id or args.effects or args.crash:
        parser.error("Invalid demo worker arguments")
    else:
        print(json.dumps(run_demo(Store(dsn)), indent=2))


if __name__ == "__main__":
    main()
