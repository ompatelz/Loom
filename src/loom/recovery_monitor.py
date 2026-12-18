"""Live observations for the local two-process recovery demonstration."""

import json
import logging
import os
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock, Thread


def record(path: Path | None, actor: str, event: str, **details: object) -> None:
    if path is None:
        return
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute(
            "INSERT INTO events VALUES (?, ?, ?, ?, ?)",
            (
                datetime.now(UTC).isoformat(),
                actor,
                os.getpid(),
                event,
                json.dumps(details),
            ),
        )


class RecoveryMonitor:
    """Keep the latest demo's bounded observation journal for this API process."""

    def __init__(self):
        self.lock = Lock()
        self.directory = None
        self.active = False

    def start(self, store, document, data=None):
        with self.lock:
            if self.active:
                return False
            if self.directory is not None:
                self.directory.cleanup()
            self.directory = TemporaryDirectory(prefix="loom-monitor-")
            if data is not None:
                (Path(self.directory.name) / "upload.bin").write_bytes(data)
            path = Path(self.directory.name) / "events.db"
            with closing(sqlite3.connect(path)) as conn, conn:
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS events (at, actor, pid, event, details)"
                )
                conn.execute("DELETE FROM events")
            record(path, "Application", "submitted", document=document)
            self.active = True
            Thread(target=self._run, args=(store, document, path), daemon=True).start()
            return True

    def _run(self, store, document, path):
        from loom.recovery_demo import run_demo

        try:
            report = run_demo(store, document=document, journal=path)
            record(
                path,
                "Application",
                "verified",
                rows=report["effect_rows"],
                artifact_id=report["attempts"][0]["artifact_id"],
            )
        except Exception:
            logging.getLogger(__name__).exception("Recovery demonstration failed")
            record(path, "Application", "failed")
        finally:
            with self.lock:
                self.active = False

    def artifact(self, artifact_id):
        with self.lock:
            if not self.directory:
                return None
            path = Path(self.directory.name) / "effects.sqlite"
            if not path.is_file():
                return None
            with closing(sqlite3.connect(path)) as db:
                if not db.execute(
                    "SELECT 1 FROM sqlite_master WHERE name='effects'"
                ).fetchone():
                    return None
                row = db.execute(
                    "SELECT report FROM effects WHERE artifact_id = ?", (artifact_id,)
                ).fetchone()
                return row[0] if row else None

    def snapshot(self):
        with self.lock:
            events = []
            if self.directory:
                with closing(
                    sqlite3.connect(Path(self.directory.name) / "events.db")
                ) as conn:
                    for at, actor, pid, event, details in conn.execute(
                        "SELECT * FROM events ORDER BY rowid"
                    ):
                        events.append(
                            dict(
                                at=at,
                                actor=actor,
                                pid=pid,
                                event=event,
                                details=json.loads(details),
                            )
                        )
            return {"active": self.active, "events": events}
