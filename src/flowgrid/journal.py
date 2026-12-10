"""SQLite-backed execution event journal. It records metadata, not task results."""
from __future__ import annotations

import sqlite3
import time
from pathlib import Path

from .engine import State


class RunJournal:
    def __init__(self, path: str | Path):
        self.path = str(path)
        self._db = sqlite3.connect(self.path)
        self._db.execute("PRAGMA foreign_keys = ON")
        self._db.executescript("""
            CREATE TABLE IF NOT EXISTS runs (
                run_id TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                started_at REAL NOT NULL,
                finished_at REAL
            );
            CREATE TABLE IF NOT EXISTS events (
                sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
                task_name TEXT NOT NULL,
                state TEXT NOT NULL,
                attempts INTEGER NOT NULL,
                error TEXT,
                recorded_at REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS events_by_run ON events(run_id, sequence);
        """)
        self._db.commit()

    def begin_run(self, run_id: str, task_names: list[str]) -> None:
        if not run_id or not run_id.strip():
            raise ValueError("run ID must be non-empty")
        with self._db:
            self._db.execute(
                "INSERT INTO runs(run_id, status, started_at) VALUES (?, 'running', ?)",
                (run_id, time.time()),
            )

    def record(self, run_id: str, task_name: str, state: State, attempts: int,
               error: str | None) -> None:
        with self._db:
            self._db.execute(
                "INSERT INTO events(run_id, task_name, state, attempts, error, recorded_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (run_id, task_name, state.value, attempts, error, time.time()),
            )

    def finish_run(self, run_id: str, status: str) -> None:
        if status not in {"succeeded", "failed"}:
            raise ValueError("run status must be succeeded or failed")
        with self._db:
            cursor = self._db.execute(
                "UPDATE runs SET status = ?, finished_at = ? WHERE run_id = ?",
                (status, time.time(), run_id),
            )
            if cursor.rowcount != 1:
                raise KeyError(f"unknown run: {run_id}")

    def run_status(self, run_id: str) -> str | None:
        row = self._db.execute("SELECT status FROM runs WHERE run_id = ?", (run_id,)).fetchone()
        return None if row is None else str(row[0])

    def events(self, run_id: str) -> list[dict[str, object]]:
        rows = self._db.execute(
            "SELECT task_name, state, attempts, error FROM events WHERE run_id = ? ORDER BY sequence",
            (run_id,),
        ).fetchall()
        return [
            {"task_name": row[0], "state": row[1], "attempts": row[2], "error": row[3]}
            for row in rows
        ]

    def close(self) -> None:
        self._db.close()

    def __enter__(self) -> "RunJournal":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()
