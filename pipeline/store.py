"""SQLite owns the queue, step state, and references to published files."""

import json
import os
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path
from typing import NamedTuple

DATA = Path(os.environ.get("PIPELINE_DATA", "/data"))
CONVERSION = {"step": "convert", "params": {"output_format": "json"}}
VALIDATION = {"step": "validate", "params": {"expected_type": "csv"}}


class ClaimedStep(NamedTuple):
    job_id: str
    input_file: str
    position: int
    name: str
    attempt: int


@contextmanager
def database():
    with closing(sqlite3.connect(DATA / "jobs.sqlite3", timeout=10)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys = ON")
        with db:
            yield db


def initialize():
    DATA.mkdir(parents=True, exist_ok=True)
    with database() as db:
        # Both services initialize the volume. Inspect and upgrade under one write lock.
        db.execute("BEGIN IMMEDIATE")
        db.execute("""
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY,
                owner_id TEXT NOT NULL,
                input_file TEXT NOT NULL,
                original_name TEXT NOT NULL,
                input_bytes INTEGER NOT NULL,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                state TEXT NOT NULL DEFAULT 'PENDING',
                result_file TEXT
            )
        """)
        db.execute("CREATE INDEX IF NOT EXISTS queued ON jobs(state, created_at)")
        columns = {row["name"] for row in db.execute("PRAGMA table_info(jobs)")}
        if "owner_id" not in columns:
            db.execute("ALTER TABLE jobs ADD COLUMN owner_id TEXT")

        columns = {row["name"] for row in db.execute("PRAGMA table_info(steps)")}
        if "position" in columns:
            return
        if columns:
            db.execute("ALTER TABLE steps RENAME TO legacy_steps")
        db.execute("""
            CREATE TABLE steps (
                job_id TEXT NOT NULL REFERENCES jobs(id),
                position INTEGER NOT NULL,
                definition TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'PENDING',
                attempts INTEGER NOT NULL DEFAULT 0,
                error TEXT,
                validated_type TEXT,
                validated_bytes INTEGER,
                PRIMARY KEY (job_id, position)
            )
        """)
        if columns:
            db.execute("""
                INSERT INTO steps(job_id, position, definition, state, attempts, error)
                SELECT job_id, 0, definition, state, attempts, error FROM legacy_steps
            """)
            db.execute("DROP TABLE legacy_steps")


def enqueue(job_id, owner_id, input_file, original_name, size, steps):
    with database() as db:
        db.execute(
            "INSERT INTO jobs(id, owner_id, input_file, original_name, input_bytes) VALUES (?, ?, ?, ?, ?)",
            (job_id, owner_id, input_file, original_name, size),
        )
        db.executemany("INSERT INTO steps(job_id, position, definition) VALUES (?, ?, ?)",
                       ((job_id, i, json.dumps(step)) for i, step in enumerate(steps)))


def lookup(job_id, owner_id):
    with database() as db:
        db.execute("BEGIN")  # The job and its steps must come from the same snapshot.
        job = db.execute("SELECT * FROM jobs WHERE id = ? AND owner_id = ?", (job_id, owner_id)).fetchone()
        if job is None:
            return None
        steps = db.execute("""
            SELECT position, definition, state, attempts, error FROM steps
            WHERE job_id = ? ORDER BY position
        """, (job_id,)).fetchall()
        return {**job, "steps": steps}


def fail(db, job_id, position, error):
    db.execute("UPDATE steps SET state = 'FAILED', error = ? WHERE job_id = ? AND position = ?",
               (error, job_id, position))
    db.execute("""
        UPDATE steps SET state = 'SKIPPED'
        WHERE job_id = ? AND position > ? AND state = 'PENDING'
    """, (job_id, position))
    db.execute("UPDATE jobs SET state = 'FAILED', result_file = NULL WHERE id = ?", (job_id,))


def start_step(db, job_id, input_file, position):
    row = db.execute("""
        UPDATE steps SET state = 'RUNNING', attempts = attempts + 1
        WHERE job_id = ? AND position = ? RETURNING definition, attempts
    """, (job_id, position)).fetchone()
    return ClaimedStep(job_id, input_file, position, json.loads(row["definition"])["step"], row["attempts"])


def claim():
    """Called only by the lock holder, between jobs."""
    with database() as db:
        db.execute("BEGIN IMMEDIATE")
        # Only a predecessor could have left a running step at this point.
        active = db.execute("""
            SELECT j.id, j.input_file, s.position, s.definition, s.attempts
            FROM jobs j JOIN steps s ON s.job_id = j.id
            WHERE j.state = 'PROCESSING' AND s.state = 'RUNNING'
        """).fetchone()
        if active is not None:
            if active["attempts"] < 2:
                return start_step(db, active["id"], active["input_file"], active["position"])
            name = json.loads(active["definition"])["step"]
            operation = "Validation" if name == "validate" else "Conversion"
            fail(db, active["id"], active["position"], f"{operation} interrupted on both attempts")

        job = db.execute("""
            SELECT id, input_file FROM jobs WHERE state = 'PENDING' ORDER BY created_at, rowid LIMIT 1
        """).fetchone()
        if job is None:
            return None
        db.execute("UPDATE jobs SET state = 'PROCESSING' WHERE id = ?", (job["id"],))
        return start_step(db, job["id"], job["input_file"], 0)


def advance_after_validation(step, size):
    with database() as db:
        db.execute("""
            UPDATE steps SET state = 'COMPLETED', validated_type = 'csv', validated_bytes = ?
            WHERE job_id = ? AND position = ?
        """, (size, step.job_id, step.position))
        return start_step(db, step.job_id, step.input_file, step.position + 1)


def publish(step, result):
    with database() as db:
        db.execute("UPDATE steps SET state = 'COMPLETED' WHERE job_id = ? AND position = ?",
                   (step.job_id, step.position))
        db.execute("UPDATE jobs SET state = 'COMPLETED', result_file = ? WHERE id = ?",
                   (result, step.job_id))
