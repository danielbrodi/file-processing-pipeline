"""SQLite owns the queue, step state, and references to published files."""

import json
import os
import sqlite3
from contextlib import closing, contextmanager
from datetime import UTC, datetime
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
        if "input_file" in columns:
            return
        if "position" in columns:
            for column in ("input_file", "output_file", "started_at", "finished_at"):
                db.execute(f"ALTER TABLE steps ADD COLUMN {column} TEXT")
        else:
            create_ordered_steps(db, legacy=bool(columns))

        # Both previous versions read the original upload for every attempted step.
        # Only successful validation and publication establish an output reference.
        db.execute("""
            UPDATE steps SET input_file = jobs.input_file,
                output_file = CASE
                    WHEN steps.state = 'COMPLETED' AND json_extract(definition, '$.step') = 'validate'
                        THEN jobs.input_file
                    WHEN steps.state = 'COMPLETED' AND jobs.state = 'COMPLETED' THEN jobs.result_file
                END
            FROM jobs WHERE steps.job_id = jobs.id AND steps.attempts > 0
        """)


def create_ordered_steps(db, *, legacy):
    if legacy:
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
            input_file TEXT,
            output_file TEXT,
            started_at TEXT,
            finished_at TEXT,
            PRIMARY KEY (job_id, position)
        )
    """)
    if legacy:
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
    db.execute("UPDATE steps SET state = 'FAILED', error = ?, finished_at = ? WHERE job_id = ? AND position = ?",
               (error, datetime.now(UTC).isoformat(), job_id, position))
    db.execute("""
        UPDATE steps SET state = 'SKIPPED'
        WHERE job_id = ? AND position > ? AND state = 'PENDING'
    """, (job_id, position))
    db.execute("UPDATE jobs SET state = 'FAILED', result_file = NULL WHERE id = ?", (job_id,))


def start_step(db, job_id, position, started_at):
    row = db.execute("""
        UPDATE steps SET state = 'RUNNING', attempts = attempts + 1, started_at = ?,
            input_file = CASE
                WHEN state = 'RUNNING' THEN input_file
                WHEN position = 0 THEN (SELECT input_file FROM jobs WHERE id = steps.job_id)
                ELSE (SELECT prev.output_file FROM steps AS prev
                      WHERE prev.job_id = steps.job_id AND prev.position = steps.position - 1
                        AND prev.state = 'COMPLETED')
            END
        WHERE job_id = ? AND position = ? RETURNING input_file, definition, attempts
    """, (started_at, job_id, position)).fetchone()
    return ClaimedStep(job_id, row["input_file"], position, json.loads(row["definition"])["step"], row["attempts"])


def claim():
    """Called only by the lock holder, between jobs."""
    with database() as db:
        db.execute("BEGIN IMMEDIATE")
        # Only a predecessor could have left a running step at this point.
        active = db.execute("""
            SELECT j.id, s.position, s.definition, s.attempts
            FROM jobs j JOIN steps s ON s.job_id = j.id
            WHERE j.state = 'PROCESSING' AND s.state = 'RUNNING'
        """).fetchone()
        if active is not None:
            if active["attempts"] < 2:
                return start_step(db, active["id"], active["position"], datetime.now(UTC).isoformat())
            name = json.loads(active["definition"])["step"]
            operation = "Validation" if name == "validate" else "Conversion"
            fail(db, active["id"], active["position"], f"{operation} interrupted on both attempts")

        job = db.execute("""
            SELECT id FROM jobs WHERE state = 'PENDING' ORDER BY created_at, rowid LIMIT 1
        """).fetchone()
        if job is None:
            return None
        db.execute("UPDATE jobs SET state = 'PROCESSING' WHERE id = ?", (job["id"],))
        return start_step(db, job["id"], 0, datetime.now(UTC).isoformat())


def advance_after_validation(step, size):
    with database() as db:
        handoff_at = datetime.now(UTC).isoformat()
        db.execute("""
            UPDATE steps SET state = 'COMPLETED', output_file = input_file, finished_at = ?,
                validated_type = 'csv', validated_bytes = ?
            WHERE job_id = ? AND position = ?
        """, (handoff_at, size, step.job_id, step.position))
        return start_step(db, step.job_id, step.position + 1, handoff_at)


def publish(step, result):
    with database() as db:
        db.execute("""
            UPDATE steps SET state = 'COMPLETED', output_file = ?, finished_at = ?
            WHERE job_id = ? AND position = ?
        """, (result, datetime.now(UTC).isoformat(), step.job_id, step.position))
        db.execute("UPDATE jobs SET state = 'COMPLETED', result_file = ? WHERE id = ?",
                   (result, step.job_id))
