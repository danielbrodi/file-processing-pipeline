"""SQLite owns the queue, step state, and references to published files."""

import os
import sqlite3
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import NamedTuple

import simplejson

DATA = Path(os.environ.get("PIPELINE_DATA", "/data"))


class ClaimedStep(NamedTuple):
    job_id: str
    input_file: str
    position: int
    name: str
    attempt: int
    input_format: str
    params: dict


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
        if "input_format" not in columns:
            db.execute("ALTER TABLE jobs ADD COLUMN input_format TEXT NOT NULL DEFAULT 'csv'")
            db.execute("ALTER TABLE jobs ADD COLUMN result_format TEXT")
            db.execute("UPDATE jobs SET result_format = 'json' WHERE result_file IS NOT NULL")

        columns = {row["name"] for row in db.execute("PRAGMA table_info(steps)")}
        if "input_file" not in columns:
            migrate_step_files(db, columns)
        if "input_format" not in columns:
            db.execute("ALTER TABLE steps ADD COLUMN input_format TEXT")
            db.execute("ALTER TABLE steps ADD COLUMN output_format TEXT")
            db.execute("""
                UPDATE steps SET input_format = 'csv', output_format = CASE
                    WHEN output_file IS NULL THEN NULL
                    WHEN json_extract(definition, '$.step') = 'validate' THEN 'csv'
                    ELSE 'json' END
                WHERE input_file IS NOT NULL
            """)


def migrate_step_files(db, columns):
    if "position" in columns:
        for column in ("input_file", "output_file", "started_at", "finished_at"):
            db.execute(f"ALTER TABLE steps ADD COLUMN {column} TEXT")
    else:
        create_ordered_steps(db, legacy=bool(columns))

    # Before 2.2 every attempted step read the original CSV.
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


def enqueue(job_id, owner_id, input_file, original_name, size, steps, input_format="csv"):
    with database() as db:
        db.execute(
            "INSERT INTO jobs(id, owner_id, input_file, original_name, input_bytes, input_format) VALUES (?, ?, ?, ?, ?, ?)",
            (job_id, owner_id, input_file, original_name, size, input_format),
        )
        db.executemany("INSERT INTO steps(job_id, position, definition) VALUES (?, ?, ?)",
                       ((job_id, i, simplejson.dumps(step, use_decimal=True)) for i, step in enumerate(steps)))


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
    step = db.execute("SELECT * FROM steps WHERE job_id = ? AND position = ?", (job_id, position)).fetchone()
    if step["state"] == "RUNNING":
        source = step["input_file"], step["input_format"]
    elif position == 0:
        source = db.execute("SELECT input_file, input_format FROM jobs WHERE id = ?", (job_id,)).fetchone()
    else:
        source = db.execute("""
            SELECT output_file, output_format FROM steps WHERE job_id = ? AND position = ? AND state = 'COMPLETED'
        """, (job_id, position - 1)).fetchone()
    row = db.execute("""
        UPDATE steps SET state = 'RUNNING', attempts = attempts + 1, started_at = ?,
            input_file = ?, input_format = ? WHERE job_id = ? AND position = ? RETURNING attempts
    """, (started_at, *source, job_id, position)).fetchone()
    definition = simplejson.loads(step["definition"], use_decimal=True)
    return ClaimedStep(job_id, source[0], position, definition["step"], row["attempts"], source[1], definition["params"])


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
            name = simplejson.loads(active["definition"], use_decimal=True)["step"]
            operation = {"validate": "Validation", "transform": "Transform", "convert": "Conversion",
                         "compress": "Compression", "decompress": "Extraction"}[name]
            fail(db, active["id"], active["position"], f"{operation} interrupted on both attempts")

        job = db.execute("""
            SELECT id FROM jobs WHERE state = 'PENDING' ORDER BY created_at, rowid LIMIT 1
        """).fetchone()
        if job is None:
            return None
        db.execute("UPDATE jobs SET state = 'PROCESSING' WHERE id = ?", (job["id"],))
        return start_step(db, job["id"], 0, datetime.now(UTC).isoformat())


def complete_step(step, output_file, output_format, validated_bytes=None):
    with database() as db:
        handoff_at = datetime.now(UTC).isoformat()
        db.execute("""
            UPDATE steps SET state = 'COMPLETED', output_file = ?, output_format = ?, finished_at = ?,
                validated_type = ?, validated_bytes = ?
            WHERE job_id = ? AND position = ?
        """, (output_file, output_format, handoff_at, step.input_format if validated_bytes is not None else None,
              validated_bytes, step.job_id, step.position))
        next_position = step.position + 1
        if db.execute("SELECT 1 FROM steps WHERE job_id = ? AND position = ?", (step.job_id, next_position)).fetchone():
            return start_step(db, step.job_id, next_position, handoff_at)
        db.execute("UPDATE jobs SET state = 'COMPLETED', result_file = ?, result_format = ? WHERE id = ?",
                   (output_file, output_format, step.job_id))
