"""SQLite owns the queue, step state, and references to published files."""

import json
import os
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path

DATA = Path(os.environ.get("PIPELINE_DATA", "/data"))
CONVERSION = {"step": "convert", "params": {"output_format": "json"}}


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
        db.executescript("""
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY,
                owner_id TEXT NOT NULL,
                input_file TEXT NOT NULL,
                original_name TEXT NOT NULL,
                input_bytes INTEGER NOT NULL,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                state TEXT NOT NULL DEFAULT 'PENDING',
                result_file TEXT
            );
            CREATE INDEX IF NOT EXISTS queued ON jobs(state, created_at);
            CREATE TABLE IF NOT EXISTS steps (
                job_id TEXT PRIMARY KEY REFERENCES jobs(id),
                definition TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'PENDING',
                attempts INTEGER NOT NULL DEFAULT 0,
                error TEXT
            );
        """)
        # Both services initialize the volume. Serialize upgrades of pre-ownership databases.
        db.execute("BEGIN IMMEDIATE")
        columns = {row["name"] for row in db.execute("PRAGMA table_info(jobs)")}
        if "owner_id" not in columns:
            db.execute("ALTER TABLE jobs ADD COLUMN owner_id TEXT")


def enqueue(job_id, owner_id, input_file, original_name, size):
    with database() as db:
        db.execute(
            "INSERT INTO jobs(id, owner_id, input_file, original_name, input_bytes) VALUES (?, ?, ?, ?, ?)",
            (job_id, owner_id, input_file, original_name, size),
        )
        db.execute("INSERT INTO steps(job_id, definition) VALUES (?, ?)",
                   (job_id, json.dumps(CONVERSION)))


def lookup(job_id, owner_id):
    with database() as db:
        return db.execute("""
            SELECT j.*, s.definition, s.state AS step_state, s.error, s.attempts
            FROM jobs j JOIN steps s ON j.id = s.job_id WHERE j.id = ? AND j.owner_id = ?
        """, (job_id, owner_id)).fetchone()


def finish(db, job_id, *, result=None, error=None):
    state = "FAILED" if error is not None else "COMPLETED"
    db.execute("UPDATE steps SET state = ?, error = ? WHERE job_id = ?", (state, error, job_id))
    db.execute("UPDATE jobs SET state = ?, result_file = ? WHERE id = ?", (state, result, job_id))


def claim():
    """Called only by the lock holder, between conversions."""
    with database() as db:
        db.execute("BEGIN IMMEDIATE")
        # Only a predecessor could have left an active job at this point.
        job = db.execute("""
            SELECT id, input_file, attempts FROM jobs JOIN steps ON job_id = id
            WHERE jobs.state = 'PROCESSING'
        """).fetchone()
        if job is not None and job["attempts"] >= 2:
            finish(db, job["id"], error="Conversion interrupted on both attempts")
            job = None
        if job is None:
            job = db.execute("""
                SELECT id, input_file, 0 AS attempts FROM jobs
                WHERE state = 'PENDING' ORDER BY created_at, rowid LIMIT 1
            """).fetchone()
        if job is None:
            return None
        db.execute("UPDATE jobs SET state = 'PROCESSING' WHERE id = ?", (job["id"],))
        db.execute("UPDATE steps SET state = 'RUNNING', attempts = attempts + 1 WHERE job_id = ?",
                   (job["id"],))
        return job["id"], job["input_file"], job["attempts"] + 1
