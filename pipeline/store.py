"""SQLite owns the queue, step state, and references to published files."""

import os
import sqlite3
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import NamedTuple
from uuid import uuid4

import simplejson

from pipeline import deadlines, retention
from pipeline.events import log_event

DATA = Path(os.environ.get("PIPELINE_DATA", "/data"))


class ClaimedStep(NamedTuple):
    job_id: str
    input_file: str
    position: int
    name: str
    attempt: int
    input_format: str
    params: dict
    deadline: deadlines.Deadline


@contextmanager
def database(*, timeout=10):
    with closing(sqlite3.connect(DATA / "jobs.sqlite3", timeout=timeout)) as db:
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
        needs_job_times = "started_at" not in columns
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
        if "progress_percent" not in columns:
            db.execute("ALTER TABLE steps ADD COLUMN progress_percent INTEGER")
            db.execute("UPDATE steps SET progress_percent = 100 WHERE state = 'COMPLETED'")
        if "failure_code" not in columns:
            db.execute("ALTER TABLE steps ADD COLUMN failure_code TEXT")
            db.execute("ALTER TABLE steps ADD COLUMN attempt_base INTEGER NOT NULL DEFAULT 0")
        if "timeout_seconds" not in columns:
            for column in ("timeout_seconds INTEGER", "deadline_at REAL", "deadline_boot TEXT",
                           "deadline_elapsed REAL", "expired_at_takeover INTEGER"):
                db.execute(f"ALTER TABLE steps ADD COLUMN {column}")
        if needs_job_times:
            db.execute("ALTER TABLE jobs ADD COLUMN started_at TEXT")
            db.execute("ALTER TABLE jobs ADD COLUMN finished_at TEXT")
            db.execute("""
                UPDATE jobs SET started_at = s.started_at FROM steps s
                WHERE jobs.id = s.job_id AND s.position = 0 AND s.attempts = 1
            """)
            db.execute("""
                UPDATE jobs SET finished_at = (
                    SELECT finished_at FROM steps WHERE job_id = jobs.id AND state = jobs.state
                    ORDER BY position DESC LIMIT 1
                ) WHERE state IN ('COMPLETED', 'FAILED')
            """)
        initialize_deliveries(db)
        retention.schema(db)
    retention.migrate(database, DATA)


def initialize_deliveries(db):
    db.execute("""CREATE TABLE IF NOT EXISTS deliveries (
        job_id TEXT PRIMARY KEY, position INTEGER NOT NULL, event_id TEXT NOT NULL UNIQUE,
        state TEXT NOT NULL DEFAULT 'PENDING', retention_seconds INTEGER NOT NULL,
        max_attempts INTEGER NOT NULL, next_attempt_at REAL,
        FOREIGN KEY(job_id,position) REFERENCES steps(job_id,position))""")
    db.execute("""CREATE TABLE IF NOT EXISTS delivery_attempts (
        event_id TEXT NOT NULL REFERENCES deliveries(event_id), attempt INTEGER NOT NULL,
        started_at TEXT NOT NULL, finished_at TEXT, outcome TEXT, error TEXT,
        PRIMARY KEY(event_id,attempt))""")
    columns = {row["name"] for row in db.execute("PRAGMA table_info(deliveries)")}
    if "max_attempts" not in columns:
        # Events already published under 3.1 retain their original single claim.
        db.execute("ALTER TABLE deliveries ADD COLUMN max_attempts INTEGER NOT NULL DEFAULT 1")
        db.execute("ALTER TABLE deliveries ADD COLUMN next_attempt_at REAL")
        db.execute("UPDATE deliveries SET next_attempt_at = ? WHERE state = 'PENDING'", (retention.now(),))
        db.execute("""INSERT INTO delivery_attempts(event_id,attempt,started_at,finished_at,outcome,error)
            SELECT d.event_id,s.attempts,s.started_at,s.finished_at,
                   CASE WHEN d.state != 'SENDING' THEN d.state END,s.error
            FROM deliveries d JOIN steps s USING(job_id,position) WHERE s.attempts > 0""")
    db.execute("CREATE INDEX IF NOT EXISTS delivery_queue ON deliveries(state)")
    db.execute("""CREATE INDEX IF NOT EXISTS due_deliveries ON deliveries(next_attempt_at)
                  WHERE next_attempt_at IS NOT NULL""")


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
    created = datetime.now(UTC).isoformat()
    with database() as db:
        db.execute(
            """INSERT INTO jobs(id, owner_id, input_file, original_name, input_bytes, input_format, created_at, files_indexed)
               VALUES (?, ?, ?, ?, ?, ?, ?, 1)""",
            (job_id, owner_id, input_file, original_name, size, input_format, created),
        )
        retention.record(db, job_id, input_file, input_format, size=size, name=original_name, created=created)
        db.execute("DELETE FROM files WHERE path = ?", (job_id + ".upload",))
        db.executemany("INSERT INTO steps(job_id, position, definition) VALUES (?, ?, ?)",
                       ((job_id, i, simplejson.dumps(step, use_decimal=True)) for i, step in enumerate(steps)))


def lookup(job_id, owner_id):
    with database() as db:
        db.execute("BEGIN")  # The job and its steps must come from the same snapshot.
        job = db.execute("SELECT * FROM jobs WHERE id = ? AND owner_id = ?", (job_id, owner_id)).fetchone()
        if job is None:
            return None
        steps = db.execute("""
            SELECT s.*, f.state AS file_state FROM steps s LEFT JOIN files f ON f.path = s.output_file
            WHERE s.job_id = ? ORDER BY s.position
        """, (job_id,)).fetchall()
        delivery = db.execute("SELECT * FROM deliveries WHERE job_id = ?", (job_id,)).fetchone()
        result = {**job, "steps": steps}
        if delivery:
            notify = steps[delivery["position"]]
            due = delivery["next_attempt_at"]
            result["delivery"] = {"event_id": delivery["event_id"], "state": delivery["state"],
                                  "max_attempts": delivery["max_attempts"],
                                  "next_attempt_at": datetime.fromtimestamp(due, UTC).isoformat() if due is not None else None,
                                  "attempts": notify["attempts"], "error": notify["error"]}
            if delivery["state"] in ("PENDING", "SENDING", "RETRY_WAIT"):
                result["result_expires"] = None
        return result


def cancel(job_id, owner_id):
    with database() as db:
        db.execute("BEGIN IMMEDIATE")
        job = db.execute("SELECT state FROM jobs WHERE id = ? AND owner_id = ?", (job_id, owner_id)).fetchone()
        if job is None or job["state"] not in ("PENDING", "PROCESSING"):
            return job["state"] if job else None
        finished = datetime.fromtimestamp(retention.now(), UTC).isoformat()
        finish_unsuccessful_job(db, job_id, "CANCELLED", finished)
        db.execute("""
            UPDATE steps SET state = 'SKIPPED', finished_at = CASE WHEN state = 'RUNNING' THEN ? END
            WHERE job_id = ? AND state IN ('PENDING', 'RUNNING')
        """, (finished, job_id))
        retention.schedule_job(db, job_id)
        return "CANCELLED"


class InactiveAttempt(Exception):
    """Cancellation or another claim won the transaction."""


# Every transition out of PROCESSING changes the RUNNING step in the same transaction.
ACTIVE_STEP = "job_id = ? AND position = ? AND attempts = ? AND state = 'RUNNING'"


def check_attempt(step, percent=None):
    key = step.job_id, step.position, step.attempt
    with database() as db:
        if percent is None:
            active = db.execute(f"SELECT 1 FROM steps WHERE {ACTIVE_STEP}", key).fetchone()
        else:
            active = db.execute(f"UPDATE steps SET progress_percent = ? WHERE {ACTIVE_STEP}", (percent, *key)).rowcount
        if not active:
            raise InactiveAttempt


def finish_unsuccessful_job(db, job_id, state, finished):
    deadline = retention.intermediate_deadline(finished, failed=state == "FAILED")
    db.execute("UPDATE jobs SET state = ?, finished_at = ?, intermediate_expires = ? WHERE id = ?",
               (state, finished, deadline, job_id))


def fail(db, job_id, position, attempt, error, failure_code=None):
    finished = datetime.fromtimestamp(retention.now(), UTC).isoformat()
    changed = db.execute(f"""UPDATE steps SET state = 'FAILED', error = ?, failure_code = ?, finished_at = ?
                             WHERE {ACTIVE_STEP}""", (error, failure_code, finished, job_id, position, attempt)).rowcount
    if not changed:
        raise InactiveAttempt
    db.execute("""
        UPDATE steps SET state = 'SKIPPED'
        WHERE job_id = ? AND position > ? AND state = 'PENDING'
    """, (job_id, position))
    finish_unsuccessful_job(db, job_id, "FAILED", finished)
    retention.schedule_job(db, job_id)


def start_step(db, job_id, position, start, timeout_seconds):
    deadline = deadlines.Deadline.from_claim(start, timeout_seconds)
    step = db.execute("SELECT * FROM steps WHERE job_id = ? AND position = ?", (job_id, position)).fetchone()
    if step["input_file"] is not None:
        source = step["input_file"], step["input_format"]
    elif position == 0:
        source = db.execute("SELECT input_file, input_format FROM jobs WHERE id = ?", (job_id,)).fetchone()
    else:
        source = db.execute("""
            SELECT output_file, output_format FROM steps WHERE job_id = ? AND position = ? AND state = 'COMPLETED'
        """, (job_id, position - 1)).fetchone()
    row = db.execute("""
        UPDATE steps SET state = 'RUNNING', attempts = attempts + 1, started_at = ?,
            input_file = ?, input_format = ?, progress_percent = NULL,
            timeout_seconds = ?, deadline_at = ?, deadline_boot = ?, deadline_elapsed = ?, expired_at_takeover = NULL
        WHERE job_id = ? AND position = ? RETURNING attempts
    """, (start.timestamp(), *source, deadline.seconds, deadline.utc, deadlines.boot_id(), deadline.elapsed,
          job_id, position)).fetchone()
    definition = simplejson.loads(step["definition"], use_decimal=True)
    claim = ClaimedStep(job_id, source[0], position, definition["step"], row["attempts"], source[1],
                        definition["params"], deadline)
    if claim.name != "validate":
        path, fmt = retention.attempt_output(claim)
        retention.record(db, job_id, path, fmt)
    return claim


def interrupted_steps(takeover):
    """Freeze the verdict before waiting for slots, including across a second restart."""
    with database() as db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("""UPDATE steps SET expired_at_takeover = CASE
            WHEN deadline_boot = ? THEN deadline_elapsed <= ?
            WHEN deadline_at IS NOT NULL THEN deadline_at <= ? ELSE 0 END
            WHERE job_id IN (SELECT id FROM jobs WHERE state='PROCESSING')
            AND state='RUNNING' AND expired_at_takeover IS NULL""",
                   (deadlines.boot_id(), takeover.elapsed, takeover.utc))
        return db.execute("""
            SELECT j.id, s.position, s.attempts, s.expired_at_takeover FROM jobs j
            JOIN steps s ON s.job_id = j.id WHERE j.state = 'PROCESSING' AND s.state = 'RUNNING'
            ORDER BY s.expired_at_takeover DESC, j.created_at, j.rowid
        """).fetchall()


def expire(job_id, position, attempt):
    with database(timeout=0) as db:
        db.execute("BEGIN IMMEDIATE")
        active = db.execute(f"""SELECT json_extract(definition,'$.step') AS name, timeout_seconds, deadline_at
                                FROM steps WHERE {ACTIVE_STEP}""", (job_id, position, attempt)).fetchone()
        if active is None:
            return
        name, seconds, deadline = active
        reason = f"Step {position} ({name}) exceeded its {seconds}-second timeout"
        fail(db, job_id, position, attempt, reason, "TIMEOUT")
    log_event("step_failed", job_id, position=position, step=name, attempt=attempt, cause="TIMEOUT",
              timeout_seconds=seconds, deadline_at=datetime.fromtimestamp(deadline, UTC).isoformat())


def recover(job_id, position, attempt, max_attempts, timeout_seconds=600):
    with database(timeout=0) as db:
        db.execute("BEGIN IMMEDIATE")
        active = db.execute(f"SELECT definition, attempt_base FROM steps WHERE {ACTIVE_STEP}",
                            (job_id, position, attempt)).fetchone()
        if active is None:  # Cancellation can win before the replacement starts.
            return None
        count = attempt - active["attempt_base"]
        if count < max_attempts:
            return start_step(db, job_id, position, deadlines.now(), timeout_seconds)
        name = simplejson.loads(active["definition"], use_decimal=True)["step"]
        operation = {"validate": "Validation", "transform": "Transform", "convert": "Conversion",
                     "compress": "Compression", "decompress": "Extraction"}[name]
        unit = "attempt" if count == 1 else "attempts"
        reason = "on both attempts" if count == 2 else f"after {count} {unit}"
        fail(db, job_id, position, attempt, f"{operation} interrupted {reason}", "INTERRUPTED")
    log_event("step_failed", job_id, position=position, step=name, attempt=attempt, cause="interruption")
    return None


def claim(timeout_seconds=600):
    """Claim only queued work. A different job may have a healthy RUNNING child."""
    with database(timeout=0) as db:
        db.execute("BEGIN IMMEDIATE")
        job = db.execute("""
            SELECT id, started_at FROM jobs WHERE state = 'PENDING' ORDER BY created_at, rowid LIMIT 1
        """).fetchone()
        claimed = None
        if job is not None:
            start = deadlines.now()
            pending = db.execute("""SELECT position, attempt_base FROM steps WHERE job_id = ? AND state = 'PENDING'
                                    ORDER BY position LIMIT 1""", (job["id"],)).fetchone()
            job_start = job["started_at"] if pending["attempt_base"] else start.timestamp()
            db.execute("UPDATE jobs SET state = 'PROCESSING', started_at = ? WHERE id = ?", (job_start, job["id"]))
            claimed = start_step(db, job["id"], pending["position"], start, timeout_seconds)

    return claimed


def complete_step(step, output_file, output_format, webhook_attempts, validated_bytes=None, output_bytes=None):
    with database(timeout=0) as db:
        db.execute("BEGIN IMMEDIATE")
        step.deadline.check()
        start = deadlines.now()
        publication_time = start.utc
        handoff_at = start.timestamp()
        changed = db.execute(f"""
            UPDATE steps SET state = 'COMPLETED', output_file = ?, output_format = ?, finished_at = ?,
                validated_type = ?, validated_bytes = ?, progress_percent = 100
            WHERE {ACTIVE_STEP}
        """, (output_file, output_format, handoff_at, step.input_format if validated_bytes is not None else None,
              validated_bytes, step.job_id, step.position, step.attempt)).rowcount
        if not changed:
            raise InactiveAttempt
        retention.record(db, step.job_id, output_file, output_format, size=output_bytes,
                         created=handoff_at if step.name != "validate" else None)
        next_position = step.position + 1
        successor = db.execute("SELECT json_extract(definition,'$.step') FROM steps WHERE job_id = ? AND position = ?",
                               (step.job_id, next_position)).fetchone()
        if successor and successor[0] != "notify":
            claimed = start_step(db, step.job_id, next_position, start, step.deadline.seconds)
            step.deadline.check()
            return claimed
        lifetime = retention.lifetime()
        if successor:
            db.execute("""INSERT INTO deliveries(job_id,position,event_id,retention_seconds,max_attempts,next_attempt_at)
                          VALUES (?,?,?,?,?,?)""",
                       (step.job_id, next_position, uuid4().hex, lifetime, webhook_attempts, publication_time))
        db.execute("""UPDATE jobs SET state = 'COMPLETED', result_file = ?, result_format = ?,
                   finished_at = ?, result_expires = ?, intermediate_expires = ? WHERE id = ?""",
                   (output_file, output_format, handoff_at, publication_time + lifetime,
                    retention.intermediate_deadline(handoff_at), step.job_id))
        retention.schedule_job(db, step.job_id)
        step.deadline.check()
