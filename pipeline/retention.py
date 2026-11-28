"""Durable file identities, job references and result availability."""
import fcntl
import stat
import time
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

from pipeline.config import positive_setting

MEDIA_TYPES = {"csv": "text/csv", "json": "application/json", "zip": "application/zip",
               "csv.gz": "application/gzip", "json.gz": "application/gzip"}
DAY = 24 * 60 * 60
RESUMABLE_FAILURES = ("ENOSPC", "INTERRUPTED", "TIMEOUT")


def now():
    return time.time()


def lifetime():
    return positive_setting("PIPELINE_RESULT_RETENTION_SECONDS", DAY)


def available(job):
    return job["state"] == "COMPLETED" and (job["result_expires"] is None or now() < job["result_expires"])


def intermediate_lifetime():
    return positive_setting("PIPELINE_INTERMEDIATE_RETENTION_SECONDS", 3600)


def failure_lifetime():
    return positive_setting("PIPELINE_FAILED_JOB_RETENTION_SECONDS", DAY)


def intermediate_deadline(finished_at, *, failed=False):
    # Older terminal jobs can lack a finish time. They get no fresh window.
    if finished_at is None:
        return 0
    finished = datetime.fromisoformat(finished_at)
    if finished.tzinfo is None:
        finished = finished.replace(tzinfo=UTC)
    return finished.timestamp() + (failure_lifetime() if failed else intermediate_lifetime())


def published(step):
    return step["state"] == "COMPLETED" and step["output_file"] is not None and step["output_format"] is not None


def step_available(job, step, at):
    if not published(step) or step["file_state"] in ("DELETING", "DELETED"):
        return False
    if job["state"] in ("PENDING", "PROCESSING"):
        return True
    return job["intermediate_expires"] is not None and at < job["intermediate_expires"]


def schema(db):
    columns = {row["name"] for row in db.execute("PRAGMA table_info(jobs)")}
    intermediate_lifetime()  # Reject invalid configuration before accepting work.
    failure_lifetime()
    if "intermediate_expires" not in columns:
        db.execute("ALTER TABLE jobs ADD COLUMN intermediate_expires REAL")
    db.execute("""CREATE INDEX IF NOT EXISTS missing_step_deadlines ON jobs(id)
        WHERE intermediate_expires IS NULL AND state IN ('COMPLETED','FAILED','CANCELLED')""")
    if "result_expires" not in columns:
        db.execute("ALTER TABLE jobs ADD COLUMN result_expires REAL")
        db.execute("ALTER TABLE jobs ADD COLUMN files_indexed INTEGER NOT NULL DEFAULT 0")
    db.execute("CREATE INDEX IF NOT EXISTS unindexed_jobs ON jobs(id) WHERE files_indexed = 0")
    db.execute("""CREATE TABLE IF NOT EXISTS retention_setup (
        id INTEGER PRIMARY KEY CHECK(id = 1), upgrade_time REAL NOT NULL,
        upgrade_lifetime INTEGER NOT NULL, scanned INTEGER NOT NULL DEFAULT 0)""")
    db.execute("INSERT OR IGNORE INTO retention_setup(id,upgrade_time,upgrade_lifetime) VALUES (1,?,?)",
               (now(), lifetime()))
    db.execute("""CREATE TABLE IF NOT EXISTS files (
        id INTEGER PRIMARY KEY, path TEXT NOT NULL UNIQUE, original_name TEXT, bytes INTEGER,
        content_type TEXT, created_at TEXT, expires_at REAL, cleanup_at REAL,
        state TEXT NOT NULL DEFAULT 'LIVE')""")
    db.execute("CREATE INDEX IF NOT EXISTS due_files ON files(cleanup_at,id) WHERE cleanup_at IS NOT NULL")
    db.execute("""CREATE TABLE IF NOT EXISTS job_files (
        job_id TEXT REFERENCES jobs(id), file_id INTEGER REFERENCES files(id),
        PRIMARY KEY(job_id,file_id))""")
    db.execute("CREATE INDEX IF NOT EXISTS file_uses ON job_files(file_id,job_id)")


def record(db, job_id, path, fmt, *, size=None, name=None, created=None):
    row = db.execute("""
        INSERT INTO files(path,content_type,bytes,original_name,created_at) VALUES (?,?,?,?,?)
        ON CONFLICT(path) DO UPDATE SET
            bytes = COALESCE(files.bytes,excluded.bytes), original_name = COALESCE(files.original_name,excluded.original_name),
            content_type = COALESCE(files.content_type,excluded.content_type),
            created_at = COALESCE(files.created_at,excluded.created_at), cleanup_at = NULL, expires_at = NULL
        RETURNING id
    """, (path, MEDIA_TYPES.get(fmt), size, name, created)).fetchone()
    db.execute("INSERT OR IGNORE INTO job_files VALUES (?,?)", (job_id, row["id"]))


def schedule(db, file_id, at):
    uses = db.execute("""
        SELECT MAX(j.state IN ('PENDING','PROCESSING') OR
                   (j.result_file = f.path AND d.state IN ('PENDING','SENDING','RETRY_WAIT'))) AS active,
               MAX(CASE WHEN j.result_file = f.path THEN j.result_expires END) AS final_deadline,
               MAX(CASE WHEN s.position IS NOT NULL AND f.state = 'LIVE'
                        THEN j.intermediate_expires END) AS step_deadline
        FROM job_files u JOIN jobs j ON j.id = u.job_id JOIN files f ON f.id = u.file_id
        LEFT JOIN deliveries d ON d.job_id = j.id
        LEFT JOIN steps s ON s.job_id = j.id AND (
            (s.output_file = f.path AND s.state = 'COMPLETED') OR
            (s.input_file = f.path AND s.state = 'FAILED' AND s.failure_code IN (?,?,?)))
        WHERE u.file_id = ?
    """, (*RESUMABLE_FAILURES, file_id)).fetchone()
    due = max((value for value in (uses["final_deadline"], uses["step_deadline"]) if value is not None), default=at)
    if uses["active"]:
        due = None
    db.execute("UPDATE files SET expires_at = ?, cleanup_at = ? WHERE id = ? AND state = 'LIVE'", (due, due, file_id))
    return due


def schedule_job(db, job_id):
    at = now()
    for row in db.execute("SELECT file_id FROM job_files WHERE job_id = ?", (job_id,)):
        schedule(db, row["file_id"], at)


def safe_path(root, relative):
    path = Path(relative)
    if path.is_absolute() or ".." in path.parts or str(path) != relative or path.suffix not in {
        ".csv", ".json", ".gz", ".zip", ".upload"
    }:
        raise ValueError("Invalid data-file path")
    target = root / path
    if target.resolve() != root.resolve() / path:
        raise ValueError("Unexpected link in data-file path")
    return target


def file_size(root, path):
    try:
        info = safe_path(root, path).stat()
        return info.st_size if stat.S_ISREG(info.st_mode) else None
    except (OSError, ValueError):
        return None


def migrate(database, root):
    # Schema initialization committed first. Page reads/stats outside the write lock.
    while True:
        with database() as db:
            jobs = db.execute("SELECT * FROM jobs WHERE files_indexed = 0 ORDER BY id LIMIT 32").fetchall()
            if not jobs:
                break
            setup = db.execute("SELECT * FROM retention_setup").fetchone()
        for job in jobs:
            with database() as db:
                steps = db.execute("SELECT * FROM steps WHERE job_id = ? ORDER BY position", (job["id"],)).fetchall()
            paths = {row[key] for row in steps for key in ("input_file", "output_file") if row[key]}
            if job["result_file"]:
                paths.add(job["result_file"])
            sizes = {path: file_size(root, path) for path in paths}
            with database() as db:
                db.execute("BEGIN IMMEDIATE")
                if not db.execute("UPDATE jobs SET files_indexed = 1 WHERE id = ? AND files_indexed = 0",
                                  (job["id"],)).rowcount:
                    continue
                record(db, job["id"], job["input_file"], job["input_format"], size=job["input_bytes"],
                       name=job["original_name"], created=job["created_at"])
                for row in steps:
                    for kind in ("input", "output"):
                        path = row[kind + "_file"]
                        if path:
                            record(db, job["id"], path, row[kind + "_format"], size=sizes[path],
                                   created=row["finished_at"] if kind == "output" and path != row["input_file"] else None)
                if job["result_file"]:
                    record(db, job["id"], job["result_file"], job["result_format"], size=sizes[job["result_file"]])
                    deadline = setup["upgrade_time"] + DAY
                    if job["finished_at"]:
                        published = datetime.fromisoformat(job["finished_at"])
                        if published.tzinfo is None:
                            published = published.replace(tzinfo=UTC)
                        deadline = published.timestamp() + setup["upgrade_lifetime"]
                    db.execute("UPDATE jobs SET result_expires = ? WHERE id = ?", (deadline, job["id"]))
                schedule_job(db, job["id"])

    # A previous cleaner may already have reclaimed a published step. Keep its
    # file tombstone and reschedule surviving references without resetting the clock.
    while True:
        with database() as db:
            db.execute("BEGIN IMMEDIATE")
            jobs = db.execute("""SELECT id,finished_at FROM jobs WHERE intermediate_expires IS NULL
                AND state IN ('COMPLETED','FAILED','CANCELLED') ORDER BY id LIMIT 32""").fetchall()
            if not jobs:
                return
            for job in jobs:
                db.execute("UPDATE jobs SET intermediate_expires = ? WHERE id = ?",
                           (intermediate_deadline(job["finished_at"]), job["id"]))
                schedule_job(db, job["id"])


@contextmanager
def upload_guard(root, job_id, exclusive=False):
    # A stable lock exists before either data pathname does. Uploaders can share a stripe.
    with (root / f".upload-{int(job_id[:2], 16) % 32}.lock").open("a") as handle:
        flags = fcntl.LOCK_EX | fcntl.LOCK_NB if exclusive else fcntl.LOCK_SH
        fcntl.flock(handle, flags)
        yield


def reserve(db, path):
    at = now()
    suffix = Path(path).suffix
    media_type = "application/gzip" if suffix == ".gz" else MEDIA_TYPES.get(suffix.lstrip("."))
    db.execute("INSERT OR IGNORE INTO files(path,content_type,expires_at,cleanup_at) VALUES (?,?,?,?)",
               (path, media_type, at, at))


def attempt_output(step):
    fmt = step.params.get("output_format", step.input_format)
    if step.name == "validate":
        return step.input_file, fmt
    if step.name == "compress":
        fmt += ".gz"
    leaf = f"step-{step.position}.attempt-{step.attempt}.{fmt}"
    separator = "/" if step.name in ("compress", "decompress") else "."
    return step.job_id + separator + leaf, fmt
