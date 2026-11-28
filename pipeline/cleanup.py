"""Bounded maintenance run only by the file supervisor."""
import errno
import json
import os
import re
import time
from contextlib import nullcontext
from itertools import islice

from pipeline import retention, store
from pipeline.conversion import sync_directory
from pipeline.events import log_event

BATCH = 32
JOB = r"[0-9a-f]{32}"
INPUT = re.compile(rf"({JOB})\.(?:csv|json|zip|upload)")
STEP = r"step-\d+\.attempt-\d+\.(?:csv|json)(?:\.gz)?"
OLD_OUTPUT = re.compile(rf"{JOB}\.(?:attempt-\d+\.json|{STEP})")


def legacy_entries(root):
    # Yield once per examined entry, including unrelated files. No recursive walk.
    with os.scandir(root) as entries:
        for entry in entries:
            name = entry.name
            if entry.is_dir(follow_symlinks=False) and re.fullmatch(JOB, name):
                yield None
                try:
                    children = os.scandir(entry.path)
                except FileNotFoundError:  # A previous batch removed the empty job directory.
                    continue
                with children as members:
                    for member in members:
                        yield (name + "/" + member.name if member.is_file(follow_symlinks=False)
                               and re.fullmatch(STEP, member.name) else None)
            else:
                yield (name if entry.is_file(follow_symlinks=False)
                       and (INPUT.fullmatch(name) or OLD_OUTPUT.fullmatch(name)) else None)


def unlink_file(path):
    path.unlink(missing_ok=True)
    # Re-sync even when replaying an unlink whose directory sync may have been interrupted.
    if path.parent == store.DATA:
        sync_directory(store.DATA)
        return
    try:
        sync_directory(path.parent)
        if re.fullmatch(JOB, path.parent.name) and path.parent.parent == store.DATA:
            path.parent.rmdir()
    except FileNotFoundError:
        pass
    except OSError as exc:
        if exc.errno != errno.ENOTEMPTY:
            raise
    sync_directory(store.DATA)


def collect(file_id, relative):
    match = INPUT.fullmatch(relative)
    guard = retention.upload_guard(store.DATA, match[1], exclusive=True) if match else nullcontext()
    with guard:
        with store.database(timeout=0) as db:
            db.execute("BEGIN IMMEDIATE")
            at = retention.now()
            row = db.execute("SELECT expires_at,bytes FROM files WHERE id = ? AND path = ? AND cleanup_at <= ?",
                             (file_id, relative, at)).fetchone()
            if not row:
                return
            due = retention.schedule(db, file_id, row["expires_at"])
            if due is None or due > at:
                return
            db.execute("UPDATE files SET state = 'DELETING' WHERE id = ?", (file_id,))
        path = retention.safe_path(store.DATA, relative)
        if row["bytes"] is None:
            size = retention.file_size(store.DATA, relative)
            if size is not None:
                with store.database(timeout=0) as db:
                    db.execute("UPDATE files SET bytes = ? WHERE id = ?", (size, file_id))
        unlink_file(path)
        with store.database(timeout=0) as db:
            db.execute("UPDATE files SET state = 'DELETED', cleanup_at = NULL WHERE id = ?", (file_id,))


class Maintenance:
    def __init__(self):
        with store.database() as db:
            scanned = db.execute("SELECT scanned FROM retention_setup").fetchone()[0]
        self.entries = None if scanned else legacy_entries(store.DATA)
        self.scan_after = 0
        self.pending_entries = None

    def discover(self):
        if self.entries is None or time.monotonic() < self.scan_after:
            return
        try:
            if self.pending_entries is None:
                self.pending_entries = list(islice(self.entries, BATCH))
            entries = self.pending_entries
        except OSError as exc:
            log_event("inventory_deferred", None, error=str(exc))
            self.entries = legacy_entries(store.DATA)
            self.scan_after = time.monotonic() + 60
            return
        with store.database(timeout=0) as db:
            for path in entries:
                if path:
                    retention.reserve(db, path)
            if len(entries) < BATCH:
                db.execute("UPDATE retention_setup SET scanned = 1")
        if len(entries) < BATCH:
            self.entries = None
        self.pending_entries = None

    def batch(self, live_jobs=()):
        self.discover()
        with store.database(timeout=0) as db:
            due = db.execute("""
                SELECT f.id,f.path FROM files f WHERE f.cleanup_at <= ? AND NOT EXISTS (
                    SELECT 1 FROM job_files u WHERE u.file_id = f.id
                    AND u.job_id IN (SELECT value FROM json_each(?)))
                ORDER BY f.cleanup_at,f.id LIMIT ?
            """, (retention.now(), json.dumps(list(live_jobs)), BATCH)).fetchall()
        for row in due:
            try:
                collect(row["id"], row["path"])
            except (OSError, ValueError) as exc:
                if not isinstance(exc, BlockingIOError):
                    log_event("cleanup_deferred", None, file_id=row["id"], error=str(exc))
                with store.database(timeout=0) as db:
                    db.execute("UPDATE files SET cleanup_at = ? WHERE id = ? AND path = ? AND cleanup_at IS NOT NULL",
                               (retention.now() + 2, row["id"], row["path"]))
