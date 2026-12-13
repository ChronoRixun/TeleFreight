from __future__ import annotations

import time
import uuid
from pathlib import Path
from typing import Any

import aiosqlite

from .config import DB_PATH


FINISHED_PART_STATUSES = ("posted", "saved")

ADDED_JOB_COLUMNS = {
    "extract": "INTEGER NOT NULL DEFAULT 0",
    "delete_after_extract": "INTEGER NOT NULL DEFAULT 0",
    "meta": "TEXT",  # JSON with extra details for some job kinds (release jobs)
}
BOOL_JOB_FLAGS = ("compute_sha256", "post_manifest", "cleanup_staging", "dry_run", "extract", "delete_after_extract")


def bitset_create(total_chunks: int) -> bytearray:
    return bytearray((total_chunks + 7) // 8)


def bitset_from_hex(hex_str: str | None, total_chunks: int) -> bytearray:
    needed = (total_chunks + 7) // 8
    if not hex_str:
        return bytearray(needed)
    raw = bytearray.fromhex(hex_str)
    if len(raw) < needed:
        raw.extend(b"\x00" * (needed - len(raw)))
    return raw[:needed]


def bitset_to_hex(buf: bytearray) -> str:
    return buf.hex()


def bitset_set(buf: bytearray, index: int) -> None:
    buf[index >> 3] |= 1 << (index & 7)


def bitset_get(buf: bytearray, index: int) -> bool:
    return bool(buf[index >> 3] & (1 << (index & 7)))


def bitset_count(buf: bytearray) -> int:
    return sum(b.bit_count() for b in buf)


def bitset_missing(buf: bytearray, total_chunks: int) -> list[int]:
    return [i for i in range(total_chunks) if not bitset_get(buf, i)]


SCHEMA_SQL = """
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    mode TEXT NOT NULL,
    source_path TEXT NOT NULL,
    staging_path TEXT,
    target_channel_id TEXT NOT NULL,
    target_channel_title TEXT NOT NULL DEFAULT '',
    caption_template TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'queued',
    total_bytes INTEGER NOT NULL DEFAULT 0,
    uploaded_bytes INTEGER NOT NULL DEFAULT 0,
    workers_per_file INTEGER NOT NULL DEFAULT 8,
    parallel_files INTEGER NOT NULL DEFAULT 2,
    commit_cooldown_s REAL NOT NULL DEFAULT 3.0,
    split_volume_mb INTEGER NOT NULL DEFAULT 3900,
    compression_level INTEGER NOT NULL DEFAULT 0,
    compute_sha256 INTEGER NOT NULL DEFAULT 0,
    post_manifest INTEGER NOT NULL DEFAULT 1,
    cleanup_staging INTEGER NOT NULL DEFAULT 0,
    dry_run INTEGER NOT NULL DEFAULT 0,
    extract INTEGER NOT NULL DEFAULT 0,
    delete_after_extract INTEGER NOT NULL DEFAULT 0,
    meta TEXT,
    manifest_msg_id INTEGER,
    error_message TEXT,
    created_at REAL NOT NULL,
    started_at REAL,
    completed_at REAL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS parts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    part_index INTEGER NOT NULL,
    file_path TEXT NOT NULL,
    filename TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'queued',
    uploaded_bytes INTEGER NOT NULL DEFAULT 0,
    tg_file_id TEXT,
    total_chunks INTEGER NOT NULL DEFAULT 0,
    completed_chunks_hex TEXT NOT NULL DEFAULT '',
    sha256 TEXT,
    tg_message_id INTEGER,
    retries INTEGER NOT NULL DEFAULT 0,
    error_message TEXT,
    started_at REAL,
    staged_at REAL,
    posted_at REAL,
    UNIQUE(job_id, part_index)
);

CREATE INDEX IF NOT EXISTS idx_parts_job_order ON parts(job_id, part_index);

CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id TEXT,
    level TEXT NOT NULL DEFAULT 'info',
    message TEXT NOT NULL,
    created_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_events_created ON events(created_at DESC);

-- Releases: GitHub repos to watch, and every release seen for each.
CREATE TABLE IF NOT EXISTS release_repos (
    id TEXT PRIMARY KEY,
    slug TEXT NOT NULL UNIQUE,
    enabled INTEGER NOT NULL DEFAULT 1,
    watch_stable INTEGER NOT NULL DEFAULT 1,
    watch_prereleases INTEGER NOT NULL DEFAULT 0,
    include_globs TEXT NOT NULL DEFAULT '',
    exclude_globs TEXT NOT NULL DEFAULT '',
    target_channel_id TEXT NOT NULL DEFAULT '',
    target_channel_title TEXT NOT NULL DEFAULT '',
    prerelease_channel_id TEXT NOT NULL DEFAULT '',
    prerelease_channel_title TEXT NOT NULL DEFAULT '',
    verify_sha256 INTEGER NOT NULL DEFAULT 1,
    post_notes INTEGER NOT NULL DEFAULT 1,
    etag TEXT,
    seeded INTEGER NOT NULL DEFAULT 0,
    last_checked_at REAL,
    last_error TEXT,
    latest_seen_tag TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS release_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    repo_id TEXT NOT NULL REFERENCES release_repos(id) ON DELETE CASCADE,
    release_id INTEGER NOT NULL,
    tag_name TEXT NOT NULL DEFAULT '',
    release_name TEXT NOT NULL DEFAULT '',
    is_prerelease INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'seen',   -- seen | skipped | queued (then see the job)
    job_id TEXT,
    header_msg_id INTEGER,
    published_at TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    UNIQUE(repo_id, release_id)
);

-- Stable bundles: each time a dated bundle folder was queued for posting.
CREATE TABLE IF NOT EXISTS bundle_posts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    folder_name TEXT NOT NULL,
    folder_path TEXT NOT NULL,
    kind TEXT NOT NULL DEFAULT 'post',   -- post | dry_run | test (only 'post' counts as handled)
    job_id TEXT,
    channel_id TEXT NOT NULL DEFAULT '',
    channel_title TEXT NOT NULL DEFAULT '',
    ready_mtime REAL,                    -- the marker file's time when queued (spots rebuilds)
    header_msg_id INTEGER,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_bundle_posts_folder ON bundle_posts(folder_name);
"""


class Database:
    def __init__(self, path: Path = DB_PATH) -> None:
        self.path = path
        self._conn: aiosqlite.Connection | None = None

    async def connect(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = await aiosqlite.connect(str(self.path))
        self._conn.row_factory = aiosqlite.Row
        await self._conn.executescript(SCHEMA_SQL)
        await self._conn.commit()
        # Columns added after the first release: add them to existing databases.
        cur = await self._conn.execute("PRAGMA table_info(jobs)")
        have = {row[1] for row in await cur.fetchall()}
        for col, ddl in ADDED_JOB_COLUMNS.items():
            if col not in have:
                await self._conn.execute(f"ALTER TABLE jobs ADD COLUMN {col} {ddl}")
        await self._conn.commit()
        # Any job left in active states from an abrupt shutdown becomes paused so user can resume cleanly
        now = time.time()
        await self._conn.execute(
            """
            UPDATE jobs SET status = 'paused', updated_at = ?
            WHERE status IN ('running', 'splitting', 'hashing', 'flood_wait', 'extracting', 'fetching')
            """,
            (now,),
        )
        await self._conn.execute(
            """
            UPDATE parts SET status = 'queued'
            WHERE status IN ('uploading', 'committing', 'staged', 'downloading')
            """
        )
        await self._conn.commit()

    async def close(self) -> None:
        if self._conn:
            await self._conn.close()
            self._conn = None

    @property
    def conn(self) -> aiosqlite.Connection:
        assert self._conn is not None, "Database not connected"
        return self._conn

    async def create_job(self, data: dict[str, Any]) -> dict[str, Any]:
        job_id = data.get("id") or uuid.uuid4().hex[:12]
        now = time.time()
        await self.conn.execute(
            """
            INSERT INTO jobs (
                id, name, mode, source_path, staging_path,
                target_channel_id, target_channel_title, caption_template,
                status, total_bytes, uploaded_bytes,
                workers_per_file, parallel_files, commit_cooldown_s,
                split_volume_mb, compression_level, compute_sha256,
                post_manifest, cleanup_staging, dry_run,
                extract, delete_after_extract, meta,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                job_id,
                data["name"],
                data["mode"],
                data["source_path"],
                data.get("staging_path"),
                str(data["target_channel_id"]),
                data.get("target_channel_title", ""),
                data["caption_template"],
                data.get("status", "queued"),
                int(data.get("total_bytes", 0)),
                0,
                int(data.get("workers_per_file", 8)),
                int(data.get("parallel_files", 2)),
                float(data.get("commit_cooldown_s", 3.0)),
                int(data.get("split_volume_mb", 3900)),
                int(data.get("compression_level", 0)),
                1 if data.get("compute_sha256") else 0,
                1 if data.get("post_manifest", True) else 0,
                1 if data.get("cleanup_staging") else 0,
                1 if data.get("dry_run") else 0,
                1 if data.get("extract") else 0,
                1 if data.get("delete_after_extract") else 0,
                data.get("meta"),
                now,
                now,
            ),
        )
        await self.conn.commit()
        job = await self.get_job(job_id)
        assert job is not None
        return job

    async def add_parts(self, job_id: str, parts: list[dict[str, Any]]) -> None:
        await self.conn.executemany(
            """
            INSERT INTO parts (
                job_id, part_index, file_path, filename, size_bytes,
                status, uploaded_bytes, total_chunks, completed_chunks_hex
            ) VALUES (?, ?, ?, ?, ?, 'queued', 0, ?, '')
            """,
            [
                (
                    job_id,
                    p["part_index"],
                    p["file_path"],
                    p["filename"],
                    int(p["size_bytes"]),
                    int(p.get("total_chunks", 0)),
                )
                for p in parts
            ],
        )
        total = sum(int(p["size_bytes"]) for p in parts)
        await self.conn.execute(
            "UPDATE jobs SET total_bytes = ?, updated_at = ? WHERE id = ?",
            (total, time.time(), job_id),
        )
        await self.conn.commit()

    async def clear_parts(self, job_id: str) -> None:
        await self.conn.execute("DELETE FROM parts WHERE job_id = ?", (job_id,))
        await self.conn.commit()

    async def update_job(self, job_id: str, **fields: Any) -> None:
        if not fields:
            return
        fields["updated_at"] = time.time()
        cols = ", ".join(f"{k} = ?" for k in fields)
        vals = list(fields.values()) + [job_id]
        await self.conn.execute(f"UPDATE jobs SET {cols} WHERE id = ?", vals)
        await self.conn.commit()

    async def update_part(self, part_id: int, **fields: Any) -> None:
        if not fields:
            return
        cols = ", ".join(f"{k} = ?" for k in fields)
        vals = list(fields.values()) + [part_id]
        await self.conn.execute(f"UPDATE parts SET {cols} WHERE id = ?", vals)
        await self.conn.commit()

    async def get_job(self, job_id: str, include_parts: bool = True) -> dict[str, Any] | None:
        cur = await self.conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,))
        row = await cur.fetchone()
        if not row:
            return None
        job = dict(row)
        for flag in BOOL_JOB_FLAGS:
            job[flag] = bool(job[flag])
        if include_parts:
            job["parts"] = await self.get_parts(job_id)
            job["parts_total"] = len(job["parts"])
            # "posted" (upload done) and "saved" (download done) both count as finished parts
            job["parts_posted"] = sum(1 for p in job["parts"] if p["status"] in FINISHED_PART_STATUSES)
            job["parts_staged"] = sum(1 for p in job["parts"] if p["status"] == "staged")
        return job

    async def get_parts(self, job_id: str) -> list[dict[str, Any]]:
        cur = await self.conn.execute(
            "SELECT * FROM parts WHERE job_id = ? ORDER BY part_index ASC",
            (job_id,),
        )
        rows = await cur.fetchall()
        result = []
        for r in rows:
            d = dict(r)
            # Don't ship raw hex bitsets over API unless requested
            d.pop("completed_chunks_hex", None)
            result.append(d)
        return result

    async def get_part_raw(self, part_id: int) -> dict[str, Any] | None:
        cur = await self.conn.execute("SELECT * FROM parts WHERE id = ?", (part_id,))
        row = await cur.fetchone()
        return dict(row) if row else None

    async def list_jobs(self) -> list[dict[str, Any]]:
        cur = await self.conn.execute("SELECT * FROM jobs ORDER BY created_at DESC")
        rows = await cur.fetchall()
        jobs: list[dict[str, Any]] = []
        for r in rows:
            job = dict(r)
            for flag in BOOL_JOB_FLAGS:
                job[flag] = bool(job[flag])
            pcur = await self.conn.execute(
                """
                SELECT
                    COUNT(*) AS total,
                    SUM(CASE WHEN status IN ('posted', 'saved') THEN 1 ELSE 0 END) AS posted,
                    SUM(CASE WHEN status = 'staged' THEN 1 ELSE 0 END) AS staged,
                    SUM(CASE WHEN status IN ('uploading', 'downloading') THEN 1 ELSE 0 END) AS uploading,
                    SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed
                FROM parts WHERE job_id = ?
                """,
                (job["id"],),
            )
            counts = dict(await pcur.fetchone())
            job["parts_total"] = counts["total"] or 0
            job["parts_posted"] = counts["posted"] or 0
            job["parts_staged"] = counts["staged"] or 0
            job["parts_uploading"] = counts["uploading"] or 0
            job["parts_failed"] = counts["failed"] or 0
            jobs.append(job)
        return jobs

    async def delete_job(self, job_id: str) -> None:
        await self.conn.execute("DELETE FROM jobs WHERE id = ?", (job_id,))
        await self.conn.commit()

    async def log_event(self, level: str, message: str, job_id: str | None = None) -> dict[str, Any]:
        now = time.time()
        cur = await self.conn.execute(
            "INSERT INTO events (job_id, level, message, created_at) VALUES (?, ?, ?, ?)",
            (job_id, level, message, now),
        )
        await self.conn.commit()
        return {
            "id": cur.lastrowid,
            "job_id": job_id,
            "level": level,
            "message": message,
            "created_at": now,
        }

    async def list_events(self, limit: int = 120, job_id: str | None = None) -> list[dict[str, Any]]:
        if job_id:
            cur = await self.conn.execute(
                "SELECT * FROM events WHERE job_id = ? OR job_id IS NULL ORDER BY id DESC LIMIT ?",
                (job_id, limit),
            )
        else:
            cur = await self.conn.execute(
                "SELECT * FROM events ORDER BY id DESC LIMIT ?",
                (limit,),
            )
        rows = await cur.fetchall()
        return [dict(r) for r in reversed(rows)]
