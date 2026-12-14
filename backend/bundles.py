"""Stable bundles: watch a folder of dated bundle folders and post each new one.

A bundle folder (e.g. stable-bundle/2026-12-13/) holds README.telegram.txt (the
announcement), SHA256SUMS.txt (bundle-relative paths) and the files, in subfolders.
A marker file (READY), written last by the bundle script, says it's complete.
Each folder is posted once automatically; "Post again" re-posts on request.
The bundle's own files are never changed or deleted.
"""
from __future__ import annotations

import asyncio
import fnmatch
import re
import time
from pathlib import Path
from typing import Any

from .config import load_config
from .db import Database
from .github import parse_globs
from .splitter import natural_sort_key

_SUM_LINE = re.compile(r"^\s*([0-9a-fA-F]{64})\s+\*?(.+?)\s*$")
_TOP_LEVEL_SKIP = ("readme", "sha256sums")
SCAN_INTERVAL_S = 60.0


def _norm_rel(rel: str) -> str:
    rel = rel.strip().replace("\\", "/")
    while rel.startswith("./"):
        rel = rel[2:]
    return rel


def parse_bundle_sums(text: str) -> dict[str, str]:
    """SHA256SUMS.txt -> {lowercase bundle-relative path: hex digest}."""
    out: dict[str, str] = {}
    for line in text.splitlines():
        m = _SUM_LINE.match(line)
        if m:
            out[_norm_rel(m.group(2)).lower()] = m.group(1).lower()
    return out


def bundle_file_wanted(rel: str, include: str, exclude: str, marker: str = "READY") -> bool:
    """Whether a bundle file (bundle-relative path) should be posted."""
    rel = _norm_rel(rel)
    name = rel.rsplit("/", 1)[-1].lower()
    if "/" not in rel and (name == marker.lower() or name.startswith(_TOP_LEVEL_SKIP)):
        return False
    if name.endswith(".partial"):
        return False
    includes = [p.lower() for p in parse_globs(include)]
    excludes = [p.lower() for p in parse_globs(exclude)]
    if includes and not any(fnmatch.fnmatchcase(name, p) for p in includes):
        return False
    return not any(fnmatch.fnmatchcase(name, p) for p in excludes)


def select_bundle_files(folder: Path, include: str, exclude: str, marker: str = "READY") -> list[tuple[str, Path]]:
    """[(bundle-relative path, file)] to post, in path order (launcher/, show23/, …)."""
    found = []
    for p in folder.rglob("*"):
        if p.is_file():
            rel = p.relative_to(folder).as_posix()
            if bundle_file_wanted(rel, include, exclude, marker):
                found.append((rel, p))
    return sorted(found, key=lambda x: natural_sort_key(x[0]))


def bundle_display_names(rels: list[str]) -> dict[str, str]:
    """File name to show on Telegram: the plain name, or '<subfolder>-<name>' when two
    files in different subfolders share a name."""
    base = {rel: rel.rsplit("/", 1)[-1] for rel in rels}
    counts: dict[str, int] = {}
    for b in base.values():
        counts[b.lower()] = counts.get(b.lower(), 0) + 1
    out = {}
    for rel, b in base.items():
        if counts[b.lower()] > 1 and "/" in rel:
            out[rel] = f"{rel.split('/', 1)[0]}-{b}"
        else:
            out[rel] = b
    return out


class BundleWatcher:
    def __init__(self, db: Database, coordinator: Any) -> None:
        self.db = db
        self.coord = coordinator
        self._task: asyncio.Task[None] | None = None
        self._wake = asyncio.Event()
        self.last_scan_at: float | None = None

    async def start(self) -> None:
        self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except BaseException:
                pass

    def wake(self) -> None:
        self._wake.set()

    async def _loop(self) -> None:
        await asyncio.sleep(5)
        while True:
            try:
                if load_config().get("bundle_watch_enabled"):
                    await self.scan()
                self._wake.clear()
                try:
                    await asyncio.wait_for(self._wake.wait(), timeout=SCAN_INTERVAL_S)
                except asyncio.TimeoutError:
                    pass
            except asyncio.CancelledError:
                return
            except Exception as exc:  # never let the watcher die
                await self.coord.emit_event("error", f"Bundle watcher error: {exc}")
                await asyncio.sleep(60)

    # ---------------------------------------------------------------- folders

    @staticmethod
    def watch_dir() -> Path | None:
        raw = str(load_config().get("bundle_watch_dir") or "").strip()
        if not raw:
            return None
        p = Path(raw).expanduser()
        return p if p.is_dir() else None

    async def _rows(self, folder_name: str) -> list[dict[str, Any]]:
        cur = await self.db.conn.execute(
            """SELECT b.*, j.status AS job_status, j.error_message AS job_error
               FROM bundle_posts b LEFT JOIN jobs j ON j.id = b.job_id
               WHERE b.folder_name = ? ORDER BY b.id DESC""",
            (folder_name,),
        )
        return [dict(r) for r in await cur.fetchall()]

    async def folders(self) -> list[dict[str, Any]]:
        root = self.watch_dir()
        if root is None:
            return []
        marker = load_config().get("bundle_marker") or "READY"
        out = []
        subs = sorted((p for p in root.iterdir() if p.is_dir()), key=lambda p: natural_sort_key(p.name), reverse=True)
        for sub in subs:
            mk = sub / marker
            ready_mtime = mk.stat().st_mtime if mk.is_file() else None
            rows = await self._rows(sub.name)
            post = next((r for r in rows if r["kind"] == "post"), None)
            last_test = next((r for r in rows if r["kind"] != "post"), None)
            if post:
                state = post["job_status"] or "queued"
                if state == "completed" and ready_mtime and post["ready_mtime"] and ready_mtime > post["ready_mtime"] + 1:
                    state = "rebuilt"
            else:
                state = "ready" if ready_mtime else "waiting"
            out.append({
                "name": sub.name,
                "ready": ready_mtime is not None,
                "state": state,
                "job_id": post["job_id"] if post else None,
                "error": post["job_error"] if post else None,
                "header_msg_id": post["header_msg_id"] if post else None,
                "posted_at": post["created_at"] if post else None,
                "last_test": {"kind": last_test["kind"], "status": last_test["job_status"] or "queued",
                              "job_id": last_test["job_id"]} if last_test else None,
            })
        return out

    # ---------------------------------------------------------------- posting

    async def scan(self) -> int:
        """Queue every READY folder that hasn't been posted yet. Returns how many."""
        cfg = load_config()
        self.last_scan_at = time.time()
        if not cfg.get("bundle_watch_enabled") or not cfg.get("bundle_channel_id") or self.watch_dir() is None:
            return 0
        if not self.coord.tg.client or not self.coord.tg.status()["authorized"]:
            return 0
        queued = 0
        for f in reversed(await self.folders()):  # oldest first
            if f["state"] == "ready":
                await self.post(f["name"], "post")
                queued += 1
        return queued

    async def post(self, folder_name: str, kind: str = "post") -> dict[str, Any]:
        """Queue one bundle folder: kind 'post' (the real channel), 'test' (the test
        channel) or 'dry_run' (nothing is sent to Telegram)."""
        cfg = load_config()
        root = self.watch_dir()
        if root is None:
            raise ValueError("Set the bundle folder to watch in Stable Bundles settings first.")
        if not folder_name or any(c in folder_name for c in "/\\") or folder_name in (".", ".."):
            raise ValueError("Not a bundle folder name.")
        folder = root / folder_name
        if not folder.is_dir():
            raise ValueError(f"{folder_name} isn't in {root}.")
        marker = cfg.get("bundle_marker") or "READY"
        mk = folder / marker
        if not mk.is_file():
            raise ValueError(f"{folder_name} isn't marked {marker} yet, so it may still be building.")

        if kind == "test":
            channel_id = cfg.get("bundle_test_channel_id") or cfg.get("release_default_channel_id") or ""
            channel_title = cfg.get("bundle_test_channel_title") or cfg.get("release_default_channel_title") or ""
            if not channel_id:
                raise ValueError("Choose a test channel in Stable Bundles settings first.")
        else:
            channel_id = cfg.get("bundle_channel_id") or ""
            channel_title = cfg.get("bundle_channel_title") or ""
            if not channel_id:
                raise ValueError("Choose the channel for bundles in Stable Bundles settings first.")
        if kind != "dry_run" and (not self.coord.tg.client or not self.coord.tg.status()["authorized"]):
            raise ValueError("Sign in to Telegram first.")

        cur = await self.db.conn.execute(
            """INSERT INTO bundle_posts (folder_name, folder_path, kind, channel_id, channel_title, ready_mtime, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (folder_name, str(folder), kind, channel_id, channel_title, mk.stat().st_mtime, time.time()),
        )
        await self.db.conn.commit()
        post_id = cur.lastrowid
        job = await self.coord.create_bundle_job(
            folder, channel_id, channel_title, post_id=post_id, dry_run=kind == "dry_run", test=kind == "test"
        )
        await self.db.conn.execute("UPDATE bundle_posts SET job_id = ? WHERE id = ?", (job["id"], post_id))
        await self.db.conn.commit()
        return job

    def settings(self) -> dict[str, Any]:
        cfg = load_config()
        keys = ("bundle_watch_enabled", "bundle_watch_dir", "bundle_channel_id", "bundle_channel_title",
                "bundle_test_channel_id", "bundle_test_channel_title", "bundle_marker", "bundle_include",
                "bundle_exclude", "bundle_readme_as_file", "bundle_post_manifest",
                "bundle_announcement", "bundle_caption_style")
        out = {k: cfg.get(k) for k in keys}
        out["watch_dir_ok"] = self.watch_dir() is not None
        out["test_fallback_title"] = cfg.get("release_default_channel_title") or ""
        out["last_scan_at"] = self.last_scan_at
        return out
