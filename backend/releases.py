"""Releases: watch GitHub repos and post each new release to Telegram.

This is ReleaseRelay's job, done inside TeleFreight: one app and one Telegram sign-in.
Posting goes through TeleFreight's upload engine as a "release" job, so it shows
in the same queue with pause/resume, live speed and FloodWait handling.
"""
from __future__ import annotations

import asyncio
import json
import math
import sqlite3
import time
import uuid
from pathlib import Path
from typing import Any

from .config import BASE_DIR, load_config, save_config
from .db import Database
from .github import GitHubClient, GitHubError, match_asset_filters, normalize_slug, parse_release_link

# Without a GitHub token, GitHub allows 60 requests an hour; use at most half.
ANON_POLLS_PER_HOUR = 30

REPO_FIELDS = (
    "enabled", "watch_stable", "watch_prereleases", "include_globs", "exclude_globs",
    "target_channel_id", "target_channel_title", "prerelease_channel_id", "prerelease_channel_title",
    "verify_sha256", "post_notes",
)
BOOL_REPO_FIELDS = ("enabled", "watch_stable", "watch_prereleases", "verify_sha256", "post_notes", "seeded")


def _repo_row(row: Any) -> dict[str, Any]:
    d = dict(row)
    for k in BOOL_REPO_FIELDS:
        d[k] = bool(d[k])
    d.pop("etag", None)
    return d


def default_releaserelay_path() -> Path:
    return BASE_DIR.parent / "ReleaseRelay"


class ReleaseManager:
    def __init__(self, db: Database, coordinator: Any) -> None:
        self.db = db
        self.coord = coordinator
        self.gh: GitHubClient = coordinator.gh
        self._task: asyncio.Task[None] | None = None
        self._wake = asyncio.Event()
        self._poll_lock = asyncio.Lock()
        self.last_poll_at: float | None = None
        self.next_poll_at: float | None = None
        self._warned_signin = False

    # ---------------------------------------------------------------- lifecycle

    async def start(self) -> None:
        self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except BaseException:
                pass

    def interval_s(self, repo_count: int) -> float:
        cfg = load_config()
        wanted = max(1.0, float(cfg.get("release_poll_minutes", 5))) * 60
        if not self.gh.token() and repo_count:
            # Each check of a repo is one request; stay well under 60/hour.
            wanted = max(wanted, math.ceil(repo_count * 3600 / ANON_POLLS_PER_HOUR))
        return wanted

    async def _loop(self) -> None:
        await asyncio.sleep(3)  # let Telegram sign-in settle after startup
        while True:
            try:
                repos = await self.list_repos()
                enabled = [r for r in repos if r["enabled"]]
                if load_config().get("release_watch_enabled", True) and enabled:
                    await self.poll_all()
                wait = self.interval_s(len(enabled))
                self.next_poll_at = time.time() + wait
                self._wake.clear()
                try:
                    await asyncio.wait_for(self._wake.wait(), timeout=wait)
                except asyncio.TimeoutError:
                    pass
            except asyncio.CancelledError:
                return
            except Exception as exc:  # never let the watcher die
                await self.coord.emit_event("error", f"Release watcher error: {exc}")
                await asyncio.sleep(60)

    def wake(self) -> None:
        self._wake.set()

    # ---------------------------------------------------------------- repos

    async def list_repos(self) -> list[dict[str, Any]]:
        cur = await self.db.conn.execute("SELECT * FROM release_repos ORDER BY slug COLLATE NOCASE")
        repos = [_repo_row(r) for r in await cur.fetchall()]
        for r in repos:
            cur = await self.db.conn.execute(
                """SELECT COUNT(*) AS n,
                          SUM(CASE WHEN h.job_id IS NOT NULL AND j.status = 'completed' THEN 1 ELSE 0 END) AS posted
                   FROM release_history h LEFT JOIN jobs j ON j.id = h.job_id WHERE h.repo_id = ?""",
                (r["id"],),
            )
            row = await cur.fetchone()
            r["releases_known"] = row["n"] or 0
            r["releases_posted"] = row["posted"] or 0
        return repos

    async def get_repo(self, repo_id: str) -> dict[str, Any] | None:
        cur = await self.db.conn.execute("SELECT * FROM release_repos WHERE id = ?", (repo_id,))
        row = await cur.fetchone()
        if not row:
            return None
        d = dict(row)
        for k in BOOL_REPO_FIELDS:
            d[k] = bool(d[k])
        return d

    async def add_repo(self, data: dict[str, Any]) -> dict[str, Any]:
        slug = normalize_slug(data.get("slug", ""))
        cur = await self.db.conn.execute("SELECT id FROM release_repos WHERE lower(slug) = lower(?)", (slug,))
        if await cur.fetchone():
            raise ValueError(f"{slug} is already being watched.")
        info = await self.gh.get_repo(slug)  # checks it exists (and that we can see it)
        slug = info["slug"]
        now = time.time()
        repo_id = uuid.uuid4().hex[:12]
        values = {k: data.get(k) for k in REPO_FIELDS if data.get(k) is not None}
        cols = ["id", "slug", "created_at", "updated_at", *values.keys()]
        params = [repo_id, slug, now, now, *[int(v) if isinstance(v, bool) else v for v in values.values()]]
        await self.db.conn.execute(
            f"INSERT INTO release_repos ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})", params
        )
        await self.db.conn.commit()
        await self.coord.emit_event("info", f"Watching GitHub releases of {slug}")
        repo = await self.get_repo(repo_id)
        assert repo is not None
        try:
            await self.poll_repo(repo)  # first check: marks existing releases as seen
        except GitHubError as exc:
            await self._set_repo(repo_id, last_error=str(exc))
        return await self.get_repo(repo_id) or repo

    async def update_repo(self, repo_id: str, data: dict[str, Any]) -> dict[str, Any] | None:
        fields = {k: (int(v) if isinstance(v, bool) else v) for k, v in data.items() if k in REPO_FIELDS and v is not None}
        if fields:
            await self._set_repo(repo_id, **fields)
        return await self.get_repo(repo_id)

    async def delete_repo(self, repo_id: str) -> None:
        repo = await self.get_repo(repo_id)
        await self.db.conn.execute("DELETE FROM release_history WHERE repo_id = ?", (repo_id,))
        await self.db.conn.execute("DELETE FROM release_repos WHERE id = ?", (repo_id,))
        await self.db.conn.commit()
        if repo:
            await self.coord.emit_event("info", f"Stopped watching {repo['slug']}")

    async def _set_repo(self, repo_id: str, **fields: Any) -> None:
        fields["updated_at"] = time.time()
        cols = ", ".join(f"{k} = ?" for k in fields)
        await self.db.conn.execute(f"UPDATE release_repos SET {cols} WHERE id = ?", [*fields.values(), repo_id])
        await self.db.conn.commit()

    # ---------------------------------------------------------------- history

    async def _known_release_ids(self, repo_id: str) -> set[int]:
        cur = await self.db.conn.execute("SELECT release_id FROM release_history WHERE repo_id = ?", (repo_id,))
        return {int(r[0]) for r in await cur.fetchall()}

    async def _record(self, repo_id: str, release: dict[str, Any], status: str, job_id: str | None = None) -> int:
        now = time.time()
        cur = await self.db.conn.execute(
            """INSERT INTO release_history (repo_id, release_id, tag_name, release_name, is_prerelease, status,
                                            job_id, published_at, created_at, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(repo_id, release_id) DO UPDATE SET status = excluded.status,
                   job_id = COALESCE(excluded.job_id, release_history.job_id), updated_at = excluded.updated_at""",
            (repo_id, int(release["id"]), release.get("tag_name") or "", release.get("name") or "",
             1 if release.get("prerelease") else 0, status, job_id, release.get("published_at"), now, now),
        )
        await self.db.conn.commit()
        cur = await self.db.conn.execute(
            "SELECT id FROM release_history WHERE repo_id = ? AND release_id = ?", (repo_id, int(release["id"]))
        )
        return int((await cur.fetchone())[0])

    # ---------------------------------------------------------------- polling

    def _target_for(self, repo: dict[str, Any], release: dict[str, Any]) -> tuple[str, str]:
        cfg = load_config()
        if release.get("prerelease") and repo.get("prerelease_channel_id"):
            return repo["prerelease_channel_id"], repo.get("prerelease_channel_title") or ""
        if repo.get("target_channel_id"):
            return repo["target_channel_id"], repo.get("target_channel_title") or ""
        return str(cfg.get("release_default_channel_id") or ""), str(cfg.get("release_default_channel_title") or "")

    async def poll_all(self) -> int:
        async with self._poll_lock:
            queued = 0
            for repo in [r for r in await self.list_repos() if r["enabled"]]:
                full = await self.get_repo(repo["id"])
                if not full:
                    continue
                try:
                    queued += await self.poll_repo(full)
                except GitHubError as exc:
                    await self._set_repo(repo["id"], last_error=str(exc), last_checked_at=time.time())
            self.last_poll_at = time.time()
            return queued

    async def poll_repo(self, repo: dict[str, Any]) -> int:
        """Check one repo. Returns how many new releases were queued for posting."""
        not_modified, etag, releases = await self.gh.fetch_releases(
            repo["slug"], etag=repo.get("etag") if repo["seeded"] else None
        )
        now = time.time()
        if not_modified:
            await self._set_repo(repo["id"], last_checked_at=now, last_error=None)
            return 0
        releases = [r for r in releases if not r.get("draft")]
        latest = releases[0].get("tag_name") if releases else repo.get("latest_seen_tag")

        if not repo["seeded"]:
            for r in releases:
                await self._record(repo["id"], r, "seen")
            await self._set_repo(repo["id"], seeded=1, etag=etag, last_checked_at=now, last_error=None, latest_seen_tag=latest)
            if releases:
                await self.coord.emit_event(
                    "info",
                    f"{repo['slug']}: {len(releases)} existing release(s) marked as already seen. "
                    "New ones will be posted; use Releases to post an older one.",
                )
            return 0

        known = await self._known_release_ids(repo["id"])
        new = [r for r in reversed(releases) if int(r["id"]) not in known]  # oldest first
        queued, blocked = 0, None
        for r in new:
            wanted = r.get("prerelease") and repo["watch_prereleases"] or (not r.get("prerelease") and repo["watch_stable"])
            if not wanted:
                await self._record(repo["id"], r, "skipped")
                continue
            target_id, target_title = self._target_for(repo, r)
            if not target_id:
                blocked = "No channel to post to. Set one for this repo or a default channel in Releases settings."
                break
            if not self.coord.tg.client or not self.coord.tg.status()["authorized"]:
                blocked = "Sign in to Telegram so new releases can be posted."
                break
            history_id = await self._record(repo["id"], r, "queued")
            job = await self.coord.create_release_job(repo, r, target_id, target_title, history_id=history_id)
            await self._record(repo["id"], r, "queued", job_id=job["id"])
            queued += 1
        # If something blocked posting, forget the ETag so the next check sees these again.
        await self._set_repo(
            repo["id"], etag=None if blocked else etag, last_checked_at=now, last_error=blocked, latest_seen_tag=latest
        )
        return queued

    async def post_release(self, repo_id: str, release_id: int, dry_run: bool = False) -> dict[str, Any]:
        """Post one release now (from the Release Explorer), whether or not it was seen."""
        repo = await self.get_repo(repo_id)
        if not repo:
            raise ValueError("Repo not found.")
        release = await self.gh.fetch_release(repo["slug"], release_id)
        target_id, target_title = self._target_for(repo, release)
        if not target_id:
            raise ValueError("No channel to post to. Set one for this repo or a default channel in Releases settings.")
        if not dry_run and (not self.coord.tg.client or not self.coord.tg.status()["authorized"]):
            raise ValueError("Sign in to Telegram first.")
        history_id = await self._record(repo_id, release, "queued")
        job = await self.coord.create_release_job(repo, release, target_id, target_title, history_id=history_id, dry_run=dry_run)
        await self._record(repo_id, release, "queued", job_id=job["id"])
        return job

    # ---------------------------------------------------------------- release links

    async def link_preview(self, url: str) -> dict[str, Any]:
        """What a pasted GitHub link points to: the release and its files. If the link
        is a direct file download, that file comes pre-selected."""
        link = parse_release_link(url)
        release = await self.gh.fetch_release_by_tag(link["slug"], link["tag"])
        _, assets = match_asset_filters(release.get("assets") or [], "", "")
        preselect = [link["asset"]] if link["asset"] and any(a["name"] == link["asset"] for a in assets) else [a["name"] for a in assets]
        notes = (release.get("body") or "").strip()
        return {
            "slug": link["slug"],
            "release": {
                "id": release["id"], "tag_name": release.get("tag_name"), "name": release.get("name") or release.get("tag_name"),
                "prerelease": bool(release.get("prerelease")), "published_at": release.get("published_at"),
                "notes": notes[:1200] + ("…" if len(notes) > 1200 else ""),
                "html_url": release.get("html_url") or f"https://github.com/{link['slug']}/releases",
            },
            "assets": assets,
            "preselect": preselect,
            "default_channel_id": load_config().get("release_default_channel_id") or "",
        }

    async def post_link(
        self, url: str, release_id: int, asset_names: list[str], channel_id: str, channel_title: str,
        post_notes: bool = True, verify_sha256: bool = True, dry_run: bool = False,
    ) -> dict[str, Any]:
        """Post one release from a pasted link to a channel, without watching the repo."""
        slug = parse_release_link(url)["slug"]
        if not channel_id:
            raise ValueError("Choose a channel to post to.")
        if not asset_names and not post_notes:
            raise ValueError("Pick at least one file, or tick the announcement.")
        if not dry_run and (not self.coord.tg.client or not self.coord.tg.status()["authorized"]):
            raise ValueError("Sign in to Telegram first.")
        release = await self.gh.fetch_release(slug, release_id)
        names = {a.get("name") for a in release.get("assets") or []}
        missing = [n for n in asset_names if n not in names]
        if missing:
            raise ValueError(f"These files aren't in that release (any more): {', '.join(missing[:3])}")
        one_off = {"id": None, "slug": slug, "include_globs": "", "exclude_globs": "",
                   "post_notes": post_notes, "verify_sha256": verify_sha256}
        # An empty list means "announcement only".
        return await self.coord.create_release_job(
            one_off, release, channel_id, channel_title, dry_run=dry_run, asset_names=list(asset_names),
        )

    # ---------------------------------------------------------------- explorer / preview

    async def explore(self, repo_id: str) -> list[dict[str, Any]]:
        repo = await self.get_repo(repo_id)
        if not repo:
            raise ValueError("Repo not found.")
        _, _, releases = await self.gh.fetch_releases(repo["slug"], per_page=30)
        cur = await self.db.conn.execute(
            """SELECT h.release_id, h.status, h.job_id, j.status AS job_status
               FROM release_history h LEFT JOIN jobs j ON j.id = h.job_id WHERE h.repo_id = ?""",
            (repo_id,),
        )
        hist = {int(r["release_id"]): dict(r) for r in await cur.fetchall()}
        out = []
        for r in releases:
            if r.get("draft"):
                continue
            matched, _ = match_asset_filters(r.get("assets") or [], repo["include_globs"], repo["exclude_globs"])
            h = hist.get(int(r["id"]), {})
            out.append({
                "id": r["id"], "tag_name": r.get("tag_name"), "name": r.get("name") or r.get("tag_name"),
                "prerelease": bool(r.get("prerelease")), "published_at": r.get("published_at"),
                "matched_count": len(matched), "matched_bytes": sum(a["size"] for a in matched),
                "status": h.get("job_status") or h.get("status") or "new", "job_id": h.get("job_id"),
            })
        return out

    async def preview(self, slug: str, include_globs: str, exclude_globs: str) -> dict[str, Any]:
        slug = normalize_slug(slug)
        _, _, releases = await self.gh.fetch_releases(slug, per_page=5)
        latest = next((r for r in releases if not r.get("draft")), None)
        if not latest:
            return {"slug": slug, "release": None, "assets": []}
        _, annotated = match_asset_filters(latest.get("assets") or [], include_globs, exclude_globs)
        return {"slug": slug, "release": {"tag_name": latest.get("tag_name"), "name": latest.get("name"),
                                          "prerelease": bool(latest.get("prerelease"))}, "assets": annotated}

    def status(self, repo_count: int) -> dict[str, Any]:
        cfg = load_config()
        rr = default_releaserelay_path()
        return {
            "watch_enabled": bool(cfg.get("release_watch_enabled", True)),
            "poll_minutes": cfg.get("release_poll_minutes", 5),
            "effective_interval_s": self.interval_s(repo_count),
            "has_github_token": bool(self.gh.token()),
            "rate_limit": self.gh.rate_limit,
            "last_poll_at": self.last_poll_at,
            "next_poll_at": self.next_poll_at,
            "default_channel_id": cfg.get("release_default_channel_id") or "",
            "default_channel_title": cfg.get("release_default_channel_title") or "",
            "releaserelay_path": str(rr),
            "releaserelay_found": (rr / "data" / "releaserelay.db").is_file(),
        }

    # ---------------------------------------------------------------- import

    async def import_releaserelay(self, folder: str | None = None) -> dict[str, Any]:
        """Bring over ReleaseRelay's repos and the releases it already handled (so
        nothing is posted twice), plus its GitHub token and default channel if
        TeleFreight doesn't have its own yet. ReleaseRelay itself isn't changed."""
        base = Path(folder).expanduser() if folder else default_releaserelay_path()
        db_path = base if base.suffix == ".db" else base / "data" / "releaserelay.db"
        if not db_path.is_file():
            raise ValueError(f"Couldn't find ReleaseRelay's database at {db_path}.")
        cfg_path = db_path.parent / "config.json"

        def _read() -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]:
            con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
            con.row_factory = sqlite3.Row
            try:
                repos = [dict(r) for r in con.execute("SELECT * FROM repos")]
                hist = [dict(r) for r in con.execute("SELECT * FROM mirrored_releases")]
            finally:
                con.close()
            rr_cfg = json.loads(cfg_path.read_text(encoding="utf-8")) if cfg_path.is_file() else {}
            return repos, hist, rr_cfg

        rr_repos, rr_hist, rr_cfg = await asyncio.to_thread(_read)
        existing = {r["slug"].lower(): r["id"] for r in await self.list_repos()}
        added, skipped, history_rows = 0, 0, 0
        now = time.time()
        for r in rr_repos:
            slug = r["slug"]
            if slug.lower() in existing:
                skipped += 1
                continue
            repo_id = uuid.uuid4().hex[:12]
            await self.db.conn.execute(
                """INSERT INTO release_repos (id, slug, enabled, watch_stable, watch_prereleases, include_globs,
                       exclude_globs, target_channel_id, target_channel_title, prerelease_channel_id,
                       prerelease_channel_title, verify_sha256, post_notes, seeded, last_checked_at,
                       latest_seen_tag, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, NULL, ?, ?, ?)""",
                (repo_id, slug, int(r.get("enabled", 1)), int(r.get("watch_stable", 1)),
                 int(r.get("watch_prereleases", 0)), r.get("include_globs") or "", r.get("exclude_globs") or "",
                 r.get("target_channel_id") or "", r.get("target_channel_title") or "",
                 r.get("prerelease_channel_id") or "", r.get("prerelease_channel_title") or "",
                 int(r.get("verify_sha256", 1)), int(r.get("post_notes", 1)), r.get("latest_seen_tag"), now, now),
            )
            existing[slug.lower()] = repo_id
            added += 1
            for h in (x for x in rr_hist if x.get("repo_id") == r["id"]):
                await self.db.conn.execute(
                    """INSERT OR IGNORE INTO release_history (repo_id, release_id, tag_name, release_name,
                           is_prerelease, status, header_msg_id, published_at, created_at, updated_at)
                       VALUES (?, ?, ?, ?, ?, 'seen', ?, ?, ?, ?)""",
                    (repo_id, int(h["github_release_id"]), h.get("tag_name") or "", h.get("release_name") or "",
                     int(h.get("is_prerelease") or 0), h.get("header_msg_id"), h.get("published_at"), now, now),
                )
                history_rows += 1
        await self.db.conn.commit()

        cfg = load_config()
        settings_copied = []
        updates: dict[str, Any] = {}
        if rr_cfg.get("github_token") and not cfg.get("github_token"):
            updates["github_token"] = rr_cfg["github_token"]
            settings_copied.append("GitHub token")
        if rr_cfg.get("default_channel_id") and not cfg.get("release_default_channel_id"):
            updates["release_default_channel_id"] = str(rr_cfg["default_channel_id"])
            updates["release_default_channel_title"] = rr_cfg.get("default_channel_title") or ""
            settings_copied.append("default channel")
        if updates:
            save_config(updates)

        summary = (f"Imported {added} repo(s) and {history_rows} past release(s) from ReleaseRelay"
                   + (f"; skipped {skipped} already watched" if skipped else "")
                   + (f"; copied its {' and '.join(settings_copied)}" if settings_copied else "") + ".")
        await self.coord.emit_event("info", summary)
        self.wake()
        return {"added": added, "skipped": skipped, "history": history_rows, "settings": settings_copied, "summary": summary}
