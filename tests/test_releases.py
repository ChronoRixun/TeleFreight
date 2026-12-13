"""Releases (GitHub watcher) tests, with a fake GitHub that serves real bytes."""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest

from backend import coordinator as coord_mod
from backend import releases as rel_mod
from backend.coordinator import UploadCoordinator, _release_caption
from backend.db import Database
from backend.github import (
    TG_MESSAGE_LIMIT,
    format_release_header_html,
    match_asset_filters,
    normalize_slug,
    parse_sha256sums,
)
from backend.releases import ReleaseManager
from backend.telegram_client import TelegramManager


# ---------------------------------------------------------------- fakes

def make_release(rid: int, tag: str, assets: dict[str, bytes], prerelease: bool = False, body: str = "") -> dict:
    return {
        "id": rid, "tag_name": tag, "name": f"Release {tag}", "prerelease": prerelease, "draft": False,
        "body": body or f"## What's new in {tag}\n- **Faster** uploads\n- Fixed `crash`",
        "published_at": "2026-12-13T10:00:00Z",
        "assets": [
            {"id": rid * 100 + i, "name": n, "size": len(d), "browser_download_url": f"https://x/{n}", "url": f"api/{n}"}
            for i, (n, d) in enumerate(assets.items())
        ],
        "_data": assets,
    }


class FakeGitHub:
    def __init__(self) -> None:
        self.releases: dict[str, list[dict]] = {}
        self.rate_limit = {"limit": 60, "remaining": 59, "reset_at": 0}
        self.etag_hits = 0

    def token(self) -> str:
        return ""

    async def get_repo(self, slug):
        slug = normalize_slug(slug)
        if slug not in self.releases:
            raise rel_mod.GitHubError("Repo not found.")
        return {"slug": slug, "private": False, "description": ""}

    async def fetch_releases(self, slug, etag=None, per_page=20):
        rels = sorted(self.releases.get(slug, []), key=lambda r: -r["id"])
        tag = f'"{len(rels)}-{rels[0]["id"] if rels else 0}"'
        if etag and etag == tag:
            self.etag_hits += 1
            return True, etag, []
        return False, tag, [{k: v for k, v in r.items() if k != "_data"} for r in rels]

    async def fetch_release_by_tag(self, slug, tag):
        rels = sorted(self.releases[slug], key=lambda r: -r["id"])
        r = next(r for r in rels if r["tag_name"] == tag) if tag else rels[0]
        return {k: v for k, v in r.items() if k != "_data"}

    async def fetch_release(self, slug, release_id):
        r = next(r for r in self.releases[slug] if r["id"] == release_id)
        return {k: v for k, v in r.items() if k != "_data"}

    def _data(self, name):
        for rels in self.releases.values():
            for r in rels:
                if name in r["_data"]:
                    return r["_data"][name]
        raise KeyError(name)

    async def fetch_text_asset(self, asset):
        return self._data(asset["name"]).decode()

    async def download_asset(self, asset, dest, on_bytes=None, cancel_event=None, pause_event=None):
        dest.parent.mkdir(parents=True, exist_ok=True)
        data = self._data(asset["name"])
        dest.write_bytes(data)
        if on_bytes:
            on_bytes(len(data))
        return dest


def signed_in_tg() -> TelegramManager:
    tg = TelegramManager()
    tg.client = SimpleNamespace(is_connected=lambda: True, session=SimpleNamespace(dc_id=1))  # type: ignore[assignment]
    tg._me = SimpleNamespace(id=1, premium=True, username="u", first_name="", last_name="", phone="")
    return tg


@pytest.fixture
def env(tmp_path: Path, monkeypatch):
    """A coordinator + release manager on a temp DB, with fake GitHub and temp config."""
    cfg_store = {"seven_zip_path": "", "staging_dir": str(tmp_path / "stage"), "max_total_sockets": 16,
                 "release_default_channel_id": "", "release_default_channel_title": "",
                 "release_poll_minutes": 5, "release_watch_enabled": True}

    def load():
        return dict(cfg_store)

    def save(updates):
        cfg_store.update(updates)
        return dict(cfg_store)

    for mod in (coord_mod, rel_mod):
        monkeypatch.setattr(mod, "load_config", load)
    monkeypatch.setattr(rel_mod, "save_config", save)

    async def make():
        db = Database(tmp_path / "t.db")
        await db.connect()
        coord = UploadCoordinator(db, signed_in_tg())
        gh = FakeGitHub()
        coord.gh = gh  # type: ignore[assignment]
        rm = ReleaseManager(db, coord)
        return db, coord, rm, gh

    return SimpleNamespace(make=make, cfg=cfg_store, tmp=tmp_path)


async def wait_job(db, job_id, timeout=20):
    for _ in range(int(timeout / 0.05)):
        job = await db.get_job(job_id, include_parts=True)
        if job["status"] in ("completed", "failed", "cancelled"):
            return job
        await asyncio.sleep(0.05)
    return await db.get_job(job_id, include_parts=True)


# ---------------------------------------------------------------- helpers

def test_slug_and_filters():
    assert normalize_slug("https://github.com/ChronoRixun/show26-pc/") == "ChronoRixun/show26-pc"
    assert normalize_slug("owner/repo.git") == "owner/repo"
    with pytest.raises(ValueError):
        normalize_slug("not a repo")
    assets = [{"name": n, "size": 1} for n in ("show26-pc-1.zip", "source.zip", "SHA256SUMS.txt")]
    matched, annotated = match_asset_filters(assets, "*.zip", "source*")
    assert [a["name"] for a in matched] == ["show26-pc-1.zip"]
    assert [a["reason"] for a in annotated] == ["matched", "excluded", "no include match"]
    assert parse_sha256sums(f"{'A' * 64}  dist/app.zip\n") == {"app.zip": "a" * 64}


def test_header_fits_telegram_and_keeps_tags_balanced():
    rel = make_release(1, "v2.0", {"a.zip": b"x"}, body="\n".join(f"- **item {i}** with `code` [link](https://e.com/{i})" for i in range(800)))
    out = format_release_header_html("o/r", rel, [{"name": "a.zip", "size": 1}])
    assert len(out) <= TG_MESSAGE_LIMIT
    for tag in ("b", "code", "a"):
        assert len(re.findall(f"<{tag}[ >]", out)) == out.count(f"</{tag}>")
    assert "[STABLE RELEASE]" in out and "truncated" in out


# ---------------------------------------------------------------- watcher

def test_first_add_marks_existing_releases_seen(env):
    async def _run():
        db, coord, rm, gh = await env.make()
        gh.releases["o/r"] = [make_release(1, "v1.0", {"a.zip": b"1"}), make_release(2, "v1.1", {"a.zip": b"2"})]
        try:
            repo = await rm.add_repo({"slug": "o/r", "include_globs": "*.zip"})
            assert repo["seeded"]
            assert await db.list_jobs() == []
            repos = await rm.list_repos()
            assert repos[0]["releases_known"] == 2
        finally:
            await coord.stop()
            await db.close()
    asyncio.run(_run())


def test_new_release_is_queued_and_betas_follow_settings(env):
    async def _run():
        db, coord, rm, gh = await env.make()
        env.cfg["release_default_channel_id"] = "-1001"
        gh.releases["o/r"] = [make_release(1, "v1.0", {"a.zip": b"1"})]
        try:
            repo = await rm.add_repo({"slug": "o/r", "watch_prereleases": False})
            gh.releases["o/r"].append(make_release(2, "v1.1-beta", {"a.zip": b"2"}, prerelease=True))
            gh.releases["o/r"].append(make_release(3, "v1.1", {"a.zip": b"3"}))
            queued = await rm.poll_repo(await rm.get_repo(repo["id"]))
            assert queued == 1
            jobs = await db.list_jobs()
            assert [j["name"] for j in jobs] == ["o/r v1.1"]
            assert jobs[0]["mode"] == "release" and jobs[0]["target_channel_id"] == "-1001"
            # Nothing new: the repo answers "not modified" and nothing more is queued.
            assert await rm.poll_repo(await rm.get_repo(repo["id"])) == 0
            assert gh.etag_hits == 1
        finally:
            await coord.stop()
            await db.close()
    asyncio.run(_run())


def test_release_waits_until_a_channel_is_set(env):
    async def _run():
        db, coord, rm, gh = await env.make()
        gh.releases["o/r"] = [make_release(1, "v1.0", {"a.zip": b"1"})]
        try:
            repo = await rm.add_repo({"slug": "o/r"})
            gh.releases["o/r"].append(make_release(2, "v2.0", {"a.zip": b"2"}))
            assert await rm.poll_repo(await rm.get_repo(repo["id"])) == 0
            stuck = await rm.get_repo(repo["id"])
            assert "No channel" in stuck["last_error"]
            env.cfg["release_default_channel_id"] = "-1002"
            # The ETag was dropped, so the next check sees v2.0 again and queues it.
            assert await rm.poll_repo(await rm.get_repo(repo["id"])) == 1
        finally:
            await coord.stop()
            await db.close()
    asyncio.run(_run())


# ---------------------------------------------------------------- release jobs

def test_release_job_downloads_verifies_and_posts(env):
    async def _run():
        db, coord, rm, gh = await env.make()
        env.cfg["release_default_channel_id"] = "-1001"
        app_zip, tool_zip = os.urandom(700_000), os.urandom(5000)
        sums = f"{hashlib.sha256(app_zip).hexdigest()}  app.zip\n{hashlib.sha256(tool_zip).hexdigest()}  tool.zip\n"
        gh.releases["o/r"] = [make_release(7, "v3.0", {"app.zip": app_zip, "tool.zip": tool_zip, "src.tar.gz": b"s",
                                                       "SHA256SUMS.txt": sums.encode()})]
        try:
            repo_id = (await rm.add_repo({"slug": "o/r", "include_globs": "*.zip"}))["id"]
            job = await rm.post_release(repo_id, 7, dry_run=True)
            job = await wait_job(db, job["id"])
            assert job["status"] == "completed", job.get("error_message")
            assert [p["filename"] for p in job["parts"]] == ["app.zip", "tool.zip"]
            assert all(p["status"] == "posted" for p in job["parts"])
            meta = json.loads(job["meta"])
            assert meta["header_msg_id"] == 5000  # announcement posted (dry run)
            assert all(a["verified"] for a in meta["assets"])
            cap = _release_caption(job, job["parts"][0])
            assert "<b>o/r</b>" in cap and "SHA-256 verified" in cap and hashlib.sha256(app_zip).hexdigest() in cap
            explored = await rm.explore(repo_id)
            assert explored[0]["status"] == "completed"
        finally:
            await coord.stop()
            await db.close()
    asyncio.run(_run())


def test_release_job_rejects_a_corrupt_download(env):
    async def _run():
        db, coord, rm, gh = await env.make()
        env.cfg["release_default_channel_id"] = "-1001"
        gh.releases["o/r"] = [make_release(8, "v4.0", {"app.zip": b"real bytes", "SHA256SUMS.txt": f"{'0' * 64}  app.zip\n".encode()})]
        try:
            repo_id = (await rm.add_repo({"slug": "o/r", "include_globs": "*.zip"}))["id"]
            job = await wait_job(db, (await rm.post_release(repo_id, 8, dry_run=True))["id"])
            assert job["status"] == "failed"
            assert "checksum" in job["error_message"]
            assert json.loads(job["meta"]).get("header_msg_id") is None  # nothing announced
        finally:
            await coord.stop()
            await db.close()
    asyncio.run(_run())


def test_oversized_release_file_is_split(env, monkeypatch):
    from backend.config import detect_7z_path

    seven = detect_7z_path()
    if not seven:
        pytest.skip("7z.exe not installed")
    env.cfg["seven_zip_path"] = seven
    monkeypatch.setattr(TelegramManager, "max_file_bytes", property(lambda self: 1_500_000))
    monkeypatch.setattr(TelegramManager, "safe_split_mb", property(lambda self: 1))

    async def _run():
        db, coord, rm, gh = await env.make()
        env.cfg["release_default_channel_id"] = "-1001"
        big = os.urandom(2_600_000)
        gh.releases["o/r"] = [make_release(9, "v5.0", {"big.zip": big})]
        try:
            repo_id = (await rm.add_repo({"slug": "o/r"}))["id"]
            job = await wait_job(db, (await rm.post_release(repo_id, 9, dry_run=True))["id"], timeout=60)
            assert job["status"] == "completed", job.get("error_message")
            names = [p["filename"] for p in job["parts"]]
            assert names[0] == "big.zip.7z.001" and len(names) >= 3
            cap = _release_caption(job, job["parts"][1])
            assert f"Part 2/{len(names)} of big.zip" in cap
        finally:
            await coord.stop()
            await db.close()
    asyncio.run(_run())


# ---------------------------------------------------------------- import

def _fake_releaserelay(folder: Path) -> None:
    (folder / "data").mkdir(parents=True)
    con = sqlite3.connect(folder / "data" / "releaserelay.db")
    con.executescript("""
        CREATE TABLE repos (id TEXT, slug TEXT, enabled INT, watch_stable INT, watch_prereleases INT,
            include_globs TEXT, exclude_globs TEXT, target_channel_id TEXT, target_channel_title TEXT,
            prerelease_channel_id TEXT, prerelease_channel_title TEXT, topic_id INT, verify_sha256 INT,
            post_notes INT, latest_seen_tag TEXT);
        CREATE TABLE mirrored_releases (repo_id TEXT, github_release_id INT, tag_name TEXT, release_name TEXT,
            is_prerelease INT, status TEXT, header_msg_id INT, published_at TEXT);
        INSERT INTO repos VALUES ('r1', 'o/r', 1, 1, 1, 'show-*.zip', '', '', '', '', '', NULL, 1, 0, 'v1.1');
        INSERT INTO mirrored_releases VALUES ('r1', 1, 'v1.0', 'v1.0', 0, 'completed', 30, '2026-12-01');
        INSERT INTO mirrored_releases VALUES ('r1', 2, 'v1.1', 'v1.1', 0, 'seen', NULL, '2026-12-02');
    """)
    con.commit()
    con.close()
    (folder / "data" / "config.json").write_text(json.dumps(
        {"github_token": "ghp_test", "default_channel_id": "-1005", "default_channel_title": "Testing"}))


def test_import_from_releaserelay(env):
    async def _run():
        db, coord, rm, gh = await env.make()
        rr = env.tmp / "ReleaseRelay"
        _fake_releaserelay(rr)
        gh.releases["o/r"] = [make_release(1, "v1.0", {"show-a.zip": b"1"}), make_release(2, "v1.1", {"show-a.zip": b"2"})]
        try:
            res = await rm.import_releaserelay(str(rr))
            assert (res["added"], res["history"]) == (1, 2)
            assert set(res["settings"]) == {"GitHub token", "default channel"}
            assert env.cfg["release_default_channel_id"] == "-1005"
            repo = (await rm.list_repos())[0]
            assert repo["include_globs"] == "show-*.zip" and repo["seeded"] and not repo["post_notes"]
            # Imported history means nothing old is re-posted...
            assert await rm.poll_repo(await rm.get_repo(repo["id"])) == 0
            # ...but a genuinely new release is.
            gh.releases["o/r"].append(make_release(3, "v1.2", {"show-a.zip": b"3"}))
            assert await rm.poll_repo(await rm.get_repo(repo["id"])) == 1
            # Importing again doesn't duplicate the repo.
            assert (await rm.import_releaserelay(str(rr)))["skipped"] == 1
        finally:
            await coord.stop()
            await db.close()
    asyncio.run(_run())


# ---------------------------------------------------------------- release links

from backend.github import parse_release_link  # noqa: E402


def test_parse_release_link():
    assert parse_release_link("https://github.com/o/r/releases/tag/v1.2") == {"slug": "o/r", "tag": "v1.2", "asset": None}
    assert parse_release_link("github.com/o/r/releases/latest")["tag"] is None
    assert parse_release_link("https://github.com/o/r/releases/download/v1.2/app%20x64.zip") == {
        "slug": "o/r", "tag": "v1.2", "asset": "app x64.zip"}
    assert parse_release_link("https://github.com/o/r") == {"slug": "o/r", "tag": None, "asset": None}
    assert parse_release_link("o/r")["slug"] == "o/r"
    with pytest.raises(ValueError):
        parse_release_link("https://gitlab.com/o/r")


def test_link_posts_only_the_picked_files(env):
    async def _run():
        db, coord, rm, gh = await env.make()
        a, b = os.urandom(3000), os.urandom(4000)
        gh.releases["o/r"] = [make_release(5, "v1.0", {"a.zip": a, "b.zip": b, "src.zip": b"s"})]
        try:
            prev = await rm.link_preview("https://github.com/o/r/releases/download/v1.0/b.zip")
            assert prev["release"]["tag_name"] == "v1.0"
            assert prev["preselect"] == ["b.zip"]  # a direct file link picks that file
            assert [x["name"] for x in prev["assets"]] == ["a.zip", "b.zip", "src.zip"]

            with pytest.raises(ValueError, match="channel"):
                await rm.post_link(prev["slug"], 5, ["b.zip"], "", "", dry_run=True)
            with pytest.raises(ValueError, match="aren't in that release"):
                await rm.post_link(prev["slug"], 5, ["nope.zip"], "-1001", "Chan", dry_run=True)

            job = await rm.post_link("https://github.com/o/r/releases/tag/v1.0", 5, ["a.zip", "b.zip"],
                                     "-1001", "Chan", dry_run=True)
            job = await wait_job(db, job["id"])
            assert job["status"] == "completed", job.get("error_message")
            assert [p["filename"] for p in job["parts"]] == ["a.zip", "b.zip"]
            assert job["target_channel_title"] == "Chan"
            assert json.loads(job["meta"])["header_msg_id"] == 5000
            assert await rm.list_repos() == []  # a link doesn't start watching the repo
        finally:
            await coord.stop()
            await db.close()
    asyncio.run(_run())


def test_link_announcement_only(env):
    async def _run():
        db, coord, rm, gh = await env.make()
        gh.releases["o/r"] = [make_release(6, "v2.0", {"a.zip": b"x"})]
        try:
            job = await wait_job(db, (await rm.post_link("o/r", 6, [], "-1001", "Chan", post_notes=True, dry_run=True))["id"])
            assert job["status"] == "completed", job.get("error_message")
            assert job["parts"] == []
            assert json.loads(job["meta"])["header_msg_id"] == 5000
            with pytest.raises(ValueError, match="at least one file"):
                await rm.post_link("o/r", 6, [], "-1001", "Chan", post_notes=False, dry_run=True)
        finally:
            await coord.stop()
            await db.close()
    asyncio.run(_run())
