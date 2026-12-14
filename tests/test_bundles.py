"""Stable bundle tests: a sample bundle laid out like stable-bundle.py builds it."""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from backend import bundles as bundles_mod
from backend import coordinator as coord_mod
from backend.bundles import (
    BundleWatcher,
    bundle_display_names,
    bundle_file_wanted,
    parse_bundle_sums,
    select_bundle_files,
)
from backend.coordinator import UploadCoordinator, _bundle_caption
from backend.db import Database
from backend.telegram_client import TelegramManager

ANNOUNCEMENT = "📦 The Show PC — Paquete estable / Stable bundle\nES: hola\nEN: hello\nhttps://example.invalid/invite"


def make_bundle(root: Path, name: str = "2026-12-13", ready: bool = True, readme: str | None = ANNOUNCEMENT,
                sums_override: dict[str, str] | None = None, extra_sums: dict[str, str] | None = None) -> Path:
    folder = root / name
    files = {
        "launcher/show-pc-1.9.5-win64.zip": os.urandom(3000),
        "show23/show23-pc-0.2.17.zip": os.urandom(2000),
        "show23/set.json": b'{"a": 1}',
        "show24/set.json": b'{"b": 2}',
        "show26/show26-python-0.1.7.zip": os.urandom(1500),
        "show26/show26-source-0.1.15.zip": os.urandom(500),
    }
    for rel, data in files.items():
        p = folder / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
    (folder / "README.txt").write_text("long readme " * 50, encoding="utf-8")
    if readme is not None:
        (folder / "README.telegram.txt").write_text(readme, encoding="utf-8")
    sums = {rel: hashlib.sha256(d).hexdigest() for rel, d in files.items()}
    sums.update(sums_override or {})
    sums.update(extra_sums or {})
    (folder / "SHA256SUMS.txt").write_text("".join(f"{h}  {rel}\n" for rel, h in sorted(sums.items())), encoding="utf-8")
    if ready:
        (folder / "READY").write_text("ok")
    return folder


def signed_in_tg() -> TelegramManager:
    tg = TelegramManager()
    tg.client = SimpleNamespace(is_connected=lambda: True, session=SimpleNamespace(dc_id=1))  # type: ignore[assignment]
    tg._me = SimpleNamespace(id=1, premium=True, username="u", first_name="", last_name="", phone="")
    return tg


@pytest.fixture
def env(tmp_path: Path, monkeypatch):
    watch = tmp_path / "stable-bundle"
    watch.mkdir()
    cfg = {"bundle_watch_enabled": False, "bundle_watch_dir": str(watch), "bundle_channel_id": "-100OFICIAL",
           "bundle_channel_title": "The Show PC (Oficial)", "bundle_test_channel_id": "-100TEST",
           "bundle_test_channel_title": "Testing", "bundle_marker": "READY", "bundle_include": "*.zip",
           "bundle_exclude": "*-source-*", "bundle_readme_as_file": False, "bundle_post_manifest": False,
           "max_total_sockets": 16, "staging_dir": str(tmp_path / "stage")}
    for mod in (coord_mod, bundles_mod):
        monkeypatch.setattr(mod, "load_config", lambda: dict(cfg))

    async def make(signed_in: bool = False):
        db = Database(tmp_path / "t.db")
        await db.connect()
        coord = UploadCoordinator(db, signed_in_tg() if signed_in else TelegramManager())
        return db, coord, BundleWatcher(db, coord)

    return SimpleNamespace(make=make, cfg=cfg, watch=watch)


async def wait_job(db, job_id, timeout=20):
    for _ in range(int(timeout / 0.05)):
        job = await db.get_job(job_id, include_parts=True)
        if job["status"] in ("completed", "failed", "cancelled"):
            return job
        await asyncio.sleep(0.05)
    return await db.get_job(job_id, include_parts=True)


# ---------------------------------------------------------------- helpers

def test_helpers_pick_the_right_files(tmp_path: Path):
    assert parse_bundle_sums(f"{'A' * 64}  ./show26\\x.zip\n{'b' * 64} *launcher/l.zip\n") == {
        "show26/x.zip": "a" * 64, "launcher/l.zip": "b" * 64}
    assert bundle_file_wanted("launcher/l.zip", "*.zip", "*-source-*")
    assert not bundle_file_wanted("show26/show26-source-1.zip", "*.zip", "*-source-*")
    assert not bundle_file_wanted("show23/set.json", "*.zip", "")
    assert not bundle_file_wanted("README.telegram.txt", "", "")
    assert not bundle_file_wanted("SHA256SUMS.txt", "", "")
    assert not bundle_file_wanted("READY", "", "")
    assert not bundle_file_wanted("show26/big.zip.partial", "", "")
    assert bundle_display_names(["show23/set.json", "show24/set.json", "launcher/l.zip"]) == {
        "show23/set.json": "show23-set.json", "show24/set.json": "show24-set.json", "launcher/l.zip": "l.zip"}
    folder = make_bundle(tmp_path)
    assert [rel for rel, _ in select_bundle_files(folder, "*.zip", "*-source-*")] == [
        "launcher/show-pc-1.9.5-win64.zip", "show23/show23-pc-0.2.17.zip", "show26/show26-python-0.1.7.zip"]


# ---------------------------------------------------------------- bundle jobs

def test_bundle_dry_run_posts_readme_then_files(env):
    async def _run():
        db, coord, bw = await env.make()
        folder = make_bundle(env.watch)
        before = {p: p.stat().st_mtime for p in folder.rglob("*") if p.is_file()}
        try:
            job = await wait_job(db, (await bw.post("2026-12-13", "dry_run"))["id"])
            assert job["status"] == "completed", job.get("error_message")
            assert job["target_channel_title"] == "The Show PC (Oficial)"
            assert [p["filename"] for p in job["parts"]] == [
                "show-pc-1.9.5-win64.zip", "show23-pc-0.2.17.zip", "show26-python-0.1.7.zip"]
            assert all(p["status"] == "posted" and len(p["sha256"]) == 64 for p in job["parts"])
            meta = json.loads(job["meta"])
            assert meta["announcement"] == ANNOUNCEMENT and meta["header_msg_id"] == 5000
            cap = _bundle_caption(job, job["parts"][0])
            assert "Stable bundle · 2026-12-13" in cap and job["parts"][0]["sha256"] in cap
            # The bundle folder is left exactly as it was.
            assert {p: p.stat().st_mtime for p in folder.rglob("*") if p.is_file()} == before
            # A dry run doesn't count as posted.
            assert (await bw.folders())[0]["state"] == "ready"
        finally:
            await coord.stop()
            await db.close()
    asyncio.run(_run())


@pytest.mark.parametrize("problem, expect", [
    ("mismatch", "doesn't match SHA256SUMS.txt"),
    ("missing_readme", "no README.telegram.txt"),
    ("long_readme", "Telegram allows 4096"),
    ("listed_missing", "lists files that aren't in the folder"),
])
def test_bundle_problems_stop_before_posting(env, problem, expect):
    async def _run():
        db, coord, bw = await env.make()
        kwargs = {}
        if problem == "mismatch":
            kwargs["sums_override"] = {"show23/show23-pc-0.2.17.zip": "0" * 64}
        elif problem == "missing_readme":
            kwargs["readme"] = None
        elif problem == "long_readme":
            kwargs["readme"] = "x" * 4097
        elif problem == "listed_missing":
            kwargs["extra_sums"] = {"show24/show24-pc-0.1.6.zip": "1" * 64}
        make_bundle(env.watch, **kwargs)
        try:
            job = await wait_job(db, (await bw.post("2026-12-13", "dry_run"))["id"])
            assert job["status"] == "failed"
            assert expect in job["error_message"]
            assert json.loads(job["meta"]).get("header_msg_id") is None  # nothing was announced
            assert job["parts"] == []
        finally:
            await coord.stop()
            await db.close()
    asyncio.run(_run())


def test_just_the_uploads_mode(env):
    """Announcement off + file-name-only captions: no README needed, plain captions."""
    async def _run():
        env.cfg["bundle_announcement"] = False
        env.cfg["bundle_caption_style"] = "name"
        db, coord, bw = await env.make()
        make_bundle(env.watch, readme=None)  # no README.telegram.txt at all
        try:
            job = await wait_job(db, (await bw.post("2026-12-13", "dry_run"))["id"])
            assert job["status"] == "completed", job.get("error_message")
            meta = json.loads(job["meta"])
            assert meta.get("header_msg_id") is None and not meta.get("announcement")
            assert [_bundle_caption(job, p) for p in job["parts"]] == [
                "show-pc-1.9.5-win64", "show23-pc-0.2.17", "show26-python-0.1.7"]
        finally:
            await coord.stop()
            await db.close()
    asyncio.run(_run())


def test_just_the_uploads_still_checks_sums(env):
    async def _run():
        env.cfg["bundle_announcement"] = False
        db, coord, bw = await env.make()
        make_bundle(env.watch, readme=None, sums_override={"launcher/show-pc-1.9.5-win64.zip": "0" * 64})
        try:
            job = await wait_job(db, (await bw.post("2026-12-13", "dry_run"))["id"])
            assert job["status"] == "failed" and "doesn't match SHA256SUMS.txt" in job["error_message"]
        finally:
            await coord.stop()
            await db.close()
    asyncio.run(_run())


# ---------------------------------------------------------------- watcher

def test_watcher_posts_each_ready_folder_once(env):
    async def _run():
        db, coord, bw = await env.make(signed_in=True)
        make_bundle(env.watch, "2026-12-12", ready=False)
        make_bundle(env.watch, "2026-12-13")
        try:
            # Switched off (the default): nothing is posted automatically.
            assert await bw.scan() == 0
            env.cfg["bundle_watch_enabled"] = True
            states = {f["name"]: f["state"] for f in await bw.folders()}
            assert states == {"2026-12-13": "ready", "2026-12-12": "waiting"}
            assert await bw.scan() == 1  # only the READY one
            assert await bw.scan() == 0  # never twice
            jobs = await db.list_jobs()
            assert [j["target_channel_id"] for j in jobs] == ["-100OFICIAL"]
        finally:
            await coord.stop()
            await db.close()
    asyncio.run(_run())


def test_test_post_goes_to_the_test_channel_and_rebuilds_are_flagged(env):
    async def _run():
        db, coord, bw = await env.make(signed_in=True)
        folder = make_bundle(env.watch)
        try:
            test_job = await bw.post("2026-12-13", "test")
            assert test_job["target_channel_id"] == "-100TEST"
            assert (await bw.folders())[0]["state"] == "ready"  # still not posted for real
            real = await bw.post("2026-12-13", "post")
            await wait_job(db, real["id"])
            await db.update_job(real["id"], status="completed")  # as if it had posted
            assert (await bw.folders())[0]["state"] == "completed"
            # The bundle script rebuilds the same folder: READY is rewritten later.
            later = time.time() + 30
            os.utime(folder / "READY", (later, later))
            assert (await bw.folders())[0]["state"] == "rebuilt"
            env.cfg["bundle_watch_enabled"] = True
            assert await bw.scan() == 0  # a rebuild is only re-posted when Owen asks
        finally:
            await coord.stop()
            await db.close()
    asyncio.run(_run())


def test_post_refuses_unsafe_or_unready_folders(env):
    async def _run():
        db, coord, bw = await env.make(signed_in=True)
        make_bundle(env.watch, "2026-12-13", ready=False)
        try:
            with pytest.raises(ValueError, match="isn't marked READY"):
                await bw.post("2026-12-13", "post")
            for bad in ("..", "../x", "a\\b"):
                with pytest.raises(ValueError):
                    await bw.post(bad, "post")
        finally:
            await coord.stop()
            await db.close()
    asyncio.run(_run())
