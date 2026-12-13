from __future__ import annotations

import os
import string
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from .config import BASE_DIR, load_config, save_config, setup_logging
from .coordinator import UploadCoordinator
from .db import Database
from .github import GitHubError
from .bundles import BundleWatcher
from .releases import ReleaseManager
from .models import (
    AuthCredentialsRequest,
    AuthStartRequest,
    AuthVerifyRequest,
    BundlePostRequest,
    CreateDownloadRequest,
    CreateJobRequest,
    ImportReleaseRelayRequest,
    PostReleaseRequest,
    ReleaseLinkPostRequest,
    ReleaseLinkPreviewRequest,
    ReleasePreviewRequest,
    ReleaseRepoRequest,
    ScanSourceRequest,
    SettingsUpdate,
    TuneJobRequest,
)
from .splitter import human_bytes, natural_sort_key, scan_source
from .telegram_client import TelegramManager

FRONTEND_DIR = BASE_DIR / "frontend"

db = Database()
tg = TelegramManager()
coordinator = UploadCoordinator(db, tg)
releases = ReleaseManager(db, coordinator)
bundles = BundleWatcher(db, coordinator)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    setup_logging()
    await db.connect()
    await tg.startup()
    await coordinator.start()
    await releases.start()
    await bundles.start()
    yield
    await bundles.stop()
    await releases.stop()
    await coordinator.stop()
    await tg.shutdown()
    await db.close()


app = FastAPI(title="TeleFreight", version="1.0.0", lifespan=lifespan)

@app.middleware("http")
async def no_stale_dashboard(request, call_next):
    """Make browsers check for a newer page/script on every load. Without this a
    browser can keep an old app.js next to a newer index.html after an update, and
    then buttons silently do nothing."""
    response = await call_next(request)
    path = request.url.path
    if path == "/" or path.startswith("/static/"):
        response.headers["Cache-Control"] = "no-cache"
    return response


if FRONTEND_DIR.is_dir():
    app.mount("/static", StaticFiles(directory=str(FRONTEND_DIR)), name="static")


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(str(FRONTEND_DIR / "index.html"))


# ---------- Health & Settings ----------

@app.get("/api/health")
async def health() -> dict[str, Any]:
    return {"status": "ok", "account": tg.status()}


@app.get("/api/settings")
async def get_settings() -> dict[str, Any]:
    cfg = load_config()
    # Mask api_hash slightly when returning for UI display, keep presence flag
    masked = dict(cfg)
    raw_hash = str(cfg.get("api_hash") or "")
    masked["has_api_hash"] = bool(raw_hash)
    masked["api_hash_preview"] = (
        f"{raw_hash[:4]}…{raw_hash[-4:]}" if len(raw_hash) >= 10 else ("***" if raw_hash else "")
    )
    masked.pop("api_hash", None)
    masked["has_github_token"] = bool(cfg.get("github_token"))
    masked.pop("github_token", None)
    return masked


@app.put("/api/settings")
async def update_settings(req: SettingsUpdate) -> dict[str, Any]:
    updates = {k: v for k, v in req.model_dump().items() if v is not None}
    if "github_token" in updates:
        updates["github_token"] = updates["github_token"].strip()
    save_config(updates)
    await coordinator.emit_event("info", f"Updated settings: {', '.join(updates.keys())}")
    if any(k.startswith("release_") or k == "github_token" for k in updates):
        releases.wake()  # apply new watcher settings right away
    if any(k.startswith("bundle_") for k in updates):
        bundles.wake()
    return await get_settings()


# ---------- Telegram Auth & Channels ----------

@app.get("/api/auth/status")
async def auth_status() -> dict[str, Any]:
    return tg.status()


@app.post("/api/auth/credentials")
async def auth_credentials(req: AuthCredentialsRequest) -> dict[str, Any]:
    try:
        st = await tg.configure_credentials(req.api_id, req.api_hash)
        await coordinator.emit_event("info", f"Configured Telegram API ID {req.api_id}")
        return st
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/auth/start")
async def auth_start(req: AuthStartRequest) -> dict[str, Any]:
    try:
        res = await tg.start_login(req.phone)
        await coordinator.emit_event("info", f"Sent Telegram login code to {req.phone}")
        return res
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/auth/verify")
async def auth_verify(req: AuthVerifyRequest) -> dict[str, Any]:
    try:
        res = await tg.verify_login(req.code, req.password)
        if res.get("step") == "authorized":
            user = res["status"].get("user") or {}
            tier = "Premium (4 GB)" if user.get("is_premium") else "Standard (2 GB)"
            await coordinator.emit_event(
                "info",
                f"Signed into Telegram as @{user.get('username') or user.get('first_name')} [{tier}]",
            )
        return res
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/auth/logout")
async def auth_logout() -> dict[str, Any]:
    st = await tg.logout()
    await coordinator.emit_event("warn", "Signed out of Telegram session")
    return st


@app.get("/api/channels")
async def get_channels(refresh: bool = False) -> dict[str, Any]:
    channels = await tg.list_channels(refresh=refresh)
    return {"channels": channels}


# ---------- Downloads ----------

@app.get("/api/download/chats")
async def download_chats(refresh: bool = False) -> dict[str, Any]:
    return {"chats": await tg.list_source_chats(refresh=refresh)}


@app.get("/api/download/files")
async def download_files(
    chat_id: str,
    offset_id: int = 0,
    limit: int = Query(default=50, ge=1, le=200),
    search: str = "",
) -> dict[str, Any]:
    if not tg.client or not tg.status()["authorized"]:
        raise HTTPException(status_code=400, detail="Sign in to Telegram first.")
    try:
        return await tg.list_files(chat_id, offset_id=offset_id, limit=limit, search=search.strip())
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Couldn't list files in {chat_id}: {exc}")


@app.get("/api/download/package")
async def download_package(chat_id: str, filename: str) -> dict[str, Any]:
    """All files in the chat that belong to the same package as `filename`."""
    if not tg.client or not tg.status()["authorized"]:
        raise HTTPException(status_code=400, detail="Sign in to Telegram first.")
    try:
        files = await tg.find_package(chat_id, filename)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Couldn't look up the package: {exc}")
    return {"files": files, "count": len(files), "total_bytes": sum(f["size_bytes"] for f in files)}


@app.post("/api/downloads")
async def create_download(req: CreateDownloadRequest) -> dict[str, Any]:
    try:
        return {"job": await coordinator.create_download_job(req)}
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


# ---------- Releases (GitHub release watcher) ----------

def _release_error(exc: Exception) -> HTTPException:
    return HTTPException(status_code=400, detail=str(exc))


@app.get("/api/releases")
async def releases_overview() -> dict[str, Any]:
    repos = await releases.list_repos()
    return {"repos": repos, "status": releases.status(len([r for r in repos if r["enabled"]]))}


@app.post("/api/releases/repos")
async def releases_add_repo(req: ReleaseRepoRequest) -> dict[str, Any]:
    if not req.slug:
        raise HTTPException(status_code=400, detail="Enter a GitHub repo (owner/repo or its link).")
    try:
        return {"repo": await releases.add_repo(req.model_dump())}
    except (ValueError, GitHubError) as exc:
        raise _release_error(exc)


@app.patch("/api/releases/repos/{repo_id}")
async def releases_update_repo(repo_id: str, req: ReleaseRepoRequest) -> dict[str, Any]:
    repo = await releases.update_repo(repo_id, req.model_dump())
    if not repo:
        raise HTTPException(status_code=404, detail="Repo not found")
    return {"repo": repo}


@app.delete("/api/releases/repos/{repo_id}")
async def releases_delete_repo(repo_id: str) -> dict[str, Any]:
    await releases.delete_repo(repo_id)
    return {"deleted": repo_id}


@app.post("/api/releases/repos/{repo_id}/check")
async def releases_check_repo(repo_id: str) -> dict[str, Any]:
    repo = await releases.get_repo(repo_id)
    if not repo:
        raise HTTPException(status_code=404, detail="Repo not found")
    try:
        return {"queued": await releases.poll_repo(repo)}
    except GitHubError as exc:
        raise _release_error(exc)


@app.post("/api/releases/check")
async def releases_check_all() -> dict[str, Any]:
    return {"queued": await releases.poll_all()}


@app.get("/api/releases/repos/{repo_id}/releases")
async def releases_explore(repo_id: str) -> dict[str, Any]:
    try:
        return {"releases": await releases.explore(repo_id)}
    except (ValueError, GitHubError) as exc:
        raise _release_error(exc)


@app.post("/api/releases/repos/{repo_id}/post")
async def releases_post(repo_id: str, req: PostReleaseRequest) -> dict[str, Any]:
    try:
        return {"job": await releases.post_release(repo_id, req.release_id, dry_run=req.dry_run)}
    except (ValueError, GitHubError) as exc:
        raise _release_error(exc)


@app.post("/api/releases/preview")
async def releases_preview(req: ReleasePreviewRequest) -> dict[str, Any]:
    try:
        return await releases.preview(req.slug, req.include_globs, req.exclude_globs)
    except (ValueError, GitHubError) as exc:
        raise _release_error(exc)


@app.post("/api/releases/link/preview")
async def releases_link_preview(req: ReleaseLinkPreviewRequest) -> dict[str, Any]:
    try:
        return await releases.link_preview(req.url)
    except (ValueError, GitHubError) as exc:
        raise _release_error(exc)


@app.post("/api/releases/link/post")
async def releases_link_post(req: ReleaseLinkPostRequest) -> dict[str, Any]:
    try:
        job = await releases.post_link(
            req.url, req.release_id, req.asset_names, req.channel_id, req.channel_title,
            post_notes=req.post_notes, verify_sha256=req.verify_sha256, dry_run=req.dry_run,
        )
        return {"job": job}
    except (ValueError, GitHubError) as exc:
        raise _release_error(exc)


@app.get("/api/bundles")
async def bundles_overview() -> dict[str, Any]:
    return {"settings": bundles.settings(), "folders": await bundles.folders()}


@app.post("/api/bundles/post")
async def bundles_post(req: BundlePostRequest) -> dict[str, Any]:
    try:
        return {"job": await bundles.post(req.folder, req.mode)}
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/bundles/scan")
async def bundles_scan() -> dict[str, Any]:
    return {"queued": await bundles.scan()}


@app.post("/api/releases/import")
async def releases_import(req: ImportReleaseRelayRequest) -> dict[str, Any]:
    try:
        return await releases.import_releaserelay(req.folder)
    except ValueError as exc:
        raise _release_error(exc)


# ---------- Local Filesystem Browser & Scanner ----------

@app.get("/api/fs/drives")
async def fs_drives() -> dict[str, Any]:
    drives: list[str] = []
    if os.name == "nt":
        for letter in string.ascii_uppercase:
            root = f"{letter}:\\"
            if os.path.exists(root):
                drives.append(root)
    else:
        drives = ["/"]
    return {"drives": drives, "default_path": str(BASE_DIR.parent)}


@app.get("/api/fs/list")
async def fs_list(path: str = Query(default="")) -> dict[str, Any]:
    target = Path(path) if path else BASE_DIR.parent
    if not target.exists():
        raise HTTPException(status_code=404, detail=f"Path not found: {path}")
    if target.is_file():
        target = target.parent

    entries: list[dict[str, Any]] = []
    try:
        for child in target.iterdir():
            try:
                is_dir = child.is_dir()
                size = 0 if is_dir else child.stat().st_size
                entries.append(
                    {
                        "name": child.name,
                        "path": str(child),
                        "is_dir": is_dir,
                        "size_bytes": size,
                        "size_human": "" if is_dir else human_bytes(size),
                    }
                )
            except OSError:
                continue
    except PermissionError:
        raise HTTPException(status_code=403, detail=f"Permission denied: {target}")

    entries.sort(key=lambda e: (not e["is_dir"], natural_sort_key(e["name"])))
    parent = str(target.parent) if target.parent != target else None
    return {
        "path": str(target),
        "parent": parent,
        "entries": entries[:500],
        "truncated": len(entries) > 500,
    }


@app.post("/api/fs/scan")
async def fs_scan(req: ScanSourceRequest) -> dict[str, Any]:
    try:
        return scan_source(
            path_str=req.path,
            mode=req.mode,
            split_volume_mb=req.split_volume_mb,
            max_file_bytes=tg.max_file_bytes,
            include_extensions=req.include_extensions,
        )
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc))


# ---------- Jobs & Pipeline Control ----------

@app.get("/api/jobs")
async def list_jobs() -> dict[str, Any]:
    return {"jobs": await db.list_jobs(), "active_job_id": coordinator._active_job_id}


@app.post("/api/jobs")
async def create_job(req: CreateJobRequest) -> dict[str, Any]:
    try:
        job = await coordinator.create_job(req)
        return {"job": job}
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/jobs/{job_id}")
async def get_job(job_id: str) -> dict[str, Any]:
    job = await db.get_job(job_id, include_parts=True)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return {"job": job}


@app.post("/api/jobs/{job_id}/pause")
async def pause_job(job_id: str) -> dict[str, Any]:
    job = await coordinator.pause_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return {"job": job}


@app.post("/api/jobs/{job_id}/resume")
async def resume_job(job_id: str) -> dict[str, Any]:
    job = await coordinator.resume_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return {"job": job}


@app.post("/api/jobs/{job_id}/cancel")
async def cancel_job(job_id: str) -> dict[str, Any]:
    job = await coordinator.cancel_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return {"job": job}


@app.patch("/api/jobs/{job_id}/tune")
async def tune_job(job_id: str, req: TuneJobRequest) -> dict[str, Any]:
    job = await coordinator.tune_job(job_id, req)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return {"job": job}


@app.delete("/api/jobs/{job_id}")
async def delete_job(job_id: str) -> dict[str, Any]:
    await coordinator.delete_job(job_id)
    return {"deleted": job_id}


@app.get("/api/events")
async def list_events(limit: int = 120, job_id: str | None = None) -> dict[str, Any]:
    return {"events": await db.list_events(limit=limit, job_id=job_id)}


@app.post("/api/debug/simulate-flood")
async def simulate_flood(seconds: int = 5) -> dict[str, Any]:
    await coordinator.trigger_simulated_flood(seconds=max(1, min(60, seconds)))
    return {"ok": True}


# ---------- Live Telemetry WebSocket ----------

@app.websocket("/ws/telemetry")
async def ws_telemetry(ws: WebSocket) -> None:
    await ws.accept()
    coordinator.register_ws(ws)
    try:
        # Send immediate initial state + recent events
        snap = await coordinator.build_snapshot()
        await ws.send_json(snap)
        events = await db.list_events(limit=100)
        await ws.send_json({"type": "events_init", "events": events})
        while True:
            msg = await ws.receive_text()
            if msg == "ping":
                await ws.send_text("pong")
    except WebSocketDisconnect:
        pass
    finally:
        coordinator.unregister_ws(ws)
