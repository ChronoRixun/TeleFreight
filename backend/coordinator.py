from __future__ import annotations

import asyncio
import html
import io
import json
import logging
import math
import os
import random
import re
import shutil
import time
from collections import deque
from pathlib import Path
from typing import Any

from telethon import errors
from telethon.tl.types import DocumentAttributeFilename

from .config import CHUNK_SIZE, STAGING_DIR, load_config
from .db import (
    Database,
    bitset_count,
    bitset_from_hex,
    bitset_to_hex,
)
from .bundles import bundle_display_names, bundle_file_wanted, parse_bundle_sums, select_bundle_files
from .downloader import (
    PART_SUFFIX,
    document_location,
    download_chunks,
    download_file_parallel,
    first_volumes,
    package_stem,
    parse_sha256_file,
    safe_filename,
    unique_path,
    volumes_of,
)
from .github import (
    GitHubClient,
    find_checksum_asset,
    format_asset_caption_html,
    format_release_header_html,
    match_asset_filters,
    parse_sha256sums,
)
from .models import CreateDownloadRequest, CreateJobRequest, TuneJobRequest
from .mtproto_pool import (
    MTProtoUploadPool,
    SharedFloodGate,
    generate_file_id,
    upload_file_parallel,
)
from .splitter import (
    _sanitize_archive_name,
    archive_unpacked_size,
    calc_total_chunks,
    check_staging_space,
    compute_sha256,
    extract_archive,
    human_bytes,
    natural_sort_key,
    remove_job_staging,
    run_7z_split,
    scan_source,
)
from .telegram_client import TelegramManager

# Errors from sendMedia meaning the uploaded file parts are gone or unusable on
# Telegram's side; the only fix is to upload the file again under a new file_id.
STALE_UPLOAD_ERRORS: tuple[type[BaseException], ...] = (
    errors.FilePartsInvalidError,
    errors.FilePartMissingError,
    errors.FilePart0MissingError,
    errors.FileIdInvalidError,
    errors.FilePartEmptyError,
    errors.FilePartInvalidError,
    errors.FilePartSizeInvalidError,
    errors.FilePartSizeChangedError,
    errors.Md5ChecksumInvalidError,
)

# After an auto step-down, wait this long without a FloodWait before adding a worker back.
STEP_UP_QUIET_S = 600.0

# Log a notice when connections are busy but no data has moved for this long.
STALL_NOTICE_S = 20.0

# Job kinds whose files TeleFreight creates in the staging folder (and may delete).
STAGED_MODES = ("autosplit", "release")

# All sockets stuck in one download stall time out within moments of each other;
# treat timeouts this close together as one stall (one step-down).
STALL_STEP_WINDOW_S = 20.0


class SpeedMeter:
    """Sliding-window throughput calculator (bytes/sec) with ring-buffer history."""

    def __init__(self, window_s: float = 3.0) -> None:
        self.window_s = window_s
        self._samples: deque[tuple[float, int]] = deque()
        self.history: deque[dict[str, Any]] = deque(maxlen=120)

    def record(self, nbytes: int) -> None:
        now = time.monotonic()
        self._samples.append((now, nbytes))
        self._prune(now)

    def _prune(self, now: float) -> None:
        cutoff = now - self.window_s
        while self._samples and self._samples[0][0] < cutoff:
            self._samples.popleft()

    def current_bps(self) -> float:
        now = time.monotonic()
        self._prune(now)
        if not self._samples:
            return 0.0
        total = sum(b for _, b in self._samples)
        span = max(0.5, now - self._samples[0][0])
        return total / span

    def sample_history(self, active_sockets: int, flood_wait_s: float) -> dict[str, Any]:
        mbps = round(self.current_bps() / (1024 * 1024), 2)
        point = {
            "t": round(time.time(), 2),
            "mbps": mbps,
            "sockets": active_sockets,
            "flood": round(flood_wait_s, 1),
        }
        self.history.append(point)
        return point


class JobRuntime:
    def __init__(self, job_id: str, workers_per_file: int, parallel_files: int, commit_cooldown_s: float) -> None:
        self.job_id = job_id
        self.workers_per_file = workers_per_file
        self.parallel_files = parallel_files
        self.commit_cooldown_s = commit_cooldown_s
        self.pause_event = asyncio.Event()
        self.pause_event.set()  # unpaused
        self.cancel_event = asyncio.Event()
        self.task: asyncio.Task[None] | None = None
        self.split_pct: int = 0
        self.split_line: str = ""
        self.part_speeds: dict[int, SpeedMeter] = {}
        self.part_active_sockets: dict[int, int] = {}
        self.next_commit_index: int = 1
        self.sim_active_sockets: int = 0
        # The user's chosen workers/file; auto step-down may lower workers_per_file
        # temporarily, and step-up brings it back toward this value.
        self.target_workers: int = workers_per_file
        self.premium_wait_count: int = 0
        # What the job is doing ("splitting", "hashing", "running"), so a resume can
        # restore that status instead of always "running".
        self.phase: str = "running"


class UploadCoordinator:
    """Orchestrates queued jobs, parallel MTProto uploads, ordered channel commits, and WS telemetry."""

    def __init__(self, db: Database, tg: TelegramManager) -> None:
        self.db = db
        self.tg = tg
        self.flood_gate = SharedFloodGate()
        self.gh = GitHubClient()
        self.global_meter = SpeedMeter(window_s=3.0)
        self._pool: MTProtoUploadPool | None = None
        # Download sockets, one pool per data centre the files live on.
        self._download_pools: dict[int, MTProtoUploadPool] = {}
        self._runtimes: dict[str, JobRuntime] = {}
        self._job_tasks: set[asyncio.Task[None]] = set()
        self._stopping = False
        # Stall watch: when connections are busy but no data has moved.
        self._stall_since: float | None = None
        self._stall_reported = False
        self._active_job_id: str | None = None
        self._ws_clients: set[Any] = set()
        self._telemetry_task: asyncio.Task[None] | None = None
        self._scheduler_lock = asyncio.Lock()

    async def start(self) -> None:
        self._telemetry_task = asyncio.create_task(self._telemetry_loop())

    async def stop(self) -> None:
        self._stopping = True  # don't start queued jobs while shutting down
        for rt in list(self._runtimes.values()):
            rt.cancel_event.set()
            rt.pause_event.set()
            if rt.task and not rt.task.done():
                rt.task.cancel()
        # Let job tasks finish their cleanup (status updates) before the DB closes.
        if self._job_tasks:
            await asyncio.gather(*list(self._job_tasks), return_exceptions=True)
        if self._telemetry_task and not self._telemetry_task.done():
            self._telemetry_task.cancel()
        if self._pool:
            await self._pool.close()
            self._pool = None
        await self._close_download_pools()

    async def _close_download_pools(self) -> None:
        pools = list(self._download_pools.values())
        self._download_pools.clear()
        for p in pools:
            try:
                await p.close()
            except Exception:
                pass

    def _get_download_pool(self, dc_id: int) -> MTProtoUploadPool:
        assert self.tg.client is not None, "Telegram client not authorized"
        max_sockets = int(load_config().get("max_total_sockets", 16))
        pool = self._download_pools.get(dc_id)
        if pool is None or pool.client is not self.tg.client:
            pool = MTProtoUploadPool(self.tg.client, max_sockets=max_sockets, dc_id=dc_id)
            self._download_pools[dc_id] = pool
        else:
            pool.max_sockets = max_sockets
        return pool

    def register_ws(self, ws: Any) -> None:
        self._ws_clients.add(ws)

    def unregister_ws(self, ws: Any) -> None:
        self._ws_clients.discard(ws)

    async def broadcast(self, payload: dict[str, Any]) -> None:
        if not self._ws_clients:
            return
        dead = []
        for ws in list(self._ws_clients):
            try:
                await ws.send_json(payload)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self._ws_clients.discard(ws)

    async def emit_event(self, level: str, message: str, job_id: str | None = None) -> None:
        ev = await self.db.log_event(level, message, job_id=job_id)
        await self.broadcast({"type": "event", "event": ev})

    def _get_pool(self) -> MTProtoUploadPool:
        assert self.tg.client is not None, "Telegram client not authorized"
        cfg = load_config()
        max_sockets = int(cfg.get("max_total_sockets", 16))
        if self._pool is None or self._pool.client is not self.tg.client:
            self._pool = MTProtoUploadPool(self.tg.client, max_sockets=max_sockets)
        else:
            self._pool.max_sockets = max_sockets
        return self._pool

    async def create_job(self, req: CreateJobRequest) -> dict[str, Any]:
        src = Path(req.source_path)
        if not src.exists():
            raise FileNotFoundError(f"Source path not found: {req.source_path}")

        if not req.dry_run:
            # The file-size limit depends on Premium, which we only know once signed in.
            if not self.tg.client or not self.tg.status()["authorized"]:
                raise ValueError("Sign in to Telegram (Account & Auth) before queuing a real upload.")
            await self.tg.refresh_me()

        max_bytes = self.tg.max_file_bytes
        parts_to_add: list[dict[str, Any]] = []
        total_bytes = 0
        staging_path: str | None = None

        if req.mode == "presplit":
            if req.selected_files:
                file_paths = [Path(f) for f in req.selected_files if Path(f).is_file()]
                file_paths.sort(key=lambda f: natural_sort_key(f.name))
            else:
                scan = scan_source(req.source_path, "presplit", req.split_volume_mb, max_bytes)
                file_paths = [Path(f["path"]) for f in scan["files"]]

            if not file_paths:
                raise ValueError("No uploadable files found in source path.")

            oversized = [f.name for f in file_paths if f.stat().st_size > max_bytes]
            if oversized and not req.dry_run:
                raise ValueError(
                    f"{len(oversized)} file(s) exceed Telegram limit ({human_bytes(max_bytes)}): "
                    f"{', '.join(oversized[:3])}. Switch to Auto-Split mode or split at <= {self.tg.safe_split_mb} MiB."
                )

            for idx, fp in enumerate(file_paths, start=1):
                sz = fp.stat().st_size
                total_bytes += sz
                parts_to_add.append(
                    {
                        "part_index": idx,
                        "file_path": str(fp),
                        "filename": fp.name,
                        "size_bytes": sz,
                        "total_chunks": calc_total_chunks(sz),
                    }
                )
        else:
            cfg = load_config()
            if not req.dry_run and not cfg.get("seven_zip_path"):
                raise ValueError("7-Zip path is not configured. Set 7z.exe in Settings to use Auto-Split.")
            if not req.dry_run:
                self._check_volume_size(req.split_volume_mb)
            scan = scan_source(req.source_path, "autosplit", req.split_volume_mb, max_bytes)
            total_bytes = scan["total_bytes"]
            base_stage = Path(cfg.get("staging_dir") or str(STAGING_DIR))
            staging_path = str(base_stage)

        job = await self.db.create_job(
            {
                "name": req.name.strip(),
                "mode": req.mode,
                "source_path": str(src),
                "staging_path": staging_path,
                "target_channel_id": req.target_channel_id,
                "target_channel_title": req.target_channel_title or req.target_channel_id,
                "caption_template": req.caption_template,
                "status": "queued",
                "total_bytes": total_bytes,
                "workers_per_file": req.workers_per_file,
                "parallel_files": req.parallel_files,
                "commit_cooldown_s": req.commit_cooldown_s,
                "split_volume_mb": req.split_volume_mb,
                "compression_level": req.compression_level,
                "compute_sha256": req.compute_sha256,
                "post_manifest": req.post_manifest,
                "cleanup_staging": req.cleanup_staging,
                "dry_run": req.dry_run,
            }
        )

        if req.mode == "autosplit" and staging_path:
            job_stage = str(Path(staging_path) / job["id"])
            await self.db.update_job(job["id"], staging_path=job_stage)
            job["staging_path"] = job_stage

        if parts_to_add:
            await self.db.add_parts(job["id"], parts_to_add)

        full_job = await self.db.get_job(job["id"])
        assert full_job is not None
        tag = "[DRY RUN] " if req.dry_run else ""
        await self.emit_event(
            "info",
            f"{tag}Queued job '{full_job['name']}' ({human_bytes(full_job['total_bytes'])}, "
            f"target: {full_job['target_channel_title']})",
            job_id=full_job["id"],
        )
        await self._maybe_schedule_next()
        await self._push_snapshot()
        return full_job

    def _check_volume_size(self, volume_mb: int) -> None:
        """Reject a 7-Zip volume size larger than this account may upload."""
        if volume_mb * 1024 * 1024 > self.tg.max_file_bytes:
            tier = "Premium" if self.tg.is_premium else "non-Premium"
            raise ValueError(
                f"{volume_mb} MiB volumes are over the {tier} limit of {human_bytes(self.tg.max_file_bytes)}. "
                f"Use {self.tg.safe_split_mb} MiB or less."
            )

    def _check_part_sizes(self, parts: list[dict[str, Any]]) -> None:
        """Fail before uploading if any unposted part is over the account's current limit
        (e.g. Premium lapsed after a job was queued with 3,900 MiB volumes)."""
        limit = self.tg.max_file_bytes
        too_big = [p["filename"] for p in parts if p["status"] != "posted" and p["size_bytes"] > limit]
        if too_big:
            tier = "Premium" if self.tg.is_premium else "non-Premium"
            raise RuntimeError(
                f"{len(too_big)} part(s) are over the {tier} limit of {human_bytes(limit)} "
                f"({', '.join(too_big[:3])}). If Premium lapsed, renew it or re-create the job with "
                f"{self.tg.safe_split_mb} MiB volumes."
            )

    async def _set_phase(self, job_id: str, rt: JobRuntime, phase: str) -> None:
        """Record the job's phase; show it as the status unless the job is paused."""
        rt.phase = phase
        await self.db.update_job(job_id, status=phase if rt.pause_event.is_set() else "paused")

    async def _maybe_schedule_next(self) -> None:
        if self._stopping:
            return
        async with self._scheduler_lock:
            if self._active_job_id is not None:
                rt = self._runtimes.get(self._active_job_id)
                if rt and rt.task and not rt.task.done():
                    return
                self._active_job_id = None

            jobs = await self.db.list_jobs()
            # FIFO among queued jobs (list_jobs is DESC, so reverse)
            for j in reversed(jobs):
                if j["status"] == "queued":
                    await self._launch_job(j)
                    return

    async def _launch_job(self, job: dict[str, Any]) -> None:
        job_id = job["id"]
        rt = JobRuntime(
            job_id=job_id,
            workers_per_file=job["workers_per_file"],
            parallel_files=job["parallel_files"],
            commit_cooldown_s=job["commit_cooldown_s"],
        )
        self._runtimes[job_id] = rt
        self._active_job_id = job_id
        rt.task = asyncio.create_task(self._run_job(job_id, rt))
        self._job_tasks.add(rt.task)
        rt.task.add_done_callback(self._job_tasks.discard)

    async def pause_job(self, job_id: str) -> dict[str, Any] | None:
        rt = self._runtimes.get(job_id)
        if rt:
            rt.pause_event.clear()
        job = await self.db.get_job(job_id, include_parts=False)
        if job and job["status"] in ("running", "queued", "flood_wait", "splitting", "hashing", "extracting", "fetching"):
            await self.db.update_job(job_id, status="paused")
            await self.emit_event("info", f"Paused job '{job['name']}'", job_id=job_id)
        await self._push_snapshot()
        return await self.db.get_job(job_id)

    async def resume_job(self, job_id: str) -> dict[str, Any] | None:
        job = await self.db.get_job(job_id, include_parts=False)
        if not job:
            return None
        rt = self._runtimes.get(job_id)
        if rt and rt.task and not rt.task.done():
            rt.pause_event.set()
            await self.db.update_job(job_id, status=rt.phase)
            await self.emit_event("info", f"Resumed job '{job['name']}'", job_id=job_id)
        else:
            # Re-queue failed/paused job for resumption from DB state (chunk bitsets preserved!)
            await self.db.conn.execute(
                "UPDATE parts SET status = 'queued', error_message = NULL WHERE job_id = ? AND status IN ('failed', 'uploading', 'committing', 'staged', 'downloading')",
                (job_id,),
            )
            await self.db.conn.commit()
            await self.db.update_job(job_id, status="queued", error_message=None)
            await self.emit_event("info", f"Re-queued job '{job['name']}' to resume remaining parts", job_id=job_id)
            await self._maybe_schedule_next()
        await self._push_snapshot()
        return await self.db.get_job(job_id)

    async def cancel_job(self, job_id: str) -> dict[str, Any] | None:
        rt = self._runtimes.get(job_id)
        if rt:
            rt.cancel_event.set()
            rt.pause_event.set()
        job = await self.db.get_job(job_id, include_parts=False)
        if job and job["status"] not in ("completed", "cancelled"):
            await self.db.update_job(job_id, status="cancelled")
            await self.db.conn.execute(
                "UPDATE parts SET status = 'cancelled' WHERE job_id = ? AND status NOT IN ('posted', 'saved')",
                (job_id,),
            )
            await self.db.conn.commit()
            await self.emit_event("warn", f"Cancelled job '{job['name']}'", job_id=job_id)
        await self._push_snapshot()
        return await self.db.get_job(job_id)

    async def delete_job(self, job_id: str) -> None:
        job = await self.db.get_job(job_id, include_parts=False)
        parts_before_delete = await self.db.get_parts(job_id) if job else []
        rt = self._runtimes.get(job_id)
        if rt:
            rt.cancel_event.set()
            rt.pause_event.set()
            if rt.task and not rt.task.done():
                rt.task.cancel()
                try:
                    await rt.task
                except BaseException:
                    pass
            self._runtimes.pop(job_id, None)
        if self._active_job_id == job_id:
            self._active_job_id = None
        await self.db.delete_job(job_id)

        # Auto-split jobs stage a full copy of the source; free that space.
        # Only ever <staging root>/<job_id>, and never anything holding the source.
        # Download jobs: finished files are yours and stay; remove only our unfinished
        # .tfpart files for this job's parts.
        if job and job["mode"] == "download" and parts_before_delete:
            removed_parts = 0
            for p in parts_before_delete:
                if p["status"] == "saved":
                    continue
                tmp = Path(p["file_path"] + PART_SUFFIX)
                try:
                    if tmp.is_file():
                        tmp.unlink()
                        removed_parts += 1
                except OSError:
                    pass
            if removed_parts:
                await self.emit_event("info", f"Removed {removed_parts} unfinished download file(s)")

        if job and job["mode"] in STAGED_MODES and job.get("staging_path"):
            stage = Path(job["staging_path"])
            if stage.name == job_id:
                removed = await asyncio.to_thread(
                    remove_job_staging, str(stage), stage.parent, job["source_path"]
                )
                if removed:
                    await self.emit_event("info", f"Removed staging folder {stage}")

        await self._maybe_schedule_next()
        await self._push_snapshot()

    async def tune_job(self, job_id: str, req: TuneJobRequest) -> dict[str, Any] | None:
        updates: dict[str, Any] = {}
        rt = self._runtimes.get(job_id)
        if req.workers_per_file is not None:
            updates["workers_per_file"] = req.workers_per_file
            if rt:
                rt.workers_per_file = req.workers_per_file
                rt.target_workers = req.workers_per_file
        if req.parallel_files is not None:
            updates["parallel_files"] = req.parallel_files
            if rt:
                rt.parallel_files = req.parallel_files
        if req.commit_cooldown_s is not None:
            updates["commit_cooldown_s"] = req.commit_cooldown_s
            if rt:
                rt.commit_cooldown_s = req.commit_cooldown_s
        if updates:
            await self.db.update_job(job_id, **updates)
            await self.emit_event(
                "info",
                f"Live tuning updated: {updates}",
                job_id=job_id,
            )
        await self._push_snapshot()
        return await self.db.get_job(job_id)

    async def trigger_simulated_flood(self, seconds: int = 8) -> None:
        """Helpful for testing FloodWait UI & pause-all behavior during a dry run."""
        wait_s, _ = self.flood_gate.trigger(seconds, "Simulated FLOOD_WAIT")
        await self.emit_event(
            "flood",
            f"Simulated FloodWait triggered — all workers pausing for {wait_s:.0f}s",
            job_id=self._active_job_id,
        )
        await self._push_snapshot()

    async def _handle_flood(
        self, job_id: str, rt: JobRuntime, seconds: int, is_premium_wait: bool, what: str
    ) -> None:
        """Shared FloodWait handling for uploads and downloads (`what` is for the log)."""
        kind = "FLOOD_PREMIUM_WAIT" if is_premium_wait else "FLOOD_WAIT"
        # FLOOD_PREMIUM_WAIT is Telegram's routine speed throttle on non-Premium
        # accounts: short, expected, and not a sign we're sending too many requests.
        # Wait it out with a small margin and don't step down.
        margin = 0.5 if is_premium_wait else 3.0
        wait_s, is_new = self.flood_gate.trigger(seconds, kind, margin_s=margin)
        if not is_new:
            return  # Same burst, already handled; the gate was just extended.
        if is_premium_wait:
            rt.premium_wait_count += 1
            # Log the first, then every 25th, so the event feed isn't flooded.
            if rt.premium_wait_count == 1 or rt.premium_wait_count % 25 == 0:
                await self.emit_event(
                    "flood",
                    f"Telegram is throttling {what} (FLOOD_PREMIUM_WAIT {seconds}s, "
                    f"{rt.premium_wait_count} so far). Normal without Premium.",
                    job_id=job_id,
                )
            return
        if rt.pause_event.is_set():  # don't overwrite a user's "paused"
            await self.db.update_job(job_id, status="flood_wait")
        cfg = load_config()
        stepped_msg = ""
        if cfg.get("auto_stepdown_on_flood") and self.flood_gate.recent_count() >= 2 and rt.workers_per_file > 2:
            new_w = max(2, math.floor(rt.workers_per_file * 0.75))
            if new_w < rt.workers_per_file:
                rt.workers_per_file = new_w
                await self.db.update_job(job_id, workers_per_file=new_w)
                stepped_msg = f" (auto-stepped workers/file down to {new_w})"
        await self.emit_event(
            "flood",
            f"Telegram {kind} ({seconds}s) — pausing all sockets for {wait_s:.0f}s{stepped_msg}",
            job_id=job_id,
        )

    async def _maybe_step_up(self, job_id: str, rt: JobRuntime) -> None:
        """Undo an auto step-down one worker at a time after 10 quiet minutes."""
        if rt.workers_per_file >= rt.target_workers:
            return
        if self.flood_gate.seconds_since_last_event() < STEP_UP_QUIET_S:
            return
        rt.workers_per_file += 1
        # Restart the quiet window so the next step needs another 10 minutes.
        self.flood_gate.last_event_at = time.time()
        await self.db.update_job(job_id, workers_per_file=rt.workers_per_file)
        await self.emit_event(
            "info",
            f"No FloodWait for {STEP_UP_QUIET_S // 60:.0f} min; stepped workers/file back up to {rt.workers_per_file}",
            job_id=job_id,
        )

    async def _run_job(self, job_id: str, rt: JobRuntime) -> None:
        try:
            job = await self.db.get_job(job_id, include_parts=True)
            if not job:
                return

            if not job["started_at"]:
                await self.db.update_job(job_id, started_at=time.time())

            if job["mode"] == "download":
                await self._run_download(job_id, rt)
                return

            dry_run = bool(job["dry_run"])

            # Check sign-in and the current Premium status before any long split/hash work.
            if not dry_run:
                if not self.tg.client or not self.tg.status()["authorized"]:
                    raise RuntimeError("Telegram account is not signed in. Open Account & Auth first.")
                await self.tg.refresh_me()
                if job["mode"] == "autosplit" and not job["parts"]:
                    self._check_volume_size(job["split_volume_mb"])

            # Step 1: Auto-split via 7z if needed and parts not yet generated
            if job["mode"] == "autosplit" and not job["parts"]:
                await self._set_phase(job_id, rt, "splitting")
                await self.emit_event(
                    "info",
                    f"Splitting '{job['source_path']}' into {job['split_volume_mb']} MiB 7z volumes (-mx={job['compression_level']})...",
                    job_id=job_id,
                )
                cfg = load_config()
                stage_dir = Path(job["staging_path"] or (STAGING_DIR / job_id))

                if dry_run and not cfg.get("seven_zip_path"):
                    raise RuntimeError("7-Zip path not configured for Auto-Split.")

                check_staging_space(stage_dir, int(job["total_bytes"]))

                async def on_split_progress(pct: int, line: str) -> None:
                    rt.split_pct = pct
                    rt.split_line = line

                volumes = await run_7z_split(
                    seven_zip_path=cfg["seven_zip_path"],
                    source_path=job["source_path"],
                    output_dir=stage_dir,
                    archive_base_name=job["name"],
                    volume_mb=job["split_volume_mb"],
                    compression_level=job["compression_level"],
                    cancel_event=rt.cancel_event,
                    on_progress=on_split_progress,
                    pause_event=rt.pause_event,
                )
                parts_to_add = []
                for idx, vol in enumerate(volumes, start=1):
                    sz = vol.stat().st_size
                    parts_to_add.append(
                        {
                            "part_index": idx,
                            "file_path": str(vol),
                            "filename": vol.name,
                            "size_bytes": sz,
                            "total_chunks": calc_total_chunks(sz),
                        }
                    )
                await self.db.add_parts(job_id, parts_to_add)
                await self.emit_event(
                    "info",
                    f"7-Zip split finished: {len(parts_to_add)} volume(s) ready in {stage_dir}",
                    job_id=job_id,
                )
                job = await self.db.get_job(job_id, include_parts=True)
                assert job is not None

            # Step 1b: Release jobs download (and check, and if needed split) the
            # release's files from GitHub; after that they upload like any other job.
            if job["mode"] == "release" and not job["parts"]:
                await self._prepare_release(job_id, rt)
                job = await self.db.get_job(job_id, include_parts=True)
                assert job is not None

            # Step 1c: Bundle jobs check every file in the bundle folder against its
            # SHA256SUMS.txt and read the announcement, before anything is posted.
            if job["mode"] == "bundle" and not job["parts"]:
                await self._prepare_bundle(job_id, rt)
                job = await self.db.get_job(job_id, include_parts=True)
                assert job is not None

            # Step 2: Optional SHA-256 hashing pass
            if job["compute_sha256"]:
                need_hash = [p for p in job["parts"] if not p.get("sha256")]
                if need_hash:
                    await self._set_phase(job_id, rt, "hashing")
                    await self.emit_event(
                        "info",
                        f"Computing SHA-256 checksums for {len(need_hash)} part(s)...",
                        job_id=job_id,
                    )
                    for p in need_hash:
                        await rt.pause_event.wait()
                        if rt.cancel_event.is_set():
                            raise asyncio.CancelledError()
                        digest = await compute_sha256(Path(p["file_path"]), rt.cancel_event, rt.pause_event)
                        await self.db.update_part(p["id"], sha256=digest)
                    job = await self.db.get_job(job_id, include_parts=True)
                    assert job is not None

            # Step 3: Resolve Telegram target (unless dry-run)
            target_entity: Any = None
            pool: MTProtoUploadPool | None = None
            if not dry_run:
                if not self.tg.client or not self.tg.status()["authorized"]:
                    raise RuntimeError("Telegram account is not signed in. Open Account & Auth first.")
                self._check_part_sizes(job["parts"])
                target_entity = await self.tg.resolve_target(job["target_channel_id"])
                pool = self._get_pool()

            if job["mode"] in ("release", "bundle"):
                # The announcement goes first, so the files appear under it.
                await self._post_release_header(job_id, job, target_entity, dry_run)

            await self._set_phase(job_id, rt, "running")
            parts = job["parts"]
            total_parts = len(parts)
            if total_parts == 0:
                await self.db.update_job(job_id, status="completed", completed_at=time.time())
                return

            # Determine where ordered committing should resume
            pending_parts = [p for p in parts if p["status"] != "posted"]
            if not pending_parts:
                await self.db.update_job(job_id, status="completed", completed_at=time.time())
                return

            rt.next_commit_index = pending_parts[0]["part_index"]
            staged_handles: dict[int, tuple[dict[str, Any], Any]] = {}
            staged_signal = asyncio.Event()
            upload_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
            for p in pending_parts:
                upload_queue.put_nowait(p)

            fatal_error: list[BaseException] = []
            stop_all = asyncio.Event()

            async def handle_flood(seconds: int, is_premium_wait: bool) -> None:
                await self._handle_flood(job_id, rt, seconds, is_premium_wait, "uploads")

            async def maybe_step_up() -> None:
                await self._maybe_step_up(job_id, rt)

            async def upload_single_part(part: dict[str, Any], force_fresh: bool = False) -> Any:
                raw_part = await self.db.get_part_raw(part["id"])
                assert raw_part is not None
                file_path = Path(raw_part["file_path"])
                if not file_path.is_file():
                    raise FileNotFoundError(f"Part file missing on disk: {file_path}")

                size_bytes = file_path.stat().st_size
                total_chunks = calc_total_chunks(size_bytes)

                if force_fresh or not raw_part.get("tg_file_id"):
                    tg_file_id = generate_file_id()
                    bitset = bitset_from_hex("", total_chunks)
                    already_bytes = 0
                    await self.db.update_part(
                        part["id"],
                        tg_file_id=str(tg_file_id),
                        total_chunks=total_chunks,
                        completed_chunks_hex="",
                        uploaded_bytes=0,
                    )
                else:
                    tg_file_id = int(raw_part["tg_file_id"])
                    bitset = bitset_from_hex(raw_part.get("completed_chunks_hex"), total_chunks)
                    done_chunks = bitset_count(bitset)
                    already_bytes = min(size_bytes, done_chunks * CHUNK_SIZE)

                await self.db.update_part(
                    part["id"],
                    status="uploading",
                    started_at=raw_part.get("started_at") or time.time(),
                    error_message=None,
                )

                part_meter = SpeedMeter(window_s=3.0)
                rt.part_speeds[part["part_index"]] = part_meter
                chunks_since_flush = 0
                bytes_uploaded = already_bytes

                async def on_chunk(chunk_idx: int, chunk_bytes: int) -> None:
                    nonlocal chunks_since_flush, bytes_uploaded
                    bytes_uploaded = min(size_bytes, bytes_uploaded + chunk_bytes)
                    self.global_meter.record(chunk_bytes)
                    part_meter.record(chunk_bytes)
                    chunks_since_flush += 1
                    if chunks_since_flush >= 16 or bytes_uploaded >= size_bytes:
                        chunks_since_flush = 0
                        await self.db.update_part(
                            part["id"],
                            uploaded_bytes=bytes_uploaded,
                            completed_chunks_hex=bitset_to_hex(bitset),
                        )
                        await self._refresh_job_uploaded_bytes(job_id)

                if dry_run:
                    # Realistic concurrent simulation: stagger slightly so out-of-order staging visibly occurs!
                    handle = await self._simulate_upload(
                        rt=rt,
                        part=part,
                        size_bytes=size_bytes,
                        total_chunks=total_chunks,
                        on_chunk=on_chunk,
                    )
                else:
                    assert pool is not None
                    handle = await upload_file_parallel(
                        pool=pool,
                        file_path=file_path,
                        file_id=tg_file_id,
                        completed_bitset=bitset,
                        total_chunks=total_chunks,
                        workers_getter=lambda: rt.workers_per_file,
                        pause_event=rt.pause_event,
                        cancel_event=rt.cancel_event,
                        flood_gate=self.flood_gate,
                        on_chunk_uploaded=on_chunk,
                        on_flood_wait=handle_flood,
                    )

                # Restore job status to running after flood_wait clears
                if not self.flood_gate.is_active and rt.pause_event.is_set() and not rt.cancel_event.is_set():
                    await self.db.update_job(job_id, status="running")

                await self.db.update_part(
                    part["id"],
                    status="staged",
                    uploaded_bytes=size_bytes,
                    completed_chunks_hex=bitset_to_hex(bitset),
                    staged_at=time.time(),
                )
                await self._refresh_job_uploaded_bytes(job_id)
                rt.part_speeds.pop(part["part_index"], None)

                if part["part_index"] > rt.next_commit_index:
                    await self.emit_event(
                        "info",
                        f"Part {part['part_index']:02d}/{total_parts:02d} uploaded — staged in order buffer waiting for Part {rt.next_commit_index:02d}",
                        job_id=job_id,
                    )
                return handle

            uploads_in_progress = 0

            async def upload_worker(slot_id: int) -> None:
                nonlocal uploads_in_progress
                while not stop_all.is_set() and not rt.cancel_event.is_set():
                    # Live parallel_files: cap by how many uploads are actually running,
                    # not by worker number. (Capping by number let workers 1-2 keep
                    # picking up parts while worker 3 finished its file, so tuning
                    # 3 -> 2 didn't take effect until worker 3 happened to finish.)
                    if uploads_in_progress >= rt.parallel_files:
                        await asyncio.sleep(0.25)
                        if upload_queue.empty():
                            return
                        continue

                    await rt.pause_event.wait()
                    await self.flood_gate.wait_if_needed(rt.cancel_event)
                    if uploads_in_progress >= rt.parallel_files:
                        continue  # someone else took the free slot while we waited

                    try:
                        part = upload_queue.get_nowait()
                    except asyncio.QueueEmpty:
                        return
                    uploads_in_progress += 1  # no await since the check above: no race

                    try:
                        await maybe_step_up()
                        handle = await upload_single_part(part)
                        staged_handles[part["part_index"]] = (part, handle)
                        staged_signal.set()
                    except asyncio.CancelledError:
                        return
                    except Exception as exc:
                        await self.db.update_part(
                            part["id"],
                            status="failed",
                            error_message=str(exc),
                        )
                        fatal_error.append(exc)
                        stop_all.set()
                        staged_signal.set()
                        return
                    finally:
                        uploads_in_progress -= 1
                        upload_queue.task_done()

            async def commit_sequencer() -> None:
                width = max(2, len(str(total_parts)))
                ordered_indices = [p["part_index"] for p in pending_parts]

                for expected_idx in ordered_indices:
                    rt.next_commit_index = expected_idx
                    while expected_idx not in staged_handles:
                        if stop_all.is_set() or rt.cancel_event.is_set():
                            return
                        staged_signal.clear()
                        if expected_idx in staged_handles:
                            break
                        try:
                            await asyncio.wait_for(staged_signal.wait(), timeout=0.5)
                        except asyncio.TimeoutError:
                            continue

                    part, input_handle = staged_handles.pop(expected_idx)
                    await rt.pause_event.wait()
                    await self.flood_gate.wait_if_needed(rt.cancel_event)
                    if rt.cancel_event.is_set():
                        return

                    await self.db.update_part(part["id"], status="committing")

                    if job["mode"] == "release":
                        caption = _release_caption(job, part)
                    elif job["mode"] == "bundle":
                        caption = _bundle_caption(job, part)
                    else:
                        caption = _format_caption(
                            template=job["caption_template"],
                            job_name=job["name"],
                            part_index=expected_idx,
                            total_parts=total_parts,
                            width=width,
                            filename=part["filename"],
                            size_bytes=part["size_bytes"],
                            sha256=part.get("sha256") or "",
                        )

                    msg_id = await self._commit_part_with_retry(
                        parse_mode="html" if job["mode"] in ("release", "bundle") else None,
                        job_id=job_id,
                        part=part,
                        input_handle=input_handle,
                        target_entity=target_entity,
                        caption=caption,
                        dry_run=dry_run,
                        rt=rt,
                        reupload_fn=lambda p=part: upload_single_part(p, force_fresh=True),
                        on_flood_wait=handle_flood,
                    )

                    await self.db.update_part(
                        part["id"],
                        status="posted",
                        tg_message_id=msg_id,
                        posted_at=time.time(),
                        error_message=None,
                    )
                    await self.emit_event(
                        "info",
                        f"Posted Part {expected_idx:0{width}d}/{total_parts:0{width}d} ({part['filename']}) -> msg #{msg_id}",
                        job_id=job_id,
                    )

                    # Optional cleanup of confirmed staging volume to save disk space
                    if job["cleanup_staging"] and job["mode"] in STAGED_MODES and not dry_run:
                        try:
                            Path(part["file_path"]).unlink(missing_ok=True)
                        except OSError:
                            pass

                    # Polite inter-message cooldown so channel sendMedia stays under flood limits
                    if expected_idx != ordered_indices[-1] and not rt.cancel_event.is_set():
                        cooldown = rt.commit_cooldown_s + random.uniform(0.1, 0.45)
                        if dry_run:
                            cooldown = min(cooldown, 0.35)
                        await asyncio.sleep(cooldown)

            # Spawn up to 6 worker slots (slots >= rt.parallel_files idle until tuned up!)
            max_slots = max(6, rt.parallel_files)
            upload_tasks = [asyncio.create_task(upload_worker(i)) for i in range(max_slots)]
            commit_task = asyncio.create_task(commit_sequencer())

            try:
                await asyncio.gather(*upload_tasks, commit_task)
            finally:
                for t in upload_tasks + [commit_task]:
                    if not t.done():
                        t.cancel()

            if rt.cancel_event.is_set():
                return
            if fatal_error:
                raise fatal_error[0]

            # Step 4: Optional Manifest / Checksum post at the end of the package
            if job["post_manifest"]:
                await self._post_manifest(job_id, target_entity, dry_run)

            # Clean up empty staging folder if requested
            if job["cleanup_staging"] and job["mode"] in STAGED_MODES and job.get("staging_path") and not dry_run:
                shutil.rmtree(job["staging_path"], ignore_errors=True)

            await self.db.update_job(
                job_id,
                status="completed",
                uploaded_bytes=job["total_bytes"],
                completed_at=time.time(),
                error_message=None,
            )
            await self.emit_event(
                "info",
                f"Completed job '{job['name']}' — all {total_parts} part(s) posted in exact sequence.",
                job_id=job_id,
            )

        except asyncio.CancelledError:
            cur = await self.db.get_job(job_id, include_parts=False)
            if cur and cur["status"] != "cancelled":
                await self.db.update_job(job_id, status="paused")
        except Exception as exc:
            await self.db.update_job(job_id, status="failed", error_message=str(exc))
            await self.emit_event("error", f"Job failed: {exc}", job_id=job_id)
        finally:
            self._runtimes.pop(job_id, None)
            if self._active_job_id == job_id:
                self._active_job_id = None
            await self._maybe_schedule_next()
            await self._push_snapshot()

    # ------------------------------------------------------------------ downloads

    async def create_download_job(self, req: CreateDownloadRequest) -> dict[str, Any]:
        """Queue a download of the selected files (message ids) from one chat."""
        if not self.tg.client or not self.tg.status()["authorized"]:
            raise ValueError("Sign in to Telegram (Account & Auth) before downloading.")

        dest = Path(req.dest_dir.strip()).expanduser()
        try:
            dest.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise ValueError(f"Can't use download folder {dest}: {exc}") from exc

        if req.extract:
            seven = load_config().get("seven_zip_path")
            if not seven or not Path(seven).is_file():
                raise ValueError("Extracting needs 7-Zip. Install it or set 7z.exe in Account & Engine.")

        ids = list(dict.fromkeys(req.message_ids))
        msgs = await self.tg.get_documents(req.chat_id, ids)
        if not msgs:
            raise ValueError("None of the selected messages have a file any more (deleted or edited?).")

        entries = []
        for mid in ids:
            m = msgs.get(mid)
            if m is None:
                continue
            fname = safe_filename(m.file.name if m.file else None, f"file_{mid}")
            entries.append((fname, mid, int(m.document.size)))
        entries.sort(key=lambda e: (natural_sort_key(e[0]), e[1]))

        taken: set[str] = set()
        parts_to_add: list[dict[str, Any]] = []
        already_on_disk: list[tuple[int, int]] = []  # (part_index, size)
        for idx, (fname, mid, size) in enumerate(entries, start=1):
            target = dest / fname
            # A finished file with the same name and size is taken as already downloaded.
            if (
                fname.lower() not in taken
                and target.is_file()
                and target.stat().st_size == size
                and not Path(str(target) + PART_SUFFIX).exists()
            ):
                already_on_disk.append((idx, size))
            else:
                target = unique_path(target, taken)
            taken.add(target.name.lower())
            parts_to_add.append(
                {
                    "part_index": idx,
                    "file_path": str(target),
                    "filename": target.name,
                    "size_bytes": size,
                    "total_chunks": download_chunks(size),
                    "_message_id": mid,
                }
            )

        chat_title = req.chat_title.strip() or req.chat_id
        name = req.name.strip() or _guess_package_name([e[0] for e in entries]) or f"Download from {chat_title}"
        job = await self.db.create_job(
            {
                "name": name[:200],
                "mode": "download",
                "source_path": str(dest),  # for downloads: the destination folder
                "target_channel_id": req.chat_id,  # for downloads: the source chat
                "target_channel_title": chat_title,
                "caption_template": "",
                "status": "queued",
                "workers_per_file": req.workers_per_file,
                "parallel_files": req.parallel_files,
                "commit_cooldown_s": 3.0,
                "compute_sha256": req.verify_sha256,
                "post_manifest": False,
                "cleanup_staging": False,
                "dry_run": False,
                "extract": req.extract,
                "delete_after_extract": req.extract and req.delete_after_extract,
            }
        )
        await self.db.add_parts(job["id"], parts_to_add)
        by_index = {p["part_index"]: p for p in await self.db.get_parts(job["id"])}
        for p in parts_to_add:
            await self.db.update_part(by_index[p["part_index"]]["id"], tg_message_id=p["_message_id"])
        for idx, size in already_on_disk:
            await self.db.update_part(by_index[idx]["id"], status="saved", uploaded_bytes=size, posted_at=time.time())
        await self._refresh_job_uploaded_bytes(job["id"])

        full_job = await self.db.get_job(job["id"])
        assert full_job is not None
        skipped = len(ids) - len(entries)
        notes = []
        if already_on_disk:
            notes.append(f"{len(already_on_disk)} already on disk")
        if skipped:
            notes.append(f"{skipped} selected message(s) had no file")
        await self.emit_event(
            "info",
            f"Queued download '{full_job['name']}': {len(entries)} file(s), {human_bytes(full_job['total_bytes'])} "
            f"from {chat_title} to {dest}" + (f" ({'; '.join(notes)})" if notes else ""),
            job_id=full_job["id"],
        )
        await self._maybe_schedule_next()
        await self._push_snapshot()
        return full_job

    async def _run_download(self, job_id: str, rt: JobRuntime) -> None:
        job = await self.db.get_job(job_id, include_parts=True)
        assert job is not None
        if not self.tg.client or not self.tg.status()["authorized"]:
            raise RuntimeError("Telegram account is not signed in. Open Account & Auth first.")

        chat = job["target_channel_id"]
        pending = [p for p in job["parts"] if p["status"] != "saved"]
        if pending:
            await self._set_phase(job_id, rt, "running")
            # Fresh messages give fresh file references and each file's data centre.
            msgs = await self.tg.get_documents(chat, [int(p["tg_message_id"]) for p in pending])
            await self._download_parts(job_id, rt, chat, pending, msgs)
            if rt.cancel_event.is_set():
                return

        if job["compute_sha256"]:
            await self._verify_download_checksums(job_id, rt)
            if rt.cancel_event.is_set():
                return

        if job["extract"]:
            await self._extract_downloads(job_id, rt)
            if rt.cancel_event.is_set():
                return

        final = await self.db.get_job(job_id, include_parts=False)
        assert final is not None
        await self.db.update_job(
            job_id,
            status="completed",
            uploaded_bytes=final["total_bytes"],
            completed_at=time.time(),
            error_message=None,
        )
        await self.emit_event(
            "info",
            f"Completed download '{job['name']}': {len(job['parts'])} file(s) in {job['source_path']}",
            job_id=job_id,
        )

    async def _download_parts(
        self,
        job_id: str,
        rt: JobRuntime,
        chat: str,
        pending: list[dict[str, Any]],
        msgs: dict[int, Any],
    ) -> None:
        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        for p in pending:
            queue.put_nowait(p)
        fatal_error: list[BaseException] = []
        stop_all = asyncio.Event()
        in_progress = 0

        async def handle_flood(seconds: int, is_premium_wait: bool) -> None:
            await self._handle_flood(job_id, rt, seconds, is_premium_wait, "downloads")

        last_stall_step = 0.0

        async def handle_stall() -> None:
            """Telegram silently stops answering when an account downloads faster than it
            allows (in testing: more than ~4 connections in total, across all files).
            All the stuck sockets time out together, so step down once per stall:
            first to one file at a time, then halve the sockets per file."""
            nonlocal last_stall_step
            now = time.time()
            if now - last_stall_step < STALL_STEP_WINDOW_S:
                return
            last_stall_step = now
            if rt.parallel_files > 1:
                rt.parallel_files = 1
                await self.db.update_job(job_id, parallel_files=1)
                change = "1 file at a time"
            elif rt.workers_per_file > 2:
                rt.workers_per_file = max(2, rt.workers_per_file // 2)
                await self.db.update_job(job_id, workers_per_file=rt.workers_per_file)
                change = f"{rt.workers_per_file} connections per file"
            else:
                return
            # Don't let the 10-minute step-up climb back into the same stall.
            rt.target_workers = rt.workers_per_file
            await self.emit_event(
                "warn",
                f"Telegram stopped answering at this download speed; dropped to {change}.",
                job_id=job_id,
            )

        async def download_one(part: dict[str, Any]) -> None:
            raw = await self.db.get_part_raw(part["id"])
            assert raw is not None
            mid = int(raw["tg_message_id"])
            msg = msgs.get(mid)
            if msg is None:
                raise RuntimeError(f"Message #{mid} no longer has a file (deleted or edited?)")
            doc = msg.document
            size = int(doc.size)
            total = download_chunks(size)
            final_path = Path(raw["file_path"])
            tmp_path = Path(str(final_path) + PART_SUFFIX)

            # Resume only if the partial file is still there and the file is unchanged.
            resumable = tmp_path.is_file() and int(raw["size_bytes"]) == size
            bitset = bitset_from_hex(raw.get("completed_chunks_hex") if resumable else "", total)
            done_bytes = _bytes_in_chunks(bitset, total, size)
            await self.db.update_part(
                part["id"],
                status="downloading",
                size_bytes=size,
                total_chunks=total,
                uploaded_bytes=done_bytes,
                completed_chunks_hex=bitset_to_hex(bitset),
                started_at=raw.get("started_at") or time.time(),
                error_message=None,
            )

            location = {"loc": document_location(doc)}

            async def refresh_location() -> None:
                fresh = await self.tg.get_documents(chat, [mid])
                if mid not in fresh:
                    raise RuntimeError(f"Message #{mid} was deleted during the download")
                location["loc"] = document_location(fresh[mid].document)

            part_meter = SpeedMeter(window_s=3.0)
            rt.part_speeds[part["part_index"]] = part_meter
            chunks_since_flush = 0
            bytes_done = done_bytes

            async def on_chunk(chunk_idx: int, nbytes: int) -> None:
                nonlocal chunks_since_flush, bytes_done
                bytes_done = min(size, bytes_done + nbytes)
                self.global_meter.record(nbytes)
                part_meter.record(nbytes)
                chunks_since_flush += 1
                if chunks_since_flush >= 16 or bytes_done >= size:
                    chunks_since_flush = 0
                    await self.db.update_part(
                        part["id"], uploaded_bytes=bytes_done, completed_chunks_hex=bitset_to_hex(bitset)
                    )
                    await self._refresh_job_uploaded_bytes(job_id)

            try:
                await download_file_parallel(
                    pool=self._get_download_pool(int(doc.dc_id)),
                    part_path=tmp_path,
                    size=size,
                    get_location=lambda: location["loc"],
                    refresh_location=refresh_location,
                    completed_bitset=bitset,
                    total_chunks=total,
                    workers_getter=lambda: rt.workers_per_file,
                    pause_event=rt.pause_event,
                    cancel_event=rt.cancel_event,
                    flood_gate=self.flood_gate,
                    on_chunk_downloaded=on_chunk,
                    on_flood_wait=handle_flood,
                    on_stall=handle_stall,
                )
            finally:
                rt.part_speeds.pop(part["part_index"], None)
                # Keep the resume point even if we stopped mid-file.
                await self.db.update_part(part["id"], completed_chunks_hex=bitset_to_hex(bitset))

            # Never overwrite a file that appeared at the destination meanwhile.
            if final_path.exists():
                final_path = unique_path(final_path)
            await asyncio.to_thread(os.replace, tmp_path, final_path)
            await self.db.update_part(
                part["id"],
                status="saved",
                file_path=str(final_path),
                filename=final_path.name,
                uploaded_bytes=size,
                posted_at=time.time(),
            )
            await self._refresh_job_uploaded_bytes(job_id)
            if not self.flood_gate.is_active and rt.pause_event.is_set() and not rt.cancel_event.is_set():
                await self.db.update_job(job_id, status="running")
            await self.emit_event("info", f"Saved {final_path.name} ({human_bytes(size)})", job_id=job_id)

        async def worker(slot_id: int) -> None:
            nonlocal in_progress
            while not stop_all.is_set() and not rt.cancel_event.is_set():
                # Same live parallel-files cap as uploads: count files actually in progress.
                if in_progress >= rt.parallel_files:
                    await asyncio.sleep(0.25)
                    if queue.empty():
                        return
                    continue
                await rt.pause_event.wait()
                await self.flood_gate.wait_if_needed(rt.cancel_event)
                if in_progress >= rt.parallel_files:
                    continue
                try:
                    part = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                in_progress += 1
                try:
                    await self._maybe_step_up(job_id, rt)
                    await download_one(part)
                except asyncio.CancelledError:
                    return
                except Exception as exc:
                    await self.db.update_part(part["id"], status="failed", error_message=str(exc))
                    fatal_error.append(exc)
                    stop_all.set()
                    return
                finally:
                    in_progress -= 1

        tasks = [asyncio.create_task(worker(i)) for i in range(max(6, rt.parallel_files))]
        try:
            await asyncio.gather(*tasks)
        finally:
            for t in tasks:
                if not t.done():
                    t.cancel()
        if rt.cancel_event.is_set():
            return
        if fatal_error:
            raise fatal_error[0]

    async def _verify_download_checksums(self, job_id: str, rt: JobRuntime) -> None:
        """If a .sha256 file was among the downloads, check the other files against it."""
        job = await self.db.get_job(job_id, include_parts=True)
        assert job is not None
        saved = [p for p in job["parts"] if p["status"] == "saved"]
        sum_files = [p for p in saved if p["filename"].lower().endswith((".sha256", ".sha256sum"))]
        if not sum_files:
            await self.emit_event(
                "info", "No .sha256 file in this download, so checksums weren't checked.", job_id=job_id
            )
            return

        expected: dict[str, str] = {}
        for sf in sum_files:
            path = Path(sf["file_path"])
            if path.stat().st_size > 5 * 1024 * 1024:
                continue  # not a checksum list
            text = await asyncio.to_thread(path.read_text, "utf-8", "replace")
            expected.update(parse_sha256_file(text))
        targets = [p for p in saved if p["filename"] in expected]
        if not targets:
            await self.emit_event(
                "warn", "Found a .sha256 file, but none of the downloaded files are listed in it.", job_id=job_id
            )
            return

        await self._set_phase(job_id, rt, "hashing")
        await self.emit_event("info", f"Checking SHA-256 of {len(targets)} file(s)...", job_id=job_id)
        bad: list[str] = []
        for p in targets:
            await rt.pause_event.wait()
            if rt.cancel_event.is_set():
                return
            if p.get("sha256") == expected[p["filename"]]:
                continue  # already checked on an earlier run (e.g. before a failed extract)
            final_path = Path(p["file_path"])
            digest = await compute_sha256(final_path, rt.cancel_event, rt.pause_event)
            await self.db.update_part(p["id"], sha256=digest)
            if digest != expected[p["filename"]]:
                bad.append(p["filename"])
                # Move the bad copy back to .tfpart with no chunks done, so Resume
                # downloads it again under the same name instead of keeping it.
                tmp_path = Path(str(final_path) + PART_SUFFIX)
                try:
                    await asyncio.to_thread(os.replace, final_path, tmp_path)
                except OSError:
                    pass
                await self.db.update_part(
                    p["id"],
                    status="failed",
                    uploaded_bytes=0,
                    completed_chunks_hex="",
                    error_message="Checksum mismatch: file is corrupt",
                )
        await self._refresh_job_uploaded_bytes(job_id)
        if bad:
            raise RuntimeError(
                f"Checksum mismatch in {len(bad)} file(s): {', '.join(bad[:3])}. Press Resume to download them again."
            )
        await self.emit_event(
            "info", f"All {len(targets)} file(s) match the .sha256 checksums.", job_id=job_id
        )

    # ------------------------------------------------------------------ releases

    async def create_release_job(
        self,
        repo: dict[str, Any],
        release: dict[str, Any],
        target_id: str,
        target_title: str,
        history_id: int | None = None,
        dry_run: bool = False,
        asset_names: list[str] | None = None,
    ) -> dict[str, Any]:
        """Queue a job that posts one GitHub release (header + its matching files).
        `asset_names` picks exact files instead of the repo's patterns (release links)."""
        cfg = load_config()
        slug, tag = repo["slug"], str(release.get("tag_name") or "")
        matched = _pick_assets(release, repo["include_globs"], repo["exclude_globs"], asset_names)
        meta = {
            "asset_names": asset_names,
            "repo_id": repo.get("id"),
            "repo_slug": slug,
            "release_id": int(release["id"]),
            "history_id": history_id,
            "tag": tag,
            "prerelease": bool(release.get("prerelease")),
            "post_notes": bool(repo["post_notes"]),
            "verify_sha256": bool(repo["verify_sha256"]),
            "include_globs": repo["include_globs"],
            "exclude_globs": repo["exclude_globs"],
        }
        job = await self.db.create_job(
            {
                "name": f"{slug} {tag}",
                "mode": "release",
                "source_path": f"https://github.com/{slug}/releases/tag/{tag}",
                "target_channel_id": target_id,
                "target_channel_title": target_title or target_id,
                "caption_template": "",
                "status": "queued",
                "total_bytes": sum(a["size"] for a in matched),
                "workers_per_file": int(cfg.get("default_workers_per_file", 8)),
                "parallel_files": int(cfg.get("default_parallel_files", 2)),
                "commit_cooldown_s": float(cfg.get("commit_cooldown_s", 3.0)),
                "compute_sha256": False,  # releases check against the release's own SHA256SUMS instead
                "post_manifest": False,
                "cleanup_staging": True,  # downloaded files are deleted once posted
                "dry_run": dry_run,
                "meta": json.dumps(meta),
            }
        )
        stage_root = Path(cfg.get("staging_dir") or STAGING_DIR)
        await self.db.update_job(job["id"], staging_path=str(stage_root / job["id"]))
        tag_note = "[DRY RUN] " if dry_run else ""
        await self.emit_event(
            "info",
            f"{tag_note}Queued release {slug} {tag}: {len(matched)} file(s), "
            f"{human_bytes(sum(a['size'] for a in matched))} -> {target_title or target_id}",
            job_id=job["id"],
        )
        await self._maybe_schedule_next()
        await self._push_snapshot()
        full = await self.db.get_job(job["id"])
        assert full is not None
        return full

    async def _prepare_release(self, job_id: str, rt: JobRuntime) -> None:
        """Download the release's matching files from GitHub into the job's staging
        folder, check them against the release's checksum list, split any file that's
        over the account's limit, and add them as the job's parts."""
        job = await self.db.get_job(job_id, include_parts=False)
        assert job is not None
        meta = json.loads(job["meta"] or "{}")
        slug, tag = meta["repo_slug"], meta["tag"]
        release = await self.gh.fetch_release(slug, meta["release_id"])
        _, annotated = match_asset_filters(release.get("assets") or [], "", "")
        matched = _pick_assets(release, meta["include_globs"], meta["exclude_globs"], meta.get("asset_names"))
        cfg = load_config()
        meta["header_html"] = format_release_header_html(
            slug, release, matched, max_notes_chars=int(cfg.get("release_max_notes_chars", 2800))
        )
        meta["prerelease"] = bool(release.get("prerelease"))
        if not matched:
            meta["assets"] = []
            await self.db.update_job(job_id, meta=json.dumps(meta), total_bytes=0)
            await self.emit_event("info", f"{slug} {tag} has no files matching the repo's patterns; posting the announcement only.", job_id=job_id)
            return

        stage = Path(job["staging_path"] or (STAGING_DIR / job_id))
        total = sum(a["size"] for a in matched)
        limit = self.tg.max_file_bytes
        needs_split = any(a["size"] > limit for a in matched)
        check_staging_space(stage, total * (2 if needs_split else 1))
        seven = cfg.get("seven_zip_path")
        if needs_split and (not seven or not Path(seven).is_file()):
            raise RuntimeError(
                f"{slug} {tag} has a file over your {human_bytes(limit)} Telegram limit and needs 7-Zip to split it. "
                "Install 7-Zip or set 7z.exe in Account & Engine, then press Resume."
            )

        expected: dict[str, str] = {}
        if meta["verify_sha256"]:
            sums = find_checksum_asset(annotated)
            if sums:
                try:
                    expected = parse_sha256sums(await self.gh.fetch_text_asset(sums))
                except Exception as exc:
                    await self.emit_event("warn", f"Couldn't read {sums['name']}: {exc}", job_id=job_id)

        await self._set_phase(job_id, rt, "fetching")
        await self.emit_event("info", f"Downloading {len(matched)} file(s) of {slug} {tag} from GitHub...", job_id=job_id)
        loop = asyncio.get_running_loop()
        got = [0]

        def on_bytes(n: int) -> None:  # called from the download thread
            got[0] = max(0, got[0] + n)
            rt.split_pct = min(100, int(got[0] * 100 / max(1, total)))
            if n > 0:
                loop.call_soon_threadsafe(self.global_meter.record, n)

        assets_meta: list[dict[str, Any]] = []
        parts_to_add: list[dict[str, Any]] = []
        for asset in matched:
            name = safe_filename(asset["name"], f"asset_{asset.get('id')}")
            rt.split_line = name
            dest = stage / name
            await self.gh.download_asset(asset, dest, on_bytes=on_bytes, cancel_event=rt.cancel_event, pause_event=rt.pause_event)
            if rt.cancel_event.is_set():
                raise asyncio.CancelledError()

            info: dict[str, Any] = {"name": name, "size": asset["size"], "sha256": "", "verified": False}
            if meta["verify_sha256"]:
                digest = await compute_sha256(dest, rt.cancel_event, rt.pause_event)
                info["sha256"] = digest
                want = expected.get(asset["name"].lower())
                if want and want != digest:
                    dest.unlink(missing_ok=True)
                    raise RuntimeError(
                        f"{asset['name']} doesn't match the release's checksum (got {digest[:16]}…, expected {want[:16]}…). "
                        "Deleted it; press Resume to download it again."
                    )
                info["verified"] = bool(want)

            if asset["size"] > limit:
                await self.emit_event(
                    "info", f"{name} is over your {human_bytes(limit)} limit; splitting it with 7-Zip...", job_id=job_id
                )
                volumes = await run_7z_split(
                    seven_zip_path=seven, source_path=str(dest), output_dir=stage / f"{name}.parts",
                    archive_base_name=name, volume_mb=self.tg.safe_split_mb, compression_level=0,
                    cancel_event=rt.cancel_event, pause_event=rt.pause_event,
                )
                dest.unlink(missing_ok=True)
                info["volumes"] = [v.name for v in volumes]
                files = volumes
            else:
                files = [dest]
            for f in files:
                sz = f.stat().st_size
                parts_to_add.append({
                    "part_index": len(parts_to_add) + 1, "file_path": str(f), "filename": f.name,
                    "size_bytes": sz, "total_chunks": calc_total_chunks(sz),
                })
            assets_meta.append(info)

        meta["assets"] = assets_meta
        await self.db.update_job(job_id, meta=json.dumps(meta))
        await self.db.add_parts(job_id, parts_to_add)
        verified = sum(1 for a in assets_meta if a["verified"])
        note = f", {verified} verified against the release's SHA-256 list" if verified else ""
        await self.emit_event("info", f"Downloaded {len(assets_meta)} file(s) of {slug} {tag}{note}.", job_id=job_id)

    async def _post_release_header(self, job_id: str, job: dict[str, Any], target_entity: Any, dry_run: bool) -> None:
        """Post the announcement that goes above a release's or bundle's files, once.
        Releases: GitHub notes as HTML. Bundles: README.telegram.txt as plain text,
        exactly as written (no formatting is read from it)."""
        meta = json.loads(job.get("meta") or "{}")
        if job["mode"] == "bundle":
            text, parse_mode, wanted, preview = meta.get("announcement"), None, meta.get("announce", True), True
            label = f"stable bundle {meta.get('bundle_name')}"
        else:
            text, parse_mode, wanted, preview = meta.get("header_html"), "html", meta.get("post_notes"), False
            label = f"{meta.get('repo_slug')} {meta.get('tag')}"
        if not wanted or meta.get("header_msg_id") or not text:
            return
        if dry_run:
            msg_id = 5000
        else:
            assert self.tg.client is not None
            for attempt in range(1, 6):
                try:
                    msg = await self.tg.client.send_message(
                        target_entity, text, parse_mode=parse_mode, link_preview=preview
                    )
                    msg_id = int(msg.id)
                    break
                except errors.FloodWaitError as exc:
                    await asyncio.sleep(exc.seconds + 1)
                except errors.RPCError:
                    if attempt == 5:
                        raise
                    await asyncio.sleep(2.0 * attempt)
        meta["header_msg_id"] = msg_id
        await self.db.update_job(job_id, meta=json.dumps(meta))
        if meta.get("history_id"):
            await self.db.conn.execute(
                "UPDATE release_history SET header_msg_id = ?, updated_at = ? WHERE id = ?",
                (msg_id, time.time(), meta["history_id"]),
            )
            await self.db.conn.commit()
        if meta.get("post_id"):
            await self.db.conn.execute("UPDATE bundle_posts SET header_msg_id = ? WHERE id = ?", (msg_id, meta["post_id"]))
            await self.db.conn.commit()
        tag_note = "[DRY RUN] " if dry_run else ""
        await self.emit_event("info", f"{tag_note}Posted the announcement for {label} -> msg #{msg_id}", job_id=job_id)

    # ------------------------------------------------------------------ stable bundles

    async def create_bundle_job(
        self, folder: Path, channel_id: str, channel_title: str, post_id: int | None = None,
        dry_run: bool = False, test: bool = False,
    ) -> dict[str, Any]:
        """Queue a job that posts one dated bundle folder: README.telegram.txt as the
        announcement, then the bundle's files. The folder's files are never changed."""
        cfg = load_config()
        meta = {
            "bundle_name": folder.name,
            "post_id": post_id,
            "test": test,
            "marker": cfg.get("bundle_marker") or "READY",
            "include": cfg.get("bundle_include", "*.zip"),
            "exclude": cfg.get("bundle_exclude", "*-source-*"),
            "readme_as_file": bool(cfg.get("bundle_readme_as_file")),
            "announce": bool(cfg.get("bundle_announcement", True)),
            "caption_style": cfg.get("bundle_caption_style") or "full",
        }
        job = await self.db.create_job(
            {
                "name": f"Stable bundle {folder.name}" + (" (test)" if test else ""),
                "mode": "bundle",
                "source_path": str(folder),
                "target_channel_id": channel_id,
                "target_channel_title": channel_title or channel_id,
                "caption_template": "",
                "status": "queued",
                "total_bytes": 0,
                "workers_per_file": int(cfg.get("default_workers_per_file", 8)),
                "parallel_files": int(cfg.get("default_parallel_files", 2)),
                "commit_cooldown_s": float(cfg.get("commit_cooldown_s", 3.0)),
                "compute_sha256": False,  # checked against the bundle's own SHA256SUMS.txt instead
                "post_manifest": bool(cfg.get("bundle_post_manifest")),
                "cleanup_staging": False,  # never touch the bundle's files
                "dry_run": dry_run,
                "meta": json.dumps(meta),
            }
        )
        note = "[DRY RUN] " if dry_run else ("[TEST] " if test else "")
        await self.emit_event(
            "info", f"{note}Queued stable bundle {folder.name} -> {channel_title or channel_id}", job_id=job["id"]
        )
        await self._maybe_schedule_next()
        await self._push_snapshot()
        full = await self.db.get_job(job["id"])
        assert full is not None
        return full

    async def _prepare_bundle(self, job_id: str, rt: JobRuntime) -> None:
        """Read the announcement and check every bundle file against SHA256SUMS.txt.
        Anything wrong stops the job here, before a single message is posted."""
        job = await self.db.get_job(job_id, include_parts=False)
        assert job is not None
        meta = json.loads(job["meta"] or "{}")
        folder = Path(job["source_path"])
        if not folder.is_dir():
            raise RuntimeError(f"The bundle folder {folder} no longer exists.")

        text = ""
        if meta.get("announce", True):
            readme = folder / "README.telegram.txt"
            if not readme.is_file():
                raise RuntimeError(
                    f"{folder.name} has no README.telegram.txt (the announcement text). "
                    "Nothing was posted; add it and press Resume, or turn the announcement off."
                )
            text = (await asyncio.to_thread(readme.read_text, "utf-8-sig")).strip()
            length = len(text.encode("utf-16-le")) // 2  # Telegram counts UTF-16 units
            if not text:
                raise RuntimeError("README.telegram.txt is empty. Nothing was posted.")
            if length > 4096:
                raise RuntimeError(
                    f"README.telegram.txt is {length} characters; Telegram allows 4096 in one message. "
                    "Shorten it and press Resume. Nothing was posted."
                )

        sums_path = folder / "SHA256SUMS.txt"
        if not sums_path.is_file():
            raise RuntimeError(f"{folder.name} has no SHA256SUMS.txt to check the files against. Nothing was posted.")
        sums = parse_bundle_sums(await asyncio.to_thread(sums_path.read_text, "utf-8-sig"))

        files = select_bundle_files(folder, meta["include"], meta["exclude"], meta["marker"])
        if not files:
            raise RuntimeError(
                f"No files in {folder.name} match '{meta['include']}' (skipping '{meta['exclude']}'). Nothing was posted."
            )
        # Files the checksum list promises (and our patterns want) must all be there.
        wanted = {rel for rel in sums if bundle_file_wanted(rel, meta["include"], meta["exclude"])}
        present = {rel.lower() for rel, _ in files}
        missing = sorted(wanted - present)
        if missing:
            raise RuntimeError(f"SHA256SUMS.txt lists files that aren't in the folder: {', '.join(missing[:3])}. Nothing was posted.")

        await self._set_phase(job_id, rt, "hashing")
        total = sum(p.stat().st_size for _, p in files)
        done = 0
        digests: dict[str, str] = {}
        for rel, path in files:
            await rt.pause_event.wait()
            if rt.cancel_event.is_set():
                raise asyncio.CancelledError()
            expected = sums.get(rel.lower())
            if expected is None:
                raise RuntimeError(f"{rel} isn't listed in SHA256SUMS.txt, so it can't be checked. Nothing was posted.")
            rt.split_line = rel
            digest = await compute_sha256(path, rt.cancel_event, rt.pause_event)
            if digest != expected:
                raise RuntimeError(
                    f"{rel} doesn't match SHA256SUMS.txt (got {digest[:16]}…, expected {expected[:16]}…). Nothing was posted."
                )
            digests[rel] = digest
            done += path.stat().st_size
            rt.split_pct = int(done * 100 / max(1, total))

        names = bundle_display_names([rel for rel, _ in files])
        parts_to_add = []
        for rel, path in files:
            sz = path.stat().st_size
            parts_to_add.append({"part_index": len(parts_to_add) + 1, "file_path": str(path),
                                 "filename": names[rel], "size_bytes": sz, "total_chunks": calc_total_chunks(sz)})
        if meta.get("readme_as_file") and (folder / "README.txt").is_file():
            p = folder / "README.txt"
            parts_to_add.append({"part_index": len(parts_to_add) + 1, "file_path": str(p), "filename": "README.txt",
                                 "size_bytes": p.stat().st_size, "total_chunks": calc_total_chunks(p.stat().st_size)})

        meta["announcement"] = text or None
        await self.db.update_job(job_id, meta=json.dumps(meta))
        await self.db.add_parts(job_id, parts_to_add)
        by_name = {p["filename"]: p for p in await self.db.get_parts(job_id)}
        for rel, digest in digests.items():
            await self.db.update_part(by_name[names[rel]]["id"], sha256=digest)
        note = "" if text else " (no announcement)"
        await self.emit_event(
            "info", f"Stable bundle {folder.name}: all {len(files)} file(s) match SHA256SUMS.txt; posting{note}.", job_id=job_id
        )

    async def _extract_downloads(self, job_id: str, rt: JobRuntime) -> None:
        """Extract each downloaded archive into the download folder with 7-Zip, and
        optionally delete its volumes, but only after a completely clean extract."""
        job = await self.db.get_job(job_id, include_parts=True)
        assert job is not None
        saved = {p["filename"]: p for p in job["parts"] if p["status"] == "saved"}
        firsts = first_volumes(sorted(saved, key=natural_sort_key))
        if not firsts:
            await self.emit_event("info", "Nothing to extract: no archive among the downloaded files.", job_id=job_id)
            return

        seven = load_config().get("seven_zip_path")
        if not seven or not Path(seven).is_file():
            raise RuntimeError("7-Zip not found. Install it or set 7z.exe in Account & Engine, then press Resume.")
        dest = Path(job["source_path"])
        await self._set_phase(job_id, rt, "extracting")

        for first in firsts:
            archive = Path(saved[first]["file_path"])
            if not archive.is_file():
                # Volumes deleted after a clean extract on an earlier run.
                continue
            await rt.pause_event.wait()
            if rt.cancel_event.is_set():
                return

            need = await archive_unpacked_size(seven, archive)
            free = (await asyncio.to_thread(shutil.disk_usage, dest)).free
            margin = 512 * 1024 * 1024
            if free < need + margin:
                raise RuntimeError(
                    f"Not enough space to extract {first}: it needs about {human_bytes(need)}, "
                    f"and {dest.anchor or dest} has {human_bytes(free)} free."
                )

            await self.emit_event("info", f"Extracting {first} ({human_bytes(need)}) into {dest}...", job_id=job_id)
            rt.split_pct, rt.split_line = 0, first

            async def on_progress(pct: int, line: str) -> None:
                rt.split_pct, rt.split_line = pct, line

            clean = await extract_archive(
                seven, archive, dest,
                cancel_event=rt.cancel_event, pause_event=rt.pause_event, on_progress=on_progress,
            )
            if not clean:
                await self.emit_event(
                    "warn",
                    f"7-Zip extracted {first} with warnings, so its volumes were kept. Check the extracted files.",
                    job_id=job_id,
                )
                continue
            await self.emit_event("info", f"Extracted {first}.", job_id=job_id)

            if job["delete_after_extract"]:
                removed = 0
                for name in volumes_of(first, list(saved)):
                    try:
                        Path(saved[name]["file_path"]).unlink()
                        removed += 1
                    except FileNotFoundError:
                        pass
                    except OSError as exc:
                        await self.emit_event("warn", f"Couldn't delete {name}: {exc}", job_id=job_id)
                await self.emit_event(
                    "info", f"Deleted {removed} archive volume(s) of {first} after a clean extract.", job_id=job_id
                )

    async def _simulate_upload(
        self,
        rt: JobRuntime,
        part: dict[str, Any],
        size_bytes: int,
        total_chunks: int,
        on_chunk: Any,
    ) -> str:
        """Simulates multi-socket chunk uploads with slight speed variance to verify ordered staging."""
        # Give part 1 slightly more work or slight variance so part 2 occasionally finishes first
        steps = max(8, min(24, total_chunks))
        bytes_per_step = max(1, size_bytes // steps)
        remainder = size_bytes - bytes_per_step * steps
        # Slight randomized per-part speed factor (part 1 slower on purpose in dry-run to showcase staging!)
        base_delay = 0.14 if part["part_index"] == 1 else random.uniform(0.06, 0.12)
        rt.sim_active_sockets += rt.workers_per_file
        try:
            for i in range(steps):
                if rt.cancel_event.is_set():
                    raise asyncio.CancelledError()
                await rt.pause_event.wait()
                await self.flood_gate.wait_if_needed(rt.cancel_event)
                await asyncio.sleep(base_delay)
                chunk_b = bytes_per_step + (remainder if i == steps - 1 else 0)
                await on_chunk(i, chunk_b)
        finally:
            rt.sim_active_sockets = max(0, rt.sim_active_sockets - rt.workers_per_file)
        return f"sim_handle_{part['part_index']}"

    async def _commit_part_with_retry(
        self,
        job_id: str,
        part: dict[str, Any],
        input_handle: Any,
        target_entity: Any,
        caption: str,
        dry_run: bool,
        rt: JobRuntime,
        reupload_fn: Any,
        on_flood_wait: Any,
        parse_mode: str | None = None,
    ) -> int:
        if dry_run:
            await asyncio.sleep(0.15)
            return 1000 + int(part["part_index"])

        assert self.tg.client is not None
        handle = input_handle
        max_errors = 5
        max_reuploads = 2
        error_count = 0
        reupload_count = 0
        while True:
            await rt.pause_event.wait()
            await self.flood_gate.wait_if_needed(rt.cancel_event)
            if rt.cancel_event.is_set():
                raise asyncio.CancelledError()
            try:
                extra = {"parse_mode": parse_mode} if parse_mode else {}
                msg = await self.tg.client.send_file(
                    target_entity,
                    file=handle,
                    caption=caption,
                    force_document=True,
                    attributes=[DocumentAttributeFilename(part["filename"])],
                    **extra,
                )
                return int(msg.id)
            except (errors.FloodWaitError, errors.FloodPremiumWaitError) as exc:
                # Flood waits don't count as failures; the gate makes us wait them out.
                await on_flood_wait(exc.seconds, isinstance(exc, errors.FloodPremiumWaitError))
                await self.flood_gate.wait_if_needed(rt.cancel_event)
            except STALE_UPLOAD_ERRORS as exc:
                # The uploaded parts expired on Telegram's servers (or never fully landed):
                # upload the file again under a fresh file_id, a bounded number of times.
                reupload_count += 1
                if reupload_count > max_reuploads:
                    raise RuntimeError(
                        f"Part {part['part_index']:02d} still rejected after {max_reuploads} fresh re-uploads: {exc}"
                    ) from exc
                await self.emit_event(
                    "warn",
                    f"Part {part['part_index']:02d} rejected by Telegram ({type(exc).__name__}); re-uploading fresh...",
                    job_id=job_id,
                )
                handle = await reupload_fn()
            except errors.RPCError:
                error_count += 1
                if error_count >= max_errors:
                    raise
                await asyncio.sleep(2.0 * error_count)

    async def _post_manifest(self, job_id: str, target_entity: Any, dry_run: bool) -> None:
        job = await self.db.get_job(job_id, include_parts=True)
        if not job:
            return
        lines = [
            f"MANIFEST — {job['name']}",
            f"Total Size: {human_bytes(job['total_bytes'])} | Parts: {len(job['parts'])}",
            "",
        ]
        for p in job["parts"]:
            lines.append(
                f"{p['part_index']:02d}. {p['filename']} ({human_bytes(p['size_bytes'])}) [msg #{p.get('tg_message_id')}]"
            )
        checksums = build_sha256_file(job["parts"])
        safe_name = _sanitize_archive_name(job["name"])
        if checksums:
            lines += ["", f"Verify downloads with the attached {safe_name}.sha256:",
                      f"  sha256sum -c {safe_name}.sha256   (Linux/macOS/Git Bash)"]
        text = "\n".join(lines)

        if dry_run:
            await self.db.update_job(job_id, manifest_msg_id=9999)
            extra = f" + {safe_name}.sha256" if checksums else ""
            await self.emit_event("info", f"[DRY RUN] Posted package manifest{extra} -> msg #9999", job_id=job_id)
            return

        assert self.tg.client is not None
        try:
            if len(text) <= 3900:
                msg = await self.tg.client.send_message(target_entity, text)
            else:
                bio = io.BytesIO(text.encode("utf-8"))
                bio.name = f"{safe_name}_manifest.txt"
                msg = await self.tg.client.send_file(
                    target_entity,
                    file=bio,
                    caption=f"Manifest for {job['name']} ({len(job['parts'])} parts)",
                    force_document=True,
                )
            await self.db.update_job(job_id, manifest_msg_id=int(msg.id))
            await self.emit_event("info", f"Posted package manifest -> msg #{msg.id}", job_id=job_id)
            if checksums:
                sio = io.BytesIO(checksums.encode("utf-8"))
                sio.name = f"{safe_name}.sha256"
                cmsg = await self.tg.client.send_file(
                    target_entity,
                    file=sio,
                    caption=f"SHA-256 checksums for {job['name']} ({len(job['parts'])} parts)",
                    force_document=True,
                )
                await self.emit_event("info", f"Posted {sio.name} -> msg #{cmsg.id}", job_id=job_id)
        except Exception as exc:
            await self.emit_event("warn", f"Could not post manifest message: {exc}", job_id=job_id)

    async def _refresh_job_uploaded_bytes(self, job_id: str) -> None:
        cur = await self.db.conn.execute(
            "SELECT COALESCE(SUM(uploaded_bytes), 0) AS total FROM parts WHERE job_id = ?",
            (job_id,),
        )
        row = await cur.fetchone()
        total = int(row["total"]) if row else 0
        await self.db.update_job(job_id, uploaded_bytes=total)

    def _current_socket_counts(self) -> tuple[int, int]:
        if self._active_job_id and self._active_job_id in self._runtimes:
            rt = self._runtimes[self._active_job_id]
            if rt.sim_active_sockets > 0:
                return rt.sim_active_sockets, max(rt.sim_active_sockets, rt.workers_per_file * rt.parallel_files)
        pools = ([self._pool] if self._pool else []) + list(self._download_pools.values())
        return (
            sum(p.active_sockets for p in pools),
            sum(p.connected_sockets for p in pools),
        )

    async def build_snapshot(self, selected_job_id: str | None = None) -> dict[str, Any]:
        jobs = await self.db.list_jobs()
        active_id = selected_job_id or self._active_job_id or (jobs[0]["id"] if jobs else None)
        active_job = await self.db.get_job(active_id, include_parts=True) if active_id else None

        active_sockets, connected_sockets = self._current_socket_counts()
        speed_bps = self.global_meter.current_bps()
        flood_rem = self.flood_gate.remaining_seconds

        eta_seconds: float | None = None
        split_pct = 0
        split_line = ""
        next_commit_index = 1

        if active_job:
            rt = self._runtimes.get(active_job["id"])
            if rt:
                split_pct = rt.split_pct
                split_line = rt.split_line
                next_commit_index = rt.next_commit_index
                for p in active_job.get("parts", []):
                    pm = rt.part_speeds.get(p["part_index"])
                    p["speed_mbps"] = round(pm.current_bps() / (1024 * 1024), 2) if pm else 0.0
            else:
                for p in active_job.get("parts", []):
                    p["speed_mbps"] = 0.0
                first_unposted = next((p["part_index"] for p in active_job.get("parts", []) if p["status"] != "posted"), 1)
                next_commit_index = first_unposted

            remaining = max(0, int(active_job["total_bytes"]) - int(active_job["uploaded_bytes"]))
            if speed_bps > 1024 and active_job["status"] == "running":
                eta_seconds = remaining / speed_bps

        return {
            "type": "snapshot",
            "telemetry": {
                "speed_mbps": round(speed_bps / (1024 * 1024), 2),
                "active_sockets": active_sockets,
                "connected_sockets": connected_sockets,
                "max_sockets": int(load_config().get("max_total_sockets", 16)),
                "flood_wait_s": round(flood_rem, 1),
                "flood_reason": self.flood_gate.last_reason if flood_rem > 0 else "",
                "eta_seconds": round(eta_seconds) if eta_seconds is not None else None,
                "split_pct": split_pct,
                "split_line": split_line,
                "next_commit_index": next_commit_index,
                "history": list(self.global_meter.history),
            },
            "account": self.tg.status(),
            "active_job_id": self._active_job_id,
            "jobs": jobs,
            "active_job": active_job,
        }

    async def _push_snapshot(self) -> None:
        if not self._ws_clients:
            return
        snap = await self.build_snapshot()
        await self.broadcast(snap)

    async def _check_stall(self, active_sockets: int) -> None:
        """Say so in the event log when connections are waiting on Telegram but no data
        has moved for a while, and again when it picks back up."""
        job_id = self._active_job_id
        rt = self._runtimes.get(job_id) if job_id else None
        transferring = (
            rt is not None
            and rt.phase == "running"
            and rt.pause_event.is_set()
            and not self.flood_gate.is_active
            and active_sockets > 0
        )
        now = time.time()
        if transferring and self.global_meter.current_bps() < 1:
            if self._stall_since is None:
                self._stall_since = now
            elif not self._stall_reported and now - self._stall_since >= STALL_NOTICE_S:
                self._stall_reported = True
                msg = (
                    f"No data from Telegram for {STALL_NOTICE_S:.0f}s with {active_sockets} connection(s) waiting. "
                    "Waiting; a connection with no reply is dropped and retried automatically."
                )
                logging.getLogger("telefreight").warning(msg)
                await self.emit_event("warn", msg, job_id=job_id)
            return
        if self._stall_reported and self._stall_since is not None:
            msg = f"Data flowing again after a {now - self._stall_since:.0f}s stall."
            logging.getLogger("telefreight").warning(msg)
            await self.emit_event("info", msg, job_id=job_id)
        self._stall_since = None
        self._stall_reported = False

    async def _telemetry_loop(self) -> None:
        while True:
            try:
                await asyncio.sleep(0.5)
                active_sockets, _ = self._current_socket_counts()
                self.global_meter.sample_history(active_sockets, self.flood_gate.remaining_seconds)
                await self._check_stall(active_sockets)
                if self._ws_clients:
                    await self._push_snapshot()
            except asyncio.CancelledError:
                return
            except Exception:
                pass


def _bundle_caption(job: dict[str, Any], part: dict[str, Any]) -> str:
    """Caption for one file of a stable bundle: bundle name, file, size, SHA-256; or,
    with the "name" style, just the file name without its extension (like a manual post)."""
    meta = json.loads(job.get("meta") or "{}")
    if meta.get("caption_style") == "name":
        stem = part["filename"].rsplit(".", 1)[0] if "." in part["filename"] else part["filename"]
        return html.escape(stem)[:1024]
    sha = part.get("sha256") or ""
    sha_line = f"\nSHA-256: <code>{sha}</code>" if sha else ""
    return (
        f"📦 <b>Paquete estable / Stable bundle · {html.escape(meta.get('bundle_name', ''))}</b>\n"
        f"<code>{html.escape(part['filename'])}</code> ({human_bytes(part['size_bytes'])}){sha_line}"
    )[:1024]


def _pick_assets(
    release: dict[str, Any], include_globs: str, exclude_globs: str, asset_names: list[str] | None
) -> list[dict[str, Any]]:
    """The release files to post: exact names if a list is given (a release link; an
    empty list = announcement only), otherwise the repo's include/exclude patterns."""
    if asset_names is not None:
        _, annotated = match_asset_filters(release.get("assets") or [], "", "")
        wanted = set(asset_names)
        return [a for a in annotated if a["name"] in wanted]
    matched, _ = match_asset_filters(release.get("assets") or [], include_globs, exclude_globs)
    return matched


def _release_caption(job: dict[str, Any], part: dict[str, Any]) -> str:
    """Caption for one file of a release job, in ReleaseRelay's format. A volume of a
    file that had to be split says which file it belongs to."""
    meta = json.loads(job.get("meta") or "{}")
    slug, tag, pre = meta.get("repo_slug", ""), meta.get("tag", ""), bool(meta.get("prerelease"))
    for asset in meta.get("assets") or []:
        if asset["name"] == part["filename"]:
            return format_asset_caption_html(
                slug, tag, pre, part["filename"], part["size_bytes"],
                sha256=asset.get("sha256") or "", verified=bool(asset.get("verified")),
            )
        vols = asset.get("volumes") or []
        if part["filename"] in vols:
            n = vols.index(part["filename"]) + 1
            note = (f"Part {n}/{len(vols)} of {asset['name']} (over Telegram's size limit). "
                    "Put all parts in one folder and open the .001 file with 7-Zip.")
            return format_asset_caption_html(slug, tag, pre, part["filename"], part["size_bytes"], part_note=note)
    return format_asset_caption_html(slug, tag, pre, part["filename"], part["size_bytes"])


def _bytes_in_chunks(bitset: bytearray, total_chunks: int, size: int) -> int:
    """Bytes covered by the finished chunks (the last chunk is usually short)."""
    from .downloader import DOWNLOAD_CHUNK

    count = bitset_count(bitset)
    if count == 0:
        return 0
    last_size = size - (total_chunks - 1) * DOWNLOAD_CHUNK
    last_done = bool(bitset[(total_chunks - 1) >> 3] & (1 << ((total_chunks - 1) & 7)))
    return (count - 1) * DOWNLOAD_CHUNK + last_size if last_done else count * DOWNLOAD_CHUNK


def _guess_package_name(filenames: list[str]) -> str:
    """'Pack.7z.001', 'Pack.7z.002', 'Pack.sha256' -> 'Pack'. Empty if the files don't share one name."""
    stems = {package_stem(f) or f for f in filenames if f}
    return stems.pop() if len(stems) == 1 else ""


def build_sha256_file(parts: list[dict[str, Any]]) -> str:
    """Checksum file in `sha256sum -c` format: '<64 hex>  <filename>' per line.
    Empty string if no part has a hash."""
    lines = [f"{p['sha256']}  {p['filename']}" for p in parts if p.get("sha256")]
    return "\n".join(lines) + "\n" if lines else ""


def _format_caption(
    template: str,
    job_name: str,
    part_index: int,
    total_parts: int,
    width: int,
    filename: str,
    size_bytes: int,
    sha256: str,
) -> str:
    ctx = {
        "job_name": job_name,
        "index": part_index,
        "total": total_parts,
        "index_pad": f"{part_index:0{width}d}",
        "total_pad": f"{total_parts:0{width}d}",
        "filename": filename,
        "size_human": human_bytes(size_bytes),
        "sha256": sha256,
        "sha256_short": sha256[:16] if sha256 else "",
    }
    try:
        rendered = template.format(**ctx)
    except Exception:
        rendered = f"{job_name} — Part {ctx['index_pad']}/{ctx['total_pad']}\n{filename} ({ctx['size_human']})"
    return rendered[:1024]
