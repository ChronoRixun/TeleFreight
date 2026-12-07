"""Tests for the audit fixes (AUDIT.md bugs 1-6), using fake Telegram objects so the
real-upload code paths run without signing in."""
from __future__ import annotations

import asyncio
import os
from pathlib import Path
from types import SimpleNamespace

import pytest
from telethon import errors

from backend import coordinator as coord_mod
from backend.coordinator import JobRuntime, UploadCoordinator, build_sha256_file
from backend.db import Database, bitset_count, bitset_create
from backend.models import CreateJobRequest
from backend.mtproto_pool import SharedFloodGate, upload_file_parallel
from backend.splitter import check_staging_space, remove_job_staging
from backend.telegram_client import TelegramManager


# ---------- helpers ----------

class FakeClient:
    def __init__(self, premium: bool, send_results: list | None = None) -> None:
        self._me = SimpleNamespace(id=1, premium=premium, username="u", first_name="", last_name="", phone="")
        self.send_results = list(send_results or [])
        self.send_calls = 0
        self.session = SimpleNamespace(dc_id=2)

    def is_connected(self) -> bool:
        return True

    async def get_me(self):
        return self._me

    async def send_file(self, *args, **kwargs):
        self.send_calls += 1
        result = self.send_results.pop(0)
        if isinstance(result, BaseException):
            raise result
        return SimpleNamespace(id=result)


def signed_in_tg(premium: bool, send_results: list | None = None) -> TelegramManager:
    tg = TelegramManager()
    client = FakeClient(premium, send_results)
    tg.client = client  # type: ignore[assignment]
    tg._me = client._me
    return tg


async def make_coord(tmp_path: Path, tg: TelegramManager) -> tuple[UploadCoordinator, Database]:
    db = Database(tmp_path / "t.db")
    await db.connect()
    return UploadCoordinator(db, tg), db


def rpc(cls: type[errors.RPCError]) -> errors.RPCError:
    try:
        return cls(None)
    except TypeError:
        return cls(None, 0)


# ---------- Bug 1: expired uploads are re-uploaded, not stuck ----------

def test_commit_reuploads_on_stale_file_error(tmp_path: Path):
    async def _run():
        tg = signed_in_tg(premium=False, send_results=[rpc(errors.FilePartsInvalidError), 4242])
        coord, db = await make_coord(tmp_path, tg)
        reuploads = 0

        async def reupload():
            nonlocal reuploads
            reuploads += 1
            return "fresh_handle"

        async def on_flood(_s, _p):
            pass

        try:
            msg_id = await coord._commit_part_with_retry(
                job_id="j", part={"part_index": 1, "filename": "a.7z.001"}, input_handle="old",
                target_entity="me", caption="c", dry_run=False, rt=JobRuntime("j", 4, 1, 1.0),
                reupload_fn=reupload, on_flood_wait=on_flood,
            )
        finally:
            await db.close()
        assert msg_id == 4242
        assert reuploads == 1

    asyncio.run(_run())


def test_commit_gives_up_after_bounded_reuploads(tmp_path: Path):
    async def _run():
        tg = signed_in_tg(premium=False, send_results=[rpc(errors.FilePartsInvalidError)] * 5)
        coord, db = await make_coord(tmp_path, tg)

        async def reupload():
            return "fresh_handle"

        async def on_flood(_s, _p):
            pass

        try:
            with pytest.raises(RuntimeError, match="re-uploads"):
                await coord._commit_part_with_retry(
                    job_id="j", part={"part_index": 1, "filename": "a.7z.001"}, input_handle="old",
                    target_entity="me", caption="c", dry_run=False, rt=JobRuntime("j", 4, 1, 1.0),
                    reupload_fn=reupload, on_flood_wait=on_flood,
                )
        finally:
            await db.close()
        assert tg.client.send_calls == 3  # first try + 2 fresh re-uploads

    asyncio.run(_run())


# ---------- Bug 2: a flood burst is one event ----------

def test_flood_burst_counts_once():
    gate = SharedFloodGate()
    results = [gate.trigger(5, "FLOOD_WAIT") for _ in range(16)]
    assert [is_new for _, is_new in results].count(True) == 1
    assert gate.recent_count() == 1
    assert gate.remaining_seconds > 7  # 5s + 3s margin


def test_premium_wait_uses_small_margin():
    gate = SharedFloodGate()
    wait_s, _ = gate.trigger(2, "FLOOD_PREMIUM_WAIT", margin_s=0.5)
    assert wait_s == 2.5


# ---------- Bug 3: volume size vs account tier ----------

def _autosplit_req(src: Path, volume_mb: int, dry_run: bool = False) -> CreateJobRequest:
    return CreateJobRequest(
        name="Pack", mode="autosplit", source_path=str(src), target_channel_id="me",
        split_volume_mb=volume_mb, dry_run=dry_run,
    )


@pytest.fixture
def fake_config(tmp_path: Path, monkeypatch):
    cfg = {"seven_zip_path": "C:/fake/7z.exe", "staging_dir": str(tmp_path / "stage"), "max_total_sockets": 16}
    monkeypatch.setattr(coord_mod, "load_config", lambda: dict(cfg))


def test_real_job_requires_sign_in(tmp_path: Path, fake_config):
    async def _run():
        coord, db = await make_coord(tmp_path, TelegramManager())
        try:
            with pytest.raises(ValueError, match="Sign in"):
                await coord.create_job(_autosplit_req(tmp_path, 1950))
        finally:
            await db.close()

    asyncio.run(_run())


def test_non_premium_rejects_3900_mib_volumes(tmp_path: Path, fake_config):
    async def _run():
        coord, db = await make_coord(tmp_path, signed_in_tg(premium=False))
        try:
            with pytest.raises(ValueError, match="non-Premium limit"):
                await coord.create_job(_autosplit_req(tmp_path, 3900))
        finally:
            await db.close()

    asyncio.run(_run())


def test_premium_lapse_caught_before_upload(tmp_path: Path):
    coord = UploadCoordinator.__new__(UploadCoordinator)
    coord.tg = signed_in_tg(premium=False)
    parts = [
        {"filename": "a.7z.001", "size_bytes": 3900 * 1024 * 1024, "status": "queued"},
        {"filename": "a.7z.002", "size_bytes": 10, "status": "posted"},
    ]
    with pytest.raises(RuntimeError, match="Premium lapsed"):
        coord._check_part_sizes(parts)
    coord.tg = signed_in_tg(premium=True)
    coord._check_part_sizes(parts)  # fine on Premium


# ---------- Bug 4: transient server errors retry ----------

class FakeSender:
    def __init__(self, failures: list[BaseException]) -> None:
        self.failures = failures
        self.sent: list[int] = []

    async def send(self, req):
        if self.failures:
            raise self.failures.pop(0)
        self.sent.append(req.file_part)


class FakePool:
    def __init__(self, sender: FakeSender) -> None:
        self.sender = sender
        self.max_sockets = 4

    async def acquire(self):
        return self.sender

    async def release(self, sender, broken: bool = False):
        pass


def test_chunk_upload_retries_server_errors(tmp_path: Path, monkeypatch):
    monkeypatch.setattr("backend.mtproto_pool.random.uniform", lambda a, b: 0.0)
    monkeypatch.setattr("backend.mtproto_pool.asyncio.sleep", _no_sleep)

    async def _run():
        f = tmp_path / "part.bin"
        f.write_bytes(os.urandom(1024 * 1024 + 5))  # 3 chunks, small-file path
        sender = FakeSender([rpc(errors.RpcCallFailError), rpc(errors.TimedOutError)])
        bitset = bitset_create(3)
        uploaded: list[int] = []

        async def on_chunk(idx, _n):
            uploaded.append(idx)

        async def on_flood(_s, _p):
            pass

        pause, cancel = asyncio.Event(), asyncio.Event()
        pause.set()
        handle = await upload_file_parallel(
            pool=FakePool(sender), file_path=f, file_id=123, completed_bitset=bitset,
            total_chunks=3, workers_getter=lambda: 1, pause_event=pause, cancel_event=cancel,
            flood_gate=SharedFloodGate(), on_chunk_uploaded=on_chunk, on_flood_wait=on_flood,
        )
        assert sorted(uploaded) == [0, 1, 2]
        assert bitset_count(bitset) == 3
        assert handle.parts == 3

    asyncio.run(_run())


_real_sleep = asyncio.sleep


async def _no_sleep(_s, *a, **k):
    await _real_sleep(0)


# ---------- Bug 5: staging cleanup safety + free space ----------

def test_remove_job_staging_only_inside_root(tmp_path: Path):
    root = tmp_path / "staging"
    job_dir = root / "abc123"
    job_dir.mkdir(parents=True)
    (job_dir / "Pack.7z.001").write_bytes(b"x")

    assert remove_job_staging(str(root), root) is False  # never the root itself
    assert remove_job_staging(str(tmp_path), root) is False  # never outside it
    assert root.is_dir()

    src_inside = job_dir / "source"
    src_inside.mkdir()
    assert remove_job_staging(str(job_dir), root, source_path=str(src_inside)) is False  # holds the source
    assert job_dir.is_dir()

    assert remove_job_staging(str(job_dir), root, source_path=str(tmp_path / "elsewhere")) is True
    assert not job_dir.exists()


def test_staging_space_check(tmp_path: Path):
    check_staging_space(tmp_path / "s", source_bytes=1024, margin_bytes=0)
    with pytest.raises(RuntimeError, match="Not enough space"):
        check_staging_space(tmp_path / "s", source_bytes=1 << 62)


# ---------- Pause really pauses 7-Zip and hashing ----------

def _staged_bytes(out_dir: Path) -> int:
    return sum(f.stat().st_size for f in out_dir.glob("*") if f.is_file()) if out_dir.exists() else 0


def test_pause_suspends_7z_split(tmp_path: Path):
    from backend.config import detect_7z_path
    from backend.splitter import run_7z_split

    seven_zip = detect_7z_path()
    if not seven_zip:
        pytest.skip("7z.exe not installed")

    async def _run():
        src = tmp_path / "big.bin"
        src.write_bytes(os.urandom(96 * 1024 * 1024))  # incompressible, so -mx=5 is slow
        out_dir = tmp_path / "out"
        pause, cancel = asyncio.Event(), asyncio.Event()
        pause.set()
        task = asyncio.create_task(run_7z_split(
            seven_zip_path=seven_zip, source_path=str(src), output_dir=out_dir,
            archive_base_name="P", volume_mb=16, compression_level=5,
            cancel_event=cancel, pause_event=pause,
        ))
        # Let 7-Zip get going, then pause.
        for _ in range(100):
            await asyncio.sleep(0.05)
            if _staged_bytes(out_dir) > 0:
                break
        pause.clear()
        await asyncio.sleep(0.8)  # give the loop time to suspend it
        before = _staged_bytes(out_dir)
        await asyncio.sleep(1.5)
        after = _staged_bytes(out_dir)
        assert not task.done(), "split finished before it could be paused; make the input bigger"
        assert after == before, f"7-Zip kept writing while paused ({before} -> {after})"
        pause.set()
        volumes = await asyncio.wait_for(task, timeout=120)
        assert len(volumes) >= 6

    asyncio.run(_run())


def test_pause_holds_sha256(tmp_path: Path):
    from backend.splitter import compute_sha256

    async def _run():
        f = tmp_path / "x.bin"
        f.write_bytes(os.urandom(8 * 1024 * 1024))
        pause = asyncio.Event()  # starts paused
        task = asyncio.create_task(compute_sha256(f, None, pause))
        await asyncio.sleep(0.6)
        assert not task.done()
        pause.set()
        assert len(await asyncio.wait_for(task, timeout=10)) == 64

    asyncio.run(_run())


# ---------- Live-tuning parallel files down takes effect ----------

def test_tuning_parallel_files_down_is_respected(tmp_path: Path):
    from backend.models import TuneJobRequest

    async def _run():
        src_dir = tmp_path / "parts"
        src_dir.mkdir()
        for i in range(1, 7):
            (src_dir / f"P.7z.{i:03d}").write_bytes(os.urandom(64 * 1024))

        coord, db = await make_coord(tmp_path, TelegramManager())
        await coord.start()
        active = 0
        tuned = False
        violations: list[int] = []
        orig = coord._simulate_upload

        async def tracked(**kw):
            nonlocal active
            if tuned and active >= 1:
                violations.append(active)  # a new part started while another was running
            active += 1
            try:
                # Make parts 2 and 3 slow, so part 1's worker finishes first. That's the
                # case that used to keep 3 files going after tuning down to 1.
                if kw["part"]["part_index"] in (2, 3):
                    await asyncio.sleep(1.5)
                return await orig(**kw)
            finally:
                active -= 1

        coord._simulate_upload = tracked  # type: ignore[method-assign]
        try:
            job = await coord.create_job(CreateJobRequest(
                name="Tune", mode="presplit", source_path=str(src_dir), target_channel_id="me",
                parallel_files=3, workers_per_file=2, commit_cooldown_s=0.5,
                post_manifest=False, dry_run=True,
            ))
            for _ in range(100):
                if active >= 3:
                    break
                await asyncio.sleep(0.02)
            assert active == 3
            await coord.tune_job(job["id"], TuneJobRequest(parallel_files=1))
            tuned = True

            for _ in range(300):
                cur = await db.get_job(job["id"], include_parts=False)
                if cur["status"] in ("completed", "failed"):
                    break
                await asyncio.sleep(0.05)
            assert cur["status"] == "completed", cur.get("error_message")
            assert violations == [], f"new parts started with {violations} already uploading"
        finally:
            await coord.stop()
            await db.close()

    asyncio.run(_run())


# ---------- Bug 6: full checksum file ----------

def test_sha256_file_format():
    parts = [
        {"filename": "Pack.7z.001", "sha256": "a" * 64},
        {"filename": "Pack.7z.002", "sha256": "b" * 64},
    ]
    assert build_sha256_file(parts) == f"{'a' * 64}  Pack.7z.001\n{'b' * 64}  Pack.7z.002\n"
    assert build_sha256_file([{"filename": "x", "sha256": None}]) == ""
