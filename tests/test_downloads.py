"""Download feature tests, using a fake Telegram that serves real bytes for getFile."""
from __future__ import annotations

import asyncio
import hashlib
import os
from pathlib import Path
from types import SimpleNamespace

import pytest
from telethon import errors

from backend import coordinator as coord_mod
from backend.coordinator import UploadCoordinator, _guess_package_name
from backend.db import Database, bitset_create, bitset_set
from backend.downloader import (
    DOWNLOAD_CHUNK,
    PART_SUFFIX,
    download_file_parallel,
    parse_sha256_file,
    safe_filename,
    unique_path,
)
from backend.models import CreateDownloadRequest
from backend.mtproto_pool import SharedFloodGate
from backend.telegram_client import TelegramManager


def rpc(cls):
    try:
        return cls(None)
    except TypeError:
        return cls(None, 0)


class FakeGetFileSender:
    """Serves upload.getFile from in-memory files, keyed by document id."""

    def __init__(self, files: dict[int, bytes], failures: list[BaseException] | None = None,
                 expired_refs: set[bytes] | None = None) -> None:
        self.files = files
        self.failures = list(failures or [])
        self.expired_refs = expired_refs or set()
        self.requested: list[tuple[int, int]] = []  # (doc id, offset)

    async def send(self, req):
        assert req.offset % DOWNLOAD_CHUNK == 0 and req.limit == DOWNLOAD_CHUNK
        assert req.cdn_supported is False
        if req.location.file_reference in self.expired_refs:
            raise rpc(errors.FileReferenceExpiredError)
        if self.failures:
            raise self.failures.pop(0)
        self.requested.append((req.location.id, req.offset))
        await asyncio.sleep(0)
        data = self.files[req.location.id]
        return SimpleNamespace(bytes=data[req.offset:req.offset + req.limit])


class FakePool:
    def __init__(self, sender) -> None:
        self.sender = sender
        self.max_sockets = 16
        self.active_sockets = 0
        self.connected_sockets = 1

    async def acquire(self):
        return self.sender

    async def release(self, sender, broken: bool = False):
        pass

    async def close(self):
        pass


@pytest.fixture(autouse=True)
def fast_retries(monkeypatch):
    real_sleep = asyncio.sleep

    async def no_sleep(_s, *a, **k):
        await real_sleep(0)

    monkeypatch.setattr("backend.downloader.random.uniform", lambda a, b: 0.0)
    monkeypatch.setattr("backend.downloader.asyncio.sleep", no_sleep)


def _events():
    pause, cancel = asyncio.Event(), asyncio.Event()
    pause.set()
    return pause, cancel


# ---------- the chunk downloader ----------

def test_parallel_download_reassembles_file(tmp_path: Path):
    async def _run():
        data = os.urandom(3 * DOWNLOAD_CHUNK + 12345)  # 4 chunks, last one short
        sender = FakeGetFileSender(
            {7: data},
            failures=[rpc(errors.RpcCallFailError), ConnectionError("reset")],
            expired_refs={b"old"},
        )
        loc = {"loc": SimpleNamespace(id=7, file_reference=b"old")}
        refreshes = 0

        async def refresh():
            nonlocal refreshes
            refreshes += 1
            loc["loc"] = SimpleNamespace(id=7, file_reference=b"new")

        got: list[int] = []

        async def on_chunk(i, n):
            got.append(i)

        async def on_flood(s, p):
            pass

        pause, cancel = _events()
        bitset = bitset_create(4)
        out = tmp_path / ("f.bin" + PART_SUFFIX)
        await download_file_parallel(
            pool=FakePool(sender), part_path=out, size=len(data),
            get_location=lambda: loc["loc"], refresh_location=refresh,
            completed_bitset=bitset, total_chunks=4, workers_getter=lambda: 4,
            pause_event=pause, cancel_event=cancel, flood_gate=SharedFloodGate(),
            on_chunk_downloaded=on_chunk, on_flood_wait=on_flood,
        )
        assert out.read_bytes() == data
        assert sorted(got) == [0, 1, 2, 3]
        assert refreshes == 1  # four sockets hit the expiry, one refresh

    asyncio.run(_run())


def test_download_resumes_only_missing_chunks(tmp_path: Path):
    async def _run():
        data = os.urandom(4 * DOWNLOAD_CHUNK)
        sender = FakeGetFileSender({1: data})
        out = tmp_path / ("f.bin" + PART_SUFFIX)
        # Pretend chunks 0 and 2 were downloaded before a restart.
        partial = bytearray(len(data))
        partial[0:DOWNLOAD_CHUNK] = data[0:DOWNLOAD_CHUNK]
        partial[2 * DOWNLOAD_CHUNK:3 * DOWNLOAD_CHUNK] = data[2 * DOWNLOAD_CHUNK:3 * DOWNLOAD_CHUNK]
        out.write_bytes(bytes(partial))
        bitset = bitset_create(4)
        bitset_set(bitset, 0)
        bitset_set(bitset, 2)

        async def noop(*a):
            pass

        pause, cancel = _events()
        await download_file_parallel(
            pool=FakePool(sender), part_path=out, size=len(data),
            get_location=lambda: SimpleNamespace(id=1, file_reference=b"r"), refresh_location=noop,
            completed_bitset=bitset, total_chunks=4, workers_getter=lambda: 4,
            pause_event=pause, cancel_event=cancel, flood_gate=SharedFloodGate(),
            on_chunk_downloaded=noop, on_flood_wait=noop,
        )
        assert sorted(off for _, off in sender.requested) == [DOWNLOAD_CHUNK, 3 * DOWNLOAD_CHUNK]
        assert out.read_bytes() == data

    asyncio.run(_run())


class HangOnceSender(FakeGetFileSender):
    """The first request never gets an answer, like a socket Telegram stopped replying on."""

    def __init__(self, files):
        super().__init__(files)
        self.hung = False

    async def send(self, req):
        if not self.hung:
            self.hung = True
            await asyncio.Event().wait()  # never set
        return await super().send(req)


def test_unanswered_chunk_is_retried(tmp_path: Path, monkeypatch):
    monkeypatch.setattr("backend.downloader.DOWNLOAD_CHUNK_TIMEOUT_S", 0.2)

    async def _run():
        data = os.urandom(2 * DOWNLOAD_CHUNK + 7)
        sender = HangOnceSender({3: data})

        async def noop(*a):
            pass

        pause, cancel = _events()
        out = tmp_path / ("f.bin" + PART_SUFFIX)
        await asyncio.wait_for(download_file_parallel(
            pool=FakePool(sender), part_path=out, size=len(data),
            get_location=lambda: SimpleNamespace(id=3, file_reference=b"r"), refresh_location=noop,
            completed_bitset=bitset_create(3), total_chunks=3, workers_getter=lambda: 2,
            pause_event=pause, cancel_event=cancel, flood_gate=SharedFloodGate(),
            on_chunk_downloaded=noop, on_flood_wait=noop,
        ), timeout=10)
        assert sender.hung
        assert out.read_bytes() == data

    asyncio.run(_run())


def test_stall_notice_reports_and_clears(tmp_path: Path, monkeypatch):
    from backend.coordinator import JobRuntime

    monkeypatch.setattr(coord_mod, "STALL_NOTICE_S", 0.0)

    async def _run():
        db = Database(tmp_path / "s.db")
        await db.connect()
        coord = UploadCoordinator(db, TelegramManager())
        rt = JobRuntime("j1", 8, 2, 3.0)
        rt.phase = "running"
        coord._runtimes["j1"] = rt
        coord._active_job_id = "j1"
        try:
            await coord._check_stall(8)  # stall starts
            await coord._check_stall(8)  # reported
            coord.global_meter.record(5 * 1024 * 1024)
            await coord._check_stall(8)  # data moving again
            msgs = [e["message"] for e in await db.list_events(job_id="j1")]
        finally:
            await db.close()
        assert any("No data from Telegram" in m for m in msgs)
        assert any("flowing again" in m for m in msgs)
        assert sum("No data from Telegram" in m for m in msgs) == 1

    asyncio.run(_run())


# ---------- filename safety and helpers ----------

def test_safe_filename_blocks_paths_and_bad_names():
    assert safe_filename("..\\..\\Windows\\evil.exe", "x") == "evil.exe"
    assert safe_filename("../../etc/passwd", "x") == "passwd"
    assert safe_filename('a:b?c*"d.7z', "x") == "a_b_c__d.7z"
    assert safe_filename("CON.txt", "x") == "_CON.txt"
    assert safe_filename("   ", "file_5") == "file_5"
    assert safe_filename(None, "file_5") == "file_5"


def test_unique_path_keeps_volume_extension(tmp_path: Path):
    (tmp_path / "Pack.7z.001").write_bytes(b"x")
    assert unique_path(tmp_path / "Pack.7z.001").name == "Pack (2).7z.001"
    assert unique_path(tmp_path / "New.7z.001", taken={"new.7z.001"}).name == "New (2).7z.001"
    assert unique_path(tmp_path / "Free.bin").name == "Free.bin"


def test_parse_sha256_and_package_name():
    text = f"{'a' * 64}  Pack.7z.001\n{'B' * 64} *Pack.7z.002\njunk line\n"
    assert parse_sha256_file(text) == {"Pack.7z.001": "a" * 64, "Pack.7z.002": "b" * 64}
    assert _guess_package_name(["Pack.7z.001", "Pack.7z.002", "Pack.sha256"]) == "Pack"
    assert _guess_package_name(["A.7z.001", "B.7z.001"]) == ""


# ---------- whole download jobs through the coordinator ----------

def _fake_message(mid: int, doc_id: int, name: str, data: bytes):
    doc = SimpleNamespace(id=doc_id, access_hash=1, file_reference=b"r", dc_id=4, size=len(data), mime_type="")
    return SimpleNamespace(id=mid, document=doc, file=SimpleNamespace(name=name))


def _signed_in_tg(messages: dict[int, object]) -> TelegramManager:
    tg = TelegramManager()
    me = SimpleNamespace(id=1, premium=True, username="u", first_name="", last_name="", phone="")
    tg.client = SimpleNamespace(is_connected=lambda: True, session=SimpleNamespace(dc_id=2))  # type: ignore[assignment]
    tg._me = me

    async def get_documents(chat, ids):
        return {i: messages[i] for i in ids if i in messages}

    async def refresh_me():
        pass

    tg.get_documents = get_documents  # type: ignore[method-assign]
    tg.refresh_me = refresh_me  # type: ignore[method-assign]
    return tg


async def _run_download_job(tmp_path: Path, files: dict[str, bytes], sums_override: dict[str, str] | None = None,
                            pre_existing: dict[str, bytes] | None = None, sender_cls=None,
                            extract: bool = False, delete_after_extract: bool = False):
    names = list(files)
    blobs = dict(files)
    sums = {n: hashlib.sha256(d).hexdigest() for n, d in files.items()}
    sums.update(sums_override or {})
    blobs["Pack.sha256"] = "".join(f"{h}  {n}\n" for n, h in sums.items()).encode()
    names.append("Pack.sha256")

    messages, served = {}, {}
    for i, n in enumerate(names, start=1):
        messages[100 + i] = _fake_message(100 + i, 900 + i, n, blobs[n])
        served[900 + i] = blobs[n]

    dest = tmp_path / "dl"
    dest.mkdir()
    for n, d in (pre_existing or {}).items():
        (dest / n).write_bytes(d)

    db = Database(tmp_path / "t.db")
    await db.connect()
    coord = UploadCoordinator(db, _signed_in_tg(messages))
    sender = (sender_cls or FakeGetFileSender)(served)
    coord._get_download_pool = lambda dc: FakePool(sender)  # type: ignore[method-assign]
    try:
        job = await coord.create_download_job(CreateDownloadRequest(
            chat_id="-100123", chat_title="Mods", message_ids=list(messages), dest_dir=str(dest),
            workers_per_file=4, parallel_files=2, verify_sha256=True,
            extract=extract, delete_after_extract=delete_after_extract,
        ))
        for _ in range(1500):
            cur = await db.get_job(job["id"], include_parts=True)
            if cur["status"] in ("completed", "failed"):
                break
            await asyncio.sleep(0.02)
        return cur, dest, sender
    finally:
        await coord.stop()
        await db.close()


def test_download_job_saves_and_verifies(tmp_path: Path):
    files = {
        "Pack.7z.001": os.urandom(2 * DOWNLOAD_CHUNK + 5),
        "Pack.7z.002": os.urandom(DOWNLOAD_CHUNK // 3),
    }
    job, dest, _ = asyncio.run(_run_download_job(tmp_path, files))
    assert job["status"] == "completed", job.get("error_message")
    assert job["name"] == "Pack"
    for n, d in files.items():
        assert (dest / n).read_bytes() == d
    assert not list(dest.glob("*" + PART_SUFFIX))
    assert all(p["status"] == "saved" for p in job["parts"])
    assert {p["filename"]: p["sha256"] for p in job["parts"] if p["sha256"]} == {
        n: hashlib.sha256(d).hexdigest() for n, d in files.items()
    }


def test_download_job_flags_checksum_mismatch(tmp_path: Path):
    files = {"Pack.7z.001": os.urandom(DOWNLOAD_CHUNK + 1), "Pack.7z.002": os.urandom(4096)}
    job, dest, _ = asyncio.run(_run_download_job(tmp_path, files, sums_override={"Pack.7z.002": "0" * 64}))
    assert job["status"] == "failed"
    assert "Checksum mismatch" in job["error_message"]
    bad = next(p for p in job["parts"] if p["filename"] == "Pack.7z.002")
    assert bad["status"] == "failed"
    # The corrupt copy is moved aside so Resume downloads it again under the same name.
    assert not (dest / "Pack.7z.002").exists()
    assert (dest / ("Pack.7z.002" + PART_SUFFIX)).exists()
    assert (dest / "Pack.7z.001").exists()


def test_download_job_skips_files_already_on_disk(tmp_path: Path):
    files = {"Pack.7z.001": os.urandom(DOWNLOAD_CHUNK + 1), "Pack.7z.002": os.urandom(5000)}
    job, dest, sender = asyncio.run(_run_download_job(
        tmp_path, files, pre_existing={"Pack.7z.001": files["Pack.7z.001"]}))
    assert job["status"] == "completed", job.get("error_message")
    first_doc_id = 901  # Pack.7z.001
    assert all(doc != first_doc_id for doc, _ in sender.requested)
    assert (dest / "Pack.7z.002").read_bytes() == files["Pack.7z.002"]


def test_lowering_workers_retires_sockets_mid_file(tmp_path: Path):
    class CountingSender(FakeGetFileSender):
        def __init__(self, files):
            super().__init__(files)
            self.in_flight = 0
            self.concurrency_after_lowering: list[int] = []
            self.lowered = False

        async def send(self, req):
            self.in_flight += 1
            if self.lowered:
                self.concurrency_after_lowering.append(self.in_flight)
            try:
                await asyncio.sleep(0)
                await asyncio.sleep(0)
                return await super().send(req)
            finally:
                self.in_flight -= 1

    async def _run():
        data = os.urandom(40 * DOWNLOAD_CHUNK)
        sender = CountingSender({5: data})
        workers = {"n": 8}
        done = 0

        async def on_chunk(i, n):
            nonlocal done
            done += 1
            if done == 4:  # lower the count partway through the file
                workers["n"] = 2
                sender.lowered = True

        async def noop(*a):
            pass

        pause, cancel = _events()
        out = tmp_path / ("f.bin" + PART_SUFFIX)
        await download_file_parallel(
            pool=FakePool(sender), part_path=out, size=len(data),
            get_location=lambda: SimpleNamespace(id=5, file_reference=b"r"), refresh_location=noop,
            completed_bitset=bitset_create(40), total_chunks=40, workers_getter=lambda: workers["n"],
            pause_event=pause, cancel_event=cancel, flood_gate=SharedFloodGate(),
            on_chunk_downloaded=on_chunk, on_flood_wait=noop,
        )
        assert out.read_bytes() == data
        seen = sender.concurrency_after_lowering
        # Sockets already mid-request finish their chunk; after that only 2 stay.
        assert len(seen) > 20
        assert max(seen[-20:]) <= 2, seen

    asyncio.run(_run())


def test_stall_steps_download_down(tmp_path: Path, monkeypatch):
    monkeypatch.setattr("backend.downloader.DOWNLOAD_CHUNK_TIMEOUT_S", 0.2)
    files = {"Pack.7z.001": os.urandom(3 * DOWNLOAD_CHUNK), "Pack.7z.002": os.urandom(DOWNLOAD_CHUNK)}
    job, dest, _ = asyncio.run(_run_download_job(tmp_path, files, sender_cls=HangOnceSender))
    assert job["status"] == "completed", job.get("error_message")
    # Requested 2 files x 4; one stall should drop it to one file at a time first.
    assert job["parallel_files"] == 1
    assert job["workers_per_file"] == 4
    for n, d in files.items():
        assert (dest / n).read_bytes() == d


def test_download_never_overwrites_a_different_file(tmp_path: Path):
    files = {"Pack.7z.001": os.urandom(5000)}
    job, dest, _ = asyncio.run(_run_download_job(
        tmp_path, files, pre_existing={"Pack.7z.001": b"my own different file"}))
    # Same name but different size: the existing file is kept and the download gets a new name.
    assert (dest / "Pack.7z.001").read_bytes() == b"my own different file"
    assert (dest / "Pack (2).7z.001").read_bytes() == files["Pack.7z.001"]
    # The checksum file names the original, so that one can't be matched: not a failure.
    assert job["status"] == "completed", job.get("error_message")


# ---------- step 2: packages and extraction ----------

from backend.config import detect_7z_path  # noqa: E402
from backend.downloader import first_volumes, package_members, package_stem, volumes_of  # noqa: E402
from backend.splitter import run_7z_split  # noqa: E402


def test_package_helpers():
    names = ["Pack.7z.001", "Pack.7z.002", "Pack.7z.010", "Pack.sha256", "Pack_manifest.txt",
             "Other.part1.rar", "Other.part2.rar", "Single.zip", "movie.mkv"]
    assert package_stem("Pack.7z.010") == "Pack"
    assert package_stem("Pack_manifest.txt") == "Pack"
    assert package_stem("movie.mkv") is None
    assert first_volumes(names) == ["Pack.7z.001", "Other.part1.rar", "Single.zip"]
    assert volumes_of("Pack.7z.001", names) == ["Pack.7z.001", "Pack.7z.002", "Pack.7z.010"]
    assert volumes_of("Single.zip", names) == ["Single.zip"]
    files = [{"filename": n} for n in names]
    assert [f["filename"] for f in package_members(files, "Pack")] == [
        "Pack.7z.001", "Pack.7z.002", "Pack.7z.010", "Pack.sha256", "Pack_manifest.txt"]


@pytest.fixture
def seven_zip(monkeypatch):
    path = detect_7z_path()
    if not path:
        pytest.skip("7z.exe not installed")
    monkeypatch.setattr(coord_mod, "load_config", lambda: {"seven_zip_path": path, "max_total_sockets": 16})
    return path


def _make_volumes(tmp_path: Path, seven: str) -> tuple[dict[str, bytes], dict[str, bytes]]:
    """A folder of random files, split by real 7-Zip into 1 MiB volumes.
    Returns ({relative path: original bytes}, {volume name: volume bytes})."""
    src = tmp_path / "src" / "ModPack"
    (src / "textures").mkdir(parents=True)
    originals = {
        "ModPack/readme.txt": b"hello from the pack\n",
        "ModPack/textures/a.dds": os.urandom(1_500_000),
        "ModPack/textures/b.dds": os.urandom(900_000),
    }
    for rel, data in originals.items():
        (tmp_path / "src" / rel).write_bytes(data)
    vols = asyncio.run(run_7z_split(
        seven_zip_path=seven, source_path=str(src), output_dir=tmp_path / "vols",
        archive_base_name="Pack", volume_mb=1, compression_level=0,
    ))
    assert len(vols) >= 3
    return originals, {v.name: v.read_bytes() for v in vols}


def test_download_extract_and_delete_volumes(tmp_path: Path, seven_zip):
    originals, volumes = _make_volumes(tmp_path, seven_zip)
    job, dest, _ = asyncio.run(_run_download_job(
        tmp_path, volumes, extract=True, delete_after_extract=True))
    assert job["status"] == "completed", job.get("error_message")
    for rel, data in originals.items():
        assert (dest / rel).read_bytes() == data
    # Volumes are gone after a clean extract; the checksum file stays.
    assert not list(dest.glob("Pack.7z.*"))
    assert (dest / "Pack.sha256").exists()


def test_extract_keeps_volumes_when_not_asked_to_delete(tmp_path: Path, seven_zip):
    originals, volumes = _make_volumes(tmp_path, seven_zip)
    job, dest, _ = asyncio.run(_run_download_job(tmp_path, volumes, extract=True))
    assert job["status"] == "completed", job.get("error_message")
    assert (dest / "ModPack/readme.txt").read_bytes() == originals["ModPack/readme.txt"]
    assert sorted(p.name for p in dest.glob("Pack.7z.*")) == sorted(volumes)


def test_extract_reports_missing_volume(tmp_path: Path, seven_zip):
    _, volumes = _make_volumes(tmp_path, seven_zip)
    missing = sorted(volumes)[1]  # e.g. Pack.7z.002
    del volumes[missing]
    job, dest, _ = asyncio.run(_run_download_job(
        tmp_path, volumes, extract=True, delete_after_extract=True))
    assert job["status"] == "failed"
    assert "missing" in job["error_message"].lower() or "can't read" in job["error_message"].lower(), job["error_message"]
    # Nothing was deleted when extraction couldn't happen.
    assert sorted(p.name for p in dest.glob("Pack.7z.*")) == sorted(volumes)


def test_extract_never_overwrites_existing_files(tmp_path: Path, seven_zip):
    originals, volumes = _make_volumes(tmp_path, seven_zip)
    # A file the user already has (and edited) where the archive wants to write.
    dest = tmp_path / "dl"
    pre = dest / "ModPack"
    pre.mkdir(parents=True)
    (pre / "readme.txt").write_bytes(b"my edited readme")

    async def _run():
        from backend.splitter import extract_archive
        for name, data in volumes.items():
            (dest / name).write_bytes(data)
        return await extract_archive(seven_zip, dest / "Pack.7z.001", dest)

    assert asyncio.run(_run()) is True
    assert (pre / "readme.txt").read_bytes() == b"my edited readme"
    renamed = [p for p in pre.iterdir() if p.name.startswith("readme") and p.name != "readme.txt"]
    assert len(renamed) == 1 and renamed[0].read_bytes() == originals["ModPack/readme.txt"]


def test_old_database_gets_new_columns(tmp_path: Path):
    import sqlite3

    path = tmp_path / "old.db"
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE jobs (id TEXT PRIMARY KEY, name TEXT NOT NULL, mode TEXT NOT NULL, "
                "source_path TEXT NOT NULL, target_channel_id TEXT NOT NULL, caption_template TEXT NOT NULL, "
                "status TEXT NOT NULL DEFAULT 'queued', created_at REAL NOT NULL, updated_at REAL NOT NULL)")
    con.commit()
    con.close()

    async def _run():
        db = Database(path)
        await db.connect()
        cur = await db.conn.execute("PRAGMA table_info(jobs)")
        cols = {r[1] for r in await cur.fetchall()}
        await db.close()
        return cols

    cols = asyncio.run(_run())
    assert {"extract", "delete_after_extract"} <= cols
