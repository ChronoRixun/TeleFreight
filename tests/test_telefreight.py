from __future__ import annotations

import asyncio
import os
from pathlib import Path

import pytest

from backend.config import detect_7z_path
from backend.db import (
    Database,
    bitset_count,
    bitset_create,
    bitset_from_hex,
    bitset_get,
    bitset_missing,
    bitset_set,
    bitset_to_hex,
)
from backend.coordinator import UploadCoordinator
from backend.models import CreateJobRequest, TuneJobRequest
from backend.splitter import compute_sha256, natural_sort_key, run_7z_split, scan_source
from backend.telegram_client import TelegramManager


def test_natural_sort_order():
    names = [
        "SkyrimPack.part10.rar",
        "SkyrimPack.part2.rar",
        "SkyrimPack.part1.rar",
        "SkyrimPack.part11.rar",
        "SkyrimPack.part3.rar",
    ]
    assert sorted(names, key=natural_sort_key) == [
        "SkyrimPack.part1.rar",
        "SkyrimPack.part2.rar",
        "SkyrimPack.part3.rar",
        "SkyrimPack.part10.rar",
        "SkyrimPack.part11.rar",
    ]


def test_chunk_bitset_8000_chunks_roundtrip():
    total = 8000  # Telegram Premium 4GB max parts
    buf = bitset_create(total)
    assert len(buf) == 1000  # 1 KB compact storage!
    for idx in (0, 1, 7, 8, 511, 4000, 7999):
        bitset_set(buf, idx)
    assert bitset_count(buf) == 7
    hex_s = bitset_to_hex(buf)
    restored = bitset_from_hex(hex_s, total)
    assert bitset_get(restored, 0) is True
    assert bitset_get(restored, 2) is False
    assert bitset_get(restored, 7999) is True
    missing = bitset_missing(restored, total)
    assert len(missing) == total - 7
    assert 7999 not in missing
    assert 7998 in missing


def test_scan_source_flags_oversize(tmp_path: Path):
    (tmp_path / "pack.7z.002").write_bytes(b"a" * 2048)
    (tmp_path / "pack.7z.001").write_bytes(b"b" * 1024)
    (tmp_path / "pack.7z.010").write_bytes(b"c" * 5000)

    res = scan_source(str(tmp_path), "presplit", split_volume_mb=3900, max_file_bytes=3000)
    assert res["file_count"] == 3
    assert [f["name"] for f in res["files"]] == ["pack.7z.001", "pack.7z.002", "pack.7z.010"]
    assert res["oversize_count"] == 1
    assert res["files"][2]["oversize"] is True


def test_real_7z_volume_split(tmp_path: Path):
    seven_zip = detect_7z_path()
    if not seven_zip:
        pytest.skip("7z.exe not installed")

    src_file = tmp_path / "big_mod.bin"
    # 5.5 MiB of random incompressible bytes -> should produce 3 volumes at 2 MiB each
    src_file.write_bytes(os.urandom(int(5.5 * 1024 * 1024)))
    out_dir = tmp_path / "out"

    volumes = asyncio.run(
        run_7z_split(
            seven_zip_path=seven_zip,
            source_path=str(src_file),
            output_dir=out_dir,
            archive_base_name="TestModPack",
            volume_mb=2,
            compression_level=0,
        )
    )
    assert len(volumes) == 3
    assert [v.name for v in volumes] == [
        "TestModPack.7z.001",
        "TestModPack.7z.002",
        "TestModPack.7z.003",
    ]
    assert volumes[0].stat().st_size == 2 * 1024 * 1024


def test_concurrent_upload_strict_ordered_commit(tmp_path: Path):
    async def _run():
        # Create 5 split files on disk
        src_dir = tmp_path / "mod_parts"
        src_dir.mkdir()
        for i in range(1, 6):
            (src_dir / f"ModPack.7z.{i:03d}").write_bytes(os.urandom(600 * 1024))

        db = Database(tmp_path / "test.db")
        await db.connect()
        tg = TelegramManager()
        coord = UploadCoordinator(db, tg)
        await coord.start()

        try:
            job = await coord.create_job(
                CreateJobRequest(
                    name="OrderedTestPack",
                    mode="presplit",
                    source_path=str(src_dir),
                    target_channel_id="-1009999999999",
                    target_channel_title="Test Mod Channel",
                    workers_per_file=4,
                    parallel_files=3,
                    commit_cooldown_s=0.5,
                    compute_sha256=True,
                    post_manifest=True,
                    dry_run=True,
                )
            )
            # Live-tune mid-run
            await coord.tune_job(job["id"], TuneJobRequest(workers_per_file=6))

            # Wait up to 20s for dry-run completion
            for _ in range(100):
                cur = await db.get_job(job["id"], include_parts=True)
                assert cur is not None
                if cur["status"] in ("completed", "failed"):
                    break
                await asyncio.sleep(0.2)

            final = await db.get_job(job["id"], include_parts=True)
            assert final is not None
            assert final["status"] == "completed", f"Expected completed, got {final['status']}: {final.get('error_message')}"
            assert final["manifest_msg_id"] == 9999

            parts = final["parts"]
            assert len(parts) == 5
            # Verify strict monotonic posting order (Part 1 posted before Part 2 before Part 3 ...)
            posted_times = [p["posted_at"] for p in parts]
            msg_ids = [p["tg_message_id"] for p in parts]
            assert msg_ids == [1001, 1002, 1003, 1004, 1005]
            assert posted_times == sorted(posted_times)
            assert all(p["sha256"] and len(p["sha256"]) == 64 for p in parts)

            # Verify SHA-256 matches actual file
            expected_sha = await compute_sha256(src_dir / "ModPack.7z.001")
            assert parts[0]["sha256"] == expected_sha
        finally:
            await coord.stop()
            await db.close()

    asyncio.run(_run())
