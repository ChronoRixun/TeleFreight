"""Parallel, resumable downloads of Telegram documents over several MTProto sockets.

The mirror image of upload_file_parallel: the file is fetched in 1 MiB chunks
(upload.getFile), several sockets fetch different chunks at once, and each chunk is
written straight to its offset in a `<name>.tfpart` file. A bitset of finished chunks
(stored in the DB) lets a stopped download pick up where it left off.
"""
from __future__ import annotations

import asyncio
import logging
import os
import random
import re
from pathlib import Path
from typing import Any, Awaitable, Callable

from telethon import errors
from telethon.tl.functions.upload import GetFileRequest
from telethon.tl.types import InputDocumentFileLocation

from .db import bitset_missing, bitset_set
from .mtproto_pool import (
    TRANSIENT_RPC_ERRORS,
    MTProtoUploadPool,
    SharedFloodGate,
)

# 1 MiB is the largest chunk upload.getFile allows. With offsets at multiples of
# 1 MiB, every request meets Telegram's alignment rules (offset divisible by the
# limit, and no request crossing a 1 MiB boundary).
DOWNLOAD_CHUNK = 1024 * 1024
PART_SUFFIX = ".tfpart"

# A 1 MiB chunk normally arrives in well under a few seconds. If a request has had
# no answer for this long, drop that socket and ask again on a fresh one, rather
# than waiting out the generic 2-minute timeout used for uploads.
DOWNLOAD_CHUNK_TIMEOUT_S = 30.0

log = logging.getLogger("telefreight.download")

_INVALID_NAME_CHARS = re.compile(r'[<>:"/\\|?*\x00-\x1f]')
_RESERVED_NAMES = {
    "CON", "PRN", "AUX", "NUL",
    *(f"COM{i}" for i in range(1, 10)),
    *(f"LPT{i}" for i in range(1, 10)),
}


# Names of the files that make up a package: split/multi-volume archive parts, a
# single archive, and the checksum/manifest files TeleFreight posts with them.
_PACKAGE_SUFFIX = re.compile(
    r"(?:"
    r"\.(?:7z|zip|rar)\.\d{2,4}"      # Pack.7z.001, Pack.zip.002
    r"|\.part\d+\.rar"                 # Pack.part01.rar
    r"|\.(?:7z|zip|rar)"               # Pack.7z (single volume)
    r"|\.sha256(?:sum)?"               # Pack.sha256
    r"|_manifest\.txt"                 # Pack_manifest.txt
    r")$",
    re.IGNORECASE,
)


def package_stem(filename: str) -> str | None:
    """'Pack.7z.001' -> 'Pack'. None if the name isn't an archive part or package file."""
    stem, n = _PACKAGE_SUFFIX.subn("", filename or "")
    return stem if n and stem else None


def package_members(files: list[dict[str, Any]], stem: str) -> list[dict[str, Any]]:
    """The files (dicts with a 'filename') that belong to the package `stem`."""
    return [f for f in files if package_stem(f["filename"]) == stem]


_FIRST_VOLUME = re.compile(
    r"(?:\.(?:7z|zip|rar)\.0*1|\.part0*1\.rar|\.(?:7z|zip|rar))$", re.IGNORECASE
)
_LATER_VOLUME = re.compile(r"(?:\.(?:7z|zip|rar)\.\d+|\.part\d+\.rar)$", re.IGNORECASE)


def first_volumes(filenames: list[str]) -> list[str]:
    """The files to hand to 7-Zip to extract: the first volume of each split archive
    ('.7z.001', '.part1.rar') and any single archive ('.7z', '.zip', '.rar')."""
    out = []
    for name in filenames:
        if not _FIRST_VOLUME.search(name):
            continue
        # A plain '.rar' that's really volume 1 of '.partN.rar' is matched above;
        # skip later volumes that happen to end in .rar ('Pack.part2.rar').
        if name.lower().endswith(".rar") and re.search(r"\.part\d+\.rar$", name, re.IGNORECASE) \
                and not re.search(r"\.part0*1\.rar$", name, re.IGNORECASE):
            continue
        out.append(name)
    return out


def volumes_of(first: str, filenames: list[str]) -> list[str]:
    """All volume files of the archive whose first volume is `first`."""
    stem = package_stem(first)
    return [n for n in filenames if package_stem(n) == stem and (_LATER_VOLUME.search(n) or n == first)]


def download_chunks(size: int) -> int:
    return max(1, -(-size // DOWNLOAD_CHUNK))


def safe_filename(name: str | None, fallback: str) -> str:
    """Turn a filename from a Telegram message into one that's safe to write.

    The name comes from whoever posted the file, so it's untrusted: drop any
    directory parts (no `..\\..\\evil.exe`), replace characters Windows forbids,
    and avoid reserved device names like CON or NUL.
    """
    raw = (name or "").replace("\\", "/").split("/")[-1]
    cleaned = _INVALID_NAME_CHARS.sub("_", raw).strip(" .")
    if not cleaned:
        cleaned = fallback
    stem = cleaned.split(".")[0].upper()
    if stem in _RESERVED_NAMES:
        cleaned = f"_{cleaned}"
    return cleaned[:200]


def unique_path(path: Path, taken: set[str] | None = None) -> Path:
    """`path`, or `name (2).ext`, `name (3).ext`… if that name is already used on disk
    (or in `taken`, names already claimed by this job)."""
    taken = taken or set()

    def free(p: Path) -> bool:
        return not p.exists() and not Path(str(p) + PART_SUFFIX).exists() and p.name.lower() not in taken

    if free(path):
        return path
    name = path.name
    # Keep multi-part extensions together: "Pack.7z.001" -> "Pack (2).7z.001"
    m = re.match(r"^(.*?)((?:\.[A-Za-z0-9]{1,5}){0,2})$", name)
    stem, ext = (m.group(1), m.group(2)) if m and m.group(1) else (name, "")
    for n in range(2, 10_000):
        candidate = path.with_name(f"{stem} ({n}){ext}")
        if free(candidate):
            return candidate
    raise RuntimeError(f"Could not find a free name for {path}")


def parse_sha256_file(text: str) -> dict[str, str]:
    """Parse `sha256sum` output ('<hex>  name' or '<hex> *name') into {name: hex}."""
    out: dict[str, str] = {}
    for line in text.splitlines():
        m = re.match(r"^\s*([0-9a-fA-F]{64})\s+\*?(.+?)\s*$", line)
        if m:
            out[m.group(2)] = m.group(1).lower()
    return out


def document_location(doc: Any) -> InputDocumentFileLocation:
    return InputDocumentFileLocation(
        id=doc.id,
        access_hash=doc.access_hash,
        file_reference=doc.file_reference,
        thumb_size="",
    )


def _prepare_file(path: Path, size: int) -> None:
    """Create the .tfpart file (or keep an existing one) at its full size."""
    mode = "r+b" if path.exists() else "w+b"
    with open(path, mode) as fh:
        fh.seek(0, os.SEEK_END)
        if fh.tell() != size:
            fh.truncate(size)


def _write_at(path: Path, offset: int, data: bytes) -> None:
    with open(path, "r+b") as fh:
        fh.seek(offset)
        fh.write(data)


async def download_file_parallel(
    pool: MTProtoUploadPool,
    part_path: Path,
    size: int,
    get_location: Callable[[], Any],
    refresh_location: Callable[[], Awaitable[None]],
    completed_bitset: bytearray,
    total_chunks: int,
    workers_getter: Callable[[], int],
    pause_event: asyncio.Event,
    cancel_event: asyncio.Event,
    flood_gate: SharedFloodGate,
    on_chunk_downloaded: Callable[[int, int], Awaitable[None]],
    on_flood_wait: Callable[[int, bool], Awaitable[None]],
    on_stall: Callable[[], Awaitable[None]] | None = None,
) -> None:
    """Download the missing chunks of one file into `part_path` using N sockets.

    `get_location()` returns the current InputDocumentFileLocation. Its file_reference
    expires after a while; on FILE_REFERENCE_EXPIRED, `refresh_location()` is awaited
    (it should re-read the message) and the chunk is retried.

    `workers_getter()` is re-read before every chunk: lowering it mid-file retires the
    extra sockets once their current chunk is done. `on_stall()` is awaited when a
    request gets no reply in time, so the caller can lower the worker count. (Telegram
    stops answering, with no error, when an account downloads faster than it allows.)
    """
    await asyncio.to_thread(_prepare_file, part_path, size)

    missing = bitset_missing(completed_bitset, total_chunks)
    if not missing:
        return

    queue: asyncio.Queue[int] = asyncio.Queue()
    for idx in missing:
        queue.put_nowait(idx)

    worker_count = max(1, min(workers_getter(), len(missing), pool.max_sockets))
    errors_caught: list[BaseException] = []
    fatal_event = asyncio.Event()
    refresh_lock = asyncio.Lock()

    async def refresh_once(stale_ref: bytes) -> None:
        # Many sockets hit the expiry at once; only the first one re-reads the message.
        async with refresh_lock:
            if get_location().file_reference == stale_ref:
                await refresh_location()

    async def worker_loop(worker_idx: int) -> None:
        while not fatal_event.is_set():
            if cancel_event.is_set():
                return
            if worker_idx >= max(1, workers_getter()):
                return  # worker count was lowered: retire this socket (worker 0 always stays)
            await pause_event.wait()
            await flood_gate.wait_if_needed(cancel_event)

            try:
                chunk_idx = queue.get_nowait()
            except asyncio.QueueEmpty:
                return

            offset = chunk_idx * DOWNLOAD_CHUNK
            expected = min(DOWNLOAD_CHUNK, size - offset)
            attempt = 0
            ref_refreshes = 0
            data: bytes | None = None

            while attempt < 8 and not fatal_event.is_set():
                if cancel_event.is_set():
                    return
                await pause_event.wait()
                await flood_gate.wait_if_needed(cancel_event)

                location = get_location()
                req = GetFileRequest(
                    location=location,
                    offset=offset,
                    limit=DOWNLOAD_CHUNK,
                    precise=False,
                    # Without CDN support, Telegram serves the file directly instead
                    # of redirecting popular files to its CDN (which works differently).
                    cdn_supported=False,
                )
                sender = await pool.acquire()
                broken = False
                try:
                    result = await asyncio.wait_for(sender.send(req), timeout=DOWNLOAD_CHUNK_TIMEOUT_S)
                    chunk = getattr(result, "bytes", None)
                    if chunk is None:
                        raise RuntimeError(f"Unexpected reply to getFile: {type(result).__name__}")
                    if len(chunk) != expected:
                        # Short read: treat like a transient error and ask again.
                        attempt += 1
                        log.warning("%s: chunk %d returned %d bytes, expected %d", part_path.name, chunk_idx, len(chunk), expected)
                        await asyncio.sleep(min(2.0 * attempt, 10.0) + random.uniform(0.1, 0.5))
                        continue
                    data = chunk
                    break
                except errors.FloodPremiumWaitError as exc:
                    await on_flood_wait(exc.seconds, True)
                    await flood_gate.wait_if_needed(cancel_event)
                except errors.FloodWaitError as exc:
                    await on_flood_wait(exc.seconds, False)
                    await flood_gate.wait_if_needed(cancel_event)
                except errors.FileReferenceExpiredError:
                    log.info("%s: file reference expired; refreshing", part_path.name)
                    ref_refreshes += 1
                    if ref_refreshes > 3:
                        errors_caught.append(RuntimeError(
                            "Telegram keeps rejecting this file's reference; the message may have been edited or deleted."
                        ))
                        fatal_event.set()
                        break
                    await refresh_once(location.file_reference)
                except (ConnectionError, TimeoutError, OSError, asyncio.TimeoutError,
                        errors.InvalidBufferError, errors.SecurityError) as exc:
                    broken = True
                    attempt += 1
                    log.warning(
                        "%s: chunk %d attempt %d: %s; reconnecting this socket",
                        part_path.name, chunk_idx, attempt,
                        "no reply in %.0fs" % DOWNLOAD_CHUNK_TIMEOUT_S
                        if isinstance(exc, (asyncio.TimeoutError, TimeoutError)) else repr(exc),
                    )
                    if on_stall is not None and isinstance(exc, (asyncio.TimeoutError, TimeoutError)):
                        await on_stall()
                    await asyncio.sleep(min(2.0 * attempt, 10.0) + random.uniform(0.1, 0.5))
                except TRANSIENT_RPC_ERRORS as exc:
                    attempt += 1
                    log.warning("%s: chunk %d attempt %d: server error %r", part_path.name, chunk_idx, attempt, exc)
                    await asyncio.sleep(min(2.0 * attempt, 10.0) + random.uniform(0.1, 0.5))
                except Exception as exc:
                    broken = isinstance(exc, (ConnectionError, OSError))
                    errors_caught.append(exc)
                    fatal_event.set()
                    break
                finally:
                    await pool.release(sender, broken=broken)

            if data is not None:
                await asyncio.to_thread(_write_at, part_path, offset, data)
                bitset_set(completed_bitset, chunk_idx)
                await on_chunk_downloaded(chunk_idx, len(data))
            elif not fatal_event.is_set() and not cancel_event.is_set():
                errors_caught.append(
                    RuntimeError(f"Chunk {chunk_idx}/{total_chunks} failed after {attempt} retries")
                )
                fatal_event.set()

    tasks = [asyncio.create_task(worker_loop(i)) for i in range(worker_count)]
    try:
        await asyncio.gather(*tasks)
    finally:
        for t in tasks:
            if not t.done():
                t.cancel()

    if cancel_event.is_set():
        raise asyncio.CancelledError("File download cancelled")
    if errors_caught:
        raise errors_caught[0]
    if bitset_missing(completed_bitset, total_chunks):
        raise RuntimeError("Download stopped with chunks still missing")
