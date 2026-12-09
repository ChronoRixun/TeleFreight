from __future__ import annotations

import asyncio
import glob
import hashlib
import math
import os
import re
import shutil
import time
from pathlib import Path
from typing import Any, Callable, Awaitable

from .config import CHUNK_SIZE, detect_7z_path

_NAT_RE = re.compile(r"(\d+)")
_PCT_RE = re.compile(r"(\d{1,3})%")


def natural_sort_key(text: str) -> list[Any]:
    """Natural alphanumeric key so part2 sorts before part10 and .001 before .002."""
    return [int(tok) if tok.isdigit() else tok.lower() for tok in _NAT_RE.split(text)]


def human_bytes(num: int | float) -> str:
    n = float(num)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(n) < 1024.0 or unit == "TiB":
            if unit == "B":
                return f"{int(n)} B"
            return f"{n:.2f} {unit}"
        n /= 1024.0
    return f"{n:.2f} TiB"


def calc_total_chunks(size_bytes: int, chunk_size: int = CHUNK_SIZE) -> int:
    if size_bytes <= 0:
        return 1
    return math.ceil(size_bytes / chunk_size)


def scan_source(
    path_str: str,
    mode: str,
    split_volume_mb: int,
    max_file_bytes: int,
    include_extensions: list[str] | None = None,
) -> dict[str, Any]:
    """Inspect a local file or folder and return upload readiness metadata."""
    p = Path(path_str)
    if not p.exists():
        raise FileNotFoundError(f"Path does not exist: {path_str}")

    ext_filter = (
        {e.lower() if e.startswith(".") else f".{e.lower()}" for e in include_extensions if e.strip()}
        if include_extensions
        else None
    )

    if mode == "presplit":
        raw_files: list[Path] = []
        if p.is_file():
            raw_files = [p]
        else:
            for entry in p.iterdir():
                if entry.is_file() and not entry.name.startswith("."):
                    if ext_filter is not None and entry.suffix.lower() not in ext_filter:
                        continue
                    raw_files.append(entry)
        raw_files.sort(key=lambda f: natural_sort_key(f.name))
        files = []
        oversize_count = 0
        total_bytes = 0
        for idx, f in enumerate(raw_files, start=1):
            st = f.stat()
            size = st.st_size
            total_bytes += size
            oversize = size > max_file_bytes
            if oversize:
                oversize_count += 1
            files.append(
                {
                    "index": idx,
                    "path": str(f),
                    "name": f.name,
                    "size_bytes": size,
                    "size_human": human_bytes(size),
                    "chunks": calc_total_chunks(size),
                    "oversize": oversize,
                }
            )
        return {
            "mode": "presplit",
            "source_path": str(p),
            "suggested_name": p.stem if p.is_file() else p.name,
            "file_count": len(files),
            "total_bytes": total_bytes,
            "total_human": human_bytes(total_bytes),
            "oversize_count": oversize_count,
            "max_file_bytes": max_file_bytes,
            "max_file_human": human_bytes(max_file_bytes),
            "files": files,
        }

    # autosplit mode
    total_bytes = 0
    file_count = 0
    if p.is_file():
        total_bytes = p.stat().st_size
        file_count = 1
    else:
        for root, _, filenames in os.walk(p):
            for fn in filenames:
                fp = Path(root) / fn
                try:
                    total_bytes += fp.stat().st_size
                    file_count += 1
                except OSError:
                    pass

    vol_bytes = split_volume_mb * 1024 * 1024
    estimated_parts = max(1, math.ceil(total_bytes / vol_bytes)) if total_bytes > 0 else 1
    seven_zip = detect_7z_path()

    return {
        "mode": "autosplit",
        "source_path": str(p),
        "suggested_name": p.stem if p.is_file() else p.name,
        "file_count": file_count,
        "total_bytes": total_bytes,
        "total_human": human_bytes(total_bytes),
        "split_volume_mb": split_volume_mb,
        "estimated_parts": estimated_parts,
        "seven_zip_available": bool(seven_zip),
        "seven_zip_path": seven_zip or "",
        "oversize_count": 0,
        "max_file_bytes": max_file_bytes,
        "max_file_human": human_bytes(max_file_bytes),
        "files": [],
    }


def _sanitize_archive_name(name: str) -> str:
    cleaned = re.sub(r'[<>:"/\\|?*]+', "_", name).strip(" .")
    return cleaned or "modpack"


def set_process_suspended(pid: int, suspend: bool) -> bool:
    """Freeze or unfreeze a whole process (all its threads). Returns True on success.

    Windows has no SIGSTOP, so this uses ntdll's NtSuspendProcess/NtResumeProcess,
    which is what Task Manager / Process Explorer use for "Suspend".
    """
    if os.name != "nt":
        import signal
        try:
            os.kill(pid, signal.SIGSTOP if suspend else signal.SIGCONT)
            return True
        except OSError:
            return False

    import ctypes
    from ctypes import wintypes

    PROCESS_SUSPEND_RESUME = 0x0800
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    ntdll = ctypes.WinDLL("ntdll")
    kernel32.OpenProcess.restype = wintypes.HANDLE
    kernel32.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
    kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
    fn = ntdll.NtSuspendProcess if suspend else ntdll.NtResumeProcess
    fn.argtypes = (wintypes.HANDLE,)
    fn.restype = ctypes.c_long

    handle = kernel32.OpenProcess(PROCESS_SUSPEND_RESUME, False, pid)
    if not handle:
        return False
    try:
        return fn(handle) == 0
    finally:
        kernel32.CloseHandle(handle)


async def run_7z(
    cmd: list[str],
    cancel_event: asyncio.Event | None = None,
    pause_event: asyncio.Event | None = None,
    on_progress: Callable[[int, str], Awaitable[None]] | None = None,
) -> tuple[int, str]:
    """Run a 7-Zip command, reporting `-bsp1` progress. Returns (exit code, stderr).

    Clearing `pause_event` suspends the 7-Zip process until it's set again; setting
    `cancel_event` stops it. 7-Zip is never left running (or frozen) if we leave early.
    stdin is closed, so a password prompt fails at once instead of waiting forever.
    """
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )

    last_pct = -1
    stderr_chunks: list[bytes] = []
    suspended = False

    async def read_stderr() -> None:
        assert proc.stderr is not None
        while True:
            chunk = await proc.stderr.read(4096)
            if not chunk:
                break
            stderr_chunks.append(chunk)

    stderr_task = asyncio.create_task(read_stderr())

    try:
        assert proc.stdout is not None
        buf = b""
        while True:
            if cancel_event and cancel_event.is_set():
                if suspended:
                    set_process_suspended(proc.pid, False)
                    suspended = False
                proc.terminate()
                await proc.wait()
                raise asyncio.CancelledError("7-Zip cancelled by user")

            if pause_event is not None and proc.returncode is None:
                want_paused = not pause_event.is_set()
                if want_paused != suspended and set_process_suspended(proc.pid, want_paused):
                    suspended = want_paused
                if suspended:
                    await asyncio.sleep(0.25)
                    continue

            try:
                chunk = await asyncio.wait_for(proc.stdout.read(512), timeout=0.4)
            except asyncio.TimeoutError:
                if proc.returncode is not None:
                    break
                continue

            if not chunk:
                break
            buf += chunk
            # 7z uses \r for in-place progress updates
            parts_lines = re.split(rb"[\r\n]+", buf)
            buf = parts_lines[-1]
            for line_b in parts_lines[:-1]:
                line = line_b.decode("utf-8", errors="replace").strip()
                m = _PCT_RE.search(line)
                if m:
                    pct = min(100, int(m.group(1)))
                    if pct != last_pct:
                        last_pct = pct
                        if on_progress:
                            await on_progress(pct, line)

        rc = await proc.wait()
        await stderr_task
        return rc, b"".join(stderr_chunks).decode("utf-8", errors="replace").strip()
    finally:
        # If we're leaving early (task cancelled by delete/shutdown, or an error),
        # don't leave 7-Zip running (or frozen) and writing to disk.
        if suspended and proc.returncode is None:
            set_process_suspended(proc.pid, False)
        if proc.returncode is None:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            try:
                await asyncio.wait_for(proc.wait(), timeout=10)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                pass
        if not stderr_task.done():
            stderr_task.cancel()


def _explain_7z_error(err: str) -> str:
    low = err.lower()
    if "wrong password" in low or "encrypted" in low or "enter password" in low:
        return "the archive is password-protected (TeleFreight can't extract those; use 7-Zip directly)"
    if "missing volume" in low or "unexpected end of archive" in low or "can not open the file as archive" in low:
        return "part of the archive is missing or incomplete; make sure every volume was downloaded"
    return err or "unknown error"


async def archive_unpacked_size(seven_zip_path: str, archive: Path) -> int:
    """Total size of the files inside an archive, from `7z l`. This also proves 7-Zip
    can open it: a missing volume or a password fails here, before extraction starts."""
    proc = await asyncio.create_subprocess_exec(
        seven_zip_path, "l", "-slt", "-ba", str(archive),
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    out, err = await proc.communicate()
    if proc.returncode != 0:
        raise RuntimeError(
            f"7-Zip can't read {archive.name}: "
            + _explain_7z_error(err.decode("utf-8", "replace").strip() or out.decode("utf-8", "replace")[-500:])
        )
    total = 0
    for line in out.decode("utf-8", "replace").splitlines():
        if line.startswith("Size = "):
            try:
                total += int(line[7:].strip())
            except ValueError:
                pass
    return total


async def extract_archive(
    seven_zip_path: str,
    archive: Path,
    output_dir: Path,
    cancel_event: asyncio.Event | None = None,
    pause_event: asyncio.Event | None = None,
    on_progress: Callable[[int, str], Awaitable[None]] | None = None,
) -> bool:
    """Extract `archive` (a single archive or the first volume of a split one) into
    `output_dir`. Files already there are never overwritten: clashing extracted files
    get a new name (-aou). Returns True for a clean extract, False if 7-Zip finished
    with warnings (exit code 1). Raises on errors."""
    if not seven_zip_path or not Path(seven_zip_path).is_file():
        raise FileNotFoundError("7-Zip executable not found. Configure 7z.exe in Settings or install 7-Zip.")
    output_dir.mkdir(parents=True, exist_ok=True)
    cmd = [seven_zip_path, "x", str(archive), f"-o{output_dir}", "-aou", "-bsp1", "-y"]
    rc, err = await run_7z(cmd, cancel_event=cancel_event, pause_event=pause_event, on_progress=on_progress)
    if rc >= 2:
        raise RuntimeError(f"7-Zip couldn't extract {archive.name}: {_explain_7z_error(err)}")
    return rc == 0


async def run_7z_split(
    seven_zip_path: str,
    source_path: str,
    output_dir: Path,
    archive_base_name: str,
    volume_mb: int,
    compression_level: int = 0,
    cancel_event: asyncio.Event | None = None,
    on_progress: Callable[[int, str], Awaitable[None]] | None = None,
    pause_event: asyncio.Event | None = None,
) -> list[Path]:
    """Split a file or directory into Telegram-safe 7z volumes.

    When `pause_event` is cleared, the 7-Zip process is suspended until it is set again.
    """
    if not seven_zip_path or not Path(seven_zip_path).is_file():
        raise FileNotFoundError(
            "7-Zip executable not found. Configure 7z.exe path in Settings or install 7-Zip."
        )

    output_dir.mkdir(parents=True, exist_ok=True)
    safe_base = _sanitize_archive_name(archive_base_name)
    out_archive = output_dir / f"{safe_base}.7z"

    # Remove any previous partial staging volumes for clean re-split
    # glob.escape: a name like "Pack [v2]" would otherwise be read as a character class
    for old in output_dir.glob(f"{glob.escape(safe_base)}.7z*"):
        try:
            old.unlink()
        except OSError:
            pass

    cmd = [
        seven_zip_path,
        "a",
        "-t7z",
        f"-mx={compression_level}",
        f"-v{volume_mb}m",
        "-bsp1",
        "-y",
        str(out_archive),
        str(source_path),
    ]

    rc, err = await run_7z(cmd, cancel_event=cancel_event, pause_event=pause_event, on_progress=on_progress)
    if rc != 0:
        raise RuntimeError(f"7z exited with code {rc}: {err or 'unknown error'}")

    # Collect produced volume files (.7z.001, .7z.002, ... or single .7z)
    volumes = sorted(
        [f for f in output_dir.iterdir() if f.is_file() and f.name.startswith(f"{safe_base}.7z")],
        key=lambda f: natural_sort_key(f.name),
    )
    if not volumes:
        raise RuntimeError(f"7z finished without producing any volumes in {output_dir}")
    return volumes


def check_staging_space(stage_dir: Path, source_bytes: int, margin_bytes: int = 2 * 1024**3) -> None:
    """Fail early if the staging drive can't hold a full copy of the source.

    Uses -mx=0 sizing (archive ~= source); compression only helps. Volumes already
    in the folder are counted as free, since a re-split deletes them first.
    """
    stage_dir.mkdir(parents=True, exist_ok=True)
    free = shutil.disk_usage(stage_dir).free
    existing = sum(f.stat().st_size for f in stage_dir.iterdir() if f.is_file())
    needed = source_bytes + margin_bytes
    if free + existing < needed:
        raise RuntimeError(
            f"Not enough space to stage the split: need about {human_bytes(needed)} on "
            f"{stage_dir.anchor or stage_dir}, only {human_bytes(free + existing)} available. "
            f"Free some space or point the staging folder (Settings) at another drive."
        )


def remove_job_staging(staging_path: str | None, staging_root: Path, source_path: str | None = None) -> bool:
    """Delete a job's staging folder, but only if it sits strictly inside the staging root
    and isn't (or doesn't contain) the source. Returns True if something was removed."""
    if not staging_path:
        return False
    try:
        target = Path(staging_path).resolve()
        root = staging_root.resolve()
    except OSError:
        return False
    if target == root or root not in target.parents:
        return False
    if source_path:
        try:
            src = Path(source_path).resolve()
            if src == target or target in src.parents:
                return False
        except OSError:
            return False
    if not target.is_dir():
        return False
    shutil.rmtree(target, ignore_errors=True)
    return True


def _sha256_sync(
    file_path: Path,
    cancel_event: asyncio.Event | None = None,
    pause_event: asyncio.Event | None = None,
) -> str:
    # Runs in a worker thread; it only reads the events' flags, which is safe.
    h = hashlib.sha256()
    with open(file_path, "rb") as fh:
        while True:
            while pause_event is not None and not pause_event.is_set():
                if cancel_event and cancel_event.is_set():
                    break
                time.sleep(0.25)
            if cancel_event and cancel_event.is_set():
                raise asyncio.CancelledError("SHA-256 cancelled")
            block = fh.read(4 * 1024 * 1024)
            if not block:
                break
            h.update(block)
    return h.hexdigest()


async def compute_sha256(
    file_path: Path,
    cancel_event: asyncio.Event | None = None,
    pause_event: asyncio.Event | None = None,
) -> str:
    return await asyncio.to_thread(_sha256_sync, file_path, cancel_event, pause_event)
