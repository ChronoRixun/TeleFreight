from __future__ import annotations

import asyncio
import hashlib
import logging
import random
import time
from pathlib import Path
from typing import Any, Awaitable, Callable  # noqa: F401

from telethon import TelegramClient, errors, functions
from telethon.network import MTProtoSender
from telethon.tl.alltlobjects import LAYER
from telethon.tl.functions.upload import SaveBigFilePartRequest, SaveFilePartRequest
from telethon.tl.types import InputFile, InputFileBig

from .config import BIG_FILE_THRESHOLD, CHUNK_SIZE
from .db import bitset_missing, bitset_set

# Server-side errors worth retrying: Telegram's 500-class errors (ServerError covers
# RpcCallFail, WorkerBusyTooLongRetry, ...) and its -503 "Timeout" error.
TRANSIENT_RPC_ERRORS: tuple[type[BaseException], ...] = (errors.ServerError, errors.TimedOutError)

# A single 512 KiB chunk that hasn't been acknowledged in this long is treated as a
# stalled socket: the socket is dropped and the chunk retried on another.
CHUNK_SEND_TIMEOUT_S = 120.0

log = logging.getLogger("telefreight.upload")


class SharedFloodGate:
    """Global pause gate tripped whenever Telegram returns FloodWait / FloodPremiumWait."""

    def __init__(self) -> None:
        self.resume_at: float = 0.0
        self.last_reason: str = ""
        self.flood_events: list[float] = []
        self.last_event_at: float = 0.0

    @property
    def remaining_seconds(self) -> float:
        return max(0.0, self.resume_at - time.time())

    @property
    def is_active(self) -> bool:
        return self.remaining_seconds > 0.05

    def trigger(self, seconds: int, reason: str, margin_s: float = 3.0) -> tuple[float, bool]:
        """Pause every socket for `seconds` + margin.

        Returns (wait_s, is_new). Many in-flight requests hit the same flood at once;
        only the first one while the gate is closed counts as a new event. The rest
        just extend the pause, so a burst is one event, not one per socket.
        """
        now = time.time()
        wait_s = max(1, int(seconds)) + margin_s
        is_new = now >= self.resume_at
        target = now + wait_s
        if target > self.resume_at:
            self.resume_at = target
        self.last_reason = reason
        if is_new:
            self.flood_events = [t for t in self.flood_events if now - t < 600]
            self.flood_events.append(now)
            self.last_event_at = now
        return wait_s, is_new

    def seconds_since_last_event(self) -> float:
        if not self.last_event_at:
            return float("inf")
        return time.time() - self.last_event_at

    def recent_count(self) -> int:
        now = time.time()
        self.flood_events = [t for t in self.flood_events if now - t < 600]
        return len(self.flood_events)

    async def wait_if_needed(self, cancel_event: asyncio.Event | None = None) -> None:
        while True:
            rem = self.remaining_seconds
            if rem <= 0.05:
                return
            if cancel_event and cancel_event.is_set():
                raise asyncio.CancelledError("Cancelled during FloodWait")
            await asyncio.sleep(min(0.5, rem))


class MTProtoUploadPool:
    """Pool of independent MTProtoSender sockets to one data centre.

    For the home DC (the default) every socket reuses the session's auth key. For
    another DC (downloads of files stored elsewhere), the first socket signs in
    there by exporting/importing the authorization, and the rest reuse that new key.
    """

    def __init__(self, client: TelegramClient, max_sockets: int = 16, dc_id: int | None = None) -> None:
        self.client = client
        self.max_sockets = max(1, max_sockets)
        home = client.session.dc_id
        self.dc_id: int = dc_id if dc_id is not None else home
        self.is_home = self.dc_id == home
        self._foreign_auth_key: Any = None
        self._senders: list[MTProtoSender] = []
        self._available: asyncio.Queue[MTProtoSender] = asyncio.Queue()
        self._lock = asyncio.Lock()
        self._active_count = 0

    @property
    def connected_sockets(self) -> int:
        return len(self._senders)

    @property
    def active_sockets(self) -> int:
        return self._active_count

    async def _create_sender(self) -> MTProtoSender:
        if self.is_home:
            session = self.client.session
            auth_key, address, port = session.auth_key, session.server_address, session.port
        else:
            if self._foreign_auth_key is None:
                # First socket to this DC: Telethon connects, exports our authorization
                # from the home DC and imports it here, creating an auth key for this DC.
                sender = await self.client._create_exported_sender(self.dc_id)
                self._foreign_auth_key = sender.auth_key
                return sender
            dc = await self.client._get_dc(self.dc_id)
            auth_key, address, port = self._foreign_auth_key, dc.ip_address, dc.port

        sender = MTProtoSender(
            auth_key,
            loggers=self.client._log,
            retries=5,
            delay=1,
            auto_reconnect=True,
        )
        await sender.connect(
            self.client._connection(
                address,
                port,
                self.dc_id,
                loggers=self.client._log,
                proxy=self.client._proxy,
                local_addr=self.client._local_addr,
            )
        )
        # Initialize connection layer without updates so socket is upload-only
        init_req = functions.InitConnectionRequest(
            api_id=self.client.api_id,
            device_model="TeleFreight Worker",
            system_version="Windows 11",
            app_version="1.0.0",
            system_lang_code="en",
            lang_pack="",
            lang_code="en",
            query=functions.help.GetConfigRequest(),
        )
        await sender.send(
            functions.InvokeWithLayerRequest(
                LAYER,
                functions.InvokeWithoutUpdatesRequest(init_req),
            )
        )
        return sender

    async def acquire(self) -> MTProtoSender:
        try:
            sender = self._available.get_nowait()
            self._active_count += 1
            return sender
        except asyncio.QueueEmpty:
            pass

        async with self._lock:
            if len(self._senders) < self.max_sockets:
                sender = await self._create_sender()
                self._senders.append(sender)
                self._active_count += 1
                return sender

        sender = await self._available.get()
        self._active_count += 1
        return sender

    async def release(self, sender: MTProtoSender, broken: bool = False) -> None:
        self._active_count = max(0, self._active_count - 1)
        if broken:
            async with self._lock:
                if sender in self._senders:
                    self._senders.remove(sender)
            try:
                await sender.disconnect()
            except Exception:
                pass
            return
        await self._available.put(sender)

    async def close(self) -> None:
        async with self._lock:
            senders = list(self._senders)
            self._senders.clear()
        for s in senders:
            try:
                await s.disconnect()
            except Exception:
                pass
        while not self._available.empty():
            try:
                self._available.get_nowait()
            except asyncio.QueueEmpty:
                break
        self._active_count = 0


async def upload_file_parallel(
    pool: MTProtoUploadPool,
    file_path: Path,
    file_id: int,
    completed_bitset: bytearray,
    total_chunks: int,
    workers_getter: Callable[[], int],
    pause_event: asyncio.Event,
    cancel_event: asyncio.Event,
    flood_gate: SharedFloodGate,
    on_chunk_uploaded: Callable[[int, int], Awaitable[None]],
    on_flood_wait: Callable[[int, bool], Awaitable[None]],
) -> InputFileBig | InputFile:
    """
    Upload a single file using N concurrent MTProto sockets.
    Supports chunk-level resume via `completed_bitset` and live pause/cancel/FloodWait.
    """
    file_size = file_path.stat().st_size
    is_big = file_size > BIG_FILE_THRESHOLD

    missing = bitset_missing(completed_bitset, total_chunks)
    if not missing and is_big:
        return InputFileBig(id=file_id, parts=total_chunks, name=file_path.name)

    # Small files (<= 10 MiB) need an MD5 digest for InputFile; upload fresh if resuming
    md5_hex = ""
    if not is_big:
        def _md5_file() -> str:
            h = hashlib.md5()
            with open(file_path, "rb") as fh:
                while b := fh.read(1024 * 1024):
                    h.update(b)
            return h.hexdigest()

        md5_hex = await asyncio.to_thread(_md5_file)
        missing = list(range(total_chunks))

    queue: asyncio.Queue[int] = asyncio.Queue()
    for idx in missing:
        queue.put_nowait(idx)

    worker_count = max(1, min(workers_getter(), len(missing) or 1, pool.max_sockets))
    errors_caught: list[BaseException] = []
    fatal_event = asyncio.Event()

    async def worker_loop() -> None:
        with open(file_path, "rb") as fh:
            while not fatal_event.is_set():
                if cancel_event.is_set():
                    return
                await pause_event.wait()
                await flood_gate.wait_if_needed(cancel_event)

                try:
                    chunk_idx = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return

                offset = chunk_idx * CHUNK_SIZE
                fh.seek(offset)
                payload = fh.read(CHUNK_SIZE)
                if not payload and file_size > 0:
                    queue.task_done()
                    continue

                if is_big:
                    req = SaveBigFilePartRequest(
                        file_id=file_id,
                        file_part=chunk_idx,
                        file_total_parts=total_chunks,
                        bytes=payload,
                    )
                else:
                    req = SaveFilePartRequest(
                        file_id=file_id,
                        file_part=chunk_idx,
                        bytes=payload,
                    )

                attempt = 0
                sent_ok = False
                while attempt < 8 and not fatal_event.is_set():
                    if cancel_event.is_set():
                        queue.task_done()
                        return
                    await pause_event.wait()
                    await flood_gate.wait_if_needed(cancel_event)

                    sender = await pool.acquire()
                    broken = False
                    try:
                        await asyncio.wait_for(sender.send(req), timeout=CHUNK_SEND_TIMEOUT_S)
                        sent_ok = True
                        break
                    except errors.FloodPremiumWaitError as exc:
                        await on_flood_wait(exc.seconds, True)
                        await flood_gate.wait_if_needed(cancel_event)
                    except errors.FloodWaitError as exc:
                        await on_flood_wait(exc.seconds, False)
                        await flood_gate.wait_if_needed(cancel_event)
                    except (ConnectionError, TimeoutError, OSError, asyncio.TimeoutError,
                            errors.InvalidBufferError, errors.SecurityError) as exc:
                        # Socket-level trouble or a stalled request: drop this socket.
                        broken = True
                        attempt += 1
                        log.warning("%s: chunk %d attempt %d: %r; reconnecting this socket",
                                    file_path.name, chunk_idx, attempt, exc)
                        await asyncio.sleep(min(2.0 * attempt, 10.0) + random.uniform(0.1, 0.5))
                    except TRANSIENT_RPC_ERRORS as exc:
                        # Telegram-side hiccup (internal error, timeout): the socket is fine.
                        attempt += 1
                        log.warning("%s: chunk %d attempt %d: server error %r",
                                    file_path.name, chunk_idx, attempt, exc)
                        await asyncio.sleep(min(2.0 * attempt, 10.0) + random.uniform(0.1, 0.5))
                    except Exception as exc:
                        broken = True
                        errors_caught.append(exc)
                        fatal_event.set()
                        break
                    finally:
                        await pool.release(sender, broken=broken)

                if sent_ok:
                    bitset_set(completed_bitset, chunk_idx)
                    await on_chunk_uploaded(chunk_idx, len(payload))
                elif not fatal_event.is_set() and not cancel_event.is_set():
                    errors_caught.append(
                        RuntimeError(f"Chunk {chunk_idx}/{total_chunks} failed after {attempt} retries")
                    )
                    fatal_event.set()

                queue.task_done()

    tasks = [asyncio.create_task(worker_loop()) for _ in range(worker_count)]
    try:
        await asyncio.gather(*tasks)
    finally:
        for t in tasks:
            if not t.done():
                t.cancel()

    if cancel_event.is_set():
        raise asyncio.CancelledError("File upload cancelled")
    if errors_caught:
        raise errors_caught[0]

    if is_big:
        return InputFileBig(id=file_id, parts=total_chunks, name=file_path.name)
    return InputFile(id=file_id, parts=total_chunks, name=file_path.name, md5_checksum=md5_hex)


def generate_file_id() -> int:
    """Signed 64-bit random file_id accepted by Telegram MTProto."""
    return random.randrange(-(2**62), 2**62)
