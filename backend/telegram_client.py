from __future__ import annotations

import asyncio
from typing import Any

from telethon import TelegramClient, errors
from telethon.crypto import aes as tg_aes
from telethon.tl.types import Channel, Chat, InputMessagesFilterDocument, User

from .config import FREE_MAX_BYTES, PREMIUM_MAX_BYTES, SESSION_PATH, load_config, save_config
from .downloader import package_stem


def _file_info(msg: Any) -> dict[str, Any] | None:
    """What the download screen shows for one message's file; None if it has no file."""
    doc = getattr(msg, "document", None)
    if doc is None or not msg.file:
        return None
    return {
        "message_id": msg.id,
        "filename": msg.file.name or f"file_{msg.id}{msg.file.ext or ''}",
        "size_bytes": int(doc.size),
        "date": msg.date.timestamp() if msg.date else None,
        "caption": (msg.message or "")[:300],
        "mime_type": doc.mime_type or "",
        "dc_id": doc.dc_id,
    }


class TelegramManager:
    """Manages Telethon user session, auth flow, Premium detection, and channel discovery."""

    def __init__(self) -> None:
        self.client: TelegramClient | None = None
        self._me: Any = None
        self._pending_phone: str | None = None
        self._pending_code_hash: str | None = None
        self._awaiting_2fa: bool = False
        self._channels_cache: list[dict[str, Any]] = []
        self._source_chats_cache: list[dict[str, Any]] = []
        self._lock = asyncio.Lock()

    @property
    def cryptg_enabled(self) -> bool:
        return bool(getattr(tg_aes, "cryptg", None))

    @property
    def is_premium(self) -> bool:
        return bool(getattr(self._me, "premium", False))

    @property
    def max_file_bytes(self) -> int:
        # Before login, default to Premium capacity if user plans to use Premium,
        # once logged in, reflect actual Telegram account status.
        if self._me is None:
            return PREMIUM_MAX_BYTES
        return PREMIUM_MAX_BYTES if self.is_premium else FREE_MAX_BYTES

    @property
    def safe_split_mb(self) -> int:
        if self._me is None:
            return 3900
        return 3900 if self.is_premium else 1950

    async def refresh_me(self) -> None:
        """Re-read the account from Telegram so Premium status is current.

        Premium can be bought or lapse while the app is running, and it decides the
        per-file limit (2,000 vs 4,000 MiB). Failures keep the cached value.
        """
        if not self.client or self._me is None:
            return
        try:
            me = await self.client.get_me()
            if me is not None:
                self._me = me
        except Exception:
            pass

    async def startup(self) -> None:
        """Auto-connect if credentials & an existing session file are already present."""
        cfg = load_config()
        api_id = cfg.get("api_id")
        api_hash = cfg.get("api_hash")
        if api_id and api_hash and SESSION_PATH.with_suffix(".session").is_file():
            try:
                await self._ensure_client(int(api_id), str(api_hash))
                assert self.client is not None
                if await self.client.is_user_authorized():
                    self._me = await self.client.get_me()
            except Exception:
                # Non-fatal on startup; user can re-auth from dashboard
                self._me = None

    async def shutdown(self) -> None:
        if self.client and self.client.is_connected():
            await self.client.disconnect()
        self.client = None

    async def _ensure_client(self, api_id: int, api_hash: str) -> TelegramClient:
        if self.client is not None:
            if not self.client.is_connected():
                await self.client.connect()
            return self.client

        self.client = TelegramClient(
            str(SESSION_PATH),
            api_id,
            api_hash,
            device_model="TeleFreight Desktop",
            system_version="Windows 11",
            app_version="1.0.0",
            flood_sleep_threshold=0,  # We handle FloodWait explicitly in the coordinator
        )
        await self.client.connect()
        return self.client

    async def configure_credentials(self, api_id: int, api_hash: str) -> dict[str, Any]:
        async with self._lock:
            save_config({"api_id": api_id, "api_hash": api_hash.strip()})
            if self.client and self.client.is_connected():
                await self.client.disconnect()
            self.client = None
            self._me = None
            await self._ensure_client(api_id, api_hash.strip())
            assert self.client is not None
            if await self.client.is_user_authorized():
                self._me = await self.client.get_me()
            return self.status()

    async def start_login(self, phone: str) -> dict[str, Any]:
        async with self._lock:
            cfg = load_config()
            if not cfg.get("api_id") or not cfg.get("api_hash"):
                raise ValueError("Configure Telegram API ID and API Hash first (from my.telegram.org).")
            client = await self._ensure_client(int(cfg["api_id"]), str(cfg["api_hash"]))
            clean_phone = phone.strip()
            sent = await client.send_code_request(clean_phone)
            self._pending_phone = clean_phone
            self._pending_code_hash = sent.phone_code_hash
            self._awaiting_2fa = False
            save_config({"phone": clean_phone})
            return {"step": "code_sent", "phone": clean_phone}

    async def verify_login(self, code: str, password: str | None = None) -> dict[str, Any]:
        async with self._lock:
            if not self.client:
                raise ValueError("No active login session. Request a login code first.")
            if self._awaiting_2fa:
                if not password:
                    raise ValueError("Two-step verification password is required.")
                self._me = await self.client.sign_in(password=password)
                self._awaiting_2fa = False
                self._pending_code_hash = None
                return {"step": "authorized", "status": self.status()}

            if not self._pending_phone or not self._pending_code_hash:
                raise ValueError("No pending OTP verification. Request a login code first.")

            try:
                self._me = await self.client.sign_in(
                    phone=self._pending_phone,
                    code=code.strip(),
                    phone_code_hash=self._pending_code_hash,
                )
                self._pending_code_hash = None
                return {"step": "authorized", "status": self.status()}
            except errors.SessionPasswordNeededError:
                if password:
                    self._me = await self.client.sign_in(password=password)
                    self._awaiting_2fa = False
                    self._pending_code_hash = None
                    return {"step": "authorized", "status": self.status()}
                self._awaiting_2fa = True
                return {"step": "2fa_required"}

    async def logout(self) -> dict[str, Any]:
        async with self._lock:
            if self.client and self.client.is_connected():
                try:
                    await self.client.log_out()
                except Exception:
                    await self.client.disconnect()
            self.client = None
            self._me = None
            self._channels_cache = []
            self._source_chats_cache = []
            self._pending_code_hash = None
            self._awaiting_2fa = False
            return self.status()

    async def list_channels(self, refresh: bool = False) -> list[dict[str, Any]]:
        if not self.client or not self._me:
            return []
        if self._channels_cache and not refresh:
            return self._channels_cache

        channels: list[dict[str, Any]] = [
            {
                "id": "me",
                "title": "Saved Messages",
                "username": getattr(self._me, "username", None) or "",
                "kind": "saved",
                "participants_count": None,
            }
        ]

        async for dialog in self.client.iter_dialogs():
            ent = dialog.entity
            if isinstance(ent, Channel):
                can_post = bool(
                    getattr(ent, "creator", False)
                    or (ent.admin_rights and getattr(ent.admin_rights, "post_messages", False))
                    or getattr(ent, "megagroup", False)
                )
                if not can_post:
                    continue
                kind = "supergroup" if getattr(ent, "megagroup", False) else "channel"
                channels.append(
                    {
                        "id": str(dialog.id),
                        "title": dialog.name or str(dialog.id),
                        "username": getattr(ent, "username", None) or "",
                        "kind": kind,
                        "participants_count": getattr(ent, "participants_count", None),
                    }
                )
            elif isinstance(ent, Chat):
                channels.append(
                    {
                        "id": str(dialog.id),
                        "title": dialog.name or str(dialog.id),
                        "username": "",
                        "kind": "group",
                        "participants_count": getattr(ent, "participants_count", None),
                    }
                )

        self._channels_cache = channels
        return channels

    async def list_source_chats(self, refresh: bool = False, limit: int = 400) -> list[dict[str, Any]]:
        """Chats you can download from: Saved Messages, DMs, bots, groups and channels."""
        if not self.client or not self._me:
            return []
        if self._source_chats_cache and not refresh:
            return self._source_chats_cache

        chats: list[dict[str, Any]] = [
            {"id": "me", "title": "Saved Messages", "username": getattr(self._me, "username", None) or "", "kind": "saved"}
        ]
        async for dialog in self.client.iter_dialogs(limit=limit):
            ent = dialog.entity
            if isinstance(ent, User):
                if ent.is_self:
                    continue
                kind = "bot" if ent.bot else "dm"
            elif isinstance(ent, Channel):
                kind = "supergroup" if getattr(ent, "megagroup", False) else "channel"
            elif isinstance(ent, Chat):
                kind = "group"
            else:
                continue
            chats.append(
                {
                    "id": str(dialog.id),
                    "title": dialog.name or str(dialog.id),
                    "username": getattr(ent, "username", None) or "",
                    "kind": kind,
                }
            )
        self._source_chats_cache = chats
        return chats

    async def list_files(
        self, chat: str, offset_id: int = 0, limit: int = 50, search: str = ""
    ) -> dict[str, Any]:
        """Files (documents) posted in a chat, newest first, `limit` at a time.
        Pass the returned `next_offset_id` to get the next page."""
        assert self.client is not None, "Telegram client not connected"
        entity = await self.resolve_target(chat)
        files: list[dict[str, Any]] = []
        last_id = 0
        async for msg in self.client.iter_messages(
            entity,
            limit=limit,
            offset_id=offset_id,
            search=search or None,
            filter=InputMessagesFilterDocument,
        ):
            last_id = msg.id
            info = _file_info(msg)
            if info:
                files.append(info)
        return {
            "files": files,
            # A short page means we reached the oldest file.
            "next_offset_id": last_id if last_id and len(files) >= limit else None,
        }

    async def find_package(self, chat: str, filename: str, max_scan: int = 3000) -> list[dict[str, Any]]:
        """Every file in `chat` belonging to the same package as `filename`
        ('Pack.7z.001' -> all of Pack.7z.*, Pack.sha256, Pack_manifest.txt), oldest first.

        Asks Telegram's search for the package name first; if that finds nothing more
        than the file itself, falls back to scanning the chat's most recent files."""
        assert self.client is not None, "Telegram client not connected"
        stem = package_stem(filename)
        if stem is None:
            return []
        entity = await self.resolve_target(chat)

        async def collect(search: str | None, limit: int) -> dict[int, dict[str, Any]]:
            found: dict[int, dict[str, Any]] = {}
            async for msg in self.client.iter_messages(
                entity, limit=limit, search=search, filter=InputMessagesFilterDocument
            ):
                info = _file_info(msg)
                if info and package_stem(info["filename"]) == stem:
                    found[msg.id] = info
            return found

        found = await collect(stem, max_scan)
        if len(found) <= 1:
            found.update(await collect(None, max_scan))
        return sorted(found.values(), key=lambda f: f["message_id"])

    async def get_documents(self, chat: str, message_ids: list[int]) -> dict[int, Any]:
        """{message_id: message} for the given ids; missing/deleted messages are left out."""
        assert self.client is not None, "Telegram client not connected"
        entity = await self.resolve_target(chat)
        out: dict[int, Any] = {}
        for i in range(0, len(message_ids), 100):
            batch = message_ids[i:i + 100]
            msgs = await self.client.get_messages(entity, ids=batch)
            for msg in msgs or []:
                if msg is not None and getattr(msg, "document", None) is not None:
                    out[msg.id] = msg
        return out

    async def resolve_target(self, target: str) -> Any:
        assert self.client is not None, "Telegram client not connected"
        t = target.strip()
        if t == "me":
            return "me"
        try:
            entity_id = int(t)
            return await self.client.get_input_entity(entity_id)
        except ValueError:
            return await self.client.get_input_entity(t)

    def status(self) -> dict[str, Any]:
        cfg = load_config()
        connected = bool(self.client and self.client.is_connected())
        authorized = bool(connected and self._me is not None)
        user_info = None
        dc_id = None
        if authorized and self._me is not None:
            user_info = {
                "id": self._me.id,
                "username": getattr(self._me, "username", None),
                "first_name": getattr(self._me, "first_name", "") or "",
                "last_name": getattr(self._me, "last_name", "") or "",
                "phone": getattr(self._me, "phone", None),
                "is_premium": self.is_premium,
            }
            if self.client and self.client.session:
                dc_id = self.client.session.dc_id

        return {
            "has_credentials": bool(cfg.get("api_id") and cfg.get("api_hash")),
            "api_id": cfg.get("api_id"),
            "phone": cfg.get("phone") or "",
            "connected": connected,
            "authorized": authorized,
            "awaiting_2fa": self._awaiting_2fa,
            "user": user_info,
            "dc_id": dc_id,
            "is_premium": self.is_premium if authorized else None,
            "max_file_bytes": self.max_file_bytes,
            "safe_split_mb": self.safe_split_mb,
            "cryptg_enabled": self.cryptg_enabled,
        }
