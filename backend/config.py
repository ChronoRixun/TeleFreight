from __future__ import annotations

import json
import os
import shutil
from pathlib import Path
from typing import Any

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
STAGING_DIR = DATA_DIR / "staging"
SESSION_PATH = DATA_DIR / "telefreight_user"
DB_PATH = DATA_DIR / "telefreight.db"
CONFIG_PATH = DATA_DIR / "config.json"

DATA_DIR.mkdir(parents=True, exist_ok=True)
STAGING_DIR.mkdir(parents=True, exist_ok=True)

# Telegram hard limits:
# Free: 4,000 * 512 KiB = 2,048,000 KiB = 2,000 MiB (safe target: 1,950 MiB)
# Premium: 8,000 * 512 KiB = 4,096,000 KiB = 4,000 MiB (safe target: 3,900 MiB)
CHUNK_SIZE = 512 * 1024  # 512 KiB (MTProto max part size)
BIG_FILE_THRESHOLD = 10 * 1024 * 1024  # 10 MiB
FREE_MAX_BYTES = 4000 * CHUNK_SIZE      # 2,097,152,000 bytes
PREMIUM_MAX_BYTES = 8000 * CHUNK_SIZE   # 4,194,304,000 bytes


LOG_PATH = DATA_DIR / "telefreight.log"


def setup_logging() -> None:
    """Write TeleFreight's own notes (timeouts, retries, stalls) and Telethon's
    warnings to data/telefreight.log, kept to 3 files of 5 MB."""
    import logging
    from logging.handlers import RotatingFileHandler

    root = logging.getLogger("telefreight")
    if any(isinstance(h, RotatingFileHandler) for h in root.handlers):
        return  # already set up (e.g. on reload)
    handler = RotatingFileHandler(LOG_PATH, maxBytes=5 * 1024 * 1024, backupCount=2, encoding="utf-8")
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    root.setLevel(logging.INFO)
    root.addHandler(handler)
    tl = logging.getLogger("telethon")
    tl.setLevel(logging.WARNING)
    tl.addHandler(handler)


def detect_7z_path() -> str | None:
    """Locate 7z.exe on Windows or 7z on POSIX."""
    for candidate in (
        shutil.which("7z"),
        shutil.which("7z.exe"),
        r"C:\Program Files\7-Zip\7z.exe",
        r"C:\Program Files (x86)\7-Zip\7z.exe",
    ):
        if candidate and Path(candidate).is_file():
            return str(Path(candidate))
    return None


DEFAULT_CONFIG: dict[str, Any] = {
    "api_id": None,
    "api_hash": "",
    "phone": "",
    "seven_zip_path": detect_7z_path() or "",
    "staging_dir": str(STAGING_DIR),
    "default_workers_per_file": 8,
    "default_parallel_files": 2,
    "max_total_sockets": 16,
    "commit_cooldown_s": 3.0,
    "auto_stepdown_on_flood": True,
    "saved_channels": [],
    # Releases (GitHub release watcher)
    "github_token": "",
    "release_watch_enabled": True,
    "release_poll_minutes": 5,
    "release_default_channel_id": "",
    "release_default_channel_title": "",
    "release_max_notes_chars": 2800,
    # Stable bundles (watch a folder of dated bundles and post each new one)
    "bundle_watch_enabled": False,  # off until the user switches it on
    "bundle_watch_dir": "",
    "bundle_channel_id": "",
    "bundle_channel_title": "",
    "bundle_test_channel_id": "",
    "bundle_test_channel_title": "",
    "bundle_marker": "READY",
    "bundle_include": "*.zip",
    "bundle_exclude": "*-source-*",
    "bundle_announcement": True,     # post README.telegram.txt before the files
    "bundle_caption_style": "full",  # "full" (name, size, SHA-256) or "name" (file name only, no extension)
    "bundle_readme_as_file": False,
    "bundle_post_manifest": False,
}


def load_config() -> dict[str, Any]:
    cfg = dict(DEFAULT_CONFIG)
    if CONFIG_PATH.is_file():
        try:
            raw = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                cfg.update(raw)
        except Exception:
            pass
    if not cfg.get("seven_zip_path"):
        detected = detect_7z_path()
        if detected:
            cfg["seven_zip_path"] = detected
    # Env overrides if user prefers .env
    if os.environ.get("TG_API_ID") and not cfg.get("api_id"):
        try:
            cfg["api_id"] = int(os.environ["TG_API_ID"])
        except ValueError:
            pass
    if os.environ.get("TG_API_HASH") and not cfg.get("api_hash"):
        cfg["api_hash"] = os.environ["TG_API_HASH"]
    return cfg


def save_config(updates: dict[str, Any]) -> dict[str, Any]:
    cfg = load_config()
    cfg.update(updates)
    CONFIG_PATH.write_text(json.dumps(cfg, indent=2), encoding="utf-8")
    return cfg
