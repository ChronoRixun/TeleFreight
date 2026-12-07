# TeleFreight audit — 2026-12-07

Handoff notes for whoever implements the fixes. Scope: all of `backend/`, `run.py`, the tests, and a spot-check of `frontend/app.js`.

> **Status (2026-12-07):** bugs 1–6 are fixed, plus the bracket-glob issue and 7-Zip being left running when a job is deleted or the app shuts down mid-split. Covered by `tests/test_fixes.py` (fake Telegram objects; not yet run against real Telegram). The account is **not Premium** for now; Premium is planned for about a month of testing. The limits re-check Premium status at queue time and again before uploading, so a lapse mid-job fails early with a clear message. The "Smaller issues" and "Suggestions" sections below are still open.

## State of the project

- The design is sound: parallel `MTProtoSender` sockets on the home-DC auth key, a per-chunk resume bitset in SQLite, a strict in-order commit sequencer. Keep it.
- **The real Telegram path has never been run.** `data/` has no `config.json` and no `.session` file. The 5 tests pass, but they only cover the dry-run simulator, the bitset, natural sort, scan, and a real 7-Zip split.
- Verified against the installed venv (Python 3.12.11): the Telethon internals used in `mtproto_pool.py` (`MTProtoSender.__init__`, `client._connection(...)`, `sender.send` returning an awaitable future) match; `cryptg` is active; `errors.FloodPremiumWaitError` exists and is **not** a subclass of `FloodWaitError`.
- Size limits in `config.py` are correct (4000 / 8000 parts × 512 KiB).

## Bugs to fix before a real run

### 1. Expired-upload recovery never fires, and the part gets stuck permanently
`backend/coordinator.py:844` (`_commit_part_with_retry`)

It looks for `"FILE_PARTS_INVALID"`, `"FILE_ID_INVALID"`, `"FILE_PART"` in `type(exc).__name__` or `str(exc)`. Checked in the installed Telethon: class names are CamelCase (`FilePartsInvalidError`) and `str()` is prose ("The number of file parts is invalid…"), so nothing matches. The commit retries 5 times and the job fails. On Resume, the part still has its `tg_file_id` and a complete bitset, so `upload_file_parallel` returns the stale handle immediately and the commit fails the same way, forever.

Fix:
- Catch by type: `errors.FilePartsInvalidError`, `errors.FilePartMissingError`, `errors.FileIdInvalidError` (check which others exist, e.g. `FilePartEmptyError`, `Md5ChecksumInvalidError`), then call `reupload_fn()`.
- Bound the number of fresh re-uploads per part (1–2), then fail.
- When a part fails at commit, clear `tg_file_id` and `completed_chunks_hex` in the DB so a later Resume starts that part fresh.

### 2. One flood burst collapses workers to 2 and never recovers
`backend/coordinator.py:495` (`handle_flood`), `backend/mtproto_pool.py:262-267`

Every in-flight request that gets a flood error calls `handle_flood` separately. With 16 sockets that is ~16 calls at once. Each one appends to `flood_gate.flood_events` (so `recent_count() >= 2` is true immediately) and each one cuts `workers_per_file` by 25%: 8 → 6 → 4 → 3 → 2 in a single burst. It also writes the DB and emits an event 16 times. Nothing steps workers back up.

Fix:
- De-duplicate: if the gate is already active (or a flood was recorded in the last ~2 s), extend `resume_at` only; don't count a new event, step down, or log again.
- Step down at most once per flood window.
- Optional: step back up by one after N minutes without a flood, capped at the job's original setting.
- Consider treating short `FLOOD_PREMIUM_WAIT` (a few seconds, routine on non-Premium accounts) more lightly than a real `FLOOD_WAIT`: no +3 s margin, no step-down.

### 3. Auto-split does not validate volume size against the account tier
`backend/coordinator.py:201-208` (`create_job`, autosplit branch), `backend/models.py:67`, `backend/telegram_client.py:34-45`

`split_volume_mb` is accepted up to 3980 regardless of tier, and `max_file_bytes` / `safe_split_mb` assume Premium before login. A non-Premium account (2000 MiB limit) would only find out after 7-Zip has written the full archive. Presplit mode has the check (`coordinator.py:182`); autosplit does not.

Fix:
- In the autosplit branch, reject `split_volume_mb * 1024 * 1024 > self.tg.max_file_bytes` for non-dry-run jobs.
- Require a signed-in account for non-dry-run job creation (or re-validate at the start of `_run_job`, before splitting).
- Re-check each produced volume's size against the limit after the split, before uploading.

### 4. Transient server errors are fatal
`backend/mtproto_pool.py:272-276`

Anything that is not a flood or socket error sets `fatal_event` and fails the job. That includes Telegram's routine transient errors.

Fix: retry with backoff (same counter as the connection errors) for `errors.ServerError`, `errors.RpcCallFailError`, `errors.TimedOutError` / `errors.TimeoutError`, and similar 5xx-class errors. Keep genuine bad-request errors fatal. Consider an `asyncio.wait_for` timeout (~60–120 s) around `sender.send(req)` so a silently stalled socket is treated as broken.

### 5. Staging is never cleaned up on cancel/delete; no free-space check
`backend/coordinator.py:314-347` (`cancel_job`, `delete_job`), `backend/splitter.py:145`

Auto-split writes the whole archive to `data/staging/<job_id>` before any upload. Cancel and delete leave it there. Nothing checks free space first.

Fix:
- On `delete_job` (and optionally cancel) of an autosplit job, `shutil.rmtree` the job's staging dir. Only ever delete inside the configured staging root, and never touch `source_path`.
- Before splitting, compare `shutil.disk_usage(staging_dir).free` with the source size plus a margin and fail early with a clear message.

### 6. Manifest hashes are truncated
`backend/coordinator.py:867` (`_post_manifest`)

Only the first 16 hex characters of each SHA-256 are posted, so downloads cannot be verified.

Fix: always attach a `<name>.sha256` file in `sha256sum -c` format (`<64-hex>  <filename>` per line) when hashes exist. Keep the short text manifest if wanted.

## Smaller issues

- **Live tuning of workers/file** (`mtproto_pool.py:209`): the worker count is fixed when a file starts, so a change only applies to the next part. Either spawn/retire workers dynamically or say so in the UI.
- **Pause status is overwritten** (`coordinator.py:397, 448, 472, 593`): pausing during split/hash sets `paused`, then `_run_job` writes `hashing`/`running` while the pause event is still cleared. Check `rt.pause_event` before writing a status, or restore `paused`.
- **Possible duplicate posts** (`coordinator.py:830-854` and `db.py:136-141`): if the app dies, or a non-RPC error is raised, between `send_file` succeeding and the `posted` DB write, Resume posts that part again. Mitigation: on resume of a part last seen in `committing`, look at the last few messages in the target for a document with the same filename and size before re-sending.
- **Local web security** (`backend/app.py:290`, and all routes): the WebSocket has no Origin check, so any page open in the browser can read the telemetry snapshot (phone, user ID, file paths). `POST /api/auth/logout`, `/pause`, `/cancel` take no body and can be triggered cross-site. No Host check, so DNS rebinding can reach `/api/fs/list`. Fix: one middleware that rejects requests whose `Host` is not `127.0.0.1:<port>` / `localhost:<port>` and whose `Origin` (when present) is not the app's own; same check in the WebSocket handler before `accept()`.
- **Glob with brackets** (`splitter.py:166`): a pack name like `Pack [v2]` is read as a glob character class, so stale volumes are not removed. Use `glob.escape(safe_base)` or the `startswith` filter already used at line 246.
- **Pool leak on re-login** (`coordinator.py:155`): the old pool is replaced without `close()`.
- **Events table** grows without bound; prune on startup.
- **`data/`** holds the session file and `api_hash` in plain text. Add a `.gitignore` for `data/` and `.venv/` before this ever becomes a repo.

## Suggestions

- **Speed expectations:** Telegram throttles uploads server-side. A gigabit line will not be the bottleneck; expect tens of MB/s with Premium (my estimate, not measured) and far less without.
- **Recovery data:** with 26–50+ parts, one bad part ruins the archive. Add an optional PAR2 step (~5%) after the split and upload the `.par2` files as trailing parts.
- **Overlap split and upload:** 7-Zip finishes volumes in order (volume N is complete once N+1 exists), so parts could be queued for upload as they appear instead of after the whole split.
- **Hash during split or upload** rather than as a separate full read of the staging volumes.
- **Tests for the real path:** a fake sender that raises flood / server / connection errors would cover bugs 1, 2 and 4 without touching Telegram.

## First real test

Before a 100 GB job: sign in, then send a small auto-split job (~50 MB at 10 MiB volumes, so every part uses the big-file path) to Saved Messages with SHA-256 and manifest on. Check order, captions, the manifest, and that the downloaded parts extract. Then kill the app mid-upload and confirm Resume continues from the bitset.

## Open question

Does the account have Telegram Premium? It decides part size (3900 vs 1950 MiB), part count, and how much bug 3 and the throttling matter.
