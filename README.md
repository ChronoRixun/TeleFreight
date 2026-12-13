# TeleFreight

Upload large archives (game mod packs, backups, anything over Telegram's per-file limit) to a Telegram channel, group or Saved Messages, split into numbered parts that are posted **in order**.

It runs locally as a small web app with a live dashboard.

## What it does

- **Auto-Split:** packs a file or folder into 7-Zip volumes sized for your account (`.7z.001`, `.7z.002`, …).
- **Pre-split:** or uploads volumes you've already made (natural sort, so `part2` comes before `part10`).
- **Parallel uploads:** several MTProto connections per file, and several files at once.
- **Strict order:** parts can finish uploading in any order, but they're posted to the channel as Part 01, 02, 03…
- **Resume:** progress is saved per 512 KiB chunk, so a stopped job picks up where it left off.
- **FloodWait handling:** all connections pause together when Telegram asks you to slow down, and step down if it keeps happening.
- **Checksums:** optional SHA-256 for every part, posted as a `.sha256` file people can check downloads against.
- **Manifest:** an optional closing message listing every part.

## Downloads

TeleFreight can also download files from any chat you can read: channels, groups, DMs or Saved Messages.

- **Pick files:** choose a chat, optionally search by file name, and tick the files you want.
- **Parallel and resumable:** each file is fetched in 1 MiB chunks over several connections and written straight to its place on disk. A stopped download picks up where it left off.
- **Safe on disk:** files download as `<name>.tfpart` and get their real name only when complete. An existing file is never overwritten; a different file with the same name gets `(2)` added. A finished file with the same name and size is treated as already downloaded.
- **Checksum check:** if a `.sha256` file is among the selected files (TeleFreight uploads post one), every file it lists is checked after download. A corrupt file is flagged, and Resume downloads it again.
- **One-click packages:** the **Package** button next to any archive part selects every part of that package in the chat (`Pack.7z.001`…`.077`, `Pack.sha256`, `Pack_manifest.txt`), including parts you haven't scrolled to.
- **Extract when done (optional):** after download and the checksum check, 7-Zip extracts each archive into the download folder. Missing volumes and password-protected archives are caught before extraction starts, free space is checked against the real extracted size, and existing files are never overwritten (clashing extracted files get a new name). Pause works during extraction too. You can also have the volumes deleted afterwards, but only after a completely clean extract.

## Releases (GitHub)

The **Releases** section watches GitHub repos and posts each new release to a Telegram channel: an announcement with the release notes, then the files. It replaces the separate ReleaseRelay app.

- **Watch repos:** add `owner/repo` (or paste its GitHub link). Existing releases are marked as already seen, so nothing old is posted.
- **Pick files:** include/exclude patterns (`show26-pc-*.zip`, `*-source-*`), with a live preview against the latest release.
- **Stable and betas:** post either or both, and send betas to their own channel if you like.
- **Checked files:** if the release has a SHA-256 list (`SHA256SUMS.txt`), every file is checked after download, and a mismatch stops the release before anything is posted.
- **Big files:** anything over your Telegram limit is split with 7-Zip automatically.
- **Same engine:** releases run through the upload queue like any other job: parallel, in order, pausable, with FloodWait handling.
- **Older releases:** the **Releases** button on a repo lists its recent releases to post (or dry-run) on demand.
- **Post a Release Link:** paste a link to any GitHub release (a release page, `…/releases/latest`, a direct file link, or just the repo), tick the files you want, pick a channel, and TeleFreight downloads and posts them. It's a one-off: the repo isn't watched afterwards.
- **From ReleaseRelay:** **Import from ReleaseRelay** brings over its repos, the releases it already handled (so nothing is posted twice), and its default channel and GitHub token.
- **Stable Bundles:** watch a folder that gets one dated subfolder per bundle (e.g. `stable-bundle/2026-12-13/`). When a subfolder contains its marker file (`READY`, written last), TeleFreight posts it once: the text of `README.telegram.txt` as the announcement (plain text, up to 4096 characters), then the files matching the patterns (default `*.zip`, skipping `*-source-*`), from subfolders in path order. Every file is first checked against the bundle's `SHA256SUMS.txt` (bundle-relative paths); a mismatch, a missing file or a missing/too-long announcement stops it with nothing posted. **Test** posts the same bundle to a test channel, **Dry run** posts nothing, and **Post again** re-posts a bundle that was rebuilt. Automatic posting is off until you switch it on, and the bundle's files are never changed.
- **GitHub token (optional):** without one, GitHub allows 60 checks an hour and checks are spaced out to stay under that. A token raises it to 5,000 and allows private repos.

## Telegram limits

| Account | Max file size | Volume size to use |
|---|---|---|
| Standard | 2,000 MiB | 1,950 MiB |
| Premium | 4,000 MiB | 3,900 MiB |

TeleFreight checks your account when you queue a job and again before uploading, so a volume size your account can't take is rejected up front. Telegram also limits upload speed, much more so without Premium; expect well below your line speed.

## Tuning

The defaults are the best setup found in testing: **2 files at once × 8 workers per file**, with **max total sockets at 16**.

On a Premium account with a gigabit line, that held around 300 Mbit/s and peaked at about 450 Mbit/s. Raising it to 24 connections made uploads *slower*, not faster: past a point, Telegram limits each account, and extra connections spend their time waiting on throttles. If you experiment, change one setting at a time, and go back to the defaults if speed drops or FloodWait lines appear in the event log.

**Downloads are much stricter.** In testing, once an account downloaded with more than about 4 connections in total (across all files), Telegram stopped answering for 30 seconds or more, with no error. 1 file × 4 connections brought a 504 MB file down in 17 seconds with no stall; 1 × 8 took 73 seconds because of repeated stalls. So downloads default to 1 file × 4. If a download does stall, TeleFreight drops to one file at a time, then halves the connections per file, and retries.

**Compression:** for game files and mod packs, use compression level 0. They're mostly already compressed, so higher levels make the 7-Zip step much slower for little size gain.

## Requirements

- Windows (tested), Python 3.12+
- [7-Zip](https://www.7-zip.org/) for Auto-Split (found automatically in its default location)
- Your own Telegram API ID and hash from <https://my.telegram.org> → *API development tools*. Telegram gives each account only **one** app there (trying to make a second just edits the first), and that's fine: reuse the same API ID and hash for TeleFreight and any other tool.

## Setup

```powershell
git clone https://github.com/ChronoRixun/TeleFreight.git
cd TeleFreight
python -m venv .venv
.venv\Scripts\pip install -r requirements.txt
```

## Run

Double-click `start.bat`, or:

```powershell
.venv\Scripts\python.exe run.py
```

It opens <http://127.0.0.1:8790> in your browser. Close the console window to stop it.

The dashboard is in **English and Spanish**: use the **EN | ES** toggle in the top bar (it starts in Spanish if your browser is set to Spanish, and remembers your choice). Event-log messages from the server are in English.

Environment variables: `TELEFREIGHT_PORT` (default `8790`), `TELEFREIGHT_HOST` (default `127.0.0.1`), `TELEFREIGHT_NO_BROWSER=1`.

Then in the dashboard: enter your API ID and hash, sign in with your phone number, and create a job. Try a small job to Saved Messages first.

## Your data

Everything TeleFreight stores is in the `data/` folder: your Telegram login session, API hash, phone number, the job database and staged archives. **Anyone with `data/telefreight_user.session` can use your Telegram account.** Don't share that folder; it's excluded from git.

The server only listens on `127.0.0.1` by default. Don't expose it to a network: it has no login of its own.

## Tests

```powershell
.venv\Scripts\pip install pytest
.venv\Scripts\python.exe -m pytest
```

The tests use fake Telegram connections; a real split test runs if 7-Zip is installed.

## License

Copyright (C) 2026 ChronoRixun

TeleFreight is free software: you can redistribute it and/or modify it under the terms of the GNU General Public License as published by the Free Software Foundation, either version 3 of the License, or (at your option) any later version. It is distributed in the hope that it will be useful, but **without any warranty**; see [LICENSE](LICENSE) for details.

TeleFreight calls 7-Zip as a separate program and doesn't include it; 7-Zip has its own license.
