"""GitHub Releases client for TeleFreight's release watcher.

Ported from ReleaseRelay, but built on Python's standard library (urllib in worker
threads) so TeleFreight needs no extra dependency. Features kept from ReleaseRelay:
ETag-conditional polling (an unchanged repo costs no rate limit), include/exclude
asset patterns, SHA256SUMS parsing, and a release-notes -> Telegram HTML converter.
"""
from __future__ import annotations

import asyncio
import fnmatch
import html
import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Callable

from .config import load_config

API_BASE = "https://api.github.com"
USER_AGENT = "TeleFreight-Releases/1.0"

_REPO_URL_RE = re.compile(r"(?:https?://)?(?:www\.)?github\.com/([^/\s]+)/([^/\s#?]+)", re.IGNORECASE)
_SLUG_RE = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")
_SHA256_LINE_RE = re.compile(r"^\s*([0-9a-fA-F]{64})\s+\*?(.+?)\s*$")


def human_bytes(num: int | float) -> str:
    n = float(num)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(n) < 1024.0 or unit == "TiB":
            return f"{int(n)} B" if unit == "B" else f"{n:.2f} {unit}"
        n /= 1024.0
    return f"{n:.2f} TiB"


def normalize_slug(raw: str) -> str:
    """'owner/repo' or a github.com URL -> 'owner/repo'."""
    s = (raw or "").strip().rstrip("/")
    if s.endswith(".git"):
        s = s[:-4]
    m = _REPO_URL_RE.match(s)
    if m:
        s = f"{m.group(1)}/{m.group(2)}"
    if not _SLUG_RE.match(s):
        raise ValueError(f"'{raw}' isn't a GitHub repo. Use 'owner/repo' or the repo's github.com link.")
    return s


_RELEASE_LINK_RE = re.compile(
    r"^(?:https?://)?(?:www\.)?github\.com/([^/\s]+)/([^/\s#?]+)"
    r"(?:/releases(?:/(?:tag/([^/\s#?]+)|download/([^/\s#?]+)/([^/\s#?]+)|(latest)))?)?/?(?:[#?].*)?$",
    re.IGNORECASE,
)


def parse_release_link(raw: str) -> dict[str, Any]:
    """A GitHub link -> {"slug", "tag" (None = latest), "asset" (a file the link points to)}.

    Accepts a release page (…/releases/tag/v1.2), …/releases/latest, a direct file
    link (…/releases/download/v1.2/app.zip), the repo itself, or plain 'owner/repo'.
    """
    s = (raw or "").strip()
    m = _RELEASE_LINK_RE.match(s)
    if not m:
        return {"slug": normalize_slug(s), "tag": None, "asset": None}  # 'owner/repo'
    owner, repo, tag, dl_tag, dl_file, _latest = m.groups()
    if repo.endswith(".git"):
        repo = repo[:-4]
    unq = urllib.parse.unquote
    return {
        "slug": normalize_slug(f"{owner}/{repo}"),
        "tag": unq(tag or dl_tag) if (tag or dl_tag) else None,
        "asset": unq(dl_file) if dl_file else None,
    }


def parse_globs(raw: str) -> list[str]:
    return [t.strip() for t in re.split(r"[,;\n]+", raw or "") if t.strip()]


def match_asset_filters(
    assets: list[dict[str, Any]], include_globs: str = "", exclude_globs: str = ""
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Case-insensitive include/exclude patterns. No include patterns = include everything.
    Returns (matched, all assets annotated with 'matched' and 'reason')."""
    includes = [p.lower() for p in parse_globs(include_globs)]
    excludes = [p.lower() for p in parse_globs(exclude_globs)]
    matched: list[dict[str, Any]] = []
    annotated: list[dict[str, Any]] = []
    for asset in assets:
        name = str(asset.get("name", ""))
        low = name.lower()
        inc_ok = not includes or any(fnmatch.fnmatchcase(low, p) for p in includes)
        exc_hit = any(fnmatch.fnmatchcase(low, p) for p in excludes)
        entry = {
            "id": asset.get("id"),
            "name": name,
            "size": int(asset.get("size", 0)),
            "size_human": human_bytes(asset.get("size", 0)),
            "browser_download_url": asset.get("browser_download_url", ""),
            "api_url": asset.get("url", ""),
            "matched": inc_ok and not exc_hit,
            "reason": "matched" if inc_ok and not exc_hit else ("excluded" if inc_ok else "no include match"),
        }
        annotated.append(entry)
        if entry["matched"]:
            matched.append(entry)
    return matched, annotated


def parse_sha256sums(text: str) -> dict[str, str]:
    """sha256sum output -> {lowercase file name: hex digest}."""
    out: dict[str, str] = {}
    for line in text.splitlines():
        m = _SHA256_LINE_RE.match(line)
        if m:
            out[Path(m.group(2).strip()).name.lower()] = m.group(1).lower()
    return out


def find_checksum_asset(annotated: list[dict[str, Any]]) -> dict[str, Any] | None:
    """A small checksum list attached to the release (SHA256SUMS.txt, *.sha256), matched or not."""
    for a in annotated:
        if "sha256" in a["name"].lower() and a["size"] < 512 * 1024:
            return a
    return None


# ---------------------------------------------------------------- Telegram formatting

_MD_LINK_RE = re.compile(r"\[([^\]\n]+)\]\((https?://[^)\s]+)\)")
_MD_BOLD_RE = re.compile(r"\*\*(.+?)\*\*")
_MD_HEADING_RE = re.compile(r"^\s{0,3}#{1,6}\s+(.*?)\s*#*\s*$")
_MD_BULLET_RE = re.compile(r"^(\s*)[-*+]\s+(.*)$")
TG_MESSAGE_LIMIT = 4096


def _md_inline_to_tg_html(text: str) -> str:
    """Escape one line and convert inline code, links and bold. Every tag opened is closed."""
    out = []
    for i, part in enumerate(re.split(r"`([^`\n]+)`", text)):  # odd parts are `code`
        if i % 2:
            out.append(f"<code>{html.escape(part)}</code>")
            continue
        s = html.escape(part, quote=False)
        s = _MD_LINK_RE.sub(lambda m: f'<a href="{m.group(2).replace(chr(34), "&quot;")}">{m.group(1)}</a>', s)
        s = _MD_BOLD_RE.sub(lambda m: f"<b>{m.group(1)}</b>", s)
        out.append(s)
    return "".join(out)


def markdown_to_telegram_html(md: str) -> str:
    """GitHub release-note Markdown -> the HTML subset Telegram accepts. Tags open and
    close within each line, so cutting by lines always leaves valid HTML."""
    lines_out: list[str] = []
    in_fence = False
    for line in md.replace("\r\n", "\n").split("\n"):
        if line.strip().startswith("```"):
            in_fence = not in_fence
            continue
        if in_fence:
            lines_out.append(f"<code>{html.escape(line)}</code>" if line.strip() else "")
            continue
        m = _MD_HEADING_RE.match(line)
        if m:
            lines_out.append(f"<b>{_md_inline_to_tg_html(m.group(1))}</b>")
            continue
        m = _MD_BULLET_RE.match(line)
        if m:
            indent = "    " * (len(m.group(1).expandtabs(4)) // 2)
            lines_out.append(f"{indent}• {_md_inline_to_tg_html(m.group(2))}")
            continue
        lines_out.append(_md_inline_to_tg_html(line))
    return "\n".join(lines_out)


def _truncate_md(md: str, limit: int) -> str:
    if len(md) <= limit:
        return md
    cut = md[:limit]
    nl = cut.rfind("\n")
    if nl > limit // 2:
        cut = cut[:nl]
    return cut.rstrip() + "\n… (truncated)"


def format_release_header_html(
    repo_slug: str, release: dict[str, Any], matched_assets: list[dict[str, Any]], max_notes_chars: int = 2800
) -> str:
    """The release announcement: badge, title, notes and the attached files. Readable
    without opening GitHub. Same layout as ReleaseRelay's posts."""
    tag = html.escape(str(release.get("tag_name") or ""))
    title = html.escape(str(release.get("name") or release.get("tag_name") or ""))
    badge = "PRE-RELEASE · BETA" if release.get("prerelease") else "STABLE RELEASE"
    head = [f"<b>[{badge}]</b>  <code>{html.escape(repo_slug)}</code>", f"<b>{title}</b>  (<code>{tag}</code>)"]
    tail: list[str] = []
    if matched_assets:
        total = sum(int(a.get("size", 0)) for a in matched_assets)
        tail += ["", f"<b>Attached Packages ({len(matched_assets)} · {human_bytes(total)}):</b>"]
        tail += [f"• <code>{html.escape(a['name'])}</code> ({human_bytes(a['size'])})" for a in matched_assets]
    body_raw = (release.get("body") or "").strip()
    budget = max_notes_chars
    while True:
        notes = ["", markdown_to_telegram_html(_truncate_md(body_raw, budget))] if body_raw else []
        out = "\n".join(head + notes + tail)
        # Shrink the notes rather than slicing the HTML, which could cut a tag in half.
        if len(out) <= TG_MESSAGE_LIMIT or not body_raw or budget <= 100:
            return out
        budget = max(100, budget - (len(out) - TG_MESSAGE_LIMIT) - 50)


def format_asset_caption_html(
    repo_slug: str, tag: str, prerelease: bool, filename: str, size_bytes: int,
    sha256: str = "", verified: bool = False, part_note: str = "",
) -> str:
    """Caption under each posted file, as ReleaseRelay wrote it."""
    badge = "BETA" if prerelease else "STABLE"
    verified_note = " · SHA-256 verified" if verified else ""
    sha_line = f"\nSHA-256: <code>{sha256}</code>" if sha256 else ""
    extra = f"\n{html.escape(part_note)}" if part_note else ""
    return (
        f"<b>{html.escape(repo_slug)}</b> · <code>{html.escape(tag)}</code> [{badge}]\n"
        f"<code>{html.escape(filename)}</code> ({human_bytes(size_bytes)}{verified_note}){sha_line}{extra}"
    )[:1024]


# ---------------------------------------------------------------- HTTP

class GitHubError(RuntimeError):
    pass


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Private assets redirect to a signed storage URL that must be fetched WITHOUT
    our GitHub token (sending it there is rejected), so redirects are followed by hand."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: D401
        return None


_opener_plain = urllib.request.build_opener()
_opener_noredirect = urllib.request.build_opener(_NoRedirect)


class GitHubClient:
    def __init__(self) -> None:
        self.rate_limit: dict[str, Any] = {"limit": None, "remaining": None, "reset_at": None}

    @staticmethod
    def token() -> str:
        return str(load_config().get("github_token") or "").strip()

    def _headers(self, etag: str | None = None, accept: str = "application/vnd.github+json") -> dict[str, str]:
        h = {"Accept": accept, "User-Agent": USER_AGENT, "X-GitHub-Api-Version": "2022-11-28"}
        if self.token():
            h["Authorization"] = f"Bearer {self.token()}"
        if etag:
            h["If-None-Match"] = etag
        return h

    def _note_rate_limit(self, headers: Any) -> None:
        try:
            if headers.get("x-ratelimit-limit"):
                self.rate_limit = {
                    "limit": int(headers["x-ratelimit-limit"]),
                    "remaining": int(headers["x-ratelimit-remaining"]),
                    "reset_at": int(headers["x-ratelimit-reset"]),
                }
        except (TypeError, ValueError, KeyError):
            pass

    def _get_json_sync(self, url: str, etag: str | None = None) -> tuple[int, str, Any]:
        req = urllib.request.Request(url, headers=self._headers(etag=etag))
        try:
            with _opener_plain.open(req, timeout=30) as resp:
                self._note_rate_limit(resp.headers)
                return resp.status, resp.headers.get("etag") or "", json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            self._note_rate_limit(exc.headers)
            if exc.code == 304:
                return 304, etag or "", None
            if exc.code == 404:
                raise GitHubError("Repo not found. Check the name; private repos need a GitHub token in Releases settings.") from exc
            if exc.code in (401, 403) and (exc.headers.get("x-ratelimit-remaining") == "0"):
                raise GitHubError("GitHub rate limit reached. Add a GitHub token in Releases settings for 5,000 checks/hour.") from exc
            if exc.code == 401:
                raise GitHubError("GitHub rejected the token. Check it in Releases settings.") from exc
            raise GitHubError(f"GitHub returned HTTP {exc.code} for {url}") from exc
        except urllib.error.URLError as exc:
            raise GitHubError(f"Couldn't reach GitHub: {exc.reason}") from exc

    async def get_repo(self, slug: str) -> dict[str, Any]:
        _, _, data = await asyncio.to_thread(self._get_json_sync, f"{API_BASE}/repos/{normalize_slug(slug)}")
        return {"slug": data.get("full_name", slug), "private": bool(data.get("private")),
                "description": data.get("description") or ""}

    async def fetch_releases(self, slug: str, etag: str | None = None, per_page: int = 20) -> tuple[bool, str, list[dict[str, Any]]]:
        """(not_modified, etag, releases). An unchanged repo answers 304 and uses no quota."""
        status, new_etag, data = await asyncio.to_thread(
            self._get_json_sync, f"{API_BASE}/repos/{normalize_slug(slug)}/releases?per_page={per_page}", etag
        )
        if status == 304:
            return True, new_etag, []
        return False, new_etag, data or []

    async def fetch_release(self, slug: str, release_id: int) -> dict[str, Any]:
        _, _, data = await asyncio.to_thread(
            self._get_json_sync, f"{API_BASE}/repos/{normalize_slug(slug)}/releases/{int(release_id)}"
        )
        return data

    async def fetch_release_by_tag(self, slug: str, tag: str | None) -> dict[str, Any]:
        """A release by its tag, or the latest one when `tag` is None (falling back to
        the newest pre-release if the repo has no stable release)."""
        slug = normalize_slug(slug)
        if tag:
            url = f"{API_BASE}/repos/{slug}/releases/tags/{urllib.parse.quote(tag, safe='')}"
            try:
                _, _, data = await asyncio.to_thread(self._get_json_sync, url)
                return data
            except GitHubError as exc:
                raise GitHubError(f"No release tagged '{tag}' in {slug}.") from exc
        try:
            _, _, data = await asyncio.to_thread(self._get_json_sync, f"{API_BASE}/repos/{slug}/releases/latest")
            return data
        except GitHubError:
            _, _, releases = await self.fetch_releases(slug, per_page=5)
            newest = next((r for r in releases if not r.get("draft")), None)
            if not newest:
                raise GitHubError(f"{slug} has no releases yet.")
            return newest

    def _open_asset_sync(self, asset: dict[str, Any], extra_headers: dict[str, str] | None = None):
        """Open an asset download. Public: the browser URL. With a token: the API URL,
        then follow its redirect by hand without the token."""
        extra = extra_headers or {}
        if self.token() and asset.get("api_url"):
            req = urllib.request.Request(
                asset["api_url"], headers={**self._headers(accept="application/octet-stream"), **extra}
            )
            try:
                return _opener_noredirect.open(req, timeout=60)
            except urllib.error.HTTPError as exc:
                if exc.code in (301, 302, 303, 307, 308) and exc.headers.get("location"):
                    req = urllib.request.Request(exc.headers["location"], headers={"User-Agent": USER_AGENT, **extra})
                    return _opener_plain.open(req, timeout=60)
                raise
        req = urllib.request.Request(asset["browser_download_url"], headers={"User-Agent": USER_AGENT, **extra})
        return _opener_plain.open(req, timeout=60)

    async def fetch_text_asset(self, asset: dict[str, Any]) -> str:
        def _read() -> str:
            with self._open_asset_sync(asset) as resp:
                return resp.read(1024 * 1024).decode("utf-8", "replace")
        return await asyncio.to_thread(_read)

    async def download_asset(
        self,
        asset: dict[str, Any],
        dest: Path,
        on_bytes: Callable[[int], None] | None = None,
        cancel_event: asyncio.Event | None = None,
        pause_event: asyncio.Event | None = None,
    ) -> Path:
        """Download to `dest` via `dest.part`, resuming a partial download with a Range
        request. `on_bytes(n)` is called (in the worker thread) as data arrives."""
        dest.parent.mkdir(parents=True, exist_ok=True)
        part = dest.with_name(dest.name + ".part")
        expected = int(asset.get("size") or 0)
        if dest.is_file() and (not expected or dest.stat().st_size == expected):
            return dest  # already downloaded (e.g. before a restart)

        def _run() -> None:
            have = part.stat().st_size if part.is_file() else 0
            if expected and have == expected:
                return  # finished before a restart; asking for more would be an error
            headers = {"Range": f"bytes={have}-"} if have else {}
            with self._open_asset_sync(asset, headers) as resp:
                mode = "ab" if have and resp.status == 206 else "wb"
                if mode == "wb" and have and on_bytes:
                    on_bytes(-have)  # server ignored the Range: starting over
                with open(part, mode) as fh:
                    while True:
                        while pause_event is not None and not pause_event.is_set():
                            if cancel_event is not None and cancel_event.is_set():
                                break
                            time.sleep(0.25)
                        if cancel_event is not None and cancel_event.is_set():
                            raise asyncio.CancelledError("Release download cancelled")
                        block = resp.read(1024 * 1024)
                        if not block:
                            break
                        fh.write(block)
                        if on_bytes:
                            on_bytes(len(block))

        for attempt in range(1, 6):
            try:
                await asyncio.to_thread(_run)
                break
            except (urllib.error.URLError, ConnectionError, TimeoutError, OSError) as exc:
                if attempt == 5:
                    raise GitHubError(f"Download of {asset.get('name')} kept failing: {exc}") from exc
                await asyncio.sleep(2.0 * attempt)
        got = part.stat().st_size
        if expected and got != expected:
            raise GitHubError(f"{asset.get('name')}: downloaded {got} bytes, GitHub says {expected}")
        part.replace(dest)
        return dest
