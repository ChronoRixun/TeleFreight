from __future__ import annotations

from typing import Literal, Optional
from pydantic import BaseModel, Field


JobStatus = Literal[
    "queued",
    "splitting",
    "hashing",
    "running",
    "paused",
    "flood_wait",
    "extracting",  # download jobs: 7-Zip extracting the downloaded archive
    "fetching",    # release jobs: downloading the release's files from GitHub
    "completed",
    "failed",
    "cancelled",
]

PartStatus = Literal[
    "queued",
    "uploading",
    "staged",
    "committing",
    "posted",
    "downloading",  # download jobs
    "saved",        # download jobs: file complete on disk
    "failed",
    "cancelled",
]


class SettingsUpdate(BaseModel):
    api_id: Optional[int] = None
    api_hash: Optional[str] = None
    seven_zip_path: Optional[str] = None
    staging_dir: Optional[str] = None
    default_workers_per_file: Optional[int] = Field(default=None, ge=1, le=20)
    default_parallel_files: Optional[int] = Field(default=None, ge=1, le=6)
    max_total_sockets: Optional[int] = Field(default=None, ge=2, le=28)
    commit_cooldown_s: Optional[float] = Field(default=None, ge=0.5, le=30.0)
    auto_stepdown_on_flood: Optional[bool] = None
    # Releases
    github_token: Optional[str] = None
    release_watch_enabled: Optional[bool] = None
    release_poll_minutes: Optional[int] = Field(default=None, ge=1, le=1440)
    release_default_channel_id: Optional[str] = None
    release_default_channel_title: Optional[str] = None
    # Stable bundles
    bundle_watch_enabled: Optional[bool] = None
    bundle_watch_dir: Optional[str] = None
    bundle_channel_id: Optional[str] = None
    bundle_channel_title: Optional[str] = None
    bundle_test_channel_id: Optional[str] = None
    bundle_test_channel_title: Optional[str] = None
    bundle_marker: Optional[str] = Field(default=None, min_length=1, max_length=100)
    bundle_include: Optional[str] = None
    bundle_exclude: Optional[str] = None
    bundle_readme_as_file: Optional[bool] = None
    bundle_post_manifest: Optional[bool] = None
    bundle_announcement: Optional[bool] = None
    bundle_caption_style: Optional[Literal["full", "name"]] = None


class BundlePostRequest(BaseModel):
    folder: str = Field(..., min_length=1)  # the dated folder's name
    mode: Literal["post", "dry_run", "test"] = "post"


class ReleaseRepoRequest(BaseModel):
    """Add (slug required) or edit a watched GitHub repo. Unset fields stay as they are."""
    slug: Optional[str] = None
    enabled: Optional[bool] = None
    watch_stable: Optional[bool] = None
    watch_prereleases: Optional[bool] = None
    include_globs: Optional[str] = None
    exclude_globs: Optional[str] = None
    target_channel_id: Optional[str] = None
    target_channel_title: Optional[str] = None
    prerelease_channel_id: Optional[str] = None
    prerelease_channel_title: Optional[str] = None
    verify_sha256: Optional[bool] = None
    post_notes: Optional[bool] = None


class ReleasePreviewRequest(BaseModel):
    slug: str
    include_globs: str = ""
    exclude_globs: str = ""


class PostReleaseRequest(BaseModel):
    release_id: int
    dry_run: bool = False


class ReleaseLinkPreviewRequest(BaseModel):
    url: str = Field(..., min_length=3)


class ReleaseLinkPostRequest(BaseModel):
    url: str = Field(..., min_length=3)
    release_id: int
    asset_names: list[str] = Field(default_factory=list, max_length=500)
    channel_id: str = ""
    channel_title: str = ""
    post_notes: bool = True
    verify_sha256: bool = True
    dry_run: bool = False


class ImportReleaseRelayRequest(BaseModel):
    folder: Optional[str] = None


class AuthCredentialsRequest(BaseModel):
    api_id: int
    api_hash: str


class AuthStartRequest(BaseModel):
    phone: str


class AuthVerifyRequest(BaseModel):
    code: str
    password: Optional[str] = None


class CreateJobRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=200)
    mode: Literal["presplit", "autosplit"] = "presplit"
    source_path: str
    selected_files: Optional[list[str]] = None
    target_channel_id: str
    target_channel_title: str = ""
    caption_template: str = "{job_name} — Part {index_pad}/{total_pad}\n{filename} ({size_human})"
    workers_per_file: int = Field(default=8, ge=1, le=20)
    parallel_files: int = Field(default=2, ge=1, le=6)
    commit_cooldown_s: float = Field(default=3.0, ge=0.5, le=30.0)
    split_volume_mb: int = Field(default=3900, ge=10, le=3980)
    compression_level: int = Field(default=0, ge=0, le=5)
    compute_sha256: bool = False
    post_manifest: bool = True
    cleanup_staging: bool = False
    dry_run: bool = False


class CreateDownloadRequest(BaseModel):
    chat_id: str = Field(..., min_length=1)
    chat_title: str = ""
    message_ids: list[int] = Field(..., min_length=1, max_length=1000)
    dest_dir: str = Field(..., min_length=1)
    name: str = Field(default="", max_length=200)
    # Telegram stalls downloads above ~4 connections per account (tested 2026-12-09),
    # so the defaults are much lower than for uploads.
    workers_per_file: int = Field(default=4, ge=1, le=20)
    parallel_files: int = Field(default=1, ge=1, le=6)
    verify_sha256: bool = True
    extract: bool = False                 # run 7-Zip on the archive(s) once downloaded
    delete_after_extract: bool = False    # then delete the volumes, only after a clean extract


class TuneJobRequest(BaseModel):
    workers_per_file: Optional[int] = Field(default=None, ge=1, le=20)
    parallel_files: Optional[int] = Field(default=None, ge=1, le=6)
    commit_cooldown_s: Optional[float] = Field(default=None, ge=0.5, le=30.0)


class ScanSourceRequest(BaseModel):
    path: str
    mode: Literal["presplit", "autosplit"] = "presplit"
    split_volume_mb: int = Field(default=3900, ge=10, le=3980)
    include_extensions: Optional[list[str]] = None
