/*
 * SPDX-FileCopyrightText: 2026 Wavelens GmbH <info@wavelens.io>
 *
 * SPDX-License-Identifier: AGPL-3.0-only
 */

use crate::refusal::{Refusal, RefusalStatus};

#[derive(Debug, thiserror::Error)]
pub(crate) enum BuildRequestRefusal {
    #[error("Manifest must contain at least one file")]
    ManifestEmpty,
    #[error("Duplicate path in manifest: {path}")]
    DuplicateManifestPath { path: String },
    #[error("Negative size for {path}")]
    NegativeFileSize { path: String },
    #[error("Manifest total size overflows i64")]
    ManifestSizeOverflow,
    #[error("Manifest total size exceeds limit of {limit} bytes")]
    ManifestTooLarge { limit: usize },
    #[error("Upload session already dispatched")]
    UploadSessionAlreadyDispatched,
    #[error("Upload session expired")]
    UploadSessionExpired,
    #[error("{count} blobs still missing")]
    BlobsStillMissing { count: usize },
    #[error("Specify at most one of `ref` and `rev`")]
    RefAndRevTogether,
    #[error("`rev` must be a 40-character hex hash")]
    InvalidRev,
    #[error(
        "`dir` must name a directory inside the uploaded source, like `members/first`: {reason}"
    )]
    InvalidFlakeDirectory { reason: String },
    #[error("Set `source.commit` to a 40-character hexadecimal hash")]
    InvalidCommitHash,
    #[error("Invalid repository URL: {reason}")]
    InvalidRepositoryUrl { reason: String },
    #[error(
        "The project SSH key works for repositories in the project's tasks and for hosts in the project setting `git_credential_hosts` only. Add the host of this repository to the setting, or use an HTTPS URL for public repositories."
    )]
    SshRepositoryNotAllowed,
    #[error("Invalid multipart payload: {reason}")]
    InvalidMultipartPayload { reason: String },
    #[error("Missing field name")]
    MissingFieldName,
    #[error("hash not in session.missing: {name}")]
    BlobNotExpected { name: String },
    #[error("Failed to read field bytes: {reason}")]
    UnreadableFieldBytes { reason: String },
    #[error("The size of {name} does not match the size in the manifest")]
    BlobSizeMismatch { name: String },
    #[error("hash mismatch for {name}")]
    BlobHashMismatch { name: String },
    #[error("missing `nar` field")]
    MissingNarField,
    #[error("empty `nar` field")]
    EmptyNarField,
    #[error(transparent)]
    SourceArchive(#[from] gradient_storage::source_nar::SourceArchiveRefusal),
    #[error("invalid upload id")]
    InvalidUploadId,
    #[error("source upload exceeds max size of {max} bytes")]
    SourceUploadTooLarge { max: u64 },
    #[error("no staged source upload: {reason}")]
    NoStagedSourceUpload { reason: String },
    #[error("empty source upload")]
    EmptySourceUpload,
    #[error("invalid source hash: give the 64 hexadecimal characters of the NAR's blake3 hash")]
    InvalidSourceHash,
    #[error(
        "no recorded source NAR for this hash in the project: upload the source and finalize without `source_hash`"
    )]
    SourceNotRecorded,
    #[error("every writable cache of the project is full")]
    CacheStorageFull,
    #[error("{}", gradient_db::caches::capacity::UPLOAD_STORAGE_LIMIT_ERROR)]
    UploadStorageLimitReachedForUser,
    #[error(
        "There are already {limit} pending build requests for this exec job. Wait for one request to finish."
    )]
    TooManyUnfinishedBuildRequests { limit: u32 },
    #[error("A build request from an exec job can nest up to {limit} levels.")]
    BuildRequestTooDeep { limit: u32 },
    #[error(
        "Set `rev` to a full commit hash. The server doesn't resolve branches or tags for jobs from fork pull requests that maintainers have not approved."
    )]
    RevRequired,
}

impl Refusal for BuildRequestRefusal {
    fn status(&self) -> RefusalStatus {
        match self {
            Self::UploadSessionAlreadyDispatched
            | Self::BlobsStillMissing { .. }
            | Self::CacheStorageFull
            | Self::UploadStorageLimitReachedForUser
            | Self::TooManyUnfinishedBuildRequests { .. }
            | Self::BuildRequestTooDeep { .. } => RefusalStatus::Conflict,
            Self::UploadSessionExpired => RefusalStatus::Gone,
            Self::SourceNotRecorded => RefusalStatus::NotFound,
            Self::RevRequired => RefusalStatus::Forbidden,
            Self::ManifestSizeOverflow
            | Self::ManifestTooLarge { .. }
            | Self::SourceUploadTooLarge { .. } => RefusalStatus::PayloadTooLarge,
            Self::ManifestEmpty
            | Self::DuplicateManifestPath { .. }
            | Self::NegativeFileSize { .. }
            | Self::RefAndRevTogether
            | Self::InvalidRev
            | Self::InvalidFlakeDirectory { .. }
            | Self::InvalidCommitHash
            | Self::InvalidRepositoryUrl { .. }
            | Self::SshRepositoryNotAllowed
            | Self::InvalidMultipartPayload { .. }
            | Self::MissingFieldName
            | Self::BlobNotExpected { .. }
            | Self::UnreadableFieldBytes { .. }
            | Self::BlobSizeMismatch { .. }
            | Self::BlobHashMismatch { .. }
            | Self::MissingNarField
            | Self::EmptyNarField
            | Self::SourceArchive(_)
            | Self::InvalidUploadId
            | Self::NoStagedSourceUpload { .. }
            | Self::EmptySourceUpload
            | Self::InvalidSourceHash => RefusalStatus::BadRequest,
        }
    }
}
