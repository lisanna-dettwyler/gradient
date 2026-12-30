/*
 * SPDX-FileCopyrightText: 2026 Wavelens GmbH <info@wavelens.io>
 *
 * SPDX-License-Identifier: AGPL-3.0-only
 */

use crate::*;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Debug, utoipa::ToSchema)]
pub struct BlobsResponse {
    pub uploaded: usize,
    pub remaining: usize,
}

#[derive(Serialize, Deserialize, Debug, Clone, utoipa::ToSchema)]
pub struct InputOverrideBody {
    pub input_name: String,
    pub url: String,
}

#[derive(Serialize, Deserialize, Debug, Default, utoipa::ToSchema)]
pub struct DispatchRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system: Option<String>,
    #[serde(default)]
    pub input_overrides: Vec<InputOverrideBody>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<RunOptions>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<BaseCommitRequest>,
    /// See [`SourceFinalize::rev`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rev: Option<String>,
    /// See [`SourceFinalize::last_modified`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_modified: Option<i64>,
    /// See [`SourceFinalize::dir`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dir: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, utoipa::ToSchema)]
pub struct BaseCommitRequest {
    pub repository: String,
    pub commit: String,
}

#[derive(Serialize, Deserialize, Debug, Clone, utoipa::ToSchema)]
pub struct DispatchResponse {
    pub evaluation: EvaluationId,
    pub task: TaskId,
    pub commit: CommitId,
    pub cache: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, utoipa::ToSchema)]
pub struct ManifestRequest {
    pub project: String,
    pub files: Vec<ManifestEntry>,
}

#[derive(Serialize, Deserialize, Debug, utoipa::ToSchema)]
pub struct ManifestResponse {
    pub session: UploadSessionId,
    pub missing: Vec<String>,
}

#[derive(Deserialize, Serialize, Default, utoipa::ToSchema)]
pub struct SourceFinalize {
    #[serde(default)]
    pub target: Option<String>,
    #[serde(default)]
    pub system: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub input_overrides: Vec<InputOverrideBody>,
    #[serde(default)]
    pub run: Option<RunOptions>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<BaseCommitRequest>,
    /// The checkout's HEAD commit (40 hex characters) when the uploaded tracked files are that
    /// commit's tree, so `self.rev` of the uploaded flake reads the same as in the checkout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rev: Option<String>,
    /// The HEAD commit's time in seconds since the epoch, so `self.lastModified` of the
    /// uploaded flake reads the same as in the checkout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_modified: Option<i64>,
    /// The blake3 hash of the source NAR, 64 hex characters, when the project already holds
    /// that source (`GET /build-requests/source/by-hash/{hash}` answered `present`). With no
    /// chunks staged under the upload id, the build request is then created from the recorded
    /// source NAR, and nothing is uploaded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_hash: Option<String>,
    /// The directory of the flake inside the uploaded source, relative to its top, like `dir`
    /// in a flake reference (`members/first`). `target` then names outputs of that flake, it is
    /// evaluated with its own `flake.lock`, and its relative `path:` inputs are read from the
    /// uploaded source. Without it the flake at the top of the source is evaluated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dir: Option<String>,
}

/// Whether the project holds the source NAR of a content hash.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum SourceLookupState {
    /// A build request was finalized from this source: finalize with `source_hash` and skip
    /// the upload.
    Present,
    /// Another caller is uploading or finalizing this source: ask again, with `wait`, or
    /// upload.
    InFlight,
    /// Nothing is known about this source: upload it.
    Absent,
}

#[derive(Serialize, Deserialize, Debug, Clone, utoipa::ToSchema)]
pub struct SourceLookupResponse {
    pub state: SourceLookupState,
    /// The stored source path, with `present`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store_path: Option<String>,
    /// The size of the NAR in bytes, with `present`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nar_size: Option<u64>,
}

#[derive(Serialize, Deserialize, Debug, Clone, utoipa::ToSchema)]
pub struct ManifestEntry {
    pub path: String,
    pub hash: String,
    pub size: i64,
}
