// SPDX-FileCopyrightText: 2026 Wavelens GmbH <info@wavelens.io>
// SPDX-License-Identifier: AGPL-3.0-only

use crate::api::{
    ChunkReceived, DispatchResponse, SourceFinalize, SourceLookupResponse, SourceLookupState,
};
use crate::{Client, ConnectorError, UploadResend, http};
use bytes::Bytes;
use reqwest::Method;
use reqwest::header::{CONTENT_LENGTH, CONTENT_TYPE};
use std::fmt;
use std::time::{Duration, Instant};

/// A staged source NAR goes up in slices of this size.
pub const SOURCE_UPLOAD_CHUNK_SIZE: usize = 32 * 1024 * 1024;
/// One lookup holds its answer this long while another caller's upload is in flight (the
/// server's bound per request); the client asks again until its own bound.
const LOOKUP_WAIT: Duration = Duration::from_secs(60);

/// Whether a source NAR the server already holds is uploaded again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceReuse {
    /// Upload without asking the server.
    Never,
    /// Ask the server for the source by its hash first and, while another caller uploads it,
    /// wait up to this long for that upload before uploading too.
    WaitUpTo(Duration),
}

/// Where the source of the build request comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceSubmission {
    /// The project holds the NAR: finalize the upload id with `source_hash`, nothing staged.
    Reused { store_path: String },
    /// The NAR is staged under the upload id: finalize it.
    Uploaded,
}

/// What happens while a source is submitted, for the caller's progress output.
#[derive(Debug)]
pub enum SourceUploadEvent<'a> {
    /// The chunk at `offset` of `total` bytes is sent again.
    Resend {
        offset: u64,
        total: u64,
        resend: &'a UploadResend,
    },
    /// The lookup by hash is sent again.
    LookupResend { resend: &'a UploadResend },
    /// The project holds the NAR; nothing is uploaded.
    Reused { store_path: &'a str },
    /// Another caller uploads the same NAR; this one waits for it, `elapsed` so far.
    Waiting { elapsed: Duration, bound: Duration },
    /// The NAR is uploaded after all, for `reason`.
    Uploading { reason: &'a str },
}

#[derive(Debug)]
pub enum SourceUploadError {
    /// The server stayed at `received` of `total` bytes after a chunk at that offset.
    Stalled {
        received: u64,
        total: u64,
    },
    Connector(ConnectorError),
}

impl From<ConnectorError> for SourceUploadError {
    fn from(error: ConnectorError) -> Self {
        Self::Connector(error)
    }
}

impl fmt::Display for SourceUploadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stalled { received, total } => write!(
                f,
                "Source upload stalled: server stayed at {received} of {total} bytes"
            ),
            Self::Connector(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for SourceUploadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Stalled { .. } => None,
            Self::Connector(error) => Some(error),
        }
    }
}

pub struct BuildRequestsApi<'a>(pub(crate) &'a Client);

impl BuildRequestsApi<'_> {
    /// Asks whether `project` holds the source NAR with the blake3 `hash`. With `claim` (the
    /// upload id this caller stages the NAR under next), an absent hash is marked as in
    /// flight for that upload; `wait` holds the answer while another caller's upload of it is
    /// in flight (the server caps it at a minute). A refused or unanswered request is sent
    /// again (see `send_upload`).
    pub async fn lookup_source(
        &self,
        hash: &str,
        project: &str,
        claim: Option<&str>,
        wait: Duration,
        on_resend: &(dyn Fn(&UploadResend) + Sync),
    ) -> Result<SourceLookupResponse, ConnectorError> {
        let timer = http::TransferNoProgressTimer::new(wait + self.0.timeout());
        let res = http::send_upload(
            &timer,
            || {
                let request = self
                    .0
                    .authenticated_request_without_time_limit(
                        Method::GET,
                        &["build-requests", "source", "by-hash", hash],
                    )?
                    .query(&[("project", project)])
                    .query(&[("wait", wait.as_secs())]);
                Ok(match claim {
                    Some(upload) => request.query(&[("claim", upload)]),
                    None => request,
                })
            },
            on_resend,
        )
        .await?;
        http::decode(res).await
    }

    /// Stages `nar` under `upload` in chunks, each sent again when refused or unanswered;
    /// `on_event` hears of every resend.
    pub async fn upload_source_nar(
        &self,
        upload: &str,
        project: &str,
        nar: Bytes,
        on_event: &(dyn Fn(SourceUploadEvent<'_>) + Sync),
    ) -> Result<(), SourceUploadError> {
        let total = nar.len() as u64;
        let mut offset = 0u64;
        while offset < total {
            let end = (offset as usize + SOURCE_UPLOAD_CHUNK_SIZE).min(nar.len());
            let chunk = nar.slice(offset as usize..end);
            let on_resend = |resend: &UploadResend| {
                on_event(SourceUploadEvent::Resend {
                    offset,
                    total,
                    resend,
                });
            };
            let received = self
                .upload_source_chunk(upload, project, offset, chunk, &on_resend)
                .await?;
            if received <= offset {
                return Err(SourceUploadError::Stalled { received, total });
            }
            offset = received;
        }
        Ok(())
    }

    /// Gets the source NAR with the blake3 `hash` to the project with one upload at most:
    /// a NAR the project holds is reused, an upload in flight by another caller is waited
    /// for (up to the bound in `reuse`), otherwise `nar` is called for the bytes, which are
    /// staged under `upload`: a caller that does not upload never holds the NAR. A server
    /// without the lookup, or a lookup that fails, means an upload as before.
    pub async fn reuse_or_upload_source(
        &self,
        upload: &str,
        project: &str,
        hash: &str,
        nar: impl FnOnce() -> Bytes,
        reuse: SourceReuse,
        on_event: &(dyn Fn(SourceUploadEvent<'_>) + Sync),
    ) -> Result<SourceSubmission, SourceUploadError> {
        let bound = match reuse {
            SourceReuse::Never => {
                self.upload_source_nar(upload, project, nar(), on_event)
                    .await?;
                return Ok(SourceSubmission::Uploaded);
            }
            SourceReuse::WaitUpTo(bound) => bound,
        };
        let started = Instant::now();
        let mut wait = Duration::ZERO;
        let mut waited = false;
        let on_resend =
            |resend: &UploadResend| on_event(SourceUploadEvent::LookupResend { resend });
        loop {
            match self
                .lookup_source(hash, project, Some(upload), wait, &on_resend)
                .await
            {
                Ok(SourceLookupResponse {
                    state: SourceLookupState::Present,
                    store_path,
                    ..
                }) => {
                    let store_path = store_path.unwrap_or_default();
                    on_event(SourceUploadEvent::Reused {
                        store_path: &store_path,
                    });
                    return Ok(SourceSubmission::Reused { store_path });
                }
                Ok(SourceLookupResponse {
                    state: SourceLookupState::Absent,
                    ..
                }) => {
                    if waited {
                        on_event(SourceUploadEvent::Uploading {
                            reason: "the other upload of this source ended without a record",
                        });
                    }
                    break;
                }
                Ok(SourceLookupResponse {
                    state: SourceLookupState::InFlight,
                    ..
                }) => {
                    let elapsed = started.elapsed();
                    if elapsed >= bound {
                        on_event(SourceUploadEvent::Uploading {
                            reason: "the other upload of this source did not end in time",
                        });
                        break;
                    }
                    waited = true;
                    on_event(SourceUploadEvent::Waiting { elapsed, bound });
                    wait = LOOKUP_WAIT.min(bound - elapsed);
                }
                Err(ConnectorError::Api { status, .. })
                    if status == reqwest::StatusCode::NOT_FOUND =>
                {
                    on_event(SourceUploadEvent::Uploading {
                        reason: "this server does not look sources up by hash",
                    });
                    break;
                }
                Err(error @ ConnectorError::Unauthorized(_)) => return Err(error.into()),
                Err(error) => {
                    let reason = format!("the lookup by hash failed: {error}");
                    on_event(SourceUploadEvent::Uploading { reason: &reason });
                    break;
                }
            }
        }
        self.upload_source_nar(upload, project, nar(), on_event)
            .await?;
        Ok(SourceSubmission::Uploaded)
    }

    /// Sends one chunk of a staged source upload. A refused or unanswered request is sent again
    /// at the same offset (see `send_upload`); `on_resend` hears of every such attempt.
    pub async fn upload_source_chunk(
        &self,
        upload: &str,
        project: &str,
        offset: u64,
        chunk: Bytes,
        on_resend: &(dyn Fn(&UploadResend) + Sync),
    ) -> Result<u64, ConnectorError> {
        let timer = self.0.upload_chunk_no_progress_timer();
        let res = http::send_upload(
            &timer,
            || {
                Ok(self
                    .0
                    .authenticated_request_without_time_limit(
                        Method::PUT,
                        &["build-requests", "source", upload, "chunk"],
                    )?
                    .query(&[("offset", offset)])
                    .query(&[("project", project)])
                    .header(CONTENT_TYPE, "application/octet-stream")
                    .header(CONTENT_LENGTH, chunk.len())
                    .body(timer.request_body_stream_from_bytes_recording_progress(chunk.clone())))
            },
            on_resend,
        )
        .await?;
        let received: ChunkReceived = http::decode(res).await?;
        Ok(received.received)
    }

    /// Finalizes a staged source upload into an evaluation. A refused or unanswered request is
    /// sent again (see `send_upload`); the server answers a repeated finalize of an upload it has
    /// already taken with the same evaluation.
    pub async fn finalize_source(
        &self,
        upload: &str,
        project: &str,
        body: SourceFinalize,
        on_resend: &(dyn Fn(&UploadResend) + Sync),
    ) -> Result<DispatchResponse, ConnectorError> {
        let res = http::send_upload(
            &self.0.upload_complete_no_progress_timer(),
            || {
                Ok(self
                    .0
                    .authenticated_request_without_time_limit(
                        Method::POST,
                        &["build-requests", "source", upload, "finalize"],
                    )?
                    .query(&[("project", project)])
                    .json(&body))
            },
            on_resend,
        )
        .await?;
        http::decode(res).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::InputOverrideBody;

    #[test]
    fn input_overrides_skipped_when_empty_and_present_when_set() {
        let empty = SourceFinalize::default();
        assert!(
            !serde_json::to_string(&empty)
                .unwrap()
                .contains("input_overrides")
        );
        let set = SourceFinalize {
            input_overrides: vec![InputOverrideBody {
                input_name: "nixpkgs".into(),
                url: "github:NixOS/nixpkgs".into(),
            }],
            ..Default::default()
        };
        assert!(serde_json::to_string(&set).unwrap().contains("nixpkgs"));
    }
}
