// SPDX-FileCopyrightText: 2026 Wavelens GmbH <info@wavelens.io>
// SPDX-License-Identifier: AGPL-3.0-only

use crate::api::{ChunkReceived, DispatchResponse, SourceFinalize};
use crate::{Client, ConnectorError, UploadResend, http};
use bytes::Bytes;
use reqwest::Method;
use reqwest::header::{CONTENT_LENGTH, CONTENT_TYPE};

pub struct BuildRequestsApi<'a>(pub(crate) &'a Client);

impl BuildRequestsApi<'_> {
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
