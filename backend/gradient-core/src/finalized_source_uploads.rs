/*
 * SPDX-FileCopyrightText: 2026 Wavelens GmbH <info@wavelens.io>
 *
 * SPDX-License-Identifier: AGPL-3.0-only
 */

//! Replies of source-upload finalize requests, kept for a day. A finalize of a large source NAR
//! can run longer than the idle timeout of a load balancer in front of the server; the client's
//! connection is cut, the server finishes the evaluation detached and drops the staged upload,
//! and a repeated finalize from the client met "no staged source upload" while the evaluation
//! ran without it. With the reply kept, the repeated request gets the same evaluation: at once
//! after a finished finalize, after the end of a running one.

use gradient_api_types::DispatchResponse;
use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use uuid::Uuid;

const KEEP_REPLIES: Duration = Duration::from_secs(24 * 60 * 60);

/// The finalize replies of one server instance, by upload owner and upload id.
#[derive(Debug, Default)]
pub struct FinalizedSourceUploads {
    uploads: Mutex<HashMap<(Uuid, String), FinalizeState>>,
}

/// Sends the reply of a running finalize to the repeated requests waiting for it; dropped
/// without a reply when the finalize fails.
pub type FinalizeReply = watch::Sender<Option<DispatchResponse>>;

#[derive(Debug, Clone)]
enum FinalizeState {
    Running(watch::Receiver<Option<DispatchResponse>>),
    Finished {
        at: Instant,
        response: DispatchResponse,
    },
}

impl FinalizedSourceUploads {
    /// Marks the finalize of `upload` by `owner` as running and prunes replies older than a day.
    pub fn start(&self, owner: Uuid, upload: &str) -> FinalizeReply {
        let (reply, waiting) = watch::channel(None);
        let mut uploads = self.uploads.lock().unwrap_or_else(PoisonError::into_inner);
        let now = Instant::now();
        uploads.retain(|_, state| match state {
            FinalizeState::Finished { at, .. } => now.duration_since(*at) < KEEP_REPLIES,
            FinalizeState::Running(_) => true,
        });
        uploads.insert((owner, upload.to_owned()), FinalizeState::Running(waiting));
        reply
    }

    /// Keeps the reply of a finalize that ended well and hands it to the requests waiting for it.
    pub fn finished(
        &self,
        owner: Uuid,
        upload: &str,
        reply: &FinalizeReply,
        response: &DispatchResponse,
    ) {
        self.uploads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(
                (owner, upload.to_owned()),
                FinalizeState::Finished {
                    at: Instant::now(),
                    response: response.clone(),
                },
            );
        let _ = reply.send(Some(response.clone()));
    }

    /// Forgets a running finalize that failed: its staged upload is restored or gone, and a
    /// repeated request takes the normal path. The requests waiting for its reply get none.
    pub fn failed(&self, owner: Uuid, upload: &str) {
        let mut uploads = self.uploads.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(FinalizeState::Running(_)) = uploads.get(&(owner, upload.to_owned())) {
            uploads.remove(&(owner, upload.to_owned()));
        }
    }

    /// The reply of an earlier finalize of `upload` by `owner`: at once when it ended well,
    /// after the end of a running one; `None` when there was none or it failed.
    pub async fn reply_of_earlier_finalize(
        &self,
        owner: Uuid,
        upload: &str,
    ) -> Option<DispatchResponse> {
        let state = self
            .uploads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(owner, upload.to_owned()))
            .cloned()?;
        match state {
            FinalizeState::Finished { response, .. } => Some(response),
            FinalizeState::Running(mut waiting) => waiting
                .wait_for(|reply| reply.is_some())
                .await
                .ok()
                .and_then(|reply| reply.clone()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gradient_entity::ids::{CommitId, EvaluationId, TaskId};

    fn response() -> DispatchResponse {
        DispatchResponse {
            evaluation: EvaluationId::from(Uuid::nil()),
            task: TaskId::from(Uuid::nil()),
            commit: CommitId::from(Uuid::nil()),
            cache: None,
        }
    }

    #[tokio::test]
    async fn an_unknown_upload_has_no_reply() {
        let uploads = FinalizedSourceUploads::default();
        assert!(
            uploads
                .reply_of_earlier_finalize(Uuid::nil(), "u")
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn a_repeated_request_waits_for_the_running_finalize_and_gets_its_reply() {
        let uploads = std::sync::Arc::new(FinalizedSourceUploads::default());
        let reply = uploads.start(Uuid::nil(), "u");
        let waiting = tokio::spawn({
            let uploads = std::sync::Arc::clone(&uploads);
            async move { uploads.reply_of_earlier_finalize(Uuid::nil(), "u").await }
        });
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        uploads.finished(Uuid::nil(), "u", &reply, &response());
        let got = waiting
            .await
            .unwrap()
            .expect("the reply of the finished finalize");
        assert_eq!(got.evaluation, response().evaluation);
        // and again, now at once
        assert!(
            uploads
                .reply_of_earlier_finalize(Uuid::nil(), "u")
                .await
                .is_some()
        );
    }

    #[tokio::test]
    async fn a_failed_finalize_leaves_no_reply() {
        let uploads = FinalizedSourceUploads::default();
        let reply = uploads.start(Uuid::nil(), "u");
        uploads.failed(Uuid::nil(), "u");
        drop(reply);
        assert!(
            uploads
                .reply_of_earlier_finalize(Uuid::nil(), "u")
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn the_reply_is_kept_per_owner_and_upload() {
        let uploads = FinalizedSourceUploads::default();
        let reply = uploads.start(Uuid::nil(), "u");
        uploads.finished(Uuid::nil(), "u", &reply, &response());
        assert!(
            uploads
                .reply_of_earlier_finalize(Uuid::max(), "u")
                .await
                .is_none()
        );
        assert!(
            uploads
                .reply_of_earlier_finalize(Uuid::nil(), "other")
                .await
                .is_none()
        );
    }
}
