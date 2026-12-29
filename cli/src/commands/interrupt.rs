/*
 * SPDX-FileCopyrightText: 2026 Wavelens GmbH <info@wavelens.io>
 *
 * SPDX-License-Identifier: AGPL-3.0-only
 */

//! Ctrl-C and SIGTERM while `gradient build` or `gradient run` follows an evaluation: a CI system
//! that cancels a step or ends it at its time limit sends SIGTERM, and the evaluation would keep
//! running on the cluster without this. Both signals abort the evaluation and exit non-zero.

use crate::output::Output;
use std::process::exit;

pub(crate) const INTERRUPTED_EXIT_CODE: i32 = 130;

/// Resolves on Ctrl-C (SIGINT) or, on Unix, SIGTERM.
pub(crate) async fn interrupted() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = match signal(SignalKind::terminate()) {
            Ok(terminate) => terminate,
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
                return;
            }
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

pub(crate) async fn abort_evaluation(
    client: &connector::Client,
    evaluation: &str,
    out: Output,
) -> ! {
    out.progress(format!("Aborting evaluation {evaluation}..."));
    if let Err(e) = client.evals().abort(evaluation, false).await {
        out.progress(format!("Failed to abort evaluation {evaluation}: {e}"));
    }
    exit(INTERRUPTED_EXIT_CODE)
}
