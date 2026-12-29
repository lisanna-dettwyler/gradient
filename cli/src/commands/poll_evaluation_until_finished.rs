/*
 * SPDX-FileCopyrightText: 2026 Wavelens GmbH <info@wavelens.io>
 *
 * SPDX-License-Identifier: AGPL-3.0-only
 */

use crate::output::{ExitKind, Output};
use crate::tui::watch::eval_is_terminal;
use connector::api::{AbortReason, EvaluationResponse};
use connector::{Client, ConnectorError};
use std::time::Duration;
use tokio::time::Instant;

const WATCH_POLL: Duration = Duration::from_secs(5);
const LONGEST_RETRY_WAIT_SECS: u64 = 30;

/// The wait before the next attempt of a request that failed `failed` times in a row with a
/// transient error: 2, 4, 8, 16, then 30 seconds, cut to a random 50-100 % of that. `fraction`
/// is the random part, from `0.0` to `1.0`.
///
/// Many clients of one API key lose the server at the same moment, on a restart or when the key
/// reaches its request rate limit. The limit answers `429` with a wait of zero seconds as soon as
/// one request fits again, so a fixed wait sends every client back in the same second, and most
/// get the next `429`. The random part spreads them out, and the growing wait takes load off a
/// server that keeps refusing.
pub(crate) fn retry_wait(failed: u32, fraction: f64) -> Duration {
    let longest = (1u64 << failed.clamp(1, 5)).min(LONGEST_RETRY_WAIT_SECS);
    Duration::from_secs(longest).mul_f64(0.5 + fraction.clamp(0.0, 1.0) / 2.0)
}

/// [`retry_wait`] with a random part of its own.
pub(crate) fn random_retry_wait(failed: u32) -> Duration {
    retry_wait(failed, rand::random::<f64>())
}

pub async fn retry_read<T, Reply>(
    read: impl Fn() -> Reply,
    out: Output,
) -> Result<T, ConnectorError>
where
    Reply: Future<Output = Result<T, ConnectorError>>,
{
    let mut failed: u32 = 0;
    loop {
        match read().await {
            Err(e) if e.is_transient() => {
                if failed == 0 {
                    out.progress(format!("The server did not answer: {e}. Trying again..."));
                }
                failed = failed.saturating_add(1);
                tokio::time::sleep(random_retry_wait(failed)).await;
            }
            settled => return settled,
        }
    }
}

pub async fn poll_evaluation_until_terminal(
    client: &Client,
    evaluation: &str,
    deadline: Option<Instant>,
    mut on_status_change: impl FnMut(&EvaluationResponse),
) -> Result<EvaluationResponse, ConnectorError> {
    let mut last_read: Option<EvaluationResponse> = None;
    loop {
        let polled = client.evals().get(evaluation).await;
        match &polled {
            Ok(eval) => {
                if last_read
                    .as_ref()
                    .is_none_or(|last| last.status != eval.status)
                {
                    on_status_change(eval);
                }
                if eval_is_terminal(eval.status) {
                    return polled;
                }
            }
            Err(e) if !e.is_transient() => return polled,
            Err(_) => {}
        }

        let left = deadline.map(|deadline| deadline.saturating_duration_since(Instant::now()));
        if left.is_some_and(|left| left.is_zero()) {
            return polled.or_else(|e| last_read.ok_or(e));
        }
        if let Ok(eval) = polled {
            last_read = Some(eval);
        }
        tokio::time::sleep(left.map_or(WATCH_POLL, |left| left.min(WATCH_POLL))).await;
    }
}

fn evaluation_status_line_note(eval: &EvaluationResponse) -> Option<String> {
    match &eval.history.abort_reason {
        Some(AbortReason::User) => eval
            .history
            .aborted_by
            .as_ref()
            .map(|user| format!("aborted by {user}")),
        Some(AbortReason::Superseded) => eval.history.superseded_by.as_ref().map(|evaluation| {
            format!("A newer push to the branch replaced this evaluation with {evaluation}")
        }),
        Some(AbortReason::NoConnectedWorkerCanBuildRequiredSystems) => {
            Some("No connected worker can build the required system.".to_owned())
        }
        None if eval_is_terminal(eval.status) => None,
        None => eval
            .history
            .expected_duration_ms
            .map(|ms| format!("about {} minutes on average", ms.div_ceil(60_000))),
    }
}

pub async fn print_status_changes_and_exit(
    client: &Client,
    evaluation: &str,
    timeout: Option<Duration>,
    out: Output,
) -> ! {
    let eval = poll_evaluation_until_terminal(
        client,
        evaluation,
        timeout.map(|timeout| Instant::now() + timeout),
        |eval| {
            out.ok(&serde_json::json!({
                "evaluation": eval.id,
                "status": eval.status,
                "error": eval.error,
                "abort_reason": eval.history.abort_reason,
                "aborted_by": eval.history.aborted_by,
                "superseded_by": eval.history.superseded_by,
                "expected_duration_ms": eval.history.expected_duration_ms,
            }));
            let line = format!("Evaluation {}: {}", eval.id, eval.status);
            out.human(match evaluation_status_line_note(eval) {
                Some(note) => format!("{line} ({note})"),
                None => line,
            });
        },
    )
    .await
    .unwrap_or_else(|e| out.fail(e));

    match ExitKind::exit_kind_from_evaluation_status(eval.status) {
        Some(kind) => {
            if let Some(error) = eval.error.as_deref().filter(|_| !out.is_json()) {
                out.progress(error);
            }
            kind.exit_with_code_without_printing()
        }
        None => out.err(
            ExitKind::EvaluationTimeout,
            format!(
                "Evaluation {evaluation} still in {} after {} seconds.",
                eval.status,
                timeout.unwrap_or_default().as_secs()
            ),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_retry_wait_doubles_up_to_thirty_seconds() {
        let longest: Vec<u64> = (1..=7)
            .map(|failed| retry_wait(failed, 1.0).as_secs())
            .collect();
        assert_eq!(longest, [2, 4, 8, 16, 30, 30, 30]);
        assert_eq!(retry_wait(u32::MAX, 1.0), Duration::from_secs(30));
    }

    #[test]
    fn the_random_part_keeps_at_least_half_of_the_wait() {
        assert_eq!(retry_wait(1, 0.0), Duration::from_secs(1));
        assert_eq!(retry_wait(3, 0.5), Duration::from_secs(6));
        assert_eq!(retry_wait(5, 0.0), Duration::from_secs(15));
        // a fraction outside 0..=1 cannot shorten or lengthen the wait past its bounds
        assert_eq!(retry_wait(2, -1.0), Duration::from_secs(2));
        assert_eq!(retry_wait(2, 7.0), Duration::from_secs(4));
    }

    #[test]
    fn random_waits_stay_inside_their_bounds() {
        for failed in 1..=6 {
            let longest = retry_wait(failed, 1.0);
            for _ in 0..200 {
                let wait = random_retry_wait(failed);
                assert!(wait >= longest / 2 && wait <= longest, "{failed}: {wait:?}");
            }
        }
    }
}
