/*
 * SPDX-FileCopyrightText: 2026 Wavelens GmbH <info@wavelens.io>
 *
 * SPDX-License-Identifier: AGPL-3.0-only
 */

use crate::commands::poll_evaluation_until_finished::{random_retry_wait, retry_read};
use crate::logfmt;
use crate::output::Output;
use crate::tui::watch::eval_is_terminal;
use connector::ConnectorError;
use connector::api::EvaluationMessageResponse;
use futures::StreamExt;
use futures::pin_mut;
use std::collections::HashSet;
use std::time::Duration;

/// How often a followed evaluation's messages are read while its build log streams. Every
/// follower of an evaluation sends this request for as long as the evaluation runs, so with
/// hundreds of `gradient build` calls on one API key it is most of that key's request rate.
const MESSAGES_POLL: Duration = Duration::from_secs(5);

/// Streams the logs of an evaluation until the evaluation ends. The stream gives up after its
/// own reconnect attempts when the server keeps answering with a transient error: its request
/// rate limit (`429`, a CI fan-out of many `gradient build` calls on one API key), a `5xx` or a
/// dropped connection. This then reads the evaluation and opens the stream again while the
/// evaluation is still running, waiting up to 2, 4, 8, 16, then 30 seconds between attempts
/// (see [`random_retry_wait`]); a permanent error ends the stream with that error.
pub async fn stream_eval_logs_while_running(
    client: &connector::Client,
    evaluation: &str,
    out: Output,
) -> Result<(), ConnectorError> {
    let evals = client.evals();
    let mut reopened: u32 = 0;
    loop {
        let error = match stream_eval_logs(client, evaluation, out).await {
            Ok(()) => return Ok(()),
            Err(e) if e.is_transient() => e,
            Err(e) => return Err(e),
        };
        let eval = retry_read(|| evals.get(evaluation), out).await?;
        if eval_is_terminal(eval.status) {
            return Ok(());
        }
        out.progress(reconnect_notice(&error));
        reopened = reopened.saturating_add(1);
        tokio::time::sleep(random_retry_wait(reopened)).await;
    }
}

pub async fn stream_eval_logs(
    client: &connector::Client,
    evaluation: &str,
    out: Output,
) -> Result<(), ConnectorError> {
    let evals = client.evals();
    let stream = evals
        .stream_builds(evaluation, |e| out.progress(reconnect_notice(e)))
        .await?;
    pin_mut!(stream);

    let mut seen: HashSet<String> = HashSet::new();
    let mut filter =
        logfmt::StreamingTerminalEscapeSequenceFilter::new(logfmt::stdout_filter_mode());
    let mut messages = tokio::time::interval(MESSAGES_POLL);

    let outcome = loop {
        tokio::select! {
            item = stream.next() => match item {
                Some(Ok(line)) => print_log(&line, &mut filter, out),
                Some(Err(e)) => break Err(e),
                None => break Ok(()),
            },
            _ = messages.tick() => flush_messages(client, evaluation, &mut seen, out).await,
        }
    };
    out.write_unfinished_last_line_and_flush(&mut filter);
    flush_messages(client, evaluation, &mut seen, out).await;
    outcome
}

pub fn reconnect_notice(error: &ConnectorError) -> String {
    format!("The log connection failed: {error}. Connecting again...")
}

pub fn print_log(
    line: &str,
    filter: &mut logfmt::StreamingTerminalEscapeSequenceFilter,
    out: Output,
) {
    if out.is_json() {
        out.print_serializable_value_as_json_line(
            &serde_json::json!({"error": false, "message": line}),
        );
    } else {
        out.write_filtered_log_chunk_to_stdout_without_newline_and_flush(filter, line);
    }
}

async fn flush_messages(
    client: &connector::Client,
    evaluation: &str,
    seen: &mut HashSet<String>,
    out: Output,
) {
    let Ok(msgs) = client.evals().messages(evaluation).await else {
        return;
    };
    for m in msgs.iter().filter(|m| seen.insert(m.id.to_string())) {
        emit_message(m, out);
    }
}

fn emit_message(m: &EvaluationMessageResponse, out: Output) {
    if out.is_json() {
        out.print_serializable_value_as_json_line(
            &serde_json::json!({"error": false, "message": m.message, "level": m.level}),
        );
    } else {
        out.human(logfmt::eval_message_line(m.level.clone(), &m.message));
    }
}
