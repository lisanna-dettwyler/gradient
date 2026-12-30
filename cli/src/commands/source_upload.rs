/*
 * SPDX-FileCopyrightText: 2026 Wavelens GmbH <info@wavelens.io>
 *
 * SPDX-License-Identifier: AGPL-3.0-only
 */

use crate::commands::build::{BuildParams, Checkout, TrackedFile, input_overrides_to_body};
use crate::commands::source_nar::{NarDigest, PackError, digest_source_nar, write_source_nar};
use crate::error::{CliError, FileAction};
use crate::output::{ExitKind, Output};
use connector::ConnectorError;
use connector::UploadResend;
use connector::api::{BaseCommitRequest, DispatchResponse, SourceFinalize};
use connector::build_requests::{
    SourceReuse, SourceSubmission, SourceUploadError, SourceUploadEvent,
};
use rand::distr::{Alphanumeric, SampleString};
use std::ffi::OsStr;
use std::time::Duration;

/// While another caller uploads the same source (a CI fan-out on one commit), wait this long
/// for its upload before uploading too.
const SOURCE_REUSE_WAIT: Duration = Duration::from_secs(5 * 60);
/// `GRADIENT_SOURCE_UPLOAD=always` uploads the source without asking the server for it.
const SOURCE_UPLOAD_ENV: &str = "GRADIENT_SOURCE_UPLOAD";

/// What the uploaded tree is in git's terms: the base commit on the remote, when there is one,
/// and the checkout's HEAD facts.
pub(crate) struct SourceIdentity {
    pub(crate) base: Option<BaseCommitRequest>,
    pub(crate) checkout: Checkout,
}

/// The NAR is packed in the format of the serialiser the server is using. The store path then
/// matches the server's.
pub(crate) async fn start_via_nar(
    client: &connector::Client,
    project: &str,
    entries: &[TrackedFile],
    params: &BuildParams,
    identity: SourceIdentity,
    quiet: bool,
    out: Output,
) -> DispatchResponse {
    let SourceIdentity {
        base: source,
        checkout,
    } = identity;
    // Pass one reads the tracked files where they are and keeps the NAR's size and hash only:
    // a source the server holds, or that another caller is uploading, never has to be held
    // here. Only the call that uploads packs the NAR into memory.
    let digest = digest_source_nar(entries).unwrap_or_else(|e| fail_pack(e, &out));
    let nar_len = usize::try_from(digest.len).unwrap_or(usize::MAX);
    let file_count = entries.len();

    if !quiet {
        out.human(format!(
            "Packed source NAR ({nar_len} bytes) from {file_count} tracked files, submitting..."
        ));
    }

    // The server keys a staged upload by (caller, upload id), and an offset-0 chunk under an
    // existing key starts that upload over. Concurrent `gradient build` calls on the same
    // checkout (one commit's CI jobs under one API key) pack the same NAR, so an id made of
    // the content hash alone let them reset each other: the server's byte count fell back to
    // one chunk and every other caller reported a stalled upload. A nonce per call keeps the
    // staged uploads apart; the hash in front of it tells the server which source the upload
    // carries, so the other callers wait for it instead of uploading the same NAR.
    let hash = digest.hash.clone();
    let nonce = Alphanumeric.sample_string(&mut rand::rng(), 16);
    let upload = format!("{hash}-{nonce}");
    let nar = || pack_source_nar(entries, &digest, &out);
    let requests = client.build_requests();
    let reuse = source_reuse(std::env::var_os(SOURCE_UPLOAD_ENV).as_deref());
    if reuse == SourceReuse::Never {
        out.progress(format!(
            "{SOURCE_UPLOAD_ENV}=always: the source NAR is uploaded without asking the server for it."
        ));
    }
    let on_event = |event: SourceUploadEvent<'_>| report_source_upload_event(event, &out);
    let submission = requests
        .reuse_or_upload_source(&upload, project, &hash, nar, reuse, &on_event)
        .await
        .unwrap_or_else(|e| fail_source_upload(e, nar_len, file_count, project, &out));
    let source_hash = match submission {
        SourceSubmission::Reused { .. } => Some(hash.clone()),
        SourceSubmission::Uploaded => None,
    };

    let body = |checkout: &Checkout, source_hash: Option<String>| SourceFinalize {
        target: params.target.clone(),
        system: params.system.clone(),
        input_overrides: input_overrides_to_body(&params.overrides),
        run: params.run.clone(),
        source: source.clone(),
        rev: checkout.rev.clone(),
        last_modified: checkout.last_modified,
        source_hash,
        dir: params.dir.clone(),
    };
    let finalize_resent = std::sync::atomic::AtomicBool::new(false);
    let on_resend = |resend: &UploadResend| {
        finalize_resent.store(true, std::sync::atomic::Ordering::Relaxed);
        out.progress(format!(
            "Source upload: the finalize request got {}; sending it again in {} s (attempt {} failed)",
            resend.reason,
            resend.wait.as_secs(),
            resend.attempt
        ));
    };
    let finalize =
        |body: SourceFinalize| requests.finalize_source(&upload, project, body, &on_resend);
    let mut result = finalize(body(&checkout, source_hash.clone())).await;
    if source_hash.is_some() && result.as_ref().is_err_and(is_source_not_recorded_refusal) {
        // The record went between the lookup and the finalize (the garbage collection took
        // the NAR): upload after all.
        out.progress("The server no longer holds the recorded source NAR: uploading it.");
        requests
            .upload_source_nar(&upload, project, nar(), &on_event)
            .await
            .unwrap_or_else(|e| fail_source_upload(e, nar_len, file_count, project, &out));
        result = finalize(body(&checkout, None)).await;
    }
    if checkout != Checkout::default()
        && result
            .as_ref()
            .is_err_and(is_unknown_checkout_fields_refusal)
    {
        // A server from before named checkouts refuses the two fields outright; it still
        // takes the upload the old way, where the flake has no `rev` and `lastModified`.
        out.progress(
            "The server does not take the checkout's commit and time yet: the remote evaluation reads self.rev and self.lastModified as unset.",
        );
        result = finalize(body(&Checkout::default(), None)).await;
    }
    match result {
        Ok(d) => d,
        // The staged upload is gone after a finalize whose reply never reached us: a server
        // from before the remembered finalize replies took the upload then (the evaluation
        // most likely started) and cannot answer the repeated request.
        Err(e) if finalize_resent.load(std::sync::atomic::Ordering::Relaxed)
            && is_no_staged_upload_refusal(&e) =>
        {
            out.err(
                ExitKind::from(&e),
                format!(
                    "{} The first finalize request was cut before its reply arrived and this server does not keep the reply for a repeated one: the evaluation most likely started without this command. Check the project's build-request task.",
                    upload_error_message(&e, nar_len, file_count, project)
                ),
            )
        }
        // A server from before flake directories refuses the field; building the flake at
        // the top of the source instead would build something else under the same name.
        Err(e) if params.dir.is_some() && is_unknown_flake_dir_refusal(&e) => out.err(
            ExitKind::from(&e),
            format!(
                "The server does not take a flake directory yet (asked for '{}'): it builds outputs of the flake at the top of the repository only. Upgrade the server.",
                params.dir.as_deref().unwrap_or_default()
            ),
        ),
        Err(e) => out.err(
            ExitKind::from(&e),
            upload_error_message(&e, nar_len, file_count, project),
        ),
    }
}

/// The source NAR in memory, for the call that uploads it. The tracked files are read a
/// second time: a NAR that no longer is the one announced by `digest` means the working tree
/// changed in between, and the evaluation would not be of the tree the command started on.
fn pack_source_nar(entries: &[TrackedFile], digest: &NarDigest, out: &Output) -> bytes::Bytes {
    let mut nar = Vec::with_capacity(usize::try_from(digest.len).unwrap_or(0));
    write_source_nar(entries, &mut nar).unwrap_or_else(|e| fail_pack(e, out));
    if nar.len() as u64 != digest.len || blake3::hash(&nar).to_hex().as_str() != digest.hash {
        out.err(
            ExitKind::Api,
            "The tracked files changed while the source was packed. Run the command again once the working tree is at rest.",
        );
    }
    bytes::Bytes::from(nar)
}

fn fail_pack<T>(error: PackError, out: &Output) -> T {
    out.fail(CliError::file(FileAction::Read, error.path, error.reason))
}

/// Whether `GRADIENT_SOURCE_UPLOAD` turns the reuse of a source the server holds off.
fn source_reuse(setting: Option<&OsStr>) -> SourceReuse {
    match setting.and_then(OsStr::to_str) {
        Some(value) if value.eq_ignore_ascii_case("always") => SourceReuse::Never,
        _ => SourceReuse::WaitUpTo(SOURCE_REUSE_WAIT),
    }
}

fn fail_source_upload<T>(
    error: SourceUploadError,
    nar_len: usize,
    file_count: usize,
    project: &str,
    out: &Output,
) -> T {
    match error {
        SourceUploadError::Stalled { .. } => out.err(ExitKind::Api, error.to_string()),
        SourceUploadError::Connector(e) => out.err(
            ExitKind::from(&e),
            upload_error_message(&e, nar_len, file_count, project),
        ),
    }
}

fn report_source_upload_event(event: SourceUploadEvent<'_>, out: &Output) {
    match event {
        SourceUploadEvent::Resend {
            offset,
            total,
            resend,
        } => out.progress(format!(
            "Source upload: the chunk at offset {offset} of {total} bytes got {}; sending it again in {} s (attempt {} failed)",
            resend.reason,
            resend.wait.as_secs(),
            resend.attempt
        )),
        SourceUploadEvent::LookupResend { resend } => out.progress(format!(
            "Source lookup: the request got {}; sending it again in {} s (attempt {} failed)",
            resend.reason,
            resend.wait.as_secs(),
            resend.attempt
        )),
        SourceUploadEvent::Reused { store_path } => out.progress(format!(
            "The server already holds this source NAR as {store_path}: nothing to upload."
        )),
        SourceUploadEvent::Waiting { elapsed, bound } => out.progress(format!(
            "Another upload of this source NAR is in progress: waiting for it ({} s of up to {} s).",
            elapsed.as_secs(),
            bound.as_secs()
        )),
        SourceUploadEvent::Uploading { reason } => {
            out.progress(format!("Uploading the source NAR: {reason}."))
        }
    }
}

fn is_source_not_recorded_refusal(err: &ConnectorError) -> bool {
    matches!(
        err,
        ConnectorError::Api { status, message }
            if status.as_u16() == 404 && message.contains("no recorded source NAR")
    )
}

fn is_no_staged_upload_refusal(err: &ConnectorError) -> bool {
    matches!(
        err,
        ConnectorError::Api { status, message }
            if status.as_u16() == 400 && message.contains("no staged source upload")
    )
}

fn is_unknown_checkout_fields_refusal(err: &ConnectorError) -> bool {
    matches!(
        err,
        ConnectorError::Api { status, message }
            if status.as_u16() == 400
                && message.contains("Unknown fields")
                && (message.contains("rev") || message.contains("last_modified"))
    )
}

fn is_unknown_flake_dir_refusal(err: &ConnectorError) -> bool {
    matches!(
        err,
        ConnectorError::Api { status, message }
            if status.as_u16() == 400
                && message
                    .split_once("Unknown fields")
                    .is_some_and(|(_, fields)| {
                        fields
                            .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                            .any(|field| field == "dir")
                    })
    )
}

fn human_bytes(n: usize) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = n as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{n} bytes")
    } else {
        format!("{value:.1} {} ({n} bytes)", UNITS[unit])
    }
}

fn upload_error_message(
    err: &ConnectorError,
    nar_len: usize,
    file_count: usize,
    project: &str,
) -> String {
    let what = format!(
        "source NAR {} from {file_count} files to project '{project}'",
        human_bytes(nar_len)
    );
    match err {
        ConnectorError::Api { status, .. } if status.as_u16() == 413 => format!(
            "Failed to upload {what}: the server rejected it as too large (HTTP 413). \
             Raise the source upload limit on the server (GRADIENT_HTTP_MAX_SOURCE_UPLOAD_SIZE, \
             or services.gradient.http.maxSourceUploadSize on NixOS; the built-in \
             reverse proxy's client_max_body_size tracks it)."
        ),
        ConnectorError::Api { status, message } if status.as_u16() == 400 => format!(
            "Failed to upload {what}: the server could not read the upload (HTTP 400): {message}. \
             A reverse proxy may have truncated or rewritten the request body."
        ),
        ConnectorError::Api { status, .. } if matches!(status.as_u16(), 502..=504) => format!(
            "Failed to upload {what}: the server closed the connection mid-upload (HTTP {}). \
             The source most likely exceeds the server's upload limit, which drops the \
             connection instead of returning a clean error - raise it \
             (GRADIENT_HTTP_MAX_SOURCE_UPLOAD_SIZE, or services.gradient.http.maxSourceUploadSize \
             on NixOS); otherwise the server may be down.",
            status.as_u16()
        ),
        ConnectorError::Unauthorized(_) => format!(
            "Failed to upload {what}: not authenticated. Run `gradient login` and try again."
        ),
        other => format!("Failed to upload {what}: {other}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::StatusCode;

    #[test]
    fn a_server_without_flake_directories_is_told_apart_by_its_refusal_of_the_field() {
        let refusal = |message: &str| ConnectorError::Api {
            status: StatusCode::BAD_REQUEST,
            message: message.to_owned(),
        };
        assert!(is_unknown_flake_dir_refusal(&refusal("Unknown fields dir")));
        assert!(is_unknown_flake_dir_refusal(&refusal(
            "Unknown fields dir, last_modified, rev"
        )));
        assert!(!is_unknown_flake_dir_refusal(&refusal(
            "Unknown fields directory"
        )));
        assert!(!is_unknown_flake_dir_refusal(&refusal(
            "`dir` must name a directory inside the uploaded source"
        )));
        assert!(!is_unknown_checkout_fields_refusal(&refusal(
            "Unknown fields dir"
        )));
    }

    #[test]
    fn human_bytes_scales() {
        assert_eq!(human_bytes(512), "512 bytes");
        assert_eq!(human_bytes(208_685_264), "199.0 MiB (208685264 bytes)");
    }

    #[test]
    fn upload_error_413_is_actionable_and_hides_proxy_html() {
        let err = ConnectorError::Api {
            status: StatusCode::PAYLOAD_TOO_LARGE,
            message: "<html><body>413 Request Entity Too Large</body></html>".to_string(),
        };
        let msg = upload_error_message(&err, 208_685_264, 53318, "acme");
        assert!(msg.contains("199.0 MiB"), "{msg}");
        assert!(msg.contains("53318 files"), "{msg}");
        assert!(
            msg.contains("GRADIENT_HTTP_MAX_SOURCE_UPLOAD_SIZE"),
            "{msg}"
        );
        assert!(
            !msg.contains("<html>"),
            "raw proxy HTML must be suppressed: {msg}"
        );
    }

    #[test]
    fn upload_error_400_includes_server_message() {
        let err = ConnectorError::Api {
            status: StatusCode::BAD_REQUEST,
            message: "Failed to read nar: Error parsing `multipart/form-data` request".to_string(),
        };
        let msg = upload_error_message(&err, 1024, 3, "acme");
        assert!(msg.contains("HTTP 400"), "{msg}");
        assert!(msg.contains("multipart/form-data"), "{msg}");
    }

    #[test]
    fn a_repeated_finalize_the_server_no_longer_knows_is_recognised() {
        let refusal = ConnectorError::Api {
            status: StatusCode::BAD_REQUEST,
            message: "no staged source upload: no chunks arrived for this upload".to_string(),
        };
        assert!(is_no_staged_upload_refusal(&refusal));
        let other = ConnectorError::Api {
            status: StatusCode::BAD_REQUEST,
            message: "Unknown fields: rev".to_string(),
        };
        assert!(!is_no_staged_upload_refusal(&other));
        assert!(!is_no_staged_upload_refusal(&ConnectorError::Unauthorized(
            None
        )));
    }

    #[test]
    fn the_source_is_reused_unless_the_environment_says_always_upload() {
        assert_eq!(source_reuse(None), SourceReuse::WaitUpTo(SOURCE_REUSE_WAIT));
        assert_eq!(
            source_reuse(Some(OsStr::new("never"))),
            SourceReuse::WaitUpTo(SOURCE_REUSE_WAIT)
        );
        assert_eq!(source_reuse(Some(OsStr::new("always"))), SourceReuse::Never);
        assert_eq!(source_reuse(Some(OsStr::new("ALWAYS"))), SourceReuse::Never);
    }

    #[test]
    fn a_source_record_the_server_dropped_is_recognised() {
        let refusal = ConnectorError::Api {
            status: StatusCode::NOT_FOUND,
            message: "no recorded source NAR for this hash in the project: upload the source and finalize without `source_hash`".to_string(),
        };
        assert!(is_source_not_recorded_refusal(&refusal));
        let other = ConnectorError::Api {
            status: StatusCode::NOT_FOUND,
            message: "project not found".to_string(),
        };
        assert!(!is_source_not_recorded_refusal(&other));
    }

    #[test]
    fn upload_error_unauthorized_suggests_login() {
        let msg = upload_error_message(&ConnectorError::Unauthorized(None), 1024, 3, "acme");
        assert!(msg.contains("gradient login"), "{msg}");
    }
}
