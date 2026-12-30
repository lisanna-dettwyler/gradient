/*
 * SPDX-FileCopyrightText: 2026 Wavelens GmbH <info@wavelens.io>
 *
 * SPDX-License-Identifier: AGPL-3.0-only
 */

use super::dispatch::{
    BuildRequestOptions, DispatchResponse, check_build_request_before_archive,
    finalize_build_request, queue_build_request_for_recorded_source,
};
use super::refusal::BuildRequestRefusal;
use crate::access::{ProjectAccess, load_project};
use crate::api_spec::Binary;
use crate::authorization::MaybeApiKey;
use crate::endpoints::ChunkReceived;
use crate::endpoints::caches::admit::admit;
use crate::endpoints::upload_chunk::{
    delete_chunks_or_restore_upload, delete_stored_chunks, spawn_detached, write_chunk_at_offset,
};
use crate::error::{WebError, WebResult};
use crate::extractors::{JsonBody, Path, Query};
use crate::helpers::ok_json;
use crate::permissions::Permission;
use crate::scope::{RequestUser as _, WorkCaller};
use crate::upload_body::{UploadBody, into_async_read, upload_error_to_http};
use axum::Extension;
use axum::Json;
use axum::body::Body;
use axum::extract::{Multipart, State};
pub use gradient_api_types::{SourceFinalize, SourceLookupResponse, SourceLookupState};
use gradient_core::ServerState;
use gradient_core::source_uploads_in_flight::{Claim, Holder};
use gradient_db::DbContext;
use gradient_db::chunked_upload_queries::{
    ChunkedUploadKey, UploadKind, delete_chunked_upload_if_try_id_matches,
    delete_idle_uploads_of_owner, find_chunked_upload, sum_received_bytes,
};
use gradient_db::finalized_source_nars::{
    FinalizedSourceNar, delete_finalized_source_nar, find_finalized_source_nar,
};
use gradient_db::store_path_content_variant_reader_choice::highest_ranked_trusted_content_variant_by_store_path_hash_for_project;
use gradient_storage::NarStore;
use gradient_types::{BaseResponse, MProject, StorePath};
use serde::Deserialize;
use std::sync::Arc;
use std::time::{Duration, Instant};
use uuid::Uuid;

/// A staged source upload nothing touched for this long is a leftover: a client still sending
/// chunks updates it with each one, and a client resending a finalize gives up after half an hour.
const IDLE_STAGED_UPLOAD: Duration = Duration::from_secs(60 * 60);
/// A full staged budget is a capacity condition: the client resends the chunk after this.
const STAGED_BUDGET_RETRY_AFTER: Duration = Duration::from_secs(30);
/// A lookup waits for an upload in flight at most this long per request; the client asks again.
const LOOKUP_WAIT_AT_MOST: Duration = Duration::from_secs(60);
/// A waiting lookup looks at the recorded sources again after this, besides at every end of an
/// upload in flight.
const LOOKUP_POLL: Duration = Duration::from_secs(2);
/// The lowercase hex form of a blake3 hash.
const SOURCE_HASH_HEX_LEN: usize = 64;

#[derive(utoipa::ToSchema)]
pub struct SourceUploadForm {
    #[schema(value_type = String, format = Binary)]
    pub nar: Vec<u8>,
    pub target: Option<String>,
}

#[derive(Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct SourceQuery {
    pub project: String,
}

#[utoipa::path(
    post,
    path = "/build-requests/source",
    operation_id = "postBuildRequestSource",
    tag = "build-requests",
    summary = "Upload a pre-packed source NAR and queue an evaluation (single-shot)",
    description = "One-shot alternative to the manifest/blob flow for clients built with\nthe `nix` feature. The client NAR-packs the git-tracked source itself\nand uploads it here; the server computes the `/nix/store/<hash>-source`\npath, signs it, lazily creates the per-project `build-request` task, and\nqueues an evaluation. The whole NAR is one request, bounded by\n`max_source_upload_size`; large sources should use the chunked\n`POST /build-requests/source/{upload}/chunk` + `finalize` flow instead.",
    params(SourceQuery),
    request_body(content = SourceUploadForm, content_type = "multipart/form-data"),
    responses((status = OK, description = "Evaluation queued", body = DispatchResponse), WebError)
)]
pub async fn post_source(
    state: State<Arc<ServerState>>,
    sender: WorkCaller,
    Extension(api_key): Extension<MaybeApiKey>,
    Query(query): Query<SourceQuery>,
    UploadBody {
        content: multipart, ..
    }: UploadBody<Multipart>,
) -> WebResult<Json<BaseResponse<DispatchResponse>>> {
    let db = state.db();
    let project = load_project(
        &db,
        sender.caller(api_key.as_ref()),
        api_key.as_ref(),
        query.project,
        ProjectAccess::Require {
            permission: Permission::TriggerEvaluation,
            reject_managed: false,
        },
    )
    .await?;

    let upload_try_id = Uuid::now_v7();
    let response = async {
        let (nar_chunk, nar_size, target) =
            read_source_upload(&state.nar_storage, upload_try_id, multipart).await?;
        let options = check_build_request_before_archive(
            &db,
            &project,
            BuildRequestOptions {
                target,
                input_overrides: Vec::new(),
                run: None,
                source: None,
                rev: None,
                last_modified: None,
                dir: None,
                session: None,
            },
        )
        .await?;
        let permit = admit(&state.config, &state.memory.upload_admission, nar_size).await?;
        finalize_build_request(
            &db,
            &state.graph,
            &project,
            &sender,
            options,
            state
                .nar_storage
                .stream_chunks(upload_try_id, vec![nar_chunk]),
            permit,
        )
        .await
    }
    .await;
    delete_stored_chunks(&state.nar_storage, upload_try_id).await;

    Ok(ok_json(response?))
}

async fn read_source_upload(
    nar_storage: &NarStore,
    upload_try_id: Uuid,
    mut multipart: Multipart,
) -> WebResult<(Uuid, u64, Option<String>)> {
    let mut nar = None;
    let mut target = None;
    while let Some(field) =
        multipart
            .next_field()
            .await
            .map_err(upload_error_to_http(|reason| {
                BuildRequestRefusal::InvalidMultipartPayload { reason }
            }))?
    {
        match field.name() {
            Some("nar") => {
                nar = Some(
                    nar_storage
                        .write_upload_chunk(upload_try_id, into_async_read(field))
                        .await?,
                );
            }
            Some("target") => target = field.text().await.ok(),
            _ => {}
        }
    }
    let (chunk, size) = nar.ok_or(BuildRequestRefusal::MissingNarField)?;
    if size == 0 {
        return Err(BuildRequestRefusal::EmptyNarField.into());
    }
    Ok((chunk, size, target))
}

#[derive(Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct SourceChunkQuery {
    offset: u64,
    project: String,
}

fn upload_owner(sender: &WorkCaller) -> Uuid {
    match sender {
        WorkCaller::User(user) => user.id.into_inner(),
        WorkCaller::ApiKey(key) => key.into_inner(),
        WorkCaller::Job(job) => job.job.into_inner(),
    }
}

fn source_upload_key<'a>(sender: &WorkCaller, upload: &'a str) -> ChunkedUploadKey<'a> {
    ChunkedUploadKey {
        kind: UploadKind::Source,
        owner: upload_owner(sender),
        name: upload,
    }
}

fn require_safe_upload_id(upload: &str) -> WebResult<()> {
    if upload.is_empty() || upload.contains('/') || upload.contains("..") {
        return Err(BuildRequestRefusal::InvalidUploadId.into());
    }
    Ok(())
}

fn is_source_hash(hash: &str) -> bool {
    hash.len() == SOURCE_HASH_HEX_LEN
        && hash
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn require_source_hash(hash: &str) -> WebResult<()> {
    if !is_source_hash(hash) {
        return Err(BuildRequestRefusal::InvalidSourceHash.into());
    }
    Ok(())
}

/// The content hash a client put in front of its upload id (`<blake3>-<nonce>`, or the bare
/// hash): the key under which its upload counts as in flight. Only the server's own hash of
/// the stored NAR names a recorded source, so a wrong prefix delays other callers at most.
fn content_hash_of_upload_id(upload: &str) -> Option<&str> {
    let hash = upload.get(..SOURCE_HASH_HEX_LEN)?;
    let delimited = matches!(
        upload.as_bytes().get(SOURCE_HASH_HEX_LEN),
        None | Some(b'-')
    );
    (delimited && is_source_hash(hash)).then_some(hash)
}

/// The recorded source NAR of `hash` in `project` while the project still holds it; a record
/// whose NAR the garbage collection took is dropped, and the client uploads.
async fn recorded_source_still_stored(
    db: &DbContext,
    project: &MProject,
    hash: &str,
) -> WebResult<Option<FinalizedSourceNar>> {
    let project_id = project.id.into_inner();
    let Some(recorded) = find_finalized_source_nar(&db.web_db, project_id, hash).await? else {
        return Ok(None);
    };
    let stored = match StorePath::parse_stored_hash(&recorded.store_path) {
        Ok(store_hash) => !highest_ranked_trusted_content_variant_by_store_path_hash_for_project(
            &db.web_db,
            project.id,
            &[store_hash.to_owned()],
        )
        .await?
        .is_empty(),
        Err(_) => false,
    };
    if stored {
        return Ok(Some(recorded));
    }
    tracing::info!(
        project = %project.id,
        hash,
        store_path = %recorded.store_path,
        "the recorded source NAR is no longer stored; the record is dropped"
    );
    delete_finalized_source_nar(&db.web_db, project_id, hash).await?;
    Ok(None)
}

#[derive(Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct SourceLookupQuery {
    pub project: String,
    /// The upload id this caller stages the NAR under next (`<hash>-<nonce>`): an absent
    /// source is then marked as in flight for it, and other callers' lookups answer
    /// `in_flight` until that upload is finalized. A caller's own claim is renewed.
    #[serde(default)]
    pub claim: Option<String>,
    /// Seconds to wait for an upload in flight to end, at most 60; the answer is `in_flight`
    /// when it has not ended by then.
    #[serde(default)]
    pub wait: u64,
}

#[utoipa::path(
    get,
    path = "/build-requests/source/by-hash/{hash}",
    operation_id = "getBuildRequestSourceByHash",
    tag = "build-requests",
    summary = "Ask whether the project already holds a source NAR, by its blake3 hash",
    description = "A client that packed its source NAR asks here before it uploads.\n`present`: a build request was finalized from this NAR, and the project still holds it; finalize with `source_hash` under a fresh upload id and upload nothing.\n`in_flight`: another caller is uploading or finalizing this NAR; ask again with `wait`, or upload.\n`absent`: upload the NAR. With `claim` (the caller's upload id), the hash is marked as in flight for that upload on `absent`; the callers of a CI fan-out share one API key and are told apart by their upload ids.\nThe hash is the server's own blake3 of the NAR it stored at an earlier finalize; a record whose NAR is gone answers `absent`.\nUse `triggerEvaluation` on `project`.",
    params(("hash" = String, Path), SourceLookupQuery),
    responses((status = OK, description = "Whether the project holds the source NAR", body = SourceLookupResponse), WebError)
)]
pub async fn source_lookup(
    state: State<Arc<ServerState>>,
    sender: WorkCaller,
    Extension(api_key): Extension<MaybeApiKey>,
    Path(hash): Path<String>,
    Query(query): Query<SourceLookupQuery>,
) -> WebResult<Json<BaseResponse<SourceLookupResponse>>> {
    require_source_hash(&hash)?;

    let db = state.db();
    let project = load_project(
        &db,
        sender.caller(api_key.as_ref()),
        api_key.as_ref(),
        query.project,
        ProjectAccess::Require {
            permission: Permission::TriggerEvaluation,
            reject_managed: false,
        },
    )
    .await?;

    let holder = query
        .claim
        .map(|upload| {
            require_safe_upload_id(&upload)?;
            Ok::<_, WebError>(Holder {
                owner: upload_owner(&sender),
                upload,
            })
        })
        .transpose()?;
    let project_id = project.id.into_inner();
    let in_flight = &state.memory.source_uploads_in_flight;
    let deadline =
        Instant::now() + Duration::from_secs(query.wait.min(LOOKUP_WAIT_AT_MOST.as_secs()));
    loop {
        if let Some(recorded) = recorded_source_still_stored(&db, &project, &hash).await? {
            return Ok(ok_json(SourceLookupResponse {
                state: SourceLookupState::Present,
                store_path: Some(recorded.store_path),
                nar_size: Some(recorded.nar_size),
            }));
        }
        let ended = in_flight.changed();
        let busy = match &holder {
            Some(holder) => in_flight.claim(project_id, &hash, holder) == Claim::InFlight,
            None => in_flight.is_in_flight(project_id, &hash),
        };
        if !busy {
            return Ok(ok_json(SourceLookupResponse {
                state: SourceLookupState::Absent,
                store_path: None,
                nar_size: None,
            }));
        }
        let now = Instant::now();
        if now >= deadline {
            return Ok(ok_json(SourceLookupResponse {
                state: SourceLookupState::InFlight,
                store_path: None,
                nar_size: None,
            }));
        }
        let _ = tokio::time::timeout(LOOKUP_POLL.min(deadline - now), ended).await;
    }
}

#[utoipa::path(
    put,
    path = "/build-requests/source/{upload}/chunk",
    operation_id = "putBuildRequestSourceChunk",
    tag = "build-requests",
    summary = "Append a chunk of a source NAR to a staged upload",
    description = "Large source NARs stream to the server in slices, so requests never hit the limit on body size.\nThe client can choose `upload`.\nThe CLI can use the content hash of the NAR as that ID, so retries can resume.\nMatch `offset` to the number of bytes already received.\nUse `0` to start a new upload.\nMismatches add no bytes.\nThe server can return the authoritative `received`, so the client can resume.\nUse `triggerEvaluation` on `project`.\nAll incomplete uploads for one user share one `max_source_upload_size` limit.\nUse `POST /build-requests/source/{upload}/finalize` to finalize the upload.",
    params(("upload" = String, Path), SourceChunkQuery),
    request_body(content = Binary, content_type = "application/octet-stream"),
    responses((status = OK, description = "Chunk staged; returns total bytes received so far.", body = ChunkReceived), WebError)
)]
pub async fn source_chunk(
    state: State<Arc<ServerState>>,
    sender: WorkCaller,
    Extension(api_key): Extension<MaybeApiKey>,
    Path(upload): Path<String>,
    Query(SourceChunkQuery { offset, project }): Query<SourceChunkQuery>,
    UploadBody {
        content: body,
        stated_size,
    }: UploadBody<Body>,
) -> WebResult<Json<BaseResponse<ChunkReceived>>> {
    require_safe_upload_id(&upload)?;

    let max = u64::try_from(state.config.http.max_source_upload_size.get()).unwrap_or(u64::MAX);
    let stated_end = offset.saturating_add(stated_size.unwrap_or_default());
    if stated_end > max {
        return Err(BuildRequestRefusal::SourceUploadTooLarge { max }.into());
    }

    let project = load_project(
        &state.0.db(),
        sender.caller(api_key.as_ref()),
        api_key.as_ref(),
        project,
        ProjectAccess::Require {
            permission: Permission::TriggerEvaluation,
            reject_managed: false,
        },
    )
    .await?;

    let key = source_upload_key(&sender, &upload);
    if let Some(hash) = content_hash_of_upload_id(&upload) {
        // Other callers asking for this source wait for this upload instead of sending it too.
        let holder = Holder {
            owner: key.owner,
            upload: upload.clone(),
        };
        state
            .memory
            .source_uploads_in_flight
            .chunk_arrived(project.id.into_inner(), hash, &holder);
    }
    let staged = find_chunked_upload(&state.web_db, key)
        .await?
        .map_or(0, |staged| staged.received_bytes);
    let budget_left =
        |staged_by_owner: u64| max.saturating_sub(staged_by_owner.saturating_sub(staged));
    let mut max_end =
        budget_left(sum_received_bytes(&state.web_db, UploadKind::Source, key.owner).await?);
    if stated_end > max_end {
        // The owner's unfinished uploads fill the budget. Most of them are leftovers of cut
        // uploads: a CI step that died keeps what it sent for the partial TTL, and a CI account
        // runs dozens of steps per commit. Drop the ones idle for an hour (longer than a client
        // resends a chunk or a finalize), then measure again; a budget that stays full is a
        // capacity condition the client waits out, not an oversized upload.
        let idle = delete_idle_uploads_of_owner(
            &state.web_db,
            UploadKind::Source,
            key.owner,
            IDLE_STAGED_UPLOAD,
        )
        .await?;
        if !idle.is_empty() {
            tracing::info!(owner = %key.owner, dropped = idle.len(), "staged source uploads over the budget; idle ones dropped");
            let nar_storage = state.nar_storage.clone();
            state.shutdown.spawn(async move {
                for upload_try_id in idle {
                    delete_stored_chunks(&nar_storage, upload_try_id).await;
                }
            });
            max_end = budget_left(
                sum_received_bytes(&state.web_db, UploadKind::Source, key.owner).await?,
            );
        }
        if stated_end > max_end {
            return Err(WebError::UploadBusy {
                retry_after: STAGED_BUDGET_RETRY_AFTER,
            });
        }
    }
    let received = write_chunk_at_offset(
        &state.web_db,
        &state.nar_storage,
        key,
        offset,
        body,
        max_end,
    )
    .await?;

    Ok(ok_json(ChunkReceived { received }))
}

#[utoipa::path(
    post,
    path = "/build-requests/source/{upload}/finalize",
    operation_id = "postBuildRequestSourceFinalize",
    tag = "build-requests",
    summary = "Finalise a chunked source upload and queue an evaluation",
    description = "Rebuild the staged source NAR for `upload`.\nCompute and sign the `/nix/store/<hash>-source` path of that NAR.\nCreate a `build-request` task for each project on demand.\nEnqueue the evaluation.\nDrop the staged upload.\nRecord the NAR's blake3 hash with the stored path for the project.\nWith `source_hash` in the body and no chunks staged under `upload`, enqueue the evaluation on the source NAR recorded for that hash instead (see `GET /build-requests/source/by-hash/{hash}`); `404` when the project holds no such NAR.\nA repeated finalize under the same `upload` gets the reply of the first.",
    params(("upload" = String, Path), SourceQuery),
    request_body = SourceFinalize,
    responses((status = OK, description = "Evaluation queued", body = DispatchResponse), WebError)
)]
pub async fn source_finalize(
    state: State<Arc<ServerState>>,
    sender: WorkCaller,
    Extension(api_key): Extension<MaybeApiKey>,
    Path(upload): Path<String>,
    Query(query): Query<SourceQuery>,
    JsonBody(mut body): JsonBody<SourceFinalize>,
) -> WebResult<Json<BaseResponse<DispatchResponse>>> {
    require_safe_upload_id(&upload)?;

    let db = state.db();
    let project = load_project(
        &db,
        sender.caller(api_key.as_ref()),
        api_key.as_ref(),
        query.project,
        ProjectAccess::Require {
            permission: Permission::TriggerEvaluation,
            reject_managed: false,
        },
    )
    .await?;

    let key = source_upload_key(&sender, &upload);
    let owner = key.owner;
    let project_id = project.id.into_inner();
    let not_staged = || BuildRequestRefusal::NoStagedSourceUpload {
        reason: "no chunks arrived for this upload".into(),
    };
    let mut staged = find_chunked_upload(&state.web_db, key).await?;
    if staged.is_none() {
        // A repeated finalize: the reply of the first one was lost (a proxy cut the connection
        // while the server built the NAR) and the staged upload is being finalized or gone.
        // The client gets the same evaluation; after a failed finalize the restored upload.
        if let Some(response) = state
            .memory
            .finalized_source_uploads
            .reply_of_earlier_finalize(owner, &upload)
            .await
        {
            return Ok(ok_json(response));
        }
        staged = find_chunked_upload(&state.web_db, key).await?;
    }
    if staged.is_none()
        && let Some(hash) = body.source_hash.take()
    {
        // Nothing uploaded: the client found the source recorded and builds from it.
        return finalize_from_recorded_source(state, sender, project, upload, hash, body)
            .await
            .map(ok_json);
    }
    let staged = staged.ok_or_else(not_staged)?;
    // A finalize refused before it runs ends the upload in flight at once: the callers waiting
    // for this source upload it themselves instead of waiting for the registry's timeout.
    let claimed_hash = content_hash_of_upload_id(&upload).map(str::to_owned);
    let holder = Holder {
        owner,
        upload: upload.clone(),
    };
    let refused = |error: WebError| {
        if let Some(hash) = &claimed_hash {
            state
                .memory
                .source_uploads_in_flight
                .ended(project_id, hash, &holder);
        }
        error
    };
    if staged.received_bytes == 0 {
        return Err(refused(BuildRequestRefusal::EmptySourceUpload.into()));
    }

    let input_overrides = body
        .input_overrides
        .into_iter()
        .map(|o| (o.input_name, o.url))
        .collect();

    let options = check_build_request_before_archive(
        &db,
        &project,
        BuildRequestOptions {
            target: body.target,
            input_overrides,
            run: body.run,
            source: body.source,
            rev: body.rev,
            last_modified: body.last_modified,
            dir: body.dir,
            session: None,
        },
    )
    .await
    .map_err(refused)?;
    let permit = admit(
        &state.config,
        &state.memory.upload_admission,
        staged.received_bytes,
    )
    .await
    .map_err(refused)?;
    let finalize_reply = state.memory.finalized_source_uploads.start(owner, &upload);
    let response = spawn_detached(&state.shutdown.clone(), async move {
        let key = source_upload_key(&sender, &upload);
        let replies = &state.memory.finalized_source_uploads;
        let in_flight = &state.memory.source_uploads_in_flight;
        if !delete_chunked_upload_if_try_id_matches(&state.web_db, key, staged.upload_try_id)
            .await?
        {
            replies.failed(owner, &upload);
            return Err(not_staged().into());
        }
        if let Some(hash) = &claimed_hash {
            in_flight.finalizing(project_id, hash, &holder);
        }
        let response = finalize_build_request(
            &db,
            &state.graph,
            &project,
            &sender,
            options,
            state
                .nar_storage
                .stream_chunks(staged.upload_try_id, staged.chunk_ids.clone()),
            permit,
        )
        .await;
        delete_chunks_or_restore_upload(&state.web_db, &state.nar_storage, key, &staged, &response)
            .await;
        match &response {
            Ok(response) => replies.finished(owner, &upload, &finalize_reply, response),
            Err(_) => replies.failed(owner, &upload),
        }
        if let Some(hash) = &claimed_hash {
            // The waiting callers find the record now, or upload after a failed finalize.
            in_flight.ended(project_id, hash, &holder);
        }
        response
    })
    .await?;

    Ok(ok_json(response))
}

/// The build request of a client that uploaded nothing because the project holds the source
/// NAR of `hash` from an earlier finalize: the same evaluation hand-off as after an upload, the
/// reply kept for a repeat under the same upload id.
async fn finalize_from_recorded_source(
    state: State<Arc<ServerState>>,
    sender: WorkCaller,
    project: MProject,
    upload: String,
    hash: String,
    body: SourceFinalize,
) -> WebResult<DispatchResponse> {
    require_source_hash(&hash)?;
    let db = state.db();
    let owner = upload_owner(&sender);
    let Some(recorded) = recorded_source_still_stored(&db, &project, &hash).await? else {
        return Err(BuildRequestRefusal::SourceNotRecorded.into());
    };
    let input_overrides = body
        .input_overrides
        .into_iter()
        .map(|o| (o.input_name, o.url))
        .collect();
    let options = check_build_request_before_archive(
        &db,
        &project,
        BuildRequestOptions {
            target: body.target,
            input_overrides,
            run: body.run,
            source: body.source,
            rev: body.rev,
            last_modified: body.last_modified,
            dir: body.dir,
            session: None,
        },
    )
    .await?;
    let finalize_reply = state.memory.finalized_source_uploads.start(owner, &upload);
    spawn_detached(&state.shutdown.clone(), async move {
        let replies = &state.memory.finalized_source_uploads;
        let response = queue_build_request_for_recorded_source(
            &db, &project, &sender, options, &hash, &recorded,
        )
        .await;
        match &response {
            Ok(response) => replies.finished(owner, &upload, &finalize_reply, response),
            Err(_) => replies.failed(owner, &upload),
        }
        response
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::{content_hash_of_upload_id, require_safe_upload_id, require_source_hash};

    const HASH: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    #[test]
    fn upload_id_rejects_path_traversal() {
        assert!(require_safe_upload_id("a1b2c3deadbeef").is_ok());
        assert!(require_safe_upload_id("").is_err());
        assert!(require_safe_upload_id("a/b").is_err());
        assert!(require_safe_upload_id("..").is_err());
        assert!(require_safe_upload_id("../../etc/passwd").is_err());
    }

    #[test]
    fn a_source_hash_is_64_lowercase_hex_characters() {
        assert!(require_source_hash(HASH).is_ok());
        assert!(require_source_hash(&HASH.to_uppercase()).is_err());
        assert!(require_source_hash(&HASH[..63]).is_err());
        assert!(require_source_hash(&format!("{HASH}0")).is_err());
        assert!(require_source_hash("").is_err());
    }

    #[test]
    fn the_upload_id_names_its_content_hash_in_front_of_the_nonce() {
        assert_eq!(
            content_hash_of_upload_id(&format!("{HASH}-n0nce")),
            Some(HASH)
        );
        assert_eq!(content_hash_of_upload_id(HASH), Some(HASH));
        assert_eq!(content_hash_of_upload_id(&format!("{HASH}0-n")), None);
        assert_eq!(content_hash_of_upload_id(&HASH[..63]), None);
        assert_eq!(content_hash_of_upload_id("repro-upload"), None);
    }
}
