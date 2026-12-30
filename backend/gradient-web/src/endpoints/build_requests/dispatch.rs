/*
 * SPDX-FileCopyrightText: 2026 Wavelens GmbH <info@wavelens.io>
 *
 * SPDX-License-Identifier: AGPL-3.0-only
 */

use super::refusal::BuildRequestRefusal;
use super::types::ManifestEntry;
use crate::access::caller_project_mask;
use crate::authorization::MaybeApiKey;
use crate::endpoints::caches::admit::admit;
use crate::error::{WebError, WebResult};
use crate::extractors::{JsonBody, Path};
use crate::helpers::ok_json;
use crate::lookup::require;
use crate::permissions::{Permission, mask_grants};
use crate::resource::Resource;
use crate::scope::{RequestUser as _, WorkCaller};
use anyhow::Context;
use axum::Extension;
use axum::Json;
use axum::extract::State;
pub use gradient_api_types::{
    BaseCommitRequest, DispatchRequest, DispatchResponse, InputOverrideBody,
};
use gradient_ci::StartedBy;
use gradient_core::ServerState;
use gradient_db::DbContext;
use gradient_db::caches::capacity::{project_caches_all_full, upload_fits_storage_limit};
use gradient_db::exec_jobs::reads::{
    count_parent_job_levels, count_unfinished_exec_job_evaluations, load_evaluation_with_job_lock,
};
use gradient_db::finalized_source_nars::{
    FinalizedSourceNar, record_finalized_source_nar, touch_finalized_source_nar,
};
use gradient_db::lookup::by_id;
use gradient_entity::evaluation::RunOptions;
use gradient_entity::store_path_content_producer::CacheUploadChannel;
use gradient_graph::Graph;
use gradient_proto::import::{NarCommit, NarCommitContent, StoredContentProducer};
use gradient_storage::NarStore;
use gradient_storage::admission::HeldPermit;
use gradient_storage::source_nar::{SourceArchiveRefusal, SourceNar, directory_nar_reader};
use gradient_types::RuntimeConfig;
use gradient_types::ids::{
    CommitId, EvaluationFlakeInputOverrideId, EvaluationId, UploadSessionId,
};
use gradient_types::input::{
    InputError, check_flake_input_override, check_manifest_path, check_url_has_no_login,
    decode_blake3_hex, hex_to_vec,
};
use gradient_types::{
    BaseResponse, BuildArgs, ECache, EProject, EUploadSession, MCommit, MEvaluation,
    MEvaluationFlakeInputOverride, MProject, MUploadSession, OriginalStorePath, RepositoryUrl,
    StorePath, StorePathMapper, now,
};
use sea_orm::{ConnectionTrait, TransactionTrait};
use std::sync::Arc;
use tempfile::TempDir;
use tokio::fs;
use tokio::io::AsyncRead;

pub(super) const COMMIT_HASH_BYTES: usize = 20;

#[utoipa::path(
    post,
    path = "/build-requests/{session}/dispatch",
    operation_id = "postBuildRequestDispatch",
    tag = "build-requests",
    summary = "Finalise an upload session and queue an evaluation",
    description = "Step 3. After all `missing` blobs have been uploaded, the client posts\nhere to materialise `/nix/store/<hash>-source` from the staged files,\nsign it with the project's cache key, lazily create the per-project reserved\n`build-request` task on first use, and queue a new evaluation\ntargeting the supplied `target` attribute path (or the task's\nwildcard when omitted).\n\nRequests from `gradient run` use `run`. All matched attributes become exec jobs. Exec apps run as declared. Jobs for `devShells.*` run bash interactively in a shell environment. Other derivations run through their main program. That field can override job resources. `interactive` can store the program of the single matched job until a terminal connects. Exec jobs in build requests need the project setting \"Allow Exec Jobs in Build-Requests\".",
    params(("session" = UploadSessionId, Path)),
    request_body = DispatchRequest,
    responses((status = OK, description = "Evaluation queued", body = DispatchResponse), WebError)
)]
pub async fn post_dispatch(
    state: State<Arc<ServerState>>,
    sender: WorkCaller,
    Extension(api_key): Extension<MaybeApiKey>,
    Path(session_id): Path<UploadSessionId>,
    JsonBody(body): JsonBody<DispatchRequest>,
) -> WebResult<Json<BaseResponse<DispatchResponse>>> {
    let session = require::<EUploadSession>(&state.web_db, session_id).await?;

    let permissions = caller_project_mask(
        &state.web_db,
        sender.caller(api_key.as_ref()),
        session.project,
        api_key.as_ref(),
    )
    .await?;
    if !mask_grants(permissions, Permission::TriggerEvaluation) {
        return Err(WebError::not_found(Resource::UploadSession));
    }

    if session.dispatched_at.is_some() {
        return Err(BuildRequestRefusal::UploadSessionAlreadyDispatched.into());
    }

    if now() > session.expires_at {
        return Err(BuildRequestRefusal::UploadSessionExpired.into());
    }

    let missing: Vec<String> =
        serde_json::from_value(session.missing.clone()).context("corrupt session.missing JSON")?;
    if !missing.is_empty() {
        return Err(BuildRequestRefusal::BlobsStillMissing {
            count: missing.len(),
        }
        .into());
    }

    let manifest: Vec<ManifestEntry> = serde_json::from_value(session.manifest.clone())
        .context("corrupt session.manifest JSON")?;

    let input_overrides = body
        .input_overrides
        .into_iter()
        .map(|o| (o.input_name, o.url))
        .collect();

    let project = by_id::<EProject, _>(&state.web_db, session.project)
        .await?
        .ok_or_else(|| WebError::data_inconsistency(Resource::Project))?;
    let db = state.db();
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
            session: Some(session),
        },
    )
    .await?;

    let source_size = manifest
        .iter()
        .map(|entry| u64::try_from(entry.size).unwrap_or_default())
        .sum();
    let permit = admit(&state.config, &state.memory.upload_admission, source_size).await?;
    let staging = TempDir::new().context("create staging dir")?;
    materialise_staging(
        &state.nar_storage,
        &project.id.into_inner(),
        &manifest,
        staging.path(),
    )
    .await?;

    let response = finalize_build_request(
        &db,
        &state.graph,
        &project,
        &sender,
        options,
        directory_nar_reader(staging.path()),
        permit,
    )
    .await?;

    Ok(ok_json(response))
}

pub(super) struct BuildRequestOptions {
    pub target: Option<String>,
    pub input_overrides: Vec<(String, String)>,
    pub run: Option<RunOptions>,
    pub source: Option<BaseCommitRequest>,
    pub rev: Option<String>,
    pub last_modified: Option<i64>,
    pub dir: Option<String>,
    pub session: Option<MUploadSession>,
}

fn parse_base_commit(source: BaseCommitRequest) -> Result<(String, Vec<u8>), BuildRequestRefusal> {
    let repository: RepositoryUrl = check_url_has_no_login(&source.repository)
        .and_then(|()| source.repository.parse())
        .map_err(|e: InputError| BuildRequestRefusal::InvalidRepositoryUrl {
            reason: e.to_string(),
        })?;
    let commit_hash = hex_to_vec(&source.commit)
        .ok()
        .filter(|hash| hash.len() == COMMIT_HASH_BYTES)
        .ok_or(BuildRequestRefusal::InvalidCommitHash)?;
    Ok((repository.to_string(), commit_hash))
}

fn parse_rev(rev: &str) -> Result<Vec<u8>, BuildRequestRefusal> {
    hex_to_vec(rev)
        .ok()
        .filter(|hash| hash.len() == COMMIT_HASH_BYTES)
        .ok_or(BuildRequestRefusal::InvalidRev)
}

/// The directory of the flake inside the uploaded source, as the client named it. An empty
/// name is the top of the source.
fn parse_flake_dir(dir: Option<String>) -> Result<Option<String>, BuildRequestRefusal> {
    let Some(dir) = dir.filter(|dir| !dir.is_empty()) else {
        return Ok(None);
    };
    gradient_types::check_flake_dir(&dir).map_err(|e| {
        BuildRequestRefusal::InvalidFlakeDirectory {
            reason: e.to_string(),
        }
    })?;
    Ok(Some(dir))
}

/// The evaluation's repository for an uploaded source: its store path, with the flake's
/// directory as the `dir` query of a flake reference. The scheduler and the workers split it
/// again with `RepositoryLocation`, as they do for a repository URL.
fn source_repository(store_path: &str, flake_dir: Option<&str>) -> String {
    match flake_dir {
        Some(dir) => format!("{store_path}?dir={dir}"),
        None => store_path.to_owned(),
    }
}

/// The uploaded tree's commit time, kept on the commit row so that the evaluation can give
/// the flake the checkout's `lastModified`.
fn commit_time(seconds: Option<i64>) -> Option<chrono::NaiveDateTime> {
    seconds
        .and_then(|seconds| chrono::DateTime::from_timestamp(seconds, 0))
        .map(|time| time.naive_utc())
}

pub(super) struct AcceptedBuildRequestOptions {
    target: Option<String>,
    input_overrides: Vec<(String, String)>,
    run: Option<RunOptions>,
    base: Option<(String, Vec<u8>)>,
    rev: Option<Vec<u8>>,
    last_modified: Option<i64>,
    flake_dir: Option<String>,
    session: Option<MUploadSession>,
}

pub(super) async fn check_build_request_before_archive(
    db: &DbContext,
    project: &MProject,
    options: BuildRequestOptions,
) -> WebResult<AcceptedBuildRequestOptions> {
    for (input_name, url) in &options.input_overrides {
        check_flake_input_override(input_name, url)?;
    }
    let base = options.source.map(parse_base_commit).transpose()?;
    let rev = options.rev.as_deref().map(parse_rev).transpose()?;
    let flake_dir = parse_flake_dir(options.dir)?;
    refuse_when_caches_full(&db.web_db, &db.config, project.id).await?;
    Ok(AcceptedBuildRequestOptions {
        target: options.target,
        input_overrides: options.input_overrides,
        run: options.run,
        base,
        rev,
        last_modified: options.last_modified,
        flake_dir,
        session: options.session,
    })
}

async fn store_verified_source_archive(
    db: &DbContext,
    project: &MProject,
    sender: &WorkCaller,
    nar: &SourceNar,
) -> WebResult<StorePath> {
    if !upload_fits_storage_limit(
        &db.web_db,
        sender.user_id().or(project.created_by),
        db.config.cache.max_user_storage_gb,
        nar.verified.file_size(),
    )
    .await?
    {
        return Err(BuildRequestRefusal::UploadStorageLimitReachedForUser.into());
    }
    let mapper = db.project_mapper(project.id).await?;
    let stored = stored_source_path(&mapper, &nar.store_path)?;
    db.storage
        .nar_storage
        .move_verified_upload_to_final_storage_key(stored.hash(), &nar.temporary, &nar.verified)
        .await
        .context("store source NAR")?;
    Ok(stored)
}

pub(super) async fn finalize_build_request<R: AsyncRead + Send + Unpin>(
    db: &DbContext,
    graph: &Arc<Graph>,
    project: &MProject,
    sender: &WorkCaller,
    options: AcceptedBuildRequestOptions,
    source: R,
    permit: HeldPermit,
) -> WebResult<DispatchResponse> {
    let nar_storage = &db.storage.nar_storage;
    let nar = nar_storage
        .store_source_nar(source)
        .await
        .map_err(|e| match e.downcast::<SourceArchiveRefusal>() {
            Ok(refusal) => BuildRequestRefusal::from(refusal).into(),
            Err(e) => WebError::from(e.context("compress and store the source NAR")),
        })?;
    let stored = match store_verified_source_archive(db, project, sender, &nar).await {
        Ok(stored) => stored,
        Err(e) => {
            let _ = nar_storage
                .delete_temporary_nar_upload(nar.temporary.as_str())
                .await;
            return Err(e);
        }
    };
    let nar_size = nar.verified.nar_size();

    graph
        .commit_nar(NarCommit {
            store_path: stored.base(),
            content: NarCommitContent::ServerComputedNarAndCompressedFileHashesAndSizes(
                nar.verified,
            ),
            references: Vec::new(),
            deriver: None,
            ca: None,
            producer: StoredContentProducer::ProjectUserContentUpload {
                project: project.id,
                user: sender.user_id(),
                channel: CacheUploadChannel::RestHttpApiUpload,
                may_be_signed: false,
            },
        })
        .await
        .context("record source NAR")?;
    drop(permit);

    let tx = db.web_db.inner().begin().await?;
    let response = queue_build_request(
        &tx,
        &db.config,
        project,
        sender,
        BuildRequestSource {
            repository: source_repository(&stored.full(), options.flake_dir.as_deref()),
            // The checkout's commit, when the client named it: the evaluation then reads the
            // source as `path:<store path>?rev=<commit>&lastModified=<time>`, and `self.rev`
            // and `self.lastModified` match the checkout the client built from.
            commit_hash: options.rev.unwrap_or_else(|| vec![0; COMMIT_HASH_BYTES]),
            committed_at: commit_time(options.last_modified),
            commit_message: format!("Build request {}", nar.store_hash),
            target: options.target,
            input_overrides: options.input_overrides,
            run_options: options.run,
            base: options.base,
        },
    )
    .await?;

    if let Some(session) = options.session
        && gradient_db::upload_sessions::mark_dispatched(&tx, session, now())
            .await?
            .is_none()
    {
        return Err(BuildRequestRefusal::UploadSessionAlreadyDispatched.into());
    }

    // The next build request of the same source (a CI fan-out on one commit) names this hash
    // instead of uploading the NAR again.
    record_finalized_source_nar(
        &tx,
        project.id.into_inner(),
        &nar.content_hash,
        &stored.full(),
        nar_size,
    )
    .await?;

    tx.commit().await?;

    Ok(response)
}

/// Queues a build request on a source NAR the project holds from an earlier finalize: the
/// same rows as [`finalize_build_request`] writes after it stored the NAR, with the checkout's
/// commit and time the client named, and nothing uploaded.
pub(super) async fn queue_build_request_for_recorded_source(
    db: &DbContext,
    project: &MProject,
    sender: &WorkCaller,
    options: AcceptedBuildRequestOptions,
    content_hash: &str,
    source: &FinalizedSourceNar,
) -> WebResult<DispatchResponse> {
    let store_hash = StorePath::parse_stored_hash(&source.store_path)
        .map_err(|e| anyhow::anyhow!("the recorded source path is malformed: {e}"))?;
    let tx = db.web_db.inner().begin().await?;
    let response = queue_build_request(
        &tx,
        &db.config,
        project,
        sender,
        BuildRequestSource {
            repository: source_repository(&source.store_path, options.flake_dir.as_deref()),
            commit_hash: options.rev.unwrap_or_else(|| vec![0; COMMIT_HASH_BYTES]),
            committed_at: commit_time(options.last_modified),
            commit_message: format!("Build request {store_hash}"),
            target: options.target,
            input_overrides: options.input_overrides,
            run_options: options.run,
            base: options.base,
        },
    )
    .await?;
    touch_finalized_source_nar(&tx, project.id.into_inner(), content_hash).await?;
    tx.commit().await?;
    Ok(response)
}

pub(super) async fn refuse_when_caches_full<C: ConnectionTrait>(
    db: &C,
    config: &RuntimeConfig,
    project: gradient_types::ids::ProjectId,
) -> WebResult<()> {
    if project_caches_all_full(db, project, config.cache.max_storage_gb).await? {
        return Err(BuildRequestRefusal::CacheStorageFull.into());
    }
    Ok(())
}

fn stored_source_path(mapper: &StorePathMapper, store_path: &str) -> anyhow::Result<StorePath> {
    let original = OriginalStorePath::parse(store_path).context("source NAR store path")?;
    Ok(mapper.inbound(&original))
}

pub(super) struct BuildRequestSource {
    pub repository: String,
    pub commit_hash: Vec<u8>,
    pub committed_at: Option<chrono::NaiveDateTime>,
    pub commit_message: String,
    pub target: Option<String>,
    pub input_overrides: Vec<(String, String)>,
    pub run_options: Option<RunOptions>,
    pub base: Option<(String, Vec<u8>)>,
}

async fn refuse_when_build_limits_reached<C: ConnectionTrait>(
    db: &C,
    limits: &BuildArgs,
    job: gradient_types::ExecJobId,
    allows_project_credentials: bool,
) -> WebResult<()> {
    let depth = match allows_project_credentials {
        true => limits.max_build_request_depth.get(),
        false => 1,
    };
    if count_parent_job_levels(db, job).await? > u64::from(depth) {
        return Err(BuildRequestRefusal::BuildRequestTooDeep { limit: depth }.into());
    }
    let limit = limits.max_unfinished_build_requests_per_exec_job.get();
    if count_unfinished_exec_job_evaluations(db, job).await? >= u64::from(limit) {
        return Err(BuildRequestRefusal::TooManyUnfinishedBuildRequests { limit }.into());
    }
    Ok(())
}

pub(super) async fn queue_build_request<C: ConnectionTrait>(
    tx: &C,
    config: &RuntimeConfig,
    project: &MProject,
    sender: &WorkCaller,
    source: BuildRequestSource,
) -> WebResult<DispatchResponse> {
    let task = gradient_db::build_request_task::ensure_build_request_task(
        tx,
        project,
        config.eval.default_keep_evaluations(),
    )
    .await?;

    let target = source
        .target
        .map(|t| t.trim().to_string())
        .filter(|t| !t.is_empty())
        .unwrap_or_else(|| task.wildcard.clone());

    let author_name = match sender {
        WorkCaller::User(user) => user.name.clone(),
        WorkCaller::ApiKey(_) => "API key".to_owned(),
        WorkCaller::Job(_) => "exec job".to_owned(),
    };
    let commit = gradient_db::commits::insert(
        tx,
        MCommit {
            id: CommitId::now_v7(),
            message: source.commit_message,
            hash: source.commit_hash,
            author: sender.user_id(),
            author_name,
            committed_at: source.committed_at,
            ..Default::default()
        },
    )
    .await?;

    let started_by = match sender {
        WorkCaller::User(user) => Some(StartedBy::User(user.id)),
        WorkCaller::ApiKey(key) => Some(StartedBy::ApiKey(*key)),
        WorkCaller::Job(job) => {
            let parent = load_evaluation_with_job_lock(tx, job.job).await?;
            refuse_when_build_limits_reached(
                tx,
                &config.build,
                job.job,
                sender.allows_project_credentials_and_privileged_actions(),
            )
            .await?;
            parent.as_ref().and_then(StartedBy::from_evaluation)
        }
    };
    let (started_by, started_by_api_key_id) = StartedBy::split_started_by(started_by);
    let (base_repository, base_commit_hash) = source.base.unzip();
    let now_ts = now();
    let evaluation = gradient_db::evaluations::insert(
        tx,
        MEvaluation {
            id: EvaluationId::now_v7(),
            task: Some(task.id),
            repository: source.repository,
            commit: commit.id,
            wildcard: target,
            status: gradient_entity::evaluation::EvaluationStatus::Queued,
            concurrent: true,
            branch: gradient_types::branch_key::NO_BRANCH.to_owned(),
            parent_exec_job: sender.job_id(),
            started_by,
            started_by_api_key_id,
            run_options: source.run_options,
            allows_project_credentials_and_privileged_actions: sender
                .allows_project_credentials_and_privileged_actions(),
            is_from_fork_pull_request: sender.is_from_fork_pull_request(),
            base_repository,
            base_commit_hash,
            created_at: now_ts,
            updated_at: now_ts,
            ..Default::default()
        },
    )
    .await?;

    if !source.input_overrides.is_empty() {
        let rows: Vec<MEvaluationFlakeInputOverride> = source
            .input_overrides
            .into_iter()
            .map(|(input_name, url)| MEvaluationFlakeInputOverride {
                id: EvaluationFlakeInputOverrideId::now_v7(),
                evaluation: evaluation.id,
                input_name,
                url: Some(url),
            })
            .collect();
        gradient_db::evaluations::flake_input_overrides::insert_many(tx, rows).await?;
    }

    let cache = resolve_project_cache_name(tx, project.id).await?;

    Ok(DispatchResponse {
        evaluation: evaluation.id,
        task: task.id,
        commit: commit.id,
        cache,
    })
}

async fn resolve_project_cache_name<C: ConnectionTrait>(
    tx: &C,
    project: gradient_types::ids::ProjectId,
) -> WebResult<Option<String>> {
    let Some(link) = gradient_db::projects::caches::first_subscription_of(tx, project).await?
    else {
        return Ok(None);
    };

    Ok(by_id::<ECache, _>(tx, link.cache)
        .await?
        .filter(|c| c.active)
        .map(|c| c.name))
}

async fn materialise_staging(
    nar_storage: &NarStore,
    project_uuid: &uuid::Uuid,
    manifest: &[ManifestEntry],
    root: &std::path::Path,
) -> WebResult<()> {
    for entry in manifest {
        check_manifest_path(&entry.path)?;
        let hash_bytes = decode_blake3_hex(&entry.hash)?;
        let mut hash_array = [0u8; 32];
        hash_array.copy_from_slice(&hash_bytes);

        let data = nar_storage
            .get_blob(*project_uuid, &hash_array)
            .await
            .context("fetch blob")?
            .with_context(|| format!("blob {} disappeared from storage", entry.hash))?;

        if i64::try_from(data.len()).ok() != Some(entry.size) {
            return Err(BuildRequestRefusal::BlobSizeMismatch {
                name: entry.hash.clone(),
            }
            .into());
        }

        let target = root.join(&entry.path);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent).await.context("create dir")?;
        }

        fs::write(&target, data)
            .await
            .with_context(|| format!("write {}", entry.path))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use gradient_entity::{EXAMPLE_ORIGINAL_HASH, EXAMPLE_STORED_HASH, RotatedHashMapping};
    use gradient_types::CacheId;

    #[test]
    fn a_flake_directory_is_the_dir_query_of_the_source_repository() {
        let source = "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-source";
        let repository = |dir: Option<&str>| {
            parse_flake_dir(dir.map(str::to_owned))
                .map(|dir| source_repository(source, dir.as_deref()))
        };

        assert_eq!(repository(None).unwrap(), source);
        assert_eq!(repository(Some("")).unwrap(), source);
        let in_directory = repository(Some("members/first")).unwrap();
        assert_eq!(in_directory, format!("{source}?dir=members/first"));
        let location = gradient_types::RepositoryLocation::of(&in_directory);
        assert_eq!(
            (location.clone_url, location.flake_dir),
            (source, Some("members/first"))
        );
        for outside in [
            "..", "../x", "/etc", "a/../..", "a//b", "a/", "a?dir=b", "a&b", "a#b",
        ] {
            assert!(
                matches!(
                    repository(Some(outside)),
                    Err(BuildRequestRefusal::InvalidFlakeDirectory { .. })
                ),
                "{outside:?}"
            );
        }
    }

    #[test]
    fn a_source_nar_is_stored_under_its_mapped_path() {
        let mapper = StorePathMapper::for_cache(Arc::new(RotatedHashMapping), CacheId::nil());

        let stored = stored_source_path(
            &mapper,
            &format!("/nix/store/{EXAMPLE_ORIGINAL_HASH}-source"),
        )
        .expect("stored");

        assert_eq!(
            stored.full(),
            format!("/nix/store/{EXAMPLE_STORED_HASH}-source")
        );
    }
}
