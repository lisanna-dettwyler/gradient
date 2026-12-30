/*
 * SPDX-FileCopyrightText: 2026 Wavelens GmbH <info@wavelens.io>
 *
 * SPDX-License-Identifier: AGPL-3.0-only
 */

//! One upload per source: a finalized source NAR is recorded by its blake3 hash, found by
//! `GET /build-requests/source/by-hash/{hash}`, and a later build request of the same source
//! is created from the record without an upload.

use std::sync::Arc;

use axum::http::StatusCode;
use axum_test::{TestResponse, TestServer};
use gradient_entity::{cached_path, commit, evaluation};
use gradient_fixtures::database::TestDatabase;
use gradient_fixtures::rows;
use gradient_graph::Graph;
use gradient_storage::NarStore;
use gradient_test_support::state::TestState;
use gradient_test_support::web::bearer;
use gradient_types::SessionId;
use gradient_types::consts::BASE_ROLE_ADMIN_ID;
use gradient_types::ids::*;
use sea_orm::{
    ActiveModelBehavior, ActiveModelTrait, ColumnTrait, EntityTrait, IntoActiveModel, QueryFilter,
};
use tempfile::TempDir;

/// A NAR of one empty regular file.
const NAR: &[u8] = b"\x0d\0\0\0\0\0\0\0nix-archive-1\0\0\0\
    \x01\0\0\0\0\0\0\0(\0\0\0\0\0\0\0\
    \x04\0\0\0\0\0\0\0type\0\0\0\0\x07\0\0\0\0\0\0\0regular\0\
    \x08\0\0\0\0\0\0\0contents\0\0\0\0\0\0\0\0\
    \x01\0\0\0\0\0\0\0)\0\0\0\0\0\0\0";
const REV: &str = "0123456789abcdef0123456789abcdef01234567";
const LAST_MODIFIED: i64 = 1_700_000_000;

struct Instance {
    db: TestDatabase,
    server: TestServer,
    session: String,
    _dirs: [TempDir; 2],
}

async fn insert<M: IntoActiveModel<A>, A: ActiveModelTrait + ActiveModelBehavior + Send>(
    db: &TestDatabase,
    row: M,
) where
    <A::Entity as EntityTrait>::Model: IntoActiveModel<A>,
{
    row.into_active_model()
        .insert(&db.connection())
        .await
        .expect("the row is written");
}

async fn instance() -> Instance {
    let db = TestDatabase::create().await;
    let session = SessionId::now_v7();
    insert(&db, rows::user()).await;
    insert(&db, rows::live_session(session)).await;
    insert(&db, rows::admin_role()).await;
    insert(&db, rows::project()).await;
    insert(&db, rows::project_member(BASE_ROLE_ADMIN_ID)).await;
    let nar_dir = TempDir::new().expect("a NAR directory");
    let base_dir = TempDir::new().expect("a base directory");
    let base_dir_path = base_dir.path().to_path_buf();
    let graph = Graph::new();
    let state = TestState::new()
        .web_db(db.connection())
        .worker_db(db.connection())
        .cache_db(db.connection())
        .nar_storage(NarStore::local(nar_dir.path()).expect("a local NAR store"))
        .graph(Arc::clone(&graph))
        .config(move |config| config.server.base_dir = base_dir_path)
        .build();
    graph
        .spawn(state.db(), None, None)
        .await
        .expect("the graph writer starts");
    Instance {
        db,
        server: TestServer::new(gradient_web::create_router(state).expect("the router builds")),
        session: bearer(session),
        _dirs: [nar_dir, base_dir],
    }
}

fn hash() -> String {
    blake3::hash(NAR).to_hex().to_string()
}

async fn lookup(instance: &Instance, hash: &str, query: &str) -> serde_json::Value {
    let response = instance
        .server
        .get(&format!(
            "/api/v1/build-requests/source/by-hash/{hash}?project=test-project{query}"
        ))
        .add_header("authorization", instance.session.clone())
        .await;
    response.assert_status_ok();
    response.json::<serde_json::Value>()["message"].clone()
}

async fn put_chunk(instance: &Instance, upload: &str) {
    let response = instance
        .server
        .put(&format!(
            "/api/v1/build-requests/source/{upload}/chunk?offset=0&project=test-project"
        ))
        .add_header("authorization", instance.session.clone())
        .bytes(NAR.to_vec().into())
        .await;
    response.assert_status_ok();
}

async fn finalize(instance: &Instance, upload: &str, body: serde_json::Value) -> TestResponse {
    instance
        .server
        .post(&format!(
            "/api/v1/build-requests/source/{upload}/finalize?project=test-project"
        ))
        .add_header("authorization", instance.session.clone())
        .json(&body)
        .await
}

fn evaluation_of(response: TestResponse) -> EvaluationId {
    response.assert_status_ok();
    let body = response.json::<serde_json::Value>();
    body["message"]["evaluation"]
        .as_str()
        .and_then(|id| id.parse().ok())
        .unwrap_or_else(|| panic!("an evaluation id in {body}"))
}

#[tokio::test]
async fn a_build_request_of_a_source_the_project_holds_uploads_nothing() {
    let instance = instance().await;
    let hash = hash();

    assert_eq!(lookup(&instance, &hash, "").await["state"], "absent");

    // the first caller uploads and finalizes
    let first = format!("{hash}-first");
    put_chunk(&instance, &first).await;
    assert_eq!(
        lookup(&instance, &hash, "").await["state"],
        "in_flight",
        "a chunk under the hash's upload id puts the source in flight"
    );
    let uploaded = evaluation_of(
        finalize(
            &instance,
            &first,
            serde_json::json!({ "target": "packages.x86_64-linux.hello" }),
        )
        .await,
    );
    let found = lookup(&instance, &hash, "").await;
    assert_eq!(found["state"], "present", "{found}");
    let store_path = found["store_path"]
        .as_str()
        .expect("the stored path")
        .to_owned();
    assert!(store_path.ends_with("-source"), "{store_path}");
    assert_eq!(found["nar_size"], NAR.len());
    assert_eq!(
        lookup(&instance, &hash, &format!("&claim={hash}-second&wait=5")).await["state"],
        "present",
        "the finalize ended the upload in flight"
    );

    // the second caller finalizes from the record, with its own checkout facts
    let second = format!("{hash}-second");
    let reused = evaluation_of(
        finalize(
            &instance,
            &second,
            serde_json::json!({
                "target": "packages.x86_64-linux.other",
                "source_hash": hash,
                "rev": REV,
                "last_modified": LAST_MODIFIED,
            }),
        )
        .await,
    );
    assert_ne!(uploaded, reused);
    let evaluation = evaluation::Entity::find_by_id(reused)
        .one(&instance.db.connection())
        .await
        .expect("the evaluation is read")
        .expect("the evaluation exists");
    assert_eq!(evaluation.repository, store_path);
    assert_eq!(evaluation.wildcard, "packages.x86_64-linux.other");
    let commit = commit::Entity::find_by_id(evaluation.commit)
        .one(&instance.db.connection())
        .await
        .expect("the commit is read")
        .expect("the commit exists");
    assert_eq!(hex::encode(&commit.hash), REV);
    assert_eq!(
        commit.committed_at.map(|at| at.and_utc().timestamp()),
        Some(LAST_MODIFIED)
    );
    assert_eq!(
        evaluation::Entity::find_by_id(uploaded)
            .one(&instance.db.connection())
            .await
            .expect("the evaluation is read")
            .expect("the first evaluation exists")
            .repository,
        store_path,
        "both evaluations read the same stored source"
    );

    // a repeated finalize under the same upload id gets the same evaluation
    let repeated = evaluation_of(
        finalize(
            &instance,
            &second,
            serde_json::json!({ "target": "packages.x86_64-linux.other", "source_hash": hash }),
        )
        .await,
    );
    assert_eq!(repeated, reused);

    // a hash the project does not hold
    let unknown = "f".repeat(64);
    assert_eq!(lookup(&instance, &unknown, "").await["state"], "absent");
    finalize(
        &instance,
        &format!("{unknown}-third"),
        serde_json::json!({ "target": "x", "source_hash": unknown }),
    )
    .await
    .assert_status(StatusCode::NOT_FOUND);

    instance.db.finish().await;
}

#[tokio::test]
async fn a_build_request_names_the_flake_directory_in_its_repository() {
    let instance = instance().await;
    let hash = hash();
    let repository_of = async |evaluation: EvaluationId| {
        let evaluation = evaluation::Entity::find_by_id(evaluation)
            .one(&instance.db.connection())
            .await
            .expect("the evaluation is read")
            .expect("the evaluation exists");
        (evaluation.repository, evaluation.wildcard)
    };

    // an upload for the flake in one directory
    let first = format!("{hash}-first");
    put_chunk(&instance, &first).await;
    let uploaded = evaluation_of(
        finalize(
            &instance,
            &first,
            serde_json::json!({
                "target": "packages.x86_64-linux.first-*",
                "dir": "members/first",
            }),
        )
        .await,
    );
    let store_path = lookup(&instance, &hash, "").await["store_path"]
        .as_str()
        .expect("the stored path")
        .to_owned();
    assert_eq!(
        repository_of(uploaded).await,
        (
            format!("{store_path}?dir=members/first"),
            "packages.x86_64-linux.first-*".to_owned()
        )
    );

    // the same source is reused for another directory, and for the flake at the top
    let reuse = async |upload: &str, dir: Option<&str>| {
        let mut body = serde_json::json!({ "target": "x", "source_hash": hash });
        if let Some(dir) = dir {
            body["dir"] = dir.into();
        }
        finalize(&instance, &format!("{hash}-{upload}"), body).await
    };
    let second = evaluation_of(reuse("second", Some("members/second")).await);
    let top = evaluation_of(reuse("top", None).await);
    assert_eq!(
        repository_of(second).await.0,
        format!("{store_path}?dir=members/second")
    );
    assert_eq!(repository_of(top).await.0, store_path);

    // a directory outside the source is refused before anything is queued
    for (upload, outside) in [("up", "../outside"), ("abs", "/etc"), ("query", "a?dir=b")] {
        reuse(upload, Some(outside))
            .await
            .assert_status(StatusCode::BAD_REQUEST);
    }
    let queued = evaluation::Entity::find()
        .all(&instance.db.connection())
        .await
        .expect("the evaluations are read");
    assert_eq!(queued.len(), 3);

    instance.db.finish().await;
}

#[tokio::test]
async fn a_record_whose_nar_is_gone_is_dropped_and_the_source_is_uploaded_again() {
    let instance = instance().await;
    let hash = hash();
    let first = format!("{hash}-first");
    put_chunk(&instance, &first).await;
    evaluation_of(finalize(&instance, &first, serde_json::json!({ "target": "x" })).await);
    let store_path = lookup(&instance, &hash, "").await["store_path"]
        .as_str()
        .expect("the stored path")
        .to_owned();
    let store_hash = store_path
        .trim_start_matches("/nix/store/")
        .split('-')
        .next()
        .expect("the hash part")
        .to_owned();

    // the garbage collection took the NAR
    cached_path::Entity::delete_many()
        .filter(cached_path::Column::Hash.eq(store_hash))
        .exec(&instance.db.connection())
        .await
        .expect("the cached path is deleted");

    assert_eq!(lookup(&instance, &hash, "").await["state"], "absent");
    finalize(
        &instance,
        &format!("{hash}-second"),
        serde_json::json!({ "target": "x", "source_hash": hash }),
    )
    .await
    .assert_status(StatusCode::NOT_FOUND);

    // uploaded again, the source is recorded again
    let third = format!("{hash}-third");
    put_chunk(&instance, &third).await;
    evaluation_of(finalize(&instance, &third, serde_json::json!({ "target": "x" })).await);
    assert_eq!(lookup(&instance, &hash, "").await["state"], "present");

    instance.db.finish().await;
}

#[tokio::test]
async fn a_claimed_hash_is_in_flight_for_the_other_steps_under_the_same_account() {
    let instance = instance().await;
    let hash = hash();
    let (claimed, other) = (format!("{hash}-claimed"), format!("{hash}-other"));

    assert_eq!(
        lookup(&instance, &hash, &format!("&claim={claimed}")).await["state"],
        "absent",
        "the first step claims the hash"
    );
    assert_eq!(
        lookup(&instance, &hash, &format!("&claim={other}")).await["state"],
        "in_flight",
        "another step under the same account waits"
    );
    assert_eq!(lookup(&instance, &hash, "").await["state"], "in_flight");
    assert_eq!(
        lookup(&instance, &hash, &format!("&claim={other}&wait=1")).await["state"],
        "in_flight",
        "a wait that runs out answers in flight"
    );
    assert_eq!(
        lookup(&instance, &hash, &format!("&claim={claimed}")).await["state"],
        "absent",
        "the first step renews its own claim"
    );

    put_chunk(&instance, &claimed).await;
    assert_eq!(
        lookup(&instance, &hash, &format!("&claim={other}")).await["state"],
        "in_flight"
    );
    finalize(&instance, &claimed, serde_json::json!({ "target": "x" }))
        .await
        .assert_status_ok();
    assert_eq!(
        lookup(&instance, &hash, &format!("&claim={other}&wait=1")).await["state"],
        "present"
    );

    instance.db.finish().await;
}
