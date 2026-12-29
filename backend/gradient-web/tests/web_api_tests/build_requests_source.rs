/*
 * SPDX-FileCopyrightText: 2026 Wavelens GmbH <info@wavelens.io>
 *
 * SPDX-License-Identifier: AGPL-3.0-only
 */

use axum::http::StatusCode;
use axum_test::multipart::{MultipartForm, Part};
use gradient_entity::ids::*;
use gradient_fixtures::mock::{mock_db, model_to_row_with_was_inserted};
use gradient_fixtures::rows::{
    build_request_commit, build_request_task, project_member, queued_evaluation, write_role,
};
use gradient_test_support::web::{make_test_server, make_token, with_auth};
use gradient_types::SessionId;
use gradient_types::consts::BASE_ROLE_WRITE_ID;
use sea_orm::{MockDatabase, MockExecResult};
use serde_json::Value;

fn with_project_access(db: MockDatabase) -> MockDatabase {
    db.append_query_results([vec![gradient_fixtures::rows::project()]])
        .append_query_results([vec![project_member(BASE_ROLE_WRITE_ID)]])
        .append_query_results([vec![write_role()]])
}

const EMPTY_FILE_NAR: &[u8] = b"\x0d\0\0\0\0\0\0\0nix-archive-1\0\0\0\
    \x01\0\0\0\0\0\0\0(\0\0\0\0\0\0\0\
    \x04\0\0\0\0\0\0\0type\0\0\0\0\x07\0\0\0\0\0\0\0regular\0\
    \x08\0\0\0\0\0\0\0contents\0\0\0\0\0\0\0\0\
    \x01\0\0\0\0\0\0\0)\0\0\0\0\0\0\0";

fn source_url() -> String {
    "/api/v1/build-requests/source?project=test-project".to_string()
}

#[tokio::test]
async fn source_upload_creates_queued_eval() {
    let session_id = SessionId::now_v7();
    let token = make_token(session_id);

    let task_id = TaskId::now_v7();
    let task_model = build_request_task(task_id);
    let commit_model = build_request_commit();
    let eval_model = queued_evaluation(task_id, commit_model.id);

    let db = with_project_access(with_auth(mock_db(), session_id))
        .append_query_results([Vec::<gradient_entity::project_cache::Model>::new()])
        .append_query_results([vec![model_to_row_with_was_inserted(
            task_model.clone(),
            true,
        )]])
        .append_query_results([vec![commit_model.clone()]])
        .append_exec_results([MockExecResult {
            last_insert_id: 0,
            rows_affected: 1,
        }])
        .append_query_results([vec![eval_model.clone()]])
        .append_exec_results([MockExecResult {
            last_insert_id: 0,
            rows_affected: 1,
        }])
        .append_query_results([Vec::<gradient_entity::project_cache::Model>::new()]);

    let server = make_test_server(db.into_connection());

    let form = MultipartForm::new()
        .add_part("nar", Part::bytes(EMPTY_FILE_NAR.to_vec()))
        .add_text("target", "packages.x86_64-linux.hello")
        .add_text("system", "x86_64-linux");

    let res = server
        .post(&source_url())
        .add_header("authorization", format!("Bearer {}", token))
        .multipart(form)
        .await;

    res.assert_status_ok();
    let body: Value = res.json();
    assert_eq!(body["error"], false);
    assert_eq!(
        body["message"]["evaluation"].as_str().unwrap(),
        eval_model.id.to_string()
    );
    assert!(body["message"]["cache"].is_null());
}

#[tokio::test]
async fn source_upload_missing_nar_is_400() {
    let session_id = SessionId::now_v7();
    let token = make_token(session_id);

    let db = with_project_access(with_auth(mock_db(), session_id));

    let server = make_test_server(db.into_connection());

    let form = MultipartForm::new().add_text("target", "x");

    let res = server
        .post(&source_url())
        .add_header("authorization", format!("Bearer {}", token))
        .multipart(form)
        .await;

    res.assert_status(StatusCode::BAD_REQUEST);
}

mod lookup_by_hash {
    use super::with_project_access;
    use axum::http::StatusCode;
    use gradient_entity::cached_path;
    use gradient_fixtures::mock::mock_db;
    use gradient_fixtures::test_date;
    use gradient_test_support::web::{make_test_server, make_token, with_auth};
    use gradient_types::SessionId;
    use gradient_types::ids::CachedPathId;
    use sea_orm::Value;
    use serde_json::Value as Json;
    use std::collections::BTreeMap;

    const HASH: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const STORE_HASH: &str = "0123456789abcdfghijklmnpqrsvwxyz";

    fn lookup_url(hash: &str) -> String {
        format!("/api/v1/build-requests/source/by-hash/{hash}?project=test-project")
    }

    fn record() -> BTreeMap<String, Value> {
        BTreeMap::from([
            (
                "store_path".to_owned(),
                format!("/nix/store/{STORE_HASH}-source").into(),
            ),
            ("nar_size".to_owned(), 3_i64.into()),
        ])
    }

    fn stored_copy() -> cached_path::Model {
        cached_path::Model {
            id: CachedPathId::now_v7(),
            hash: STORE_HASH.into(),
            nar_object_storage_key: "nars/source".into(),
            package: "source".into(),
            file_hash: None,
            file_size: None,
            nar_size: 3,
            nar_hash: "sha256:0000000000000000000000000000000000000000000000000000".into(),
            ca: None,
            references: None,
            deriver: None,
            debug_info_indexed: false,
            server_computed_hashes_and_sizes: true,
            server_computed_store_path: true,
            storage_limit_user: None,
            created_at: test_date(),
        }
    }

    #[tokio::test]
    async fn a_source_nobody_finalized_is_absent() {
        let session_id = SessionId::now_v7();
        let db = with_project_access(with_auth(mock_db(), session_id))
            .append_query_results([Vec::<BTreeMap<String, Value>>::new()]);
        let server = make_test_server(db.into_connection());

        let res = server
            .get(&lookup_url(HASH))
            .add_header(
                "authorization",
                format!("Bearer {}", make_token(session_id)),
            )
            .await;

        res.assert_status_ok();
        let body: Json = res.json();
        assert_eq!(body["message"]["state"], "absent");
        assert!(body["message"].get("store_path").is_none(), "{body}");
    }

    #[tokio::test]
    async fn a_recorded_source_the_project_still_holds_is_present() {
        let session_id = SessionId::now_v7();
        let db = with_project_access(with_auth(mock_db(), session_id))
            .append_query_results([vec![record()]])
            .append_query_results([vec![stored_copy()]]);
        let server = make_test_server(db.into_connection());

        let res = server
            .get(&lookup_url(HASH))
            .add_header(
                "authorization",
                format!("Bearer {}", make_token(session_id)),
            )
            .await;

        res.assert_status_ok();
        let body: Json = res.json();
        assert_eq!(body["message"]["state"], "present");
        assert_eq!(
            body["message"]["store_path"],
            format!("/nix/store/{STORE_HASH}-source")
        );
        assert_eq!(body["message"]["nar_size"], 3);
    }

    #[tokio::test]
    async fn a_hash_that_is_not_64_hex_characters_is_refused() {
        let session_id = SessionId::now_v7();
        let db = with_auth(mock_db(), session_id);
        let server = make_test_server(db.into_connection());

        let res = server
            .get(&lookup_url("not-a-hash"))
            .add_header(
                "authorization",
                format!("Bearer {}", make_token(session_id)),
            )
            .await;

        res.assert_status(StatusCode::BAD_REQUEST);
    }
}
