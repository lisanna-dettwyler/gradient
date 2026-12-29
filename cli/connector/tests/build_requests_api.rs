// SPDX-FileCopyrightText: 2026 Wavelens GmbH <info@wavelens.io>
// SPDX-License-Identifier: AGPL-3.0-only

use connector::{Client, ConnectorError};
use wiremock::matchers::{method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

const CHUNK_PATH: &str = "/api/v1/build-requests/source/abc/chunk";

fn client(server: &MockServer) -> Client {
    Client::builder()
        .base_url(server.uri())
        .token("t")
        .build()
        .expect("client")
}

async fn upload_chunk(server: &MockServer) -> Result<u64, ConnectorError> {
    client(server)
        .build_requests()
        .upload_source_chunk(
            "abc",
            "p",
            0,
            bytes::Bytes::from_static(&[1, 2, 3]),
            &|_| {},
        )
        .await
}

#[tokio::test]
async fn a_rate_limited_source_chunk_is_sent_again() {
    let server = MockServer::start().await;
    Mock::given(method("PUT"))
        .and(path(CHUNK_PATH))
        .respond_with(ResponseTemplate::new(429).insert_header("Retry-After", "0"))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .and(path(CHUNK_PATH))
        .and(query_param("project", "p"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "error": false, "message": { "received": 3 }
        })))
        .mount(&server)
        .await;

    assert_eq!(upload_chunk(&server).await.unwrap(), 3);
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1].body, [1, 2, 3]);
}

#[tokio::test]
async fn a_chunk_refused_twice_by_the_rate_limit_is_sent_a_third_time_at_the_same_offset() {
    let server = MockServer::start().await;
    Mock::given(method("PUT"))
        .and(path(CHUNK_PATH))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("Retry-After", "0")
                .set_body_string("Too Many Requests! Wait for 0s"),
        )
        .up_to_n_times(2)
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .and(path(CHUNK_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "error": false, "message": { "received": 3 }
        })))
        .mount(&server)
        .await;

    let resends = std::sync::Mutex::new(Vec::new());
    let received = client(&server)
        .build_requests()
        .upload_source_chunk(
            "abc",
            "p",
            0,
            bytes::Bytes::from_static(&[1, 2, 3]),
            &|resend| {
                resends.lock().unwrap().push(resend.clone());
            },
        )
        .await
        .unwrap();
    assert_eq!(received, 3);
    let resends = resends.into_inner().unwrap();
    assert_eq!(resends.len(), 2);
    assert_eq!((resends[0].attempt, resends[1].attempt), (1, 2));
    assert!(
        resends[0].reason.starts_with("429"),
        "{}",
        resends[0].reason
    );
    assert_eq!(resends[0].wait, std::time::Duration::from_secs(1));
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 3);
    for request in &requests {
        assert_eq!(request.body, [1, 2, 3]);
        assert_eq!(request.url.query(), Some("offset=0&project=p"));
    }
}

#[tokio::test]
async fn a_rate_limit_answer_without_retry_after_is_also_sent_again() {
    let server = MockServer::start().await;
    Mock::given(method("PUT"))
        .and(path(CHUNK_PATH))
        .respond_with(ResponseTemplate::new(429))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .and(path(CHUNK_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "error": false, "message": { "received": 3 }
        })))
        .mount(&server)
        .await;

    assert_eq!(upload_chunk(&server).await.unwrap(), 3);
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn a_proxy_502_from_an_early_close_is_sent_again() {
    let server = MockServer::start().await;
    Mock::given(method("PUT"))
        .and(path(CHUNK_PATH))
        .respond_with(ResponseTemplate::new(502).set_body_string("<html>502 Bad Gateway</html>"))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .and(path(CHUNK_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "error": false, "message": { "received": 3 }
        })))
        .mount(&server)
        .await;

    assert_eq!(upload_chunk(&server).await.unwrap(), 3);
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn a_connection_closed_before_any_answer_is_sent_again() {
    use std::io::{Read, Write};

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        // first connection: read a little of the request, then close it without an answer
        let (mut conn, _) = listener.accept().unwrap();
        let _ = conn.read(&mut [0u8; 256]).unwrap();
        drop(conn);
        // second connection: answer the whole request
        let (mut conn, _) = listener.accept().unwrap();
        let mut request = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            let n = conn.read(&mut buf).unwrap();
            request.extend_from_slice(&buf[..n]);
            if n == 0 || request.ends_with(&[1, 2, 3]) {
                break;
            }
        }
        let body = r#"{"error":false,"message":{"received":3}}"#;
        conn.write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .unwrap();
    });

    let client = Client::builder()
        .base_url(format!("http://{addr}"))
        .token("t")
        .build()
        .expect("client");
    let received = client
        .build_requests()
        .upload_source_chunk(
            "abc",
            "p",
            0,
            bytes::Bytes::from_static(&[1, 2, 3]),
            &|_| {},
        )
        .await
        .expect("the chunk is sent again on a new connection");
    assert_eq!(received, 3);
}

#[tokio::test]
async fn a_server_that_asks_for_a_long_wait_ends_the_upload() {
    let server = MockServer::start().await;
    Mock::given(method("PUT"))
        .and(path(CHUNK_PATH))
        .respond_with(ResponseTemplate::new(503).insert_header("Retry-After", "3600"))
        .mount(&server)
        .await;

    let error = upload_chunk(&server).await.unwrap_err();
    assert!(
        matches!(error, ConnectorError::Api { status, .. } if status.as_u16() == 503),
        "{error}"
    );
}

#[tokio::test]
async fn a_500_from_a_loaded_object_store_is_sent_again() {
    let server = MockServer::start().await;
    Mock::given(method("PUT"))
        .and(path(CHUNK_PATH))
        .respond_with(ResponseTemplate::new(500).set_body_json(serde_json::json!({
            "error": true, "message": "Internal server error"
        })))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .and(path(CHUNK_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "error": false, "message": { "received": 3 }
        })))
        .mount(&server)
        .await;

    assert_eq!(upload_chunk(&server).await.unwrap(), 3);
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}
