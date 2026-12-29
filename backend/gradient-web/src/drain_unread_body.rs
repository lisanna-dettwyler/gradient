/*
 * SPDX-FileCopyrightText: 2026 Wavelens GmbH <info@wavelens.io>
 *
 * SPDX-License-Identifier: AGPL-3.0-only
 */

//! A refusal sent before the request body is read ends the connection: HTTP/1.1 cannot resume
//! reading the body after the response, so the server writes the status and closes the socket. A
//! reverse proxy still streaming that body to the server (`proxy_request_buffering off`) sees a
//! broken pipe and answers its client `502 Bad Gateway` instead of the refusal; the client never
//! learns the status or its `Retry-After`. The rate limit, the upload budget and the authorization
//! all answer an upload route before the first body byte. This layer reads the part of the body
//! that the handler left unread, within a size and a time cap, before the response goes out.

use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::middleware::Next;
use axum::response::Response;
use gradient_util::upload_progress::UPLOAD_IDLE_TIMEOUT;
use http_body::{Body as _, Frame, SizeHint};
use http_body_util::BodyExt as _;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, ready};

/// Bytes read for a handler that answered early. An upload chunk is at most
/// `NAR_UPLOAD_CHUNK_LIMIT` (64 MiB). A body known to be larger than this is left to the
/// connection close.
pub(crate) const DRAIN_CAP: u64 = 128 * 1024 * 1024;

type Slot = Arc<Mutex<Option<Body>>>;

/// Reads the unread rest of the request body before a response leaves. Put this layer outside the
/// rate limit and the authorization of an upload route, so their refusals pass through it.
pub(crate) async fn drain_unread_body_before_response(request: Request, next: Next) -> Response {
    let (parts, body) = request.into_parts();
    let slot: Slot = Arc::new(Mutex::new(None));
    let body = Body::new(HandedBackBody {
        inner: Some(body),
        ended: false,
        slot: Arc::clone(&slot),
    });
    let response = next.run(Request::from_parts(parts, body)).await;
    let unread = slot.lock().unwrap_or_else(|e| e.into_inner()).take();
    if let Some(body) = unread {
        drain(body, DRAIN_CAP).await;
    }
    response
}

/// Reads `body` to its end. Stops after `cap` bytes, at the first error, or after
/// `UPLOAD_IDLE_TIMEOUT`. Returns the number of bytes read.
async fn drain(mut body: Body, cap: u64) -> u64 {
    if body.size_hint().lower() > cap {
        return 0;
    }
    let deadline = tokio::time::Instant::now() + UPLOAD_IDLE_TIMEOUT;
    let mut read = 0;
    loop {
        match tokio::time::timeout_at(deadline, body.frame()).await {
            Ok(Some(Ok(frame))) => {
                read += frame.data_ref().map_or(0, |data| data.len() as u64);
                if read > cap {
                    return read;
                }
            }
            _ => return read,
        }
    }
}

/// The request body as the handler sees it. On drop before its end, the inner body goes back to
/// the slot, so the layer can read the rest.
struct HandedBackBody {
    inner: Option<Body>,
    ended: bool,
    slot: Slot,
}

impl http_body::Body for HandedBackBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        let this = &mut *self;
        let Some(inner) = this.inner.as_mut() else {
            return Poll::Ready(None);
        };
        let next = ready!(Pin::new(inner).poll_frame(cx));
        if !matches!(next, Some(Ok(_))) {
            this.ended = true;
        }
        Poll::Ready(next)
    }

    fn is_end_stream(&self) -> bool {
        self.inner
            .as_ref()
            .is_none_or(|inner| inner.is_end_stream())
    }

    fn size_hint(&self) -> SizeHint {
        self.inner
            .as_ref()
            .map_or_else(|| SizeHint::with_exact(0), |inner| inner.size_hint())
    }
}

impl Drop for HandedBackBody {
    fn drop(&mut self) {
        if self.ended {
            return;
        }
        if let Some(inner) = self.inner.take() {
            *self.slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(inner);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::http::StatusCode;
    use axum::routing::put;
    use futures::StreamExt as _;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tower::ServiceExt as _;

    const FRAME: usize = 1024;
    const FRAMES: usize = 8;

    /// A body of `FRAMES` frames of `FRAME` bytes; `polled` counts the frames handed out.
    fn counted_body(polled: &Arc<AtomicUsize>) -> Body {
        let polled = Arc::clone(polled);
        Body::from_stream(futures::stream::iter((0..FRAMES).map(move |_| {
            polled.fetch_add(1, Ordering::SeqCst);
            Ok::<_, std::io::Error>(Bytes::from(vec![0u8; FRAME]))
        })))
    }

    fn app(handler: axum::routing::MethodRouter) -> Router {
        Router::new()
            .route("/upload", handler)
            .layer(axum::middleware::from_fn(drain_unread_body_before_response))
    }

    async fn send(app: Router, polled: &Arc<AtomicUsize>) -> StatusCode {
        let request = Request::builder()
            .method("PUT")
            .uri("/upload")
            .body(counted_body(polled))
            .unwrap();
        app.oneshot(request).await.unwrap().status()
    }

    #[tokio::test]
    async fn a_refusal_before_the_first_body_byte_leaves_after_the_body_is_read() {
        let polled = Arc::new(AtomicUsize::new(0));
        let status = send(
            app(put(|| async { StatusCode::TOO_MANY_REQUESTS })),
            &polled,
        )
        .await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(polled.load(Ordering::SeqCst), FRAMES);
    }

    #[tokio::test]
    async fn a_refusal_after_a_partial_read_leaves_after_the_rest_is_read() {
        let polled = Arc::new(AtomicUsize::new(0));
        let status = send(
            app(put(|body: Body| async move {
                let mut data = body.into_data_stream();
                let _ = data.next().await;
                StatusCode::PAYLOAD_TOO_LARGE
            })),
            &polled,
        )
        .await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(polled.load(Ordering::SeqCst), FRAMES);
    }

    #[tokio::test]
    async fn a_body_the_handler_read_is_not_read_again() {
        let polled = Arc::new(AtomicUsize::new(0));
        let status = send(
            app(put(|body: Body| async move {
                let read = body.collect().await.unwrap().to_bytes().len();
                assert_eq!(read, FRAMES * FRAME);
                StatusCode::OK
            })),
            &polled,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(polled.load(Ordering::SeqCst), FRAMES);
    }

    #[tokio::test]
    async fn a_refusal_from_a_layer_inside_passes_through_the_drain() {
        use tower_governor::GovernorLayer;
        use tower_governor::governor::GovernorConfigBuilder;
        use tower_governor::key_extractor::GlobalKeyExtractor;

        let limit = Arc::new(
            GovernorConfigBuilder::default()
                .per_second(3600)
                .burst_size(1)
                .key_extractor(GlobalKeyExtractor)
                .finish()
                .unwrap(),
        );
        let app = Router::new()
            .route(
                "/upload",
                put(|body: Body| async move {
                    let _ = body.collect().await;
                    StatusCode::OK
                }),
            )
            .route_layer(GovernorLayer::new(limit))
            .route_layer(axum::middleware::from_fn(drain_unread_body_before_response));

        let first = Arc::new(AtomicUsize::new(0));
        assert_eq!(send(app.clone(), &first).await, StatusCode::OK);
        assert_eq!(first.load(Ordering::SeqCst), FRAMES);

        let second = Arc::new(AtomicUsize::new(0));
        assert_eq!(send(app, &second).await, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(second.load(Ordering::SeqCst), FRAMES);
    }

    #[tokio::test]
    async fn the_drain_stops_above_its_cap() {
        let polled = Arc::new(AtomicUsize::new(0));
        let read = drain(counted_body(&polled), 3 * FRAME as u64).await;
        assert!(read > 3 * FRAME as u64, "{read}");
        assert!(polled.load(Ordering::SeqCst) < FRAMES);
    }

    #[tokio::test]
    async fn a_body_declared_above_the_cap_is_not_read() {
        let declared = Body::from(vec![0u8; 2 * FRAME]);
        assert_eq!(drain(declared, FRAME as u64).await, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_body_that_never_arrives_is_given_up_after_the_idle_timeout() {
        let started = tokio::time::Instant::now();
        let body = Body::from_stream(futures::stream::pending::<Result<Bytes, std::io::Error>>());
        assert_eq!(drain(body, DRAIN_CAP).await, 0);
        assert_eq!(started.elapsed(), UPLOAD_IDLE_TIMEOUT);
    }
}
