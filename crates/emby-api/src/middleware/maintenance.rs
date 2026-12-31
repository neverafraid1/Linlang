//! Drain streaming downloads before closing the pool or replacing live files.

use std::{sync::Arc, task::Poll};

use axum::{
    body::{Body, HttpBody},
    extract::{Request, State},
    http::{Method, StatusCode},
    middleware::Next,
    response::Response,
};
use emby_app::runtime::{MaintenanceAdmission, MaintenanceLease};
use futures_util::{StreamExt, stream};
use tokio::sync::watch;

pub(crate) async fn admit_request(
    State(admission): State<Arc<MaintenanceAdmission>>,
    request: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let lease = admission
        .admit()
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let download = request.method() == Method::GET;
    // Never race the handler against shutdown. It may still own a database
    // operation, a filesystem mutation or an upgrade handshake.
    let response = next.run(request).await;
    if !download || response.body().is_end_stream() || response.body().size_hint().exact().is_some()
    {
        return Ok(response);
    }

    // ReaderStream, relay and playback bodies have an unknown body size hint
    // even when the range or backup handler sets a Content-Length header.
    let shutdown_rx = admission.subscribe_transfer_shutdown();
    Ok(response.map(|body| transfer_body(body, lease, shutdown_rx)))
}

fn transfer_body(
    body: Body,
    lease: MaintenanceLease,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Body {
    let mut shutdown = Box::pin(async move {
        emby_core::concurrency::wait_for_shutdown(&mut shutdown_rx).await;
    });
    let mut active = Some((body.into_data_stream(), lease));
    Body::from_stream(stream::poll_fn(move |cx| {
        let Some((chunks, _)) = active.as_mut() else {
            return Poll::Ready(None);
        };
        if shutdown.as_mut().poll(cx).is_ready() {
            active = None;
            return Poll::Ready(None);
        }
        let chunk = chunks.poll_next_unpin(cx);
        if matches!(chunk, Poll::Ready(None | Some(Err(_)))) || chunks.is_end_stream() {
            // Release the descriptor, playback permit and lease at EOF even
            // when the consumer retains the exhausted response object.
            active = None;
        }
        chunk
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, body::Bytes, http::header, middleware, routing::get};
    use emby_app::authentication::AuthenticatedUser;
    use std::io;
    use tower::ServiceExt;

    fn admin() -> AuthenticatedUser {
        AuthenticatedUser {
            user_id: uuid::Uuid::new_v4(),
            user_name: None,
            is_admin: true,
            is_api_key: false,
            device_id: "test".into(),
            client_name: None,
            token: String::new(),
            session_id: "download".into(),
        }
    }

    async fn response_for(admission: &Arc<MaintenanceAdmission>, body: Body) -> Response {
        let router = Router::new()
            .route(
                "/",
                get(|request: Request| async move { request.into_body() }),
            )
            .layer(middleware::from_fn_with_state(
                admission.clone(),
                admit_request,
            ));
        router.oneshot(Request::new(body)).await.unwrap()
    }

    #[tokio::test]
    async fn lease_survives_headers_and_is_released_at_eof_or_drop() {
        for consume in [true, false] {
            let admission = Arc::new(MaintenanceAdmission::default());
            let body = Body::from_stream(stream::iter([Ok::<_, io::Error>(Bytes::from_static(
                b"data",
            ))]));
            let response = response_for(&admission, body).await;
            let drain = admission.drain_leases();
            tokio::pin!(drain);
            assert!(futures_util::poll!(&mut drain).is_pending());
            let mut stream = response.into_body().into_data_stream();
            if consume {
                assert_eq!(stream.next().await.unwrap().unwrap(), b"data"[..]);
                assert!(futures_util::poll!(&mut drain).is_pending());
                assert!(stream.next().await.is_none());
            } else {
                drop(stream);
            }
            assert!(futures_util::poll!(&mut drain).is_ready());
        }
    }

    #[tokio::test]
    async fn shutdown_wakes_pending_download_and_drops_its_reader() {
        let admission = Arc::new(MaintenanceAdmission::default());
        let (mut writer, reader) = tokio::io::duplex(1);
        let body = Body::from_stream(tokio_util::io::ReaderStream::new(reader));
        let response = response_for(&admission, body).await;
        let mut stream = response.into_body().into_data_stream();
        let read = stream.next();
        tokio::pin!(read);
        assert!(futures_util::poll!(&mut read).is_pending());
        admission.stop_workers();
        assert!(matches!(futures_util::poll!(&mut read), Poll::Ready(None)));
        assert!(futures_util::poll!(Box::pin(admission.drain_leases())).is_ready());
        assert!(
            tokio::io::AsyncWriteExt::write_all(&mut writer, b"x")
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn backup_download_holds_its_lease_and_stops_during_maintenance() {
        let root = tempfile::tempdir().unwrap();
        let app = crate::test_state(root.path());
        let state = app.backups(Default::default(), None);
        let dir = emby_app::backup::backups_dir(&state);
        tokio::fs::create_dir(&dir).await.unwrap();
        let size = crate::media_io::MEDIA_STREAM_BUFFER_BYTES * 2;
        tokio::fs::write(dir.join("test.tar.gz"), vec![1_u8; size])
            .await
            .unwrap();
        let admission = app.jobs.maintenance.clone();
        let router = crate::routes::backup::router()
            .with_state(state)
            .layer(axum::Extension(admin()))
            .layer(middleware::from_fn_with_state(
                admission.clone(),
                admit_request,
            ));
        let request = axum::http::Request::builder()
            .uri("/Linlang/Backups/test.tar.gz")
            .body(Body::empty())
            .unwrap();
        let response = router.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CONTENT_LENGTH], size.to_string());
        let drain = admission.drain_leases();
        tokio::pin!(drain);
        assert!(futures_util::poll!(&mut drain).is_pending());
        let mut chunks = response.into_body().into_data_stream();
        let first = chunks.next().await.unwrap().unwrap();
        assert!(!first.is_empty() && first.len() < size);
        admission.stop_workers();
        assert!(chunks.next().await.is_none());
        assert!(futures_util::poll!(&mut drain).is_ready());
        assert!(!*app.jobs.subscribe_job_shutdown().borrow());
    }

    #[tokio::test]
    async fn shutdown_stops_an_in_flight_local_range_before_the_next_ready_chunk() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("movie");
        let size = crate::media_io::MEDIA_STREAM_BUFFER_BYTES * 2;
        tokio::fs::write(&path, vec![1_u8; size]).await.unwrap();
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(header::RANGE, "bytes=1-".parse().unwrap());
        let response =
            crate::media_io::serve_local_media(path.to_str().unwrap(), "video/mp4", headers, None)
                .await
                .unwrap();
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            response.headers()[header::CONTENT_LENGTH],
            (size - 1).to_string()
        );
        let app = crate::test_state(dir.path());
        let delivery = app.isolated_wiring().finish().delivery;
        let permit = delivery.reserve_download_transfer(&admin(), 1).unwrap();
        assert!(permit.is_some());
        let response = crate::delivery::playback_response(permit, response);
        let admission = app.jobs.maintenance.clone();
        let response = response_for(&admission, response.into_body()).await;
        let mut chunks = response.into_body().into_data_stream();
        let first = chunks.next().await.unwrap().unwrap();
        assert!(!first.is_empty() && first.len() < size - 1);
        admission.stop_workers();
        assert!(chunks.next().await.is_none());
        assert!(futures_util::poll!(Box::pin(admission.drain_leases())).is_ready());
    }
}
