//! Optional per-request SQL observations for the in-process test server.
//! Capture route templates and statement fingerprints, never URIs, bodies,
//! SQL text or bound values. Request-owned workers inherit only the origin ID.

use std::cell::RefCell;
use std::sync::Once;

use axum::extract::{MatchedPath, Request};
use axum::middleware::{Next, from_fn};
use axum::response::Response;
use emby_api::middleware::path_normalizer::NormalizeEmbyPath;
use emby_app::{assembly::HttpServices, test_support::JOB_ORIGIN};
use sha2::{Digest, Sha256};
use tracing::field::{Field, Visit};
use tracing_subscriber::{Layer, layer::Context, prelude::*};

tokio::task_local! {
    static STATEMENTS: RefCell<Vec<String>>;
}

#[derive(Default)]
struct Statement {
    summary: String,
    sql: String,
}

impl Visit for Statement {
    fn record_str(&mut self, field: &Field, value: &str) {
        match field.name() {
            "summary" => self.summary = value.to_owned(),
            "db.statement" => self.sql = value.trim().to_owned(),
            _ => {}
        }
    }

    fn record_debug(&mut self, _: &Field, _: &dyn std::fmt::Debug) {}
}

struct SqlLayer;

impl<S: tracing::Subscriber> Layer<S> for SqlLayer {
    fn enabled(&self, metadata: &tracing::Metadata<'_>, _: Context<'_, S>) -> bool {
        metadata.target() == "sqlx::query"
    }

    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        let _ = JOB_ORIGIN.try_with(|origin| {
            let mut statement = Statement::default();
            event.record(&mut statement);
            let sql = if statement.sql.is_empty() {
                statement.summary
            } else {
                statement.sql
            };
            let digest = hex::encode(Sha256::digest(sql.as_bytes()));
            if STATEMENTS
                .try_with(|list| list.borrow_mut().push(digest.clone()))
                .is_err()
            {
                // Work may finish after the response. Correlate it offline,
                // without making the handler wait for a background task.
                let job = serde_json::json!({"origin":origin,"statement":digest});
                println!("HTTP_SQL_JOB {job}");
            }
        });
    }
}

async fn observe(request: Request, next: Next) -> Response {
    let path = request
        .extensions()
        .get::<MatchedPath>()
        .map(|p| p.as_str().to_owned());
    let method = request.method().clone();
    let origin = uuid::Uuid::new_v4();
    JOB_ORIGIN.scope(origin, STATEMENTS
        .scope(RefCell::new(Vec::new()), async {
            let response = next.run(request).await;
            let record = serde_json::json!({
                "origin":origin, "method": method.as_str(), "route": path, "status": response.status().as_u16(),
                "statements": STATEMENTS.with(|list| list.take()),
            });
            println!("HTTP_SQL {record}");
            response
        })).await
}

pub(super) fn build_service(state: HttpServices) -> NormalizeEmbyPath<axum::Router> {
    if std::env::var_os("LINLANG_TRACE_TEST_SQL").is_none() {
        return emby_api::router::build_service(state);
    }
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        tracing::subscriber::set_global_default(tracing_subscriber::registry().with(SqlLayer))
            .expect("SQL audit requires a dedicated test process");
    });
    NormalizeEmbyPath::new(emby_api::router::build_router(state).layer(from_fn(observe)))
}
