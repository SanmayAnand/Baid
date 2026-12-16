//! Drive both routers and capture the actual OTLP/gRPC batches, including shutdown flush.
#![cfg(feature = "otlp")]
#![allow(clippy::unwrap_used)]

use std::sync::{Arc, Mutex};

use axum::body::{to_bytes, Body};
use axum::http::Request;
use opentelemetry_proto::tonic::collector::trace::v1::{
    trace_service_server::{TraceService, TraceServiceServer},
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use serde_json::json;
use server::{
    config::resolve_secrets,
    http::{admin_router, public_router},
    state::State,
};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

#[derive(Clone, Default)]
struct Collector(Arc<Mutex<Vec<ExportTraceServiceRequest>>>);

#[tonic::async_trait]
impl TraceService for Collector {
    async fn export(
        &self,
        req: tonic::Request<ExportTraceServiceRequest>,
    ) -> Result<tonic::Response<ExportTraceServiceResponse>, tonic::Status> {
        self.0.lock().unwrap().push(req.into_inner());
        Ok(tonic::Response::new(ExportTraceServiceResponse::default()))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exports_linked_spans_without_request_contents() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let collector = Collector::default();
    let stop = CancellationToken::new();
    let shutdown = stop.clone();
    let service = TraceServiceServer::new(collector.clone());
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(service)
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), shutdown.cancelled())
            .await
    });
    let traces = telemetry::init(Some(&address), false).unwrap();
    let config = toml::from_str(
        r#"
        [[tenants]]
        id = "private-tenant"
        api_key_env = "TEST_KEY"
        adapter = "memory"
        adapter_url = "memory://"
    "#,
    )
    .unwrap();
    let key = "private-test-key-0123456789";
    let secrets = resolve_secrets(&config, |_| Some(key.into())).unwrap();
    let state = State::build(config, secrets).await.unwrap();
    let app = public_router(state.clone());
    for (method, uri, body, status) in [
        (
            "POST",
            "/v1/remember",
            json!({"session_id":"private-session","text":"private-content"}),
            200,
        ),
        (
            "POST",
            "/v1/recall",
            json!({"session_id":"private-session","query":"private-query"}),
            200,
        ),
        (
            "POST",
            "/v1/recall",
            json!({"session_id":"private-session","query":"private-query"}),
            200,
        ),
        (
            "POST",
            "/v1/recall",
            json!({"session_id":"private-session","query":""}),
            400,
        ),
        (
            "DELETE",
            "/v1/sessions/private-session?x=private-param",
            json!(null),
            204,
        ),
        ("GET", "/private-unmatched", json!(null), 404),
    ] {
        let mut req = Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {key}"));
        if uri == "/v1/remember" {
            req = req
                .header(
                    "traceparent",
                    "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
                )
                .header("baggage", "memo=private-baggage");
        }
        let req = req.body(Body::from(body.to_string())).unwrap();
        assert_eq!(
            app.clone().oneshot(req).await.unwrap().status().as_u16(),
            status
        );
    }
    let req = Request::get("/metrics").body(Body::empty()).unwrap();
    let response = admin_router(state).oneshot(req).await.unwrap();
    let metrics = String::from_utf8(
        to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    // Keep the collector running until the provider has flushed its final batch.
    tokio::task::block_in_place(|| drop(traces));
    stop.cancel();
    server.await.unwrap().unwrap();
    let batches = collector.0.lock().unwrap();
    let spans: Vec<_> = batches
        .iter()
        .flat_map(|b| &b.resource_spans)
        .flat_map(|r| &r.scope_spans)
        .flat_map(|s| &s.spans)
        .collect();
    assert_eq!(spans.iter().filter(|s| s.name == "http.request").count(), 7);
    assert_eq!(spans.iter().filter(|s| s.name == "baid.recall").count(), 3);
    assert_eq!(
        spans.iter().filter(|s| s.name == "baid.remember").count(),
        1
    );
    for child in spans.iter().filter(|s| s.name.starts_with("baid.")) {
        assert!(spans.iter().any(|p| p.name == "http.request"
            && p.span_id == child.parent_span_id
            && p.trace_id == child.trace_id));
    }
    let parent_bytes: [u8; 8] = 0x0123_4567_89ab_cdef_u64.to_be_bytes();
    assert!(spans.iter().any(|s| s.name == "http.request"
        && s.parent_span_id == parent_bytes
        && s.trace_id == parent_bytes.repeat(2)));
    let wire = serde_json::to_string(&*batches).unwrap();
    assert!(
        !wire.contains("private-"),
        "request data leaked into export"
    );
    for outcome in ["hit", "miss", "error"] {
        assert!(metrics
            .lines()
            .any(|l| l == format!("baid_recalls_total{{outcome=\"{outcome}\"}} 1")));
    }
    if let Some(path) = std::env::var_os("BAID_TEST_TRACE_CAPTURE") {
        let capture = json!({"batches": *batches, "metrics": metrics});
        std::fs::write(path, serde_json::to_vec_pretty(&capture).unwrap()).unwrap();
    }
}
