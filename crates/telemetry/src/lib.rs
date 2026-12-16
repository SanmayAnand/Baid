//! Process-wide logging and optional OTLP/gRPC export of BAiD operation spans.
use std::io;

use anyhow::{ensure, Result};
use tracing_subscriber::{fmt, layer::SubscriberExt, util::SubscriberInitExt, EnvFilter, Layer};

/// The trace target reserved for operation spans with bounded, non-content attributes.
pub const TARGET: &str = "baid::telemetry";

/// Check the same collector configuration for both `serve` and `check-config`.
pub fn check_endpoint(endpoint: Option<&str>) -> Result<()> {
    if let Some(endpoint) = endpoint {
        let uri = endpoint.parse::<http::Uri>().ok();
        ensure!(
            uri.as_ref().is_some_and(
                |u| matches!(u.scheme_str(), Some("http" | "https")) && u.host().is_some()
            ),
            "telemetry.otlp_endpoint needs an absolute HTTP or HTTPS collector address"
        );
        ensure!(
            cfg!(feature = "otlp"),
            "telemetry.otlp_endpoint requires building baid with --features otlp"
        );
    }
    Ok(())
}

/// Continue an incoming W3C trace without importing HTTP baggage into exported attributes.
#[cfg(feature = "otlp")]
pub fn continue_trace(span: &tracing::Span, headers: &http::HeaderMap) {
    use opentelemetry::{
        propagation::{Extractor, TextMapPropagator},
        trace::TraceContextExt,
        Context,
    };
    use opentelemetry_sdk::propagation::TraceContextPropagator;
    use tracing_opentelemetry::OpenTelemetrySpanExt;
    if !headers.contains_key("traceparent") {
        return;
    }
    struct Headers<'a>(&'a http::HeaderMap);
    impl Extractor for Headers<'_> {
        fn get(&self, key: &str) -> Option<&str> {
            self.0.get(key)?.to_str().ok()
        }
        fn keys(&self) -> Vec<&str> {
            self.0.keys().map(http::HeaderName::as_str).collect()
        }
    }
    let ctx =
        TraceContextPropagator::new().extract_with_context(&Context::new(), &Headers(headers));
    if ctx.span().span_context().is_remote() {
        let _ = span.set_parent(ctx);
    }
}

/// Keeps the exporter alive until the HTTP listeners have drained.
pub struct Telemetry {
    #[cfg(feature = "otlp")]
    provider: Option<opentelemetry_sdk::trace::SdkTracerProvider>,
}

/// Install local logs and, when configured, a separately filtered batch trace exporter.
/// MCP reserves stdout for protocol frames.
pub fn init(endpoint: Option<&str>, mcp: bool) -> Result<Telemetry> {
    check_endpoint(endpoint)?;
    let logs = fmt::layer().with_writer(if mcp {
        fmt::writer::BoxMakeWriter::new(io::stderr)
    } else {
        fmt::writer::BoxMakeWriter::new(io::stdout)
    });
    let logs = if mcp { logs.with_ansi(false) } else { logs };
    let filter = EnvFilter::try_from_env("BAID_LOG").unwrap_or_else(|_| EnvFilter::new("info"));
    let subscriber = tracing_subscriber::registry().with(logs.with_filter(filter));
    #[cfg(feature = "otlp")]
    {
        use opentelemetry::trace::TracerProvider;
        use opentelemetry_otlp::WithExportConfig;
        use opentelemetry_sdk::{trace::SdkTracerProvider, Resource};
        let provider = endpoint
            .map(|address| -> Result<_> {
                let exporter = opentelemetry_otlp::SpanExporter::builder()
                    .with_tonic()
                    .with_endpoint(address)
                    .with_timeout(std::time::Duration::from_secs(3))
                    .build()?;
                Ok(SdkTracerProvider::builder()
                    .with_resource(Resource::builder().with_service_name("baid").build())
                    .with_batch_exporter(exporter)
                    .build())
            })
            .transpose()?;
        let layer = provider.as_ref().map(|p| {
            tracing_opentelemetry::layer()
                .with_tracer(p.tracer("baid"))
                .with_filter(tracing_subscriber::filter::filter_fn(|m| {
                    m.is_span() && m.target() == TARGET
                }))
        });
        subscriber.with(layer).try_init()?;
        Ok(Telemetry { provider })
    }
    #[cfg(not(feature = "otlp"))]
    {
        subscriber.try_init()?;
        Ok(Telemetry {})
    }
}

#[cfg(feature = "otlp")]
impl Drop for Telemetry {
    fn drop(&mut self) {
        if let Some(p) = self.provider.take() {
            if let Err(e) = p.shutdown_with_timeout(std::time::Duration::from_secs(5)) {
                tracing::warn!(error = %e, "trace exporter did not flush cleanly");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collector_configuration_matches_the_binary_features() {
        assert!(check_endpoint(None).is_ok());
        assert!(check_endpoint(Some("relative/path")).is_err());
        assert_eq!(
            check_endpoint(Some("http://localhost:4317")).is_ok(),
            cfg!(feature = "otlp")
        );
    }
}
