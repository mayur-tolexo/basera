//! The router's request latency, served after the cluster gauges on `--metrics-listen`.

use axum::extract::{MatchedPath, Request};
use axum::http::Method;
use axum::middleware::Next;
use axum::response::Response;
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::histogram::{Histogram, exponential_buckets};
use prometheus_client::registry::Registry;
use std::sync::OnceLock;
use std::time::Instant;

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct HttpLabels {
    method: String,
    /// The route template, under the chunks' label name so one dashboard reads both.
    runtime: String,
    status: String,
}

type Hist = Family<HttpLabels, Histogram, fn() -> Histogram>;

/// When a response a chunk served was sent to it.
#[derive(Clone, Copy, Debug)]
struct Proxied(Instant);

pub(crate) fn proxied(mut resp: Response, sent: Instant) -> Response {
    resp.extensions_mut().insert(Proxied(sent));
    resp
}

struct Metrics {
    registry: Registry,
    http: Hist,
}

fn get() -> &'static Metrics {
    static M: OnceLock<Metrics> = OnceLock::new();
    M.get_or_init(|| {
        // The chunks' buckets: 0.1 ms to ~52 s.
        let http: Hist =
            Family::new_with_constructor(|| Histogram::new(exponential_buckets(0.0001, 2.0, 20)));
        let mut registry = Registry::with_prefix("basera");
        registry.register(
            "http_request_duration_seconds",
            "API request latency by route, method and status class",
            http.clone(),
        );
        Metrics { registry, http }
    })
}

pub(crate) async fn track(req: Request, next: Next) -> Response {
    const KNOWN: [Method; 7] = [
        Method::GET,
        Method::PUT,
        Method::POST,
        Method::DELETE,
        Method::PATCH,
        Method::HEAD,
        Method::OPTIONS,
    ];
    // A caller picks the method: an unknown one must not add a series.
    let method = if KNOWN.contains(req.method()) {
        req.method().as_str()
    } else {
        "other"
    }
    .to_owned();
    let route = req
        .extensions()
        .get::<MatchedPath>()
        .map_or("unmatched", MatchedPath::as_str)
        .to_owned();
    let started = Instant::now();
    let resp = next.run(req).await;
    // A chunk times the call it served; the router's share is the lookup, wake or store wait before.
    let took = match resp.extensions().get::<Proxied>() {
        Some(Proxied(sent)) => sent.saturating_duration_since(started),
        None => started.elapsed(),
    };
    get()
        .http
        .get_or_create(&HttpLabels {
            method,
            runtime: route,
            status: format!("{}xx", resp.status().as_u16() / 100),
        })
        .observe(took.as_secs_f64());
    resp
}

pub(crate) fn encode() -> String {
    let mut out = String::new();
    let _ = prometheus_client::encoding::text::encode(&mut out, &get().registry);
    // The cluster gauges share the response, in the Prometheus text format: no EOF marker.
    match out.strip_suffix("# EOF\n") {
        Some(body) => body.to_owned(),
        None => out,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_request_is_timed_under_its_route_method_and_status_class() {
        let app = axum::Router::new()
            .route(
                "/things/{id}",
                axum::routing::put(|| async { axum::http::StatusCode::CREATED }),
            )
            .route(
                "/proxied/{id}",
                axum::routing::post(|| async {
                    let sent = Instant::now();
                    // The chunk's own time, which the router must not count.
                    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                    proxied(
                        axum::response::IntoResponse::into_response("ran on a chunk"),
                        sent,
                    )
                }),
            )
            .layer(axum::middleware::from_fn(track));
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let c = reqwest::Client::new();
        let put = c.put(format!("{base}/things/42")).send().await.unwrap();
        assert_eq!(put.status(), 201);
        let odd = Method::from_bytes(b"BREW").unwrap();
        c.request(odd, format!("{base}/things/42"))
            .send()
            .await
            .unwrap();
        c.get(format!("{base}/nowhere")).send().await.unwrap();
        let proxied = c.post(format!("{base}/proxied/1")).send().await.unwrap();
        assert_eq!(proxied.status(), 200);

        let text = encode();
        for series in [
            r#"basera_http_request_duration_seconds_count{method="PUT",runtime="/things/{id}",status="2xx"} 1"#,
            r#"basera_http_request_duration_seconds_count{method="other",runtime="/things/{id}",status="4xx"} 1"#,
            r#"basera_http_request_duration_seconds_count{method="GET",runtime="unmatched",status="4xx"} 1"#,
        ] {
            assert!(text.contains(series), "{series} missing from:\n{text}");
        }
        assert!(!text.contains("# EOF"), "{text}");
        assert!(!text.contains("BREW"), "{text}");
        assert!(
            text.contains(r#"runtime="/proxied/{id}""#),
            "a proxied call is timed up to its send: {text}"
        );
        let sum: f64 = text
            .lines()
            .find(|l| {
                l.starts_with("basera_http_request_duration_seconds_sum") && l.contains("/proxied/")
            })
            .and_then(|l| l.rsplit(' ').next())
            .and_then(|v| v.parse().ok())
            .unwrap();
        assert!(sum < 0.2, "the chunk's 300 ms counted: {sum}");
    }
}
