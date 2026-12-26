//! `[api]`: request/reply HTTP API of `sieve run`.
//!
//! Applications in any language call a cell and get its reply:
//!
//! ```text
//! POST /v1/call/{vat}/{cell}/{kind}   body: request payload (bytes)
//!   200 reply payload | 4xx/5xx {"error": "..."}
//! POST /v1/send/{vat}/{cell}/{kind}   one-way; 202 once the cell's vat took it
//! GET  /v1/health                     200 while the process runs
//! GET  /v1/ready                      200 once the system booted, 503 while it shuts down
//! GET  /metrics                       Prometheus text (bearer token if one is set)
//! ```
//!
//! Nothing is reachable unless an `[[api.allow]]` entry names the cell and
//! the kind (capabilities: no ambient authority).
//!
//! In cluster mode a call is served only by the node that owns the cell:
//! writes are acknowledged after the shared store confirmed the cell's new
//! state (kinds in `read_kinds` skip that), another node answers
//! `307 Temporary Redirect` to the owner's advertised URL, and a cell that
//! is being taken over answers `503` with `Retry-After: 1`. The nodes also
//! bring each other the messages of their cells here (`POST /v1/peer`, sealed
//! with a key that only readers of the shared store have). With `token_env` set,
//! every request needs `Authorization: Bearer <token>`; a listener that is
//! not on loopback must have one (the spec refuses to load otherwise). With a
//! certificate (`crate::tls`) all of this goes over HTTPS.

use std::convert::Infallible;
use std::io::Read;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::{Method, Request, Response, StatusCode};
use sieveplate_core::{CellError, Envelope, Port};
use sieveplate_engine::{ClusterNode, Route};
use sieveplate_fabric::Fabric;
use sieveplate_store::ObjectStore;
use sieveplate_sysdef::ApiCfg;

/// Cluster mode: the node and the shared store (for owners' API URLs).
#[derive(Clone)]
pub struct ClusterCtx {
    pub node: Arc<ClusterNode>,
    pub bucket: Arc<dyn ObjectStore>,
}

/// Where a node takes the messages of other nodes' cells.
pub const PEER_PATH: &str = "/v1/peer";
/// Largest batch of them accepted: one message can be as large as the
/// API's largest body, whatever that is set to.
pub const MAX_PEER_BODY: usize = 64 << 20;

/// Brings messages for other nodes' cells to those nodes' APIs.
pub struct HttpCarrier {
    agent: ureq::Agent,
    token: Option<String>,
    /// Instead of the agent's own.
    timeout: Option<Duration>,
    max_answer: u64,
}

impl HttpCarrier {
    /// `tls`: whose certificates are accepted from nodes with an `https://`
    /// address.
    pub fn new(token: Option<&[u8]>, tls: Arc<rustls::ClientConfig>) -> Self {
        Self {
            agent: ureq::AgentBuilder::new()
                .timeout_connect(Duration::from_secs(2))
                // Longer than a node lets a batch take.
                .timeout(Duration::from_secs(20))
                .redirects(0)
                .tls_config(tls)
                .build(),
            token: token.map(|t| String::from_utf8_lossy(t).into_owned()),
            timeout: None,
            max_answer: 1 << 20,
        }
    }

    /// For questions that take the other node longer, or have long answers.
    pub fn patient(self, timeout: Duration, max_answer: u64) -> Self {
        Self {
            timeout: Some(timeout),
            max_answer,
            ..self
        }
    }
}

#[async_trait::async_trait]
impl sieveplate_engine::PeerCarrier for HttpCarrier {
    async fn carry(&self, url: &str, body: Vec<u8>) -> Result<Vec<u8>, String> {
        let mut req = self
            .agent
            .post(&format!("{}{PEER_PATH}", url.trim_end_matches('/')))
            .set("content-type", "application/octet-stream");
        if let Some(t) = &self.token {
            req = req.set("authorization", &format!("Bearer {t}"));
        }
        if let Some(t) = self.timeout {
            req = req.timeout(t);
        }
        let max = self.max_answer;
        tokio::task::spawn_blocking(move || {
            use ureq::ErrorKind::{ConnectionFailed, Dns};
            let resp = req.send_bytes(&body).map_err(|e| match e.kind() {
                ConnectionFailed | Dns => format!("{NOT_SENT}{e}"),
                _ => e.to_string(),
            })?;
            let mut out = Vec::new();
            // An answer is a few bytes, or an error text.
            std::io::Read::take(resp.into_reader(), max)
                .read_to_end(&mut out)
                .map_err(|e| e.to_string())?;
            Ok(out)
        })
        .await
        .map_err(|e| e.to_string())?
    }
}

/// Begins the error of a request that never reached the other node.
pub const NOT_SENT: &str = "not sent: ";

/// Bucket key under which a node advertises its API URL.
pub fn api_url_key(node: &str) -> String {
    format!("api/{node}")
}

/// Shortest token accepted (bytes).
pub const MIN_TOKEN_LEN: usize = 16;

struct Api {
    cfg: ApiCfg,
    host: String,
    fabric: Fabric,
    token: Option<Vec<u8>>,
    ready: Arc<AtomicBool>,
    cluster: Option<ClusterCtx>,
    metrics: MetricsFn,
}

/// Renders the host's metrics as Prometheus text.
pub type MetricsFn = Arc<dyn Fn() -> String + Send + Sync>;

/// A running API listener.
pub struct ApiServer {
    pub scheme: &'static str,
    pub local_addr: std::net::SocketAddr,
    pub ready: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

impl ApiServer {
    pub fn stop(&self) {
        self.ready.store(false, Ordering::SeqCst);
        self.task.abort();
    }
}

/// Read the bearer token named by `token_env`, if any.
pub fn token_from_env(cfg: &ApiCfg) -> Result<Option<Vec<u8>>> {
    let Some(var) = &cfg.token_env else {
        return Ok(None);
    };
    let t =
        std::env::var(var).map_err(|_| anyhow!("[api] token_env names {var}, which is not set"))?;
    if t.len() < MIN_TOKEN_LEN {
        return Err(anyhow!(
            "[api] the token in {var} is shorter than {MIN_TOKEN_LEN} bytes"
        ));
    }
    Ok(Some(t.into_bytes()))
}

pub async fn serve(
    cfg: ApiCfg,
    host: String,
    fabric: Fabric,
    token: Option<Vec<u8>>,
    cluster: Option<ClusterCtx>,
    metrics: MetricsFn,
    https: Option<Arc<crate::tls::Https>>,
) -> Result<ApiServer> {
    let listener = tokio::net::TcpListener::bind(&cfg.listen).await?;
    let local_addr = listener.local_addr()?;
    if token.is_none() {
        tracing::warn!(addr = %local_addr, "API without a token (loopback only)");
    }
    if https.is_none() && !local_addr.ip().is_loopback() {
        tracing::warn!(
            addr = %local_addr,
            "API without encryption: the token and all data can be read on the way here; \
             set SIEVE_API_TLS_CERT and SIEVE_API_TLS_KEY, or keep a proxy with TLS in front"
        );
    }
    let scheme = crate::tls::scheme(&https);
    let ready = Arc::new(AtomicBool::new(true));
    let api = Arc::new(Api {
        cfg,
        host,
        fabric,
        token,
        ready: ready.clone(),
        cluster,
        metrics,
    });
    let task = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                continue;
            };
            let (api, https) = (api.clone(), https.clone());
            tokio::spawn(async move {
                let svc = hyper::service::service_fn(move |req| {
                    let api = api.clone();
                    async move { Ok::<_, Infallible>(api.handle(req).await) }
                });
                crate::tls::serve(sock, https, Duration::from_secs(10), svc).await;
            });
        }
    });
    Ok(ApiServer {
        scheme,
        local_addr,
        ready,
        task,
    })
}

pub(crate) fn reply(
    code: StatusCode,
    body: impl Into<Bytes>,
    ctype: &str,
) -> Response<Full<Bytes>> {
    Response::builder()
        .status(code)
        .header("content-type", ctype)
        .header("cache-control", "no-store")
        .body(Full::new(body.into()))
        .unwrap()
}

fn error(code: StatusCode, msg: impl std::fmt::Display) -> Response<Full<Bytes>> {
    let body = serde_json::json!({ "error": msg.to_string() }).to_string();
    reply(code, body, "application/json")
}

/// Constant-time comparison (no early exit on the first differing byte).
pub(crate) fn same(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// HTTP status for a failed call.
pub fn status_of(e: &CellError) -> StatusCode {
    match e {
        CellError::NotFound(_) => StatusCode::NOT_FOUND,
        CellError::NoCap { .. } => StatusCode::FORBIDDEN,
        CellError::Timeout(_) => StatusCode::GATEWAY_TIMEOUT,
        CellError::Overloaded { .. } => StatusCode::SERVICE_UNAVAILABLE,
        CellError::VatClosed(_) => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

impl Api {
    async fn handle(&self, req: Request<Incoming>) -> Response<Full<Bytes>> {
        let path = req.uri().path().to_string();
        match (req.method(), path.as_str()) {
            (&Method::GET, "/v1/health") => return reply(StatusCode::OK, "ok\n", "text/plain"),
            (&Method::GET, "/v1/ready") => {
                return if self.ready.load(Ordering::SeqCst) {
                    reply(StatusCode::OK, "ready\n", "text/plain")
                } else {
                    reply(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "shutting down\n",
                        "text/plain",
                    )
                };
            }
            _ => {}
        }
        if let Some(tok) = &self.token {
            let given = req
                .headers()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.strip_prefix("Bearer "))
                .map(str::as_bytes)
                .unwrap_or(b"");
            if !same(given, tok) {
                let mut r = error(StatusCode::UNAUTHORIZED, "missing or wrong bearer token");
                r.headers_mut()
                    .insert("www-authenticate", "Bearer".parse().unwrap());
                return r;
            }
        }
        if path == "/metrics" {
            return if req.method() == Method::GET {
                reply(
                    StatusCode::OK,
                    (self.metrics)(),
                    "text/plain; version=0.0.4",
                )
            } else {
                error(StatusCode::METHOD_NOT_ALLOWED, "use GET")
            };
        }
        if let (PEER_PATH, Some(cl)) = (path.as_str(), &self.cluster) {
            let body = match Limited::new(req.into_body(), MAX_PEER_BODY).collect().await {
                Ok(b) => b.to_bytes(),
                Err(_) => return error(StatusCode::PAYLOAD_TOO_LARGE, "batch too large"),
            };
            return match cl.node.take_mail(&body).await {
                Some(answer) => reply(StatusCode::OK, answer, "application/octet-stream"),
                None => error(StatusCode::FORBIDDEN, "not from a node of this cluster"),
            };
        }
        let parts: Vec<&str> = path.trim_start_matches('/').split('/').collect();
        let (mode, vat, cell, kind) = match parts.as_slice() {
            ["v1", m @ ("call" | "send"), v, c, k]
                if !v.is_empty() && !c.is_empty() && !k.is_empty() =>
            {
                (*m, v.to_string(), c.to_string(), k.to_string())
            }
            _ => return error(StatusCode::NOT_FOUND, "no such endpoint"),
        };
        if req.method() != Method::POST {
            return error(StatusCode::METHOD_NOT_ALLOWED, "use POST");
        }
        if !self.cfg.allows(&vat, &cell, &kind) {
            return error(
                StatusCode::FORBIDDEN,
                format!("{vat}/{cell} '{kind}' is not in [[api.allow]]"),
            );
        }
        let body = match Limited::new(req.into_body(), self.cfg.max_body_bytes)
            .collect()
            .await
        {
            Ok(b) => b.to_bytes().to_vec(),
            Err(_) => {
                return error(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    format!("body over {} bytes", self.cfg.max_body_bytes),
                )
            }
        };
        if let Some(cl) = &self.cluster {
            return self
                .handle_cluster(cl, mode, &vat, &cell, &kind, body, &path)
                .await;
        }
        let port = Port::new(&self.host, vat.as_str(), cell.as_str());
        if mode == "send" {
            return match self
                .fabric
                .try_deliver(Envelope::new(port, kind.as_str(), body))
                .await
            {
                Ok(()) => reply(StatusCode::ACCEPTED, "", "text/plain"),
                Err(e) => error(status_of(&e), e),
            };
        }
        match self
            .fabric
            .call(
                port,
                kind.as_str(),
                body,
                Duration::from_millis(self.cfg.timeout_ms),
            )
            .await
        {
            Ok(v) => reply(StatusCode::OK, v, "application/octet-stream"),
            Err(e) => error(status_of(&e), e),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_cluster(
        &self,
        cl: &ClusterCtx,
        mode: &str,
        vat: &str,
        cell: &str,
        kind: &str,
        body: Vec<u8>,
        path: &str,
    ) -> Response<Full<Bytes>> {
        // Routing may read the lease from the store: off the async workers.
        let route = {
            let (node, v, c) = (cl.node.clone(), vat.to_string(), cell.to_string());
            tokio::task::spawn_blocking(move || node.route(&v, &c))
                .await
                .unwrap_or(Route::Unowned)
        };
        let res = match route {
            Route::Local if self.cfg.is_read(vat, cell, kind) => {
                cl.node.call(vat, cell, kind, body).await
            }
            Route::Local => cl.node.call_durable(vat, cell, kind, body).await,
            Route::Redirect(owner) => return self.redirect(cl, &owner, path).await,
            Route::Unowned => return unavailable(),
        };
        match res {
            Ok(_) if mode == "send" => reply(StatusCode::ACCEPTED, "", "text/plain"),
            Ok(v) => reply(StatusCode::OK, v, "application/octet-stream"),
            Err(CellError::Other(m)) if m.starts_with("redirect:") => {
                self.redirect(cl, &m["redirect:".len()..], path).await
            }
            Err(CellError::Other(m)) if m == "unowned" => unavailable(),
            Err(e) => error(status_of(&e), e),
        }
    }

    async fn redirect(&self, cl: &ClusterCtx, owner: &str, path: &str) -> Response<Full<Bytes>> {
        let (bucket, key) = (cl.bucket.clone(), api_url_key(owner));
        let url = tokio::task::spawn_blocking(move || bucket.get(&key))
            .await
            .ok()
            .and_then(|r| r.ok().flatten())
            .and_then(|(b, _)| String::from_utf8(b).ok());
        match url {
            Some(u) => {
                let loc = format!("{}{path}", u.trim_end_matches('/'));
                let body = serde_json::json!({ "error": format!("owned by node {owner}"), "owner": owner, "location": loc }).to_string();
                let mut r = reply(StatusCode::TEMPORARY_REDIRECT, body, "application/json");
                if let Ok(v) = loc.parse() {
                    r.headers_mut().insert("location", v);
                }
                r
            }
            None => error(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("owned by node {owner}, which advertises no API URL"),
            ),
        }
    }
}

fn unavailable() -> Response<Full<Bytes>> {
    let mut r = error(
        StatusCode::SERVICE_UNAVAILABLE,
        "no node owns this cell right now (taking over); retry",
    );
    r.headers_mut().insert("retry-after", "1".parse().unwrap());
    r
}
