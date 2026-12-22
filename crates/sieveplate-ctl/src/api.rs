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
//! ```
//!
//! Nothing is reachable unless an `[[api.allow]]` entry names the cell and
//! the kind (capabilities: no ambient authority). With `token_env` set,
//! every request needs `Authorization: Bearer <token>`; a listener that is
//! not on loopback must have one (the spec refuses to load otherwise).

use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::{Method, Request, Response, StatusCode};
use sieveplate_core::{CellError, Envelope, Port};
use sieveplate_fabric::Fabric;
use sieveplate_sysdef::ApiCfg;

/// Shortest token accepted (bytes).
pub const MIN_TOKEN_LEN: usize = 16;

struct Api {
    cfg: ApiCfg,
    host: String,
    fabric: Fabric,
    token: Option<Vec<u8>>,
    ready: Arc<AtomicBool>,
}

/// A running API listener.
pub struct ApiServer {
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
) -> Result<ApiServer> {
    let listener = tokio::net::TcpListener::bind(&cfg.listen).await?;
    let local_addr = listener.local_addr()?;
    if token.is_none() {
        tracing::warn!(addr = %local_addr, "API without a token (loopback only)");
    }
    let ready = Arc::new(AtomicBool::new(true));
    let api = Arc::new(Api {
        cfg,
        host,
        fabric,
        token,
        ready: ready.clone(),
    });
    let task = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                continue;
            };
            let _ = sock.set_nodelay(true);
            let api = api.clone();
            tokio::spawn(async move {
                let svc = hyper::service::service_fn(move |req| {
                    let api = api.clone();
                    async move { Ok::<_, Infallible>(api.handle(req).await) }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .timer(hyper_util::rt::TokioTimer::new())
                    .header_read_timeout(Duration::from_secs(10))
                    .serve_connection(hyper_util::rt::TokioIo::new(sock), svc)
                    .await;
            });
        }
    });
    Ok(ApiServer {
        local_addr,
        ready,
        task,
    })
}

fn reply(code: StatusCode, body: impl Into<Bytes>, ctype: &str) -> Response<Full<Bytes>> {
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
fn same(a: &[u8], b: &[u8]) -> bool {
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
}
