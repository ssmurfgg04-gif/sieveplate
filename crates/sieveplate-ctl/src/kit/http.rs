//! The kit's HTTP API. JSON in, JSON out.
//!
//! ```text
//! POST /v1/cells/{Type}/{key}/{message}          body: [args] or {"args": [...], "kwargs": {...}}
//!   200 {"result": ...} | 4xx/5xx {"error": {"code": "...", "message": "..."}}
//! POST /v1/cells/{Type}/{key}/{message}?oneway=1  202 once the message is on disk
//! GET  /v1/app                                    what the app declares
//! GET  /v1/health                                 200 (no token needed)
//! POST /v1/peer                                   from other nodes of its cluster, sealed
//! ```
//!
//! With `SIEVE_API_TOKEN` set every request needs it as a bearer token, and
//! an address other machines can reach is refused without one. Without a
//! token, requests that come from a web page (an `Origin` header) are
//! refused, so a site open in the developer's browser cannot call cells.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::{Method, Request, Response, StatusCode};
use serde::Deserialize;
use serde_json::value::RawValue;

use super::proto::{raw, Answer, Code, KitError, Manifest, Msg};
use super::runner::Runner;
use crate::api::{reply, same, MAX_PEER_BODY, PEER_PATH};

const MAX_BODY: usize = 4 << 20;

pub struct Server {
    pub runner: Arc<Runner>,
    pub app: Manifest,
    pub token: Option<Vec<u8>>,
    /// Longest wait for an answer (the work goes on after it).
    pub answer_timeout: Duration,
}

pub async fn accept(srv: Arc<Server>, listener: tokio::net::TcpListener) {
    loop {
        let Ok((sock, _)) = listener.accept().await else {
            // Out of descriptors, most likely: do not spin on it.
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        };
        let _ = sock.set_nodelay(true);
        let srv = srv.clone();
        tokio::spawn(async move {
            let svc = hyper::service::service_fn(move |req| {
                let srv = srv.clone();
                async move { Ok::<_, Infallible>(srv.handle(req).await) }
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .timer(hyper_util::rt::TokioTimer::new())
                .header_read_timeout(Duration::from_secs(30))
                .serve_connection(hyper_util::rt::TokioIo::new(sock), svc)
                .await;
        });
    }
}

fn status(c: Code) -> StatusCode {
    match c {
        Code::Refused => StatusCode::CONFLICT,
        Code::Failed => StatusCode::INTERNAL_SERVER_ERROR,
        Code::Denied => StatusCode::FORBIDDEN,
        Code::Unknown => StatusCode::NOT_FOUND,
        Code::Invalid => StatusCode::BAD_REQUEST,
        Code::Crashed => StatusCode::BAD_GATEWAY,
        Code::Timeout => StatusCode::GATEWAY_TIMEOUT,
        Code::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
    }
}

fn fail_as(s: StatusCode, code: &str, message: &str) -> Response<Full<Bytes>> {
    let b = serde_json::json!({"error": {"code": code, "message": message}}).to_string();
    reply(s, b, "application/json")
}

fn fail(e: KitError) -> Response<Full<Bytes>> {
    let code = raw(&e.code);
    fail_as(status(e.code), code.get().trim_matches('"'), &e.message)
}

/// `%41` → `A`. `None` if it is not valid UTF-8 or a broken escape.
fn unescape(s: &str) -> Option<String> {
    let mut out = Vec::with_capacity(s.len());
    let mut b = s.bytes();
    while let Some(c) = b.next() {
        if c == b'%' {
            let h = [b.next()?, b.next()?];
            out.push(u8::from_str_radix(std::str::from_utf8(&h).ok()?, 16).ok()?);
        } else {
            out.push(c);
        }
    }
    String::from_utf8(out).ok()
}

type Args = (Box<RawValue>, Option<Box<RawValue>>);

fn parse_args(body: &[u8]) -> Result<Args, KitError> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Named {
        #[serde(default)]
        args: Vec<Box<RawValue>>,
        #[serde(default)]
        kwargs: Option<std::collections::BTreeMap<String, Box<RawValue>>>,
    }
    let bad = |e: serde_json::Error| {
        KitError::new(
            Code::Invalid,
            format!("the body must be a JSON list of arguments: {e}"),
        )
    };
    let first = body.iter().find(|b| !b.is_ascii_whitespace());
    let n = match first {
        None => Named {
            args: vec![],
            kwargs: None,
        },
        Some(b'{') => serde_json::from_slice(body).map_err(bad)?,
        Some(_) => Named {
            args: serde_json::from_slice(body).map_err(bad)?,
            kwargs: None,
        },
    };
    let kw = n.kwargs.filter(|k| !k.is_empty()).map(|k| raw(&k));
    Ok((raw(&n.args), kw))
}

impl Server {
    async fn handle(&self, req: Request<Incoming>) -> Response<Full<Bytes>> {
        let path = req.uri().path().to_string();
        if req.method() == Method::GET && path == "/v1/health" {
            return reply(StatusCode::OK, "ok\n", "text/plain");
        }
        let header = |n: &str| req.headers().get(n).and_then(|v| v.to_str().ok());
        match &self.token {
            Some(tok) => {
                let given = header("authorization")
                    .and_then(|v| v.strip_prefix("Bearer "))
                    .unwrap_or("");
                if !same(given.as_bytes(), tok) {
                    return fail_as(
                        StatusCode::UNAUTHORIZED,
                        "unauthorized",
                        "missing or wrong bearer token",
                    );
                }
            }
            None => {
                let local = header("host").is_some_and(|h| {
                    let h = h.rsplit_once(':').map_or(h, |(h, _)| h);
                    matches!(h, "localhost" | "127.0.0.1" | "[::1]")
                });
                if req.headers().contains_key("origin") || !local {
                    return fail_as(
                        StatusCode::FORBIDDEN,
                        "forbidden",
                        "web pages can only call cells when SIEVE_API_TOKEN is set",
                    );
                }
            }
        }
        if path == "/v1/app" {
            let body = serde_json::to_vec(&self.app).unwrap_or_default();
            return reply(StatusCode::OK, body, "application/json");
        }
        if let (PEER_PATH, Some(net)) = (path.as_str(), &self.runner.net) {
            let b = Limited::new(req.into_body(), MAX_PEER_BODY).collect().await;
            return match b {
                Ok(b) => match net.node.take_mail(&b.to_bytes()).await {
                    Some(a) => reply(StatusCode::OK, a, "application/octet-stream"),
                    None => fail_as(StatusCode::FORBIDDEN, "forbidden", "not from this cluster"),
                },
                Err(_) => fail_as(StatusCode::PAYLOAD_TOO_LARGE, "invalid", "too large"),
            };
        }
        let parts: Option<Vec<String>> = path
            .trim_start_matches('/')
            .split('/')
            .map(unescape)
            .collect();
        let (ty, key, kind) = match parts.as_deref() {
            Some([v, c, ty, key, kind]) if v == "v1" && c == "cells" => (ty, key, kind),
            _ => {
                return fail(KitError::new(
                    Code::Unknown,
                    "no such address: use /v1/cells/{Type}/{key}/{message}",
                ))
            }
        };
        if req.method() != Method::POST {
            return fail_as(StatusCode::METHOD_NOT_ALLOWED, "invalid", "use POST");
        }
        let oneway = req
            .uri()
            .query()
            .is_some_and(|q| q.split('&').any(|p| p == "oneway=1"));
        let body = match Limited::new(req.into_body(), MAX_BODY).collect().await {
            Ok(b) => b.to_bytes(),
            Err(_) => {
                return fail_as(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "invalid",
                    "the body is over 4 MiB",
                )
            }
        };
        let (args, kwargs) = match parse_args(&body) {
            Ok(a) => a,
            Err(e) => return fail(e),
        };
        let to = format!("{ty}/{key}");
        if oneway {
            let m = Msg {
                args,
                kwargs,
                caller: "client".into(),
                rid: None,
                eid: None,
                closes: None,
                internal: false,
                oneway: true,
                news: Default::default(),
                from: None,
            };
            return match self.runner.send(&to, kind, &m).await {
                Ok(_) => reply(StatusCode::ACCEPTED, "{}", "application/json"),
                Err(e) => fail(e),
            };
        }
        match self.call(&to, kind, args, kwargs).await {
            Ok(v) => reply(
                StatusCode::OK,
                format!("{{\"result\":{}}}", v.get()),
                "application/json",
            ),
            Err(e) => fail(e),
        }
    }

    /// Send a client's message and wait for the answer, also one that a
    /// later message of the same chain gives.
    async fn call(
        &self,
        to: &str,
        kind: &str,
        args: Box<RawValue>,
        kwargs: Option<Box<RawValue>>,
    ) -> Result<Box<RawValue>, KitError> {
        let mut rid = format!("c-{:x}", sieveplate_core::ids::next_id());
        if let Some(net) = &self.runner.net {
            // Any node may have the answer in the end.
            rid = format!("{rid}@{}", net.node.id);
        }
        let answer = self.runner.wait_for(&rid);
        // Whatever happens (also a client that hangs up), stop waiting.
        struct Forget<'a>(&'a Runner, &'a str);
        impl Drop for Forget<'_> {
            fn drop(&mut self) {
                self.0.forget(self.1);
            }
        }
        let _f = Forget(&self.runner, &rid);
        let m = Msg {
            args,
            kwargs,
            caller: "client".into(),
            rid: Some(rid.clone()),
            eid: None,
            closes: None,
            internal: false,
            oneway: false,
            news: Default::default(),
            from: None,
        };
        match self.runner.send(to, kind, &m).await? {
            Answer::Final(v) => Ok(v),
            Answer::Failed(e) => Err(e),
            Answer::Later => match tokio::time::timeout(self.answer_timeout, answer).await {
                Ok(Ok(out)) => out,
                Ok(Err(_)) => Err(KitError::new(Code::Unavailable, "shutting down")),
                Err(_) => Err(KitError::new(
                    Code::Timeout,
                    format!(
                        "no answer after {} s; the work goes on",
                        self.answer_timeout.as_secs()
                    ),
                )),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bodies() {
        let ok = |b: &str| {
            let (a, k) = parse_args(b.as_bytes()).unwrap();
            (a.get().to_string(), k.map(|k| k.get().to_string()))
        };
        assert_eq!(ok(""), ("[]".into(), None));
        assert_eq!(ok(" [1, \"a\"]"), ("[1,\"a\"]".into(), None));
        assert_eq!(
            ok(r#"{"args":[1],"kwargs":{"b":2}}"#),
            ("[1]".into(), Some(r#"{"b":2}"#.into()))
        );
        // Big integers survive: nothing goes through a float.
        assert_eq!(
            ok("[123456789012345678901234567890]").0,
            "[123456789012345678901234567890]"
        );
        for bad in ["5", "{\"x\":1}", "[1", "nope"] {
            assert_eq!(parse_args(bad.as_bytes()).unwrap_err().code, Code::Invalid);
        }
    }

    #[test]
    fn escapes() {
        assert_eq!(unescape("a%40b%2Fc").as_deref(), Some("a@b/c"));
        assert_eq!(unescape("%zz"), None);
        assert_eq!(unescape("%ff"), None);
    }
}
