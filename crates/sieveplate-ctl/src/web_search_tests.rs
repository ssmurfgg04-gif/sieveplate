//! The web search add-on end to end through `sieve run`'s boot path:
//! off by default, unreachable while off, and on only through a
//! capability, against a local stand-in for a SearXNG server.

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use sieveplate_core::{Cell, CellError, CellFactory, Envelope, Port, TurnCtx};
use sieveplate_sysdef::SystemSpec;

use crate::run::{boot_from_spec, teardown};

/// A local HTTP server that answers every request with SearXNG-style JSON
/// and records the request lines it saw.
fn fake_searxng() -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen2 = Arc::clone(&seen);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut s) = stream else { continue };
            let mut r = BufReader::new(s.try_clone().unwrap());
            let mut line = String::new();
            let _ = r.read_line(&mut line);
            seen2.lock().unwrap().push(line.trim().to_string());
            loop {
                let mut h = String::new();
                if r.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" {
                    break;
                }
            }
            let body = r#"{"results":[{"title":"Sieveplate","url":"https://example.org/sieveplate","content":"cells and vats"},{"title":"Two","url":"https://example.org/2","content":"second"}]}"#;
            let _ = write!(
                s,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    (addr, seen)
}

/// A minimal agent: `ask` calls the search cell and pipes the result back
/// to itself as `found`; `last` replies with what it found.
#[derive(Default)]
struct Agent {
    last: Vec<u8>,
}

#[async_trait]
impl Cell for Agent {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        match env.kind.as_str() {
            "ask" => {
                let pid = ctx.call("addons/web_search", "search", env.payload.clone())?;
                ctx.pipe(pid, &format!("{}/{}", env.to.vat, env.to.cell), "found")?;
            }
            "found" => self.last = env.payload.clone(),
            "last" => ctx.set_reply(self.last.clone()),
            _ => {}
        }
        Ok(())
    }
    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        Ok(self.last.clone())
    }
    fn restore(&mut self, data: &[u8]) -> Result<(), CellError> {
        self.last = data.to_vec();
        Ok(())
    }
}

struct AgentFactory;
impl CellFactory for AgentFactory {
    fn build(&self) -> Result<sieveplate_core::BoxedCell, CellError> {
        Ok(Box::new(Agent::default()))
    }
    fn descriptor(&self) -> String {
        "test-agent/v1".into()
    }
}

fn root(tag: &str) -> String {
    let d = std::env::temp_dir().join(format!("sp-websearch-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d.display().to_string()
}

async fn agent(host: &sieveplate_engine::Host, name: &str, with_cap: bool) {
    host.registry.register("test:agent", Arc::new(AgentFactory));
    let caps = if with_cap {
        vec![sieveplate_engine::CapSpec {
            to: "addons/web_search".into(),
            rights: vec!["call".into()],
        }]
    } else {
        Vec::new()
    };
    host.create_cell(&sieveplate_engine::CellSpec {
        name: name.into(),
        vat: "core".into(),
        template: "test:agent".into(),
        caps,
        sleep_after_ms: None,
        persist_on_turn: false,
        max_restarts: 1,
        isolation: sieveplate_engine::Isolation::Thread,
        sandbox: Default::default(),
        audit: Default::default(),
    })
    .await
    .unwrap();
}

const T: Duration = Duration::from_secs(10);

#[tokio::test]
async fn off_by_default_and_unreachable() {
    let spec = SystemSpec::from_toml("[system]\nname = \"ws-off\"\n").unwrap();
    assert!(spec.web_search_on().is_none());
    let r = root("off");
    let b = boot_from_spec(&spec, &r).await.unwrap();
    let res = b
        .host
        .fabric
        .call(
            Port::new("ws-off", "addons", "web_search"),
            "search",
            b"anything".to_vec(),
            Duration::from_secs(2),
        )
        .await;
    assert!(
        res.is_err(),
        "no search cell may exist while the add-on is off"
    );
    teardown(b).await;
    let _ = std::fs::remove_dir_all(&r);
}

#[test]
fn a_capability_for_the_add_on_while_it_is_off_is_rejected() {
    let cell = "[[cell]]\nname = \"a\"\ntemplate = \"builtin:echo\"\ncaps = [{ to = \"addons/web_search\", rights = [\"call\"] }]\n";
    for extra in [
        "",
        "[web_search]\nenabled = false\nendpoint = \"http://127.0.0.1:1\"\n",
    ] {
        let src = format!("[system]\nname = \"x\"\n{extra}{cell}");
        let err = SystemSpec::from_toml(&src).unwrap_err().to_string();
        assert!(err.contains("web search add-on, which is off"), "{err}");
    }
}

#[tokio::test]
async fn on_searches_through_a_capability_only() {
    let (endpoint, seen) = fake_searxng();
    let src = format!(
        "[system]\nname = \"ws-on\"\n[web_search]\nenabled = true\nprovider = \"searxng\"\nendpoint = \"{endpoint}\"\nmax_results = 1\n"
    );
    let spec = SystemSpec::from_toml(&src).unwrap();
    let r = root("on");
    let b = boot_from_spec(&spec, &r).await.unwrap();

    // The search cell itself.
    let out = b
        .host
        .fabric
        .call(
            Port::new("ws-on", "addons", "web_search"),
            "search",
            b"rust actors".to_vec(),
            T,
        )
        .await
        .unwrap();
    let v: serde_json::Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(v["query"], "rust actors");
    assert_eq!(v["results"].as_array().unwrap().len(), 1, "max_results = 1");
    assert_eq!(v["results"][0]["url"], "https://example.org/sieveplate");
    assert!(seen.lock().unwrap()[0].starts_with("GET /search?q=rust%20actors&format=json"));

    // An agent cell WITH a CALL capability gets results.
    agent(&b.host, "researcher", true).await;
    let port = Port::new("ws-on", "core", "researcher");
    b.host
        .fabric
        .call(port.clone(), "ask", b"cells".to_vec(), T)
        .await
        .unwrap();
    let mut found = Vec::new();
    for _ in 0..100 {
        found = b
            .host
            .fabric
            .call(port.clone(), "last", Vec::new(), T)
            .await
            .unwrap();
        if !found.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let v: serde_json::Value = serde_json::from_slice(&found).unwrap();
    assert_eq!(v["query"], "cells");

    // An agent cell WITHOUT the capability is refused.
    agent(&b.host, "outsider", false).await;
    let err = b
        .host
        .fabric
        .call(
            Port::new("ws-on", "core", "outsider"),
            "ask",
            b"cells".to_vec(),
            T,
        )
        .await
        .unwrap_err();
    assert!(err.to_string().to_lowercase().contains("cap"), "{err}");
    teardown(b).await;
    let _ = std::fs::remove_dir_all(&r);
}

#[tokio::test]
async fn switching_off_keeps_booting_and_refuses_searches() {
    let (endpoint, _seen) = fake_searxng();
    let r = root("toggle");
    let on = SystemSpec::from_toml(&format!(
        "[system]\nname = \"ws-t\"\n[web_search]\nenabled = true\nendpoint = \"{endpoint}\"\n"
    ))
    .unwrap();
    let b = boot_from_spec(&on, &r).await.unwrap();
    teardown(b).await;
    // Same root, add-on switched off: the old search cell is recovered
    // but refuses every search.
    let off = SystemSpec::from_toml(&format!(
        "[system]\nname = \"ws-t\"\n[web_search]\nenabled = false\nendpoint = \"{endpoint}\"\n"
    ))
    .unwrap();
    let b = boot_from_spec(&off, &r).await.unwrap();
    let res = b
        .host
        .fabric
        .call(
            Port::new("ws-t", "addons", "web_search"),
            "search",
            b"x".to_vec(),
            Duration::from_secs(3),
        )
        .await;
    assert!(res.is_err(), "a switched-off add-on must not search");
    teardown(b).await;
    let _ = std::fs::remove_dir_all(&r);
}
