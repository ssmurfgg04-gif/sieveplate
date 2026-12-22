//! `[api]` end to end: `sieve run` serves request/reply HTTP; calls need the
//! bearer token and an `[[api.allow]]` entry; replies come from the cell.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const TOKEN: &str = "test-token-0123456789abcdef";

struct Run(Child);
impl Drop for Run {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn start(spec: &str, tag: &str) -> Run {
    let dir = std::env::temp_dir().join(format!("sp-api-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("system.toml");
    std::fs::write(&file, spec).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_sieve"))
        .args(["run", "-f"])
        .arg(&file)
        .arg("--root")
        .arg(dir.join("root"))
        .env("SIEVE_TEST_API_TOKEN", TOKEN)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let out = child.stdout.take().unwrap();
    let mut lines = BufReader::new(out).lines();
    let t = Instant::now();
    loop {
        let l = lines.next().expect("sieve run exited").unwrap();
        if l.contains("API on http://") {
            break;
        }
        assert!(t.elapsed() < Duration::from_secs(60), "API never came up");
    }
    std::thread::spawn(move || for _ in lines {});
    Run(child)
}

/// Minimal HTTP/1.1 client: (status, body).
fn http(port: u16, method: &str, path: &str, token: Option<&str>, body: &[u8]) -> (u16, Vec<u8>) {
    let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    let auth = token
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    write!(
        s,
        "{method} {path} HTTP/1.1\r\nHost: x\r\n{auth}Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .unwrap();
    s.write_all(body).unwrap();
    let mut raw = Vec::new();
    s.read_to_end(&mut raw).unwrap();
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8_lossy(&raw[..split]).to_string();
    let status: u16 = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    let mut body = raw[split + 4..].to_vec();
    if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        // De-chunk.
        let mut out = Vec::new();
        let mut rest = &body[..];
        loop {
            let nl = rest.windows(2).position(|w| w == b"\r\n").unwrap();
            let n = usize::from_str_radix(std::str::from_utf8(&rest[..nl]).unwrap().trim(), 16)
                .unwrap();
            if n == 0 {
                break;
            }
            out.extend_from_slice(&rest[nl + 2..nl + 2 + n]);
            rest = &rest[nl + 2 + n + 2..];
        }
        body = out;
    }
    (status, body)
}

fn spec(port: u16) -> String {
    format!(
        r#"
[system]
name = "apitest"

[[cell]]
name = "counter"
vat = "core"
template = "builtin:counter"
persist_on_turn = true

[[cell]]
name = "secret"
vat = "core"
template = "builtin:counter"

[api]
listen = "127.0.0.1:{port}"
token_env = "SIEVE_TEST_API_TOKEN"
timeout_ms = 3000
max_body_bytes = 64

[[api.allow]]
cell = "core/counter"
kinds = ["add", "get"]
"#
    )
}

#[test]
fn call_send_auth_allowlist_limits() {
    let port = free_port();
    let _run = start(&spec(port), "main");
    let t = Some(TOKEN);

    assert_eq!(http(port, "GET", "/v1/health", None, b"").0, 200);
    assert_eq!(http(port, "GET", "/v1/ready", None, b"").0, 200);

    // Auth.
    assert_eq!(
        http(port, "POST", "/v1/call/core/counter/get", None, b"").0,
        401
    );
    assert_eq!(
        http(
            port,
            "POST",
            "/v1/call/core/counter/get",
            Some("wrong-token-0123456789"),
            b""
        )
        .0,
        401
    );

    // Request/reply.
    let (st, body) = http(
        port,
        "POST",
        "/v1/call/core/counter/add",
        t,
        &5u64.to_le_bytes(),
    );
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&body));
    let (st, body) = http(port, "POST", "/v1/call/core/counter/get", t, b"");
    assert_eq!(st, 200);
    assert_eq!(u64::from_le_bytes(body[..8].try_into().unwrap()), 5);

    // One-way send, then read it back.
    assert_eq!(
        http(
            port,
            "POST",
            "/v1/send/core/counter/add",
            t,
            &2u64.to_le_bytes()
        )
        .0,
        202
    );
    let t0 = Instant::now();
    loop {
        let (_, body) = http(port, "POST", "/v1/call/core/counter/get", t, b"");
        if u64::from_le_bytes(body[..8].try_into().unwrap()) == 7 {
            break;
        }
        assert!(t0.elapsed() < Duration::from_secs(5), "send never applied");
        std::thread::sleep(Duration::from_millis(20));
    }

    // Prometheus metrics (token required when one is set).
    assert_eq!(http(port, "GET", "/metrics", None, b"").0, 401);
    let (st, m) = http(port, "GET", "/metrics", t, b"");
    assert_eq!(st, 200);
    let m = String::from_utf8_lossy(&m);
    assert!(m.contains("sieveplate_up 1"), "{m}");

    // Allow-list: other kinds and other cells are refused.
    assert_eq!(
        http(port, "POST", "/v1/call/core/counter/poison", t, b"").0,
        403
    );
    assert_eq!(
        http(port, "POST", "/v1/call/core/secret/get", t, b"").0,
        403
    );
    // Method, path and size limits.
    assert_eq!(
        http(port, "GET", "/v1/call/core/counter/get", t, b"").0,
        405
    );
    assert_eq!(http(port, "POST", "/v1/nope", t, b"").0, 404);
    assert_eq!(
        http(port, "POST", "/v1/call/core/counter/add", t, &[0u8; 65]).0,
        413
    );
}

#[test]
fn public_listener_without_token_is_refused() {
    let dir = std::env::temp_dir().join(format!("sp-api-public-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("system.toml");
    std::fs::write(
        &file,
        "[system]\nname = \"pub\"\n\n[api]\nlisten = \"0.0.0.0:0\"\n",
    )
    .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_sieve"))
        .args(["run", "-f"])
        .arg(&file)
        .arg("--root")
        .arg(dir.join("root"))
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("token_env"), "{err}");
}
