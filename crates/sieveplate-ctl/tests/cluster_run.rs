//! `[cluster]` end to end: three `sieve run` nodes share one store. Every
//! cell has exactly one owner; other nodes redirect callers to it; writes
//! survive a node killed with SIGKILL (takeover after the lease) and a
//! node stopped with Ctrl-C (immediate hand-over); a node started alone
//! later on the same store brings every cell back with its state.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const CELLS: usize = 6;

struct Node {
    child: Option<Child>,
    port: u16,
}
impl Drop for Node {
    fn drop(&mut self) {
        if let Some(c) = &mut self.child {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn spec(bucket: &std::path::Path, port: u16) -> String {
    let mut s = format!(
        r#"
[system]
name = "clu"

[cluster]
bucket = "fs:{}"
lease_ttl_ms = 1500
loss_hold_ms = 800

[api]
listen = "127.0.0.1:{port}"
timeout_ms = 3000
"#,
        bucket.display()
    );
    for i in 0..CELLS {
        s.push_str(&format!(
            "\n[[cell]]\nname = \"c{i}\"\nvat = \"core\"\ntemplate = \"builtin:counter\"\n"
        ));
    }
    for i in 0..CELLS {
        s.push_str(&format!(
            "\n[[api.allow]]\ncell = \"core/c{i}\"\nkinds = [\"add\", \"get\"]\nread_kinds = [\"get\"]\n"
        ));
    }
    s
}

fn start(dir: &std::path::Path, bucket: &std::path::Path, name: &str) -> Node {
    let port = free_port();
    let nd = dir.join(name);
    let _ = std::fs::remove_dir_all(&nd);
    std::fs::create_dir_all(&nd).unwrap();
    let file = nd.join("system.toml");
    std::fs::write(&file, spec(bucket, port)).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_sieve"))
        .args(["run", "-f"])
        .arg(&file)
        .arg("--root")
        .arg(nd.join("root"))
        .env("SIEVE_NODE", name)
        .env("SIEVE_API_URL", format!("http://127.0.0.1:{port}"))
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let t = Instant::now();
    loop {
        let l = lines.next().expect("sieve run exited").unwrap();
        if l.contains("API on http://") {
            break;
        }
        assert!(
            t.elapsed() < Duration::from_secs(60),
            "{name} never came up"
        );
    }
    std::thread::spawn(move || for _ in lines {});
    Node {
        child: Some(child),
        port,
    }
}

/// (status, location header, body).
fn http(port: u16, path: &str, body: &[u8]) -> (u16, Option<String>, Vec<u8>) {
    let Ok(mut s) = TcpStream::connect(("127.0.0.1", port)) else {
        return (0, None, Vec::new());
    };
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    write!(
        s,
        "POST {path} HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .unwrap();
    s.write_all(body).unwrap();
    let mut raw = Vec::new();
    if s.read_to_end(&mut raw).is_err() || raw.is_empty() {
        return (0, None, Vec::new());
    }
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8_lossy(&raw[..split]).to_string();
    let status: u16 = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    let loc = head
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("location:"))
        .map(|l| l[9..].trim().to_string());
    (status, loc, raw[split + 4..].to_vec())
}

/// Call through any node, following redirects; retry 503s until `limit`.
fn call(entry: u16, path: &str, body: &[u8], limit: Duration) -> Vec<u8> {
    let t = Instant::now();
    let mut port = entry;
    loop {
        let (st, loc, b) = http(port, path, body);
        match st {
            200 => return b,
            307 => {
                let loc = loc.expect("307 without Location");
                let hp = loc.trim_start_matches("http://").split('/').next().unwrap();
                port = hp.rsplit(':').next().unwrap().parse().unwrap();
                continue;
            }
            _ => {
                assert!(
                    t.elapsed() < limit,
                    "{path}: no answer within {limit:?} (last status {st}: {})",
                    String::from_utf8_lossy(&b)
                );
                port = entry;
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    }
}

fn get(entry: u16, i: usize, limit: Duration) -> u64 {
    let b = call(entry, &format!("/v1/call/core/c{i}/get"), b"", limit);
    u64::from_le_bytes(b[..8].try_into().unwrap())
}

fn add(entry: u16, i: usize) {
    call(
        entry,
        &format!("/v1/call/core/c{i}/add"),
        &1u64.to_le_bytes(),
        Duration::from_secs(20),
    );
}

/// Ports of the nodes that answer 200 for cell `i` directly (no redirect).
fn owners(nodes: &[&Node], i: usize) -> Vec<u16> {
    nodes
        .iter()
        .filter(|n| n.child.is_some())
        .filter(|n| http(n.port, &format!("/v1/call/core/c{i}/get"), b"").0 == 200)
        .map(|n| n.port)
        .collect()
}

/// Wait until exactly one node serves cell `i`, failing at once if two
/// ever do. Zero owners for a moment is allowed: on a slow runner a lease
/// can lapse and the cell is re-adopted.
fn one_owner(nodes: &[&Node], i: usize) -> u16 {
    let t = Instant::now();
    loop {
        let o = owners(nodes, i);
        assert!(o.len() <= 1, "cell c{i} served by {o:?}");
        if o.len() == 1 {
            return o[0];
        }
        assert!(t.elapsed() < Duration::from_secs(20), "cell c{i}: no owner");
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn alive(nodes: &[Node]) -> Vec<&Node> {
    nodes.iter().filter(|n| n.child.is_some()).collect()
}

#[test]
fn three_nodes_one_owner_each_failover_and_restart() {
    let dir = std::env::temp_dir().join(format!("sp-cluster-run-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let bucket = dir.join("bucket");
    let mut nodes: Vec<Node> = ["n0", "n1", "n2"]
        .iter()
        .map(|n| start(&dir, &bucket, n))
        .collect();

    // Exactly one owner per cell; every node can be the entry point.
    for i in 0..CELLS {
        one_owner(&alive(&nodes), i);
    }
    for round in 0..5 {
        let entry = nodes[round % 3].port;
        for i in 0..CELLS {
            add(entry, i);
        }
    }
    for i in 0..CELLS {
        assert_eq!(get(nodes[2].port, i, Duration::from_secs(5)), 5);
    }

    // SIGKILL the owner of c0: its cells come back elsewhere with state.
    let killed = one_owner(&alive(&nodes), 0);
    let k = nodes.iter().position(|n| n.port == killed).unwrap();
    let mut ch = nodes[k].child.take().unwrap();
    ch.kill().unwrap();
    ch.wait().unwrap();
    let entry = alive(&nodes)[0].port;
    let t = Instant::now();
    for i in 0..CELLS {
        assert_eq!(
            get(entry, i, Duration::from_secs(20)),
            5,
            "c{i} after SIGKILL"
        );
    }
    eprintln!("all cells served again {:?} after SIGKILL", t.elapsed());
    for i in 0..CELLS {
        add(entry, i);
    }

    // Ctrl-C one of the two survivors: hand-over without waiting out the
    // lease (last checkpoint + release on the way out).
    let g = nodes.iter().position(|n| n.child.is_some()).unwrap();
    let mut ch = nodes[g].child.take().unwrap();
    let last = alive(&nodes)[0].port;
    let t = Instant::now();
    Command::new("kill")
        .args(["-INT", &ch.id().to_string()])
        .status()
        .unwrap();
    ch.wait().unwrap();
    for i in 0..CELLS {
        assert_eq!(
            get(last, i, Duration::from_secs(20)),
            6,
            "c{i} after Ctrl-C"
        );
    }
    eprintln!("all cells on the last node {:?} after Ctrl-C", t.elapsed());
    for i in 0..CELLS {
        assert_eq!(one_owner(&alive(&nodes), i), last, "cell c{i}");
    }

    // Whole cluster down, one fresh node on the same store: state is back.
    nodes.clear();
    let d = start(&dir, &bucket, "n3");
    for i in 0..CELLS {
        assert_eq!(
            get(d.port, i, Duration::from_secs(20)),
            6,
            "c{i} after full restart"
        );
    }
}
