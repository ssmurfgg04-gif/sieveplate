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
    start_with(dir, name, |port| spec(bucket, port))
}

/// Start a node on an empty disk.
fn start_with(dir: &std::path::Path, name: &str, spec: impl Fn(u16) -> String) -> Node {
    let port = free_port();
    let nd = dir.join(name);
    let _ = std::fs::remove_dir_all(&nd);
    std::fs::create_dir_all(&nd).unwrap();
    let file = nd.join("system.toml");
    std::fs::write(&file, spec(port)).unwrap();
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
    let head = format!(
        "POST {path} HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    // The tests kill nodes while others talk to them: a request that cannot
    // be written got no answer, like one that is not answered.
    let sent = s
        .write_all(head.as_bytes())
        .and_then(|()| s.write_all(body));
    let mut raw = Vec::new();
    if sent.is_err() || s.read_to_end(&mut raw).is_err() || raw.is_empty() {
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

const SENDERS: usize = 3;

/// Senders that each send ones to the same two counters.
fn mail_spec(bucket: &std::path::Path, port: u16) -> String {
    let mut s = spec(bucket, port);
    s.truncate(s.find("\n[[cell]]").unwrap());
    for t in ["ta", "tb"] {
        s.push_str(&format!(
            "\n[[cell]]\nname = \"{t}\"\nvat = \"core\"\ntemplate = \"builtin:counter\"\n\
             \n[[api.allow]]\ncell = \"core/{t}\"\nkinds = [\"get\"]\nread_kinds = [\"get\"]\n"
        ));
    }
    for i in 0..SENDERS {
        s.push_str(&format!(
            "\n[[cell]]\nname = \"s{i}\"\nvat = \"core\"\ntemplate = \"builtin:sender\"\n\
             caps = [{{ to = \"core/ta\", rights = [\"send\"] }}, {{ to = \"core/tb\", rights = [\"send\"] }}]\n\
             \n[[api.allow]]\ncell = \"core/s{i}\"\nkinds = [\"send\", \"sent\"]\n"
        ));
    }
    s
}

/// Cells on three nodes message each other over the network while node
/// after node is killed (kill -9, disk gone) and replaced. What the senders
/// have sent is what the counters have got.
#[test]
fn messages_between_cells_survive_killed_nodes() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    let dir = std::env::temp_dir().join(format!("sp-cluster-mail-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let bucket = dir.join("bucket");
    let node = |name: &str| start_with(&dir, name, |port| mail_spec(&bucket, port));
    let mut nodes: Vec<Node> = ["n0", "n1", "n2"].iter().map(|n| node(n)).collect();
    let ports = std::sync::Mutex::new(nodes.iter().map(|n| n.port).collect::<Vec<_>>());
    let (stop, answered) = (AtomicBool::new(false), AtomicU64::new(0));
    // However slow the machine is: this many more sends were answered.
    let progress = |n: u64| {
        let (t, from) = (Instant::now(), answered.load(Ordering::SeqCst));
        while answered.load(Ordering::SeqCst) < from + n {
            assert!(t.elapsed() < Duration::from_secs(60), "senders are stuck");
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    std::thread::scope(|sc| {
        for i in 0..SENDERS {
            let (ports, stop, answered) = (&ports, &stop, &answered);
            sc.spawn(move || {
                let mut n = 0usize;
                while !stop.load(Ordering::SeqCst) {
                    n += 1;
                    let to = if n.is_multiple_of(2) { "ta" } else { "tb" };
                    let mut p = format!("core/{to}\n").into_bytes();
                    p.extend(1u64.to_le_bytes());
                    // Through any node; a call that got no answer is not
                    // repeated, the sender's own count tells what it did.
                    let mut port = {
                        let p = ports.lock().unwrap();
                        p[n % p.len()]
                    };
                    for _ in 0..3 {
                        let (st, loc, _) = http(port, &format!("/v1/call/core/s{i}/send"), &p);
                        if st == 200 {
                            answered.fetch_add(1, Ordering::SeqCst);
                        }
                        let Some(loc) = loc.filter(|_| st == 307) else {
                            break;
                        };
                        let hp = loc.trim_start_matches("http://").split('/').next().unwrap();
                        port = hp.rsplit(':').next().unwrap().parse().unwrap();
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
            });
        }
        for round in 0..4usize {
            std::thread::sleep(Duration::from_millis(1200));
            progress(20);
            // The one that has the first counter, or a sender.
            let live = ports.lock().unwrap().clone();
            let cell = ["ta/get", "s0/sent", "tb/get", "s1/sent"][round];
            let t = Instant::now();
            let k = loop {
                let path = format!("/v1/call/core/{cell}");
                match live.iter().position(|p| http(*p, &path, b"").0 == 200) {
                    Some(k) => break k,
                    None => assert!(t.elapsed() < Duration::from_secs(20), "{cell}: no owner"),
                }
                std::thread::sleep(Duration::from_millis(50));
            };
            nodes.remove(k); // SIGKILL
            ports.lock().unwrap().remove(k);
            let next = node(&format!("n{}", 3 + round));
            ports.lock().unwrap().push(next.port);
            nodes.push(next);
        }
        std::thread::sleep(Duration::from_millis(500));
        stop.store(true, Ordering::SeqCst);
    });
    let entry = nodes[0].port;
    let limit = Duration::from_secs(20);
    let read = |cell: &str, kind: &str| {
        let b = call(entry, &format!("/v1/call/core/{cell}/{kind}"), b"", limit);
        u64::from_le_bytes(b[..8].try_into().unwrap())
    };
    let sent: u64 = (0..SENDERS).map(|i| read(&format!("s{i}"), "sent")).sum();
    let got = || read("ta", "get") + read("tb", "get");
    let t = Instant::now();
    while got() < sent && t.elapsed() < Duration::from_secs(20) {
        std::thread::sleep(Duration::from_millis(100));
    }
    std::thread::sleep(Duration::from_millis(500));
    assert!(sent >= answered.load(Ordering::SeqCst), "sends forgotten");
    assert_eq!(
        got(),
        sent,
        "sent {sent}: less = lost, more = applied twice"
    );
    eprintln!("{sent} messages, each applied once");
    let _ = std::fs::remove_dir_all(&dir);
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
