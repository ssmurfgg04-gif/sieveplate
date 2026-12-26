//! The API over HTTPS: `sieve run` with a certificate serves nothing over
//! plain HTTP, takes up a renewed certificate, refuses settings that cannot
//! work, and the nodes of a cluster bring each other messages over HTTPS,
//! but only to nodes whose certificate they trust.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair};

const TOKEN: &str = "test-token-0123456789abcdef";

struct Authority(CertifiedIssuer<'static, KeyPair>);

impl Authority {
    fn new(name: &str) -> Self {
        let mut p = CertificateParams::new(Vec::<String>::new()).unwrap();
        p.distinguished_name.push(DnType::CommonName, name);
        p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        Self(CertifiedIssuer::self_signed(p, KeyPair::generate().unwrap()).unwrap())
    }
    /// Its own certificate, in a file.
    fn file(&self, dir: &Path) -> PathBuf {
        let f = dir.join("ca.pem");
        std::fs::write(&f, self.0.pem()).unwrap();
        f
    }
    /// A new certificate for this machine in `dir`: (cert, key).
    fn issue(&self, dir: &Path) -> (PathBuf, PathBuf) {
        let p = CertificateParams::new(vec!["127.0.0.1".to_string()]).unwrap();
        let k = KeyPair::generate().unwrap();
        let c = p.signed_by(&k, &self.0).unwrap();
        let (cf, kf) = (dir.join("cert.pem"), dir.join("key.pem"));
        std::fs::write(&cf, c.pem()).unwrap();
        std::fs::write(&kf, k.serialize_pem()).unwrap();
        (cf, kf)
    }
}

/// A client that trusts only the authorities in `ca`.
fn client(ca: &Path) -> ureq::Agent {
    ureq::AgentBuilder::new()
        .tls_config(sieveplate_store::tls::client_config(Some(ca)).unwrap())
        .timeout(Duration::from_secs(10))
        .redirects(0)
        .build()
}

fn post(a: &ureq::Agent, url: &str, body: &[u8]) -> Result<(u16, Option<String>, Vec<u8>), String> {
    let r = a
        .post(url)
        .set("authorization", &format!("Bearer {TOKEN}"))
        .send_bytes(body);
    let r = match r {
        Ok(r) | Err(ureq::Error::Status(_, r)) => r,
        Err(e) => return Err(e.to_string()),
    };
    let (st, loc) = (r.status(), r.header("location").map(str::to_string));
    let mut b = Vec::new();
    r.into_reader()
        .read_to_end(&mut b)
        .map_err(|e| e.to_string())?;
    Ok((st, loc, b))
}

fn number(b: &[u8]) -> u64 {
    u64::from_le_bytes(b[..8].try_into().unwrap())
}

struct Node {
    child: Child,
    port: u16,
}
impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn fresh(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("sp-https-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn sieve(dir: &Path, spec: &str, env: &[(&str, String)]) -> Child {
    std::fs::create_dir_all(dir).unwrap();
    let file = dir.join("system.toml");
    std::fs::write(&file, spec).unwrap();
    Command::new(env!("CARGO_BIN_EXE_sieve"))
        .args(["run", "-f"])
        .arg(&file)
        .arg("--root")
        .arg(dir.join("root"))
        .env("SIEVE_TEST_API_TOKEN", TOKEN)
        .envs(env.iter().cloned())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap()
}

/// Start it and wait for the API.
fn start(dir: &Path, port: u16, spec: &str, env: &[(&str, String)]) -> Node {
    let mut child = sieve(dir, spec, env);
    let err = child.stderr.take().unwrap();
    std::thread::spawn(move || {
        for l in BufReader::new(err).lines().map_while(Result::ok) {
            eprintln!("{l}");
        }
    });
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    loop {
        let l = lines.next().expect("sieve run exited").unwrap();
        if l.contains("API on ") {
            assert!(l.ends_with(&format!("https://127.0.0.1:{port}")), "{l}");
            break;
        }
    }
    std::thread::spawn(move || for _ in lines {});
    Node { child, port }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn api(port: u16) -> String {
    format!("[api]\nlisten = \"127.0.0.1:{port}\"\ntoken_env = \"SIEVE_TEST_API_TOKEN\"\n")
}

fn counter_spec(port: u16) -> String {
    format!(
        "[system]\nname = \"https\"\n{}\n[[cell]]\nname = \"n\"\nvat = \"core\"\n\
         template = \"builtin:counter\"\n[[api.allow]]\ncell = \"core/n\"\nkinds = [\"*\"]\n",
        api(port)
    )
}

fn tls_env((cert, key): &(PathBuf, PathBuf)) -> Vec<(&'static str, String)> {
    vec![
        ("SIEVE_API_TLS_CERT", cert.display().to_string()),
        ("SIEVE_API_TLS_KEY", key.display().to_string()),
    ]
}

#[test]
fn https_only_and_renewed_while_running() {
    let dir = fresh("one");
    let ours = Authority::new("ours");
    let trusted = client(&ours.file(&dir));
    let port = free_port();
    let env = tls_env(&ours.issue(&dir));
    let _n = start(&dir, port, &counter_spec(port), &env);
    let url = |kind: &str| format!("https://127.0.0.1:{port}/v1/call/core/n/{kind}");

    let (st, _, _) = post(&trusted, &url("add"), &5u64.to_le_bytes()).unwrap();
    assert_eq!(st, 200);
    let (st, _, b) = post(&trusted, &url("get"), b"").unwrap();
    assert_eq!((st, number(&b)), (200, 5));
    assert_eq!(
        trusted
            .get(&format!("https://127.0.0.1:{port}/metrics"))
            .call()
            .unwrap_err()
            .into_response()
            .unwrap()
            .status(),
        401,
        "the token is still needed"
    );

    // Plain HTTP: told so, and nothing is served.
    let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
    s.write_all(b"GET /v1/health HTTP/1.1\r\nHost: x\r\n\r\n")
        .unwrap();
    let mut said = String::new();
    let _ = s.read_to_string(&mut said);
    assert!(
        said.starts_with("HTTP/1.1 400") && said.contains("https://"),
        "{said}"
    );

    // A client that trusts another authority does not talk to it.
    let other = Authority::new("other");
    let there = dir.join("other");
    std::fs::create_dir_all(&there).unwrap();
    let stranger = client(&other.file(&there));
    let e = post(&stranger, &url("get"), b"").unwrap_err();
    assert!(e.contains("UnknownIssuer"), "{e}");

    // The certificate is replaced by one of the other authority: within
    // the 10 s between looks, new connections get it.
    other.issue(&dir);
    let t = Instant::now();
    loop {
        match post(&stranger, &url("get"), b"") {
            Ok((st, _, b)) => {
                assert_eq!((st, number(&b)), (200, 5));
                break;
            }
            Err(e) => assert!(t.elapsed() < Duration::from_secs(30), "{e}"),
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Runs until it gives up, and returns what it said.
fn refusal(tag: &str, spec: &str, env: &[(&str, String)]) -> String {
    let out = sieve(&fresh(tag), spec, env).wait_with_output().unwrap();
    assert!(!out.status.success(), "{tag}: started");
    String::from_utf8_lossy(&out.stderr).into_owned()
}

#[test]
fn settings_that_cannot_work_are_refused() {
    let dir = fresh("bad");
    let ours = Authority::new("ours");
    let good = ours.issue(&dir);
    let port = free_port();
    let spec = counter_spec(port);
    let e = refusal("bad-half", &spec, &tls_env(&good)[..1]);
    assert!(e.contains("SIEVE_API_TLS_KEY is not"), "{e}");

    let there = dir.join("there");
    std::fs::create_dir_all(&there).unwrap();
    let mixed = (good.0.clone(), ours.issue(&there).1);
    let e = refusal("bad-mixed", &spec, &tls_env(&mixed));
    assert!(e.contains("key.pem"), "{e}");

    // A cluster node that would send clients to an address it does not serve.
    let clustered = format!(
        "{spec}[cluster]\nbucket = \"fs:{}\"\n",
        dir.join("bucket").display()
    );
    let mut env = tls_env(&good);
    env.push(("SIEVE_NODE", "a".into()));
    env.push(("SIEVE_API_URL", format!("http://127.0.0.1:{port}")));
    let e = refusal("bad-url", &clustered, &env);
    assert!(e.contains("https:// only"), "{e}");

    // A storage authority file that is not there: no minute of waiting.
    let s3 = clustered.replace(&format!("fs:{}", dir.join("bucket").display()), "s3:x");
    let mut env = vec![("SIEVE_NODE", "a".to_string())];
    for (k, v) in [
        ("SIEVE_S3_ENDPOINT", "https://127.0.0.1:1"),
        ("SIEVE_S3_BUCKET", "b"),
        ("SIEVE_S3_ACCESS_KEY", "a"),
        ("SIEVE_S3_SECRET_KEY", "s"),
        ("SIEVE_S3_CA_FILE", "/no/such/ca.pem"),
    ] {
        env.push((k, v.into()));
    }
    let t = Instant::now();
    let e = refusal("bad-ca", &s3, &env);
    assert!(e.contains("/no/such/ca.pem"), "{e}");
    assert!(t.elapsed() < Duration::from_secs(20));
    let _ = std::fs::remove_dir_all(&dir);
}

const SENDERS: usize = 11;

fn cluster_spec(dir: &Path, port: u16) -> String {
    let mut s = format!(
        "[system]\nname = \"https\"\n[cluster]\nbucket = \"fs:{}\"\nlease_ttl_ms = 1500\n\
         loss_hold_ms = 500\n{}\n[[cell]]\nname = \"t\"\nvat = \"core\"\n\
         template = \"builtin:counter\"\n[[api.allow]]\ncell = \"core/t\"\nkinds = [\"get\"]\n\
         read_kinds = [\"get\"]\n",
        dir.join("bucket").display(),
        api(port)
    );
    for i in 0..SENDERS {
        s.push_str(&format!(
            "[[cell]]\nname = \"s{i}\"\nvat = \"core\"\ntemplate = \"builtin:sender\"\n\
             caps = [{{ to = \"core/t\", rights = [\"send\"] }}]\n\
             [[api.allow]]\ncell = \"core/s{i}\"\nkinds = [\"send\", \"sent\"]\n"
        ));
    }
    s
}

/// Through any node to the owner; every address on the way is `https://`.
fn call(a: &ureq::Agent, port: u16, path: &str, body: &[u8]) -> Vec<u8> {
    let entry = format!("https://127.0.0.1:{port}/v1/call/core/{path}");
    let (mut url, t) = (entry.clone(), Instant::now());
    loop {
        match post(a, &url, body) {
            Ok((200, _, b)) => return b,
            Ok((307, Some(l), _)) => {
                assert!(l.starts_with("https://"), "{l}");
                url = l;
                continue;
            }
            r => assert!(t.elapsed() < Duration::from_secs(30), "{path}: {r:?}"),
        }
        url = entry.clone();
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Two nodes share the cells of a third that was killed. Every sender sends
/// one message to `t`, wherever each of them is. Returns how many arrived.
fn cluster(tag: &str, trusting: bool) -> u64 {
    let dir = fresh(tag);
    let ours = Authority::new("ours");
    let ca = ours.file(&dir);
    let c = client(&ca);
    let mut nodes: Vec<Node> = ["n0", "n1", "n2"]
        .into_iter()
        .map(|name| {
            let (d, port) = (dir.join(name), free_port());
            std::fs::create_dir_all(&d).unwrap();
            let mut env = tls_env(&ours.issue(&d));
            env.push(("SIEVE_NODE", name.into()));
            env.push(("SIEVE_API_URL", format!("https://127.0.0.1:{port}")));
            if trusting {
                env.push(("SIEVE_PEER_CA_FILE", ca.display().to_string()));
            }
            start(&d, port, &cluster_spec(&dir, port), &env)
        })
        .collect();
    let before = number(&call(&c, nodes[1].port, "t/get", b""));
    assert_eq!(before, 0);
    drop(nodes.remove(0)); // SIGKILL
    let port = nodes[0].port;
    let mut one = b"core/t\n".to_vec();
    one.extend(1u64.to_le_bytes());
    for i in 0..SENDERS {
        call(&c, port, &format!("s{i}/send"), &one);
    }
    let limit = Duration::from_secs(if trusting { 30 } else { 4 });
    let t = Instant::now();
    let got = loop {
        let got = number(&call(&c, port, "t/get", b""));
        if got == SENDERS as u64 || t.elapsed() > limit {
            break got;
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    drop(nodes);
    let _ = std::fs::remove_dir_all(&dir);
    got
}

#[test]
fn cluster_nodes_bring_messages_over_https() {
    assert_eq!(cluster("trust", true), SENDERS as u64);
}

/// Without the authority's file no node trusts another: what stays on one
/// node arrives, what would have to cross waits.
#[test]
fn nodes_that_are_not_trusted_get_no_messages() {
    let got = cluster("distrust", false);
    assert!(got < SENDERS as u64, "all {got} arrived");
}
