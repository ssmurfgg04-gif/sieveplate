//! The S3 client over HTTPS against a small S3 server in this process:
//! it works and reuses its connections, and a certificate that is not the
//! endpoint's own, valid and signed by a trusted authority gets no request.
//! (Against a real MinIO: the `tls` workflow.)

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
use sieveplate_store::{ObjError, ObjectStore, PutCond, S3Bucket, S3Config};

type Ca = CertifiedIssuer<'static, KeyPair>;

fn authority(name: &str) -> Ca {
    let mut p = CertificateParams::new(Vec::<String>::new()).unwrap();
    p.distinguished_name.push(rcgen::DnType::CommonName, name);
    p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    CertifiedIssuer::self_signed(p, KeyPair::generate().unwrap()).unwrap()
}

/// A certificate for `name`, valid between the two years.
fn cert(ca: &Ca, name: &str, years: (i32, i32)) -> (String, String) {
    let mut p = CertificateParams::new(vec![name.to_string()]).unwrap();
    p.not_before = rcgen::date_time_ymd(years.0, 1, 1);
    p.not_after = rcgen::date_time_ymd(years.1, 1, 1);
    let key = KeyPair::generate().unwrap();
    let c = p.signed_by(&key, ca).unwrap();
    (c.pem(), key.serialize_pem())
}

const NOW: (i32, i32) = (2020, 2090);

fn file(tag: &str, text: &str) -> PathBuf {
    let f = std::env::temp_dir().join(format!("sp-s3tls-{}-{tag}.pem", std::process::id()));
    std::fs::write(&f, text).unwrap();
    f
}

#[derive(Default)]
struct Seen {
    connections: AtomicUsize,
    requests: AtomicUsize,
}

/// One request: method, path, headers in lower case, body. `None` at the end.
fn request(s: &mut impl Read) -> Option<(String, String, String, Vec<u8>)> {
    let mut b = Vec::new();
    let mut one = [0u8; 1];
    while !b.ends_with(b"\r\n\r\n") {
        if s.read(&mut one).ok()? == 0 {
            return None;
        }
        b.push(one[0]);
        // Not HTTP: hang up, as servers do.
        if !b[0].is_ascii_uppercase() {
            return None;
        }
    }
    let head = String::from_utf8(b).unwrap();
    let mut first = head.split_whitespace();
    let (method, path) = (first.next()?.to_string(), first.next()?.to_string());
    let head = head.to_ascii_lowercase();
    let len = field(&head, "content-length").map_or(0, |v| v.parse().unwrap());
    let mut body = vec![0u8; len];
    s.read_exact(&mut body).ok()?;
    Some((method, path, head, body))
}

fn field<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    head.lines()
        .find_map(|l| l.strip_prefix(name)?.strip_prefix(':'))
        .map(str::trim)
}

/// Enough of S3 for a bucket named `b`. With `(cert, key)` over TLS.
fn s3(tls: Option<(String, String)>) -> (u16, Arc<Seen>) {
    let tls = tls.map(|(c, k)| {
        let (cf, kf) = (PathBuf::from("cert"), PathBuf::from("key"));
        let cfg = sieveplate_store::tls::server_config((&cf, c.as_bytes()), (&kf, k.as_bytes()));
        Arc::new(cfg.unwrap())
    });
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let seen = Arc::new(Seen::default());
    let (out, map) = (seen.clone(), Arc::new(Mutex::new(HashMap::new())));
    std::thread::spawn(move || {
        for c in l.incoming().flatten() {
            seen.connections.fetch_add(1, Ordering::SeqCst);
            let (seen, map, tls) = (seen.clone(), map.clone(), tls.clone());
            std::thread::spawn(move || match tls {
                None => talk(c, &seen, &map),
                Some(cfg) => {
                    let conn = rustls::ServerConnection::new(cfg).unwrap();
                    talk(rustls::StreamOwned::new(conn, c), &seen, &map)
                }
            });
        }
    });
    (port, out)
}

fn talk(mut s: impl Read + Write, seen: &Seen, map: &Mutex<HashMap<String, Vec<u8>>>) {
    while let Some((method, path, head, body)) = request(&mut s) {
        seen.requests.fetch_add(1, Ordering::SeqCst);
        let mut m = map.lock().unwrap();
        let (status, etag, body) = match (method.as_str(), m.get(&path)) {
            ("HEAD", _) => (200, None, vec![]),
            ("PUT", Some(_)) if field(&head, "if-none-match").is_some() => (412, None, vec![]),
            ("PUT", _) => {
                m.insert(path, body);
                (200, Some("e"), vec![])
            }
            ("GET", Some(b)) => (200, Some("e"), b.clone()),
            ("GET", None) => (404, None, vec![]),
            _ => {
                m.remove(&path);
                (204, None, vec![])
            }
        };
        let etag = etag.map_or(String::new(), |e| format!("ETag: \"{e}\"\r\n"));
        let head = format!(
            "HTTP/1.1 {status} X\r\n{etag}Content-Length: {}\r\n\r\n",
            body.len()
        );
        if s.write_all(head.as_bytes()).is_err() || s.write_all(&body).is_err() {
            return;
        }
        let _ = s.flush();
    }
}

fn open(url: String, ca: Option<&PathBuf>) -> Result<S3Bucket, ObjError> {
    let cfg = S3Config {
        endpoint: url,
        bucket: "b".into(),
        region: "us-east-1".into(),
        access_key: "a".into(),
        secret_key: "s".into(),
    };
    S3Bucket::open_with_ca(cfg, "p", ca.map(|p| p.as_path()))
}

#[test]
fn works_and_reuses_the_connection() {
    let ca = authority("ours");
    let caf = file("good", &ca.pem());
    for name in ["localhost", "127.0.0.1"] {
        let (port, seen) = s3(Some(cert(&ca, name, NOW)));
        let b = open(format!("https://{name}:{port}"), Some(&caf)).unwrap();
        let big: Vec<u8> = (0..1_000_000u32).map(|i| (i * 7) as u8).collect();
        for i in 0..10 {
            let k = format!("k{i}");
            b.put(&k, &big[..i * 100_000], PutCond::IfAbsent).unwrap();
            assert!(b.get(&k).unwrap().unwrap().0 == big[..i * 100_000]);
        }
        assert_eq!(b.get("none").unwrap(), None);
        assert_eq!(seen.connections.load(Ordering::SeqCst), 1, "{name}");
    }
}

#[test]
fn wrong_certificates_get_no_request() {
    let (ca, other) = (authority("ours"), authority("other"));
    let (caf, otherf) = (file("ca", &ca.pem()), file("other", &other.pem()));
    let cases = [
        ("expired", cert(&ca, "localhost", (2020, 2021)), Some(&caf)),
        (
            "not valid yet",
            cert(&ca, "localhost", (2089, 2090)),
            Some(&caf),
        ),
        ("another name", cert(&ca, "example.org", NOW), Some(&caf)),
        (
            "another authority",
            cert(&ca, "localhost", NOW),
            Some(&otherf),
        ),
        ("not a public one", cert(&ca, "localhost", NOW), None),
    ];
    let says = [
        "certificate expired",
        "certificate not valid yet",
        "certificate not valid for name",
        "UnknownIssuer",
        "UnknownIssuer",
    ];
    for ((what, pair, trusted), says) in cases.into_iter().zip(says) {
        let (port, seen) = s3(Some(pair));
        let e = match open(format!("https://localhost:{port}"), trusted) {
            Ok(_) => panic!("{what}: accepted"),
            Err(e) => e.to_string(),
        };
        assert!(e.contains("TLS") && e.contains(says), "{what}: {e}");
        assert_eq!(seen.requests.load(Ordering::SeqCst), 0, "{what}");
    }
}

#[test]
fn no_silent_fallback_to_plain_http() {
    let caf = file("plain", &authority("ours").pem());
    // The server speaks plain HTTP only.
    let (port, seen) = s3(None);
    let e = open(format!("https://localhost:{port}"), Some(&caf));
    assert!(matches!(e, Err(ObjError::Io(_))));
    assert_eq!(seen.requests.load(Ordering::SeqCst), 0);
    // And plain HTTP still works where it is asked for.
    let b = open(format!("http://localhost:{port}"), None).unwrap();
    b.put("k", b"v", PutCond::None).unwrap();
    assert_eq!(b.get("k").unwrap().unwrap().0, b"v");
}

/// Hangs up after so many answers, without announcing it.
struct HangUp<S>(S, usize);
impl<S: Read> Read for HangUp<S> {
    fn read(&mut self, b: &mut [u8]) -> std::io::Result<usize> {
        if self.1 == 0 {
            return Ok(0);
        }
        self.0.read(b)
    }
}
impl<S: Write> Write for HangUp<S> {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.write(b)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.1 -= 1;
        self.0.flush()
    }
}

#[test]
fn a_connection_closed_while_unused_is_replaced() {
    let ca = authority("ours");
    let caf = file("closed", &ca.pem());
    let pair = cert(&ca, "localhost", NOW);
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let (c, k) = (PathBuf::from("cert"), PathBuf::from("key"));
    let cfg = Arc::new(
        sieveplate_store::tls::server_config((&c, pair.0.as_bytes()), (&k, pair.1.as_bytes()))
            .unwrap(),
    );
    let closed = Arc::new(AtomicUsize::new(0));
    let closed2 = closed.clone();
    std::thread::spawn(move || {
        let map = Mutex::new(HashMap::new());
        for c in l.incoming().flatten() {
            let conn = rustls::ServerConnection::new(cfg.clone()).unwrap();
            let mut s = rustls::StreamOwned::new(conn, c);
            // What opening a bucket asks, then one request each.
            let answers = if closed2.load(Ordering::SeqCst) == 0 {
                4
            } else {
                1
            };
            talk(HangUp(&mut s, answers), &Seen::default(), &map);
            s.conn.send_close_notify();
            let _ = s.flush();
            drop(s);
            closed2.fetch_add(1, Ordering::SeqCst);
        }
    });
    let b = open(format!("https://localhost:{port}"), Some(&caf)).unwrap();
    for i in 0..5 {
        while closed.load(Ordering::SeqCst) <= i {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        // A PUT is not repeated once it was sent, so it must not go out on
        // the connection that was closed.
        b.put(&format!("k{i}"), b"v", PutCond::IfAbsent).unwrap();
    }
}

#[test]
fn a_bad_authority_file_is_an_error() {
    for (tag, text) in [("empty", ""), ("text", "not a certificate")] {
        let f = file(tag, text);
        let e = open("https://localhost:1".into(), Some(&f));
        assert!(matches!(e, Err(ObjError::Unsupported(_))), "{tag}");
    }
    let gone = PathBuf::from("/no/such/file.pem");
    let e = open("https://localhost:1".into(), Some(&gone));
    assert!(matches!(e, Err(ObjError::Unsupported(_))));
}

/// `S3Bucket` could cross `catch_unwind` in 1.0.0.
#[test]
fn still_unwind_safe() {
    fn is<T: std::panic::UnwindSafe + std::panic::RefUnwindSafe>() {}
    is::<S3Bucket>();
}
