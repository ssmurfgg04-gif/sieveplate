//! Minimal single-register KV server over ContentStore, for external
//! correctness drivers (Jepsen-style history recording).
//!
//! Protocol (stdin/stdout, one op per line):
//!   PUT <decimal-int>  ->  "OK <hash>"   (durable: store.put, then the
//!                                        current-hash pointer file is
//!                                        rewritten and synced)
//!   GET                ->  "OK <int>" or "OK nil"
//!   QUIT               ->  exits 0
//!
//! The current-hash pointer lives at <root>/current.txt so a restarted
//! server resumes the register exactly where the durable puts left it.
//!
//! Run: cargo run -p sieveplate-store --release --example kv_server -- <root>

use std::io::{BufRead, Write};
use std::path::PathBuf;

use sieveplate_store::ContentStore;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = std::env::args()
        .nth(1)
        .expect("usage: kv_server <store-root>");
    let store = ContentStore::open(&root)?;
    let cur_path = PathBuf::from(&root).join("current.txt");
    let mut current: Option<String> = std::fs::read_to_string(&cur_path)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let stdin = std::io::stdin();
    let mut out = std::io::stdout().lock();
    for line in stdin.lock().lines() {
        let line = line?;
        let line = line.trim();
        if line == "QUIT" {
            break;
        } else if let Some(v) = line.strip_prefix("PUT ") {
            let hash = store.put(v.as_bytes())?.to_string();
            let tmp = cur_path.with_extension("tmp");
            std::fs::write(&tmp, &hash)?;
            std::fs::File::open(&tmp)?.sync_all()?;
            std::fs::rename(&tmp, &cur_path)?;
            if let Some(parent) = cur_path.parent() {
                let _ = std::fs::File::open(parent).map(|d| d.sync_all());
            }
            current = Some(hash.clone());
            writeln!(out, "OK {hash}")?;
            out.flush()?;
        } else if line == "GET" {
            match &current {
                None => writeln!(out, "OK nil")?,
                Some(h) => match store.get(h)? {
                    Some(bytes) => writeln!(out, "OK {}", String::from_utf8_lossy(&bytes))?,
                    None => writeln!(out, "ERR missing-object-{h}")?,
                },
            }
            out.flush()?;
        } else {
            writeln!(out, "ERR bad-op")?;
            out.flush()?;
        }
    }
    Ok(())
}
