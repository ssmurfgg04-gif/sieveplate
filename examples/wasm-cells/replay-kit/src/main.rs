//! Deterministic-replay test/bench guest (SIEVE-WASI ABI v1), see
//! docs/deterministic-replay.md. One module, several turn kinds:
//!
//! - `add`   (u64 LE)            counter += n          state[0..8]
//! - `kvput` (u32 LE key ++ val) writes val into a 1 MiB value area
//! - `rand`                      counter ^= random u64 (WASI random_get)
//! - `now`                       counter  = clock ns   (WASI clock_time_get)
//! - `send`  (port path)         emits one `send` of the counter to that port
//! - `get`                       replies with the counter
//!
//! Every call replies with the counter (8 bytes LE). State lives in
//! `/state/state.bin`: 8 counter bytes, then (once a kvput happened) the
//! 1 MiB value area.
//!
//! Rebuild after editing:
//!
//! ```bash
//! cargo build --target wasm32-wasip1 --release \
//!   --manifest-path examples/wasm-cells/replay-kit/Cargo.toml
//! cp examples/wasm-cells/replay-kit/target/wasm32-wasip1/release/wasm-replay-kit.wasm \
//!    examples/cells/replay-kit.wasm
//! ```

use std::fs;
use std::io::{Read, Write};

use base64::Engine as _;

const STATE_PATH: &str = "/state/state.bin";
const KV_AREA: usize = 1 << 20;
const SLOT: usize = 64;

fn b64d(s: &str) -> Vec<u8> {
    base64::engine::general_purpose::STANDARD
        .decode(s)
        .unwrap_or_default()
}
fn b64e(b: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(b)
}
fn emit(v: serde_json::Value) {
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "{v}");
    let _ = out.flush();
}

fn main() {
    let mut line = String::new();
    if std::io::stdin().read_to_string(&mut line).is_err() || line.trim().is_empty() {
        return;
    }
    let Ok(v) = serde_json::from_str::<serde_json::Value>(line.trim()) else {
        return;
    };
    if v["op"].as_str() != Some("turn") {
        emit(serde_json::json!({"op": "error", "message": "unknown op"}));
        return;
    }
    let kind = v["kind"].as_str().unwrap_or("");
    let payload = v["payload_b64"].as_str().map(b64d).unwrap_or_default();
    let mut state = fs::read(STATE_PATH).unwrap_or_default();
    if state.len() < 8 {
        state.resize(8, 0);
    }
    let mut ctr = u64::from_le_bytes(state[..8].try_into().unwrap());
    let mut dirty = true;
    match kind {
        "add" if payload.len() >= 8 => {
            ctr = ctr.wrapping_add(u64::from_le_bytes(payload[..8].try_into().unwrap()))
        }
        "kvput" if payload.len() >= 4 => {
            if state.len() < 8 + KV_AREA {
                state.resize(8 + KV_AREA, 0);
            }
            let key = u32::from_le_bytes(payload[..4].try_into().unwrap()) as usize;
            let off = 8 + (key * SLOT) % (KV_AREA - SLOT);
            let val = &payload[4..];
            let n = val.len().min(SLOT);
            state[off..off + n].copy_from_slice(&val[..n]);
            ctr = ctr.wrapping_add(1);
        }
        "rand" => {
            let mut b = [0u8; 8];
            // std has no public random API: call WASI random_get directly.
            unsafe { wasi_random_get(b.as_mut_ptr(), 8) };
            ctr ^= u64::from_le_bytes(b);
        }
        "now" => {
            ctr = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(0);
        }
        "send" => {
            let to = String::from_utf8_lossy(&payload).to_string();
            emit(serde_json::json!({
                "op": "send", "to": to, "kind": "note",
                "payload_b64": b64e(&ctr.to_le_bytes()),
            }));
            ctr = ctr.wrapping_add(1);
        }
        "get" => dirty = false,
        other => {
            emit(serde_json::json!({"op": "error", "message": format!("unknown kind '{other}'")}));
            return;
        }
    }
    if dirty {
        state[..8].copy_from_slice(&ctr.to_le_bytes());
        let _ = fs::write(STATE_PATH, &state);
    }
    if let Some(id) = v["reply_to"].as_u64() {
        emit(serde_json::json!({"op": "reply", "id": id, "payload_b64": b64e(&ctr.to_le_bytes())}));
    }
}

#[link(wasm_import_module = "wasi_snapshot_preview1")]
extern "C" {
    #[link_name = "random_get"]
    fn wasi_random_get(buf: *mut u8, len: usize) -> u16;
}
