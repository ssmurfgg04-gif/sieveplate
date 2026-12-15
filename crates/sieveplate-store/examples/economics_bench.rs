//! Storage-economics benchmark (backlog: cost proportional to the delta).
//!
//! Three workloads, each with fresh store roots, 5,000 iterations:
//!
//! (a) **random-unique** — 4 KiB states of xorshift64* noise, stored raw vs
//!     zstd-compressed (parallel fresh store). Compression cannot help;
//!     framing overhead is the story.
//! (b) **structured-compressible** — 4 KiB states = 64 unique bytes + the
//!     rest a repeating JSON-like template. Raw vs compressed: the big win.
//! (c) **incremental-modify** — 4 KiB state, 5,000 sequential edits of 100
//!     bytes at random offsets. Full snapshot (`store.put` of the whole new
//!     state every revision) vs chunked snapshot (`put_chunks`, 1 KiB chunks
//!     with dedup), ending with a `materialize` verification of the final
//!     state.
//!
//! Output: JSON summary on stdout, human table on stderr.
//!
//! Run: cargo run -p sieveplate-store --release --example economics_bench -- /tmp/sieveplate-econ

use std::fs;
use std::time::Instant;

use sieveplate_store::chunkdedup::{materialize, put_chunks, DEFAULT_CHUNK_SIZE};
use sieveplate_store::compress::{compress, DEFAULT_LEVEL};
use sieveplate_store::ContentStore;

const ITERATIONS: usize = 5_000;
const STATE_SIZE: usize = 4_096;
const MODIFY_LEN: usize = 100;
const UNIQUE_REGION: usize = 64;

// ---------------------------------------------------------------------------
// xorshift64* PRNG (local, no new dependency)
// ---------------------------------------------------------------------------

struct XorShift64Star {
    state: u64,
}

impl XorShift64Star {
    fn new(seed: u64) -> Self {
        Self {
            state: if seed == 0 {
                0x9E37_79B9_7F4A_7C15
            } else {
                seed
            },
        }
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.state = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn fill(&mut self, buf: &mut [u8]) {
        for chunk in buf.chunks_mut(8) {
            let bytes = self.next_u64().to_le_bytes();
            chunk.copy_from_slice(&bytes[..chunk.len()]);
        }
    }
}

// ---------------------------------------------------------------------------
// Workload results
// ---------------------------------------------------------------------------

#[derive(serde::Serialize)]
struct Compressibility {
    iterations: usize,
    state_bytes: usize,
    logical_bytes: u64,
    physical_bytes_raw: u64,
    physical_bytes_compressed: u64,
    avg_compressed_bytes_per_state: f64,
    compression_ratio_raw_over_compressed: f64,
    elapsed_ms: u128,
}

#[derive(serde::Serialize)]
struct Incremental {
    iterations: usize,
    modify_bytes: usize,
    full_snapshot_logical_bytes: u64,
    full_snapshot_physical_bytes: u64,
    chunked_total_new_chunk_bytes: u64,
    chunked_new_chunks: u64,
    chunked_reused_chunks: u64,
    dedup_hit_rate: f64,
    full_avg_bytes_per_revision: f64,
    chunked_avg_bytes_per_revision: f64,
    bytes_saved_fraction: f64,
    final_state_verified: bool,
    materialized_len: usize,
    elapsed_ms: u128,
}

// ---------------------------------------------------------------------------
// Workloads
// ---------------------------------------------------------------------------

fn workload_random_unique(root: &str) -> Result<Compressibility, Box<dyn std::error::Error>> {
    let raw_store = ContentStore::open(format!("{root}/a-raw"))?;
    let zst_store = ContentStore::open(format!("{root}/a-zstd"))?;
    let mut rng = XorShift64Star::new(0xDEAD_BEEF_0000_00A1);
    let mut state = vec![0u8; STATE_SIZE];

    let started = Instant::now();
    for _ in 0..ITERATIONS {
        rng.fill(&mut state);
        raw_store.put(&state)?;
        let framed = compress(&state, DEFAULT_LEVEL);
        zst_store.put(&framed)?;
    }
    let elapsed_ms = started.elapsed().as_millis();

    let raw = raw_store.stats()?;
    let zst = zst_store.stats()?;
    let logical = (ITERATIONS * STATE_SIZE) as u64;
    Ok(Compressibility {
        iterations: ITERATIONS,
        state_bytes: STATE_SIZE,
        logical_bytes: logical,
        physical_bytes_raw: raw.bytes,
        physical_bytes_compressed: zst.bytes,
        avg_compressed_bytes_per_state: zst.bytes as f64 / ITERATIONS as f64,
        compression_ratio_raw_over_compressed: logical as f64 / zst.bytes as f64,
        elapsed_ms,
    })
}

fn workload_structured(root: &str) -> Result<Compressibility, Box<dyn std::error::Error>> {
    let raw_store = ContentStore::open(format!("{root}/b-raw"))?;
    let zst_store = ContentStore::open(format!("{root}/b-zstd"))?;
    let mut rng = XorShift64Star::new(0xC0FF_EE00_0000_00B2);

    // A repeating JSON-like template fills everything after the unique head.
    let template: &[u8] =
        br#"{"cell":"hearth-01","kind":"snapshot","signals":[1,2,3],"mode":"steady"}"#;
    let tail_len = STATE_SIZE - UNIQUE_REGION;
    let mut state = vec![0u8; STATE_SIZE];

    let started = Instant::now();
    for _ in 0..ITERATIONS {
        // Fresh unique head every revision, static template tail.
        let unique_bytes = UNIQUE_REGION / 8;
        for i in 0..unique_bytes {
            state[i * 8..(i + 1) * 8].copy_from_slice(&rng.next_u64().to_le_bytes());
        }
        for i in 0..tail_len {
            state[UNIQUE_REGION + i] = template[i % template.len()];
        }
        raw_store.put(&state)?;
        let framed = compress(&state, DEFAULT_LEVEL);
        zst_store.put(&framed)?;
    }
    let elapsed_ms = started.elapsed().as_millis();

    let raw = raw_store.stats()?;
    let zst = zst_store.stats()?;
    let logical = (ITERATIONS * STATE_SIZE) as u64;
    Ok(Compressibility {
        iterations: ITERATIONS,
        state_bytes: STATE_SIZE,
        logical_bytes: logical,
        physical_bytes_raw: raw.bytes,
        physical_bytes_compressed: zst.bytes,
        avg_compressed_bytes_per_state: zst.bytes as f64 / ITERATIONS as f64,
        compression_ratio_raw_over_compressed: logical as f64 / zst.bytes as f64,
        elapsed_ms,
    })
}

fn workload_incremental(root: &str) -> Result<Incremental, Box<dyn std::error::Error>> {
    let full_store = ContentStore::open(format!("{root}/c-full"))?;
    let chunk_store = ContentStore::open(format!("{root}/c-chunked"))?;
    let mut rng = XorShift64Star::new(0x5EED_5EED_0000_00C3);
    let mut state = vec![0u8; STATE_SIZE];
    let mut patch = [0u8; MODIFY_LEN];

    let started = Instant::now();

    // Initial snapshot on both paths.
    rng.fill(&mut state);
    full_store.put(&state)?;
    let (m, new, reused) = put_chunks(&chunk_store, &state, DEFAULT_CHUNK_SIZE)?;
    let mut manifest = m;
    let mut new_total: u64 = new as u64;
    let mut reused_total: u64 = reused as u64;

    for _ in 0..ITERATIONS {
        // Edit MODIFY_LEN bytes at a random offset.
        rng.fill(&mut patch);
        let offset = (rng.next_u64() as usize) % (STATE_SIZE - MODIFY_LEN + 1);
        state[offset..offset + MODIFY_LEN].copy_from_slice(&patch);

        // Path 1: full snapshot of the whole state.
        full_store.put(&state)?;
        // Path 2: chunked snapshot with dedup.
        let (m, new, reused) = put_chunks(&chunk_store, &state, DEFAULT_CHUNK_SIZE)?;
        new_total += new as u64;
        reused_total += reused as u64;
        manifest = m;
    }

    // Verify the chunked path actually reconstructs the final state.
    let rebuilt = materialize(&chunk_store, &manifest)?;
    let verified = rebuilt == state;
    let materialized_len = rebuilt.len();
    let elapsed_ms = started.elapsed().as_millis();

    let full = full_store.stats()?;
    let chunked = chunk_store.stats()?;
    let full_logical = (ITERATIONS * STATE_SIZE) as u64;
    let total_ops = new_total + reused_total;
    Ok(Incremental {
        iterations: ITERATIONS,
        modify_bytes: MODIFY_LEN,
        full_snapshot_logical_bytes: full_logical,
        full_snapshot_physical_bytes: full.bytes,
        chunked_total_new_chunk_bytes: chunked.bytes,
        chunked_new_chunks: new_total,
        chunked_reused_chunks: reused_total,
        dedup_hit_rate: reused_total as f64 / total_ops as f64,
        full_avg_bytes_per_revision: full_logical as f64 / ITERATIONS as f64,
        chunked_avg_bytes_per_revision: chunked.bytes as f64 / ITERATIONS as f64,
        bytes_saved_fraction: 1.0 - chunked.bytes as f64 / full.bytes as f64,
        final_state_verified: verified,
        materialized_len,
        elapsed_ms,
    })
}

// ---------------------------------------------------------------------------
// Main: JSON to stdout, human table to stderr
// ---------------------------------------------------------------------------

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "/tmp/sieveplate-econ".to_string());
    fs::create_dir_all(&root)?;
    // Fresh run: drop previous stores under the root.
    for sub in ["a-raw", "a-zstd", "b-raw", "b-zstd", "c-full", "c-chunked"] {
        let _ = fs::remove_dir_all(format!("{root}/{sub}"));
    }

    let started = Instant::now();
    let a = workload_random_unique(&root)?;
    let b = workload_structured(&root)?;
    let c = workload_incremental(&root)?;
    let total_ms = started.elapsed().as_millis();

    let summary = serde_json::json!({
        "benchmark": "economics_bench",
        "iterations": ITERATIONS,
        "state_bytes": STATE_SIZE,
        "store_root": root,
        "zstd_level": DEFAULT_LEVEL,
        "chunk_size": DEFAULT_CHUNK_SIZE,
        "workload_a_random_unique": {
            "logical_bytes": a.logical_bytes,
            "physical_bytes_raw": a.physical_bytes_raw,
            "physical_bytes_compressed": a.physical_bytes_compressed,
            "avg_compressed_bytes_per_state": a.avg_compressed_bytes_per_state,
            "compression_ratio_raw_over_compressed": a.compression_ratio_raw_over_compressed,
            "elapsed_ms": a.elapsed_ms,
        },
        "workload_b_structured": {
            "logical_bytes": b.logical_bytes,
            "physical_bytes_raw": b.physical_bytes_raw,
            "physical_bytes_compressed": b.physical_bytes_compressed,
            "avg_compressed_bytes_per_state": b.avg_compressed_bytes_per_state,
            "compression_ratio_raw_over_compressed": b.compression_ratio_raw_over_compressed,
            "elapsed_ms": b.elapsed_ms,
        },
        "workload_c_incremental": {
            "full_snapshot_logical_bytes": c.full_snapshot_logical_bytes,
            "full_snapshot_physical_bytes": c.full_snapshot_physical_bytes,
            "chunked_total_new_chunk_bytes": c.chunked_total_new_chunk_bytes,
            "chunked_new_chunks": c.chunked_new_chunks,
            "chunked_reused_chunks": c.chunked_reused_chunks,
            "dedup_hit_rate": c.dedup_hit_rate,
            "full_avg_bytes_per_revision": c.full_avg_bytes_per_revision,
            "chunked_avg_bytes_per_revision": c.chunked_avg_bytes_per_revision,
            "bytes_saved_fraction": c.bytes_saved_fraction,
            "final_state_verified": c.final_state_verified,
            "materialized_len": c.materialized_len,
            "elapsed_ms": c.elapsed_ms,
        },
        "total_elapsed_ms": total_ms,
    });
    println!("{}", serde_json::to_string_pretty(&summary)?);

    eprintln!("sieveplate storage-economics benchmark");
    eprintln!(
        "root={root}  iterations={ITERATIONS}  state={} B  zstd level={DEFAULT_LEVEL}  chunks={DEFAULT_CHUNK_SIZE} B",
        STATE_SIZE
    );
    eprintln!();
    eprintln!("workload                          raw/physical      compressed      ratio");
    eprintln!(
        "a random-unique (4KiB noise)  {:>13} B {:>13} B {:>9.3}x",
        a.physical_bytes_raw,
        a.physical_bytes_compressed,
        a.logical_bytes as f64 / a.physical_bytes_compressed as f64
    );
    eprintln!(
        "b structured (64u + template) {:>13} B {:>13} B {:>9.3}x",
        b.physical_bytes_raw,
        b.physical_bytes_compressed,
        b.logical_bytes as f64 / b.physical_bytes_compressed as f64
    );
    eprintln!();
    eprintln!("c incremental-modify (100 B edits x {ITERATIONS}):");
    eprintln!(
        "  full snapshot     {:>13} B logical   {:>13} B physical  {:>10.0} B/rev",
        c.full_snapshot_logical_bytes,
        c.full_snapshot_physical_bytes,
        c.full_avg_bytes_per_revision
    );
    eprintln!(
        "  chunked dedup     {:>13} B stored    ({} new / {} reused chunks)",
        c.chunked_total_new_chunk_bytes, c.chunked_new_chunks, c.chunked_reused_chunks
    );
    eprintln!(
        "  hit rate {:.2}%   {:>10.0} B/rev   saved {:.1}%   final state verified: {}",
        c.dedup_hit_rate * 100.0,
        c.chunked_avg_bytes_per_revision,
        c.bytes_saved_fraction * 100.0,
        if c.final_state_verified { "yes" } else { "NO" }
    );
    eprintln!();
    eprintln!(
        "total elapsed: {total_ms} ms (a: {} ms, b: {} ms, c: {} ms)",
        a.elapsed_ms, b.elapsed_ms, c.elapsed_ms
    );

    Ok(())
}
