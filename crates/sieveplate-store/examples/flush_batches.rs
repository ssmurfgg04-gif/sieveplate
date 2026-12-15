use std::error::Error;
use std::fs;
use std::io;
use std::time::Instant;

use sieveplate_store::ContentStore;

fn percentile(samples: &[u128], percentile: usize) -> u128 {
    let rank = samples.len().saturating_mul(percentile).div_ceil(100);
    samples[rank.saturating_sub(1).min(samples.len() - 1)]
}

fn main() -> Result<(), Box<dyn Error>> {
    const BATCHES: [usize; 5] = [10, 50, 100, 500, 1000];
    const REPEATS: usize = 10;

    let root = std::env::temp_dir().join(format!("sieveplate-flush-bench-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let store = ContentStore::open(&root)?;

    println!("flush-batch benchmark; 4 KiB unique objects; repeats={REPEATS}");
    println!("batch,p50_ms,p95_ms,p99_ms,objects_per_second");

    for batch in BATCHES {
        let mut samples = Vec::with_capacity(REPEATS);
        let mut total_elapsed = 0u128;

        for repeat in 0..REPEATS {
            let started = Instant::now();
            for item in 0..batch {
                let mut data = vec![0u8; 4096];
                let label = format!("{batch}-{repeat}-{item}");
                data[..label.len()].copy_from_slice(label.as_bytes());
                store.put_deferred(&data)?;
            }
            let synced = store.flush()?;
            if synced != batch {
                return Err(format!("batch {batch}: flushed {synced} objects").into());
            }
            let elapsed = started.elapsed().as_micros();
            samples.push(elapsed);
            total_elapsed += elapsed;
        }

        samples.sort_unstable();
        let throughput = batch as f64 * REPEATS as f64 * 1_000_000.0 / total_elapsed as f64;
        println!(
            "{batch},{:.3},{:.3},{:.3},{throughput:.0}",
            percentile(&samples, 50) as f64 / 1000.0,
            percentile(&samples, 95) as f64 / 1000.0,
            percentile(&samples, 99) as f64 / 1000.0,
        );
    }

    println!("\n1000-object batch with concurrent put_deferred writers");
    println!("writers,p50_ms,p95_ms,p99_ms,objects_per_second");
    for writers in [1, 2, 4, 8, 16, 32] {
        let batch = 1000usize;
        let mut samples = Vec::with_capacity(REPEATS);
        let mut total_elapsed = 0u128;

        for repeat in 0..REPEATS {
            let started = Instant::now();
            std::thread::scope(|scope| -> Result<(), Box<dyn Error>> {
                let mut handles = Vec::with_capacity(writers);
                for worker in 0..writers {
                    let store = store.clone();
                    let count = batch / writers + if worker < batch % writers { 1 } else { 0 };
                    handles.push(scope.spawn(
                        move || -> Result<(), sieveplate_store::StoreError> {
                            for item in 0..count {
                                let mut data = vec![0u8; 4096];
                                let label = format!("writers-{writers}-{repeat}-{worker}-{item}");
                                data[..label.len()].copy_from_slice(label.as_bytes());
                                store.put_deferred(&data)?;
                            }
                            Ok(())
                        },
                    ));
                }
                for handle in handles {
                    handle
                        .join()
                        .map_err(|_| io::Error::other("writer thread panicked"))??;
                }
                Ok(())
            })?;

            let synced = store.flush()?;
            if synced != batch {
                return Err(format!("writers {writers}: flushed {synced} objects").into());
            }
            let elapsed = started.elapsed().as_micros();
            samples.push(elapsed);
            total_elapsed += elapsed;
        }

        samples.sort_unstable();
        let throughput = batch as f64 * REPEATS as f64 * 1_000_000.0 / total_elapsed as f64;
        println!(
            "{writers},{:.3},{:.3},{:.3},{throughput:.0}",
            percentile(&samples, 50) as f64 / 1000.0,
            percentile(&samples, 95) as f64 / 1000.0,
            percentile(&samples, 99) as f64 / 1000.0,
        );
    }

    drop(store);
    fs::remove_dir_all(root)?;
    Ok(())
}
