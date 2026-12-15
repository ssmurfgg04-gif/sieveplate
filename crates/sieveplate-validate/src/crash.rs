use crate::blob;
use sieveplate_store::{ContentStore, EventLog};
use std::collections::HashSet;
use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};
use std::time::Duration;

/// crash-child <dir> <seed>: write forever, print an ack line ONLY after the
/// durability call that is supposed to make the item durable has returned.
pub fn child(a: &[String]) -> anyhow::Result<()> {
    let dir = std::path::PathBuf::from(&a[0]);
    let seed: u64 = a[1].parse()?;
    let store = ContentStore::open(dir.join("cas"))?;
    let log = EventLog::open(dir.join("ev.jsonl"))?;
    let out = std::io::stdout();
    let mut i = 0u64;
    loop {
        let mut o = out.lock();
        match i % 3 {
            0 => {
                let h = store.put(&blob(seed * 1_000_000 + i, 2048 + (i as usize % 7) * 1024))?;
                writeln!(o, "P {h}")?;
            }
            1 => {
                let mut hs = Vec::new();
                for j in 0..20u64 {
                    hs.push(store.put_deferred(&blob(seed * 1_000_000 + i * 100 + j, 4096))?);
                }
                store.flush()?;
                for h in hs {
                    writeln!(o, "D {h}")?;
                }
            }
            _ => {
                // ~8 KiB events so segment rotation (16 MiB) happens within seconds.
                let big = "x".repeat(8192);
                log.append(
                    "crash",
                    vec![
                        ("pad".into(), big),
                        ("run".into(), seed.to_string()),
                        ("i".into(), i.to_string()),
                    ],
                )?;
                log.flush()?;
                writeln!(o, "E {seed}:{i}")?;
            }
        }
        o.flush()?;
        i += 1;
    }
}

/// crash <dir> <runs>: SIGKILL the writer at random points, reopen, verify.
pub fn parent(a: &[String]) -> anyhow::Result<()> {
    let dir = std::path::PathBuf::from(&a[0]);
    let runs: u64 = a.get(1).and_then(|s| s.parse().ok()).unwrap_or(30);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir)?;
    let exe = std::env::current_exe()?;
    let (mut ap, mut ad, mut ae) = (0u64, 0u64, 0u64);
    let (mut missing_obj, mut corrupt_obj, mut missing_ev, mut chain_bad, mut open_fail) =
        (0u64, 0u64, 0u64, 0u64, 0u64);
    let mut x = 0x1234_5678_9abc_def1u64;
    let mut max_tmp = 0usize;
    for run in 0..runs {
        let mut ch = Command::new(&exe)
            .args(["crash-child", dir.to_str().unwrap(), &(run + 1).to_string()])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let rd = BufReader::new(ch.stdout.take().unwrap());
        let t = std::thread::spawn(move || rd.lines().map_while(Result::ok).collect::<Vec<_>>());
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        std::thread::sleep(Duration::from_millis(80 + x % 1400));
        let _ = ch.kill();
        let _ = ch.wait();
        let lines = t.join().unwrap();
        let store = ContentStore::open(dir.join("cas"))?;
        let mut seqs: HashSet<String> = HashSet::new();
        let mut hashes: Vec<String> = Vec::new();
        for l in &lines {
            let mut it = l.splitn(2, ' ');
            match (it.next(), it.next()) {
                (Some("P"), Some(h)) => {
                    ap += 1;
                    hashes.push(h.into())
                }
                (Some("D"), Some(h)) => {
                    ad += 1;
                    hashes.push(h.into())
                }
                (Some("E"), Some(s)) => {
                    ae += 1;
                    seqs.insert(s.to_string());
                }
                _ => {}
            }
        }
        for h in &hashes {
            match store.get(h) {
                Ok(Some(_)) => {}
                Ok(None) => missing_obj += 1,
                Err(_) => corrupt_obj += 1,
            }
        }
        match EventLog::open(dir.join("ev.jsonl")) {
            Ok(log) => {
                if log.verify().is_err() {
                    chain_bad += 1;
                }
                let present: HashSet<String> = log
                    .records()?
                    .iter()
                    .filter(|r| r.kind == "crash")
                    .filter_map(|r| {
                        let g =
                            |k: &str| r.attrs.iter().find(|(a, _)| a == k).map(|(_, v)| v.clone());
                        Some(format!("{}:{}", g("run")?, g("i")?))
                    })
                    .collect();
                missing_ev += seqs.iter().filter(|s| !present.contains(*s)).count() as u64;
            }
            Err(_) => open_fail += 1,
        }
        let tmpn = std::fs::read_dir(dir.join("cas/tmp"))
            .map(|d| d.count())
            .unwrap_or(0);
        max_tmp = max_tmp.max(tmpn);
    }
    println!(
        "RESULT {}",
        serde_json::json!({"test":"sigkill_recovery","runs":runs,
        "acked_put":ap,"acked_deferred_flushed":ad,"acked_event_flushed":ae,
        "missing_objects":missing_obj,"corrupt_objects":corrupt_obj,"missing_events":missing_ev,
        "chain_verify_failures":chain_bad,"eventlog_open_failures":open_fail,"max_orphan_tmp_files":max_tmp})
    );
    Ok(())
}

/// Two handles on one EventLog path (no cross-process lock was found in code).
pub fn multiopen(a: &[String]) -> anyhow::Result<()> {
    let p = std::path::PathBuf::from(&a[0]).join("mo.jsonl");
    let _ = std::fs::remove_file(&p);
    let l1 = EventLog::open(&p)?;
    let l2 = EventLog::open(&p);
    let second_open = if l2.is_ok() { "allowed" } else { "refused" };
    if let Ok(l2) = &l2 {
        for i in 0..50 {
            l1.append("a", vec![("i".into(), i.to_string())])?;
            l2.append("b", vec![("i".into(), i.to_string())])?;
        }
    }
    drop(l2);
    drop(l1);
    let reopen = EventLog::open(&p);
    let verdict = match reopen {
        Ok(l) => match l.verify() {
            Ok(_) => "chain ok".to_string(),
            Err(e) => format!("chain BROKEN: {e}"),
        },
        Err(e) => format!("reopen FAILS: {e}"),
    };
    println!(
        "RESULT {}",
        serde_json::json!({"test":"eventlog_two_openers","second_open":second_open,"after":verdict})
    );
    Ok(())
}

/// A torn/zero-length object (what ext4 can leave after rename-without-fsync + power loss).
pub fn torn_object(a: &[String]) -> anyhow::Result<()> {
    let root = std::path::PathBuf::from(&a[0]).join("torn");
    let _ = std::fs::remove_dir_all(&root);
    let s = ContentStore::open(&root)?;
    let data = blob(7, 4096);
    let h = s.put(&data)?;
    let path = std::fs::read_dir(root.join("objects"))?
        .flatten()
        .flat_map(|d| std::fs::read_dir(d.path()).into_iter().flatten().flatten())
        .map(|e| e.path())
        .next()
        .unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)?
        .set_len(0)?;
    let get_before = format!("{:?}", s.get(&h).map(|o| o.map(|v| v.len())));
    let reput = s.put(&data);
    let get_after = format!("{:?}", s.get(&h).map(|o| o.map(|v| v.len())));
    println!(
        "RESULT {}",
        serde_json::json!({"test":"torn_object_heal","get_after_corruption":get_before,
        "put_again":format!("{:?}",reput.is_ok()),"get_after_reput":get_after,"healed":get_after.contains("4096")})
    );
    Ok(())
}

/// audit-ops <dir>: perform one of each durability-relevant op, printing "ACK n" to stderr
/// (a raw write(2)) when the op claims to be durable. Run under strace; see tools/fsync_audit.py.
pub fn audit_ops(a: &[String]) -> anyhow::Result<()> {
    let root = std::path::PathBuf::from(&a[0]).join("audit");
    let _ = std::fs::remove_dir_all(&root);
    let s = ContentStore::open(root.join("cas"))?;
    s.put(&blob(1, 4096))?;
    eprintln!("ACK 1");
    for i in 10..13 {
        s.put_deferred(&blob(i, 4096))?;
    }
    s.flush()?;
    eprintln!("ACK 2");
    {
        let log = EventLog::open(root.join("ev/fresh.jsonl"))?;
        log.append("a", vec![])?;
        log.flush()?;
        eprintln!("ACK 3");
    }
    let d = blob(99, 4096);
    s.put_deferred(&d)?;
    s.put(&d)?;
    eprintln!("ACK 4");
    Ok(())
}
