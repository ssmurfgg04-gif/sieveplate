//! Checkpoint-store CONTRACT suite: every bucket backend must pass the same
//! tests (mem CAS, fs bucket, S3/MinIO). S3 runs when `SIEVE_S3_ENDPOINT`
//! etc. are set; `SIEVE_REQUIRE_S3=1` turns a missing endpoint into a
//! failure (the MinIO workflow sets it).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use sieveplate_store::fencing::FenceError;
use sieveplate_store::{
    CheckpointStore, FaultMode, FaultyBucket, FsBucket, LeaseConfig, LeaseManager, MemBucket,
    ObjError, ObjectStore, PutCond, QuorumStore, S3Bucket, S3Config,
};

fn tmpdir(tag: &str) -> std::path::PathBuf {
    static N: AtomicUsize = AtomicUsize::new(0);
    let d = std::env::temp_dir().join(format!(
        "sieve-contract-{tag}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn backends(tag: &str) -> Vec<Arc<dyn ObjectStore>> {
    let mut v: Vec<Arc<dyn ObjectStore>> = vec![
        Arc::new(MemBucket::new()),
        Arc::new(FsBucket::open(tmpdir(tag)).unwrap()),
    ];
    // QuorumStore over 3 fs dirs, one of them DOWN for the whole test.
    let fs3: Vec<Arc<dyn ObjectStore>> = (0..3)
        .map(|i| {
            let f = FaultyBucket::new(
                Arc::new(FsBucket::open(tmpdir(&format!("{tag}-q{i}"))).unwrap()),
                i + 1,
            );
            if i == 1 {
                f.set_mode(FaultMode::Down);
            }
            Arc::new(f) as Arc<dyn ObjectStore>
        })
        .collect();
    v.push(Arc::new(QuorumStore::new(fs3).unwrap()));
    // QuorumStore over 3 mem buckets, one serving STALE reads.
    let mem3: Vec<Arc<dyn ObjectStore>> = (0..3)
        .map(|i| {
            let f = FaultyBucket::new(Arc::new(MemBucket::new()), i + 7);
            if i == 2 {
                f.set_mode(FaultMode::StaleReads);
            }
            Arc::new(f) as Arc<dyn ObjectStore>
        })
        .collect();
    v.push(Arc::new(QuorumStore::new(mem3).unwrap()));
    // QuorumStore over 5: one down AND one stale at once.
    let mem5: Vec<Arc<dyn ObjectStore>> = (0..5)
        .map(|i| {
            let f = FaultyBucket::new(Arc::new(MemBucket::new()), i + 11);
            match i {
                0 => f.set_mode(FaultMode::Down),
                3 => f.set_mode(FaultMode::StaleReads),
                _ => {}
            }
            Arc::new(f) as Arc<dyn ObjectStore>
        })
        .collect();
    v.push(Arc::new(QuorumStore::new(mem5).unwrap()));
    // QuorumStore over 3 MinIO endpoints (objstore-fencing workflow).
    if let (Ok(eps), Some(base)) = (
        std::env::var("SIEVE_QUORUM_S3_ENDPOINTS"),
        S3Config::from_env(),
    ) {
        let prefix = format!(
            "qcontract-{tag}-{}-{}",
            std::process::id(),
            sieveplate_store::fencing::wall_ms()
        );
        let bs: Vec<Arc<dyn ObjectStore>> = eps
            .split(',')
            .map(|ep| {
                let mut c = base.clone();
                c.endpoint = ep.trim().to_string();
                Arc::new(S3Bucket::open(c, &prefix).expect("open quorum S3 member"))
                    as Arc<dyn ObjectStore>
            })
            .collect();
        v.push(Arc::new(QuorumStore::new(bs).unwrap()));
    }
    match S3Config::from_env() {
        Some(cfg) => {
            let prefix = format!(
                "contract-{tag}-{}-{}",
                std::process::id(),
                sieveplate_store::fencing::wall_ms()
            );
            v.push(Arc::new(
                S3Bucket::open(cfg, &prefix).expect("open S3 bucket"),
            ));
        }
        None => {
            if std::env::var("SIEVE_REQUIRE_S3").is_ok() {
                panic!("SIEVE_REQUIRE_S3 set but no S3 endpoint configured");
            }
            eprintln!("contract: S3 backend skipped (no SIEVE_S3_ENDPOINT)");
        }
    }
    v
}

fn fast() -> LeaseConfig {
    LeaseConfig {
        ttl: Duration::from_millis(300),
        loss_hold: Duration::from_millis(300),
        safety_margin: Duration::from_millis(50),
    }
}

#[test]
fn contract_conditional_writes() {
    for b in backends("cond") {
        let k = b.kind();
        let e1 = b.put("x/a", b"one", PutCond::IfAbsent).unwrap();
        assert_eq!(
            b.put("x/a", b"two", PutCond::IfAbsent),
            Err(ObjError::PreconditionFailed),
            "{k}: IfAbsent on existing key must fail"
        );
        assert_eq!(
            b.put("x/a", b"two", PutCond::IfMatch("deadbeef".into())),
            Err(ObjError::PreconditionFailed),
            "{k}: IfMatch wrong etag must fail"
        );
        assert_eq!(
            b.put("x/missing", b"z", PutCond::IfMatch(e1.clone())),
            Err(ObjError::PreconditionFailed),
            "{k}: IfMatch on missing key must fail"
        );
        let e2 = b.put("x/a", b"two", PutCond::IfMatch(e1.clone())).unwrap();
        assert_ne!(e1, e2, "{k}");
        let (got, etag) = b.get("x/a").unwrap().unwrap();
        assert_eq!(got, b"two");
        assert_eq!(etag, e2, "{k}: get etag == put etag");
        b.put("x/b", b"b", PutCond::None).unwrap();
        b.put("y/c", b"c", PutCond::None).unwrap();
        assert_eq!(b.list("x/").unwrap(), vec!["x/a", "x/b"], "{k}");
        b.delete("x/a").unwrap();
        b.delete("x/a").unwrap();
        assert!(b.get("x/a").unwrap().is_none(), "{k}");
        assert!(b.put("../evil", b"", PutCond::None).is_err(), "{k}");
    }
}

#[test]
fn contract_concurrent_if_absent_has_one_winner() {
    for b in backends("race") {
        let n = 8;
        let bar = Arc::new(Barrier::new(n));
        let wins = Arc::new(AtomicUsize::new(0));
        let hs: Vec<_> = (0..n)
            .map(|i| {
                let (b, bar, wins) = (b.clone(), bar.clone(), wins.clone());
                std::thread::spawn(move || {
                    bar.wait();
                    if b.put("race/k", &[i as u8], PutCond::IfAbsent).is_ok() {
                        wins.fetch_add(1, Ordering::SeqCst);
                    }
                })
            })
            .collect();
        for h in hs {
            h.join().unwrap();
        }
        assert_eq!(wins.load(Ordering::SeqCst), 1, "{}", b.kind());
    }
}

#[test]
fn contract_lease_exclusive_hold_and_takeover() {
    for b in backends("lease") {
        let k = b.kind();
        let a = LeaseManager::new(b.clone(), "host-a", fast());
        let c = LeaseManager::new(b.clone(), "host-b", fast());
        let ha = a.claim("cell1").unwrap();
        assert_eq!(ha.incarnation, 1);
        // While the lease is valid it is held. On a slow runner (fsync-heavy
        // quorum writes) the 300 ms lease can lapse before the second claim
        // reads it: then the claim may only start the loss hold, never win.
        let r = c.claim("cell1");
        let lapsed_early = Instant::now() >= ha.valid_until;
        if !lapsed_early {
            assert!(
                matches!(r, Err(FenceError::Held { .. })),
                "{k}: live lease must not be claimable, got {r:?}"
            );
        } else {
            assert!(
                matches!(
                    r,
                    Err(FenceError::Held { .. } | FenceError::LossHold { .. })
                ),
                "{k}: lapsed lease must not be claimable before the loss hold, got {r:?}"
            );
        }
        let ha = a.renew(&ha).unwrap();
        assert_eq!(ha.incarnation, 1, "{k}: renew keeps incarnation");
        // Holder dies: wait past expiry. First claim starts the hold.
        std::thread::sleep(Duration::from_millis(350));
        let r = c.claim("cell1");
        if !lapsed_early {
            assert!(
                matches!(r, Err(FenceError::LossHold { .. })),
                "{k}: expired lease needs the confirmed-loss hold, got {r:?}"
            );
        } else {
            // The hold may have started (and ended) at the early claim.
            assert!(
                matches!(
                    r,
                    Ok(_) | Err(FenceError::Held { .. } | FenceError::LossHold { .. })
                ),
                "{k}: got {r:?}"
            );
        }
        let hc = c.claim_blocking("cell1", Duration::from_secs(5)).unwrap();
        assert_eq!(hc.incarnation, 2, "{k}: takeover bumps incarnation");
        assert!(
            matches!(a.renew(&ha), Err(FenceError::Lost { .. })),
            "{k}: old holder's renew must fail after takeover"
        );
        // The new holder is the owner while its lease is valid. On a slow
        // runner the read may finish after the lease lapsed: then there is
        // no owner, and never the old holder.
        let hc = c.renew(&hc).unwrap();
        let owner = c.owner("cell1").unwrap();
        if Instant::now() < hc.valid_until {
            assert_eq!(owner.as_deref(), Some("host-b"), "{k}");
        } else {
            assert_ne!(owner.as_deref(), Some("host-a"), "{k}");
        }
        // Release skips the hold.
        c.release(&hc).unwrap();
        let ha2 = a.claim("cell1").unwrap();
        assert_eq!(ha2.incarnation, 3, "{k}");
    }
}

#[test]
fn contract_renewing_holder_is_never_taken_over() {
    for b in backends("renew") {
        let a = LeaseManager::new(b.clone(), "host-a", fast());
        let c = LeaseManager::new(b.clone(), "host-b", fast());
        let mut h = a.claim("c").unwrap();
        for _ in 0..10 {
            std::thread::sleep(Duration::from_millis(80));
            h = a.renew(&h).unwrap();
            assert!(c.claim("c").is_err(), "{}", b.kind());
        }
    }
}

#[test]
fn contract_lease_concurrent_claims_one_winner() {
    for b in backends("lrace") {
        let n = 6;
        let bar = Arc::new(Barrier::new(n));
        let wins = Arc::new(AtomicUsize::new(0));
        let hs: Vec<_> = (0..n)
            .map(|i| {
                let (b, bar, wins) = (b.clone(), bar.clone(), wins.clone());
                std::thread::spawn(move || {
                    let m = LeaseManager::new(b, &format!("h{i}"), fast());
                    bar.wait();
                    if m.claim("hot").is_ok() {
                        wins.fetch_add(1, Ordering::SeqCst);
                    }
                })
            })
            .collect();
        for h in hs {
            h.join().unwrap();
        }
        assert_eq!(wins.load(Ordering::SeqCst), 1, "{}", b.kind());
    }
}

#[test]
fn contract_checkpoint_rejects_stale_incarnation() {
    for b in backends("ckpt") {
        let k = b.kind();
        let s = CheckpointStore::new(b.clone());
        assert_eq!(s.put("v/c", 1, b"s1").unwrap(), 1);
        assert_eq!(s.put("v/c", 1, b"s2").unwrap(), 2);
        assert_eq!(s.put("v/c", 2, b"s3").unwrap(), 3);
        match s.put("v/c", 1, b"zombie") {
            Err(FenceError::StaleIncarnation { wrote, hwm, .. }) => {
                assert_eq!((wrote, hwm), (1, 2), "{k}")
            }
            other => panic!("{k}: expected StaleIncarnation, got {other:?}"),
        }
        assert_eq!(s.get("v/c").unwrap().unwrap().2, b"s3", "{k}");
        // Claim-time fence: HWM raised before the new owner reads.
        s.fence("v/c", 5).unwrap();
        assert!(matches!(
            s.put("v/c", 4, b"x"),
            Err(FenceError::StaleIncarnation { hwm: 5, .. })
        ));
        assert_eq!(
            s.get("v/c").unwrap().unwrap().2,
            b"s3",
            "{k}: fence keeps data"
        );
        assert!(s.fence("v/c", 3).is_err(), "{k}: fence cannot lower HWM");
        // Old data objects are cleaned up: one data object remains.
        let objs: Vec<_> = b
            .list("ckpt/v/c/")
            .unwrap()
            .into_iter()
            .filter(|x| x.contains("/d-"))
            .collect();
        assert_eq!(objs.len(), 1, "{k}: {objs:?}");
        assert_eq!(s.ids().unwrap(), vec!["v/c".to_string()]);
    }
}

#[test]
fn contract_fenced_delete_blocks_resurrection() {
    for b in backends("del") {
        let k = b.kind();
        let s = CheckpointStore::new(b.clone());
        s.put("v/d", 3, b"live").unwrap();
        assert!(s.delete("v/d", 2).is_err(), "{k}: stale delete refused");
        assert!(s.get("v/d").unwrap().is_some());
        s.delete("v/d", 3).unwrap();
        assert!(s.get("v/d").unwrap().is_none(), "{k}");
        assert!(
            matches!(
                s.put("v/d", 2, b"zombie"),
                Err(FenceError::StaleIncarnation { .. })
            ),
            "{k}: stale writer cannot resurrect"
        );
        assert!(s.ids().unwrap().is_empty(), "{k}");
        // The current incarnation may re-create.
        s.put("v/d", 3, b"again").unwrap();
        assert_eq!(s.get("v/d").unwrap().unwrap().2, b"again");
    }
}

#[test]
fn contract_concurrent_writers_highest_incarnation_wins() {
    for b in backends("cw") {
        let s = Arc::new(CheckpointStore::new(b.clone()));
        let bar = Arc::new(Barrier::new(4));
        let hs: Vec<_> = (1..=4u64)
            .map(|inc| {
                let (s, bar) = (s.clone(), bar.clone());
                std::thread::spawn(move || {
                    bar.wait();
                    for i in 0..5u8 {
                        let _ = s.put("v/w", inc, &[inc as u8, i]);
                    }
                })
            })
            .collect();
        for h in hs {
            h.join().unwrap();
        }
        let (inc, _, bytes) = s.get("v/w").unwrap().unwrap();
        // Whatever interleaving: the final state was written by the HWM
        // incarnation, and nothing lower can write any more.
        assert_eq!(bytes[0] as u64, inc, "{}", b.kind());
        assert!(s.put("v/w", inc - 1, b"x").is_err() || inc == 1);
    }
}
