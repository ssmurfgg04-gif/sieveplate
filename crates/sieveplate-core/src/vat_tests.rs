use super::*;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex as StdMutex;

use sieveplate_store::content_hash;

use crate::cap::{Cap, Rights};
use crate::cell::{BoxedCell, Cell, CellFactory};
use crate::envelope::PromiseId;
use crate::promise::Continuation;

/// A minimal test cell: a u64 counter that mirrors its value into a
/// shared atomic on every mutation AND on restore. The mirror exists
/// because with a broken store *every* turn fails the commit (even a
/// read), so the test can only observe rolled-back memory state
/// out-of-band.
struct MirrorCell {
    n: u64,
    mirror: Arc<AtomicU64>,
}

impl MirrorCell {
    fn publish(&self) {
        self.mirror.store(self.n, Ordering::SeqCst);
    }
}

#[async_trait::async_trait]
impl Cell for MirrorCell {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        match env.kind.as_str() {
            "inc" => {
                self.n += 1;
                self.publish();
                ctx.set_reply(self.n.to_le_bytes().to_vec());
            }
            "inc_and_bcast" => {
                // Mutates, emits an outbox message, and sets a reply:
                // everything a failed commit must suppress.
                self.n += 1;
                self.publish();
                ctx.set_reply(self.n.to_le_bytes().to_vec());
                ctx.send("h/v/sink", "sink-notify", b"boom".to_vec())?;
            }
            other => return Err(CellError::Other(format!("unknown verb '{other}'"))),
        }
        Ok(())
    }

    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        Ok(self.n.to_le_bytes().to_vec())
    }

    fn restore(&mut self, data: &[u8]) -> Result<(), CellError> {
        let bytes: [u8; 8] = data
            .try_into()
            .map_err(|_| CellError::Other("bad mirror snapshot".into()))?;
        self.n = u64::from_le_bytes(bytes);
        self.publish();
        Ok(())
    }
}

struct MirrorFactory(Arc<AtomicU64>);

impl CellFactory for MirrorFactory {
    fn build(&self) -> Result<BoxedCell, CellError> {
        Ok(Box::new(MirrorCell {
            n: 0,
            mirror: Arc::clone(&self.0),
        }))
    }
    fn descriptor(&self) -> String {
        "mirror/v1".into()
    }
}

/// A Route that records every delivered envelope and resolves promise
/// control envelopes exactly like the real fabric does (a reply
/// resolves its promise; the vat's deliveries are awaited inside the
/// turn task, so the test observes them deterministically). Kinds in
/// `fail_kinds` are rejected as an unreachable fabric would be.
struct RecordingRoute {
    promises: Promises,
    delivered: StdMutex<Vec<Envelope>>,
    fail_kinds: StdMutex<Vec<String>>,
}

impl RecordingRoute {
    fn delivered(&self) -> Vec<Envelope> {
        self.delivered.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl Route for RecordingRoute {
    async fn deliver(&self, env: Envelope) -> Result<(), CellError> {
        if self
            .fail_kinds
            .lock()
            .unwrap()
            .iter()
            .any(|k| *k == env.kind)
        {
            return Err(CellError::Other(format!("route down: {}", env.kind)));
        }
        match env.kind.as_str() {
            Envelope::KIND_REPLY => {
                self.promises.resolve_notify(env.id, env.payload.clone());
            }
            Envelope::KIND_FAULT => {
                let reason = String::from_utf8_lossy(&env.payload).trim().to_string();
                self.promises.resolve_fail(env.id, reason);
            }
            _ => {}
        }
        self.delivered.lock().unwrap().push(env);
        Ok(())
    }

    fn pipe_continuation(&self, _pid: PromiseId, _cont: Continuation) -> Result<(), CellError> {
        Ok(())
    }
}

/// Relay double that records every handed-over outbox item.
struct RecordingRelay {
    items: StdMutex<Vec<OutboxItem>>,
}

impl RecordingRelay {
    fn items(&self) -> Vec<OutboxItem> {
        self.items.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl OutboxRelay for RecordingRelay {
    async fn submit(&self, item: OutboxItem) {
        self.items.lock().unwrap().push(item);
    }
}

/// Placement-policy double recording every migrate-on-idle offer.
struct RecordingHook(StdMutex<Vec<(String, IdlePolicyT)>>);
use crate::cell::IdlePolicy as IdlePolicyT;

impl crate::cell::IdleHook for RecordingHook {
    fn on_idle(&self, _vat: &str, cell: &str, policy: &IdlePolicyT) {
        self.0.lock().unwrap().push((cell.to_string(), *policy));
    }
}

/// One-shot vat fixture: real ContentStore + EventLog + recording route,
/// with a single `persist_on_turn = true` cell named `ctr`.
struct TestVat {
    handle: VatHandle,
    promises: Promises,
    route: Arc<RecordingRoute>,
    store: Arc<ContentStore>,
    registry: Arc<TemplateRegistry>,
    log: Arc<EventLog>,
    mirror: Arc<AtomicU64>,
    relay: Arc<RecordingRelay>,
    metrics: Arc<Metrics>,
    hook: Arc<RecordingHook>,
    /// Deleting this directory breaks every future CAS write
    /// (put_deferred cannot create its temp file) while reads of
    /// already-flushed objects still work.
    store_root: PathBuf,
    dir: PathBuf,
}

impl TestVat {
    fn new() -> Self {
        Self::with_options(None, 0, Vec::new())
    }

    /// Variant with an injected relay handle, a durable outbox sequence
    /// watermark and fabric-failure injection.
    fn with_options(
        relay: Option<Arc<RecordingRelay>>,
        outbox_seq_start: u64,
        fail_kinds: Vec<String>,
    ) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "sp-vat-test-{}-{}",
            std::process::id(),
            crate::ids::next_id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let store_root = dir.join("store");
        let store = Arc::new(ContentStore::open(&store_root).unwrap());
        let log = Arc::new(EventLog::open(dir.join("events.jsonl")).unwrap());
        // ONE promise registry shared by the vat, the route and the
        // test: the route resolves replies/faults against it exactly
        // like the real fabric does.
        let promises = Promises::new();
        let route = Arc::new(RecordingRoute {
            promises: promises.clone(),
            delivered: StdMutex::new(Vec::new()),
            fail_kinds: StdMutex::new(fail_kinds),
        });
        let registry = Arc::new(TemplateRegistry::new());
        let mirror = Arc::new(AtomicU64::new(0));
        registry.register("test:mirror", Arc::new(MirrorFactory(Arc::clone(&mirror))));
        let relay = relay.unwrap_or_else(|| {
            Arc::new(RecordingRelay {
                items: StdMutex::new(Vec::new()),
            })
        });
        let vat_relay: Option<Arc<dyn OutboxRelay>> =
            Some(Arc::clone(&relay) as Arc<dyn OutboxRelay>);
        let metrics = Arc::new(Metrics::new());
        let hook = Arc::new(RecordingHook(StdMutex::new(Vec::new())));
        test_hooks::with(Arc::as_ptr(&store) as usize, |h| *h = Default::default());
        let handle = spawn(VatDeps {
            host: "h".into(),
            name: "v".into(),
            store: Arc::clone(&store),
            log: Arc::clone(&log),
            metrics: Arc::clone(&metrics),
            fabric: Arc::clone(&route) as Arc<dyn Route>,
            registry: Arc::clone(&registry),
            promises: Arc::new(promises.clone()),
            mailbox_capacity: 64,
            relay: vat_relay,
            outbox_seq_start,
            tx_oracle: None,
            dedup_seed: Vec::new(),
            idle_hook: Some(Arc::clone(&hook) as Arc<dyn crate::cell::IdleHook>),
        });
        TestVat {
            handle,
            promises,
            route,
            store,
            registry,
            log,
            mirror,
            relay,
            metrics,
            hook,
            store_root,
            dir,
        }
    }

    /// Inject the `ctr` cell (persist_on_turn = true) with a SEND cap
    /// for the sink port used by `inc_and_bcast`.
    async fn inject(&self) {
        let mut caps = CapTable::default();
        caps.insert(Cap {
            target: Port::new("h", "v", "sink"),
            rights: Rights(Rights::SEND),
        });
        let cell: BoxedCell = Box::new(MirrorCell {
            n: 0,
            mirror: Arc::clone(&self.mirror),
        });
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.handle
            .ctrl(VatCtrl::Inject {
                name: "ctr".into(),
                template: "test:mirror".into(),
                cell,
                caps,
                policy: SleepPolicy {
                    after_idle_ms: None,
                    persist_on_turn: true,
                    ..Default::default()
                },
                restart: RestartPolicy::default(),
                reply: tx,
            })
            .await
            .unwrap();
        rx.await.unwrap().unwrap();
    }

    fn hook_key(&self) -> usize {
        Arc::as_ptr(&self.store) as usize
    }

    /// Queue an Inject for `name` without awaiting the ack.
    async fn inject_named(
        &self,
        name: &str,
        after_idle_ms: Option<u64>,
    ) -> tokio::sync::oneshot::Receiver<Result<(), CellError>> {
        self.inject_policy(name, after_idle_ms, false, true).await
    }

    async fn inject_policy(
        &self,
        name: &str,
        after_idle_ms: Option<u64>,
        migrate_on_idle: bool,
        persist_on_turn: bool,
    ) -> tokio::sync::oneshot::Receiver<Result<(), CellError>> {
        let cell: BoxedCell = Box::new(MirrorCell {
            n: 0,
            mirror: Arc::clone(&self.mirror),
        });
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.handle
            .ctrl(VatCtrl::Inject {
                name: name.into(),
                template: "test:mirror".into(),
                cell,
                caps: CapTable::default(),
                policy: SleepPolicy {
                    after_idle_ms,
                    persist_on_turn,
                    migrate_on_idle,
                    audit: AuditLevel::Full,
                },
                restart: RestartPolicy::default(),
                reply: tx,
            })
            .await
            .unwrap();
        rx
    }

    async fn status(&self) -> VatStatus {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.handle
            .ctrl(VatCtrl::Status { reply: tx })
            .await
            .unwrap();
        rx.await.unwrap()
    }

    /// Send one message to `ctr`; the vat resolves `pid` with the reply
    /// (or with a failure when the turn rolls back).
    async fn send(&self, kind: &str, pid: PromiseId) {
        let env = Envelope::new(Port::new("h", "v", "ctr"), kind, Vec::new())
            .with_from(Port::new("h", "", ""))
            .with_reply_to(pid);
        self.handle.send_env(env).await.unwrap();
    }
}

impl Drop for TestVat {
    fn drop(&mut self) {
        self.handle.abort();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// The core durability regression: a persistence failure after a
/// successful first turn must (a) fail the caller's promise, (b) deliver
/// NO reply and NO outbox message, (c) roll the cell's memory state back
/// to the first turn's value, and (d) leave turn.ok/turn.fail audit
/// records consistent with what actually happened.
#[tokio::test]
async fn persist_failure_rolls_back_and_suppresses_delivery() {
    let tv = TestVat::new();
    tv.inject().await;

    // Turn 1: commits and replies.
    let pid1 = tv.promises.mint();
    tv.send("inc", pid1).await;
    let r1 = tv.promises.waiter(pid1).await.unwrap();
    assert_eq!(r1.unwrap(), 1u64.to_le_bytes().to_vec());
    assert_eq!(tv.mirror.load(Ordering::SeqCst), 1);

    // Inject failure: the store root disappears, so the next
    // put_deferred fails at File::create (ENOENT on <root>/tmp). The
    // event log and cell memory are unaffected.
    std::fs::remove_dir_all(&tv.store_root).unwrap();
    std::fs::write(&tv.store_root, b"not-a-dir").unwrap();

    // Turn 2: the handler runs (mirror briefly 2), the commit fails,
    // the turn rolls back.
    let pid2 = tv.promises.mint();
    tv.send("inc_and_bcast", pid2).await;
    let r2 = tv.promises.waiter(pid2).await.unwrap();
    let reason = r2.unwrap_err();
    assert!(
        reason.contains("durable persistence failed"),
        "caller must see the durability failure, got: {reason}"
    );

    let delivered = tv.route.delivered();
    assert!(
        !delivered
            .iter()
            .any(|e| e.kind == Envelope::KIND_REPLY && e.id == pid2),
        "no reply may be delivered for a turn whose commit failed"
    );
    assert!(
        !delivered.iter().any(|e| e.kind == "sink-notify"),
        "the outbox must not be flushed for a turn whose commit failed"
    );
    assert!(
        delivered
            .iter()
            .any(|e| e.kind == Envelope::KIND_REPLY && e.id == pid1),
        "turn 1's reply was delivered while the store was healthy"
    );
    // No fault cascade: the caller is an external driver (empty cell),
    // so no fault envelope may be produced at all.
    assert!(
        !delivered.iter().any(|e| e.kind == Envelope::KIND_FAULT),
        "rollback must not fault an empty external caller"
    );

    // Memory state rolled back to the first turn's value.
    assert_eq!(
        tv.mirror.load(Ordering::SeqCst),
        1,
        "cell memory must be rolled back to the last committed value"
    );

    // Audit log matches reality: exactly one turn.ok (turn 1) and a
    // turn.fail carrying the durability reason for turn 2.
    let recs = tv.log.records().unwrap();
    let expanded = sieveplate_store::expand_turn_batches(&recs);
    let ok = expanded
        .iter()
        .filter(|r| r.kind == "turn.ok")
        .filter(|r| r.attrs.iter().any(|(k, v)| k == "cell" && v == "ctr"))
        .count();
    assert_eq!(ok, 1, "exactly the committed turn may log turn.ok");
    assert!(expanded.iter().any(|r| r.kind == "turn.fail"
        && r.attrs
            .iter()
            .any(|(k, v)| k == "reason" && v.contains("durable persistence failed"))));
}

/// Reply ordering = durability: with persist_on_turn = true, by the time
/// the caller's reply future resolves the turn's snapshot is (a) fully
/// fsynced — proven by a fresh store flush reporting ZERO pending files,
/// which is only possible if the vat's commit already drained the
/// deferred queue — and (b) present and hash-verified in the CAS.
#[tokio::test]
async fn reply_delivery_implies_flushed_verified_snapshot() {
    let tv = TestVat::new();
    tv.inject().await;

    let pid = tv.promises.mint();
    tv.send("inc", pid).await;
    let r = tv.promises.waiter(pid).await.unwrap();
    assert_eq!(r.unwrap(), 1u64.to_le_bytes().to_vec());

    // Delivery happened inside the same turn task, so by now the commit
    // must have flushed everything deferred in this store.
    assert_eq!(
        tv.store.flush().unwrap(),
        0,
        "the vat must flush deferred snapshot writes before delivering the reply"
    );

    // The committed snapshot hash is published, present, and verifies.
    let (tx, rx) = tokio::sync::oneshot::channel();
    tv.handle
        .ctrl(VatCtrl::Snapshot {
            name: "ctr".into(),
            reply: tx,
        })
        .await
        .unwrap();
    let h = rx.await.unwrap().unwrap();
    assert!(tv.store.has(&h), "snapshot must be in the store");
    let bytes = tv.store.get(&h).unwrap().unwrap();
    assert_eq!(content_hash(&bytes), h, "snapshot must hash-verify");
    assert_eq!(bytes, 1u64.to_le_bytes().to_vec());

    // The turn.ok audit record is part of the commit.
    let recs = tv.log.records().unwrap();
    let expanded = sieveplate_store::expand_turn_batches(&recs);
    assert!(expanded
        .iter()
        .any(|r| r.kind == "turn.ok" && r.attrs.iter().any(|(k, v)| k == "cell" && v == "ctr")));
}

/// Evict is a durability claim: the returned hash's bytes must be
/// fsynced and hash-verify, and an eviction that cannot reach durable
/// storage must fail (keeping the cell live) instead of returning a
/// hash.
#[tokio::test]
async fn evict_hash_is_flushed_and_verified_or_err() {
    let tv = TestVat::new();
    tv.inject().await;

    let pid = tv.promises.mint();
    tv.send("inc", pid).await;
    tv.promises.waiter(pid).await.unwrap().unwrap();

    let (tx, rx) = tokio::sync::oneshot::channel();
    tv.handle
        .ctrl(VatCtrl::Evict {
            name: "ctr".into(),
            reply: tx,
        })
        .await
        .unwrap();
    let h = rx.await.unwrap().unwrap();
    assert_eq!(
        tv.store.flush().unwrap(),
        0,
        "evict must flush deferred writes before returning the hash"
    );
    let bytes = tv.store.get(&h).unwrap().unwrap();
    assert_eq!(content_hash(&bytes), h);
    assert_eq!(bytes, 1u64.to_le_bytes().to_vec());

    // Status shows the stub (sleeping), and evicting again reports the
    // same hash without touching the store.
    let (stx, srx) = tokio::sync::oneshot::channel();
    tv.handle
        .ctrl(VatCtrl::Status { reply: stx })
        .await
        .unwrap();
    assert!(srx.await.unwrap().sleeping.contains(&"ctr".to_string()));

    // Unknown cell: NotFound, never a fabricated hash.
    let (gtx, grx) = tokio::sync::oneshot::channel();
    tv.handle
        .ctrl(VatCtrl::Evict {
            name: "ghost".into(),
            reply: gtx,
        })
        .await
        .unwrap();
    assert!(matches!(grx.await.unwrap(), Err(CellError::NotFound(_))));
}

/// With a broken store, evict must NOT return a hash it could not
/// flush — the cell stays live in memory instead.
#[tokio::test]
async fn evict_with_broken_store_errors_and_keeps_cell_live() {
    let tv = TestVat::new();
    tv.inject().await;

    std::fs::remove_dir_all(&tv.store_root).unwrap();
    std::fs::write(&tv.store_root, b"not-a-dir").unwrap();

    let (tx, rx) = tokio::sync::oneshot::channel();
    tv.handle
        .ctrl(VatCtrl::Evict {
            name: "ctr".into(),
            reply: tx,
        })
        .await
        .unwrap();
    assert!(
        rx.await.unwrap().is_err(),
        "evict must not return a hash whose bytes it could not flush"
    );

    let (stx, srx) = tokio::sync::oneshot::channel();
    tv.handle
        .ctrl(VatCtrl::Status { reply: stx })
        .await
        .unwrap();
    let st = srx.await.unwrap();
    assert!(
        st.active.contains(&"ctr".to_string()),
        "a failed eviction must keep the cell live"
    );
    assert!(!st.sleeping.contains(&"ctr".to_string()));
}

/// Snapshot ctrl: the hash it returns is durable and hash-verifies.
#[tokio::test]
async fn snapshot_ctrl_hash_is_flushed_and_verified() {
    let tv = TestVat::new();
    tv.inject().await;

    let pid = tv.promises.mint();
    tv.send("inc", pid).await;
    tv.promises.waiter(pid).await.unwrap().unwrap();

    let (tx, rx) = tokio::sync::oneshot::channel();
    tv.handle
        .ctrl(VatCtrl::Snapshot {
            name: "ctr".into(),
            reply: tx,
        })
        .await
        .unwrap();
    let h = rx.await.unwrap().unwrap();
    assert_eq!(
        tv.store.flush().unwrap(),
        0,
        "snapshot must flush deferred writes before returning the hash"
    );
    let bytes = tv.store.get(&h).unwrap().unwrap();
    assert_eq!(content_hash(&bytes), h);
    assert_eq!(bytes, 1u64.to_le_bytes().to_vec());
}

/// Transactional outbox: a committed turn's delivery set (reply +
/// sends) is durable — pinned by the `turn.ok` record — and anything
/// the fabric rejects is handed to the relay, while accepted items get
/// delivery marks. The turn itself still commits: a delivery failure
/// is a delivery problem, not a turn failure.
#[tokio::test]
async fn committed_outbox_is_durable_and_failed_delivery_goes_to_relay() {
    let tv = TestVat::with_options(
        Some(Arc::new(RecordingRelay {
            items: StdMutex::new(Vec::new()),
        })),
        0,
        vec!["sink-notify".to_string()],
    );
    tv.inject().await;

    let pid = tv.promises.mint();
    tv.send("inc_and_bcast", pid).await;
    let r = tv.promises.waiter(pid).await.unwrap();
    assert_eq!(r.unwrap(), 1u64.to_le_bytes().to_vec());

    // The reply delivery resolves the waiter inside the turn task;
    // give the rest of the publish loop (send failure → relay, mark
    // append) a moment to finish before asserting on its side effects.
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Exactly one relayed item: the sink-notify envelope, stamped.
    let items = tv.relay.items();
    assert_eq!(items.len(), 1, "the rejected send must reach the relay");
    let item = &items[0];
    assert_eq!(item.vat, "v");
    assert_eq!(item.oseq, 1);
    assert_eq!(item.idx, 1); // 0 = reply, 1 = send
    assert_eq!(item.envelope.kind, "sink-notify");
    assert_eq!(item.envelope.payload, b"boom".to_vec());

    // The delivery set is durable and pinned by the turn.ok record.
    let recs = tv.log.records().unwrap();
    let expanded = sieveplate_store::expand_turn_batches(&recs);
    let rec = expanded.iter().rev().find(|r| r.kind == "turn.ok").unwrap();
    let attr = |k: &str| {
        rec.attrs
            .iter()
            .find(|(a, _)| a == k)
            .map(|(_, v)| v.clone())
            .unwrap()
    };
    assert_eq!(attr("vat"), "v");
    assert_eq!(attr("oseq"), "1");
    assert_eq!(attr("n"), "2");
    let hash = attr("outbox");
    let bytes = tv.store.get(&hash).unwrap().unwrap();
    assert_eq!(content_hash(&bytes), hash, "outbox object must hash-verify");
    let envelopes: Vec<Envelope> = bincode::deserialize(&bytes).unwrap();
    assert_eq!(envelopes.len(), 2);
    assert_eq!(envelopes[0].kind, Envelope::KIND_REPLY);
    assert_eq!(envelopes[0].id, pid);
    assert_eq!(envelopes[1].kind, "sink-notify");
    assert_eq!(
        envelopes[1].from.as_ref().unwrap().cell,
        "ctr",
        "the vat stamps the sender on committed sends"
    );

    // The accepted delivery (the reply) got its mark.
    assert!(
        recs.iter().any(|r| r.kind == "outbox.del"
            && r.attrs.iter().any(|(k, v)| k == "oseq" && v == "1")
            && r.attrs.iter().any(|(k, v)| k == "idx" && v == "0")),
        "delivered items must be marked in the audit log"
    );

    // Memory committed: the send failure is a delivery problem, not a
    // turn failure.
    assert_eq!(tv.mirror.load(Ordering::SeqCst), 1);
}

/// An answer to a caller on this host needs no place in the outbox: the
/// caller waits in memory, so after a crash nobody is left to get it. The
/// turn then writes one object, not two. A caller on another host may
/// outlive us, so its answer is kept as ever.
#[tokio::test]
async fn an_answer_is_kept_on_disk_only_for_a_caller_on_another_host() {
    let tv = TestVat::new();
    tv.inject().await;
    let pid = tv.promises.mint();
    tv.send("inc", pid).await;
    let r = tv.promises.waiter(pid).await.unwrap();
    assert_eq!(r.unwrap(), 1u64.to_le_bytes().to_vec());

    let far = tv.promises.mint();
    let env = Envelope::new(Port::new("h", "v", "ctr"), "inc", Vec::new())
        .with_from(Port::new("elsewhere", "", ""))
        .with_reply_to(far);
    tv.handle.send_env(env).await.unwrap();
    let r = tv.promises.waiter(far).await.unwrap();
    assert_eq!(r.unwrap(), 2u64.to_le_bytes().to_vec());
    tokio::time::sleep(Duration::from_millis(200)).await;

    let recs = tv.log.records().unwrap();
    let expanded = sieveplate_store::expand_turn_batches(&recs);
    let has = |r: &sieveplate_store::EventRecord, k: &str| r.attrs.iter().any(|(a, _)| a == k);
    let turns: Vec<_> = expanded.iter().filter(|r| r.kind == "turn.ok").collect();
    assert_eq!(turns.len(), 2);
    assert!(has(turns[0], "snap"));
    assert!(!has(turns[0], "outbox") && !has(turns[0], "oseq"));
    assert!(has(turns[1], "outbox") && has(turns[1], "oseq"));
    let marks = recs.iter().filter(|r| r.kind == "outbox.del").count();
    assert_eq!(marks, 1, "only what is in the outbox gets a mark");
}

/// The relay's boot scan reports each vat's durable outbox sequence
/// watermark; a vat resumed from it never reuses an `oseq` after a
/// restart, keeping `(vat, oseq)` a stable recovery key.
#[tokio::test]
async fn outbox_oseq_resumes_from_injected_watermark() {
    let tv = TestVat::with_options(None, 7, Vec::new());
    tv.inject().await;

    let pid = tv.promises.mint();
    tv.send("inc_and_bcast", pid).await;
    let r = tv.promises.waiter(pid).await.unwrap();
    assert_eq!(r.unwrap(), 1u64.to_le_bytes().to_vec());

    let recs = tv.log.records().unwrap();
    let expanded = sieveplate_store::expand_turn_batches(&recs);
    let rec = expanded.iter().rev().find(|r| r.kind == "turn.ok").unwrap();
    let oseq = rec
        .attrs
        .iter()
        .find(|(k, _)| k == "oseq")
        .map(|(_, v)| v.clone())
        .unwrap();
    assert_eq!(oseq, "8", "the watermark must be respected, not reset");
}

/// Idle cost is independent of the number of sleeping cells: with 100k
/// stubs and one live cell on an idle deadline, the sweep visits only
/// the deadline index (the live cell), never a stub.
#[tokio::test]
async fn sweep_cost_is_independent_of_stub_count() {
    let tv = TestVat::new();
    let snap = content_hash(&0u64.to_le_bytes());
    let mut acks = Vec::new();
    for i in 0..100_000 {
        let (tx, rx) = tokio::sync::oneshot::channel();
        tv.handle
            .ctrl(VatCtrl::RecoverStub {
                name: format!("s{i}"),
                template: "test:mirror".into(),
                caps: CapTable::default(),
                policy: SleepPolicy {
                    after_idle_ms: Some(10),
                    persist_on_turn: true,
                    ..Default::default()
                },
                snapshot: snap.clone(),
                reply: tx,
            })
            .await
            .unwrap();
        acks.push(rx);
    }
    for a in acks {
        a.await.unwrap().unwrap();
    }
    tv.inject_named("live", Some(20))
        .await
        .await
        .unwrap()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    let st = tv.status().await;
    assert!(
        st.sleeping.contains(&"live".to_string()),
        "live cell must be evicted on its deadline"
    );
    assert_eq!(st.sleeping.len(), 100_001);
    let visits = tv.metrics.counter("sweep_visits");
    assert!(
        (1..=3).contains(&visits),
        "sweep must touch only due deadlines, not the 100k stubs (visited {visits})"
    );
    // Nothing queued any more: the vat now waits with no timer at all.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(tv.metrics.counter("sweep_visits"), visits);
}

/// Batched eviction is all-or-nothing on the shared store flush: while
/// the flush fails, none of the due cells becomes a stub (all stay live
/// and are retried); once it works, all of them are evicted together in
/// ONE store flush.
#[tokio::test]
async fn batched_evict_is_all_or_nothing_on_broken_store() {
    let tv = TestVat::new();
    let key = tv.hook_key();
    test_hooks::with(key, |h| h.fail_store_flush = true);
    let mut acks = Vec::new();
    for i in 0..5 {
        acks.push(tv.inject_named(&format!("c{i}"), Some(10)).await);
    }
    for a in acks {
        a.await.unwrap().unwrap();
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let st = tv.status().await;
    assert_eq!(
        st.active.len(),
        5,
        "a failed batch flush must keep every cell live"
    );
    assert!(
        st.sleeping.is_empty(),
        "no stub may be published without its fsync"
    );
    let attempts = test_hooks::with(key, |h| h.store_flushes);
    assert!(
        attempts >= 2,
        "eviction must be retried after a failed flush ({attempts})"
    );
    assert_eq!(tv.metrics.counter("evictions"), 0);

    let before = test_hooks::with(key, |h| {
        h.fail_store_flush = false;
        h.store_flushes
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let st = tv.status().await;
    assert_eq!(st.sleeping.len(), 5, "all cells evict once the store works");
    let after = test_hooks::with(key, |h| h.store_flushes);
    assert_eq!(after - before, 1, "the batch must share ONE store flush");
    assert_eq!(tv.metrics.counter("evictions"), 5);
    assert_eq!(tv.metrics.counter("evict_batches"), 1);
    assert_eq!(
        tv.store.flush().unwrap(),
        0,
        "stubs only after their bytes are fsynced"
    );
}

/// Group commit: a queued burst of persist_on_turn turns is committed
/// by ONE log flush, and no reply leaves the vat before that flush.
#[tokio::test]
async fn group_commit_releases_nothing_before_flush() {
    let tv = TestVat::new();
    tv.inject().await;
    let key = tv.hook_key();
    // Queue 10 envelopes without yielding (current-thread runtime): the
    // vat finds them all in its mailbox at once.
    let mut pids = Vec::new();
    for _ in 0..10 {
        let pid = tv.promises.mint();
        tv.send("inc", pid).await;
        pids.push(pid);
    }
    for (i, pid) in pids.iter().enumerate() {
        let r = tv.promises.waiter(*pid).await.unwrap().unwrap();
        assert_eq!(r, (i as u64 + 1).to_le_bytes().to_vec());
    }
    let flushes = test_hooks::with(key, |h| h.group_flushes.clone());
    assert_eq!(
        flushes,
        vec![(10, 0)],
        "one flush for 10 turns, 0 deliveries before it"
    );
    let recs = tv.log.records().unwrap();
    let expanded = sieveplate_store::expand_turn_batches(&recs);
    assert_eq!(expanded.iter().filter(|r| r.kind == "turn.ok").count(), 10);
    assert_eq!(tv.store.flush().unwrap(), 0);

    // A failing group flush fails every turn of the burst and releases
    // nothing.
    test_hooks::with(key, |h| h.fail_store_flush = true);
    let mut pids = Vec::new();
    for _ in 0..5 {
        let pid = tv.promises.mint();
        tv.send("inc_and_bcast", pid).await;
        pids.push(pid);
    }
    for pid in &pids {
        let r = tv.promises.waiter(*pid).await.unwrap();
        assert!(r.unwrap_err().contains("durable persistence failed"));
    }
    let delivered = tv.route.delivered();
    assert!(!delivered.iter().any(|e| e.kind == "sink-notify"));
    assert!(!delivered.iter().any(|e| pids.contains(&e.id)));
    assert_eq!(
        tv.mirror.load(Ordering::SeqCst),
        10,
        "memory rolled back to last commit"
    );
}

/// Non-durable turns (persist_on_turn = false) must not fsync the log
/// per message: with one message in flight (Savina pingpong shape) the
/// audit records are flushed lazily, at most AUDIT_FLUSH_DELAY later,
/// and every record still reaches the log.
#[tokio::test]
async fn non_durable_turns_do_not_fsync_per_message() {
    let tv = TestVat::new();
    tv.inject_policy("np", None, false, false)
        .await
        .await
        .unwrap()
        .unwrap();
    let key = tv.hook_key();
    let base = test_hooks::with(key, |h| h.audit_flushes);
    let n = 50u64;
    for i in 0..n {
        let pid = tv.promises.mint();
        let env = Envelope::new(Port::new("h", "v", "np"), "inc", Vec::new())
            .with_from(Port::new("h", "", ""))
            .with_reply_to(pid);
        tv.handle.send_env(env).await.unwrap();
        let r = tv.promises.waiter(pid).await.unwrap().unwrap();
        assert_eq!(r, (i + 1).to_le_bytes().to_vec());
    }
    let during = test_hooks::with(key, |h| h.audit_flushes) - base;
    assert!(
        during < n / 5,
        "{during} audit fsyncs for {n} serial non-durable turns (was one per turn)"
    );
    tokio::time::sleep(AUDIT_FLUSH_DELAY * 4).await;
    let after = test_hooks::with(key, |h| h.audit_flushes) - base;
    assert!(after >= 1, "pending audit records were never flushed");
    let recs = tv.log.records().unwrap();
    let ok = sieveplate_store::expand_turn_batches(&recs)
        .iter()
        .filter(|r| r.kind == "turn.ok" && r.attrs.iter().any(|(k, v)| k == "cell" && v == "np"))
        .count();
    assert_eq!(ok as u64, n, "every audit record is in the log");
}

/// Idle policy: one deadline-index entry per policy deadline, a single
/// passivation point that offers migrate=true cells to the placement
/// policy (and only those), and a settle barrier after which the
/// passivated snapshots are durable.
#[tokio::test]
async fn idle_policy_migrate_hook_and_settle() {
    let tv = TestVat::new();
    tv.inject_policy("mig", Some(20), true, false)
        .await
        .await
        .unwrap()
        .unwrap();
    tv.inject_policy("stay", Some(20), false, false)
        .await
        .await
        .unwrap()
        .unwrap();
    tv.inject_policy("never", None, true, false)
        .await
        .await
        .unwrap()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    tv.handle.await_checkpoint_settled().await.unwrap();
    let st = tv.status().await;
    assert!(st.sleeping.contains(&"mig".to_string()));
    assert!(st.sleeping.contains(&"stay".to_string()));
    assert!(st.active.contains(&"never".to_string()));
    let offers = tv.hook.0.lock().unwrap().clone();
    assert_eq!(
        offers.len(),
        1,
        "only migrate=true cells are offered: {offers:?}"
    );
    assert_eq!(offers[0].0, "mig");
    assert_eq!(offers[0].1.after, Duration::from_millis(20));
    assert!(
        tv.metrics.counter("sweep_visits") <= 2,
        "one index entry per deadline"
    );
    assert_eq!(tv.store.flush().unwrap(), 0, "settled: nothing pending");
}

// -----------------------------------------------------------------
// Same-vat fast path
// -----------------------------------------------------------------

/// Observed committed state of every PeerCell, by name (published on
/// every successful turn AND on restore, so a rollback is visible).
type Seen = Arc<StdMutex<HashMap<String, Vec<u64>>>>;

/// Test cell for same-vat sends. `fan` (payload: n, mode) sends `rec i`
/// for i in 0..n to `peer`, then succeeds, errors (mode 1) or panics
/// (mode 2) — a failed turn must release none of its sends. `rec`
/// appends its payload to the cell's state; `rec 13` fails the turn.
struct PeerCell {
    name: String,
    peer: String,
    got: Vec<u64>,
    seen: Seen,
}

impl PeerCell {
    fn publish(&self) {
        self.seen
            .lock()
            .unwrap()
            .insert(self.name.clone(), self.got.clone());
    }
}

#[async_trait::async_trait]
impl Cell for PeerCell {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        match env.kind.as_str() {
            "fan" => {
                let n = u64::from_le_bytes(env.payload[..8].try_into().unwrap());
                let mode = env.payload[8];
                self.got.push(1_000_000 + n);
                for i in 0..n {
                    ctx.send(&self.peer, "rec", i.to_le_bytes().to_vec())?;
                }
                match mode {
                    1 => return Err(CellError::Other("fan failed".into())),
                    2 => panic!("fan panicked"),
                    _ => {}
                }
            }
            "rec" => {
                let v = u64::from_le_bytes(env.payload[..8].try_into().unwrap());
                self.got.push(v);
                if v == 13 {
                    return Err(CellError::Other("unlucky".into()));
                }
            }
            other => return Err(CellError::Other(format!("unknown verb '{other}'"))),
        }
        self.publish();
        Ok(())
    }

    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        Ok(bincode::serialize(&self.got).unwrap())
    }

    fn restore(&mut self, data: &[u8]) -> Result<(), CellError> {
        self.got = bincode::deserialize(data).map_err(|e| CellError::Other(e.to_string()))?;
        self.publish();
        Ok(())
    }
}

async fn inject_peer(tv: &TestVat, seen: &Seen, name: &str, peer: &str, cap: bool, durable: bool) {
    let mut caps = CapTable::default();
    if cap {
        caps.insert(Cap {
            target: Port::new("h", "v", peer),
            rights: Rights(Rights::SEND),
        });
    }
    let cell: BoxedCell = Box::new(PeerCell {
        name: name.into(),
        peer: format!("h/v/{peer}"),
        got: Vec::new(),
        seen: Arc::clone(seen),
    });
    let (tx, rx) = tokio::sync::oneshot::channel();
    tv.handle
        .ctrl(VatCtrl::Inject {
            name: name.into(),
            template: "test:mirror".into(),
            cell,
            caps,
            policy: SleepPolicy {
                after_idle_ms: None,
                persist_on_turn: durable,
                ..Default::default()
            },
            restart: RestartPolicy {
                max_restarts: 1_000,
                ..Default::default()
            },
            reply: tx,
        })
        .await
        .unwrap();
    rx.await.unwrap().unwrap();
}

async fn fan(tv: &TestVat, to: &str, n: u64, mode: u8) -> Result<Vec<u8>, String> {
    let pid = tv.promises.mint();
    let mut payload = n.to_le_bytes().to_vec();
    payload.push(mode);
    let env = Envelope::new(Port::new("h", "v", to), "fan", payload)
        .with_from(Port::new("h", "", ""))
        .with_reply_to(pid);
    tv.handle.send_env(env).await.unwrap();
    tv.promises.waiter(pid).await.unwrap()
}

fn got(seen: &Seen, name: &str) -> Vec<u64> {
    seen.lock().unwrap().get(name).cloned().unwrap_or_default()
}

async fn wait_got(seen: &Seen, name: &str, len: usize) -> Vec<u64> {
    for _ in 0..500 {
        let g = got(seen, name);
        if g.len() >= len {
            return g;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    got(seen, name)
}

/// Same-vat sends skip the fabric, arrive in send order, and every one
/// is a full turn (audit record per turn), for both durability classes.
#[tokio::test]
async fn same_vat_sends_take_fast_path_in_order() {
    for durable in [false, true] {
        let tv = TestVat::new();
        let seen: Seen = Default::default();
        inject_peer(&tv, &seen, "a", "b", true, durable).await;
        inject_peer(&tv, &seen, "b", "a", false, durable).await;
        fan(&tv, "a", 300, 0).await.unwrap();
        // `rec 13` fails by design (rolled back, so absent).
        let g = wait_got(&seen, "b", 299).await;
        let want: Vec<u64> = (0..300).filter(|&i| i != 13).collect();
        assert_eq!(g, want, "durable={durable}");
        assert!(
            tv.route.delivered().iter().all(|e| e.kind != "rec"),
            "same-vat sends must not go through the fabric"
        );
        assert_eq!(tv.metrics.counter("local_fast_path"), 300);
        // Durable turns run before their batch commits (the host-wide
        // committer syncs it), so wait for the commits, then check that
        // no extra records follow.
        let ok_b = || {
            sieveplate_store::expand_turn_batches(&tv.log.records().unwrap())
                .iter()
                .filter(|r| {
                    r.kind == "turn.ok" && r.attrs.iter().any(|(k, v)| k == "cell" && v == "b")
                })
                .count()
        };
        for _ in 0..1000 {
            if ok_b() >= 299 {
                break;
            }
            tokio::time::sleep(AUDIT_FLUSH_DELAY).await;
        }
        tokio::time::sleep(AUDIT_FLUSH_DELAY * 4).await;
        assert_eq!(
            ok_b(),
            299,
            "one audit record per committed fast-path turn, durable={durable}"
        );
    }
}

/// A failed or panicking turn releases none of its same-vat sends and
/// rolls its own state back; the vat keeps working afterwards.
#[tokio::test]
async fn same_vat_sends_of_failed_turn_are_never_released() {
    for mode in [1u8, 2u8] {
        let tv = TestVat::new();
        let seen: Seen = Default::default();
        inject_peer(&tv, &seen, "a", "b", true, false).await;
        inject_peer(&tv, &seen, "b", "a", false, false).await;
        assert!(fan(&tv, "a", 5, mode).await.is_err());
        fan(&tv, "a", 2, 0).await.unwrap();
        let g = wait_got(&seen, "b", 2).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(got(&seen, "b"), vec![0, 1], "mode {mode}: {g:?}");
        assert_eq!(
            got(&seen, "a"),
            vec![1_000_002],
            "a rolled back the failed fan"
        );
    }
}

/// A fast-path turn that fails rolls back only itself; later same-vat
/// messages still run, in order.
#[tokio::test]
async fn failing_fast_path_turn_rolls_back_alone() {
    let tv = TestVat::new();
    let seen: Seen = Default::default();
    inject_peer(&tv, &seen, "a", "b", true, false).await;
    inject_peer(&tv, &seen, "b", "a", false, false).await;
    fan(&tv, "a", 20, 0).await.unwrap();
    let _ = wait_got(&seen, "b", 19).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    let want: Vec<u64> = (0..20).filter(|&i| i != 13).collect();
    assert_eq!(got(&seen, "b"), want);
    assert_eq!(tv.metrics.counter("turns_rolled_back"), 1);
}

/// The fast path never bypasses the capability check: without a SEND
/// capability the send fails inside the handler and the turn rolls back.
#[tokio::test]
async fn same_vat_send_without_capability_is_denied() {
    let tv = TestVat::new();
    let seen: Seen = Default::default();
    inject_peer(&tv, &seen, "a", "b", false, false).await;
    inject_peer(&tv, &seen, "b", "a", false, false).await;
    let err = fan(&tv, "a", 3, 0).await.unwrap_err();
    assert!(err.contains("send"), "{err}");
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(got(&seen, "b").is_empty());
    assert!(got(&seen, "a").is_empty());
    assert_eq!(tv.metrics.counter("local_fast_path"), 0);
}

// -----------------------------------------------------------------
// Audit levels
// -----------------------------------------------------------------

async fn inject_audit(tv: &TestVat, name: &str, durable: bool, audit: AuditLevel) {
    let cell: BoxedCell = Box::new(MirrorCell {
        n: 0,
        mirror: Arc::clone(&tv.mirror),
    });
    let (tx, rx) = tokio::sync::oneshot::channel();
    tv.handle
        .ctrl(VatCtrl::Inject {
            name: name.into(),
            template: "test:mirror".into(),
            cell,
            caps: CapTable::default(),
            policy: SleepPolicy {
                after_idle_ms: None,
                persist_on_turn: durable,
                migrate_on_idle: false,
                audit,
            },
            restart: RestartPolicy::default(),
            reply: tx,
        })
        .await
        .unwrap();
    rx.await.unwrap().unwrap();
}

async fn incs(tv: &TestVat, name: &str, n: u64) {
    for i in 0..n {
        let pid = tv.promises.mint();
        let env = Envelope::new(Port::new("h", "v", name), "inc", Vec::new())
            .with_from(Port::new("h", "", ""))
            .with_reply_to(pid);
        tv.handle.send_env(env).await.unwrap();
        let r = tv.promises.waiter(pid).await.unwrap().unwrap();
        assert_eq!(r, (i + 1).to_le_bytes().to_vec());
    }
}

fn turn_oks(tv: &TestVat, name: &str) -> Vec<sieveplate_store::EventRecord> {
    let recs = tv.log.records().unwrap();
    sieveplate_store::expand_turn_batches(&recs)
        .into_iter()
        .filter(|r| r.kind == "turn.ok" && r.attrs.iter().any(|(k, v)| k == "cell" && v == name))
        .collect()
}

/// audit = none: non-durable turns leave no turn.ok; the turns (and
/// their replies) are otherwise unchanged.
#[tokio::test]
async fn audit_none_writes_no_turn_ok_for_non_durable_turns() {
    let tv = TestVat::new();
    inject_audit(&tv, "fast", false, AuditLevel::None).await;
    inject_audit(&tv, "full", false, AuditLevel::Full).await;
    incs(&tv, "fast", 20).await;
    incs(&tv, "full", 5).await;
    tokio::time::sleep(AUDIT_FLUSH_DELAY * 4).await;
    assert_eq!(turn_oks(&tv, "fast").len(), 0);
    assert_eq!(turn_oks(&tv, "full").len(), 5);
}

/// audit = sampled:4: one record per 4 turns with count + digest; the
/// digest is the rolling hash of the envelope ids, and removing one
/// sampled record is detected.
#[tokio::test]
async fn audit_sampled_digest_detects_removed_record() {
    let tv = TestVat::new();
    inject_audit(&tv, "s", false, AuditLevel::Sampled(4)).await;
    incs(&tv, "s", 17).await;
    tokio::time::sleep(AUDIT_FLUSH_DELAY * 4).await;
    let recs = turn_oks(&tv, "s");
    assert_eq!(recs.len(), 4, "17 turns at sampled:4");
    assert_eq!(verify_sampled_audit(&recs, "s"), Ok(4));
    let count = |r: &sieveplate_store::EventRecord| {
        r.attrs
            .iter()
            .find(|(k, _)| k == "count")
            .unwrap()
            .1
            .clone()
    };
    assert_eq!(count(&recs[3]), "16");
    let mut gapped = recs.clone();
    gapped.remove(1);
    let err = verify_sampled_audit(&gapped, "s").unwrap_err();
    assert!(err.contains("gap"), "{err}");
}

/// durable + audit = none: durability never depends on audit — every
/// durable turn still writes its commit record (snapshot pointer), and
/// the cell restores from it.
#[tokio::test]
async fn durable_cell_with_audit_none_keeps_commit_records() {
    let tv = TestVat::new();
    inject_audit(&tv, "d", true, AuditLevel::None).await;
    incs(&tv, "d", 3).await;
    let recs = turn_oks(&tv, "d");
    assert_eq!(recs.len(), 3, "one commit record per durable turn");
    let snap = recs[2]
        .attrs
        .iter()
        .find(|(k, _)| k == "snap")
        .map(|(_, v)| v.clone())
        .expect("commit record carries the snapshot pointer");
    let bytes = sieveplate_store::get_snapshot(&tv.store, &snap)
        .unwrap()
        .expect("committed snapshot is in the store");
    assert_eq!(bytes, 3u64.to_le_bytes().to_vec(), "recovers n = 3");
}

/// A MirrorCell whose `restore` always fails (models a corrupt or
/// incompatible pre-turn snapshot), so rollback cannot undo in place.
struct NoRestoreCell(MirrorCell);

#[async_trait::async_trait]
impl Cell for NoRestoreCell {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        self.0.handle(env, ctx).await
    }
    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        self.0.snapshot()
    }
    fn restore(&mut self, _data: &[u8]) -> Result<(), CellError> {
        Err(CellError::Other("restore refused".into()))
    }
}

impl TestVat {
    async fn inject_no_restore(&self) {
        let cell: BoxedCell = Box::new(NoRestoreCell(MirrorCell {
            n: 0,
            mirror: Arc::clone(&self.mirror),
        }));
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.handle
            .ctrl(VatCtrl::Inject {
                name: "ctr".into(),
                template: "test:mirror".into(),
                cell,
                caps: CapTable::default(),
                policy: SleepPolicy {
                    after_idle_ms: None,
                    persist_on_turn: true,
                    ..Default::default()
                },
                restart: RestartPolicy::default(),
                reply: tx,
            })
            .await
            .unwrap();
        rx.await.unwrap().unwrap();
    }
}

/// Review I4 regression: when the in-place rollback fails (the restore of
/// the pre-turn snapshot errors), the cell must be respawned from its
/// last commit. The old code only logged the error and kept serving the
/// failed turn's partial changes (the mirror stayed at 2).
#[tokio::test]
async fn failed_rollback_restore_respawns_from_last_commit() {
    let tv = TestVat::new();
    tv.inject_no_restore().await;
    let pid1 = tv.promises.mint();
    tv.send("inc", pid1).await;
    assert_eq!(
        tv.promises.waiter(pid1).await.unwrap().unwrap(),
        1u64.to_le_bytes().to_vec()
    );

    // The commit of turn 2 fails at the event-log fsync; the store is
    // healthy, so the respawn can rebuild from turn 1's snapshot.
    tv.log.inject_sync_faults(1);
    let pid2 = tv.promises.mint();
    tv.send("inc", pid2).await;
    let reason = tv.promises.waiter(pid2).await.unwrap().unwrap_err();
    assert!(reason.contains("durable persistence failed"), "{reason}");
    assert_eq!(
        tv.mirror.load(Ordering::SeqCst),
        1,
        "the cell kept the failed turn's memory instead of respawning"
    );
    let st = tv.status().await;
    assert!(st.active.contains(&"ctr".to_string()));
}

/// Review I4 regression: when rollback AND respawn both fail, the cell
/// is taken out of service (asleep on its last committed snapshot)
/// instead of staying live with half-changed memory.
#[tokio::test]
async fn failed_rollback_and_respawn_puts_cell_to_sleep() {
    let tv = TestVat::new();
    tv.inject_no_restore().await;
    let pid1 = tv.promises.mint();
    tv.send("inc", pid1).await;
    tv.promises.waiter(pid1).await.unwrap().unwrap();
    // Break the store: the commit fails AND the respawn cannot read the
    // committed snapshot back.
    std::fs::remove_dir_all(&tv.store_root).unwrap();
    std::fs::write(&tv.store_root, b"not-a-dir").unwrap();
    let pid2 = tv.promises.mint();
    tv.send("inc", pid2).await;
    assert!(tv.promises.waiter(pid2).await.unwrap().is_err());
    let st = tv.status().await;
    assert!(
        !st.active.contains(&"ctr".to_string()),
        "a cell with unrolled-back memory must not stay live: {:?}",
        st.active
    );
    assert!(st.sleeping.contains(&"ctr".to_string()), "{st:?}");
    let recs = tv.log.records().unwrap();
    assert!(recs.iter().any(|r| r.kind == "cell.fault"));
}

/// Review N3: waking a cell with `audit: none` appends no `cell.wake`
/// record (it used to append one on every wake); `audit: full` still does.
#[tokio::test]
async fn audit_none_wakes_leave_no_wake_record() {
    let tv = TestVat::new();
    inject_audit(&tv, "quiet", false, AuditLevel::None).await;
    inject_audit(&tv, "loud", false, AuditLevel::Full).await;
    for name in ["quiet", "loud"] {
        let (tx, rx) = tokio::sync::oneshot::channel();
        tv.handle
            .ctrl(VatCtrl::Evict {
                name: name.into(),
                reply: tx,
            })
            .await
            .unwrap();
        rx.await.unwrap().unwrap();
    }
    incs(&tv, "quiet", 1).await;
    incs(&tv, "loud", 1).await;
    let wakes: Vec<String> = tv
        .log
        .records()
        .unwrap()
        .into_iter()
        .filter(|r| r.kind == "cell.wake")
        .flat_map(|r| {
            r.attrs
                .into_iter()
                .filter(|(k, _)| k == "cell")
                .map(|(_, v)| v)
        })
        .collect();
    assert_eq!(wakes, vec!["loud".to_string()]);
}

/// A question that reaches a vat just as it is stopped gets no answer, but
/// it must not wait for one for ever either.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn questions_to_a_vat_that_is_stopped_come_back() {
    for round in 0..400u64 {
        let tv = Arc::new(TestVat::new());
        let mut asking = tokio::task::JoinSet::new();
        for _ in 0..8 {
            let tv = tv.clone();
            asking.spawn(async move { while tv.handle.export_posts(vec![]).await.is_ok() {} });
        }
        tokio::time::sleep(std::time::Duration::from_micros(round % 7 * 100)).await;
        tv.handle.abort();
        let all = async { while asking.join_next().await.is_some() {} };
        tokio::time::timeout(std::time::Duration::from_secs(10), all)
            .await
            .unwrap_or_else(|_| panic!("round {round}: still waiting for a vat that is gone"));
    }
}

// ---------------------------------------------------------------------
// A failed disk write is reported, never hidden (audit of 26 Dec 2026).
// ---------------------------------------------------------------------

impl TestVat {
    /// Send `kind` to a cell and wait for the answer or the failure.
    async fn ask(&self, cell: &str, kind: &str, payload: Vec<u8>) -> Result<Vec<u8>, String> {
        let pid = self.promises.mint();
        let env = Envelope::new(Port::new("h", "v", cell), kind, payload)
            .with_from(Port::new("h", "", ""))
            .with_reply_to(pid);
        let answer = self.promises.waiter(pid);
        self.handle.send_env(env).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), answer)
            .await
            .expect("neither an answer nor a failure came back")
            .unwrap()
    }

    async fn snapshot_hash(&self, cell: &str) -> String {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.handle
            .ctrl(VatCtrl::Snapshot {
                name: cell.into(),
                reply: tx,
            })
            .await
            .unwrap();
        rx.await.unwrap().unwrap()
    }

    fn batch_cell(&self, name: &str) -> InjectCell {
        InjectCell {
            name: name.into(),
            template: "test:mirror".into(),
            cell: Box::new(MirrorCell {
                n: 0,
                mirror: Arc::clone(&self.mirror),
            }),
            caps: CapTable::default(),
            policy: SleepPolicy::default(),
            restart: RestartPolicy::default(),
            spec: String::new(),
        }
    }

    async fn create_many(&self, names: &[&str]) -> Vec<Result<(), CellError>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.handle
            .ctrl(VatCtrl::CreateMany {
                cells: names.iter().map(|n| self.batch_cell(n)).collect(),
                reply: tx,
            })
            .await
            .unwrap();
        rx.await.unwrap()
    }

    async fn destroy_many(&self, names: &[&str]) -> Vec<Result<(), CellError>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.handle
            .ctrl(VatCtrl::DestroyMany {
                names: names.iter().map(|n| n.to_string()).collect(),
                reply: tx,
            })
            .await
            .unwrap();
        rx.await.unwrap()
    }
}

/// `ctr` at 1 is the rollback point, `ctr` at 2 the work, tx `t1` prepared.
async fn prepared_vat() -> TestVat {
    let tv = TestVat::new();
    tv.inject().await;
    tv.ask("ctr", "inc", vec![]).await.unwrap();
    let base = tv.snapshot_hash("ctr").await;
    tv.ask("ctr", "inc", vec![]).await.unwrap();
    let ok = tv
        .ask(
            "ctr",
            Envelope::KIND_TX_PREPARE,
            format!("t1\n{base}").into_bytes(),
        )
        .await
        .unwrap();
    assert_eq!(ok, b"ok");
    tv
}

/// An undo that fails for a moment is still owed: the retry does it, and
/// does not answer "ok" for work it never undid.
#[tokio::test]
async fn abort_retried_after_a_failed_undo_undoes_the_work() {
    let tv = prepared_vat().await;
    let away = tv.break_store();
    let first = tv.ask("ctr", Envelope::KIND_TX_ABORT, b"t1".to_vec()).await;
    assert!(first.unwrap_err().contains("tx undo failed"));

    tv.heal(away);
    let retry = tv.ask("ctr", Envelope::KIND_TX_ABORT, b"t1".to_vec()).await;
    assert_eq!(retry.unwrap(), b"ok");
    assert_eq!(tv.mirror.load(Ordering::SeqCst), 1, "the work is undone");
}

/// The undo is not on disk while its log record is not: no retry says "ok".
#[tokio::test]
async fn abort_never_answers_ok_when_its_record_cannot_be_saved() {
    let tv = prepared_vat().await;
    tv.log.inject_sync_faults(1);
    for _ in 0..2 {
        let r = tv.ask("ctr", Envelope::KIND_TX_ABORT, b"t1".to_vec()).await;
        assert!(r.is_err(), "answered {r:?} without a saved undo");
    }
}

/// A refused control message fails its caller at once, naming the reason
/// (it used to carry an id nobody waited for, so the caller timed out).
#[tokio::test]
async fn a_refused_prepare_fails_its_caller() {
    let tv = TestVat::new();
    let r = tv
        .ask("ghost", Envelope::KIND_TX_PREPARE, b"t1\nx".to_vec())
        .await;
    assert!(r.unwrap_err().contains("unknown cell 'ghost'"));
}

/// Cells of a batch whose record cannot be saved are not created.
#[tokio::test]
async fn batch_create_that_cannot_be_logged_creates_nothing() {
    for fault in [EventLog::inject_write_faults, EventLog::inject_sync_faults] {
        let tv = TestVat::new();
        fault(&tv.log, 1);
        let res = tv.create_many(&["a", "b"]).await;
        assert!(res.iter().all(|r| r.is_err()), "{res:?}");
        let st = tv.status().await;
        assert!(st.active.is_empty() && st.sleeping.is_empty(), "{st:?}");
        // The log has failed for good; the next batch is refused as well.
        assert!(tv.create_many(&["c"]).await[0].is_err());
    }
}

/// Cells of a batch whose removal cannot be saved stay, and say so.
#[tokio::test]
async fn batch_destroy_that_cannot_be_logged_keeps_the_cells() {
    for fault in [EventLog::inject_write_faults, EventLog::inject_sync_faults] {
        let tv = TestVat::new();
        assert!(tv.create_many(&["a", "b"]).await.iter().all(|r| r.is_ok()));
        fault(&tv.log, 1);
        let res = tv.destroy_many(&["a", "ghost", "b"]).await;
        assert!(matches!(res[0], Err(CellError::Store(_))), "{res:?}");
        assert!(matches!(res[1], Err(CellError::NotFound(_))), "{res:?}");
        assert!(matches!(res[2], Err(CellError::Store(_))), "{res:?}");
        assert_eq!(tv.status().await.active.len(), 2);
    }
}

/// A batch that names a cell twice still destroys it once.
#[tokio::test]
async fn batch_destroy_reports_a_repeated_name_as_missing() {
    let tv = TestVat::new();
    tv.create_many(&["a"]).await;
    let res = tv.destroy_many(&["a", "a"]).await;
    assert!(res[0].is_ok());
    assert!(matches!(res[1], Err(CellError::NotFound(_))), "{res:?}");
    assert!(tv.status().await.active.is_empty());
}

impl TestVat {
    /// Make the store unreadable; the returned path is for [`Self::heal`].
    fn break_store(&self) -> PathBuf {
        let away = self.dir.join("store-away");
        std::fs::rename(&self.store_root, &away).unwrap();
        std::fs::write(&self.store_root, b"not-a-dir").unwrap();
        away
    }

    fn heal(&self, away: PathBuf) {
        std::fs::remove_file(&self.store_root).unwrap();
        std::fs::rename(away, &self.store_root).unwrap();
    }
}

/// A sleeping cell whose state cannot be read right now stays asleep; it
/// used to be dropped from the vat, unknown until the next restart.
#[tokio::test]
async fn a_failed_wake_does_not_lose_the_cell() {
    let tv = TestVat::new();
    for name in ["a", "b"] {
        tv.inject_named(name, None).await.await.unwrap().unwrap();
        tv.ask(name, "inc", vec![]).await.unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let evict = VatCtrl::Evict {
            name: name.into(),
            reply: tx,
        };
        tv.handle.ctrl(evict).await.unwrap();
        rx.await.unwrap().unwrap();
    }
    let wake_both = || async {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let names = vec!["a".to_string(), "b".to_string()];
        tv.handle
            .ctrl(VatCtrl::WakeMany { names, reply: tx })
            .await
            .unwrap();
        rx.await.unwrap()
    };

    let away = tv.break_store();
    let e = tv.ask("a", "inc", vec![]).await.unwrap_err();
    assert!(e.contains("wake failed"), "{e}");
    assert!(wake_both().await.iter().all(|r| r.is_err()));
    assert_eq!(tv.status().await.sleeping.len(), 2);

    tv.heal(away);
    assert!(wake_both().await.iter().all(|r| r.is_ok()));
    for name in ["a", "b"] {
        let n = tv.ask(name, "inc", vec![]).await.unwrap();
        assert_eq!(n, 2u64.to_le_bytes());
    }
}

/// Messages to many sleeping cells: their states are read side by side, the
/// turns still run in order, and one that cannot be read harms no other.
#[tokio::test]
async fn sleeping_cells_of_a_batch_are_woken_together() {
    /// Counts how many cells are being built at the same time.
    struct SlowFactory(Arc<AtomicU64>, Arc<AtomicU64>, Arc<AtomicU64>);
    impl CellFactory for SlowFactory {
        fn build(&self) -> Result<BoxedCell, CellError> {
            let now = self.1.fetch_add(1, Ordering::SeqCst) + 1;
            self.2.fetch_max(now, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(5));
            self.1.fetch_sub(1, Ordering::SeqCst);
            MirrorFactory(Arc::clone(&self.0)).build()
        }
        fn descriptor(&self) -> String {
            "slow/v1".into()
        }
    }
    let tv = TestVat::new();
    let most = Arc::new(AtomicU64::new(0));
    let names: Vec<String> = (0..60).map(|i| format!("c{i}")).collect();
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    tv.create_many(&refs).await;
    let evict = |names: Vec<String>| async {
        let (tx, rx) = tokio::sync::oneshot::channel();
        tv.handle
            .ctrl(VatCtrl::EvictMany { names, reply: tx })
            .await
            .unwrap();
        rx.await.unwrap()
    };
    assert!(evict(names.clone()).await.iter().all(|r| r.is_ok()));
    tv.registry.register(
        "test:mirror",
        Arc::new(SlowFactory(
            Arc::clone(&tv.mirror),
            Arc::new(AtomicU64::new(0)),
            Arc::clone(&most),
        )),
    );
    // Two messages each; the mailbox (64) fills before the vat gets to run.
    let mut answers = Vec::new();
    for want in 1..=2u64 {
        for name in &names {
            let pid = tv.promises.mint();
            let env = Envelope::new(Port::new("h", "v", name), "inc", vec![])
                .with_from(Port::new("h", "", ""))
                .with_reply_to(pid);
            answers.push((want, tv.promises.waiter(pid)));
            tv.handle.send_env(env).await.unwrap();
        }
    }
    for (want, answer) in answers {
        assert_eq!(answer.await.unwrap().unwrap(), want.to_le_bytes());
    }
    let most = most.load(Ordering::SeqCst);
    assert!(most >= 8, "at most {most} states were read at a time");
    assert_eq!(tv.status().await.active.len(), 60);
}

/// A map that held many entries gives their room back once they are gone,
/// and one whose entries come and go keeps its size.
#[test]
fn a_map_that_has_emptied_shrinks() {
    let mut m: FastMap<u64, [u64; 23]> = FastMap::default();
    // As full as a map of its size gets: no room is left when all are gone.
    let n = 114_688;
    m.extend((0..n).map(|i| (i, [i; 23])));
    let mut most = m.len();
    for i in 0..n {
        assert_eq!(m.remove(&i), Some([i; 23]));
        super::sleep::shrink_if_empty(&mut m, &mut most);
        assert!(most <= (8 * m.len()).max(4 * KEEP_ROOM));
        if i < n / 2 {
            assert_eq!(most, n as usize, "too early");
        }
    }
    // What it has room for now that nothing is left over from before.
    m.shrink_to(most);
    assert!(m.capacity() <= 4 * KEEP_ROOM, "room for {}", m.capacity());
}

/// A cell with 100 KB of state that hands it over whole: "set" changes one
/// byte of it, "bad" changes one and fails.
struct BigCell(Vec<u8>);

#[async_trait::async_trait]
impl Cell for BigCell {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        if let [at, value] = env.payload[..] {
            self.0[usize::from(at) * 390] = value;
        }
        if env.kind == "bad" {
            return Err(CellError::Poison);
        }
        ctx.set_reply(self.0.clone());
        Ok(())
    }
    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        Ok(self.0.clone())
    }
    fn restore(&mut self, data: &[u8]) -> Result<(), CellError> {
        self.0 = data.to_vec();
        Ok(())
    }
}

struct BigFactory;
impl CellFactory for BigFactory {
    fn build(&self) -> Result<BoxedCell, CellError> {
        let state = (0..100_000u32).map(|i| (i * 7 / 5) as u8).collect();
        Ok(Box::new(BigCell(state)))
    }
    fn descriptor(&self) -> String {
        "big/v1".into()
    }
}

/// A durable turn of a cell with whole-state saves writes what it changed,
/// not the state; what is saved is right through failures, sleep and wake.
#[tokio::test]
async fn a_whole_state_cell_saves_only_the_chunks_it_changed() {
    let tv = TestVat::new();
    tv.registry.register("test:big", Arc::new(BigFactory));
    let (tx, rx) = tokio::sync::oneshot::channel();
    let inject = VatCtrl::Inject {
        name: "big".into(),
        template: "test:big".into(),
        cell: BigFactory.build().unwrap(),
        caps: CapTable::default(),
        policy: SleepPolicy {
            persist_on_turn: true,
            ..Default::default()
        },
        restart: RestartPolicy {
            max_restarts: 1000,
            ..Default::default()
        },
        reply: tx,
    };
    tv.handle.ctrl(inject).await.unwrap();
    rx.await.unwrap().unwrap();
    let written = || tv.store.stats().unwrap().bytes;
    let saved = || {
        let recs = tv.log.records().unwrap();
        let last = recs.iter().rev().find(|r| r.kind == "turn.ok").unwrap();
        let snap = last.attrs.iter().find(|(k, _)| k == "snap").unwrap();
        sieveplate_store::get_snapshot(&tv.store, &snap.1)
            .unwrap()
            .unwrap()
    };
    let evict = || async {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let name = "big".into();
        let evict = VatCtrl::Evict { name, reply: tx };
        tv.handle.ctrl(evict).await.unwrap();
        rx.await.unwrap().unwrap()
    };
    tv.ask("big", "set", vec![0, 1]).await.unwrap();
    for i in 1..20u8 {
        let before = written();
        let state = tv.ask("big", "set", vec![i, i + 100]).await.unwrap();
        assert_eq!(saved(), state);
        assert_eq!(state[usize::from(i) * 390], i + 100);
        let new = written() - before;
        assert!(new < 12_000, "{new} bytes written for one changed byte");
        if i % 4 == 0 {
            tv.ask("big", "bad", vec![200, 1]).await.unwrap_err();
        }
        if i % 5 == 0 {
            // Nothing left to write when it goes to sleep.
            let before = written();
            let hash = evict().await;
            assert_eq!(written(), before);
            let asleep = sieveplate_store::get_snapshot(&tv.store, &hash);
            assert_eq!(asleep.unwrap().unwrap(), state);
        }
    }
}
