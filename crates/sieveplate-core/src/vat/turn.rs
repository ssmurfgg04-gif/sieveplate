//! The vat's transactional turn: run, stage, group-commit and roll back turns (split out of `vat.rs`, review N6).

use super::*;
use sieveplate_store::StoredChunks;

impl Vat {
    // -----------------------------------------------------------------
    // The transactional turn
    // -----------------------------------------------------------------
    /// Run a batch of envelopes. Handler turns run one after another as
    /// before; persist_on_turn turns are staged and group-committed: one
    /// store flush + one `turn.ok` log flush for all of them, and only then
    /// are their replies / outbox sends released and their dedup keys
    /// marked seen. Protocol envelopes (ping, tx, replica, control) first
    /// commit everything staged so far, then run unchanged.
    /// Deadline path: queue the audit fsync on the log's coordinator thread
    /// and return at once (audit records only; nothing waits on them).
    /// Append buffered audit-only entries as packed `turn_batch` records
    /// (one per `AUDIT_RECORD_MAX_ENTRIES` entries). Append failures lose
    /// that chunk's audit (deliveries already escaped; same policy as the
    /// previous per-turn append) but are metered and logged, never silent.
    pub(super) fn drain_audit_pending(&mut self) {
        if self.audit.is_empty() {
            return;
        }
        let mut ok_batches = 0u64;
        let mut ok_records = 0u64;
        for (packed, n) in self.audit.take_chunks() {
            let attrs = vec![
                ("vat".into(), self.name.clone()),
                ("n".into(), n.to_string()),
                ("turns".into(), packed),
            ];
            if let Err(e) = self.log.append(sieveplate_store::TURN_BATCH_KIND, attrs) {
                self.metrics.count("log_flush_failed");
                self.metrics.count("audit_turn_batch_dropped");
                tracing::error!(
                    entries = n,
                    error = %e,
                    "turn_batch append failed (audit records lost; turns already delivered, state not persisted by policy)"
                );
            } else {
                ok_batches += 1;
                ok_records += n as u64;
            }
        }
        if ok_batches > 0 {
            self.metrics.bump("audit_turn_batches", ok_batches);
            self.metrics.bump("audit_turn_records_batched", ok_records);
        }
    }

    pub(super) fn flush_audit_async(&mut self) {
        self.audit_flush_at = None;
        self.drain_audit_pending();
        #[cfg(test)]
        test_hooks::with(Arc::as_ptr(&self.store) as usize, |h| h.audit_flushes += 1);
        if let Err(e) = self.log.flush_async() {
            self.metrics.count("log_flush_failed");
            tracing::error!(error = %e, "turn.ok async flush could not be queued");
        }
    }

    /// Fsync pending audit-only `turn.ok` records synchronously (shutdown).
    pub(super) fn flush_audit(&mut self) {
        self.audit_flush_at = None;
        self.drain_audit_pending();
        #[cfg(test)]
        test_hooks::with(Arc::as_ptr(&self.store) as usize, |h| h.audit_flushes += 1);
        if let Err(e) = self.log.flush() {
            self.metrics.count("log_flush_failed");
            tracing::error!(
                error = %e,
                "turn.ok flush failed (audit record may not be durable; turns already delivered, state not persisted by policy)"
            );
        }
    }

    /// Runs and empties `batch` (the caller keeps the buffer).
    pub(super) async fn process_batch(&mut self, batch: &mut Vec<Envelope>) {
        let mut tb = std::mem::take(&mut self.tb_spare);
        // Sleeping cells are woken together, if there is a reason to look
        // for them: the batch before this one, or a turn of this one, had to
        // wake a cell. Cells that are awake pay nothing for it.
        let mut looked = std::mem::take(&mut self.woke);
        if looked {
            self.wake_ahead(batch).await;
        }
        let mut left = batch.drain(..);
        while let Some(env) = left.next() {
            if is_special(&env) {
                self.commit_group(&mut tb, false).await;
                self.special_turn(env).await;
            } else {
                self.run_turn(env, &mut tb).await;
            }
            if self.woke && !looked {
                looked = true;
                self.wake_ahead(left.as_slice()).await;
            }
        }
        drop(left);
        // Same-vat sends released by the turns above (and by earlier
        // batches), in release order, bounded per batch. A durable turn's
        // sends are only released after its group commit, so commit before
        // draining whenever something is staged.
        let mut local_turns = 0;
        loop {
            if self.local.is_empty() {
                self.commit_group(&mut tb, false).await;
                if self.local.is_empty() {
                    break;
                }
            }
            if local_turns >= MAX_LOCAL_TURNS {
                break;
            }
            let Some(env) = self.local.pop_front() else {
                continue;
            };
            local_turns += 1;
            if local_turns % REMOTE_FLUSH_AT == 0 {
                self.flush_remote().await;
            }
            self.run_turn(env, &mut tb).await;
        }
        self.commit_group(&mut tb, true).await;
        if tb.audit_dirty && self.audit_flush_at.is_none() {
            // Audit-only records of persist_on_turn = false turns (already
            // delivered by policy): flushed lazily, see AUDIT_FLUSH_DELAY.
            self.audit_flush_at = Some(Instant::now() + AUDIT_FLUSH_DELAY);
        }
        let mut touched = std::mem::take(&mut tb.touched);
        let mut seen_cells = std::mem::take(&mut self.touched_seen);
        seen_cells.clear();
        let single = touched.len() == 1;
        for cname in touched.drain(..) {
            // (A one-turn batch, the cross-vat common case, touched one
            // cell: no dedup set needed.)
            if !single && !seen_cells.insert(cname.clone()) {
                continue;
            }
            // Fast path, ONE lookup: no restart due — arm the idle deadline
            // (`schedule`) and check whether the cell is already idle past
            // its policy (`maybe_evict`), exactly as the slow path does.
            let fast = match self.entries.get_mut(cname.as_str()) {
                Some(VatEntry::Live(e)) if e.fail_count <= e.max_restarts => {
                    let mut due = false;
                    if let Some(idle) = e.policy.idle_policy() {
                        if e.sched.is_none() {
                            let d = e.last_activity + idle.after;
                            e.sched = Some(d);
                            self.deadlines.push(Reverse((d, cname.to_string())));
                        }
                        due = e.last_activity.elapsed() >= idle.after;
                    }
                    Some(due)
                }
                _ => None,
            };
            match fast {
                Some(false) => {}
                Some(true) => {
                    let _ = self.passivate(&[cname.to_string()]).await;
                }
                None => {
                    // Supervisor: exponential backoff restart on repeated
                    // failures.
                    let restart = entry_restart(&mut self.entries, &cname);
                    if restart.exceeded {
                        self.metrics.count("supervisor_restarts");
                        let _ = self.respawn(&cname).await;
                    }
                    self.schedule(&cname);
                    // Scale-to-zero if idle past policy.
                    self.maybe_evict(&cname).await;
                }
            }
        }
        seen_cells.clear();
        self.touched_seen = seen_cells;
        // Hand the (now empty) buffers back for the next batch.
        tb.touched = touched;
        tb.pending.clear();
        tb.dedup.clear();
        tb.audit_dirty = false;
        self.tb_spare = tb;
        // Last: wake the receivers of this batch's cross-vat sends right
        // before the vat yields (see `remote_out`).
        self.flush_remote().await;
    }

    /// Release the deferred cross-vat sends, in the order their turns
    /// committed them. Same outcome per item as the immediate path in
    /// `publish_and_deliver` (these are non-durable sends: a rejected one
    /// is dropped, at-most-once).
    pub(super) async fn flush_remote(&mut self) {
        if self.remote_out.is_empty() {
            return;
        }
        let mut out = std::mem::take(&mut self.remote_out);
        for item in out.drain(..) {
            let res = match self.fabric.deliver_now(item) {
                None => Ok(()),
                Some(item) => self.fabric.deliver(item).await,
            };
            match res {
                Ok(()) => self.metrics.inc(crate::metrics::Ctr::OutboxDelivered, 1),
                Err(e) => {
                    tracing::warn!(error = %e, "outbox delivery failed");
                    self.metrics.count("outbox_dropped");
                }
            }
        }
        // Keep the capacity for the next batch, unless something queued
        // more while we awaited (cannot happen today: only turns push).
        if self.remote_out.is_empty() {
            self.remote_out = out;
        }
    }

    pub(super) async fn special_turn(&mut self, env: Envelope) {
        // Anything a special turn delivers goes out after the sends of the
        // turns before it, as when those were delivered mid-turn.
        self.flush_remote().await;
        // Fabric-level control envelopes never reach cells — they are
        // resolved by the router on receipt. Dropping them here breaks any
        // fault-feedback loop by construction.
        if env.kind == Envelope::KIND_REPLY
            || env.kind == Envelope::KIND_FAULT
            || env.kind == Envelope::KIND_ACK
        {
            tracing::debug!(kind = %env.kind, cell = %env.to.cell, "control envelope consumed at vat boundary");
            return;
        }
        // Kernel-level wake probe: wake the cell (restore if sleeping) and
        // reply without invoking the handler.
        if env.kind == Envelope::KIND_PING {
            self.handle_ping(env).await;
            return;
        }
        // Replication shipping: host-level service, no cell involved.
        if env.kind == Envelope::KIND_REPLICA_PUT {
            self.handle_replica_put(env).await;
            return;
        }
        // Two-phase-commit participant protocol: the vat — not the cell —
        // holds rollback points and applies the coordinator's decision.
        self.handle_tx(env).await;
    }

    pub(super) async fn run_turn(&mut self, env: Envelope, tb: &mut TurnBatch) {
        let from_post = match self.judge_post(&env) {
            None => false,
            Some(Verdict::Apply) => true,
            Some(Verdict::Repeat) => {
                self.metrics
                    .inc(crate::metrics::Ctr::DuplicateDeliveryDropped, 1);
                self.post_done(&env);
                return;
            }
            Some(Verdict::Early) => {
                self.post_done(&env);
                return;
            }
        };
        if let Some(k) = env.dedup.as_ref().filter(|_| !from_post) {
            let done = self.seen.contains(k);
            if done || tb.dedup.contains(k) {
                // Second delivery of a send we already applied (relay
                // redelivery after a crash between apply and delivery mark).
                self.metrics
                    .inc(crate::metrics::Ctr::DuplicateDeliveryDropped, 1);
                if done {
                    // The mark or the receipt got lost: write it again.
                    self.settle_send(&env);
                }
                return;
            }
        }
        let started = Instant::now();
        let cname = env.to.cell.clone();

        // Wake-from-store path (sleeping actor).
        match self.wake_if_sleeping(&cname) {
            Ok(WakeOutcome::Woke) => {
                self.metrics
                    .record_us("wake_us", started.elapsed().as_micros() as u64);
                if self.wake_audited(&cname) {
                    let _ = self.log.append(
                        "cell.wake",
                        vec![
                            ("cell".into(), cname.to_string()),
                            ("us".into(), started.elapsed().as_micros().to_string()),
                        ],
                    );
                }
            }
            Ok(WakeOutcome::AlreadyLive) => {}
            Ok(WakeOutcome::Unknown) => {
                let later = env.dedup.is_some()
                    && self
                        .relay
                        .as_ref()
                        .is_some_and(|r| r.try_again(&env, Unsettled::NoCell));
                if !later {
                    self.signal_failure(&env, format!("unknown cell '{cname}'"));
                    self.settle_send(&env);
                }
                return;
            }
            Err(e) => {
                tracing::warn!(cell = %cname, error = %e, "wake failed");
                self.signal_failure(&env, format!("wake failed: {e}"));
                return;
            }
        }
        if tb.touched.last() != Some(&cname) {
            tb.touched.push(cname.clone());
        }

        // Reused across turns (cleared before it goes back): sends collect
        // here and, on commit, become the delivery set in place.
        let mut outbox: Vec<Envelope> = std::mem::take(&mut self.turn_outbox);
        let mut reply: Option<Vec<u8>> = None;

        let self_port = Port {
            host: Name::new(&self.host),
            vat: Name::new(&self.name),
            cell: cname.clone(),
        };
        // ONE entry lookup for the rollback point and the handler.
        let (rollback_point, persist_on_turn, audit, outcome) = {
            let entry = match self.entries.get_mut(cname.as_str()) {
                Some(VatEntry::Live(e)) => e,
                _ => unreachable!("live entry invariant"),
            };
            // Rollback point: a full pre-turn snapshot, or — for cells with
            // incremental state — change tracking from the current state (no
            // whole-state serialization on the turn path). The policy is
            // read once here: the handler cannot change it.
            let (persist_on_turn, audit) = (entry.policy.persist_on_turn, entry.policy.audit);
            let rp = if entry.cell.delta_begin() {
                RollbackPoint::Tracked
            } else {
                let snap = entry.cell.snapshot();
                if let Ok(b) = &snap {
                    self.metrics
                        .inc(crate::metrics::Ctr::StateBytesSerialized, b.len() as u64);
                }
                RollbackPoint::Full(snap)
            };
            let CellEntry { cell, caps, .. } = &mut *entry;
            let mut ctx = TurnCtx {
                outbox: &mut outbox,
                reply: &mut reply,
                caps,
                fabric: &self.fabric,
                promises: &self.promises,
                self_port: &self_port,
            };
            // Run the handler; panics are caught and become rollbacks.
            let fut = cell.handle(&env, &mut ctx);
            let outcome = AssertUnwindSafe(fut).catch_unwind().await;
            (rp, persist_on_turn, audit, outcome)
        };

        // One clock read for the turn's duration and the cell's activity
        // stamp (clock reads were ~8% of a turn).
        let ended = Instant::now();
        let elapsed_us = ended.duration_since(started).as_micros() as u64;

        // Cluster cells: what goes to other cells waits in the cell's post.
        let mut posted: Vec<Envelope> = Vec::new();
        if let (Some(post), Ok(Ok(()))) = (self.posts.get(cname.as_str()), &outcome) {
            if outbox.iter().any(Post::takes) {
                let all = std::mem::take(&mut outbox);
                (posted, outbox) = all.into_iter().partition(Post::takes);
                if post.unsettled() + posted.len() > crate::post::MAX_UNSETTLED {
                    let why = format!(
                        "cell '{cname}' has {} undelivered messages: no more until some arrive",
                        post.unsettled()
                    );
                    self.rollback(&cname, &env, &rollback_point, why, elapsed_us)
                        .await;
                    // (A message from a post stays there and comes again.)
                    if from_post {
                        self.post_done(&env);
                    } else {
                        self.refused(&env);
                    }
                    return;
                }
            }
        }

        match outcome {
            Ok(Ok(())) => {
                // Build the delivery set in place: the auto-reply first,
                // then every outbox send, sender stamped.
                let mut durable = outbox;
                // (The reply, inserted below, takes place 0.)
                let first = u32::from(env.reply_to.is_some());
                for (i, o) in durable.iter_mut().enumerate() {
                    if o.from.is_none() {
                        o.from = Some(self_port.clone());
                    }
                    if persist_on_turn && o.dedup.is_none() {
                        // `stage_turn` gives this turn the next `oseq`.
                        o.dedup = Some(SendOrigin::key(
                            &self.host,
                            &self.name,
                            self.boot_nonce,
                            self.outbox_seq + 1,
                            first + i as u32,
                        ));
                    }
                }
                if let Some(pid) = env.reply_to {
                    durable.insert(
                        0,
                        Envelope {
                            id: pid,
                            from: Some(self_port.clone()),
                            to: env
                                .from
                                .clone()
                                .unwrap_or_else(|| Port::new(&self.host, &self.name, "")),
                            reply_to: None,
                            depends_on: None,
                            kind: Name::const_new(Envelope::KIND_REPLY),
                            payload: reply.take().unwrap_or_default(),
                            ttl: crate::MAX_HOPS,
                            dedup: None,
                        },
                    );
                }
                if persist_on_turn {
                    // COMMIT BOUNDARY (the fix for ack-before-durability):
                    // everything durable happens BEFORE any delivery.
                    // Ordering: cell snapshot → CAS put_deferred → outbox
                    // object (reply + sends) → [group] store.flush() (fsync
                    // snapshot bytes) → event-log append("turn.ok", carrying
                    // the outbox hash) + log.flush() — and only then do the
                    // reply / outbox messages leave the vat. A caller that
                    // has seen a reply therefore knows the turn is durable,
                    // and a crash between commit and delivery loses
                    // nothing: the relay redelivers from the log.
                    //
                    // Failure semantics (deliberate choice): any error in
                    // the commit fails the turn as *failed-but-durable-
                    // state-persisted*. Memory rolls back to the pre-turn
                    // snapshot, no reply / outbox message is ever sent, and
                    // the caller's promise fails, so no effect of the turn
                    // escapes and a retry re-runs the handler exactly-once.
                    // If the CAS snapshot was already flushed when a later
                    // step (typically the log flush) failed, `last_snapshot`
                    // is deliberately NOT advanced: the flushed object is an
                    // unreferenced orphan that GC reaps, and no restore path
                    // (stub / respawn / wake) can ever observe it.
                    // Incremental state: capture this turn's redo/undo.
                    let (rollback_point, redo) = match rollback_point {
                        RollbackPoint::Tracked => {
                            match self.entries.get_mut(cname.as_str()).and_then(|e| match e {
                                VatEntry::Live(e) => e.cell.take_delta(),
                                VatEntry::Stub(_) => None,
                            }) {
                                Some(Ok(d)) => (RollbackPoint::Undo(d.undo), (Some(d.redo), true)),
                                // Change set unavailable: commit a FULL
                                // snapshot of current memory as a new chain
                                // base, so the commit always matches memory.
                                Some(Err(e)) => {
                                    tracing::warn!(cell = %cname, error = %e, "take_delta failed; full snapshot");
                                    self.metrics.count("delta_fallback_full");
                                    (RollbackPoint::Lost, (None, true))
                                }
                                None => (RollbackPoint::Lost, (None, true)),
                            }
                        }
                        other => (other, (None, false)),
                    };
                    let (redo, rebase) = redo;
                    // From here to the commit, other vats' commits may wait
                    // for this one. (Only now: turns that save nothing must
                    // not take a lock that all vats share.)
                    if tb.active.is_none() {
                        tb.active = Some(self.committer.active(&self.log));
                    }
                    let staged = self.stage_turn(
                        &cname,
                        env.kind.to_string(),
                        elapsed_us,
                        &durable,
                        env.dedup.as_deref(),
                        redo,
                        rebase,
                        match &rollback_point {
                            RollbackPoint::Full(Ok(before)) => Some(before),
                            _ => None,
                        },
                    );
                    match staged {
                        Err(e) => {
                            self.metrics.count("turn_commit_failed");
                            self.rollback(
                                &cname,
                                &env,
                                &rollback_point,
                                format!("durable persistence failed: {e}"),
                                elapsed_us,
                            )
                            .await;
                            if from_post {
                                self.post_done(&env);
                            } else {
                                self.not_saved(&env);
                            }
                        }
                        Ok((snap, oseq, attrs, prev_chain)) => {
                            // (Put back if the commit fails.)
                            let read = self.read_post(&env);
                            if let Some(k) = env.dedup.as_ref().filter(|_| read.is_none()) {
                                tb.dedup.insert(k.clone());
                            }
                            tb.pending.push(PendingTurn {
                                cname,
                                env,
                                rollback_point,
                                prev_chain,
                                durable,
                                posted,
                                read,
                                snap,
                                oseq,
                                attrs,
                                elapsed_us,
                            });
                        }
                    }
                } else {
                    // No per-turn durability claim was made for this cell's
                    // state (persist_on_turn = false is an explicit opt-out,
                    // including from the per-turn fsync). Deliver first;
                    // the audit record afterwards is fire-and-forget (its
                    // flush is batched). A failed delivery is dropped
                    // (at-most-once boundary).
                    let read = self.read_post(&env);
                    self.post(&cname, &env, posted);
                    if read.is_some() {
                        self.post_done(&env);
                    }
                    self.publish_and_deliver(&cname, &mut durable, None, None, elapsed_us, ended)
                        .await;
                    durable.clear();
                    self.turn_outbox = durable;
                    // Deliveries have already escaped, so a failed audit
                    // write can neither be rolled back nor retried here —
                    // but it must not be silently ignored either.
                    // Buffer instead of appending one log record per turn:
                    // packed in place now, drained as `turn_batch` records
                    // on the lazy audit flush (see AUDIT_FLUSH_DELAY). The
                    // push cannot fail; append errors surface at drain time.
                    let attrs: Option<Vec<(String, String)>> = match audit {
                        AuditLevel::Full => {
                            self.audit.push_full(&cname, &env.kind, elapsed_us);
                            tb.audit_dirty = true;
                            None
                        }
                        AuditLevel::None => None,
                        AuditLevel::Sampled(n) => {
                            let st = match self.audit_digests.get_mut(cname.as_str()) {
                                Some(st) => st,
                                None => self.audit_digests.entry(cname.to_string()).or_default(),
                            };
                            st.0 += 1;
                            st.1 = audit_digest_step(&st.1, env.id);
                            if st.0 % u64::from(n.max(1)) == 0 {
                                Some(vec![
                                    ("cell".into(), cname.to_string()),
                                    ("msg".into(), env.kind.to_string()),
                                    ("us".into(), elapsed_us.to_string()),
                                    ("sampled".into(), n.to_string()),
                                    ("count".into(), st.0.to_string()),
                                    ("digest".into(), bytes_to_hex(&st.1)),
                                ])
                            } else {
                                None
                            }
                        }
                    };
                    if let Some(a) = attrs {
                        self.audit
                            .push(a.iter().map(|(k, v)| (k.as_str(), v.as_str())));
                        tb.audit_dirty = true;
                    } else if audit != AuditLevel::None {
                        tb.audit_dirty = true;
                    }
                    if self.audit.len() >= AUDIT_PENDING_DRAIN_AT {
                        self.drain_audit_pending();
                    }
                    if let Some(k) = env.dedup.as_ref().filter(|_| read.is_none()) {
                        self.mark_seen(k);
                        self.settle_send(&env);
                    }
                }
            }
            Ok(Err(e)) => {
                // The failed turn's sends never leave: discard them.
                outbox.clear();
                self.turn_outbox = outbox;
                self.rollback(&cname, &env, &rollback_point, e.to_string(), elapsed_us)
                    .await;
                self.refused(&env);
            }
            Err(panic) => {
                outbox.clear();
                self.turn_outbox = outbox;
                let msg = panic_message(panic);
                self.rollback(&cname, &env, &rollback_point, msg, elapsed_us)
                    .await;
                self.refused(&env);
            }
        }
    }

    /// Stage a persist_on_turn turn: snapshot the cell and write it into the
    /// CAS (deferred), and write the turn's durable delivery set (auto-reply
    /// plus sends) as a second deferred CAS object. Returns the `turn.ok`
    /// attributes — carrying the outbox hash and the per-vat sequence — for
    /// the group commit. Nothing here is durable or visible yet.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn stage_turn(
        &mut self,
        cname: &str,
        kind: String,
        elapsed_us: u64,
        durable: &[Envelope],
        dedup_key: Option<&str>,
        redo: Option<Vec<u8>>,
        rebase: bool,
        before: Option<&Vec<u8>>,
    ) -> Result<StagedTurn, CellError> {
        let prev_chain = self
            .live_entry(cname)
            .ok_or_else(|| CellError::NotFound(cname.to_string()))?
            .chain
            .clone();
        // Delta link when the cell tracks its changes and the chain is
        // within budget; otherwise a full checkpoint (as before).
        let link = match (&redo, prev_chain.as_deref()) {
            // Read-only / no-op turn: the state is unchanged, so the turn
            // commits the current chain head again (no new object at all).
            (Some(redo), Some(Saved::Delta(c))) if redo.is_empty() => Some((None, c.clone())),
            (Some(redo), Some(Saved::Delta(c)))
                if c.dseq < DELTA_MAX_LINKS
                    && c.chain_bytes + redo.len() as u64
                        <= (c.state_len / 2).max(DELTA_MIN_BUDGET) =>
            {
                let (hh, dh) = sieveplate_store::put_delta_deferred(
                    &self.store,
                    &c.base,
                    &c.head,
                    c.dseq + 1,
                    c.chain_bytes,
                    redo,
                )
                .map_err(CellError::from)?;
                self.metrics.inc(crate::metrics::Ctr::DeltaCommits, 1);
                self.metrics
                    .inc(crate::metrics::Ctr::DeltaBytes, redo.len() as u64);
                Some((
                    Some(dh),
                    ChainPos {
                        base: c.base.clone(),
                        head: hh,
                        dseq: c.dseq + 1,
                        chain_bytes: c.chain_bytes + redo.len() as u64,
                        state_len: c.state_len,
                    },
                ))
            }
            _ => None,
        };
        let (h, new_chain, delta_attrs) = match link {
            Some((dh, pos)) => {
                let mut attrs = Vec::new();
                if pos.dseq > 0 {
                    attrs.push(("base".to_string(), pos.base.clone()));
                    if let Some(dh) = dh {
                        attrs.push(("delta".to_string(), dh));
                    }
                    attrs.push(("dseq".to_string(), pos.dseq.to_string()));
                }
                (pos.head.clone(), Some(Saved::Delta(pos)), attrs)
            }
            None => {
                let e = self
                    .live_entry(cname)
                    .ok_or_else(|| CellError::NotFound(cname.to_string()))?;
                let bytes = e.cell.snapshot()?;
                self.metrics
                    .bump("state_bytes_serialized", bytes.len() as u64);
                if redo.is_some() || rebase {
                    let h = sieveplate_store::put_snapshot_deferred(&self.store, &bytes)
                        .map_err(CellError::from)?;
                    self.metrics.count("delta_checkpoints");
                    let pos = ChainPos {
                        base: h.clone(),
                        head: h.clone(),
                        dseq: 0,
                        chain_bytes: 0,
                        state_len: bytes.len() as u64,
                    };
                    (h, Some(Saved::Delta(pos)), Vec::new())
                } else {
                    // The state as a whole; only the chunks of it that this
                    // turn changed are written.
                    let old = before.map(Vec::as_slice).unwrap_or_default();
                    let found;
                    let stored = match prev_chain.as_deref() {
                        Some(Saved::Chunks(c)) => Some(c),
                        // First durable turn since it was woken.
                        _ => {
                            let large = old.len() > sieveplate_store::SNAPSHOT_CHUNK_THRESHOLD;
                            let last = e.last_snapshot.as_ref().filter(|_| large);
                            let last = last.map(bytes_to_hex);
                            found = last.and_then(|h| StoredChunks::find(&self.store, &h, old));
                            found.as_ref()
                        }
                    };
                    let (h, chunks) = match stored {
                        Some(c) => c.put_next(&self.store, old, &bytes),
                        None => StoredChunks::put(&self.store, &bytes),
                    }
                    .map_err(CellError::from)?;
                    (h, chunks.map(Saved::Chunks), Vec::new())
                }
            }
        };
        // Transactional outbox: serialize the delivery set into its own
        // content-addressed object so the snapshot and the outgoing
        // messages reach disk in ONE store flush (one fsync batch), and the
        // `turn.ok` record pins the outbox by hash. Empty turns skip the
        // object entirely — the no-send hot path pays nothing. So does a
        // turn that only answers a caller on this host: the caller waits in
        // memory, and after a crash nobody is left to get the answer.
        let only_answers_here = matches!(durable,
            [e] if e.kind == Envelope::KIND_REPLY && e.to.host == self.host);
        let mut outbox_attr: Option<(String, u64, usize)> = None;
        if !durable.is_empty() && !only_answers_here {
            let payload = bincode::serialize(durable)
                .map_err(|e| CellError::Store(format!("outbox encode failed: {e}")))?;
            let oh = self.store.put_deferred(&payload).map_err(CellError::from)?;
            self.outbox_seq += 1;
            outbox_attr = Some((oh, self.outbox_seq, durable.len()));
        }
        let mut attrs = vec![
            ("cell".into(), cname.to_string()),
            ("msg".into(), kind),
            ("us".into(), elapsed_us.to_string()),
            ("vat".into(), self.name.clone()),
            // Recovery pointer: the snapshot this turn committed. It is
            // durable (group store flush) BEFORE this record is appended.
            ("snap".into(), h.clone()),
        ];
        attrs.extend(delta_attrs);
        if let Some(k) = dedup_key {
            attrs.push(("dk".into(), k.to_string()));
        }
        if let Some((oh, oseq, n)) = &outbox_attr {
            attrs.push(("outbox".into(), oh.clone()));
            attrs.push(("oseq".into(), oseq.to_string()));
            attrs.push(("n".into(), n.to_string()));
        }
        let oseq = outbox_attr.map(|(_, s, _)| s).unwrap_or(0);
        // Everything staged: advance the (uncommitted) chain position so a
        // later turn of the same batch links onto this one. A failed group
        // commit puts `prev_chain` back.
        if let Some(VatEntry::Live(e)) = self.entries.get_mut(cname) {
            e.chain = new_chain.map(Box::new);
        }
        Ok((h, oseq, attrs, prev_chain))
    }

    /// Group commit of every staged turn: ONE store flush (fsync all staged
    /// snapshot + outbox objects), append every `turn.ok`, ONE log flush —
    /// the commit point. Only after it succeeds are dedup keys marked seen
    /// and replies / outbox sends released. On any failure every staged
    /// turn fails: memory rolls back (in reverse, so each cell ends at the
    /// rollback point of its earliest staged turn), promises fail, nothing
    /// is delivered.
    pub(super) async fn commit_group(&mut self, tb: &mut TurnBatch, release_active: bool) {
        if tb.pending.is_empty() {
            if release_active {
                tb.active = None;
            }
            return;
        }
        // Durable deliveries of this group go out after the non-durable
        // sends of the turns that ran before them.
        self.flush_remote().await;
        let pending = std::mem::take(&mut tb.pending);
        tb.dedup.clear();
        let res = match self.commit_test_hooks(pending.len()) {
            Err(e) => Err(e),
            Ok(()) => {
                let turn_ok = pending.iter().map(|p| p.attrs.clone()).collect();
                self.committer.commit(Arc::clone(&self.log), turn_ok).await
            }
        };
        if release_active {
            tb.active = None;
        }
        match res {
            Err(e) => {
                self.metrics
                    .bump("turn_commit_failed", pending.len() as u64);
                for p in pending.into_iter().rev() {
                    if let Some(VatEntry::Live(e)) = self.entries.get_mut(p.cname.as_str()) {
                        e.chain = p.prev_chain.clone();
                    }
                    let from_post = p.read.is_some();
                    if let (Some((stream, before)), Some(post)) =
                        (p.read, self.posts.get_mut(p.cname.as_str()))
                    {
                        post.unsee(&stream, before);
                    }
                    self.rollback(
                        &p.cname,
                        &p.env,
                        &p.rollback_point,
                        format!("durable persistence failed: {e}"),
                        p.elapsed_us,
                    )
                    .await;
                    // (One from a post stays there and comes again.)
                    if from_post {
                        self.post_done(&p.env);
                    } else {
                        self.not_saved(&p.env);
                    }
                }
            }
            Ok(()) => {
                self.metrics.inc(crate::metrics::Ctr::GroupCommits, 1);
                self.answered = pending.len();
                self.metrics
                    .bump("group_commit_turns", pending.len() as u64);
                for mut p in pending {
                    if let Some(k) = p.env.dedup.as_ref().filter(|_| p.read.is_none()) {
                        self.mark_seen(k);
                        self.settle_send(&p.env);
                    }
                    self.post(&p.cname, &p.env, std::mem::take(&mut p.posted));
                    if p.read.is_some() {
                        self.post_done(&p.env);
                    }
                    self.publish_and_deliver(
                        &p.cname,
                        &mut p.durable,
                        Some(p.oseq),
                        Some(p.snap),
                        p.elapsed_us,
                        Instant::now(),
                    )
                    .await;
                }
            }
        }
    }

    /// Publish a committed turn: advance the cell's bookkeeping (including
    /// the `last_snapshot` commit pointer — only ever advanced AFTER the
    /// snapshot bytes are fsynced), then deliver the turn's durable set
    /// (auto-reply first, then sends) through the fabric. This is the ONLY
    /// place deliveries for a handler-success turn happen, and it runs only
    /// after the commit boundary succeeded.
    ///
    /// With `committed_oseq = Some`, a send stays in the outbox until its
    /// receiver settles it (see [`crate::relay`]): nothing is marked here
    /// but replies, which only resolve a promise, and sends to hosts that
    /// give no receipts. Every rejected item is handed to the relay, which
    /// owns retries. With `None` (the
    /// `persist_on_turn = false` path, where nothing was durably committed)
    /// a rejected item is dropped exactly as before the relay existed.
    pub(super) async fn publish_and_deliver(
        &mut self,
        cname: &str,
        durable: &mut Vec<Envelope>,
        committed_oseq: Option<u64>,
        snapshot_hash: Option<Hash>,
        elapsed_us: u64,
        now: Instant,
    ) {
        let entry = match self.entries.get_mut(cname) {
            Some(VatEntry::Live(e)) => e,
            _ => unreachable!("live entry invariant"),
        };
        entry.last_activity = now;
        entry.fail_count = 0;
        if let Some(h) = &snapshot_hash {
            entry.last_snapshot = hex_to_bytes32(h);
        }
        for (idx, item) in durable.drain(..).enumerate() {
            let idx = idx as u32;
            if self.is_same_vat_cell(&item) {
                // Same-vat fast path: accepted into this vat's own queue
                // (the equivalent of the fabric accepting it into this
                // vat's mailbox, without the round trip).
                self.local.push_back(item);
                self.metrics.inc(crate::metrics::Ctr::OutboxDelivered, 1);
                self.metrics.inc(crate::metrics::Ctr::LocalFastPath, 1);
                continue;
            }
            let Some(oseq) = committed_oseq else {
                // Non-durable send: released at the end of the batch (see
                // `remote_out`), in order, with the same failure policy.
                self.remote_out.push(item);
                if self.remote_out.len() >= REMOTE_FLUSH_AT {
                    self.flush_remote().await;
                }
                continue;
            };
            self.deliver_committed(item, oseq, idx).await;
        }
        self.metrics.inc(crate::metrics::Ctr::TurnsOk, 1);
        self.metrics.sample(crate::metrics::Ser::TurnUs, elapsed_us);
    }

    /// Hand one item of a committed outbox to the fabric. `oseq` 0: an answer
    /// that was not worth a place in the outbox (see `stage_turn`), so there
    /// is nothing to mark and nothing to retry.
    async fn deliver_committed(&mut self, item: Envelope, oseq: u64, idx: u32) {
        // Who marks it delivered: its receiver, unless nobody will (a reply
        // has no key, an older host gives no receipts).
        let keyed = item.dedup.is_some();
        let here = item.to.host == self.host;
        let receipt = keyed && !here && self.fabric.receipts(&item.to.host) != Receipts::Never;
        let mark_now = oseq > 0 && (!keyed || !(here || receipt));
        let item = match self.fabric.deliver_now(item) {
            None => {
                self.metrics.inc(crate::metrics::Ctr::OutboxDelivered, 1);
                if mark_now {
                    self.mark_delivered(&self.name, oseq, idx);
                }
                return;
            }
            Some(item) => item,
        };
        let kept = (oseq > 0 && self.relay.is_some()).then(|| OutboxItem {
            vat: self.name.clone(),
            oseq,
            idx,
            envelope: item.clone(),
        });
        // Before it leaves: the receipt may be here before we are back.
        if let (true, Some(relay), Some(kept)) = (receipt, &self.relay, &kept) {
            relay.await_receipt(kept.clone());
        }
        match self.fabric.deliver(item).await {
            Ok(()) => {
                self.metrics.inc(crate::metrics::Ctr::OutboxDelivered, 1);
                if mark_now {
                    self.mark_delivered(&self.name, oseq, idx);
                }
            }
            Err(e) => {
                tracing::warn!(error = %e, idx, "outbox delivery failed");
                if let (Some(relay), Some(kept)) = (&self.relay, kept) {
                    // The turn IS committed; the relay owns this envelope
                    // until it is delivered.
                    relay.submit(kept).await;
                    self.metrics.inc(crate::metrics::Ctr::OutboxRelayed, 1);
                } else {
                    // No relay: the message waits in the outbox for the
                    // next start of a host that has one.
                    self.metrics.count("outbox_dropped");
                }
            }
        }
    }

    /// If `env` comes from another cell's [`Post`] and goes to a cell that
    /// has one: whether it is its turn.
    fn judge_post(&self, env: &Envelope) -> Option<Verdict> {
        if self.posts.is_empty() {
            return None;
        }
        let key = PostKey::parse(env.dedup.as_deref()?)?;
        Some(self.posts.get(env.to.cell.as_str())?.judge(&key))
    }

    /// Remember `env` as read, if it comes from a post: returns its stream
    /// and what stood there before.
    fn read_post(&mut self, env: &Envelope) -> Option<(String, Option<Seen>)> {
        if self.posts.is_empty() {
            return None;
        }
        let key = PostKey::parse(env.dedup.as_deref()?)?;
        let post = self.posts.get_mut(env.to.cell.as_str())?;
        let before = post.see(&key, crate::timer::now_ms() as u64);
        Some((key.stream.to_string(), before))
    }

    /// Through with a message from a post, whatever came of it.
    fn post_done(&self, env: &Envelope) {
        if let (Some(r), Some(k)) = (&self.relay, &env.dedup) {
            r.post_read(&self.name, &env.to.cell, k);
        }
    }

    /// `cname` has committed the turn that `env` started: put what it sends
    /// in its post, and say so if the cell now has to be saved.
    fn post(&mut self, cname: &str, env: &Envelope, sends: Vec<Envelope>) {
        let Some(post) = self.posts.get_mut(cname) else {
            return;
        };
        let from_post = env
            .dedup
            .as_deref()
            .is_some_and(|k| PostKey::parse(k).is_some());
        let from_cell = env.from.as_ref().is_some_and(|p| !p.cell.is_empty());
        let awaited = env.reply_to.is_some() || from_post;
        if sends.is_empty() && (awaited || !from_cell) {
            return;
        }
        for e in sends {
            post.push(e, &self.host);
        }
        if let Some(r) = &self.relay {
            r.posted(&self.name, cname, awaited);
        }
    }

    /// The handler refused a message (it failed): the sender's outbox is
    /// done with it all the same.
    fn refused(&mut self, env: &Envelope) {
        if self.read_post(env).is_some() {
            self.post_done(env);
            return;
        }
        if let Some(k) = &env.dedup {
            self.mark_seen(k);
            self.settle_send(env);
        }
    }

    /// An envelope the fast path may keep inside this vat: a plain message
    /// (not a reply, fault, ping, replica or 2PC envelope) to a cell this
    /// vat hosts (live or sleeping). Process-isolated cells are not vat
    /// entries, so their fabric proxy is never bypassed.
    pub(super) fn is_same_vat_cell(&self, env: &Envelope) -> bool {
        env.to.host == self.host
            && env.to.vat == self.name
            && !env.to.cell.is_empty()
            && !is_special(env)
            && self.entries.contains_key(env.to.cell.as_str())
    }

    pub(super) async fn rollback(
        &mut self,
        cname: &str,
        env: &Envelope,
        rollback_point: &RollbackPoint,
        reason: String,
        elapsed_us: u64,
    ) {
        // A fault envelope sent below follows the sends of earlier turns.
        self.flush_remote().await;
        let mut respawn = false;
        if let Some(VatEntry::Live(entry)) = self.entries.get_mut(cname) {
            let undo = match rollback_point {
                // A restore that fails, or a pre-turn snapshot that was
                // never taken, leaves the turn's partial writes in memory:
                // fall through to the respawn below (review I4).
                RollbackPoint::Full(Ok(bytes)) => entry.cell.restore(bytes).map(|()| None),
                RollbackPoint::Full(Err(e)) => Err(CellError::Other(format!(
                    "no pre-turn snapshot to roll back to: {e}"
                ))),
                RollbackPoint::Tracked => match entry.cell.take_delta() {
                    Some(Ok(d)) => Ok(Some(d.undo)),
                    Some(Err(e)) => Err(e),
                    None => Err(CellError::Other("delta tracking lost".into())),
                },
                RollbackPoint::Undo(u) => Ok(Some(u.clone())),
                RollbackPoint::Lost => Err(CellError::Other("change set not captured".into())),
            };
            let res = undo.and_then(|u| match u {
                Some(u) if !u.is_empty() => entry.cell.apply_delta(&u),
                _ => Ok(()),
            });
            if let Err(e) = res {
                tracing::error!(cell = %cname, error = %e, "delta rollback failed; respawning from the last commit");
                entry.chain = None;
                respawn = true;
            }
        }
        if respawn {
            if let Err(e) = self.respawn(cname).await {
                // Never serve a cell whose memory holds a failed turn's
                // partial changes: put it to sleep on its last committed
                // snapshot (the next message rebuilds it from there), or
                // drop it from the vat when it never committed one.
                self.fault_cell(cname, &e);
            }
        }
        if let Some(VatEntry::Live(entry)) = self.entries.get_mut(cname) {
            entry.fail_count += 1;
        }
        self.metrics.inc(crate::metrics::Ctr::TurnsFailed, 1);
        self.metrics.inc(crate::metrics::Ctr::TurnsRolledBack, 1);
        let _ = self.log.append(
            "turn.fail",
            vec![
                ("cell".into(), cname.to_string()),
                ("msg".into(), env.kind.to_string()),
                ("reason".into(), reason.clone()),
                ("us".into(), elapsed_us.to_string()),
            ],
        );
        tracing::info!(cell = %cname, msg = %env.kind, %reason, "turn rolled back");
        if self.fail_caller(env, &reason) {
            let _ = self.fabric.deliver(self.fault_env(env, reason)).await;
        }
    }

    /// Fail the promise of whoever sent `env` (pipelined calls never hang),
    /// if it was minted on this host. True: a fault envelope has to go out
    /// too. Those flow to originating cells, and to a waiting caller on
    /// another host, whose promise only that host can fail; never to
    /// empty/external destinations, which would cascade.
    fn fail_caller(&self, env: &Envelope, reason: &str) -> bool {
        let from = env.from.as_ref();
        let remote = from.is_some_and(|f| !f.host.is_empty() && f.host != self.host);
        if let Some(pid) = env.reply_to.filter(|_| !remote) {
            self.promises.resolve_fail(pid, reason.to_string());
        }
        (remote && env.reply_to.is_some()) || from.is_some_and(|f| !f.cell.is_empty())
    }

    /// Signal a pre-turn failure (unknown cell / failed wake): fail the
    /// promise, or fault the originating cell — but never cascade.
    /// Sync + fire-and-forget: delivery is spawned (no borrow across await).
    pub(super) fn signal_failure(&self, env: &Envelope, reason: String) {
        if self.fail_caller(env, &reason) {
            let env = self.fault_env(env, reason.clone());
            let fabric = Arc::clone(&self.fabric);
            tokio::spawn(async move {
                let _ = fabric.deliver(env).await;
            });
        }
        tracing::debug!(reason = %reason, "failure signalled without cascade");
    }
}
