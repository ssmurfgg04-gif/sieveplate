//! The vat's two-phase-commit participant and transaction helpers (split out of `vat.rs`, review N6).

use super::*;

impl Vat {
    /// Two-phase-commit participant protocol. The coordinator (a Host) asks
    /// the vat — not the cell — to hold a rollback point for a cell
    /// (`__tx_prepare`), apply the decision (`__tx_commit`), or undo to the
    /// held point (`__tx_abort`). This runs outside the transactional-turn
    /// machinery on purpose: the participant's WORK happened in ordinary
    /// committed turns before prepare; prepare/commit are bookkeeping, while
    /// abort is a restore whose result is itself persisted durably.
    pub(super) async fn handle_tx(&mut self, env: Envelope) {
        let cname = env.to.cell.to_string();
        let payload = String::from_utf8_lossy(&env.payload);
        let mut parts = payload.splitn(2, '\n');
        let tx_id = parts.next().unwrap_or("").trim().to_string();
        let rollback_hash = parts.next().map(str::trim).unwrap_or("").to_string();
        if tx_id.is_empty() {
            let _ = self
                .fabric
                .deliver(self.fault_env(&env, "tx payload missing tx_id".into()))
                .await;
            return;
        }
        // Coordinator-side inquiry: answered by the host's ledger, no cell.
        if env.kind == Envelope::KIND_TX_INQUIRE {
            let verdict = self
                .tx_oracle
                .as_ref()
                .map(|f| f(&tx_id))
                .unwrap_or(crate::TxVerdict::Unknown);
            let reply = self.tx_reply_env(&env, cname, verdict.as_str().as_bytes());
            let _ = self.fabric.deliver(reply).await;
            return;
        }
        // The target cell must exist (woken if sleeping) for every verb.
        match self.wake_if_sleeping(&cname) {
            Ok(WakeOutcome::Woke) => {
                if self.wake_audited(&cname) {
                    let _ = self.log.append(
                        "cell.wake",
                        vec![
                            ("cell".into(), cname.clone()),
                            ("us".into(), "0".to_string()),
                        ],
                    );
                }
            }
            Ok(WakeOutcome::AlreadyLive) => {}
            Ok(WakeOutcome::Unknown) => {
                let _ = self
                    .fabric
                    .deliver(self.fault_env(&env, format!("unknown cell '{cname}'")))
                    .await;
                return;
            }
            Err(e) => {
                let _ = self
                    .fabric
                    .deliver(self.fault_env(&env, format!("wake failed: {e}")))
                    .await;
                return;
            }
        }
        match env.kind.as_str() {
            Envelope::KIND_TX_PREPARE => {
                if rollback_hash.len() != 64 {
                    let _ = self
                        .fabric
                        .deliver(
                            self.fault_env(&env, format!("invalid rollback hash for tx {tx_id}")),
                        )
                        .await;
                    return;
                }
                if !self.store.has(&rollback_hash) {
                    let _ = self
                        .fabric
                        .deliver(self.fault_env(
                            &env,
                            format!("rollback object {rollback_hash} missing for tx {tx_id}"),
                        ))
                        .await;
                    return;
                }
                // Journal first: the "ok" below is a promise that this
                // participant can still undo after a crash.
                let journaled = self
                    .log
                    .append(
                        "tx.prepared",
                        vec![
                            ("cell".into(), cname.clone()),
                            ("vat".into(), self.name.clone()),
                            ("tx".into(), tx_id.clone()),
                            ("rollback".into(), rollback_hash.clone()),
                            (
                                "coord".into(),
                                env.from
                                    .as_ref()
                                    .map(|p| p.host.to_string())
                                    .unwrap_or_default(),
                            ),
                        ],
                    )
                    .and_then(|_| self.log.flush());
                if let Err(e) = journaled {
                    let _ =
                        self.fabric
                            .deliver(self.fault_env(
                                &env,
                                format!("tx {tx_id}: prepare journal failed: {e}"),
                            ))
                            .await;
                    return;
                }
                self.tx_stash.insert((tx_id, cname.clone()), rollback_hash);
                let reply = self.tx_reply_env(&env, cname, b"ok");
                let _ = self.fabric.deliver(reply).await;
            }
            Envelope::KIND_TX_COMMIT => {
                // Idempotent: a retried commit (lost reply) finds no stash.
                if self
                    .tx_stash
                    .remove(&(tx_id.clone(), cname.clone()))
                    .is_some()
                {
                    // Retire the journal entry. If this record is lost the
                    // coordinator's ledger (Committed) still resolves it:
                    // a restart finds the entry open and asks the ledger,
                    // which records a commit before it sends one. So the
                    // answer is "ok" either way.
                    let retired = self
                        .log
                        .append(
                            "tx.done",
                            vec![
                                ("cell".into(), cname.clone()),
                                ("vat".into(), self.name.clone()),
                                ("tx".into(), tx_id.clone()),
                            ],
                        )
                        .and_then(|_| self.log.flush());
                    if let Err(e) = retired {
                        self.metrics.count("log_flush_failed");
                        tracing::warn!(cell = %cname, tx = %tx_id, error = %e, "tx.done not saved; the ledger settles it after a restart");
                    }
                }
                let reply = self.tx_reply_env(&env, cname, b"ok");
                let _ = self.fabric.deliver(reply).await;
            }
            Envelope::KIND_TX_ABORT => {
                let held = (tx_id.clone(), cname.clone());
                let undone = match self.tx_stash.get(&held).cloned() {
                    // Idempotent: an aborted-after-commit or crashed participant
                    // holds no stash and has nothing to undo.
                    None => Ok(()),
                    // The rollback point is held until the undo is on disk:
                    // a retry after a failure undoes, it does not find
                    // "nothing to undo".
                    Some(hash) => self.tx_undo(&cname, &tx_id, &hash),
                };
                if undone.is_ok() {
                    self.tx_stash.remove(&held);
                }
                match undone {
                    Ok(()) => {
                        let reply = self.tx_reply_env(&env, cname, b"ok");
                        let _ = self.fabric.deliver(reply).await;
                    }
                    Err(e) => {
                        let _ = self
                            .fabric
                            .deliver(self.fault_env(&env, format!("tx undo failed: {e}")))
                            .await;
                    }
                }
            }
            other => {
                let _ = self
                    .fabric
                    .deliver(self.fault_env(&env, format!("unknown tx verb '{other}'")))
                    .await;
            }
        }
    }

    /// Restore a participant cell to its held rollback point and persist the
    /// restored state durably — an abort that only rewound memory would be
    /// silently undone by the next wake from the CAS.
    pub(super) fn tx_undo(
        &mut self,
        cname: &str,
        tx_id: &str,
        rollback_hash: &str,
    ) -> Result<(), CellError> {
        {
            let e = self
                .entries
                .get_mut(cname)
                .ok_or_else(|| CellError::NotFound(cname.to_string()))?;
            let VatEntry::Live(e) = e else {
                return Err(CellError::NotFound(cname.to_string()));
            };
            // Chain-aware (the rollback point may be a delta head).
            crate::cell::restore_from_store(&mut e.cell, &self.store, rollback_hash)?
                .ok_or_else(|| CellError::NotFound(format!("rollback object {rollback_hash}")))?;
        }
        let snap = {
            let e = self
                .entries
                .get_mut(cname)
                .ok_or_else(|| CellError::NotFound(cname.to_string()))?;
            let VatEntry::Live(e) = e else {
                return Err(CellError::NotFound(cname.to_string()));
            };
            e.cell.snapshot()?
        };
        let h =
            sieveplate_store::put_snapshot_deferred(&self.store, &snap).map_err(CellError::from)?;
        self.store.flush().map_err(CellError::from)?;
        {
            let e = self
                .entries
                .get_mut(cname)
                .ok_or_else(|| CellError::NotFound(cname.to_string()))?;
            let VatEntry::Live(e) = e else {
                return Err(CellError::NotFound(cname.to_string()));
            };
            e.last_snapshot = hex_to_bytes32(&h);
            e.chain = None;
        }
        self.log
            .append(
                "tx.abort",
                vec![
                    ("cell".into(), cname.to_string()),
                    ("vat".into(), self.name.clone()),
                    ("tx".into(), tx_id.to_string()),
                    ("hash".into(), h),
                ],
            )
            .map_err(CellError::from)?;
        self.log.flush().map_err(CellError::from)?;
        Ok(())
    }

    /// Sync reply builder — the caller awaits the delivery itself, so no
    /// shared `&Vat` borrow is ever held across an await point (the vat
    /// task must stay `Send`, and `dyn Cell` is not `Sync`).
    /// Durably accept a replica bundle: store the bytes, journal the
    /// receipt, and only then ack with the bundle's content hash — the
    /// leader treats that hash as proof this replica holds exactly those
    /// bytes on disk.
    pub(super) async fn handle_replica_put(&mut self, env: Envelope) {
        let mut rest: &[u8] = &env.payload;
        let mut head: Vec<String> = Vec::new();
        for _ in 0..3 {
            match rest.iter().position(|b| *b == b'\n') {
                Some(i) => {
                    head.push(String::from_utf8_lossy(&rest[..i]).to_string());
                    rest = &rest[i + 1..];
                }
                None => break,
            }
        }
        if head.len() != 3 || rest.is_empty() {
            let _ = self
                .fabric
                .deliver(self.fault_env(&env, "malformed replica bundle".into()))
                .await;
            return;
        }
        let stored = self
            .store
            .put(rest)
            .map_err(CellError::from)
            .and_then(|bundle| {
                self.log
                    .append(
                        "replica.receive",
                        vec![
                            ("cell".into(), head[1].clone()),
                            ("leader".into(), head[0].clone()),
                            ("bundle".into(), bundle.clone()),
                            ("snapshot".into(), head[2].clone()),
                        ],
                    )
                    .and_then(|_| self.log.flush())
                    .map_err(CellError::from)?;
                Ok(bundle)
            });
        match stored {
            Ok(bundle) => {
                let reply = self.tx_reply_env(&env, "__replica".into(), bundle.as_bytes());
                let _ = self.fabric.deliver(reply).await;
            }
            Err(e) => {
                let _ = self
                    .fabric
                    .deliver(self.fault_env(&env, format!("replica store failed: {e}")))
                    .await;
            }
        }
    }

    /// Like [`Vat::export_one`], but the state is handed over instead of
    /// being written (and fsynced) to the local content store. Its hash is
    /// left empty: whoever needs one makes it, without holding the vat up.
    pub(super) fn export_with_state(
        &self,
        name: &str,
    ) -> Result<(VatCellExport, Vec<u8>), CellError> {
        if let Some(VatEntry::Live(e)) = self.entries.get(name) {
            let bytes = e.cell.snapshot()?;
            let caps = bincode::serialize(&e.caps).map_err(|e| CellError::Store(e.to_string()))?;
            return Ok((
                VatCellExport {
                    name: name.to_string(),
                    template: e.template.clone(),
                    persist_on_turn: e.policy.persist_on_turn,
                    audit: e.policy.audit,
                    caps,
                    snapshot_hash: String::new(),
                },
                bytes,
            ));
        }
        let x = self.export_one(name)?;
        let bytes = sieveplate_store::get_snapshot(&self.store, &x.snapshot_hash)?
            .ok_or_else(|| CellError::Store(format!("snapshot {} missing", x.snapshot_hash)))?;
        Ok((x, bytes))
    }

    /// One cell's portable export (live: fresh durable snapshot; asleep:
    /// the stub's snapshot).
    pub(super) fn export_one(&self, name: &str) -> Result<VatCellExport, CellError> {
        match self.entries.get(name) {
            Some(VatEntry::Live(e)) => e.cell.snapshot().and_then(|bytes| {
                let h = sieveplate_store::put_snapshot_deferred(&self.store, &bytes)
                    .map_err(CellError::from)?;
                self.store.flush().map_err(CellError::from)?;
                bincode::serialize(&e.caps)
                    .map(|caps| VatCellExport {
                        name: name.to_string(),
                        template: e.template.clone(),
                        persist_on_turn: e.policy.persist_on_turn,
                        audit: e.policy.audit,
                        caps,
                        snapshot_hash: h,
                    })
                    .map_err(|err| CellError::Store(err.to_string()))
            }),
            Some(VatEntry::Stub(s)) => {
                // Exports are portable full snapshots: a stub resting on a
                // delta chain is materialized (base + deltas, verified) and
                // stored as one full snapshot first.
                let mut snapshot_hash = hex_encode_bytes32(&s.snapshot);
                if sieveplate_store::is_delta_snapshot(&self.store, &snapshot_hash)? {
                    let bytes = crate::cell::materialize_snapshot(
                        &self.registry,
                        &s.template,
                        &self.store,
                        &snapshot_hash,
                    )?
                    .ok_or_else(|| CellError::Store("snapshot object missing".into()))?;
                    snapshot_hash = sieveplate_store::put_snapshot(&self.store, &bytes)?;
                }
                bincode::serialize(&s.caps)
                    .map(|caps| VatCellExport {
                        name: name.to_string(),
                        template: s.template.clone(),
                        persist_on_turn: s.policy.persist_on_turn,
                        audit: s.policy.audit,
                        caps,
                        snapshot_hash,
                    })
                    .map_err(|err| CellError::Store(err.to_string()))
            }
            None => Err(CellError::NotFound(name.to_string())),
        }
    }

    /// Members of `root`'s subtree: BFS over capability targets that name
    /// a cell of THIS vat on THIS host (root first, deterministic order).
    pub(super) fn subtree_members(&self, root: &str) -> Result<Vec<String>, CellError> {
        if !self.entries.contains_key(root) {
            return Err(CellError::NotFound(root.to_string()));
        }
        let mut order = vec![root.to_string()];
        let mut seen: std::collections::HashSet<String> = order.iter().cloned().collect();
        let mut i = 0;
        while i < order.len() {
            let caps = match self.entries.get(&order[i]) {
                Some(VatEntry::Live(e)) => e.caps.list(),
                Some(VatEntry::Stub(s)) => s.caps.list(),
                None => Vec::new(),
            };
            let mut next: Vec<String> = caps
                .into_iter()
                .map(|(_, c)| c.target)
                .filter(|t| (t.host.is_empty() || t.host == self.host) && t.vat == self.name)
                .map(|t| t.cell.to_string())
                .filter(|c| self.entries.contains_key(c))
                .collect();
            next.sort();
            for c in next {
                if seen.insert(c.clone()) {
                    order.push(c);
                }
            }
            i += 1;
        }
        Ok(order)
    }

    pub(super) fn export_subtree(&self, root: &str) -> Result<Vec<VatCellExport>, CellError> {
        self.subtree_members(root)?
            .iter()
            .map(|m| self.export_one(m))
            .collect()
    }

    /// The receiver here is done with a committed send (see
    /// [`crate::relay`]): mark it delivered, best effort. A mark lost to a
    /// crash costs one redelivery, which the key's presence in the
    /// receiver's own commit turns into a no-op.
    pub(super) fn settle_send(&self, env: &Envelope) {
        let Some(key) = &env.dedup else { return };
        if let Some(o) = SendOrigin::parse(key).filter(|o| o.host == self.host) {
            self.mark_delivered(o.vat, o.oseq, o.idx);
        }
        if let Some(relay) = &self.relay {
            relay.settled(env);
        }
    }

    /// A keyed message whose turn could not be made durable is still owed:
    /// it is delivered again later. (A caller waiting for a reply has been
    /// told that the call failed, so a call is not.)
    pub(super) fn not_saved(&self, env: &Envelope) {
        if env.dedup.is_none() {
            return;
        }
        let again = env.reply_to.is_none()
            && self
                .relay
                .as_ref()
                .is_some_and(|r| r.try_again(env, Unsettled::NotSaved));
        if !again {
            self.settle_send(env);
        }
    }

    /// Append the delivery mark of one outbox item.
    pub(super) fn mark_delivered(&self, vat: &str, oseq: u64, idx: u32) {
        let (mut ob, mut ib) = ([0u8; 20], [0u8; 20]);
        let _ = self.log.append_attrs(
            "outbox.del",
            &[
                ("vat", vat),
                ("oseq", fmt_u64(oseq, &mut ob)),
                ("idx", fmt_u64(u64::from(idx), &mut ib)),
            ],
        );
    }

    /// Remember an applied key; bounded so memory does not grow forever.
    pub(super) fn mark_seen(&mut self, key: &str) {
        const WINDOW: usize = 100_000;
        if self.seen.insert(key.to_string()) {
            self.seen_order.push_back(key.to_string());
            while self.seen_order.len() > WINDOW {
                if let Some(old) = self.seen_order.pop_front() {
                    self.seen.remove(&old);
                }
            }
        }
    }

    pub(super) fn tx_reply_env(&self, env: &Envelope, cname: String, payload: &[u8]) -> Envelope {
        Envelope {
            id: env.reply_to.unwrap_or_else(crate::ids::next_id),
            from: Some(Port::new(&self.host, &self.name, cname)),
            to: env
                .from
                .clone()
                .unwrap_or_else(|| Port::new(&self.host, &self.name, "")),
            reply_to: None,
            depends_on: None,
            kind: Envelope::KIND_REPLY.into(),
            payload: payload.to_vec(),
            ttl: crate::MAX_HOPS,
            dedup: None,
        }
    }
}
