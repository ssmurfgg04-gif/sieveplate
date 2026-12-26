//! The vat's sleeping cells: evict to the store, wake, respawn (split out of `vat.rs`, review N6).

use super::*;

/// Shrink a map that is nearly empty for its size. A hash map keeps its
/// size when entries go, so a vat that had once held ten million cells kept
/// their gigabytes for good. It shrinks in steps, as it had grown, so the
/// cost per cell is the same small one, and a map whose entries come and go
/// keeps its size.
///
/// `most` is how many entries its size is for, as far as is known. The map
/// cannot be asked: its `capacity()` falls as entries are removed.
pub(super) fn shrink_if_empty<K: Eq + std::hash::Hash, V>(
    map: &mut FastMap<K, V>,
    most: &mut usize,
) {
    if *most > (8 * map.len()).max(4 * KEEP_ROOM) {
        *most = (2 * map.len()).max(KEEP_ROOM);
        map.shrink_to(*most);
    }
}

impl Vat {
    // -----------------------------------------------------------------
    // Sleeping actors: evict / wake
    // -----------------------------------------------------------------
    pub(super) async fn maybe_evict(&mut self, cname: &str) {
        let due = match self.live_entry(cname) {
            Some(e) => match e.policy.idle_policy() {
                Some(idle) => e.last_activity.elapsed() >= idle.after,
                None => false,
            },
            None => return,
        };
        if due {
            // Failure is already logged inside evict_batch(); the cell
            // simply stays live and is re-queued for a retry.
            let _ = self.passivate(&[cname.to_string()]).await;
        }
    }

    /// Pop every due idle deadline (bounded), validate it lazily against the
    /// cell's current activity, and evict all truly idle cells as ONE batch.
    /// Cost is proportional to the deadlines that came due — never to the
    /// number of cells, and sleeping stubs are not in the index at all.
    pub(super) async fn sweep(&mut self) {
        // Deadlines falling due within the coalescing window are evicted
        // with this batch (a few ms early) so they share its flush.
        let now = Instant::now() + EVICT_COALESCE;
        let mut due: Vec<String> = Vec::new();
        let mut visited: u64 = 0;
        while let Some(Reverse((t, _))) = self.deadlines.peek() {
            if *t > now || due.len() >= MAX_EVICT_BATCH {
                break;
            }
            let Some(Reverse((t, name))) = self.deadlines.pop() else {
                break;
            };
            visited += 1;
            let Some(VatEntry::Live(e)) = self.entries.get_mut(&name) else {
                continue; // stale: evicted / destroyed since it was queued
            };
            if e.sched != Some(t) {
                continue; // stale: superseded by a newer queued deadline
            }
            let Some(idle) = e.policy.idle_policy() else {
                e.sched = None;
                continue;
            };
            let real = e.last_activity + idle.after;
            if real > now {
                // Activity since it was queued: push the real deadline.
                e.sched = Some(real);
                self.deadlines.push(Reverse((real, name)));
            } else {
                e.sched = None;
                due.push(name);
            }
        }
        if visited > 0 {
            self.metrics.inc(crate::metrics::Ctr::SweepVisits, visited);
        }
        if !due.is_empty() {
            self.passivate(&due).await;
        }
    }

    /// THE passivation point: every idle-deadline passivation goes through
    /// here (sweep and the post-turn check). Cells whose idle policy asks
    /// for migration are first offered to the placement policy (no-op when
    /// the vat has none), then the whole set is evicted as one batch.
    pub(super) async fn passivate(&mut self, names: &[String]) -> Vec<Result<Hash, CellError>> {
        if let Some(hook) = self.idle_hook.clone() {
            for n in names {
                if let Some(VatEntry::Live(e)) = self.entries.get(n) {
                    if let Some(idle) = e.policy.idle_policy().filter(|p| p.migrate) {
                        self.metrics.count("idle_migrate_offered");
                        hook.on_idle(&self.name, n, &idle);
                    }
                }
            }
        }
        self.metrics.count("passivations");
        self.evict_batch(names).await
    }

    /// Everything this vat has staged is durable: drain deferred CAS writes
    /// and fsync the event log. Because the vat is a single task, a reply
    /// to this means every earlier turn, eviction and checkpoint of this vat
    /// has settled.
    pub(super) fn settle(&mut self) -> Result<(), CellError> {
        self.drain_audit_pending();
        self.store.flush().map_err(CellError::from)?;
        self.log.flush().map_err(CellError::from)
    }

    /// Evict (scale to zero) one cell: a batch of one.
    pub(super) async fn evict(&mut self, cname: &str) -> Result<Hash, CellError> {
        self.evict_batch(&[cname.to_string()])
            .await
            .pop()
            .unwrap_or_else(|| Err(CellError::NotFound(cname.to_string())))
    }

    /// Create a batch of cells in one control step: append ONE
    /// `cell.create_batch` record covering the whole set, flush it once,
    /// and only then inject every cell (same replacement semantics as
    /// `Inject`), before any queued turn can run. The record packs
    /// `name=template` per cell (the evict/wake batch convention) and,
    /// when callers supplied recovery specs, carries them verbatim in
    /// `specs` as a JSON array so restart recovery needs no per-cell
    /// `cell.spec` records. A repeated name in the batch keeps its
    /// first position but its last template/spec (last inject wins,
    /// matching sequential `Inject`). Results are in input order.
    ///
    /// If the record cannot be saved no cell is created (one that a name
    /// would have replaced stays) and every result is that error. As with
    /// any failed fsync, the record may still have reached the disk.
    pub(super) fn create_batch(&mut self, cells: Vec<InjectCell>) -> Vec<Result<(), CellError>> {
        if cells.is_empty() {
            return Vec::new();
        }
        // (name, template, spec) in first-seen order, plus a name index.
        let mut packed: Vec<(&str, &str, &str)> = Vec::new();
        let mut packed_idx: HashMap<&str, usize> = HashMap::new();
        for c in &cells {
            let entry = (c.name.as_str(), c.template.as_str(), c.spec.as_str());
            match packed_idx.get(entry.0) {
                Some(&i) => packed[i] = entry,
                None => {
                    packed_idx.insert(entry.0, packed.len());
                    packed.push(entry);
                }
            }
        }
        let packed_cells: Vec<String> = packed
            .iter()
            .map(|(n, t, _)| {
                format!(
                    "{}={}",
                    sieveplate_store::escape_turn_batch_value(n),
                    sieveplate_store::escape_turn_batch_value(t)
                )
            })
            .collect();
        let n = packed.len() as u64;
        let mut attrs = vec![
            ("vat".into(), self.name.clone()),
            ("n".into(), n.to_string()),
            ("cells".into(), packed_cells.join(";")),
        ];
        let specs: Vec<&str> = packed.iter().map(|(_, _, s)| *s).collect();
        let specs_nonempty = specs.iter().filter(|s| !s.is_empty()).count();
        if specs_nonempty == specs.len() {
            attrs.push(("specs".into(), format!("[{}]", specs.join(","))));
        } else if specs_nonempty != 0 {
            tracing::warn!(
                vat = %self.name,
                total = specs.len(),
                specs = specs_nonempty,
                "cell.create_batch mixed spec/non-spec cells; omitting specs (recovery will skip this batch)"
            );
        }
        if let Err(msg) = self.log_batch("cell.create_batch", attrs) {
            let failed = || Err(CellError::Store(format!("cells not created: {msg}")));
            return cells.iter().map(|_| failed()).collect();
        }
        self.metrics.bump("creates", n);
        self.metrics.count("create_batches");
        let mut results = Vec::with_capacity(cells.len());
        for item in cells {
            let InjectCell {
                name,
                template,
                cell,
                caps,
                policy,
                restart,
                spec: _,
            } = item;
            self.entries.remove(&name);
            self.entries.insert(
                name.clone(),
                VatEntry::Live(CellEntry {
                    cell,
                    caps,
                    policy,
                    max_restarts: restart.max_restarts,
                    template,
                    last_snapshot: None,
                    chain: None,
                    last_activity: Instant::now(),
                    fail_count: 0,
                    sched: None,
                }),
            );
            self.schedule(&name);
            results.push(Ok(()));
        }
        results
    }

    /// Save the one record of a batch of creates or destroys. The batch is
    /// acknowledged on the strength of it, so it has to be on disk first.
    fn log_batch(&self, kind: &str, attrs: Vec<(String, String)>) -> Result<(), String> {
        self.log
            .append(kind, attrs)
            .and_then(|_| self.log.flush())
            .map_err(|e| {
                self.metrics.count("log_flush_failed");
                tracing::error!(error = %e, "{kind} not saved; the batch is refused");
                e.to_string()
            })
    }

    /// Destroy a batch of cells in one control step: append ONE
    /// `cell.destroy_batch` record, flush it once, and only then remove
    /// every present cell. Results are in input order; missing (or
    /// repeated) names report `NotFound`.
    ///
    /// If the record cannot be saved the cells stay and report that error:
    /// a removal that is not on disk would be undone by the next restart.
    pub(super) fn destroy_batch(&mut self, names: &[String]) -> Vec<Result<(), CellError>> {
        let mut seen: HashSet<&str> = HashSet::new();
        let present: Vec<bool> = names
            .iter()
            .map(|n| self.entries.contains_key(n) && seen.insert(n))
            .collect();
        let packed_cells: Vec<String> = names
            .iter()
            .zip(&present)
            .filter(|(_, p)| **p)
            .map(|(n, _)| sieveplate_store::escape_turn_batch_value(n))
            .collect();
        let mut saved = Ok(());
        if !packed_cells.is_empty() {
            let n = packed_cells.len();
            saved = self.log_batch(
                "cell.destroy_batch",
                vec![
                    ("vat".into(), self.name.clone()),
                    ("n".into(), n.to_string()),
                    ("cells".into(), packed_cells.join(";")),
                ],
            );
            if saved.is_ok() {
                self.metrics.bump("destroys", n as u64);
                self.metrics.count("destroy_batches");
            }
        }
        let before = self.entries.len();
        let results = names
            .iter()
            .zip(present)
            .map(|(name, present)| match (&saved, present) {
                (Err(msg), true) => Err(CellError::Store(format!("cell not destroyed: {msg}"))),
                (_, present) => {
                    self.posts.remove(name);
                    if present {
                        self.entries.remove(name);
                        self.audit_digests.remove(name);
                        Ok(())
                    } else {
                        Err(CellError::NotFound(name.clone()))
                    }
                }
            })
            .collect();
        self.give_back_room(before);
        results
    }

    /// Evict a batch of cells: snapshot → deferred CAS put for each, then
    /// ONE `store.flush()` — the commit point for all of them — then publish
    /// every stub, append the `cell.evict` audit records and ONE log flush.
    ///
    /// Durability contract (unchanged from the per-cell path): a stub (and
    /// the hash returned to the caller — an implicit durability claim) is
    /// only published after its snapshot bytes are fsynced. A cell whose
    /// snapshot / put fails stays live and gets `Err`; if the shared flush
    /// fails, EVERY staged cell stays live and gets `Err`. Cells kept live
    /// are re-queued for a retry. Results are in input order.
    pub(super) async fn evict_batch(&mut self, names: &[String]) -> Vec<Result<Hash, CellError>> {
        let mut results: Vec<Option<Result<Hash, CellError>>> =
            (0..names.len()).map(|_| None).collect();
        let retry_at = Instant::now();
        let mut failed_live: Vec<(String, Duration)> = Vec::new();
        // (index, name, entry, hash, decoded hash)
        type Staged = (usize, String, CellEntry, Hash, [u8; 32]);
        let mut staged: Vec<Staged> = Vec::new();
        for (i, cname) in names.iter().enumerate() {
            let Some(removed) = self.entries.remove(cname) else {
                results[i] = Some(Err(CellError::NotFound(cname.clone())));
                continue;
            };
            let entry = match removed {
                VatEntry::Live(e) => e,
                other => {
                    // Already asleep: nothing to evict. Put the stub back.
                    self.entries.insert(cname.clone(), other);
                    results[i] = Some(Err(CellError::NotFound(cname.clone())));
                    continue;
                }
            };
            let base_hash = entry.last_snapshot.as_ref().map(bytes_to_hex);
            let staged_hash = entry
                .cell
                .snapshot()
                .and_then(|bytes| {
                    if let Some(Saved::Chunks(c)) = entry.chain.as_deref() {
                        if c.holds(&bytes) {
                            // The last durable turn stored exactly this.
                            return Ok(c.hash().clone());
                        }
                    }
                    let h = sieveplate_store::content_hash(&bytes);
                    if base_hash.as_deref() == Some(h.as_str()) {
                        // Snapshot unchanged since last persisted commit; no CAS write needed.
                        return Ok(h);
                    }
                    sieveplate_store::put_snapshot_deferred_with_base(
                        &self.store,
                        &bytes,
                        base_hash.as_deref(),
                    )
                    .map_err(CellError::from)
                })
                .and_then(|h| match hex_to_bytes32(&h) {
                    Some(b) => Ok((h, b)),
                    None => Err(CellError::Store("invalid snapshot hash".into())),
                });
            match staged_hash {
                Ok((h, b)) => staged.push((i, cname.clone(), entry, h, b)),
                Err(e) => {
                    tracing::warn!(cell = %cname, error = %e, "snapshot persist failed before eviction");
                    failed_live.push((cname.clone(), Self::retry_delay(&entry.policy)));
                    self.entries.insert(cname.clone(), VatEntry::Live(entry));
                    results[i] = Some(Err(e));
                }
            }
        }
        if !staged.is_empty() {
            match self.store_flush() {
                Err(e) => {
                    let msg = e.to_string();
                    tracing::warn!(cells = staged.len(), error = %msg, "snapshot flush failed before eviction; all cells of the batch stay live");
                    for (i, cname, entry, _, _) in staged {
                        failed_live.push((cname.clone(), Self::retry_delay(&entry.policy)));
                        self.entries.insert(cname, VatEntry::Live(entry));
                        results[i] = Some(Err(CellError::Store(format!(
                            "snapshot flush failed before eviction: {msg}"
                        ))));
                    }
                }
                Ok(_) => {
                    let n = staged.len() as u64;
                    let mut packed: Vec<String> = Vec::with_capacity(staged.len());
                    for (i, cname, entry, h, snap) in staged {
                        self.entries.insert(
                            cname.clone(),
                            VatEntry::Stub(CellStub {
                                template: entry.template,
                                caps: std::sync::Arc::new(entry.caps),
                                policy: entry.policy,
                                snapshot: snap,
                                last_activity: entry.last_activity,
                            }),
                        );
                        packed.push(format!(
                            "{}={h}",
                            sieveplate_store::escape_turn_batch_value(&cname)
                        ));
                        tracing::debug!(cell = %cname, hash = %h, "cell evicted to store");
                        results[i] = Some(Ok(h));
                    }
                    if packed.len() > 1 {
                        let _ = self.log.append(
                            "cell.evict_batch",
                            vec![
                                ("vat".into(), self.name.clone()),
                                ("n".into(), packed.len().to_string()),
                                ("cells".into(), packed.join(";")),
                            ],
                        );
                    } else if let Some(one) = packed.first() {
                        if let Some((cname, h)) = one.split_once('=') {
                            let _ = self.log.append(
                                "cell.evict",
                                vec![
                                    ("cell".into(), cname.to_string()),
                                    ("vat".into(), self.name.clone()),
                                    ("snap".into(), h.to_string()),
                                ],
                            );
                        }
                    }
                    self.metrics.inc(crate::metrics::Ctr::Evictions, n);
                    self.metrics.count("evict_batches");
                    // The evictions are already durable (store flush above)
                    // and the stubs — the commit pointers — are published,
                    // so they stand; the `cell.evict` records are audit-only.
                    // A failed flush is still surfaced deliberately.
                    if let Err(e) = self.log.flush() {
                        self.metrics.count("log_flush_failed");
                        tracing::error!(
                            error = %e,
                            "cell.evict log flush failed (audit records may not be durable; evictions themselves are durable)"
                        );
                    }
                }
            }
        }
        for (cname, delay) in failed_live {
            self.schedule_retry(&cname, retry_at + delay);
        }
        results
            .into_iter()
            .map(|r| r.unwrap_or_else(|| Err(CellError::Store("evict: no result".into()))))
            .collect()
    }

    /// Wake the sleeping cells among the receivers of `waiting`, reading
    /// their states several at a time: one after another, each read of a
    /// disk is waited for by every message behind it. The turns themselves
    /// then run one by one and in order, as always. At most a batch of
    /// messages is looked at, so no more than that many states are in memory
    /// for it. A cell that cannot be woken stays asleep; its own turn tries
    /// again and reports why.
    pub(super) async fn wake_ahead(&mut self, waiting: &[Envelope]) {
        let mut names: HashSet<&str> = HashSet::new();
        let mut stubs: Vec<(String, CellStub)> = Vec::new();
        for env in waiting {
            let name = env.to.cell.as_str();
            if let Some(VatEntry::Stub(stub)) = self.entries.get(name) {
                if names.insert(name) {
                    stubs.push((name.to_string(), stub.clone()));
                }
            }
        }
        if stubs.len() < 2 {
            return;
        }
        let each = stubs.len().div_ceil(WAKE_THREADS);
        let mut readers = tokio::task::JoinSet::new();
        while !stubs.is_empty() {
            let part = stubs.split_off(stubs.len().saturating_sub(each));
            let registry = Arc::clone(&self.registry);
            let store = Arc::clone(&self.store);
            readers.spawn_blocking(move || {
                let rebuild = |(name, stub): (String, CellStub)| {
                    let started = Instant::now();
                    let cell = Self::rebuild_from_stub_parts(&registry, &store, &stub).ok()?;
                    Some((name, cell, started.elapsed().as_micros() as u64))
                };
                part.into_iter().filter_map(rebuild).collect::<Vec<_>>()
            });
        }
        let mut woken = Vec::new();
        while let Some(read) = readers.join_next().await {
            for (name, cell, us) in read.unwrap_or_default() {
                self.entries.insert(name.clone(), VatEntry::Live(cell));
                self.schedule(&name);
                self.metrics.sample(crate::metrics::Ser::WakeUs, us);
                woken.push((name, us));
            }
        }
        self.woke |= !woken.is_empty();
        self.log_wakes(woken);
    }

    /// The audit records of wakes: one for all of them. Best effort, like
    /// every wake record; recovery never reads them.
    pub(super) fn log_wakes(&self, woken: Vec<(String, u64)>) {
        let audited: Vec<(String, u64)> = woken
            .into_iter()
            .filter(|(name, _)| self.wake_audited(name))
            .collect();
        let _ = match audited.as_slice() {
            [] => return,
            [(name, us)] => self.log.append(
                "cell.wake",
                vec![("cell".into(), name.clone()), ("us".into(), us.to_string())],
            ),
            many => self.log.append(
                "cell.wake_batch",
                vec![
                    ("vat".into(), self.name.clone()),
                    ("n".into(), many.len().to_string()),
                    (
                        "cells".into(),
                        many.iter()
                            .map(|(name, us)| {
                                format!("{}={us}", sieveplate_store::escape_turn_batch_value(name))
                            })
                            .collect::<Vec<_>>()
                            .join(";"),
                    ),
                ],
            ),
        };
    }

    /// Cells were destroyed (`before`: how many there were): hand back the
    /// room they took.
    pub(super) fn give_back_room(&mut self, before: usize) {
        self.most_entries = self.most_entries.max(before);
        shrink_if_empty(&mut self.entries, &mut self.most_entries);
        let cells = self.entries.len();
        // Idle deadlines name cells that may be gone.
        if self.deadlines.len() > (4 * cells).max(4 * KEEP_ROOM) {
            let entries = &self.entries;
            self.deadlines.retain(|Reverse((t, name))| {
                matches!(entries.get(name), Some(VatEntry::Live(e)) if e.sched == Some(*t))
            });
            self.deadlines
                .shrink_to((2 * self.deadlines.len()).max(KEEP_ROOM));
        }
    }

    pub(super) fn rebuild_from_stub(&self, stub: &CellStub) -> Result<CellEntry, CellError> {
        Self::rebuild_from_stub_parts(&self.registry, &self.store, stub)
    }

    pub(super) fn rebuild_from_stub_parts(
        registry: &TemplateRegistry,
        store: &ContentStore,
        stub: &CellStub,
    ) -> Result<CellEntry, CellError> {
        let mut cell = registry.build(&stub.template)?;
        let restored =
            crate::cell::restore_from_store(&mut cell, store, &bytes_to_hex(&stub.snapshot))?
                .ok_or_else(|| CellError::Store("snapshot object missing".into()))?;
        let chain = cell.supports_delta().then(|| ChainPos::restored(restored));
        Ok(CellEntry {
            chain,
            cell,
            caps: (*stub.caps).clone(),
            policy: stub.policy.clone(),
            max_restarts: RestartPolicy::default().max_restarts,
            template: stub.template.clone(),
            last_snapshot: Some(stub.snapshot),
            last_activity: Instant::now(),
            fail_count: 0,
            sched: None,
        })
    }

    /// Supervisor respawn: rebuild from template + last persisted snapshot.
    /// A cell whose rollback AND respawn failed: its memory may hold a
    /// failed turn's partial changes, so it must not stay live (review
    /// I4). With a committed snapshot it becomes a sleeping stub on that
    /// snapshot (a later message wakes it from committed state); without
    /// one (it never committed) it is removed from the vat.
    pub(super) fn fault_cell(&mut self, cname: &str, why: &CellError) {
        let Some(VatEntry::Live(entry)) = self.entries.remove(cname) else {
            return;
        };
        let snapshot = entry.last_snapshot;
        if let Some(snap) = snapshot {
            self.entries.insert(
                cname.to_string(),
                VatEntry::Stub(CellStub {
                    template: entry.template,
                    caps: std::sync::Arc::new(entry.caps),
                    policy: entry.policy,
                    snapshot: snap,
                    last_activity: entry.last_activity,
                }),
            );
        }
        let _ = self.log.append(
            "cell.fault",
            vec![
                ("cell".into(), cname.to_string()),
                ("error".into(), why.to_string()),
                (
                    "action".into(),
                    if snapshot.is_some() {
                        "sleep"
                    } else {
                        "remove"
                    }
                    .into(),
                ),
            ],
        );
        tracing::error!(
            cell = %cname,
            error = %why,
            "rollback and respawn both failed; cell taken out of service"
        );
    }

    pub(super) async fn respawn(&mut self, cname: &str) -> Result<(), CellError> {
        let (template, last_snapshot) = {
            let e = self
                .live_entry(cname)
                .ok_or(CellError::NotFound(cname.into()))?;
            (e.template.clone(), e.last_snapshot)
        };
        let mut cell = self.registry.build(&template)?;
        let mut last_snapshot_new = None;
        let mut chain = None;
        if let Some(h) = &last_snapshot {
            if let Some(r) =
                crate::cell::restore_from_store(&mut cell, &self.store, &bytes_to_hex(h))?
            {
                last_snapshot_new = Some(*h);
                chain = cell.supports_delta().then(|| ChainPos::restored(r));
            }
        }
        if let Some(VatEntry::Live(entry)) = self.entries.get_mut(cname) {
            entry.cell = cell;
            entry.chain = chain;
            entry.fail_count = 0;
            entry.last_snapshot = last_snapshot_new;
            entry.last_activity = Instant::now();
        }
        let _ = self.log.append(
            "cell.restore",
            vec![
                ("cell".into(), cname.to_string()),
                (
                    "hash".into(),
                    last_snapshot.map(|b| bytes_to_hex(&b)).unwrap_or_default(),
                ),
            ],
        );
        tracing::info!(cell = %cname, "supervisor respawned cell from template");
        Ok(())
    }
}
