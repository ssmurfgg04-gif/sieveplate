//! The vat's control plane: inject, evict, snapshot, status and other VatCtrl handling (split out of `vat.rs`, review N6).

use super::*;

impl Vat {
    // -----------------------------------------------------------------
    // Control plane
    // -----------------------------------------------------------------
    /// Returns true when the vat should exit.
    pub(super) async fn handle_ctrl(&mut self, c: VatCtrl) -> bool {
        let side = {
            let mut q = self.side.lock().unwrap_or_else(|p| p.into_inner());
            std::mem::take(&mut *q)
        };
        for r in side {
            self.serve_aside(r);
        }
        match c {
            VatCtrl::Inject {
                name,
                template,
                cell,
                caps,
                policy,
                restart,
                reply,
            } => {
                let existed = self.entries.remove(&name).is_some();
                // What `schedule` does for a fresh entry, done before the
                // insert so the name moves into the map instead of being
                // cloned for it.
                let now = Instant::now();
                let sched = policy.idle_policy().map(|idle| now + idle.after);
                if let Some(d) = sched {
                    self.deadlines.push(Reverse((d, name.clone())));
                }
                if !existed {
                    let _ = self.log.append_attrs("cell.create", &[("cell", &name)]);
                }
                self.entries.insert(
                    name,
                    VatEntry::Live(CellEntry {
                        cell,
                        caps,
                        policy,
                        max_restarts: restart.max_restarts,
                        template,
                        last_snapshot: None,
                        chain: None,
                        last_activity: now,
                        fail_count: 0,
                        sched,
                    }),
                );
                let _ = reply.send(Ok(()));
                false
            }
            VatCtrl::RecoverStub {
                name,
                template,
                caps,
                policy,
                snapshot,
                reply,
            } => {
                let res = self.recover_stub(RecoveredStub {
                    name,
                    template,
                    caps,
                    policy,
                    snapshot,
                });
                let _ = reply.send(res);
                false
            }
            VatCtrl::RestoreStash {
                tx,
                cell,
                rollback,
                reply,
            } => {
                let res = if self.store.has(&rollback) {
                    self.tx_stash.insert((tx, cell), rollback);
                    Ok(())
                } else {
                    Err(CellError::NotFound(format!("rollback object {rollback}")))
                };
                let _ = reply.send(res);
                false
            }
            VatCtrl::Evict { name, reply } => {
                if let Some(VatEntry::Stub(stub)) = self.entries.get(&name) {
                    // Already asleep: report its snapshot hash.
                    let h = bytes_to_hex(&stub.snapshot);
                    let _ = reply.send(Ok(h));
                } else {
                    let _ = reply.send(self.evict(&name).await);
                }
                false
            }
            VatCtrl::EvictMany { names, reply } => {
                let _ = reply.send(self.evict_batch(&names).await);
                false
            }
            VatCtrl::WakeMany { names, reply } => {
                // Fast path: sequential wake preserves all existing semantics
                // (including duplicate names). Parallelise only the common case:
                // >1 unique stub wakes, no duplicates.
                let mut seen: HashSet<&str> = HashSet::new();
                let mut has_dups = false;
                let mut stub_count = 0usize;
                for n in &names {
                    if !seen.insert(n.as_str()) {
                        has_dups = true;
                    }
                    if matches!(self.entries.get(n.as_str()), Some(VatEntry::Stub(_))) {
                        stub_count += 1;
                    }
                }
                if has_dups || stub_count <= 1 {
                    let mut out = Vec::with_capacity(names.len());
                    let mut packed: Vec<String> = Vec::new();
                    for name in &names {
                        let started = Instant::now();
                        match self.wake_if_sleeping(name) {
                            Ok(WakeOutcome::Woke) => {
                                let us = started.elapsed().as_micros() as u64;
                                self.metrics.sample(crate::metrics::Ser::WakeUs, us);
                                if self.wake_audited(name) {
                                    packed.push(format!(
                                        "{}={us}",
                                        sieveplate_store::escape_turn_batch_value(name)
                                    ));
                                }
                                out.push(Ok(us));
                            }
                            Ok(WakeOutcome::AlreadyLive) => out.push(Ok(0)),
                            Ok(WakeOutcome::Unknown) => {
                                out.push(Err(CellError::NotFound(name.clone())))
                            }
                            Err(e) => out.push(Err(e)),
                        }
                    }
                    if packed.len() > 1 {
                        let _ = self.log.append(
                            "cell.wake_batch",
                            vec![
                                ("vat".into(), self.name.clone()),
                                ("n".into(), packed.len().to_string()),
                                ("cells".into(), packed.join(";")),
                            ],
                        );
                    } else if let Some(one) = packed.first() {
                        if let Some((cname, us)) = one.split_once('=') {
                            let _ = self.log.append(
                                "cell.wake",
                                vec![
                                    ("cell".into(), cname.to_string()),
                                    ("us".into(), us.to_string()),
                                ],
                            );
                        }
                    }
                    let _ = reply.send(out);
                } else {
                    // Parallel rebuild: identify stubs/live/unknown in input order,
                    // rebuild stubs on blocking threads, then apply on this vat task.
                    enum WakeSlot {
                        AlreadyLive,
                        Unknown(String),
                        Stub(String, CellStub),
                    }
                    let mut slots: Vec<WakeSlot> = Vec::with_capacity(names.len());
                    let mut stub_idxs: Vec<usize> = Vec::new();
                    for name in &names {
                        match self.entries.get(name) {
                            Some(VatEntry::Live(_)) => slots.push(WakeSlot::AlreadyLive),
                            // The stub stays until the cell is there: one
                            // whose state cannot be read stays asleep.
                            Some(VatEntry::Stub(stub)) => {
                                stub_idxs.push(slots.len());
                                slots.push(WakeSlot::Stub(name.clone(), stub.clone()));
                            }
                            None => slots.push(WakeSlot::Unknown(name.clone())),
                        }
                    }

                    let mut rebuilt: Vec<(usize, Result<CellEntry, CellError>, u128)> =
                        Vec::with_capacity(stub_idxs.len());
                    let mut joins = tokio::task::JoinSet::new();
                    for idx in stub_idxs {
                        if let WakeSlot::Stub(_, ref stub) = slots[idx] {
                            let registry = Arc::clone(&self.registry);
                            let store = Arc::clone(&self.store);
                            let stub = stub.clone();
                            joins.spawn_blocking(move || {
                                let started = Instant::now();
                                let r = Self::rebuild_from_stub_parts(&registry, &store, &stub);
                                (idx, r, started.elapsed().as_micros())
                            });
                        }
                    }
                    while let Some(res) = joins.join_next().await {
                        match res {
                            Ok(v) => rebuilt.push(v),
                            Err(e) => {
                                tracing::error!(error = %e, "wake rebuild task failed");
                            }
                        }
                    }
                    rebuilt.sort_by_key(|(idx, _, _)| *idx);

                    let mut apply: HashMap<usize, Result<u64, CellError>> = HashMap::new();
                    let mut packed: Vec<String> = Vec::new();
                    for (idx, r, us) in rebuilt {
                        match r {
                            Ok(entry) => {
                                let cname = match &slots[idx] {
                                    WakeSlot::Stub(n, _) => n.clone(),
                                    _ => String::new(),
                                };
                                self.entries.insert(cname.clone(), VatEntry::Live(entry));
                                self.schedule(&cname);
                                let us = us as u64;
                                self.metrics.sample(crate::metrics::Ser::WakeUs, us);
                                if self.wake_audited(&cname) {
                                    packed.push(format!(
                                        "{}={us}",
                                        sieveplate_store::escape_turn_batch_value(&cname)
                                    ));
                                }
                                apply.insert(idx, Ok(us));
                            }
                            Err(e) => {
                                apply.insert(idx, Err(e));
                            }
                        }
                    }

                    let mut out = Vec::with_capacity(slots.len());
                    for (i, slot) in slots.iter().enumerate() {
                        match slot {
                            WakeSlot::AlreadyLive => out.push(Ok(0)),
                            WakeSlot::Unknown(name) => {
                                out.push(Err(CellError::NotFound(name.clone())))
                            }
                            WakeSlot::Stub(_, _) => {
                                out.push(apply.remove(&i).unwrap_or_else(|| {
                                    Err(CellError::Store("wake rebuild missing result".into()))
                                }));
                            }
                        }
                    }

                    if packed.len() > 1 {
                        let _ = self.log.append(
                            "cell.wake_batch",
                            vec![
                                ("vat".into(), self.name.clone()),
                                ("n".into(), packed.len().to_string()),
                                ("cells".into(), packed.join(";")),
                            ],
                        );
                    } else if let Some(one) = packed.first() {
                        if let Some((cname, us)) = one.split_once('=') {
                            let _ = self.log.append(
                                "cell.wake",
                                vec![
                                    ("cell".into(), cname.to_string()),
                                    ("us".into(), us.to_string()),
                                ],
                            );
                        }
                    }
                    let _ = reply.send(out);
                }
                false
            }
            VatCtrl::CreateMany { cells, reply } => {
                let _ = reply.send(self.create_batch(cells));
                false
            }
            VatCtrl::Destroy { name, reply } => {
                let gone = self.entries.remove(&name).is_some();
                self.posts.remove(&name);
                let _ = reply.send(if gone {
                    Ok(())
                } else {
                    Err(CellError::NotFound(name))
                });
                false
            }
            VatCtrl::DestroyMany { names, reply } => {
                let _ = reply.send(self.destroy_batch(&names));
                false
            }
            VatCtrl::Snapshot { name, reply } => {
                let res = match self.live_entry(&name) {
                    Some(entry) => entry.cell.snapshot().and_then(|b| {
                        let h = sieveplate_store::put_snapshot_deferred(&self.store, &b)
                            .map_err(CellError::from)?;
                        self.store.flush().map_err(CellError::from)?;
                        Ok(h)
                    }),
                    None => Err(CellError::NotFound(name.clone())),
                };
                let _ = reply.send(res);
                false
            }
            VatCtrl::ExportState { name, reply } => {
                let res = self.export_one(&name);
                let _ = reply.send(res);
                false
            }
            VatCtrl::ExportSubtree { root, reply } => {
                let _ = reply.send(self.export_subtree(&root));
                false
            }
            VatCtrl::Status { reply } => {
                let _ = reply.send(VatStatus {
                    name: self.name.clone(),
                    active: self
                        .entries
                        .iter()
                        .filter_map(|(n, e)| match e {
                            VatEntry::Live(_) => Some(n.clone()),
                            VatEntry::Stub(_) => None,
                        })
                        .collect(),
                    sleeping: self
                        .entries
                        .iter()
                        .filter_map(|(n, e)| match e {
                            VatEntry::Stub(_) => Some(n.clone()),
                            VatEntry::Live(_) => None,
                        })
                        .collect(),
                });
                false
            }
            VatCtrl::Settle { reply } => {
                let _ = reply.send(self.settle());
                false
            }
            VatCtrl::Shutdown { reply } => {
                self.shutdown_ack = Some(reply);
                true
            }
        }
    }

    fn recover_stub(&mut self, s: RecoveredStub) -> Result<(), CellError> {
        if self.entries.contains_key(&s.name) {
            let e = format!("cell {} already present", s.name);
            return Err(CellError::Store(e));
        }
        let snapshot = hex_to_bytes32(&s.snapshot)
            .ok_or_else(|| CellError::Store(format!("invalid snapshot hash {}", s.snapshot)))?;
        self.entries.insert(
            s.name,
            VatEntry::Stub(CellStub {
                template: s.template,
                caps: std::sync::Arc::new(s.caps),
                policy: s.policy,
                snapshot,
                last_activity: Instant::now(),
            }),
        );
        Ok(())
    }

    fn serve_aside(&mut self, r: SideRequest) {
        match r {
            SideRequest::Export { names, reply } => {
                let export = |n: &String| (self.export_with_state(n), self.posts.get(n).cloned());
                let _ = reply.send(names.iter().map(export).collect());
            }
            SideRequest::RecoverStubs { stubs, reply } => {
                let done = stubs.into_iter().map(|s| self.recover_stub(s)).collect();
                let _ = reply.send(done);
            }
            SideRequest::SetPost { name, post } => {
                self.posts.insert(name, post);
            }
            SideRequest::SettlePost {
                name,
                birth,
                to,
                through,
            } => {
                if let Some(p) = self.posts.get_mut(&name).filter(|p| p.birth == birth) {
                    p.settle(&to, through);
                }
            }
        }
    }

    /// The failure of `cause`, for whoever sent it. It carries the id of
    /// the promise the sender waits on, as a reply would: that is what
    /// fails the call there.
    pub(super) fn fault_env(&self, cause: &Envelope, reason: String) -> Envelope {
        let mut env = Envelope::new(
            cause
                .from
                .clone()
                .unwrap_or_else(|| Port::new(&self.host, &self.name, "")),
            Envelope::KIND_FAULT,
            reason.into_bytes(),
        );
        env.from = Some(Port::new(&self.host, &self.name, cause.to.cell.clone()));
        if let Some(pid) = cause.reply_to {
            env.id = pid;
        }
        env
    }

    /// `__ping`: ensure the target cell is in memory (waking it from the
    /// store if sleeping) and reply `pong` — a handler-free wake probe.
    pub(super) async fn handle_ping(&mut self, env: Envelope) {
        let started = Instant::now();
        let cname = env.to.cell.to_string();
        match self.wake_if_sleeping(&cname) {
            Ok(WakeOutcome::Woke) => {
                self.metrics
                    .record_us("wake_us", started.elapsed().as_micros() as u64);
                if self.wake_audited(&cname) {
                    let _ = self.log.append(
                        "cell.wake",
                        vec![
                            ("cell".into(), cname.clone()),
                            ("us".into(), started.elapsed().as_micros().to_string()),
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
        let reply = Envelope {
            id: env.reply_to.unwrap_or_else(crate::ids::next_id),
            from: Some(Port::new(&self.host, &self.name, cname)),
            to: env
                .from
                .clone()
                .unwrap_or_else(|| Port::new(&self.host, &self.name, "")),
            reply_to: None,
            depends_on: None,
            kind: Envelope::KIND_REPLY.into(),
            payload: b"pong".to_vec(),
            ttl: crate::MAX_HOPS,
            dedup: None,
        };
        let _ = self.fabric.deliver(reply).await;
    }
}
