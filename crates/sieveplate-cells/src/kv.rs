//! KvCell — a small key/value store; bigger state for snapshot benchmarks.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use sieveplate_core::{Cell, CellError, CellFactory, Envelope, TurnCtx};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct KvState {
    pub map: BTreeMap<String, String>,
}

pub struct KvCell {
    pub state: KvState,
    /// Incremental-state tracking (durable delta commits): for every key
    /// touched since `delta_begin`, its value BEFORE the first touch
    /// (`None` = absent). `None` = not tracking.
    track: Option<BTreeMap<String, Option<String>>>,
}

/// One key's change in a kv delta: `Some(v)` = set, `None` = delete.
type KvDelta = Vec<(String, Option<String>)>;

impl KvCell {
    pub fn new(state: KvState) -> Self {
        KvCell { state, track: None }
    }

    fn touch(&mut self, k: &str) {
        if let Some(t) = &mut self.track {
            if !t.contains_key(k) {
                t.insert(k.to_string(), self.state.map.get(k).cloned());
            }
        }
    }
}

#[async_trait]
impl Cell for KvCell {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        match env.kind.as_str() {
            "put" => {
                // payload: json {"k": "...", "v": "..."}
                let v: serde_json::Value = serde_json::from_slice(&env.payload)
                    .map_err(|e| CellError::Other(format!("put payload: {e}")))?;
                let k = v
                    .get("k")
                    .and_then(|x| x.as_str())
                    .ok_or_else(|| CellError::Other("put missing 'k'".into()))?
                    .to_string();
                let val = v
                    .get("v")
                    .and_then(|x| x.as_str())
                    .unwrap_or_default()
                    .to_string();
                self.touch(&k);
                self.state.map.insert(k, val);
            }
            "get" => {
                let k = String::from_utf8(env.payload.clone())
                    .map_err(|_| CellError::Other("get payload must be utf-8 key".into()))?;
                let v = self.state.map.get(&k).cloned().unwrap_or_default();
                ctx.set_reply(v.into_bytes());
            }
            "del" => {
                let k = String::from_utf8(env.payload.clone()).unwrap_or_default();
                self.touch(&k);
                self.state.map.remove(&k);
            }
            "scan" => {
                // payload: json {"prefix": "...", "limit": N} — lexicographic
                // range scan over keys with prefix (BTreeMap order), at most
                // limit entries (default 1000, cap 10000). Reply: JSON
                // [[key, value], ...] sorted by key.
                let v: serde_json::Value = serde_json::from_slice(&env.payload)
                    .map_err(|e| CellError::Other(format!("scan payload: {e}")))?;
                let prefix = v.get("prefix").and_then(|x| x.as_str()).unwrap_or("");
                let limit = v
                    .get("limit")
                    .and_then(|x| x.as_u64())
                    .unwrap_or(1000)
                    .min(10000) as usize;
                let mut out: Vec<(String, String)> = Vec::new();
                for (k, val) in self.state.map.range(prefix.to_string()..) {
                    if !k.starts_with(prefix) {
                        break;
                    }
                    out.push((k.clone(), val.clone()));
                    if out.len() >= limit {
                        break;
                    }
                }
                ctx.set_reply(
                    serde_json::to_vec(&out).map_err(|e| CellError::Other(e.to_string()))?,
                );
            }
            "len" => {
                ctx.set_reply((self.state.map.len() as u64).to_le_bytes().to_vec());
            }
            other => return Err(CellError::Other(format!("kv: unknown verb '{other}'"))),
        }
        Ok(())
    }

    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        bincode::serialize(&self.state).map_err(|e| CellError::Other(e.to_string()))
    }

    fn restore(&mut self, data: &[u8]) -> Result<(), CellError> {
        self.state = bincode::deserialize(data).map_err(|e| CellError::Other(e.to_string()))?;
        self.track = None;
        Ok(())
    }

    fn supports_delta(&self) -> bool {
        true
    }

    fn delta_begin(&mut self) -> bool {
        match &mut self.track {
            Some(t) => t.clear(),
            None => self.track = Some(BTreeMap::new()),
        }
        true
    }

    fn take_delta(&mut self) -> Option<Result<sieveplate_core::CellDelta, CellError>> {
        if let Err(e) = sieveplate_store::failpoint::check("kv.take_delta") {
            // Test-only injection (unarmed in production).
            self.track.as_mut()?.clear();
            return Some(Err(CellError::Other(e)));
        }
        let t = std::mem::take(self.track.as_mut()?);
        let mut redo: KvDelta = Vec::with_capacity(t.len());
        let mut undo: KvDelta = Vec::with_capacity(t.len());
        for (k, old) in t {
            let new = self.state.map.get(&k).cloned();
            if new == old {
                continue; // touched but unchanged: nothing to commit
            }
            redo.push((k.clone(), new));
            undo.push((k, old));
        }
        if redo.is_empty() {
            // Contract: empty redo = nothing changed (no state object).
            return Some(Ok(sieveplate_core::CellDelta::default()));
        }
        let enc = |d: &KvDelta| bincode::serialize(d).map_err(|e| CellError::Other(e.to_string()));
        Some(
            enc(&redo)
                .and_then(|r| enc(&undo).map(|u| sieveplate_core::CellDelta { redo: r, undo: u })),
        )
    }

    fn apply_delta(&mut self, delta: &[u8]) -> Result<(), CellError> {
        let d: KvDelta =
            bincode::deserialize(delta).map_err(|e| CellError::Other(format!("kv delta: {e}")))?;
        for (k, v) in d {
            match v {
                Some(v) => {
                    self.state.map.insert(k, v);
                }
                None => {
                    self.state.map.remove(&k);
                }
            }
        }
        Ok(())
    }
}

pub struct KvFactory;

impl CellFactory for KvFactory {
    fn build(&self) -> Result<sieveplate_core::BoxedCell, CellError> {
        Ok(Box::new(KvCell::new(KvState::default())))
    }

    fn descriptor(&self) -> String {
        "kv/v1/{state:{map:{string:string}},verbs:[put,get,del,len,scan]}".into()
    }
}
