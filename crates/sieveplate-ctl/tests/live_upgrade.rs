//! Live version migration: sleeping cells adopt a new template version on
//! wake, live cells at a turn boundary, state goes through the template's
//! `migrate` hook, and in-flight calls complete exactly once.

use std::sync::Arc;
use std::time::Duration;

use sieveplate_core::{BoxedCell, Cell, CellError, Envelope, Port, TurnCtx};
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation, VersionedTemplate};

/// v1 state: count (u64). v2 state: count (u64) + migrations (u32).
/// Replies to "add" with (version, count) so callers see who served them.
struct Ctr {
    version: u32,
    count: u64,
    migrations: u32,
}

#[async_trait::async_trait]
impl Cell for Ctr {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        match env.kind.as_str() {
            "add" => self.count += 1,
            "get" | "migrations" => {}
            k => return Err(CellError::Other(format!("unknown verb {k}"))),
        }
        let mut r = self.version.to_le_bytes().to_vec();
        r.extend_from_slice(&self.count.to_le_bytes());
        r.extend_from_slice(&self.migrations.to_le_bytes());
        ctx.set_reply(r);
        Ok(())
    }
    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        let mut b = self.count.to_le_bytes().to_vec();
        if self.version >= 2 {
            b.extend_from_slice(&self.migrations.to_le_bytes());
        }
        Ok(b)
    }
    fn restore(&mut self, d: &[u8]) -> Result<(), CellError> {
        self.count = u64::from_le_bytes(d[..8].try_into().map_err(|_| CellError::Poison)?);
        if self.version >= 2 {
            self.migrations =
                u32::from_le_bytes(d[8..12].try_into().map_err(|_| CellError::Poison)?);
        }
        Ok(())
    }
}

struct Tpl(u32);
impl VersionedTemplate for Tpl {
    fn version(&self) -> u32 {
        self.0
    }
    fn build(&self) -> Result<BoxedCell, CellError> {
        Ok(Box::new(Ctr {
            version: self.0,
            count: 0,
            migrations: 0,
        }))
    }
    fn migrate(&self, from: u32, state: Vec<u8>) -> Result<Vec<u8>, CellError> {
        // v1 → v2/v3: append a migration counter; v2 → v3: bump it.
        let mut out = state[..8].to_vec();
        let m = if from == 1 {
            1
        } else {
            u32::from_le_bytes(state[8..12].try_into().unwrap()) + 1
        };
        out.extend_from_slice(&m.to_le_bytes());
        Ok(out)
    }
}

fn host(tag: &str) -> Host {
    let r = std::env::temp_dir().join(format!("sp-upgrade-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&r);
    Host::start(
        HostConfig {
            host: "h".into(),
            vats: vec!["core".into()],
            mailbox_capacity: 4096,
            worker_exe: None,
            drain_on_shutdown: true,
            max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
        },
        &r,
    )
    .unwrap()
}

fn spec(name: &str) -> CellSpec {
    CellSpec {
        name: name.into(),
        vat: "core".into(),
        template: "test:ctr".into(),
        caps: vec![],
        sleep_after_ms: None,
        persist_on_turn: true,
        max_restarts: 3,
        isolation: Isolation::Thread,
        sandbox: Default::default(),
        audit: Default::default(),
    }
}

fn decode(b: &[u8]) -> (u32, u64, u32) {
    (
        u32::from_le_bytes(b[..4].try_into().unwrap()),
        u64::from_le_bytes(b[4..12].try_into().unwrap()),
        u32::from_le_bytes(b[12..16].try_into().unwrap()),
    )
}

async fn call(h: &Host, c: &str, kind: &str) -> (u32, u64, u32) {
    decode(
        &h.fabric
            .call(
                Port::new("h", "core", c),
                kind,
                vec![],
                Duration::from_secs(10),
            )
            .await
            .unwrap(),
    )
}

#[tokio::test]
async fn live_upgrade_in_flight_calls_exactly_once() {
    let h = Arc::new(host("live"));
    h.deploy_template("test:ctr", Arc::new(Tpl(1))).unwrap();
    h.create_cell(&spec("c")).await.unwrap();
    const N: usize = 300;
    let mut calls = Vec::new();
    for i in 0..N {
        let h2 = Arc::clone(&h);
        calls.push(tokio::spawn(async move { call(&h2, "c", "add").await }));
        if i == N / 2 {
            h.deploy_template("test:ctr", Arc::new(Tpl(2))).unwrap();
        }
    }
    let mut counts = Vec::new();
    for c in calls {
        let (_v, count, _) = c.await.unwrap();
        counts.push(count);
    }
    // Every add applied exactly once: replies carry each count 1..=N once.
    counts.sort();
    assert_eq!(counts, (1..=N as u64).collect::<Vec<_>>());
    let (v, count, migrations) = call(&h, "c", "get").await;
    assert_eq!((v, count, migrations), (2, N as u64, 1));
    // Deploying an older or equal version is refused.
    assert!(h.deploy_template("test:ctr", Arc::new(Tpl(2))).is_err());
}

#[tokio::test]
async fn live_upgrade_sleeping_cell_adopts_on_wake() {
    let h = host("sleep");
    h.deploy_template("test:ctr", Arc::new(Tpl(1))).unwrap();
    h.create_cell(&spec("s")).await.unwrap();
    for _ in 0..5 {
        call(&h, "s", "add").await;
    }
    h.scale_to_zero("core", "s").await.unwrap();
    // Two deploys while asleep: wake migrates 1 → 3 in one hop.
    h.deploy_template("test:ctr", Arc::new(Tpl(2))).unwrap();
    h.deploy_template("test:ctr", Arc::new(Tpl(3))).unwrap();
    let (v, count, migrations) = call(&h, "s", "get").await;
    assert_eq!((v, count, migrations), (3, 5, 1));
    // A rolled-back turn on the new version keeps the migrated state.
    assert!(h
        .fabric
        .call(
            Port::new("h", "core", "s"),
            "bogus",
            vec![],
            Duration::from_secs(5)
        )
        .await
        .is_err());
    assert_eq!(call(&h, "s", "get").await, (3, 5, 1));
    assert_eq!(h.versions.current("test:ctr"), Some(3));
}
