//! The smallest useful Sieveplate program: one custom cell (actor).
//!
//! An account cell takes `deposit` and `withdraw` messages. A withdraw
//! that would overdraw returns an error, so the whole turn rolls back.
//! The cell is then put to sleep (state written to the content store,
//! nothing left in memory) and woken by the next message.
//!
//! Run: cargo run -p sieveplate-engine --no-default-features --example hello_cell
//!
//! The README shows this file between its `hello_cell` markers, and CI
//! checks that the two stay the same.

// README:hello_cell:start
use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use sieveplate_core::{BoxedCell, Cell, CellError, CellFactory, Envelope, Port, TurnCtx};
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};

/// A cell is a plain struct. Its state must round-trip through bytes.
#[derive(Default)]
struct Account {
    balance: u64,
    withdrawals: u64,
}

#[async_trait]
impl Cell for Account {
    // One message = one transactional turn. Returning Err rolls back
    // every change the turn made, as if the message never arrived.
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        let amount = || u64::from_le_bytes(env.payload[..8].try_into().unwrap());
        match env.kind.as_str() {
            "deposit" => self.balance += amount(),
            "withdraw" => {
                self.withdrawals += 1; // changed first...
                if amount() > self.balance {
                    // ...so refusing here also undoes the line above
                    return Err(CellError::Other("insufficient funds".into()));
                }
                self.balance -= amount();
            }
            "read" => ctx.set_reply(self.snapshot()?),
            other => return Err(CellError::Other(format!("unknown message {other}"))),
        }
        Ok(())
    }

    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        Ok([self.balance.to_le_bytes(), self.withdrawals.to_le_bytes()].concat())
    }

    fn restore(&mut self, data: &[u8]) -> Result<(), CellError> {
        self.balance = u64::from_le_bytes(data[..8].try_into().unwrap());
        self.withdrawals = u64::from_le_bytes(data[8..16].try_into().unwrap());
        Ok(())
    }
}

struct AccountFactory;

impl CellFactory for AccountFactory {
    fn build(&self) -> Result<BoxedCell, CellError> {
        Ok(Box::<Account>::default())
    }
    fn descriptor(&self) -> String {
        "account/v1".into()
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = std::env::temp_dir().join(format!("hello-cell-{}", std::process::id()));
    let host = Host::start(HostConfig::named("hello"), &root)?;
    host.registry
        .register("app:account", Arc::new(AccountFactory));

    host.create_cell(&CellSpec {
        name: "alice".into(),
        vat: "core".into(),
        template: "app:account".into(),
        caps: vec![],
        sleep_after_ms: None,
        persist_on_turn: true, // every committed turn is written to disk
        max_restarts: 3,
        isolation: Isolation::Thread,
        sandbox: Default::default(),
        audit: Default::default(),
    })
    .await?;

    let alice = Port::new("hello", "core", "alice");
    let ask = |kind: &'static str, n: u64| {
        let (host, alice) = (&host, alice.clone());
        async move {
            host.fabric
                .call(
                    alice,
                    kind,
                    n.to_le_bytes().to_vec(),
                    Duration::from_secs(5),
                )
                .await
        }
    };
    let show = |r: Vec<u8>| {
        let n = |i: usize| u64::from_le_bytes(r[i..i + 8].try_into().unwrap());
        format!("balance={} withdrawals={}", n(0), n(8))
    };

    ask("deposit", 100).await?;
    let refused = ask("withdraw", 500).await; // overdraw: the turn rolls back
    println!("withdraw 500: {}", refused.unwrap_err());
    println!("{}", show(ask("read", 0).await?)); // balance=100 withdrawals=0

    host.scale_to_zero("core", "alice").await?; // asleep: state on disk only
    println!("{}", show(ask("read", 0).await?)); // woken by the message: same state

    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}
// README:hello_cell:end
