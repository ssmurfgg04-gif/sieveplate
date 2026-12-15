//! SenderCell — a cell that forwards a payload to a target port.
//!
//! Purpose-built fixture for the durable-outbox tests: a committed send to
//! an unreachable peer exercises the relay handoff, retry loop and boot
//! recovery path end to end.
//!
//! Verbs:
//! - `send`: payload = `target_port + "\n" + body` → forwards `body` to the
//!   target with kind `add` (so `builtin:counter` can be the receiver).
//!   Requires a SEND capability for the target.
//! - `sent`: empty payload → reply with the number of sends (u64 LE).

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use sieveplate_core::{Cell, CellError, CellFactory, Envelope, TurnCtx};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SenderState {
    pub sent: u64,
}

pub struct SenderCell {
    pub state: SenderState,
}

#[async_trait]
impl Cell for SenderCell {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        match env.kind.as_str() {
            "send" => {
                let split = env
                    .payload
                    .iter()
                    .position(|b| *b == b'\n')
                    .ok_or_else(|| CellError::Other("sender: payload missing target".into()))?;
                let target = std::str::from_utf8(&env.payload[..split])
                    .map_err(|e| CellError::Other(format!("sender: bad target port: {e}")))?
                    .trim()
                    .to_string();
                let body = env.payload[split + 1..].to_vec();
                ctx.send(&target, "add", body)?;
                self.state.sent += 1;
            }
            "sent" => ctx.set_reply(self.state.sent.to_le_bytes().to_vec()),
            other => return Err(CellError::Other(format!("sender: unknown verb '{other}'"))),
        }
        Ok(())
    }

    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        bincode::serialize(&self.state).map_err(|e| CellError::Other(e.to_string()))
    }

    fn restore(&mut self, data: &[u8]) -> Result<(), CellError> {
        self.state = bincode::deserialize(data).map_err(|e| CellError::Other(e.to_string()))?;
        Ok(())
    }
}

pub struct SenderFactory;

impl CellFactory for SenderFactory {
    fn build(&self) -> Result<sieveplate_core::BoxedCell, CellError> {
        Ok(Box::new(SenderCell {
            state: SenderState::default(),
        }))
    }

    fn descriptor(&self) -> String {
        "sender/v1/{state:{sent:u64},verbs:[send,sent]}".into()
    }
}
