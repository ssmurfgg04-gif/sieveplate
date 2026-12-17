//! Modbus TCP read-only sense: poll holding registers (function 0x03)
//! from a device and emit one [`Signal`] per successful poll.
//!
//! Hand-rolled MBAP framing over raw TCP, no extra dependencies:
//! request/response codec ([`build_read_holding_request`],
//! [`parse_read_holding_response`]) is pure and unit-tested, and the
//! poller ([`spawn_modbus_tcp`]) follows the same spawn-and-channel
//! pattern as the timer/TCP/file sources in `sources.rs`.
//!
//! Scope, stated plainly: read-only, one holding-register block per
//! poll, no writes/coils/discrete inputs, no TLS. Each signal payload
//! is JSON text: `{"unit":7,"address":256,"values":[4660,255]}`.
//! Polling is period-driven by design (a Modbus device has no
//! server-push), with reconnect-on-error backoff of one period.

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::sources::{Signal, SignalTx};

/// Function code: read holding registers.
pub const FUNC_READ_HOLDING: u8 = 0x03;
/// Modbus exception responses set the function code's high bit.
pub const FUNC_EXCEPTION: u8 = 0x83;

/// Device polling configuration.
#[derive(Debug, Clone)]
pub struct ModbusConfig {
    /// Device address as `host:port` (Modbus TCP default port is 502).
    pub addr: String,
    /// Modbus unit id.
    pub unit_id: u8,
    /// First holding-register address to read.
    pub address: u16,
    /// Number of registers to read per poll (protocol max is 125).
    pub count: u16,
    /// Poll interval in milliseconds.
    pub period_ms: u64,
}

impl ModbusConfig {
    pub fn new(addr: &str) -> Self {
        ModbusConfig {
            addr: addr.to_string(),
            unit_id: 1,
            address: 0,
            count: 1,
            period_ms: 1000,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ModbusError {
    #[error("modbus frame too short: {0} bytes")]
    TooShort(usize),
    #[error("modbus transaction id mismatch: expected {expected}, got {got}")]
    TransactionMismatch { expected: u16, got: u16 },
    #[error("modbus protocol id mismatch: expected 0, got {0}")]
    ProtocolMismatch(u16),
    #[error("modbus unit id mismatch: expected {expected}, got {got}")]
    UnitMismatch { expected: u8, got: u8 },
    #[error("modbus device exception code {0}")]
    Exception(u8),
    #[error("modbus unexpected function code {0:#04x}")]
    UnexpectedFunction(u8),
    #[error("modbus odd byte count {0}")]
    OddByteCount(u8),
    #[error("modbus byte count mismatch: expected {expected}, got {got}")]
    ByteCountMismatch { expected: u16, got: u8 },
    #[error(
        "modbus length field mismatch: declared {expected} following bytes, frame carries {got}"
    )]
    LengthMismatch { expected: usize, got: usize },
    #[error("modbus io error: {0}")]
    Io(String),
}

/// Build an MBAP-framed `Read Holding Registers` (0x03) request:
/// transaction id, protocol id 0, length 6, unit id, function, address,
/// count. All multi-byte fields are big-endian.
pub fn build_read_holding_request(tid: u16, unit_id: u8, address: u16, count: u16) -> Vec<u8> {
    let mut frame = Vec::with_capacity(12);
    frame.extend_from_slice(&tid.to_be_bytes());
    frame.extend_from_slice(&0u16.to_be_bytes()); // protocol id
    frame.extend_from_slice(&6u16.to_be_bytes()); // bytes after length field
    frame.push(unit_id);
    frame.push(FUNC_READ_HOLDING);
    frame.extend_from_slice(&address.to_be_bytes());
    frame.extend_from_slice(&count.to_be_bytes());
    frame
}

/// Parse an MBAP-framed read-holding response for `expected_tid`/`unit_id`
/// into register values. Device exception frames (function 0x83) become
/// [`ModbusError::Exception`] with the device exception code.
pub fn parse_read_holding_response(
    frame: &[u8],
    expected_tid: u16,
    unit_id: u8,
) -> Result<Vec<u16>, ModbusError> {
    // MBAP header (7) + function (1) + at least one data byte.
    if frame.len() < 9 {
        return Err(ModbusError::TooShort(frame.len()));
    }
    let tid = u16::from_be_bytes([frame[0], frame[1]]);
    if tid != expected_tid {
        return Err(ModbusError::TransactionMismatch {
            expected: expected_tid,
            got: tid,
        });
    }
    let protocol = u16::from_be_bytes([frame[2], frame[3]]);
    if protocol != 0 {
        return Err(ModbusError::ProtocolMismatch(protocol));
    }
    let declared = u16::from_be_bytes([frame[4], frame[5]]) as usize;
    if declared != frame.len() - 6 {
        return Err(ModbusError::LengthMismatch {
            expected: declared,
            got: frame.len() - 6,
        });
    }
    if frame[6] != unit_id {
        return Err(ModbusError::UnitMismatch {
            expected: unit_id,
            got: frame[6],
        });
    }
    let function = frame[7];
    if function == FUNC_EXCEPTION {
        return Err(ModbusError::Exception(frame[8]));
    }
    if function != FUNC_READ_HOLDING {
        return Err(ModbusError::UnexpectedFunction(function));
    }
    let byte_count = frame[8];
    if !byte_count.is_multiple_of(2) {
        return Err(ModbusError::OddByteCount(byte_count));
    }
    if frame.len() < 9 + byte_count as usize {
        return Err(ModbusError::TooShort(frame.len()));
    }
    if frame.len() != 9 + byte_count as usize {
        return Err(ModbusError::ByteCountMismatch {
            expected: (frame.len() - 9) as u16,
            got: byte_count,
        });
    }
    let mut values = Vec::with_capacity(byte_count as usize / 2);
    for pair in frame[9..].chunks_exact(2) {
        values.push(u16::from_be_bytes([pair[0], pair[1]]));
    }
    Ok(values)
}

/// JSON payload emitted per successful poll.
pub fn registers_payload(unit_id: u8, address: u16, values: &[u16]) -> Vec<u8> {
    let joined: Vec<String> = values.iter().map(u16::to_string).collect();
    format!(
        "{{\"unit\":{unit_id},\"address\":{address},\"values\":[{}]}}",
        joined.join(",")
    )
    .into_bytes()
}

fn io_err(e: &std::io::Error) -> ModbusError {
    ModbusError::Io(e.to_string())
}

/// One poll on a live connection: write the request, then read the
/// response using the MBAP length field to know exactly how many bytes
/// belong to this frame.
async fn poll_once(
    stream: &mut TcpStream,
    cfg: &ModbusConfig,
    tid: u16,
) -> Result<Vec<u16>, ModbusError> {
    let request = build_read_holding_request(tid, cfg.unit_id, cfg.address, cfg.count);
    let io_timeout = std::time::Duration::from_secs(5);
    tokio::time::timeout(io_timeout, stream.write_all(&request))
        .await
        .map_err(|_| ModbusError::Io("write timed out".to_string()))?
        .map_err(|e| io_err(&e))?;

    let mut header = [0u8; 7];
    tokio::time::timeout(io_timeout, stream.read_exact(&mut header))
        .await
        .map_err(|_| ModbusError::Io("read timed out".to_string()))?
        .map_err(|e| io_err(&e))?;
    let declared = u16::from_be_bytes([header[4], header[5]]) as usize;
    // Unit byte is inside the declared length; a sane frame is at most
    // 7 + 253 bytes. Anything larger means a desynced stream.
    if declared == 0 || declared > 256 {
        return Err(ModbusError::Io(format!(
            "implausible MBAP length {declared} after header {header:02x?}"
        )));
    }
    let mut rest = vec![0u8; declared - 1];
    tokio::time::timeout(io_timeout, stream.read_exact(&mut rest))
        .await
        .map_err(|_| ModbusError::Io("read timed out".to_string()))?
        .map_err(|e| io_err(&e))?;
    let mut frame = header.to_vec();
    frame.extend_from_slice(&rest);
    parse_read_holding_response(&frame, tid, cfg.unit_id)
}

/// Spawn the Modbus TCP polling source. Follows the `sources.rs`
/// pattern: signals go to the shared channel, and the task exits when
/// the pump side of the channel is gone. Connection failures are
/// logged and retried after one poll period; they never panic.
pub fn spawn_modbus_tcp(
    name: &str,
    cfg: ModbusConfig,
    tx: SignalTx,
) -> tokio::task::JoinHandle<()> {
    let name = name.to_string();
    tokio::spawn(async move {
        let period = std::time::Duration::from_millis(cfg.period_ms.max(1));
        let retry_delay = std::time::Duration::from_millis(cfg.period_ms.max(100));
        let mut tid: u16 = 0;
        'reconnect: loop {
            let stream = match tokio::time::timeout(
                std::time::Duration::from_secs(5),
                TcpStream::connect(&cfg.addr),
            )
            .await
            {
                Ok(Ok(s)) => s,
                Ok(Err(e)) => {
                    tracing::warn!(addr = %cfg.addr, sense = %name, error = %e, "modbus connect failed; will retry");
                    tokio::time::sleep(retry_delay).await;
                    continue 'reconnect;
                }
                Err(_) => {
                    tracing::warn!(addr = %cfg.addr, sense = %name, "modbus connect timed out; will retry");
                    tokio::time::sleep(retry_delay).await;
                    continue 'reconnect;
                }
            };
            tracing::info!(addr = %cfg.addr, sense = %name, unit = cfg.unit_id, address = cfg.address, count = cfg.count, "modbus sense connected");
            let mut stream = stream;
            loop {
                tid = tid.wrapping_add(1);
                match poll_once(&mut stream, &cfg, tid).await {
                    Ok(values) => {
                        let sig = Signal {
                            source: name.clone(),
                            name: name.clone(),
                            payload: registers_payload(cfg.unit_id, cfg.address, &values),
                        };
                        if tx.send(sig).await.is_err() {
                            return; // pump gone: shut down
                        }
                    }
                    Err(e) => {
                        tracing::warn!(sense = %name, error = %e, "modbus poll failed; reconnecting");
                        break;
                    }
                }
                tokio::time::sleep(period).await;
            }
            tokio::time::sleep(retry_delay).await;
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use tokio::io::AsyncWriteExt;

    /// Hand-build a response frame (mirrors the documented wire format).
    fn response_frame(tid: u16, unit: u8, values: &[u16]) -> Vec<u8> {
        let mut frame = Vec::new();
        frame.extend_from_slice(&tid.to_be_bytes());
        frame.extend_from_slice(&0u16.to_be_bytes());
        frame.extend_from_slice(&((3 + values.len() * 2) as u16).to_be_bytes());
        frame.push(unit);
        frame.push(FUNC_READ_HOLDING);
        frame.push((values.len() * 2) as u8);
        for v in values {
            frame.extend_from_slice(&v.to_be_bytes());
        }
        frame
    }

    #[test]
    fn request_framing_is_mbap() {
        let frame = build_read_holding_request(1, 7, 0x0100, 2);
        assert_eq!(
            frame,
            vec![0x00, 0x01, 0x00, 0x00, 0x00, 0x06, 0x07, 0x03, 0x01, 0x00, 0x00, 0x02]
        );
    }

    #[test]
    fn parses_response_registers() {
        let frame = response_frame(9, 7, &[0x1234, 0x00FF]);
        assert_eq!(
            parse_read_holding_response(&frame, 9, 7).unwrap(),
            vec![0x1234, 0x00FF]
        );
    }

    #[test]
    fn rejects_tid_mismatch_and_short_frames() {
        let frame = response_frame(9, 7, &[1]);
        assert_eq!(
            parse_read_holding_response(&frame, 8, 7),
            Err(ModbusError::TransactionMismatch {
                expected: 8,
                got: 9
            })
        );
        assert_eq!(
            parse_read_holding_response(&[0, 1], 1, 7),
            Err(ModbusError::TooShort(2))
        );
    }

    #[test]
    fn device_exception_becomes_typed_error() {
        // tid 3, proto 0, length 3 (unit + func + code), unit 7, 0x83, code 2.
        let frame = vec![0x00, 0x03, 0x00, 0x00, 0x00, 0x03, 0x07, 0x83, 0x02];
        assert_eq!(
            parse_read_holding_response(&frame, 3, 7),
            Err(ModbusError::Exception(2))
        );
    }

    #[test]
    fn rejects_unit_and_length_mismatch() {
        let frame = response_frame(1, 8, &[1]);
        assert_eq!(
            parse_read_holding_response(&frame, 1, 7),
            Err(ModbusError::UnitMismatch {
                expected: 7,
                got: 8
            })
        );
        let mut bad = response_frame(1, 7, &[1]);
        bad[5] = 99; // declared length lies about the frame size
        assert!(matches!(
            parse_read_holding_response(&bad, 1, 7),
            Err(ModbusError::LengthMismatch { .. })
        ));
    }

    #[tokio::test]
    async fn polls_values_from_in_memory_fake_device() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let seen: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));
        let server_seen = seen.clone();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            loop {
                let mut req = [0u8; 12];
                if stream.read_exact(&mut req).await.is_err() {
                    break;
                }
                server_seen.lock().unwrap().push(req.to_vec());
                let tid = u16::from_be_bytes([req[0], req[1]]);
                let unit = req[6];
                let resp = response_frame(tid, unit, &[0x1234, 0x00FF]);
                if stream.write_all(&resp).await.is_err() {
                    break;
                }
            }
        });

        let cfg = ModbusConfig {
            addr,
            unit_id: 7,
            address: 0x0100,
            count: 2,
            period_ms: 20,
        };
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let handle = spawn_modbus_tcp("plc", cfg, tx);

        let sig = tokio::time::timeout(std::time::Duration::from_secs(3), rx.recv())
            .await
            .expect("signal within timeout")
            .expect("channel open");
        assert_eq!(sig.source, "plc");
        assert_eq!(sig.name, "plc");
        assert_eq!(
            String::from_utf8(sig.payload).unwrap(),
            "{\"unit\":7,\"address\":256,\"values\":[4660,255]}"
        );

        let recorded = seen.lock().unwrap();
        assert!(!recorded.is_empty(), "device saw at least one request");
        assert_eq!(recorded[0], build_read_holding_request(1, 7, 0x0100, 2));

        handle.abort();
        server.abort();
    }
}
