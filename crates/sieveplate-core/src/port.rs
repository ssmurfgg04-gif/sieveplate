//! Ports — the stable, human-readable addressing scheme of the cell grid.
//!
//! A [`Port`] names a cell as `host/vat/cell`. Ports are what capabilities
//! point at and what routes resolve; they map 1:1 onto seL4-style
//! capability targets when the stack is ported to the verified kernel
//! (see `platforms/sel4/README.md`).

use serde::{Deserialize, Serialize};

/// Address of a cell: `host/vat/cell`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Port {
    pub host: String,
    pub vat: String,
    pub cell: String,
}

impl Port {
    pub fn new(host: impl Into<String>, vat: impl Into<String>, cell: impl Into<String>) -> Self {
        Port {
            host: host.into(),
            vat: vat.into(),
            cell: cell.into(),
        }
    }

    /// Render as `host/vat/cell`.
    pub fn to_path(&self) -> String {
        format!("{}/{}/{}", self.host, self.vat, self.cell)
    }
}

impl std::fmt::Display for Port {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}/{}", self.host, self.vat, self.cell)
    }
}

/// Parse a port path. Accepted forms:
/// - `host/vat/cell`
/// - `vat/cell` (host defaults to `default_host`)
/// - `cell` (host and vat default to `default_host` / `default_vat`)
/// Maximum length of a host, vat or cell name.
pub const MAX_NAME_LEN: usize = 128;

/// Validate a vat or cell name that may become a filesystem path
/// component (wasm state dirs, proc state, store paths). Rejects empty
/// names, `.`/`..`, path separators, NUL/control characters and overlong
/// names (security audit 2026-12-15, SA-04: path traversal).
pub fn validate_name(kind: &str, name: &str) -> Result<(), crate::error::CellError> {
    let bad = name.is_empty()
        || name.len() > MAX_NAME_LEN
        || name == "."
        || name == ".."
        || name
            .chars()
            .any(|c| c == '/' || c == '\\' || c.is_control());
    if bad {
        return Err(crate::error::CellError::Other(format!(
            "invalid {kind} name {name:?}: must be 1..={MAX_NAME_LEN} chars, not '.'/'..', no '/', '\\\\' or control chars"
        )));
    }
    Ok(())
}

pub fn parse_port(
    s: &str,
    default_host: &str,
    default_vat: &str,
) -> Result<Port, crate::error::CellError> {
    let parts: Vec<&str> = s.split('/').filter(|p| !p.is_empty()).collect();
    match parts.as_slice() {
        [h, v, c] => Ok(Port::new(*h, *v, *c)),
        [v, c] => Ok(Port::new(default_host, *v, *c)),
        [c] => Ok(Port::new(default_host, default_vat, *c)),
        _ => Err(crate::error::CellError::Other(format!(
            "cannot parse port '{s}' (expected host/vat/cell, vat/cell or cell)"
        ))),
    }
}

#[cfg(test)]
mod name_tests {
    use super::validate_name;

    #[test]
    fn traversal_names_rejected() {
        for bad in ["", ".", "..", "../x", "a/b", "a\\b", "x\0y", "\n"] {
            assert!(validate_name("cell", bad).is_err(), "{bad:?} accepted");
        }
        assert!(validate_name("cell", &"a".repeat(129)).is_err());
        for good in ["counter", "core", "a.b-c_d", "w1", "..x"] {
            assert!(validate_name("cell", good).is_ok(), "{good:?} rejected");
        }
    }
}
