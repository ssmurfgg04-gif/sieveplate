//! Ports — the stable, human-readable addressing scheme of the cell grid.
//!
//! A [`Port`] names a cell as `host/vat/cell`. Ports are what capabilities
//! point at and what routes resolve; they map 1:1 onto seL4-style
//! capability targets when the stack is ported to the verified kernel
//! (see `platforms/sel4/README.md`).

use serde::{Deserialize, Serialize};

/// A host, vat or cell name, or a message kind. Names of up to 24 bytes
/// are stored inline, so building, parsing and cloning a [`Port`] or an
/// envelope kind costs no heap allocation on the message path. Serializes
/// exactly like `String` (same bincode and JSON bytes).
pub type Name = compact_str::CompactString;

/// Address of a cell: `host/vat/cell`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Port {
    pub host: Name,
    pub vat: Name,
    pub cell: Name,
}

impl Port {
    pub fn new(host: impl AsRef<str>, vat: impl AsRef<str>, cell: impl AsRef<str>) -> Self {
        Port {
            host: Name::new(host),
            vat: Name::new(vat),
            cell: Name::new(cell),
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

/// Parse a port path. Accepted forms:
/// - `host/vat/cell`
/// - `vat/cell` (host defaults to `default_host`)
/// - `cell` (host and vat default to `default_host` / `default_vat`)
pub fn parse_port(
    s: &str,
    default_host: &str,
    default_vat: &str,
) -> Result<Port, crate::error::CellError> {
    // Hot path (every capability-checked send): no intermediate Vec, and
    // the common `host/vat/cell` form without empty segments is split by
    // a byte scan (no `Split` iterator; same result as below).
    let b = s.as_bytes();
    if let Some(i) = b.iter().position(|&c| c == b'/') {
        if let Some(j) = b[i + 1..].iter().position(|&c| c == b'/') {
            let j = i + 1 + j;
            let (h, v, c) = (&s[..i], &s[i + 1..j], &s[j + 1..]);
            if !h.is_empty() && !v.is_empty() && !c.is_empty() && !c.contains('/') {
                return Ok(Port::new(h, v, c));
            }
        }
    }
    let mut it = s.split('/').filter(|p| !p.is_empty());
    let parts = (it.next(), it.next(), it.next(), it.next());
    match parts {
        (Some(h), Some(v), Some(c), None) => Ok(Port::new(h, v, c)),
        (Some(v), Some(c), None, _) => Ok(Port::new(default_host, v, c)),
        (Some(c), None, _, _) => Ok(Port::new(default_host, default_vat, c)),
        _ => Err(crate::error::CellError::Other(format!(
            "cannot parse port '{s}' (expected host/vat/cell, vat/cell or cell)"
        ))),
    }
}

#[cfg(test)]
mod parse_tests {
    use super::{parse_port, Port};

    #[test]
    fn parse_port_forms() {
        assert_eq!(
            parse_port("h/v/c", "dh", "dv").unwrap(),
            Port::new("h", "v", "c")
        );
        assert_eq!(
            parse_port("v/c", "dh", "dv").unwrap(),
            Port::new("dh", "v", "c")
        );
        assert_eq!(
            parse_port("c", "dh", "dv").unwrap(),
            Port::new("dh", "dv", "c")
        );
        assert_eq!(
            parse_port("/h//v/c/", "dh", "dv").unwrap(),
            Port::new("h", "v", "c")
        );
        assert!(parse_port("", "dh", "dv").is_err());
        assert!(parse_port("a/b/c/d", "dh", "dv").is_err());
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
