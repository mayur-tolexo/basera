//! The sandbox-daemon tool protocol a trusted gateway speaks (`POST /v1/tools/call` with
//! `{tool, args}`): shared by a daemon's gateway listener and a cluster router's.

use std::ops::RangeInclusive;

/// Protocol versions accepted in `X-Protocol-Version`; a missing header is accepted too.
pub const VERSIONS: RangeInclusive<u32> = 1..=3;

pub fn version_ok(header: Option<&str>) -> bool {
    match header {
        None => true,
        Some(v) => v.trim().parse::<u32>().is_ok_and(|n| VERSIONS.contains(&n)),
    }
}

/// A Basera HTTP status as the protocol's status and reason code.
pub fn reason(status: u16) -> (u16, &'static str) {
    match status {
        401 | 403 => (403, "permission_denied"),
        400 | 422 => (400, "invalid_argument"),
        404 => (404, "not_found"),
        409 | 412 => (412, "failed_precondition"),
        429 | 507 => (429, "resource_exhausted"),
        504 => (504, "deadline_exceeded"),
        502 | 503 => (503, "unavailable"),
        _ => (500, "internal"),
    }
}

/// Whether `tool` is a plain tool name: lowercase letters, digits and underscores.
pub fn valid_tool(tool: &str) -> bool {
    !tool.is_empty()
        && tool.len() <= 64
        && tool
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// A gateway tool name (`fs.read`) as Basera's (`fs_read`).
pub fn tool_name(gateway: &str) -> String {
    gateway.replace('.', "_")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_reasons_and_names() {
        assert!(version_ok(None) && version_ok(Some("3")) && !version_ok(Some("9")));
        assert_eq!(reason(409), (412, "failed_precondition"));
        assert_eq!(reason(507), (429, "resource_exhausted"));
        assert_eq!(reason(418), (500, "internal"));
        assert_eq!(tool_name("fs.read"), "fs_read");
    }
}
