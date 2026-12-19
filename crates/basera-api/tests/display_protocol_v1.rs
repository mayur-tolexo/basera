//! Protocol 1 between the daemon and `basera-display` (RFC-0010), frozen. A controller restored
//! from a checkpoint keeps speaking the protocol it started with, so every later daemon must
//! still write these requests and read these replies. Never edit a line here once released; a
//! new protocol gets its own file.
#![allow(clippy::unwrap_used)]

use basera_api::display::{Reply, Request};
use serde_json::Value;

const REQUESTS: &[&str] = &[
    r#"{"id":1,"op":"status"}"#,
    r#"{"id":2,"op":"screenshot","format":"png"}"#,
    r#"{"id":3,"op":"screenshot","format":"jpeg","quality":70}"#,
    r#"{"id":4,"op":"act","actions":[{"type":"move","x":1,"y":2},{"type":"click","x":3,"y":4,"button":"right","count":2},{"type":"click","button":"left"},{"type":"mouse_down","button":"left"},{"type":"mouse_up","button":"left"},{"type":"drag","path":[[0,0],[5,5]],"button":"left"},{"type":"scroll","dx":0,"dy":3},{"type":"type","text":"hi"},{"type":"key","keys":"ctrl+l"},{"type":"wait","ms":5},{"type":"cursor"},{"type":"screenshot","format":"png"}],"deadline_ms":1000}"#,
];

const REPLIES: &[&str] = &[
    r#"{"id":0,"status":{"enabled":true,"ready":true,"width":1280,"height":720,"restarts":0,"protocol":1}}"#,
    r#"{"id":0,"status":{"enabled":true,"ready":false,"width":1280,"height":720,"restarts":2,"error":"start /usr/bin/Xtigervnc: No such file or directory","protocol":1}}"#,
    r#"{"id":2,"image":{"format":"png","width":1,"height":1,"data":"iVBORw0KGgo="}}"#,
    r#"{"id":4,"act":{"results":[{"x":1,"y":2},{"x":3,"y":4}]}}"#,
    r#"{"id":4,"act":{"results":[{"x":1,"y":2}],"failed_at":1,"error":{"code":"timeout","message":"past the deadline"}}}"#,
    r#"{"id":4,"act":{"results":[{"x":9,"y":9}],"image":{"format":"jpeg","width":1,"height":1,"data":"/9j/"}}}"#,
    r#"{"id":5,"error":{"code":"not_ready","message":"lost the X server"}}"#,
    r#"{"id":6,"error":{"code":"invalid_action","message":"action 0: (5000, 1) is off the screen"}}"#,
    r#"{"id":7,"error":{"code":"too_large","message":"the image is over the reply limit"}}"#,
    r#"{"id":0,"error":{"code":"invalid_request","message":"not a request"}}"#,
];

#[test]
fn the_daemon_still_writes_requests_a_protocol_1_controller_reads() {
    for line in REQUESTS {
        let parsed: Request = serde_json::from_str(line).unwrap();
        let written: Value = serde_json::to_value(&parsed).unwrap();
        assert_eq!(
            written,
            serde_json::from_str::<Value>(line).unwrap(),
            "{line}"
        );
    }
}

#[test]
fn the_daemon_still_reads_what_a_protocol_1_controller_writes() {
    for line in REPLIES {
        let parsed: Reply = serde_json::from_str(line).unwrap();
        let written: Value = serde_json::to_value(&parsed).unwrap();
        assert_eq!(
            written,
            serde_json::from_str::<Value>(line).unwrap(),
            "{line}"
        );
    }
}
