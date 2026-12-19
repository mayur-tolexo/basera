//! Protocol 2 between the daemon and `basera-display`, frozen as protocol 1 is: a
//! controller restored from a checkpoint keeps the protocol it started with, so every later
//! daemon must still write these requests and read these replies. Never edit a line here once
//! released; a new protocol gets its own file.
#![allow(clippy::unwrap_used)]

use basera_api::display::{Reply, Request};
use serde_json::Value;

const REQUESTS: &[&str] = &[
    r#"{"id":1,"op":"screenshot","format":"png","if_changed_since":"18a2f.4"}"#,
    r#"{"id":2,"op":"act","actions":[{"type":"key_down","keys":"shift"},{"type":"click","x":5,"y":6,"button":"left"},{"type":"key_up","keys":"shift"},{"type":"screenshot","format":"jpeg","quality":60},{"type":"wait_stable","quiet_ms":200,"timeout_ms":2000},{"type":"wait_stable"},{"type":"windows"},{"type":"screenshot","format":"png"}],"deadline_ms":5000}"#,
];

const REPLIES: &[&str] = &[
    r#"{"id":0,"status":{"enabled":true,"ready":true,"width":1280,"height":720,"restarts":0,"protocol":2}}"#,
    r#"{"id":1,"unchanged":"18a2f.4"}"#,
    r#"{"id":1,"image":{"format":"png","width":1,"height":1,"data":"iVBORw0KGgo=","token":"18a2f.5","changed":{"x":0,"y":0,"width":1,"height":1}}}"#,
    r#"{"id":2,"act":{"results":[{"x":0,"y":0},{"x":5,"y":6},{"x":5,"y":6},{"x":5,"y":6,"image":{"format":"jpeg","width":1,"height":1,"data":"/9j/","token":"18a2f.6"}},{"x":5,"y":6,"stable":true,"waited_ms":240},{"x":5,"y":6,"stable":false,"waited_ms":3000},{"x":5,"y":6,"windows":[{"id":4194307,"title":"Terminal","x":0,"y":400,"width":484,"height":134,"focused":true}]},{"x":5,"y":6,"image":{"format":"png","width":1,"height":1,"data":"iVBORw0KGgo=","token":"18a2f.7"}}],"image":{"format":"png","width":1,"height":1,"data":"iVBORw0KGgo=","token":"18a2f.7"}}}"#,
];

#[test]
fn the_daemon_still_writes_requests_a_protocol_2_controller_reads() {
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
fn the_daemon_still_reads_what_a_protocol_2_controller_writes() {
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
