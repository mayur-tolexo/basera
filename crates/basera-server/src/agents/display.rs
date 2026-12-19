//! `.../agents/{name}/display`: the agent's screen, seen and driven (RFC-0010). Every reply
//! comes from inside the sandbox, so it is checked and re-encoded before it goes anywhere. The
//! journal records action kinds and counts, never typed text or key names.

use super::tools::sandbox_err;
use super::{AgentManager, Live};
use crate::error::ApiErr;
use axum::http::StatusCode;
use base64::Engine;
use basera_api::display::{
    ActResult, Action, ControllerError, DisplaySpec, DisplayStatus, Image, ImageFormat, MAX_HEIGHT,
    MAX_REPLY_BYTES, MAX_WIDTH, MIN_MEMORY_BYTES, Op, Reply, check_actions,
};
use basera_platform::{PlatformError, RuntimeCapabilities};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;

const B64: base64::engine::GeneralPurpose = base64::engine::general_purpose::STANDARD;
/// The most of a controller's error message passed on.
const MAX_MESSAGE: usize = 1024;

/// Why an agent can't have `display`, if it can't: its size, its memory (`memory`, the limit
/// it runs with; `None` is unlimited) or its runtime.
pub fn check(
    display: Option<&DisplaySpec>,
    memory: Option<u64>,
    caps: &RuntimeCapabilities,
    runtime: &str,
) -> Result<(), ApiErr> {
    let Some(d) = display else { return Ok(()) };
    if let Some(why) = d.error() {
        return Err(ApiErr::invalid(format!("spec.display: {why}"), vec![]));
    }
    if let Some(m) = memory.filter(|m| *m < MIN_MEMORY_BYTES) {
        return Err(ApiErr::invalid(
            format!(
                "an agent with a display needs at least {} MiB of memory; it has {} MiB",
                MIN_MEMORY_BYTES >> 20,
                m >> 20
            ),
            vec![],
        ));
    }
    if !caps.display {
        return Err(ApiErr::invalid(
            format!(
                "runtime {runtime} can't give agents a display: use the gvisor runtime on a host with the display bundle (gvisor.display)"
            ),
            vec![],
        ));
    }
    Ok(())
}

fn not_enabled(name: &str) -> ApiErr {
    ApiErr::new(
        StatusCode::CONFLICT,
        "display_not_enabled",
        format!("agent {name} has no display; set spec.display and start it fresh"),
    )
}

fn clip(s: &str) -> String {
    let mut end = s.len().min(MAX_MESSAGE);
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].chars().filter(|c| !c.is_control()).collect()
}

fn bad_reply(why: impl Into<String>) -> ApiErr {
    ApiErr::new(
        StatusCode::BAD_GATEWAY,
        "display_error",
        format!("the display answered badly: {}", why.into()),
    )
}

/// A controller error as the answer to the call; `fields` go into the body (results so far).
fn controller_err(name: &str, e: &ControllerError, fields: Option<Value>) -> ApiErr {
    let message = clip(&e.message);
    let err = match e.code.as_str() {
        "not_enabled" => not_enabled(name),
        "not_ready" => ApiErr::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "display_not_ready",
            format!("agent {name}'s display isn't ready: {message}"),
        ),
        "timeout" => ApiErr::new(
            StatusCode::GATEWAY_TIMEOUT,
            "display_timeout",
            format!("the actions ran past their deadline: {message}"),
        ),
        "invalid_action" => {
            ApiErr::new(StatusCode::UNPROCESSABLE_ENTITY, "invalid_action", message)
        }
        "too_large" => ApiErr::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "screenshot_too_large",
            format!(
                "the screenshot is over the {} MiB reply limit; use format=jpeg or a smaller display",
                MAX_REPLY_BYTES >> 20
            ),
        ),
        _ => ApiErr::new(StatusCode::BAD_GATEWAY, "display_error", message),
    };
    match fields {
        Some(f) => err.with_fields(f),
        None => err,
    }
}

/// An image the controller wrote, checked: the format asked for, a size a display can have, the
/// bytes that format starts with, and for PNG the size its header says. Re-encoded.
fn checked_image(i: &Image, want: ImageFormat) -> Result<(Image, Vec<u8>), ApiErr> {
    if i.format != want {
        return Err(bad_reply("an image in another format"));
    }
    if !(1..=MAX_WIDTH).contains(&i.width) || !(1..=MAX_HEIGHT).contains(&i.height) {
        return Err(bad_reply(format!("an image of {}x{}", i.width, i.height)));
    }
    if i.data.len() > MAX_REPLY_BYTES / 3 * 4 + 4 {
        return Err(bad_reply("an image too large"));
    }
    let bytes = B64
        .decode(i.data.as_bytes())
        .map_err(|_| bad_reply("an image that isn't base64"))?;
    let ok = match want {
        ImageFormat::Png => {
            bytes.starts_with(b"\x89PNG\r\n\x1a\n")
                && bytes.len() >= 24
                && bytes[16..20] == i.width.to_be_bytes()
                && bytes[20..24] == i.height.to_be_bytes()
        }
        ImageFormat::Jpeg => bytes.starts_with(&[0xff, 0xd8, 0xff]),
    };
    if !ok {
        return Err(bad_reply(format!(
            "an image that isn't a {want:?} of its size"
        )));
    }
    let image = Image {
        format: want,
        width: i.width,
        height: i.height,
        data: B64.encode(&bytes),
    };
    Ok((image, bytes))
}

fn checked_status(s: &DisplayStatus) -> Result<DisplayStatus, ApiErr> {
    if s.width > MAX_WIDTH || s.height > MAX_HEIGHT {
        return Err(bad_reply(format!("a display of {}x{}", s.width, s.height)));
    }
    Ok(DisplayStatus {
        enabled: s.enabled,
        ready: s.ready,
        width: s.width,
        height: s.height,
        restarts: s.restarts,
        error: s.error.as_deref().map(clip),
        protocol: s.protocol,
    })
}

/// The controller's code for an error, or `internal` for one it shouldn't send.
fn known(e: &ControllerError) -> ControllerError {
    let code = match e.code.as_str() {
        c @ ("not_ready" | "timeout" | "invalid_action" | "x_error" | "not_enabled"
        | "too_large") => c,
        _ => "internal",
    };
    ControllerError {
        code: code.into(),
        message: clip(&e.message),
    }
}

/// Sends `op` to `live`'s display: refused where its runtime has none, mapped to an error when
/// the sandbox stopped or didn't answer in time.
async fn send(live: &Live, op: Op) -> Result<Reply, ApiErr> {
    if !live.runtime.capabilities().display {
        return Err(ApiErr::new(
            StatusCode::NOT_IMPLEMENTED,
            "unsupported",
            "displays are not available on this agent's runtime",
        ));
    }
    match live.runtime.display(&live.worker, op).await {
        Ok(r) => Ok(r),
        Err(PlatformError::Timeout(m)) => {
            Err(
                ApiErr::new(StatusCode::GATEWAY_TIMEOUT, "display_timeout", m)
                    .with_fields(json!({"results": []})),
            )
        }
        Err(e) => Err(sandbox_err(live, e)),
    }
}

/// `GET display`: whether the agent has a display, and whether it is up.
pub async fn status(mgr: &Arc<AgentManager>, tenant: &str, name: &str) -> Result<Value, ApiErr> {
    let live = mgr.live(tenant, name).await?;
    let _busy = live.busy();
    status_of(&live).await
}

pub(crate) async fn status_of(live: &Live) -> Result<Value, ApiErr> {
    let r = send(live, Op::Status).await?;
    if let Some(e) = &r.error {
        return Err(controller_err(&live.name, &known(e), None));
    }
    let s = r.status.ok_or_else(|| bad_reply("no status"))?;
    serde_json::to_value(checked_status(&s)?).map_err(ApiErr::internal)
}

/// A screenshot, checked, and its bytes.
pub(crate) async fn screenshot_of(
    live: &Live,
    format: ImageFormat,
    quality: Option<u8>,
) -> Result<(Image, Vec<u8>), ApiErr> {
    if quality.is_some_and(|q| !(1..=100).contains(&q)) {
        return Err(ApiErr::invalid("quality is 1 to 100", vec![]));
    }
    let r = send(live, Op::Screenshot { format, quality }).await?;
    if let Some(e) = &r.error {
        return Err(controller_err(&live.name, &known(e), None));
    }
    let image = r.image.ok_or_else(|| bad_reply("no image"))?;
    checked_image(&image, format)
}

/// `GET display/screenshot`: the image and its type.
pub async fn screenshot(
    mgr: &Arc<AgentManager>,
    tenant: &str,
    name: &str,
    format: ImageFormat,
    quality: Option<u8>,
) -> Result<Vec<u8>, ApiErr> {
    let live = mgr.live(tenant, name).await?;
    let _busy = live.busy();
    screenshot_of(&live, format, quality).await.map(|(_, b)| b)
}

/// Each action kind and how often it occurs: what the journal keeps of a call.
pub(crate) fn kinds(actions: &[Action]) -> BTreeMap<&'static str, usize> {
    let mut n = BTreeMap::new();
    for a in actions {
        *n.entry(a.kind()).or_default() += 1;
    }
    n
}

/// The same, from a tool's raw input, for its `tool_call` entry.
pub(crate) fn redact_input(input: &Value) -> Value {
    let Some(list) = input.get("actions").and_then(Value::as_array) else {
        return json!({});
    };
    let mut n: BTreeMap<String, usize> = BTreeMap::new();
    for a in list {
        // A kind the API doesn't know may be the caller's text: it isn't kept either.
        let kind = serde_json::from_value::<Action>(a.clone()).map_or("invalid", |a| a.kind());
        *n.entry(kind.to_owned()).or_default() += 1;
    }
    json!({"actions": n, "count": list.len()})
}

/// Runs `actions` in order on `live`'s display. A failed action is in the answer (`failed_at`,
/// `error`); a refused list, a display that isn't up and a deadline passed are errors, the last
/// carrying the results so far.
pub(crate) async fn act_on(live: &Live, actions: Vec<Action>) -> Result<ActResult, ApiErr> {
    if let Err((index, why)) = check_actions(&actions) {
        return Err(ApiErr::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_action",
            format!("actions[{index}]: {why}"),
        )
        .with_fields(json!({"index": index})));
    }
    let shot = match actions.last() {
        Some(Action::Screenshot { format, .. }) => Some(*format),
        _ => None,
    };
    let n = actions.len();
    let r = send(
        live,
        Op::Act {
            actions,
            deadline_ms: 0,
        },
    )
    .await?;
    if let Some(e) = &r.error {
        return Err(controller_err(&live.name, &known(e), None));
    }
    let a = r.act.ok_or_else(|| bad_reply("no results"))?;
    let failed_at = a.failed_at.filter(|i| *i < n);
    if a.results.len() > n || (a.failed_at.is_some() && failed_at.is_none()) {
        return Err(bad_reply("results that don't match the actions"));
    }
    let error = a.error.as_ref().map(known);
    let image = match (&a.image, shot, &error) {
        (Some(i), Some(f), None) => Some(checked_image(i, f)?.0),
        (None, _, _) => None,
        _ => return Err(bad_reply("an image no action asked for")),
    };
    let out = ActResult {
        results: a.results,
        failed_at,
        error,
        image,
    };
    match &out.error {
        Some(e) if matches!(e.code.as_str(), "timeout" | "not_ready" | "invalid_action") => {
            let mut fields = json!({"results": out.results, "failed_at": out.failed_at});
            if e.code == "invalid_action" {
                fields["index"] = json!(out.failed_at);
            }
            Err(controller_err(&live.name, e, Some(fields)))
        }
        _ => Ok(out),
    }
}

/// `POST display/actions`, journalled as `display_actions` with each kind's count.
pub async fn act(
    mgr: &Arc<AgentManager>,
    tenant: &str,
    name: &str,
    principal: &str,
    actions: Vec<Action>,
) -> Result<ActResult, ApiErr> {
    let live = mgr.live(tenant, name).await?;
    let _busy = live.busy();
    let counts = kinds(&actions);
    let result = act_on(&live, actions).await;
    let entry = match &result {
        Ok(r) => json!({"actions": counts, "ok": r.error.is_none(), "failed_at": r.failed_at}),
        Err(e) => json!({"actions": counts, "ok": false, "error": e.1.code}),
    };
    mgr.journal(&live, "display_actions", principal, entry)
        .await;
    result
}

/// `format` and `quality` from `GET display/screenshot`'s query.
pub fn screenshot_query(raw: Option<&str>) -> Result<(ImageFormat, Option<u8>), ApiErr> {
    let (mut format, mut quality) = (ImageFormat::Png, None);
    for pair in raw.unwrap_or("").split('&').filter(|p| !p.is_empty()) {
        match pair.split_once('=').unwrap_or((pair, "")) {
            ("format", "png") => format = ImageFormat::Png,
            ("format", "jpeg" | "jpg") => format = ImageFormat::Jpeg,
            ("format", _) => return Err(ApiErr::bad_request("format is png or jpeg")),
            ("quality", q) => {
                quality = Some(
                    q.parse::<u8>()
                        .ok()
                        .filter(|q| (1..=100).contains(q))
                        .ok_or_else(|| ApiErr::bad_request("quality is 1 to 100"))?,
                )
            }
            (k, _) => return Err(ApiErr::bad_request(format!("unknown option {k:?}"))),
        }
    }
    Ok((format, quality))
}

/// `{"actions": [...]}`: an action that doesn't parse is refused with its index, as one past a
/// limit is.
pub fn parse_actions(body: &[u8]) -> Result<Vec<Action>, ApiErr> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Body {
        actions: Vec<Value>,
    }
    let b: Body =
        serde_json::from_slice(body).map_err(|e| ApiErr::bad_request(format!("body: {e}")))?;
    b.actions
        .into_iter()
        .enumerate()
        .map(|(i, a)| {
            serde_json::from_value::<Action>(a).map_err(|e| {
                ApiErr::new(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "invalid_action",
                    format!("actions[{i}]: {e}"),
                )
                .with_fields(json!({"index": i}))
            })
        })
        .collect()
}

/// `GET display/vnc` before the upgrade: the display must be up.
pub async fn ready_for_view(live: &Live) -> Result<(), ApiErr> {
    let s: DisplayStatus =
        serde_json::from_value(status_of(live).await?).map_err(ApiErr::internal)?;
    if !s.enabled {
        return Err(not_enabled(&live.name));
    }
    if !s.ready {
        return Err(ApiErr::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "display_not_ready",
            format!("agent {}'s display isn't ready", live.name),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    fn png(w: u32, h: u32) -> Vec<u8> {
        let mut b = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR".to_vec();
        b.extend(w.to_be_bytes());
        b.extend(h.to_be_bytes());
        b.extend([8, 6, 0, 0, 0]);
        b
    }

    fn image(format: ImageFormat, w: u32, h: u32, bytes: &[u8]) -> Image {
        Image {
            format,
            width: w,
            height: h,
            data: B64.encode(bytes),
        }
    }

    #[test]
    fn images_are_checked_before_they_are_passed_on() {
        let ok = image(ImageFormat::Png, 640, 480, &png(640, 480));
        let (back, bytes) = checked_image(&ok, ImageFormat::Png).unwrap();
        assert_eq!((back.data, bytes), (ok.data.clone(), png(640, 480)));
        for (why, i, want) in [
            ("another format", ok.clone(), ImageFormat::Jpeg),
            (
                "a size its header doesn't say",
                image(ImageFormat::Png, 641, 480, &png(640, 480)),
                ImageFormat::Png,
            ),
            (
                "not an image",
                image(ImageFormat::Jpeg, 10, 10, b"<html>"),
                ImageFormat::Jpeg,
            ),
            (
                "too large a display",
                image(ImageFormat::Png, 9000, 480, &png(9000, 480)),
                ImageFormat::Png,
            ),
            (
                "not base64",
                Image {
                    data: "!!".into(),
                    ..ok.clone()
                },
                ImageFormat::Png,
            ),
        ] {
            assert!(checked_image(&i, want).is_err(), "{why}");
        }
        let jpeg = image(ImageFormat::Jpeg, 10, 10, &[0xff, 0xd8, 0xff, 0xe0]);
        assert!(checked_image(&jpeg, ImageFormat::Jpeg).is_ok());
    }

    #[test]
    fn controller_errors_become_the_api_s() {
        let e = |code: &str| ControllerError {
            code: code.into(),
            message: "m\u{1b}[31m".into(),
        };
        let got = |code| controller_err("a", &known(&e(code)), None);
        assert_eq!(got("not_ready").0, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(got("not_enabled").1.code, "display_not_enabled");
        assert_eq!(got("timeout").1.code, "display_timeout");
        assert_eq!(got("invalid_action").0, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(got("made_up").1.code, "display_error");
        assert!(
            !got("x_error").1.message.contains('\u{1b}'),
            "control characters go"
        );
        assert_eq!(known(&e("rm -rf")).code, "internal");
    }

    #[test]
    fn queries_and_bodies_are_read_strictly() {
        assert_eq!(screenshot_query(None).unwrap(), (ImageFormat::Png, None));
        assert_eq!(
            screenshot_query(Some("format=jpeg&quality=40")).unwrap(),
            (ImageFormat::Jpeg, Some(40))
        );
        for bad in ["format=gif", "quality=0", "quality=101", "zoom=2"] {
            assert!(screenshot_query(Some(bad)).is_err(), "{bad}");
        }
        let e =
            parse_actions(br#"{"actions":[{"type":"cursor"},{"type":"teleport"}]}"#).unwrap_err();
        assert_eq!(
            (e.1.code.as_str(), e.field("index")),
            ("invalid_action", Some(&json!(1)))
        );
        assert_eq!(e.0, StatusCode::UNPROCESSABLE_ENTITY);
        assert!(parse_actions(b"{}").is_err());
        assert_eq!(
            parse_actions(br#"{"actions":[{"type":"wait","ms":5}]}"#).unwrap(),
            [Action::Wait { ms: 5 }]
        );
    }

    #[test]
    fn the_journal_keeps_kinds_and_counts_only() {
        let input = json!({"actions": [
            {"type": "type", "text": "hunter2"},
            {"type": "key", "keys": "ctrl+alt+Delete"},
            {"type": "type", "text": "again"},
            {"type": "secret-word"},
        ]});
        let v = redact_input(&input);
        let text = v.to_string();
        for secret in ["hunter2", "Delete", "again", "secret-word"] {
            assert!(!text.contains(secret), "{secret} in {text}");
        }
        assert_eq!(v["actions"]["type"], 2);
        assert_eq!(v["actions"]["key"], 1);
        assert_eq!(v["actions"]["invalid"], 1);
        assert_eq!(v["count"], 4);
    }

    #[test]
    fn a_display_needs_a_size_memory_and_a_runtime_that_has_them() {
        let caps = |display| RuntimeCapabilities {
            tier: basera_core::Tier::Gvisor,
            isolation: basera_core::Isolation::TenantBoundary,
            exec: true,
            processes: true,
            interpreter: true,
            egress: true,
            freeze: true,
            images: true,
            pty: true,
            pipes: true,
            ports: true,
            accelerators: false,
            display,
            checkpoint: basera_core::Checkpoint::Memory,
            unavailable: None,
        };
        let d = DisplaySpec::default();
        assert!(check(None, Some(1), &caps(false), "light").is_ok());
        assert!(check(Some(&d), None, &caps(true), "gvisor").is_ok());
        assert!(check(Some(&d), Some(MIN_MEMORY_BYTES), &caps(true), "gvisor").is_ok());
        let low = check(Some(&d), Some(256 << 20), &caps(true), "gvisor").unwrap_err();
        assert!(low.1.message.contains("512 MiB"), "{}", low.1.message);
        let rt = check(Some(&d), None, &caps(false), "light").unwrap_err();
        assert!(rt.1.message.contains("light"), "{}", rt.1.message);
        let size = DisplaySpec {
            width: 10,
            height: 10,
        };
        assert!(check(Some(&size), None, &caps(true), "gvisor").is_err());
    }
}
