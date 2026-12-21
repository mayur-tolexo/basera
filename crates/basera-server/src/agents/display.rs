//! `.../agents/{name}/display`: the agent's screen, seen and driven. Every reply
//! comes from inside the sandbox, so it is checked and re-encoded before it goes anywhere. The
//! journal records action kinds and counts, never typed text or key names.

use super::display_marks;
use super::display_shape as shape;
use super::tools::sandbox_err;
use super::{AgentManager, Live};
use crate::error::ApiErr;
use axum::http::StatusCode;
use base64::Engine;
use basera_api::display::{
    A11yNode, A11yQuery, A11yTree, ActResult, Action, ActionResult, ControllerError,
    CoordinateSpace, DisplaySpec, DisplayStatus, FEATURE_A11Y, FEATURE_OCR, Image, ImageFormat,
    MAX_A11Y_NODES, MAX_A11Y_TEXT_CHARS, MAX_HEIGHT, MAX_NODE_ID_BYTES, MAX_OCR_WORDS,
    MAX_REPLY_BYTES, MAX_TITLE_CHARS, MAX_WIDTH, MAX_WINDOWS, MIN_MEMORY_BYTES, Mark, OcrResult,
    OcrText, Op, Rect, Reply, ScaleTo, Window, check_actions,
};
use basera_platform::{PlatformError, RuntimeCapabilities};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;

const B64: base64::engine::GeneralPurpose = base64::engine::general_purpose::STANDARD;
/// The most of a controller's error message passed on.
const MAX_MESSAGE: usize = 1024;
/// JPEG quality asked of the controller for an image the daemon reshapes and encodes again.
const RESHAPE_QUALITY: u8 = 90;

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
        "not_supported" => ApiErr::new(
            StatusCode::CONFLICT,
            "display_outdated",
            format!("agent {name}'s display was started by an older release: {message}"),
        ),
        "not_available" => ApiErr::new(
            StatusCode::CONFLICT,
            "display_feature_unavailable",
            format!("agent {name}'s display can't do that: {message}"),
        ),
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

/// Whether `r` is a non-empty rectangle inside a `w`×`h` image, without overflowing.
fn inside(r: Rect, w: u32, h: u32) -> bool {
    r.width > 0
        && r.height > 0
        && u64::from(r.x) + u64::from(r.width) <= u64::from(w)
        && u64::from(r.y) + u64::from(r.height) <= u64::from(h)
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
    let changed = match i.changed {
        Some(r) if !inside(r, i.width, i.height) => {
            return Err(bad_reply("a changed area outside its image"));
        }
        c => c,
    };
    let image = Image {
        format: want,
        width: i.width,
        height: i.height,
        data: B64.encode(&bytes),
        token: i.token.as_deref().map(checked_token).transpose()?,
        changed,
        scale: None,
        region: None,
        // Only the daemon marks a screenshot.
        marks: None,
    };
    Ok((image, bytes))
}

/// A screen token is the controller's: short, and only letters, digits, dots, `-` and `_`.
fn checked_token(t: &str) -> Result<String, ApiErr> {
    if !well_formed(t, 64) {
        return Err(bad_reply("a malformed screen token"));
    }
    Ok(t.to_owned())
}

fn well_formed(t: &str, max: usize) -> bool {
    !t.is_empty()
        && t.len() <= max
        && t.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
}

/// This sandbox's salt for screen tokens. The controller's own token is part of its memory, so
/// every fork and every restore of one checkpoint starts from the same one: the salt tells
/// their screens apart.
fn incarnation(live: &Live) -> String {
    use std::hash::{Hash, Hasher};
    static BOOT: std::sync::LazyLock<u128> = std::sync::LazyLock::new(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos())
    });
    let mut h = std::collections::hash_map::DefaultHasher::new();
    (&live.uid, live.sandbox_id, *BOOT).hash(&mut h);
    format!("{:x}", h.finish())
}

/// The token callers see for the controller's token `t`: 16 URL-safe characters, whatever
/// shape the controller's own takes.
fn public_token(live: &Live, t: &str) -> String {
    use sha2::{Digest, Sha256};
    let h = Sha256::new()
        .chain_update(incarnation(live))
        .chain_update([0])
        .chain_update(t)
        .finalize();
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&h[..12])
}

/// The controller's token a caller's token stands for, if it names the last screen shown here.
fn ours(live: &Live, token: &str) -> Option<String> {
    let last = live.shot_token.lock().ok()?.clone()?;
    (public_token(live, &last) == token).then_some(last)
}

/// Remembers the controller's token `t` as the last screen shown and answers its public one.
fn shown(live: &Live, t: String) -> String {
    let public = public_token(live, &t);
    if let Ok(mut last) = live.shot_token.lock() {
        *last = Some(t);
    }
    public
}

fn stamp(live: &Live, img: &mut Image) {
    if let Some(t) = img.token.take() {
        img.token = Some(shown(live, t));
    }
}

fn out_of_bounds(what: String, index: Option<usize>) -> ApiErr {
    let e = ApiErr::new(StatusCode::UNPROCESSABLE_ENTITY, "out_of_bounds", what);
    match index {
        Some(i) => e.with_fields(json!({"index": i})),
        None => e,
    }
}

/// Cuts a checked PNG to `region` (display pixels), scales it by `scale_to`, and encodes it as
/// asked. The changed area and the scale are given in the returned image's pixels.
pub(crate) fn shaped(
    img: &Image,
    bytes: &[u8],
    region: Option<Rect>,
    scale_to: Option<ScaleTo>,
    format: ImageFormat,
    quality: Option<u8>,
    marks: &[Mark],
) -> Result<(Image, Vec<u8>), ApiErr> {
    let rgb = match img.format {
        ImageFormat::Png => shape::decode_png(bytes),
        ImageFormat::Jpeg => shape::decode_jpeg(bytes, img.width, img.height),
    }
    .map_err(bad_reply)?;
    let full = Rect {
        x: 0,
        y: 0,
        width: rgb.width,
        height: rgb.height,
    };
    let region = region.unwrap_or(full);
    if !inside(region, rgb.width, rgb.height) {
        return Err(out_of_bounds(
            format!("region is outside the {}x{} display", rgb.width, rgb.height),
            None,
        ));
    }
    let cut = if region == full {
        rgb
    } else {
        shape::crop(&rgb, region)
    };
    let factor = scale_to.map_or(1.0, |s| s.factor(cut.width, cut.height));
    let mut out = shape::scale(&cut, factor);
    // Drawn after scaling, so the numbers stay readable however small the image.
    let drawn: Vec<Mark> = marks
        .iter()
        .filter_map(|m| {
            let rect = shape::map_rect(m.rect, region, factor, (out.width, out.height))?;
            Some(Mark { rect, ..m.clone() })
        })
        .collect();
    display_marks::draw(&mut out, &drawn);
    let data = shape::encode(&out, format, quality).map_err(ApiErr::internal)?;
    let image = Image {
        format,
        width: out.width,
        height: out.height,
        data: B64.encode(&data),
        token: img.token.clone(),
        changed: img
            .changed
            .and_then(|c| shape::map_rect(c, region, factor, (out.width, out.height))),
        scale: scale_to.map(|_| factor),
        region: (region != full).then_some(region),
        marks: (!marks.is_empty()).then_some(drawn),
    };
    Ok((image, data))
}

/// [`shaped`], off the async workers: decoding, scaling and encoding a large screen takes a
/// while.
async fn shaped_off(
    img: Image,
    bytes: Vec<u8>,
    region: Option<Rect>,
    scale_to: Option<ScaleTo>,
    format: ImageFormat,
    quality: Option<u8>,
    marks: Vec<Mark>,
) -> Result<(Image, Vec<u8>), ApiErr> {
    tokio::task::spawn_blocking(move || {
        shaped(&img, &bytes, region, scale_to, format, quality, &marks)
    })
    .await
    .map_err(ApiErr::internal)?
}

/// The format asked of the controller for an image the daemon will reshape into `format`.
fn reshape_source(format: ImageFormat) -> (ImageFormat, Option<u8>) {
    match format {
        ImageFormat::Png => (ImageFormat::Png, None),
        ImageFormat::Jpeg => (ImageFormat::Jpeg, Some(RESHAPE_QUALITY)),
    }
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
        features: s
            .features
            .iter()
            .filter(|f| [FEATURE_A11Y, FEATURE_OCR].contains(&f.as_str()))
            .cloned()
            .collect(),
    })
}

/// The controller's code for an error, or `internal` for one it shouldn't send.
fn known(e: &ControllerError) -> ControllerError {
    let code = match e.code.as_str() {
        c @ ("not_ready" | "timeout" | "invalid_action" | "x_error" | "not_enabled"
        | "too_large" | "not_supported" | "not_available") => c,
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
    let mut s = status_of(&live).await?;
    s["control"] =
        serde_json::to_value(super::control::view(mgr, &live).await).map_err(ApiErr::internal)?;
    Ok(s)
}

/// `GET display/control`.
pub async fn control(
    mgr: &Arc<AgentManager>,
    tenant: &str,
    name: &str,
) -> Result<basera_api::display::Control, ApiErr> {
    let live = mgr.live(tenant, name).await?;
    Ok(super::control::view(mgr, &live).await)
}

/// `GET display/control/wait`: answers when the agent holds its display again, or at
/// `timeout_s`, without waking or keeping awake a suspended agent.
pub async fn wait_control(
    mgr: &Arc<AgentManager>,
    tenant: &str,
    name: &str,
    timeout_s: u64,
) -> Result<basera_api::display::Control, ApiErr> {
    if !(1..=basera_api::display::MAX_CONTROL_WAIT_S).contains(&timeout_s) {
        return Err(ApiErr::invalid(
            format!(
                "timeout_s is 1 to {}",
                basera_api::display::MAX_CONTROL_WAIT_S
            ),
            vec![],
        ));
    }
    let uid = mgr.uid_of(tenant, name).await?;
    Ok(super::control::wait(
        mgr,
        tenant,
        name,
        &uid,
        std::time::Duration::from_secs(timeout_s),
    )
    .await)
}

/// `POST display/control`.
pub async fn set_control(
    mgr: &Arc<AgentManager>,
    tenant: &str,
    name: &str,
    principal: &str,
    req: basera_api::display::ControlRequest,
) -> Result<basera_api::display::Control, ApiErr> {
    let live = mgr.live(tenant, name).await?;
    if live.sandbox.display.is_none() {
        return Err(ApiErr::new(
            StatusCode::CONFLICT,
            "display_not_enabled",
            format!("agent {name} has no display"),
        ));
    }
    super::control::set(mgr, &live, principal, req).await
}

pub(crate) async fn status_of(live: &Live) -> Result<Value, ApiErr> {
    let r = send(live, Op::Status).await?;
    if let Some(e) = &r.error {
        return Err(controller_err(&live.name, &known(e), None));
    }
    let s = r.status.ok_or_else(|| bad_reply("no status"))?;
    serde_json::to_value(checked_status(&s)?).map_err(ApiErr::internal)
}

/// What a screenshot asks for.
#[derive(Debug, Clone, Default, PartialEq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShotQuery {
    #[serde(default)]
    pub format: ImageFormat,
    #[serde(default)]
    pub quality: Option<u8>,
    /// Fit the image inside a box: `xga`, `wxga` or a longest edge in pixels.
    #[serde(default)]
    pub scale_to: Option<ScaleTo>,
    /// Only this rectangle of the display, in display pixels.
    #[serde(default)]
    pub region: Option<Rect>,
    /// A token from an earlier screenshot: answered `unchanged` when the screen still is.
    #[serde(default)]
    pub if_changed_since: Option<String>,
    /// `changed`: only the area that changed since `if_changed_since`.
    #[serde(default)]
    pub crop: Option<Crop>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Crop {
    Changed,
}

/// A screenshot: the image and its bytes, or the token of a screen that hasn't changed.
#[derive(Debug)]
pub enum Shot {
    Image(Image, Vec<u8>),
    Unchanged(String),
}

/// A screenshot, checked and shaped.
pub(crate) async fn screenshot_of(live: &Live, q: &ShotQuery) -> Result<Shot, ApiErr> {
    if q.quality.is_some_and(|q| !(1..=100).contains(&q)) {
        return Err(ApiErr::invalid("quality is 1 to 100", vec![]));
    }
    if q.crop.is_some() && q.if_changed_since.is_none() {
        return Err(ApiErr::invalid(
            "crop=changed needs if_changed_since",
            vec![],
        ));
    }
    if q.scale_to.is_some_and(|s| !s.valid()) {
        return Err(ApiErr::invalid(
            "scale_to is xga, wxga or a longest edge of 64 to 3840",
            vec![],
        ));
    }
    let plain = q.scale_to.is_none() && q.region.is_none() && q.crop.is_none();
    let (want, quality) = if plain {
        (q.format, q.quality)
    } else {
        reshape_source(q.format)
    };
    // A token from another sandbox, or from before this one started, names no screen here.
    let since = q.if_changed_since.as_deref().and_then(|t| ours(live, t));
    let ask = |since| Op::Screenshot {
        format: want,
        quality,
        if_changed_since: since,
    };
    let mut r = send(live, ask(since.clone())).await?;
    // A display started before protocol 2 can't compare: the condition is dropped, as HTTP lets
    // a server do, and the whole screen comes back.
    if since.is_some() && r.error.as_ref().is_some_and(|e| e.code == "not_supported") {
        r = send(live, ask(None)).await?;
    }
    if let Some(e) = &r.error {
        return Err(controller_err(&live.name, &known(e), None));
    }
    if let Some(t) = &r.unchanged {
        return Ok(Shot::Unchanged(shown(live, checked_token(t)?)));
    }
    let image = r.image.ok_or_else(|| bad_reply("no image"))?;
    let (img, bytes) = checked_image(&image, want)?;
    let (mut img, bytes) = if plain {
        (img, bytes)
    } else {
        let region = match q.crop {
            // A screen the token didn't name comes whole.
            Some(Crop::Changed) => img.changed.or(q.region),
            None => q.region,
        };
        shaped_off(img, bytes, region, q.scale_to, q.format, q.quality, vec![]).await?
    };
    stamp(live, &mut img);
    Ok(Shot::Image(img, bytes))
}

/// `GET display/screenshot`.
pub async fn screenshot(
    mgr: &Arc<AgentManager>,
    tenant: &str,
    name: &str,
    q: &ShotQuery,
) -> Result<Shot, ApiErr> {
    let live = mgr.live(tenant, name).await?;
    let _busy = live.busy();
    let shot = screenshot_of(&live, q).await?;
    super::recording::saw_shot(mgr, &live, q, &shot).await;
    Ok(shot)
}

/// `GET display/windows`: the top-level windows, top of the stack first.
pub async fn windows(
    mgr: &Arc<AgentManager>,
    tenant: &str,
    name: &str,
) -> Result<Vec<Window>, ApiErr> {
    let live = mgr.live(tenant, name).await?;
    let _busy = live.busy();
    let r = act_on(&live, vec![Action::Windows], &ActOptions::default()).await?;
    Ok(r.results
        .into_iter()
        .next()
        .and_then(|r| r.windows)
        .unwrap_or_default())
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

/// How an action list's coordinates and screenshots are scaled.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ActOptions {
    pub scale_to: Option<ScaleTo>,
    pub coordinate_space: CoordinateSpace,
}

/// Maps scaled coordinates in `actions` to display pixels, refusing one outside the scaled
/// image with its index.
fn to_display(actions: &mut [Action], factor: f64, (w, h): (u32, u32)) -> Result<(), ApiErr> {
    let (sw, sh) = shape::scaled_size(w, h, factor);
    let map = |i: usize, x: &mut i32, y: &mut i32| -> Result<(), ApiErr> {
        if *x < 0 || *y < 0 || *x as u32 >= sw || *y as u32 >= sh {
            return Err(out_of_bounds(
                format!("actions[{i}]: ({x}, {y}) is outside the {sw}x{sh} scaled image"),
                Some(i),
            ));
        }
        *x = ((f64::from(*x) * factor).round() as i32).min(w as i32 - 1);
        *y = ((f64::from(*y) * factor).round() as i32).min(h as i32 - 1);
        Ok(())
    };
    for (i, a) in actions.iter_mut().enumerate() {
        match a {
            Action::Move { x, y } => map(i, x, y)?,
            Action::Click {
                x: Some(x),
                y: Some(y),
                ..
            }
            | Action::Scroll {
                x: Some(x),
                y: Some(y),
                ..
            } => map(i, x, y)?,
            Action::Drag { path, .. } => {
                for [x, y] in path.iter_mut() {
                    map(i, x, y)?;
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// What one result may carry: what its action returns, and nothing else.
fn checked_result(
    r: ActionResult,
    action: Option<&Action>,
    sent: Option<ImageFormat>,
    opts: &ActOptions,
    factor: f64,
) -> Result<ActionResult, ApiErr> {
    let image = match (r.image, action, sent) {
        (None, _, _) => None,
        (Some(i), Some(Action::Screenshot { .. }), Some(sent)) => Some(checked_image(&i, sent)?.0),
        _ => return Err(bad_reply("an image no action asked for")),
    };
    let waiting = matches!(action, Some(Action::WaitStable { .. }));
    if !waiting && (r.stable.is_some() || r.waited_ms.is_some()) {
        return Err(bad_reply("a wait result no action asked for"));
    }
    let scaled = opts.coordinate_space == CoordinateSpace::Scaled;
    // The inverse of the forward map's rounding, so a click reports where it was sent.
    let back = |v: i32| {
        if scaled {
            (f64::from(v) / factor).round().max(0.0) as i32
        } else {
            v
        }
    };
    let size = |v: u32| {
        if scaled {
            ((f64::from(v) / factor).round() as u32).max(1)
        } else {
            v
        }
    };
    let windows = match (r.windows, action) {
        (None, _) => None,
        (Some(ws), Some(Action::Windows)) => Some(
            ws.into_iter()
                .take(MAX_WINDOWS)
                .map(|w| Window {
                    title: clip(&w.title).chars().take(MAX_TITLE_CHARS).collect(),
                    x: back(w.x),
                    y: back(w.y),
                    width: size(w.width),
                    height: size(w.height),
                    ..w
                })
                .collect(),
        ),
        _ => return Err(bad_reply("windows no action asked for")),
    };
    Ok(ActionResult {
        x: back(r.x),
        y: back(r.y),
        image,
        stable: r.stable,
        waited_ms: r.waited_ms.map(|w| w.min(60_000)),
        windows,
    })
}

/// Runs `actions` in order on `live`'s display. A failed action is in the answer (`failed_at`,
/// `error`); a refused list, a display that isn't up and a deadline passed are errors, the last
/// carrying the results so far.
pub(crate) async fn act_on(
    live: &Live,
    mut actions: Vec<Action>,
    opts: &ActOptions,
) -> Result<ActResult, ApiErr> {
    if let Err((index, why)) = check_actions(&actions) {
        return Err(ApiErr::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_action",
            format!("actions[{index}]: {why}"),
        )
        .with_fields(json!({"index": index})));
    }
    if opts.scale_to.is_some_and(|s| !s.valid()) {
        return Err(ApiErr::invalid(
            "scale_to is xga, wxga or a longest edge of 64 to 3840",
            vec![],
        ));
    }
    let scaled = opts.coordinate_space == CoordinateSpace::Scaled;
    if scaled && opts.scale_to.is_none() {
        return Err(ApiErr::invalid(
            "coordinate_space scaled needs scale_to",
            vec![],
        ));
    }
    let factor = match opts.scale_to {
        Some(s) => {
            let st: DisplayStatus =
                serde_json::from_value(status_of(live).await?).map_err(ApiErr::internal)?;
            let f = s.factor(st.width, st.height);
            if scaled {
                to_display(&mut actions, f, (st.width, st.height))?;
            }
            f
        }
        None => 1.0,
    };
    resolve_marks(live, &mut actions)?;
    // A screenshot to be scaled comes in its format at a high quality, and is encoded as asked
    // once it is.
    let asked = actions.clone();
    let sent: Vec<Option<ImageFormat>> = actions
        .iter_mut()
        .map(|a| match a {
            Action::Screenshot { format, quality } if opts.scale_to.is_some() => {
                (*format, *quality) = reshape_source(*format);
                Some(*format)
            }
            Action::Screenshot { format, .. } => Some(*format),
            _ => None,
        })
        .collect();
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
    let mut results = a
        .results
        .into_iter()
        .enumerate()
        .map(|(i, r)| {
            checked_result(
                r,
                asked.get(i),
                sent.get(i).copied().flatten(),
                opts,
                factor,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    // Protocol 1 put its only screenshot, the last action's, in `image` rather than its result.
    if let (Some(i), Some(at)) = (a.image, results.len().checked_sub(1))
        && results[at].image.is_none()
    {
        if !matches!(asked.get(at), Some(Action::Screenshot { .. })) {
            return Err(bad_reply("an image no action asked for"));
        }
        let sent = sent.get(at).copied().flatten().unwrap_or(ImageFormat::Png);
        results[at].image = Some(checked_image(&i, sent)?.0);
    }
    for (r, a) in results.iter_mut().zip(&asked) {
        let (Some(img), Action::Screenshot { format, quality }) = (r.image.take(), a) else {
            continue;
        };
        let mut img = match opts.scale_to {
            Some(s) => {
                let bytes = B64.decode(img.data.as_bytes()).map_err(ApiErr::internal)?;
                shaped_off(img, bytes, None, Some(s), *format, *quality, vec![])
                    .await?
                    .0
            }
            None => img,
        };
        stamp(live, &mut img);
        r.image = Some(img);
    }
    let image = results.iter().rev().find_map(|r| r.image.clone());
    let out = ActResult {
        results,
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

/// `POST display/actions`, journalled as `display_actions` with each kind's count, or as a
/// recorded step.
pub async fn act(
    mgr: &Arc<AgentManager>,
    tenant: &str,
    name: &str,
    principal: &str,
    actions: Vec<Action>,
    opts: &ActOptions,
) -> Result<ActResult, ApiErr> {
    let live = mgr.live(tenant, name).await?;
    let _busy = live.busy();
    super::control::agent_may_act(mgr, &live, &actions).await?;
    if let Some(r) =
        super::recording::act(mgr, &live, principal, "api", actions.clone(), opts).await
    {
        return r;
    }
    let counts = kinds(&actions);
    let result = act_on(&live, actions, opts).await;
    let entry = match &result {
        Ok(r) => json!({"actions": counts, "ok": r.error.is_none(), "failed_at": r.failed_at}),
        Err(e) => json!({"actions": counts, "ok": false, "error": e.1.code}),
    };
    mgr.journal(&live, "display_actions", principal, entry)
        .await;
    result
}

/// Turns each `click` on a mark into a click on its centre, in display pixels, from the last
/// marked screenshot.
fn resolve_marks(live: &Live, actions: &mut [Action]) -> Result<(), ApiErr> {
    if !actions
        .iter()
        .any(|a| matches!(a, Action::Click { mark: Some(_), .. }))
    {
        return Ok(());
    }
    let marks = live.marks.lock().map_err(ApiErr::internal)?.clone();
    let Some(marks) = marks else {
        return Err(ApiErr::new(
            StatusCode::CONFLICT,
            "no_marks",
            "take a marked screenshot (display/marks) before clicking a mark",
        ));
    };
    for (i, a) in actions.iter_mut().enumerate() {
        if let Action::Click { x, y, mark, .. } = a
            && let Some(id) = mark.take()
        {
            let m = marks.iter().find(|m| m.id == id).ok_or_else(|| {
                ApiErr::new(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "invalid_action",
                    format!("actions[{i}]: no mark {id} on the last marked screenshot"),
                )
                .with_fields(json!({"index": i}))
            })?;
            let (cx, cy) = m.rect.centre();
            (*x, *y) = (Some(cx), Some(cy));
        }
    }
    Ok(())
}

/// What the agent's programs say is on the screen, checked: their text is clipped and their
/// boxes must lie on the display.
fn checked_tree(t: A11yTree, (w, h): (u32, u32)) -> Result<A11yTree, ApiErr> {
    if t.nodes.len() > MAX_A11Y_NODES {
        return Err(bad_reply("more nodes than asked for"));
    }
    let text = |s: &str| -> String { clip(s).chars().take(MAX_A11Y_TEXT_CHARS).collect() };
    let nodes = t
        .nodes
        .into_iter()
        .map(|n| {
            if n.id.len() > MAX_NODE_ID_BYTES || n.rect.is_some_and(|r| !inside(r, w, h)) {
                return Err(bad_reply("a node outside the display or with a long id"));
            }
            Ok(A11yNode {
                role: text(&n.role),
                name: text(&n.name),
                description: text(&n.description),
                app: text(&n.app),
                states: n.states.iter().take(64).map(|s| text(s)).collect(),
                actions: n.actions.iter().take(16).map(|s| text(s)).collect(),
                ..n
            })
        })
        .collect::<Result<_, _>>()?;
    Ok(A11yTree { nodes, ..t })
}

fn display_size(st: &Value) -> Result<(u32, u32), ApiErr> {
    let st: DisplayStatus = serde_json::from_value(st.clone()).map_err(ApiErr::internal)?;
    Ok((st.width, st.height))
}

pub(crate) async fn a11y_of(live: &Live, q: A11yQuery) -> Result<A11yTree, ApiErr> {
    if q.max.is_some_and(|m| m == 0 || m as usize > MAX_A11Y_NODES) {
        return Err(ApiErr::invalid(
            format!("max is 1 to {MAX_A11Y_NODES}"),
            vec![],
        ));
    }
    let size = display_size(&status_of(live).await?)?;
    let r = send(
        live,
        Op::A11y {
            query: q,
            deadline_ms: 0,
        },
    )
    .await?;
    if let Some(e) = &r.error {
        return Err(controller_err(&live.name, &known(e), None));
    }
    checked_tree(r.a11y.ok_or_else(|| bad_reply("no tree"))?, size)
}

/// `GET display/a11y`: the accessibility nodes matching the query, in tree order.
pub async fn a11y(
    mgr: &Arc<AgentManager>,
    tenant: &str,
    name: &str,
    q: A11yQuery,
) -> Result<A11yTree, ApiErr> {
    let live = mgr.live(tenant, name).await?;
    let _busy = live.busy();
    a11y_of(&live, q).await
}

/// Refuses OCR while the agent spent its budget in the last minute, answering when it may try.
fn ocr_budget(mgr: &AgentManager, live: &Live) -> Result<(), ApiErr> {
    let budget = mgr.cfg.display_ocr_cpu;
    let window = std::time::Duration::from_secs(60);
    let mut spent = live.ocr_cpu.lock().map_err(ApiErr::internal)?;
    let now = std::time::Instant::now();
    while spent
        .front()
        .is_some_and(|(t, _)| now.duration_since(*t) >= window)
    {
        spent.pop_front();
    }
    let used: u64 = spent.iter().map(|(_, ms)| ms).sum();
    if used < budget.as_millis() as u64 {
        return Ok(());
    }
    let retry = spent.front().map_or(window, |(t, _)| {
        window.saturating_sub(now.duration_since(*t))
    });
    Err(ApiErr::new(
        StatusCode::TOO_MANY_REQUESTS,
        "ocr_budget_exceeded",
        format!(
            "agent {}'s display used {used} ms of CPU on OCR in the last minute, its budget is {} ms",
            live.name,
            budget.as_millis()
        ),
    )
    .with_fields(json!({"retry_after_s": retry.as_secs().max(1)})))
}

pub(crate) async fn text_of(
    mgr: &AgentManager,
    live: &Live,
    region: Option<Rect>,
    find: Option<String>,
) -> Result<OcrResult, ApiErr> {
    if find
        .as_deref()
        .is_some_and(|f| f.trim().is_empty() || f.chars().count() > MAX_A11Y_TEXT_CHARS)
    {
        return Err(ApiErr::invalid(
            format!("find is 1 to {MAX_A11Y_TEXT_CHARS} characters"),
            vec![],
        ));
    }
    ocr_budget(mgr, live)?;
    let (w, h) = display_size(&status_of(live).await?)?;
    if let Some(r) = region
        && !inside(r, w, h)
    {
        return Err(out_of_bounds(
            format!("region is outside the {w}x{h} display"),
            None,
        ));
    }
    let r = send(
        live,
        Op::Ocr {
            region,
            find,
            deadline_ms: 0,
        },
    )
    .await?;
    if let Some(e) = &r.error {
        return Err(controller_err(&live.name, &known(e), None));
    }
    let o = r.ocr.ok_or_else(|| bad_reply("no text"))?;
    // Counted even when the answer is then refused: the CPU was spent.
    if let Ok(mut spent) = live.ocr_cpu.lock() {
        spent.push_back((std::time::Instant::now(), o.cpu_ms.min(60_000)));
    }
    if o.matches.len() > MAX_OCR_WORDS {
        return Err(bad_reply("more words than the limit"));
    }
    let matches = o
        .matches
        .into_iter()
        .map(|m| {
            if !inside(m.rect, w, h) {
                return Err(bad_reply("text outside the display"));
            }
            Ok(OcrText {
                text: clip(&m.text).chars().take(MAX_A11Y_TEXT_CHARS).collect(),
                confidence: if m.confidence.is_finite() {
                    m.confidence.clamp(0.0, 100.0)
                } else {
                    0.0
                },
                ..m
            })
        })
        .collect::<Result<_, _>>()?;
    Ok(OcrResult { matches, ..o })
}

/// `GET display/text`: the words on the screen, or with `find`, where that text is.
pub async fn text(
    mgr: &Arc<AgentManager>,
    tenant: &str,
    name: &str,
    region: Option<Rect>,
    find: Option<String>,
) -> Result<OcrResult, ApiErr> {
    let live = mgr.live(tenant, name).await?;
    let _busy = live.busy();
    text_of(mgr, &live, region, find).await
}

/// Where a marked screenshot's marks come from.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarksFrom {
    #[default]
    All,
    A11y,
    Ocr,
}

/// A screenshot with numbered boxes drawn on it, and the boxes in its pixels. Each source the
/// display lacks is skipped; with neither, the call is refused.
pub(crate) async fn marked_of(
    mgr: &AgentManager,
    live: &Live,
    from: MarksFrom,
    q: &ShotQuery,
) -> Result<Image, ApiErr> {
    if q.if_changed_since.is_some() || q.crop.is_some() {
        return Err(ApiErr::invalid(
            "a marked screenshot is always whole: no if_changed_since or crop",
            vec![],
        ));
    }
    let unavailable = |e: &ApiErr| e.1.code == "display_feature_unavailable";
    let mut first_err = None;
    let nodes = if from != MarksFrom::Ocr {
        let q = A11yQuery {
            interactive: true,
            visible: true,
            ..Default::default()
        };
        match a11y_of(live, q).await {
            Ok(t) => t.nodes,
            Err(e) if unavailable(&e) && from == MarksFrom::All => {
                first_err = Some(e);
                vec![]
            }
            Err(e) => return Err(e),
        }
    } else {
        vec![]
    };
    let words = if from != MarksFrom::A11y {
        match text_of(mgr, live, None, None).await {
            Ok(o) => o.matches,
            Err(e) if unavailable(&e) && from == MarksFrom::All && first_err.is_none() => vec![],
            Err(e) => return Err(e),
        }
    } else {
        vec![]
    };
    let marks = display_marks::build(&nodes, &words);
    let (format, quality) = reshape_source(q.format);
    let plain = ShotQuery {
        format,
        quality,
        ..Default::default()
    };
    let shot = screenshot_of(live, &plain).await?;
    let Shot::Image(img, bytes) = shot else {
        return Err(bad_reply("an unchanged answer to a whole screenshot"));
    };
    // screenshot_of stamped its token already.
    let (img, _) = shaped_off(
        img,
        bytes,
        q.region,
        q.scale_to,
        q.format,
        q.quality,
        marks.clone(),
    )
    .await?;
    // Clicks by mark go where the mark was on the display, whatever the image's scale.
    let drawn: Vec<u32> = img.marks.iter().flatten().map(|m| m.id).collect();
    let kept = marks
        .into_iter()
        .filter(|m| drawn.contains(&m.id))
        .collect();
    *live.marks.lock().map_err(ApiErr::internal)? = Some(kept);
    Ok(img)
}

/// `GET display/marks`: a marked screenshot as JSON.
pub async fn marks(
    mgr: &Arc<AgentManager>,
    tenant: &str,
    name: &str,
    from: MarksFrom,
    q: &ShotQuery,
) -> Result<Image, ApiErr> {
    let live = mgr.live(tenant, name).await?;
    let _busy = live.busy();
    marked_of(mgr, &live, from, q).await
}

/// `GET display/a11y`'s query: `role`, `name`, `interactive`, `visible` and `max`.
pub fn a11y_query(raw: Option<&str>) -> Result<A11yQuery, ApiErr> {
    let mut q = A11yQuery::default();
    for (k, v) in form_urlencoded::parse(raw.unwrap_or("").as_bytes()) {
        let flag = |v: &str| match v {
            "" | "true" | "1" => Ok(true),
            "false" | "0" => Ok(false),
            _ => Err(ApiErr::bad_request(format!("{k} is true or false"))),
        };
        match k.as_ref() {
            "role" if !v.is_empty() => q.role = Some(v.into_owned()),
            "name" if !v.is_empty() => q.name = Some(v.into_owned()),
            "interactive" => q.interactive = flag(&v)?,
            "visible" => q.visible = flag(&v)?,
            "max" => {
                q.max = Some(
                    v.parse()
                        .map_err(|_| ApiErr::bad_request("max is a number"))?,
                )
            }
            _ => return Err(ApiErr::bad_request(format!("unknown option {k:?}"))),
        }
    }
    Ok(q)
}

/// `GET display/text`'s query: `find` and `region=x,y,w,h`.
pub fn text_query(raw: Option<&str>) -> Result<(Option<Rect>, Option<String>), ApiErr> {
    let (mut region, mut find) = (None, None);
    for (k, v) in form_urlencoded::parse(raw.unwrap_or("").as_bytes()) {
        match k.as_ref() {
            "find" => find = Some(v.into_owned()),
            "region" => region = Some(parse_region(&v)?),
            _ => return Err(ApiErr::bad_request(format!("unknown option {k:?}"))),
        }
    }
    Ok((region, find))
}

/// `GET display/marks`'s query: `from` (`all`, `a11y` or `ocr`) and the screenshot's.
pub fn marks_query(raw: Option<&str>) -> Result<(MarksFrom, ShotQuery), ApiErr> {
    let mut from = MarksFrom::All;
    let mut rest = Vec::new();
    for pair in raw.unwrap_or("").split('&').filter(|p| !p.is_empty()) {
        match pair.split_once('=').unwrap_or((pair, "")) {
            ("from", "all") => from = MarksFrom::All,
            ("from", "a11y") => from = MarksFrom::A11y,
            ("from", "ocr") => from = MarksFrom::Ocr,
            ("from", _) => return Err(ApiErr::bad_request("from is all, a11y or ocr")),
            _ => rest.push(pair),
        }
    }
    Ok((from, screenshot_query(Some(&rest.join("&")))?))
}

fn parse_region(v: &str) -> Result<Rect, ApiErr> {
    let n: Vec<u32> = v.split(',').filter_map(|n| n.parse().ok()).collect();
    let [x, y, width, height] = n[..] else {
        return Err(ApiErr::bad_request("region is x,y,width,height"));
    };
    Ok(Rect {
        x,
        y,
        width,
        height,
    })
}

/// `GET display/screenshot`'s query: `format`, `quality`, `scale_to`, `region=x,y,w,h`,
/// `if_changed_since` and `crop=changed`.
pub fn screenshot_query(raw: Option<&str>) -> Result<ShotQuery, ApiErr> {
    let mut q = ShotQuery::default();
    for pair in raw.unwrap_or("").split('&').filter(|p| !p.is_empty()) {
        match pair.split_once('=').unwrap_or((pair, "")) {
            ("format", "png") => q.format = ImageFormat::Png,
            ("format", "jpeg" | "jpg") => q.format = ImageFormat::Jpeg,
            ("format", _) => return Err(ApiErr::bad_request("format is png or jpeg")),
            ("quality", v) => {
                q.quality = Some(
                    v.parse::<u8>()
                        .ok()
                        .filter(|v| (1..=100).contains(v))
                        .ok_or_else(|| ApiErr::bad_request("quality is 1 to 100"))?,
                )
            }
            ("scale_to", v) => {
                q.scale_to = Some(ScaleTo::parse(v).ok_or_else(|| {
                    ApiErr::bad_request("scale_to is xga, wxga or a longest edge of 64 to 3840")
                })?)
            }
            ("region", v) => q.region = Some(parse_region(v)?),
            ("if_changed_since", v) if !v.is_empty() => q.if_changed_since = Some(v.into()),
            ("crop", "changed") => q.crop = Some(Crop::Changed),
            ("crop", _) => return Err(ApiErr::bad_request("crop is changed")),
            (k, _) => return Err(ApiErr::bad_request(format!("unknown option {k:?}"))),
        }
    }
    Ok(q)
}

/// `{"actions": [...], "scale_to"?, "coordinate_space"?}`: an action that doesn't parse is
/// refused with its index, as one past a limit is.
pub fn parse_actions(body: &[u8]) -> Result<(Vec<Action>, ActOptions), ApiErr> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Body {
        actions: Vec<Value>,
        #[serde(default)]
        scale_to: Option<ScaleTo>,
        #[serde(default)]
        coordinate_space: CoordinateSpace,
    }
    let b: Body =
        serde_json::from_slice(body).map_err(|e| ApiErr::bad_request(format!("body: {e}")))?;
    let opts = ActOptions {
        scale_to: b.scale_to,
        coordinate_space: b.coordinate_space,
    };
    let actions = b
        .actions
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
        .collect::<Result<Vec<_>, _>>()?;
    Ok((actions, opts))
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
            token: None,
            changed: None,
            scale: None,
            region: None,
            marks: None,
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
        assert_eq!(screenshot_query(None).unwrap(), ShotQuery::default());
        let q = screenshot_query(Some(
            "format=jpeg&quality=40&scale_to=xga&region=1,2,30,40&if_changed_since=a.1&crop=changed",
        ))
        .unwrap();
        assert_eq!((q.format, q.quality), (ImageFormat::Jpeg, Some(40)));
        assert_eq!(q.scale_to, ScaleTo::parse("xga"));
        assert_eq!(
            q.region,
            Some(Rect {
                x: 1,
                y: 2,
                width: 30,
                height: 40
            })
        );
        assert_eq!(
            (q.if_changed_since.as_deref(), q.crop),
            (Some("a.1"), Some(Crop::Changed))
        );
        for bad in [
            "format=gif",
            "quality=0",
            "quality=101",
            "zoom=2",
            "scale_to=8",
            "region=1,2,3",
            "crop=all",
        ] {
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
            parse_actions(br#"{"actions":[{"type":"wait","ms":5}]}"#)
                .unwrap()
                .0,
            [Action::Wait { ms: 5 }]
        );
        let (_, o) = parse_actions(
            br#"{"actions":[{"type":"cursor"}],"scale_to":"wxga","coordinate_space":"scaled"}"#,
        )
        .unwrap();
        assert_eq!(
            (o.scale_to, o.coordinate_space),
            (ScaleTo::parse("wxga"), CoordinateSpace::Scaled)
        );
    }

    #[test]
    fn screen_tokens_from_old_and_new_controllers_pass() {
        for t in ["Xk3-_9aZ0bQ1rT2u", "18a2f.4"] {
            assert_eq!(checked_token(t).unwrap(), t);
        }
        for bad in ["", "a/b", "a b", "a\"b", &"a".repeat(65)] {
            assert!(checked_token(bad).is_err(), "{bad}");
        }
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
            transparent_egress: false,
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
