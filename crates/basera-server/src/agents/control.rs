//! Who may give a display input: the agent, the people in its live views, or both
//! (`display/control`). A handoff to a person comes with a link to a page for them, is kept on
//! disk while the agent suspends, and lapses back to the agent at its timeout.

use super::{AgentManager, Live};
use crate::error::ApiErr;
use axum::http::StatusCode;
use basera_api::display::{
    Control, ControlRequest, DEFAULT_HANDOFF_S, HANDOFF_PREFIX, HandoffEnd, Holder,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::path::Path;
use std::time::{Duration, Instant};

/// A handoff as it is kept on disk: what a suspended agent keeps, and what a link is checked
/// against before anything wakes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    pub secret: String,
    pub by: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    pub since: DateTime<Utc>,
    pub until: DateTime<Utc>,
}

impl Record {
    pub fn read(path: &Path) -> Option<Record> {
        serde_json::from_slice(&std::fs::read(path).ok()?).ok()
    }

    fn write(&self, path: &Path) -> std::io::Result<()> {
        use std::io::Write;
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let tmp = path.with_extension("tmp");
        let mut f = std::fs::OpenOptions::new();
        f.write(true).create(true).truncate(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut f, 0o600);
        let mut f = f.open(&tmp)?;
        f.write_all(&serde_json::to_vec(self).map_err(std::io::Error::other)?)?;
        f.sync_all()?;
        std::fs::rename(&tmp, path)
    }

    /// Whether `secret` is this handoff's, still open at `now`.
    pub fn admits(&self, secret: &str, now: DateTime<Utc>) -> bool {
        now < self.until && constant_eq(self.secret.as_bytes(), secret.as_bytes())
    }
}

fn constant_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |d, (x, y)| d | (x ^ y)) == 0
}

/// 32 random bytes, URL safe; never a guessable fallback.
fn new_secret() -> Result<String, ApiErr> {
    use base64::Engine;
    let mut b = [0u8; 32];
    getrandom::fill(&mut b).map_err(|e| ApiErr::internal(format!("no randomness: {e}")))?;
    Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b))
}

/// The page's path for agent `name`'s handoff.
pub fn link_path(tenant: &str, name: &str, secret: &str) -> String {
    format!("{HANDOFF_PREFIX}/{tenant}/{name}/{secret}")
}

/// A running agent's display control.
#[derive(Debug, Default)]
pub struct ControlState {
    control: Control,
    /// When it changed, for how long the last holder held it.
    since: Option<Instant>,
    /// When a handoff to a person lapses.
    until: Option<Instant>,
    /// The open handoff's secret.
    secret: Option<String>,
    /// The secret of the handoff whose page a person has open: one at a time.
    viewing: Option<String>,
}

impl ControlState {
    /// The control now, after a lapsed handoff has gone back to the agent; with the journal
    /// entry of that lapse.
    fn current(&mut self, now: Instant) -> (Control, Option<Value>) {
        let lapsed = self.until.is_some_and(|u| now >= u);
        if !lapsed {
            return (self.control.clone(), None);
        }
        let entry = self.change(
            Holder::Agent,
            super::CONTROLLER,
            Some("the handoff timed out".into()),
            None,
            now,
        );
        (self.control.clone(), Some(entry))
    }

    fn end_of(&self, to: Holder, by: &str) -> Option<HandoffEnd> {
        if self.control.holder != Holder::Human || to == Holder::Human {
            return None;
        }
        Some(match by {
            super::CONTROLLER => HandoffEnd::Timeout,
            HANDOFF_PERSON => HandoffEnd::Done,
            _ => HandoffEnd::Cancelled,
        })
    }

    fn change(
        &mut self,
        to: Holder,
        by: &str,
        message: Option<String>,
        timeout: Option<Duration>,
        now: Instant,
    ) -> Value {
        let held_ms = self.since.map(|s| now.duration_since(s).as_millis() as u64);
        let from = self.control.holder;
        let end = self.end_of(to, by);
        let wall = Utc::now();
        self.control = Control {
            holder: to,
            by: Some(by.to_owned()),
            since: Some(rfc3339(wall)),
            message: message.clone(),
            until: timeout
                .map(|t| rfc3339(wall + chrono::Duration::from_std(t).unwrap_or_default())),
            link: None,
            end,
        };
        self.since = Some(now);
        self.until = timeout.map(|t| now + t);
        self.secret = None;
        let mut entry = json!({"from": from.as_str(), "to": to.as_str()});
        if let Some(e) = end {
            entry["end"] = json!(e.as_str());
        }
        if let Some(m) = message {
            entry["message"] = json!(m);
        }
        if let Some(ms) = held_ms {
            entry["held_ms"] = json!(ms);
        }
        if let Some(t) = timeout {
            entry["timeout_s"] = json!(t.as_secs());
        }
        entry
    }
}

/// The one person with a handoff's page open; let go when their view closes.
pub(crate) struct LinkViewer {
    live: std::sync::Arc<Live>,
    secret: String,
}

impl LinkViewer {
    /// The page's view of the open handoff `secret` names; refused while someone has it open.
    pub(crate) fn take(live: &std::sync::Arc<Live>, secret: &str) -> Result<Self, ApiErr> {
        let mut c = live
            .control
            .lock()
            .map_err(|_| ApiErr::internal("lock poisoned"))?;
        let open = c.control.holder == Holder::Human
            && c.secret
                .as_deref()
                .is_some_and(|s| constant_eq(s.as_bytes(), secret.as_bytes()));
        if !open {
            return Err(gone());
        }
        if c.viewing.as_deref() == Some(secret) {
            return Err(ApiErr::new(
                StatusCode::CONFLICT,
                "handoff_in_use",
                "someone already has this handoff open",
            ));
        }
        c.viewing = Some(secret.to_owned());
        Ok(Self {
            live: live.clone(),
            secret: secret.to_owned(),
        })
    }

    /// Whether the handoff it was opened for is still the one a person holds.
    pub(crate) fn holds(&self) -> bool {
        self.live.control.lock().is_ok_and(|c| {
            c.control.holder == Holder::Human && c.secret.as_deref() == Some(self.secret.as_str())
        })
    }
}

impl Drop for LinkViewer {
    fn drop(&mut self) {
        if let Ok(mut c) = self.live.control.lock()
            && c.viewing.as_deref() == Some(self.secret.as_str())
        {
            c.viewing = None;
        }
    }
}

/// Who ends a handoff by pressing Done on its page.
pub const HANDOFF_PERSON: &str = "handoff-link";

fn rfc3339(t: chrono::DateTime<Utc>) -> String {
    t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

impl Live {
    /// The holder now, without writing anything: what a live view checks per message.
    pub(crate) fn holder(&self) -> Holder {
        self.control
            .lock()
            .map(|c| {
                if c.until.is_some_and(|u| Instant::now() >= u) {
                    Holder::Agent
                } else {
                    c.control.holder
                }
            })
            .unwrap_or_default()
    }
}

/// The control now; a handoff that lapsed is journalled as it goes back to the agent.
pub(crate) async fn current(mgr: &AgentManager, live: &Live) -> Control {
    let (control, lapse) = match live.control.lock() {
        Ok(mut c) => c.current(Instant::now()),
        Err(_) => return Control::default(),
    };
    if let Some(entry) = lapse {
        remove(&mgr.handoff_record(&live.tenant, &live.uid));
        mgr.journal(live, "display_control", super::CONTROLLER, entry)
            .await;
    }
    control
}

/// Refuses the agent's input while a person holds the display.
pub(crate) async fn agent_may_act(
    mgr: &AgentManager,
    live: &Live,
    actions: &[basera_api::display::Action],
) -> Result<(), ApiErr> {
    if !actions.iter().any(|a| a.is_input()) {
        return Ok(());
    }
    agent_holds_input(mgr, live).await
}

/// Refuses input from the agent's side, such as DevTools, while a person holds the display.
pub(crate) async fn agent_holds_input(mgr: &AgentManager, live: &Live) -> Result<(), ApiErr> {
    let c = current(mgr, live).await;
    if c.holder != Holder::Human {
        return Ok(());
    }
    Err(ApiErr::new(
        StatusCode::CONFLICT,
        "human_in_control",
        format!(
            "a person has agent {}'s display{}",
            live.name,
            c.message
                .as_deref()
                .map(|m| format!(": {m}"))
                .unwrap_or_default()
        ),
    )
    .with_fields(json!({"control": c})))
}

/// `POST display/control`: gives the display to `req.holder`, journalled with who and why. A
/// handoff to a person answers its `link`, under the URL the call came in on.
pub(crate) async fn set(
    mgr: &AgentManager,
    live: &Live,
    principal: &str,
    req: ControlRequest,
) -> Result<Control, ApiErr> {
    if let Some(why) = req.error() {
        return Err(ApiErr::invalid(why, vec![]));
    }
    // A lapsed handoff is recorded before the change that follows it.
    current(mgr, live).await;
    let timeout = (req.holder == Holder::Human)
        .then(|| Duration::from_secs(req.timeout_s.unwrap_or(DEFAULT_HANDOFF_S)));
    let path = mgr.handoff_record(&live.tenant, &live.uid);
    // On disk before anything changes, so a failed write leaves the display as it was.
    let record = match timeout {
        Some(t) => {
            let now = Utc::now();
            let r = Record {
                secret: new_secret()?,
                by: principal.to_owned(),
                message: req.message.clone(),
                since: now,
                until: now + chrono::Duration::from_std(t).unwrap_or_default(),
            };
            r.write(&path).map_err(ApiErr::internal)?;
            Some(r)
        }
        None => None,
    };
    let (mut control, entry) = {
        let mut c = live
            .control
            .lock()
            .map_err(|_| ApiErr::internal("lock poisoned"))?;
        let entry = c.change(req.holder, principal, req.message, timeout, Instant::now());
        c.secret = record.as_ref().map(|r| r.secret.clone());
        (c.control.clone(), entry)
    };
    if record.is_none() {
        remove(&path);
    }
    mgr.journal(live, "display_control", principal, entry).await;
    if let Some(r) = record {
        control.link = Some(link(&live.tenant, &live.name, &r.secret));
    }
    Ok(control)
}

tokio::task_local! {
    /// The API's URL as this request reached it, for links to hand out.
    pub static REQUEST_BASE: String;
}

/// `scheme://host` of a request, from `X-Forwarded-Host` and `-Proto` behind a proxy.
pub fn base_of(h: &axum::http::HeaderMap) -> String {
    let https = h
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(',').next())
        .is_some_and(|p| p.trim() == "https");
    format!(
        "{}://{}",
        if https { "https" } else { "http" },
        crate::devtools::host(h)
    )
}

fn link(tenant: &str, name: &str, secret: &str) -> String {
    let base = REQUEST_BASE.try_with(String::clone).unwrap_or_default();
    format!("{base}{}", link_path(tenant, name, secret))
}

fn remove(path: &Path) {
    if let Err(e) = std::fs::remove_file(path)
        && e.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(path = %path.display(), error = %e, "could not remove a handoff record");
    }
}

/// `GET display/control` for an owner: the control, with the open handoff's link.
pub(crate) async fn view(mgr: &AgentManager, live: &Live) -> Control {
    let mut c = current(mgr, live).await;
    if c.holder == Holder::Human
        && let Some(secret) = live.control.lock().ok().and_then(|s| s.secret.clone())
    {
        c.link = Some(link(&live.tenant, &live.name, &secret));
    }
    c
}

/// Takes a handoff kept on disk back into a freshly started agent; one that lapsed while it
/// slept ends now, by timeout.
pub(crate) async fn restore(mgr: &AgentManager, live: &Live) {
    let path = mgr.handoff_record(&live.tenant, &live.uid);
    let Some(r) = Record::read(&path) else {
        return;
    };
    let left = (r.until - Utc::now()).to_std().unwrap_or_default();
    let entry = {
        let Ok(mut c) = live.control.lock() else {
            return;
        };
        if left.is_zero() {
            // As if it had lapsed in place: human, then back to the agent.
            c.change(
                Holder::Human,
                &r.by,
                r.message.clone(),
                None,
                Instant::now(),
            );
            Some(c.change(
                Holder::Agent,
                super::CONTROLLER,
                Some("the handoff timed out".into()),
                None,
                Instant::now(),
            ))
        } else {
            c.change(
                Holder::Human,
                &r.by,
                r.message.clone(),
                Some(left),
                Instant::now(),
            );
            c.control.since = Some(rfc3339(r.since));
            c.secret = Some(r.secret.clone());
            None
        }
    };
    if let Some(entry) = entry {
        remove(&path);
        mgr.journal(live, "display_control", super::CONTROLLER, entry)
            .await;
    }
}

/// Whether `secret` opens agent `uid`'s handoff, read from disk so a suspended agent isn't
/// woken for a wrong one.
pub(crate) fn admits(mgr: &AgentManager, tenant: &str, uid: &str, secret: &str) -> bool {
    Record::read(&mgr.handoff_record(tenant, uid)).is_some_and(|r| r.admits(secret, Utc::now()))
}

/// Done on the handoff's page: the display goes back to the agent.
pub(crate) async fn done(mgr: &AgentManager, live: &Live, secret: &str) -> Result<Control, ApiErr> {
    let open = live
        .control
        .lock()
        .ok()
        .and_then(|c| c.secret.clone())
        .is_some_and(|s| constant_eq(s.as_bytes(), secret.as_bytes()));
    if !open {
        return Err(gone());
    }
    let req = ControlRequest {
        holder: Holder::Agent,
        message: None,
        timeout_s: None,
    };
    set(mgr, live, HANDOFF_PERSON, req).await
}

/// The answer for a link whose handoff is over, or that never was one.
pub(crate) fn gone() -> ApiErr {
    ApiErr::new(
        StatusCode::NOT_FOUND,
        "handoff_over",
        "this handoff has ended, or the link is wrong",
    )
}

/// `GET display/control/wait`: the control as soon as the agent holds it again, or as it is at
/// `timeout`. Neither wakes the agent nor keeps it awake: a suspended agent's handoff is read
/// from disk.
pub(crate) async fn wait(
    mgr: &AgentManager,
    tenant: &str,
    name: &str,
    uid: &str,
    timeout: Duration,
) -> Control {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let c = match mgr.running_live(tenant, name) {
            Some(live) => current(mgr, &live).await,
            None => sleeping(mgr, tenant, uid),
        };
        if c.holder != Holder::Human || tokio::time::Instant::now() >= deadline {
            return c;
        }
        tokio::time::sleep_until(deadline.min(tokio::time::Instant::now() + WAIT_STEP)).await;
    }
}

const WAIT_STEP: Duration = Duration::from_millis(250);

/// A suspended agent's control, from its record.
pub(crate) fn sleeping(mgr: &AgentManager, tenant: &str, uid: &str) -> Control {
    match Record::read(&mgr.handoff_record(tenant, uid)) {
        Some(r) if r.until > Utc::now() => Control {
            holder: Holder::Human,
            by: Some(r.by),
            since: Some(rfc3339(r.since)),
            message: r.message,
            until: Some(rfc3339(r.until)),
            link: None,
            end: None,
        },
        Some(_) => Control {
            end: Some(HandoffEnd::Timeout),
            ..Control::default()
        },
        None => Control::default(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_handoff_lapses_back_to_the_agent_with_how_long_it_was_held() {
        let mut c = ControlState::default();
        let t0 = Instant::now();
        let e = c.change(
            Holder::Human,
            "agent-x",
            Some("log in".into()),
            Some(Duration::from_secs(60)),
            t0,
        );
        assert_eq!(
            (e["from"].as_str(), e["to"].as_str()),
            (Some("agent"), Some("human"))
        );
        assert_eq!(
            c.current(t0 + Duration::from_secs(30)).0.holder,
            Holder::Human
        );
        let (now, lapse) = c.current(t0 + Duration::from_secs(60));
        assert_eq!(now.holder, Holder::Agent);
        let lapse = lapse.unwrap();
        assert_eq!(lapse["held_ms"], 60_000);
        assert_eq!(lapse["to"], "agent");
        assert!(
            c.current(t0 + Duration::from_secs(90)).1.is_none(),
            "lapses once"
        );
    }
}
