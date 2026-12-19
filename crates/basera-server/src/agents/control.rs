//! Who may give a display input: the agent, the people in its live views, or both
//! (`display/control`). A handoff to a person lapses back to the agent at its timeout.

use super::{AgentManager, Live};
use crate::error::ApiErr;
use axum::http::StatusCode;
use basera_api::display::{Control, ControlRequest, DEFAULT_HANDOFF_S, Holder};
use chrono::Utc;
use serde_json::{Value, json};
use std::time::{Duration, Instant};

/// A running agent's display control.
#[derive(Debug, Default)]
pub struct ControlState {
    control: Control,
    /// When it changed, for how long the last holder held it.
    since: Option<Instant>,
    /// When a handoff to a person lapses.
    until: Option<Instant>,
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
        let wall = Utc::now();
        self.control = Control {
            holder: to,
            by: Some(by.to_owned()),
            since: Some(rfc3339(wall)),
            message: message.clone(),
            until: timeout
                .map(|t| rfc3339(wall + chrono::Duration::from_std(t).unwrap_or_default())),
        };
        self.since = Some(now);
        self.until = timeout.map(|t| now + t);
        let mut entry = json!({"from": from.as_str(), "to": to.as_str()});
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

/// `POST display/control`: gives the display to `req.holder`, journalled with who and why.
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
    let (control, entry) = {
        let mut c = live
            .control
            .lock()
            .map_err(|_| ApiErr::internal("lock poisoned"))?;
        let entry = c.change(req.holder, principal, req.message, timeout, Instant::now());
        (c.control.clone(), entry)
    };
    mgr.journal(live, "display_control", principal, entry).await;
    Ok(control)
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
            (Some("shared"), Some("human"))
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
