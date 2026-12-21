//! Display recording (`spec.recording.display`): each display call becomes a step in the agent's
//! journal, with the frame its caller last saw before it and the screen once it returned. No
//! frame is taken before a call's reply.

use super::display::{self, ActOptions, Shot, ShotQuery};
use super::{AgentManager, Live};
use crate::error::ApiErr;
use base64::Engine;
use basera_api::display::{ActResult, Action, Image, ImageFormat, ScaleTo};
use basera_api::recording::{FRAME_HASH_LEN, FrameRef, RecordingSpec, STEP_EVENT, Step, tally};
use chrono::{DateTime, Utc};
use sha2::Digest;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

const B64: base64::engine::GeneralPurpose = base64::engine::general_purpose::STANDARD;
/// Legible text at a fraction of PNG's size.
const FRAME_QUALITY: u8 = 70;
/// How long a step's after frame may take: the next step waits for it.
const CAPTURE_WAIT: std::time::Duration = std::time::Duration::from_secs(5);
/// Steps waiting to be stored and journalled; a full queue holds the next step back.
const QUEUE: usize = 16;

/// A running agent's recording state.
#[derive(Default)]
pub struct Recorder {
    /// Held from a step's start until its after frame is taken, so the next step can't change
    /// the screen first.
    lock: Arc<tokio::sync::Mutex<()>>,
    /// Steps to store and journal, in order, off the steps' path.
    queue: std::sync::OnceLock<tokio::sync::mpsc::Sender<Done>>,
    /// The last screen stored, so the next step's before frame, the same screen, isn't again.
    last_stored: Mutex<Option<(Arc<Vec<u8>>, FrameRef)>>,
    /// Frames lately uploaded to the cluster's store, so the same one isn't again.
    uploaded: Mutex<std::collections::VecDeque<String>>,
    /// The agent's recording spec, read at its first display call and on each spec change.
    spec: Mutex<Option<Option<RecordingSpec>>>,
    /// The last whole screen a caller saw: the next step's before frame.
    seen: Mutex<Option<Seen>>,
}

#[derive(Clone)]
struct Seen {
    format: ImageFormat,
    width: u32,
    height: u32,
    bytes: Arc<Vec<u8>>,
    at: DateTime<Utc>,
    /// The frame it was stored as, once a step stored it.
    frame: Option<FrameRef>,
}

/// A step whose frames are taken, to be stored and journalled.
struct Done {
    mgr: Arc<AgentManager>,
    live: Arc<Live>,
    spec: RecordingSpec,
    principal: String,
    step: Step,
    before: Option<Seen>,
    after: Option<Seen>,
}

impl std::fmt::Debug for Recorder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Recorder")
            .field("recording", &self.recording())
            .finish_non_exhaustive()
    }
}

impl Recorder {
    pub(crate) fn set(&self, spec: Option<RecordingSpec>) {
        if let Ok(mut s) = self.spec.lock() {
            *s = Some(spec);
        }
        if !self.recording() {
            self.forget_seen();
        }
    }

    /// Reads the spec again at the next display call.
    fn forget(&self) {
        if let Ok(mut s) = self.spec.lock() {
            *s = None;
        }
    }

    fn known(&self) -> Option<Option<RecordingSpec>> {
        self.spec.lock().ok()?.clone()
    }

    fn recording(&self) -> bool {
        self.known().flatten().is_some_and(|s| s.display)
    }

    fn forget_seen(&self) {
        if let Ok(mut s) = self.seen.lock() {
            *s = None;
        }
    }

    fn saw(&self, seen: Seen) {
        if let Ok(mut s) = self.seen.lock() {
            *s = Some(seen);
        }
    }

    fn stored_as(&self, s: &Seen) -> Option<FrameRef> {
        let last = self.last_stored.lock().ok()?;
        let (bytes, f) = last.as_ref()?;
        Arc::ptr_eq(bytes, &s.bytes).then(|| f.clone())
    }

    fn remember_stored(&self, s: &Seen) {
        if let (Some(f), Ok(mut last)) = (&s.frame, self.last_stored.lock()) {
            *last = Some((s.bytes.clone(), f.clone()));
        }
    }

    /// Records `seen`'s stored frame, unless a newer screen replaced it meanwhile.
    fn saw_if_same(&self, seen: &Seen) {
        if let Ok(mut s) = self.seen.lock()
            && let Some(cur) = s.as_mut()
            && cur.at == seen.at
            && Arc::ptr_eq(&cur.bytes, &seen.bytes)
        {
            cur.frame = seen.frame.clone();
        }
    }
}

impl AgentManager {
    /// `live`'s recording spec when it records its display, read from its spec the first time.
    async fn recording_of(&self, live: &Live) -> Option<RecordingSpec> {
        if let Some(known) = live.recorder.known() {
            return known.filter(|s| s.display);
        }
        let spec = self.recording_spec(&live.tenant, &live.name).await;
        live.recorder.set(spec.clone());
        spec.filter(|s| s.display)
    }

    /// After a write to agent `uid`, or to any class (`None`): its recorders read their spec
    /// again at their next display call, so a change applies to it.
    pub(crate) fn recording_changed(&self, uid: Option<&str>) {
        let Ok(live) = self.live.lock() else {
            return;
        };
        match uid {
            Some(u) => {
                if let Some(l) = live.get(u) {
                    l.recorder.forget();
                }
            }
            None => live.values().for_each(|l| l.recorder.forget()),
        }
    }

    /// An agent's recording spec: its own, else its class's.
    pub(crate) async fn recording_spec(&self, tenant: &str, name: &str) -> Option<RecordingSpec> {
        let obj = self.get(tenant, super::AGENT, name).await.ok()??;
        let spec: basera_api::AgentSpec = serde_json::from_value(obj.spec.clone()).ok()?;
        let (_, class, _) = self.runtime_for(tenant, &obj).await.ok()?;
        spec.recording(&class)
    }

    /// Where `uid`'s frames are kept.
    pub(crate) fn recording_dir(&self, tenant: &str, uid: &str) -> PathBuf {
        self.cfg.state_dir.join("recordings").join(tenant).join(uid)
    }
}

/// Notes a screenshot a caller got, when it shows the whole screen: what the next step acts on.
pub(crate) async fn saw_shot(mgr: &AgentManager, live: &Live, q: &ShotQuery, shot: &Shot) {
    let Shot::Image(img, bytes) = shot else {
        return;
    };
    if q.region.is_some() || q.crop.is_some() || mgr.recording_of(live).await.is_none() {
        return;
    }
    live.recorder.saw(Seen {
        format: img.format,
        width: img.width,
        height: img.height,
        bytes: Arc::new(bytes.clone()),
        at: Utc::now(),
        frame: None,
    });
}

/// Runs a display call, recorded as a step when `live` records its display: `None` when it
/// doesn't, for the caller to run it as before.
pub(crate) async fn act(
    mgr: &Arc<AgentManager>,
    live: &Arc<Live>,
    principal: &str,
    via: &'static str,
    actions: Vec<Action>,
    opts: &ActOptions,
) -> Option<Result<ActResult, ApiErr>> {
    let spec = mgr.recording_of(live).await?;
    let held = live.recorder.lock.clone().lock_owned().await;
    let before = live.recorder.seen.lock().ok().and_then(|s| s.clone());
    let at = Utc::now();
    let started = std::time::Instant::now();
    let (kinds, typed_chars, key_presses) = tally(&actions);
    let ends_with_shot = matches!(actions.last(), Some(Action::Screenshot { .. }));
    let result = display::act_on(live, actions, opts).await;
    let duration_ms = started.elapsed().as_millis() as u64;
    let own_after = match (&result, ends_with_shot) {
        (Ok(r), true) => r
            .results
            .last()
            .and_then(|r| r.image.as_ref())
            .and_then(|i| seen_of(i, Utc::now())),
        _ => None,
    };
    let (ok, failed_at, error) = match &result {
        Ok(r) => (
            r.error.is_none(),
            r.failed_at,
            r.error.as_ref().map(|e| e.code.clone()),
        ),
        Err(e) => (false, None, Some(e.1.code.clone())),
    };
    let step = Step {
        at: at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        duration_ms,
        via: via.into(),
        actions: kinds,
        typed_chars,
        key_presses,
        ok,
        failed_at,
        error,
        before: None,
        after: None,
    };
    let (mgr, live, principal) = (mgr.clone(), live.clone(), principal.to_owned());
    // The rest is off the reply. Only taking the after frame holds the next step back; storing
    // and journalling go through the agent's queue, in order.
    tokio::spawn(async move {
        let after = match own_after {
            Some(s) => Some(s),
            None => tokio::time::timeout(CAPTURE_WAIT, capture(&live))
                .await
                .ok()
                .flatten(),
        };
        if let Some(a) = &after {
            live.recorder.saw(a.clone());
        }
        let queue = live.recorder.queue();
        let done = Done {
            mgr,
            live,
            spec,
            principal,
            step,
            before,
            after,
        };
        // Queued before the next step may start, so steps are journalled in the order they ran.
        let _ = queue.send(done).await;
        drop(held);
    });
    Some(result)
}

impl Recorder {
    /// The agent's queue, with the task that drains it started on first use. The task ends once
    /// the recorder, and so the sender, is gone.
    fn queue(&self) -> tokio::sync::mpsc::Sender<Done> {
        self.queue
            .get_or_init(|| {
                let (tx, mut rx) = tokio::sync::mpsc::channel::<Done>(QUEUE);
                tokio::spawn(async move {
                    while let Some(d) = rx.recv().await {
                        finish(d).await;
                    }
                });
                tx
            })
            .clone()
    }
}

/// Stores a step's frames and journals it.
async fn finish(d: Done) {
    let Done {
        mgr,
        live,
        spec,
        principal,
        mut step,
        before,
        after,
    } = d;
    let dir = mgr.recording_dir(&live.tenant, &live.uid);
    let r = &live.recorder;
    step.before = match before {
        Some(Seen { frame: Some(f), .. }) => Some(f),
        Some(s) if r.stored_as(&s).is_some() => r.stored_as(&s),
        Some(mut s) => {
            s.frame = stored(&dir, &s, &spec).await;
            r.remember_stored(&s);
            // Stored once, even when it stays the screen last seen.
            r.saw_if_same(&s);
            s.frame
        }
        None => None,
    };
    if let Some(mut a) = after {
        a.frame = stored(&dir, &a, &spec).await;
        r.remember_stored(&a);
        r.saw_if_same(&a);
        step.after = a.frame;
    }
    let entry = serde_json::to_value(&step).unwrap_or_default();
    mgr.journal(&live, STEP_EVENT, &principal, entry).await;
    crate::metrics::get().recording_steps.inc();
    // Off the queue: a slow store never holds the next step back.
    if mgr.cfg.snapshot_sink.is_some() {
        let frames = [step.before, step.after];
        tokio::spawn(async move { upload(&mgr, &live, &dir, [&frames[0], &frames[1]]).await });
    }
}

/// Frames the recorder last uploaded, at most.
const UPLOADED_KEPT: usize = 64;

/// On a cluster chunk, uploads a step's new frames to the cluster's store, so the recording
/// outlives this chunk. A failure is logged and counted: the frame stays here, and the next step
/// that names it tries again.
async fn upload(mgr: &AgentManager, live: &Live, dir: &Path, frames: [&Option<FrameRef>; 2]) {
    let Some(sink) = mgr.cfg.snapshot_sink.clone() else {
        return;
    };
    let new: Vec<(String, PathBuf)> = {
        let Ok(done) = live.recorder.uploaded.lock() else {
            return;
        };
        let mut ids: Vec<&String> = frames
            .iter()
            .filter_map(|f| f.as_ref().map(|f| &f.id))
            .collect();
        ids.dedup();
        ids.into_iter()
            .filter(|id| !done.contains(id))
            .filter_map(|id| {
                let (day, hash) = id.split_once('.')?;
                Some((id.clone(), dir.join(day).join(format!("{hash}.jpg"))))
            })
            .collect()
    };
    if new.is_empty() {
        return;
    }
    let (epoch, uid) = mgr.placement_of(&live.tenant, &live.name).await;
    let (Some(epoch), Some(uid)) = (epoch, uid) else {
        return;
    };
    let ids: Vec<String> = new.iter().map(|(id, _)| id.clone()).collect();
    match sink
        .upload_frames(&live.tenant, &live.name, &uid, epoch, new)
        .await
    {
        Ok(()) => {
            if let Ok(mut done) = live.recorder.uploaded.lock() {
                for id in ids {
                    done.push_back(id);
                }
                while done.len() > UPLOADED_KEPT {
                    done.pop_front();
                }
            }
        }
        Err(e) => {
            tracing::warn!(agent = %live.name, error = %e, "recorded frames not uploaded");
            crate::metrics::get().recording_frame_errors.inc();
        }
    }
}

/// An image a call returned, as a frame it saw.
fn seen_of(img: &Image, at: DateTime<Utc>) -> Option<Seen> {
    let bytes = B64.decode(img.data.as_bytes()).ok()?;
    Some(Seen {
        format: img.format,
        width: img.width,
        height: img.height,
        bytes: Arc::new(bytes),
        at,
        frame: None,
    })
}

/// The whole screen now, for a step that didn't end with a screenshot.
async fn capture(live: &Live) -> Option<Seen> {
    let q = ShotQuery {
        format: ImageFormat::Jpeg,
        quality: Some(90),
        ..Default::default()
    };
    match display::screenshot_of(live, &q).await {
        Ok(Shot::Image(img, bytes)) => Some(Seen {
            format: img.format,
            width: img.width,
            height: img.height,
            bytes: Arc::new(bytes),
            at: Utc::now(),
            frame: None,
        }),
        Ok(Shot::Unchanged(_)) => None,
        Err(e) => {
            tracing::debug!(agent = %live.name, error = %e.1.message, "no after frame");
            None
        }
    }
}

/// Stores `s` scaled to the spec's frame size as a JPEG under `dir`, once per content and expiry
/// day. A frame that can't be stored is left out of its step and counted.
async fn stored(dir: &Path, s: &Seen, spec: &RecordingSpec) -> Option<FrameRef> {
    let (dir, s, spec) = (dir.to_owned(), s.clone(), spec.clone());
    let r = tokio::task::spawn_blocking(move || store_frame(&dir, &s, &spec)).await;
    match r {
        Ok(Ok(f)) => Some(f),
        Ok(Err(e)) => {
            tracing::warn!(error = %e, "could not store a recorded frame");
            crate::metrics::get().recording_frame_errors.inc();
            None
        }
        Err(_) => None,
    }
}

fn store_frame(dir: &Path, s: &Seen, spec: &RecordingSpec) -> Result<FrameRef, String> {
    let img = Image {
        format: s.format,
        width: s.width,
        height: s.height,
        data: String::new(),
        token: None,
        changed: None,
        scale: None,
        region: None,
        marks: None,
    };
    let scale = ScaleTo::LongEdge(spec.frame_size());
    let (out, data) = display::shaped(
        &img,
        &s.bytes,
        None,
        Some(scale),
        ImageFormat::Jpeg,
        Some(FRAME_QUALITY),
        &[],
    )
    .map_err(|e| e.1.message)?;
    let hash = hex(&sha2::Sha256::digest(&data))[..FRAME_HASH_LEN].to_owned();
    let expires = (s.at + chrono::Duration::days(i64::from(spec.retain_days())))
        .format("%Y-%m-%d")
        .to_string();
    let day = dir.join(&expires);
    let path = day.join(format!("{hash}.jpg"));
    if !path.exists() {
        std::fs::create_dir_all(&day).map_err(|e| e.to_string())?;
        let tmp = day.join(format!(".{hash}.tmp"));
        std::fs::write(&tmp, &data).map_err(|e| e.to_string())?;
        std::fs::rename(&tmp, &path).map_err(|e| e.to_string())?;
        crate::metrics::get()
            .recording_frame_bytes
            .inc_by(data.len() as u64);
    }
    Ok(FrameRef {
        id: format!("{expires}.{hash}"),
        at: s.at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        width: out.width,
        height: out.height,
    })
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Deletes the frames of every day before `today` (`YYYY-MM-DD`) under `root`
/// (`recordings/<tenant>/<uid>/<day>`), and agents' directories left empty. Answers the days
/// removed and the bytes freed.
pub(crate) fn expire(root: &Path, today: &str) -> (u64, u64) {
    let (mut days, mut freed) = (0, 0);
    let dirs = |p: &Path| -> Vec<PathBuf> {
        std::fs::read_dir(p)
            .map(|d| {
                d.flatten()
                    .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
                    .map(|e| e.path())
                    .collect()
            })
            .unwrap_or_default()
    };
    for tenant in dirs(root) {
        for agent in dirs(&tenant) {
            for day in dirs(&agent) {
                let name = day.file_name().and_then(|n| n.to_str()).unwrap_or_default();
                // Day names sort as dates; anything else is left alone.
                if name.len() == 10 && name < today {
                    let bytes = size_of(&day);
                    if std::fs::remove_dir_all(&day).is_ok() {
                        days += 1;
                        freed += bytes;
                    }
                }
            }
            let _ = std::fs::remove_dir(&agent);
        }
        let _ = std::fs::remove_dir(&tenant);
    }
    (days, freed)
}

/// Bytes under `p`.
pub(crate) fn size_of(p: &Path) -> u64 {
    let Ok(rd) = std::fs::read_dir(p) else {
        return 0;
    };
    rd.flatten()
        .map(|e| match e.file_type() {
            Ok(t) if t.is_dir() => size_of(&e.path()),
            Ok(_) => e.metadata().map(|m| m.len()).unwrap_or(0),
            Err(_) => 0,
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expiry_deletes_whole_past_days_only() {
        let root = tempfile::tempdir().unwrap();
        let a = root.path().join("t/u1");
        for day in ["2027-01-01", "2027-01-02", "2027-01-03"] {
            std::fs::create_dir_all(a.join(day)).unwrap();
            std::fs::write(a.join(day).join("f.jpg"), b"12345").unwrap();
        }
        std::fs::create_dir_all(root.path().join("t/u2/2026-12-01")).unwrap();
        assert_eq!(expire(root.path(), "2027-01-02"), (2, 5));
        assert!(!a.join("2027-01-01").exists());
        assert!(
            a.join("2027-01-02").exists(),
            "expires at the end of its day"
        );
        assert!(!root.path().join("t/u2").exists(), "an emptied agent goes");
    }
}
