//! Reading the screen: the words on it, read inside the sandbox (`display/text`), and a
//! screenshot with numbered boxes to point at (`display/marks`, then `click {mark}`).

use super::display::{
    ActOptions, Shot, ShotQuery, act_on, bad_reply, clip, controller_err, known, screenshot_of,
    send, status_of,
};
use super::display_shape as shape;
use super::{AgentManager, Live};
use crate::error::ApiErr;
use axum::http::StatusCode;
use basera_api::display::{
    Action, DisplayStatus, Image, ImageFormat, MAX_WORD_CHARS, MAX_WORDS, Mark, Op, Rect, ScaleTo,
    Word,
};
use serde_json::{Value, json};
use std::sync::Arc;

/// The protocol that added reading text.
const TEXT_PROTOCOL: u32 = 3;
/// The most marks one screenshot carries.
const MAX_MARKS: usize = 200;

/// What `display/text` asks for.
#[derive(Debug, Clone, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TextQuery {
    /// Phrases to look for, case-insensitively; each answer lists where it was found.
    #[serde(default)]
    pub find: Option<String>,
    #[serde(default)]
    pub region: Option<Rect>,
    #[serde(default)]
    pub scale_to: Option<ScaleTo>,
}

/// What `display/marks` asks for.
#[derive(Debug, Clone, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarksQuery {
    /// `text`, `windows`, or both (the default).
    #[serde(default)]
    pub sources: Option<Vec<String>>,
    #[serde(default)]
    pub scale_to: Option<ScaleTo>,
    #[serde(default)]
    pub format: ImageFormat,
    #[serde(default)]
    pub quality: Option<u8>,
}

/// `GET display/text`'s query: `find`, `region=x,y,width,height` and `scale_to`.
pub fn text_query(raw: Option<&str>) -> Result<TextQuery, ApiErr> {
    let mut q = TextQuery::default();
    for (k, v) in pairs(raw) {
        match k.as_str() {
            "find" => q.find = Some(v),
            "region" => q.region = Some(region(&v)?),
            "scale_to" => q.scale_to = Some(scale(&v)?),
            k => return Err(ApiErr::bad_request(format!("unknown option {k:?}"))),
        }
    }
    Ok(q)
}

/// `GET display/marks`'s query: `sources=text,windows`, `scale_to`, `format` and `quality`.
pub fn marks_query(raw: Option<&str>) -> Result<MarksQuery, ApiErr> {
    let mut q = MarksQuery::default();
    for (k, v) in pairs(raw) {
        match (k.as_str(), v.as_str()) {
            ("sources", v) => q.sources = Some(v.split(',').map(str::to_owned).collect()),
            ("scale_to", v) => q.scale_to = Some(scale(v)?),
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
            (k, _) => return Err(ApiErr::bad_request(format!("unknown option {k:?}"))),
        }
    }
    Ok(q)
}

fn pairs(raw: Option<&str>) -> Vec<(String, String)> {
    raw.unwrap_or("")
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|p| {
            let (k, v) = p.split_once('=').unwrap_or((p, ""));
            (decode(k), decode(v))
        })
        .collect()
}

/// A query value: `+` is a space and `%XX` a byte.
fn decode(s: &str) -> String {
    let hex = |c: u8| (c as char).to_digit(16).map(|d| d as u8);
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match (
            b[i],
            b.get(i + 1).copied().and_then(hex),
            b.get(i + 2).copied().and_then(hex),
        ) {
            (b'+', _, _) => out.push(b' '),
            (b'%', Some(h), Some(l)) => {
                out.push(h << 4 | l);
                i += 2;
            }
            (c, _, _) => out.push(c),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn region(v: &str) -> Result<Rect, ApiErr> {
    let n: Vec<u32> = v.split(',').filter_map(|n| n.parse().ok()).collect();
    match n[..] {
        [x, y, width, height] => Ok(Rect {
            x,
            y,
            width,
            height,
        }),
        _ => Err(ApiErr::bad_request("region is x,y,width,height")),
    }
}

fn scale(v: &str) -> Result<ScaleTo, ApiErr> {
    ScaleTo::parse(v)
        .ok_or_else(|| ApiErr::bad_request("scale_to is xga, wxga or a longest edge of 64 to 3840"))
}

async fn status(live: &Live) -> Result<DisplayStatus, ApiErr> {
    serde_json::from_value(status_of(live).await?).map_err(ApiErr::internal)
}

/// The words on `live`'s screen, or in `region` of it, in display pixels.
async fn read(live: &Live, region: Option<Rect>) -> Result<Vec<Word>, ApiErr> {
    if status(live).await?.protocol < TEXT_PROTOCOL {
        return Err(ApiErr::new(
            StatusCode::CONFLICT,
            "display_outdated",
            format!(
                "agent {}'s display was started by an older release and can't read text; start it fresh",
                live.name
            ),
        ));
    }
    let r = send(live, Op::Text { region }).await?;
    if let Some(e) = &r.error {
        return Err(controller_err(&live.name, &known(e), None));
    }
    let mut words = r.words.ok_or_else(|| bad_reply("no words"))?;
    words.truncate(MAX_WORDS);
    for w in &mut words {
        w.text = clip(&w.text).chars().take(MAX_WORD_CHARS).collect();
    }
    Ok(words)
}

/// Runs of words on one line with no more than a word's height between them: what a person
/// reads as one label or button.
fn phrases(words: &[Word]) -> Vec<(String, Rect)> {
    let mut out: Vec<(String, Rect)> = Vec::new();
    let mut last: Option<&Word> = None;
    for w in words {
        let joins =
            last.is_some_and(|l| l.line == w.line && w.x <= l.x + l.width + l.height.max(w.height));
        match out.last_mut() {
            Some((text, r)) if joins => {
                text.push(' ');
                text.push_str(&w.text);
                *r = union(*r, rect_of(w));
            }
            _ => out.push((w.text.clone(), rect_of(w))),
        }
        last = Some(w);
    }
    out
}

fn rect_of(w: &Word) -> Rect {
    Rect {
        x: w.x,
        y: w.y,
        width: w.width,
        height: w.height,
    }
}

fn union(a: Rect, b: Rect) -> Rect {
    let (x, y) = (a.x.min(b.x), a.y.min(b.y));
    Rect {
        x,
        y,
        width: (a.x + a.width).max(b.x + b.width) - x,
        height: (a.y + a.height).max(b.y + b.height) - y,
    }
}

/// Where `needle` appears, ignoring case and spacing: whole runs of words on one line.
fn find(words: &[Word], needle: &str) -> Vec<(String, Rect)> {
    let want: Vec<String> = needle.split_whitespace().map(str::to_lowercase).collect();
    if want.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    for (i, first) in words.iter().enumerate() {
        let run = &words[i..];
        if run.len() < want.len() || run[..want.len()].iter().any(|w| w.line != first.line) {
            continue;
        }
        let hit = run[..want.len()]
            .iter()
            .zip(&want)
            .enumerate()
            .all(|(k, (w, t))| {
                let have = w.text.to_lowercase();
                // The phrase's ends may sit inside a word (punctuation, a cut-off label).
                match (k == 0, k + 1 == want.len()) {
                    (true, true) => have.contains(t.as_str()),
                    (true, false) => have.ends_with(t.as_str()),
                    (false, true) => have.starts_with(t.as_str()),
                    (false, false) => &have == t,
                }
            });
        if hit {
            let r = run[1..want.len()]
                .iter()
                .fold(rect_of(first), |r, w| union(r, rect_of(w)));
            let text = run[..want.len()]
                .iter()
                .map(|w| w.text.as_str())
                .collect::<Vec<_>>()
                .join(" ");
            out.push((text, r));
        }
    }
    out
}

/// `r` in the pixels of an image scaled down by `factor`.
fn scaled(r: Rect, factor: f64) -> Value {
    let f = |v: u32| (f64::from(v) / factor).round() as u32;
    json!({"x": f(r.x), "y": f(r.y), "width": f(r.width).max(1), "height": f(r.height).max(1)})
}

/// `GET display/text`: the words on the screen, and where `find` appears.
pub async fn text(
    mgr: &Arc<AgentManager>,
    tenant: &str,
    name: &str,
    q: TextQuery,
) -> Result<Value, ApiErr> {
    let live = mgr.live(tenant, name).await?;
    let _busy = live.busy();
    if q.scale_to.is_some_and(|s| !s.valid()) {
        return Err(ApiErr::invalid(
            "scale_to is xga, wxga or a longest edge of 64 to 3840",
            vec![],
        ));
    }
    let words = read(&live, q.region).await?;
    let factor = match q.scale_to {
        Some(s) => {
            let st = status(&live).await?;
            s.factor(st.width, st.height)
        }
        None => 1.0,
    };
    let at = |text: &str, r: Rect| {
        let mut v = scaled(r, factor);
        v["text"] = json!(text);
        v
    };
    let mut out = json!({
        "words": words.iter().map(|w| {
            let mut v = at(&w.text, rect_of(w));
            v["confidence"] = json!(w.confidence);
            v["line"] = json!(w.line);
            v
        }).collect::<Vec<_>>(),
    });
    if let Some(needle) = &q.find {
        out["matches"] = json!(
            find(&words, needle)
                .iter()
                .map(|(t, r)| at(t, *r))
                .collect::<Vec<_>>()
        );
    }
    if q.scale_to.is_some() {
        out["scale"] = json!(factor);
    }
    Ok(out)
}

/// `GET display/marks`: the screen with numbered boxes on its windows and on the text it shows,
/// and the boxes. `click {mark}` acts on the latest.
pub async fn marks(
    mgr: &Arc<AgentManager>,
    tenant: &str,
    name: &str,
    q: MarksQuery,
) -> Result<Value, ApiErr> {
    let live = mgr.live(tenant, name).await?;
    let _busy = live.busy();
    let sources = q
        .sources
        .clone()
        .unwrap_or_else(|| vec!["windows".into(), "text".into()]);
    if let Some(bad) = sources
        .iter()
        .find(|s| !matches!(s.as_str(), "text" | "windows"))
    {
        return Err(ApiErr::invalid(
            format!("source {bad:?}: sources are text and windows"),
            vec![],
        ));
    }
    if q.scale_to.is_some_and(|s| !s.valid()) {
        return Err(ApiErr::invalid(
            "scale_to is xga, wxga or a longest edge of 64 to 3840",
            vec![],
        ));
    }
    let mut found: Vec<Mark> = Vec::new();
    let mut add = |label: String, x: i32, y: i32, width: u32, height: u32, source: &str| {
        if found.len() < MAX_MARKS && width > 0 && height > 0 {
            found.push(Mark {
                id: found.len() as u32 + 1,
                x,
                y,
                width,
                height,
                label,
                source: source.into(),
            });
        }
    };
    if sources.iter().any(|s| s == "windows") {
        let r = act_on(&live, vec![Action::Windows], &ActOptions::default()).await?;
        for w in r
            .results
            .into_iter()
            .next()
            .and_then(|r| r.windows)
            .unwrap_or_default()
        {
            add(w.title, w.x, w.y, w.width, w.height, "window");
        }
    }
    if sources.iter().any(|s| s == "text") {
        for (text, r) in phrases(&read(&live, None).await?) {
            add(text, r.x as i32, r.y as i32, r.width, r.height, "text");
        }
    }
    let shot = screenshot_of(
        &live,
        &ShotQuery {
            format: ImageFormat::Png,
            ..Default::default()
        },
    )
    .await?;
    let Shot::Image(_, bytes) = shot else {
        return Err(bad_reply("an unchanged screen with no condition"));
    };
    let boxes: Vec<(i64, i64, u32, u32, u32)> = found
        .iter()
        .map(|m| (i64::from(m.x), i64::from(m.y), m.width, m.height, m.id))
        .collect();
    let (scale_to, format, quality) = (q.scale_to, q.format, q.quality);
    let (img, factor) = tokio::task::spawn_blocking(move || {
        let mut rgb = shape::decode_png(&bytes).map_err(bad_reply)?;
        shape::draw_marks(&mut rgb, &boxes);
        let factor = scale_to.map_or(1.0, |s| s.factor(rgb.width, rgb.height));
        let out = shape::scale(&rgb, factor);
        let data = shape::encode(&out, format, quality).map_err(ApiErr::internal)?;
        let img = Image {
            format,
            width: out.width,
            height: out.height,
            data: base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &data),
            token: None,
            changed: None,
            scale: scale_to.map(|_| factor),
        };
        Ok::<_, ApiErr>((img, factor))
    })
    .await
    .map_err(ApiErr::internal)??;
    let answer: Vec<Value> = found
        .iter()
        .map(|m| {
            let f = |v: i32| (f64::from(v) / factor).round() as i32;
            let g = |v: u32| ((f64::from(v) / factor).round() as u32).max(1);
            json!({"id": m.id, "x": f(m.x), "y": f(m.y), "width": g(m.width), "height": g(m.height),
                   "label": m.label, "source": m.source})
        })
        .collect();
    if let Ok(mut m) = live.marks.lock() {
        *m = found;
    }
    Ok(json!({"image": img, "marks": answer}))
}

/// Turns each `click {mark}` into a click at that mark's centre, from the latest marks.
pub(crate) fn resolve_marks(live: &Live, actions: &mut [Action]) -> Result<(), ApiErr> {
    if !actions
        .iter()
        .any(|a| matches!(a, Action::Click { mark: Some(_), .. }))
    {
        return Ok(());
    }
    let marks = live.marks.lock().map(|m| m.clone()).unwrap_or_default();
    for (i, a) in actions.iter_mut().enumerate() {
        if let Action::Click { x, y, mark, .. } = a
            && let Some(id) = mark.take()
        {
            let m = marks.iter().find(|m| m.id == id).ok_or_else(|| {
                ApiErr::new(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "invalid_action",
                    format!("actions[{i}]: no mark {id} in the latest display/marks"),
                )
                .with_fields(json!({"index": i}))
            })?;
            *x = Some(m.x + (m.width / 2) as i32);
            *y = Some(m.y + (m.height / 2) as i32);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn w(text: &str, x: u32, line: u32) -> Word {
        Word {
            text: text.into(),
            x,
            y: 10,
            width: 8 * text.len() as u32,
            height: 12,
            confidence: 90,
            line,
        }
    }

    #[test]
    fn a_phrase_is_found_across_words_of_one_line_only() {
        let words = [
            w("Please", 0, 1),
            w("Sign", 60, 1),
            w("in.", 96, 1),
            w("sign", 0, 2),
            w("up", 40, 2),
        ];
        let hits = find(&words, "SIGN in");
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].0, "Sign in.");
        assert_eq!((hits[0].1.x, hits[0].1.width), (60, 96 + 24 - 60));
        assert_eq!(find(&words, "sign").len(), 2);
        assert!(find(&words, "in sign").is_empty(), "never across lines");
        assert!(find(&words, "  ").is_empty());
    }

    #[test]
    fn queries_decode_like_forms() {
        assert_eq!(decode("Sign+in%21"), "Sign in!");
        assert_eq!(decode("%E2%9C%93%"), "\u{2713}%");
        assert_eq!(decode("%zz"), "%zz");
        let q = text_query(Some("find=sign+in&region=1,2,3,4&scale_to=xga")).unwrap();
        assert_eq!(q.find.as_deref(), Some("sign in"));
        assert!(text_query(Some("nope=1")).is_err());
        let m = marks_query(Some("sources=text&format=jpeg&quality=60")).unwrap();
        assert_eq!(m.sources, Some(vec!["text".to_owned()]));
    }

    #[test]
    fn nearby_words_on_a_line_are_one_mark() {
        let words = [
            w("Sign", 0, 1),
            w("in", 36, 1),
            w("Help", 400, 1),
            w("Next", 0, 2),
        ];
        let p: Vec<String> = phrases(&words).into_iter().map(|(t, _)| t).collect();
        assert_eq!(p, ["Sign in", "Help", "Next"]);
    }
}
