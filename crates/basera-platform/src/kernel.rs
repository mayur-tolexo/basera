//! The persistent Python interpreter behind `interpreter_run`, shared by every tier (RFC-0006).
//! One JSON request per line on stdin; frames back, one JSON object per line, on the process's
//! original stdout: `{"stream", "text"}`, `{"result", "main"}`, `{"error"}`, then `{"end",
//! "count"}`. The kernel points file descriptors 1 and 2 at pipes it reads itself, so whatever a
//! cell or its children write arrives as output and never mixes into the frames.

use crate::{InterpreterError, InterpreterEvent, InterpreterOutput, InterpreterResult};
use serde::{Deserialize, Serialize};

/// The protocol `SCRIPT` speaks. A kernel kept running in a checkpoint from an older release
/// speaks an older one and is restarted rather than misread.
pub const PROTOCOL: u32 = 2;

/// Runs as `python3 -u -c SCRIPT`.
pub const SCRIPT: &str = r#"
import ast, base64, builtins, codecs, io, json, os, signal, sys, threading, traceback
proto = os.fdopen(os.dup(1), "w", buffering=1, encoding="utf-8")
lock = threading.Lock()
def send(obj):
    with lock:
        proto.write(json.dumps(obj, default=str) + "\n")
        proto.flush()
MARK = b"\x00\x1fbasera-sync\x1f\x00"
synced = {1: threading.Event(), 2: threading.Event()}
def pump(fd, name, r):
    dec, buf = codecs.getincrementaldecoder("utf-8")("replace"), b""
    def out(b):
        t = dec.decode(b)
        if t:
            send({"stream": name, "text": t})
    while True:
        chunk = os.read(r, 65536)
        if not chunk:
            return
        buf += chunk
        while True:
            i = buf.find(MARK)
            if i < 0:
                break
            out(buf[:i])
            buf = buf[i + len(MARK):]
            synced[fd].set()
        keep = next((k for k in range(min(len(MARK) - 1, len(buf)), 0, -1) if MARK.startswith(buf[-k:])), 0)
        out(buf[:len(buf) - keep])
        buf = buf[len(buf) - keep:]
ours = {}
for fd, name in ((1, "stdout"), (2, "stderr")):
    r, w = os.pipe()
    os.dup2(w, fd)
    os.close(w)
    ours[fd] = os.fstat(fd).st_ino
    threading.Thread(target=pump, args=(fd, name, r), daemon=True).start()
sys.stdout = io.TextIOWrapper(os.fdopen(1, "wb", buffering=0), encoding="utf-8", line_buffering=True, write_through=True)
sys.stderr = io.TextIOWrapper(os.fdopen(2, "wb", buffering=0), encoding="utf-8", line_buffering=True, write_through=True)
def sync():
    # A cell may have replaced sys.stdout or closed fd 1 or 2: only our own pipes get a marker.
    for f in (sys.stdout, sys.stderr):
        try:
            f.flush()
        except Exception:
            pass
    marked = []
    for fd in (1, 2):
        synced[fd].clear()
        try:
            if os.fstat(fd).st_ino == ours[fd]:
                os.write(fd, MARK)
                marked.append(fd)
        except OSError:
            pass
    for fd in marked:
        synced[fd].wait(5)
REPRS = (("_repr_html_", "text/html"), ("_repr_markdown_", "text/markdown"), ("_repr_svg_", "image/svg+xml"),
         ("_repr_png_", "image/png"), ("_repr_jpeg_", "image/jpeg"), ("_repr_json_", "application/json"),
         ("_repr_latex_", "text/latex"))
def bundle(v):
    data = {}
    m = getattr(v, "_repr_mimebundle_", None)
    if callable(m) and not isinstance(v, type):
        try:
            got = m()
            got = got[0] if isinstance(got, tuple) else got
            if isinstance(got, dict):
                data.update(got)
        except Exception:
            pass
    for meth, mime in REPRS:
        f = getattr(v, meth, None)
        if mime in data or not callable(f) or isinstance(v, type):
            continue
        try:
            got = f()
        except Exception:
            continue
        got = got[0] if isinstance(got, tuple) else got
        if got is not None:
            data[mime] = got
    for mime, val in list(data.items()):
        if isinstance(val, (bytes, bytearray)):
            data[mime] = base64.b64encode(val).decode()
    if "text/plain" not in data:
        try:
            data["text/plain"] = repr(v)
        except Exception as e:
            data["text/plain"] = "<unrepresentable %s: %s>" % (type(v).__name__, e)
    return data
def show(v, main):
    sync()
    send({"result": bundle(v), "main": main})
def display(*objs):
    for o in objs:
        show(o, False)
builtins.display = display
os.environ.setdefault("MPLBACKEND", "Agg")
def figures():
    plt = sys.modules.get("matplotlib.pyplot")
    if plt is None:
        return
    for n in plt.get_fignums():
        fig, b = plt.figure(n), io.BytesIO()
        try:
            fig.savefig(b, format="png", bbox_inches="tight")
        except Exception:
            continue
        sync()
        send({"result": {"image/png": base64.b64encode(b.getvalue()).decode(), "text/plain": repr(fig)}, "main": False})
    plt.close("all")
def rss():
    try:
        with open("/proc/self/statm") as f:
            return int(f.read().split()[1]) * os.sysconf("SC_PAGE_SIZE")
    except Exception:
        return None
running = False
def on_int(s, f):
    if running:
        raise KeyboardInterrupt
signal.signal(signal.SIGINT, on_int)
g = {"__name__": "__main__", "__builtins__": builtins}
count = 0
def run(code):
    tree = ast.parse(code, "<cell>", "exec")
    last = None
    if tree.body and isinstance(tree.body[-1], ast.Expr):
        last = ast.Expression(tree.body.pop().value)
    exec(compile(tree, "<cell>", "exec"), g)
    if last is not None:
        v = eval(compile(last, "<cell>", "eval"), g)
        if v is not None:
            g["_"] = v
            show(v, True)
    figures()
for line in sys.stdin:
    try:
        req = json.loads(line)
        code, envs = req["code"], req.get("envs") or {}
    except Exception as e:
        send({"error": {"name": "BadRequest", "value": str(e), "traceback": ""}})
        send({"end": "error", "count": count})
        continue
    count += 1
    saved = {k: os.environ.get(k) for k in envs}
    os.environ.update({k: str(v) for k, v in envs.items()})
    ok = True
    try:
        running = True
        try:
            run(code)
        finally:
            running = False
    except BaseException as e:
        ok = False
        tb = e.__traceback__
        tb = tb.tb_next if tb is not None and tb.tb_next is not None else tb
        tb = tb.tb_next if tb is not None and tb.tb_frame.f_code.co_name == "run" and tb.tb_next is not None else tb
        text = "".join(traceback.format_exception(type(e), e, tb))
        try:
            sync()
        except BaseException:
            pass
        send({"error": {"name": type(e).__name__, "value": str(e), "traceback": text}})
    for k, v in saved.items():
        if v is None:
            os.environ.pop(k, None)
        else:
            os.environ[k] = v
    sync()
    send({"end": "ok" if ok else "error", "count": count, "rss": rss()})
"#;

#[derive(Serialize)]
struct Request<'a> {
    code: &'a str,
    envs: std::collections::BTreeMap<&'a str, &'a str>,
}

/// One request line, newline included.
pub fn request_line(code: &str, envs: &[(String, String)]) -> String {
    let req = Request {
        code,
        envs: envs.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect(),
    };
    let mut s = serde_json::to_string(&req).unwrap_or_else(|_| "{\"code\":\"\"}".into());
    s.push('\n');
    s
}

/// One frame from the kernel.
#[derive(Debug, Clone, PartialEq)]
pub enum Frame {
    Stream {
        stdout: bool,
        text: String,
    },
    Result(InterpreterResult),
    Error(InterpreterError),
    End {
        ok: bool,
        count: u64,
        memory: Option<u64>,
    },
}

#[derive(Deserialize)]
struct RawFrame {
    stream: Option<String>,
    text: Option<String>,
    result: Option<serde_json::Map<String, serde_json::Value>>,
    #[serde(default)]
    main: bool,
    error: Option<InterpreterError>,
    end: Option<String>,
    #[serde(default)]
    count: u64,
    rss: Option<u64>,
}

pub fn parse_frame(line: &str) -> Result<Frame, String> {
    let f: RawFrame = serde_json::from_str(line.trim_end())
        .map_err(|e| format!("interpreter sent an unreadable frame: {e}"))?;
    Ok(match f {
        RawFrame {
            stream: Some(s), ..
        } => Frame::Stream {
            stdout: s == "stdout",
            text: f.text.unwrap_or_default(),
        },
        RawFrame {
            result: Some(data), ..
        } => Frame::Result(InterpreterResult { data, main: f.main }),
        RawFrame { error: Some(e), .. } => Frame::Error(e),
        RawFrame { end: Some(e), .. } => Frame::End {
            ok: e == "ok",
            count: f.count,
            memory: f.rss,
        },
        _ => return Err("interpreter sent an empty frame".into()),
    })
}

/// Folds a cell's frames into its output, keeping at most `cap` bytes of output, and says
/// which event each frame is for a caller streaming them.
#[derive(Debug)]
pub struct Collector {
    out: InterpreterOutput,
    cap: usize,
    used: usize,
}

impl Collector {
    pub fn new(cap: usize) -> Self {
        Self {
            out: InterpreterOutput::default(),
            cap,
            used: 0,
        }
    }

    /// The event to stream for `frame`, if any: none for the end, or for output past the cap.
    pub fn push(&mut self, frame: Frame) -> Option<InterpreterEvent> {
        match frame {
            Frame::Stream { stdout, mut text } => {
                let room = self.cap.saturating_sub(self.used);
                if text.len() > room {
                    let mut end = room;
                    while !text.is_char_boundary(end) {
                        end -= 1;
                    }
                    text.truncate(end);
                    self.out.truncated = true;
                }
                if text.is_empty() {
                    return None;
                }
                self.used += text.len();
                let buf = if stdout {
                    &mut self.out.stdout
                } else {
                    &mut self.out.stderr
                };
                buf.push_str(&text);
                Some(if stdout {
                    InterpreterEvent::Stdout(text)
                } else {
                    InterpreterEvent::Stderr(text)
                })
            }
            Frame::Result(r) => {
                let size = serde_json::to_string(&r.data).map(|s| s.len()).unwrap_or(0);
                if self.used + size > self.cap {
                    self.out.truncated = true;
                    return None;
                }
                self.used += size;
                self.out.results.push(r.clone());
                Some(InterpreterEvent::Result(r))
            }
            Frame::Error(e) => {
                self.out.error = Some(e.clone());
                Some(InterpreterEvent::Error(e))
            }
            Frame::End { count, memory, .. } => {
                self.out.execution_count = Some(count);
                self.out.memory_bytes = memory;
                None
            }
        }
    }

    pub fn finish(self) -> InterpreterOutput {
        self.out
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]
    use super::*;
    #[cfg(unix)]
    use std::io::{BufRead, BufReader, Write};
    #[cfg(unix)]
    use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};

    #[test]
    fn request_escapes_code_and_carries_envs() {
        let l = request_line("print(\"a\\nb\")\nx = 1", &[("A".into(), "1".into())]);
        assert!(l.ends_with('\n') && !l[..l.len() - 1].contains('\n'));
        let v: serde_json::Value = serde_json::from_str(&l).unwrap();
        assert_eq!(v["code"], "print(\"a\\nb\")\nx = 1");
        assert_eq!(v["envs"]["A"], "1");
    }

    #[test]
    fn frames_parse_and_garbage_does_not() {
        assert!(matches!(
            parse_frame("{\"stream\":\"stdout\",\"text\":\"hi\"}"),
            Ok(Frame::Stream { stdout: true, .. })
        ));
        assert!(matches!(
            parse_frame("{\"end\":\"ok\",\"count\":3}"),
            Ok(Frame::End {
                ok: true,
                count: 3,
                ..
            })
        ));
        assert!(parse_frame("garbage").is_err());
    }

    #[test]
    fn output_past_the_cap_is_dropped_and_marked() {
        let mut c = Collector::new(10);
        assert!(
            c.push(Frame::Stream {
                stdout: true,
                text: "0123456789abc".into()
            })
            .is_some()
        );
        assert!(
            c.push(Frame::Stream {
                stdout: true,
                text: "more".into()
            })
            .is_none()
        );
        c.push(Frame::End {
            ok: true,
            count: 1,
            memory: None,
        });
        let out = c.finish();
        assert_eq!(out.stdout, "0123456789");
        assert!(out.truncated);
    }

    /// The kernel run as the runtimes run it, over its own stdin and stdout. Unix only: the
    /// kernel runs in Linux sandboxes, and Windows runners may have a python3 that isn't one.
    #[cfg(unix)]
    struct Kernel {
        child: Child,
        stdin: ChildStdin,
        stdout: BufReader<ChildStdout>,
    }

    #[cfg(unix)]
    impl Kernel {
        fn start() -> Option<Kernel> {
            let mut child = Command::new("python3")
                .args(["-u", "-c", SCRIPT])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()
                .ok()?;
            let stdin = child.stdin.take()?;
            let stdout = BufReader::new(child.stdout.take()?);
            Some(Kernel {
                child,
                stdin,
                stdout,
            })
        }

        fn send(&mut self, code: &str, envs: &[(String, String)]) {
            self.stdin
                .write_all(request_line(code, envs).as_bytes())
                .unwrap();
            self.stdin.flush().unwrap();
        }

        fn collect(&mut self) -> (InterpreterOutput, Vec<InterpreterEvent>) {
            let mut c = Collector::new(1 << 20);
            let mut events = vec![];
            loop {
                let mut line = String::new();
                assert!(
                    self.stdout.read_line(&mut line).unwrap() > 0,
                    "the kernel exited"
                );
                let frame = parse_frame(&line).unwrap();
                let end = matches!(frame, Frame::End { .. });
                if let Some(e) = c.push(frame) {
                    events.push(e);
                }
                if end {
                    return (c.finish(), events);
                }
            }
        }

        fn run(&mut self, code: &str) -> InterpreterOutput {
            self.send(code, &[]);
            self.collect().0
        }
    }

    #[cfg(unix)]
    impl Drop for Kernel {
        fn drop(&mut self) {
            let _ = self.child.kill();
        }
    }

    #[cfg(unix)]
    fn plain(r: &InterpreterResult) -> &str {
        r.data["text/plain"].as_str().unwrap()
    }

    #[cfg(unix)]
    #[test]
    fn a_cells_last_expression_is_its_result() {
        let Some(mut k) = Kernel::start() else {
            return eprintln!("SKIP: no python3");
        };
        let out = k.run("x = 40\nx + 2");
        assert_eq!(out.results.len(), 1, "{out:?}");
        assert!(out.results[0].main);
        assert_eq!(plain(&out.results[0]), "42");
        assert_eq!(out.execution_count, Some(1));
        assert!(
            k.run("y = 1").results.is_empty(),
            "an assignment shows nothing"
        );
        assert_eq!(
            k.run("x").execution_count,
            Some(3),
            "state and the count carry on"
        );
    }

    #[cfg(unix)]
    #[test]
    fn output_from_any_process_arrives_in_order_and_the_protocol_holds() {
        let Some(mut k) = Kernel::start() else {
            return eprintln!("SKIP: no python3");
        };
        let out = k.run("import os, sys\nprint('a')\nos.system('echo from-child')\nprint('e', file=sys.stderr)\nos.write(1, b'raw\\n')");
        assert_eq!(out.stdout, "a\nfrom-child\nraw\n", "{out:?}");
        assert_eq!(out.stderr, "e\n");
        assert_eq!(
            plain(&k.run("1 + 1").results[0]),
            "2",
            "still speaking the protocol"
        );
    }

    #[cfg(unix)]
    #[test]
    fn rich_values_and_display_are_mime_results() {
        let Some(mut k) = Kernel::start() else {
            return eprintln!("SKIP: no python3");
        };
        let out = k.run(
            "class T:\n    def _repr_html_(self): return '<b>t</b>'\n    def __repr__(self): return 'T()'\nprint('before')\ndisplay(T())\nT()",
        );
        assert_eq!(out.results.len(), 2, "{out:?}");
        assert!(!out.results[0].main, "display() is not the cell's value");
        assert!(out.results[1].main);
        assert_eq!(out.results[1].data["text/html"], "<b>t</b>");
        assert_eq!(plain(&out.results[1]), "T()");
        assert_eq!(out.stdout, "before\n");
    }

    #[cfg(unix)]
    #[test]
    fn errors_are_reported_and_the_kernel_lives_on() {
        let Some(mut k) = Kernel::start() else {
            return eprintln!("SKIP: no python3");
        };
        let out = k.run("x = 1\n1/0");
        let e = out.error.unwrap();
        assert_eq!(e.name, "ZeroDivisionError");
        assert!(e.traceback.contains("ZeroDivisionError"), "{}", e.traceback);
        assert!(
            !e.traceback.contains("exec(compile"),
            "the kernel's own frames are hidden: {}",
            e.traceback
        );
        assert_eq!(plain(&k.run("x").results[0]), "1");
        assert!(
            k.run("raise SystemExit(3)").error.is_some(),
            "exit() ends the cell, not the kernel"
        );
        assert_eq!(plain(&k.run("x").results[0]), "1");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn each_cell_reports_the_interpreters_memory() {
        let Some(mut k) = Kernel::start() else {
            return eprintln!("SKIP: no python3");
        };
        let out = k.run("x = bytearray(32 << 20)");
        assert!(out.memory_bytes.unwrap() > 32 << 20, "{out:?}");
    }

    #[cfg(unix)]
    #[test]
    fn a_cell_that_breaks_stdout_does_not_kill_the_kernel() {
        let Some(mut k) = Kernel::start() else {
            return eprintln!("SKIP: no python3");
        };
        k.run("x = 5");
        let out = k.run("import sys\nsys.stdout = None");
        assert!(out.error.is_none(), "{out:?}");
        assert_eq!(plain(&k.run("x").results[0]), "5", "the kernel survived");
        k.run("import os\nos.close(2)");
        assert_eq!(
            plain(&k.run("x + 1").results[0]),
            "6",
            "even with fd 2 closed"
        );
    }

    #[cfg(unix)]
    #[test]
    fn envs_apply_to_one_cell_and_its_children() {
        let Some(mut k) = Kernel::start() else {
            return eprintln!("SKIP: no python3");
        };
        k.send(
            "import os\nos.system('echo $BASERA_T')\nos.environ['BASERA_T']",
            &[("BASERA_T".into(), "v1".into())],
        );
        let (out, _) = k.collect();
        assert_eq!(out.stdout, "v1\n");
        assert_eq!(plain(&out.results[0]), "'v1'");
        assert_eq!(
            plain(&k.run("'BASERA_T' in os.environ").results[0]),
            "False"
        );
    }

    #[cfg(unix)]
    #[test]
    fn an_interrupt_ends_the_cell_and_keeps_the_kernel() {
        let Some(mut k) = Kernel::start() else {
            return eprintln!("SKIP: no python3");
        };
        k.run("x = 7");
        k.send("import time\nprint('started')\ntime.sleep(30)", &[]);
        std::thread::sleep(std::time::Duration::from_millis(500));
        // SAFETY: signals our own child.
        unsafe { libc::kill(k.child.id() as i32, libc::SIGINT) };
        let (out, _) = k.collect();
        assert_eq!(
            out.error.map(|e| e.name).as_deref(),
            Some("KeyboardInterrupt")
        );
        assert_eq!(out.stdout, "started\n");
        assert_eq!(
            plain(&k.run("x").results[0]),
            "7",
            "variables survive an interrupt"
        );
        // An interrupt between cells is ignored.
        unsafe { libc::kill(k.child.id() as i32, libc::SIGINT) };
        std::thread::sleep(std::time::Duration::from_millis(200));
        assert_eq!(plain(&k.run("x").results[0]), "7");
    }

    #[cfg(unix)]
    #[test]
    fn events_stream_in_the_order_they_happen() {
        let Some(mut k) = Kernel::start() else {
            return eprintln!("SKIP: no python3");
        };
        k.send("print('one')\ndisplay(2)\nprint('three')\n4", &[]);
        let (_, events) = k.collect();
        // Output may arrive in several pieces (`print` writes the text and its newline
        // separately); what matters is its place among the results.
        let mut kinds: Vec<String> = vec![];
        for e in &events {
            match e {
                InterpreterEvent::Stdout(t) => match kinds.last_mut() {
                    Some(last) if last.starts_with("out:") => last.push_str(t),
                    _ => kinds.push(format!("out:{t}")),
                },
                InterpreterEvent::Stderr(t) => kinds.push(format!("err:{t}")),
                InterpreterEvent::Result(r) => kinds.push(format!("result:{}", plain(r))),
                InterpreterEvent::Error(e) => kinds.push(format!("error:{}", e.name)),
            }
        }
        assert_eq!(kinds, ["out:one\n", "result:2", "out:three\n", "result:4"]);
    }
}
