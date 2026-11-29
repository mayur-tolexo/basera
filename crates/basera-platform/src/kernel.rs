//! The persistent Python interpreter behind `interpreter_run`, shared by every tier: one JSON
//! request per line on stdin, one JSON response per line on stdout. The Tier 0 PoC measured
//! about 50 µs per call once warm, against 12 to 30 ms for a fresh interpreter.

use crate::InterpreterOutput;
use serde::Serialize;

/// Runs as `python3 -u -c SCRIPT` (Light) or `python.wasm -c SCRIPT` (Tier 0).
pub const SCRIPT: &str = r#"
import sys, io, json, traceback, contextlib
g = {"__name__": "__main__"}
out = sys.stdout
for line in sys.stdin:
    try:
        code = json.loads(line)["code"]
    except Exception as e:
        out.write(json.dumps({"stdout": "", "stderr": "", "error": "bad request: %s" % e}) + "\n")
        out.flush()
        continue
    so, se, err = io.StringIO(), io.StringIO(), None
    with contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
        try:
            try:
                tree = compile(code, "<cell>", "eval")
            except SyntaxError:
                tree = None
            if tree is not None:
                value = eval(tree, g)
                if value is not None:
                    print(repr(value))
            else:
                exec(compile(code, "<cell>", "exec"), g)
        except BaseException as e:
            err = {"name": type(e).__name__, "value": str(e), "traceback": traceback.format_exc()}
    out.write(json.dumps({"stdout": so.getvalue(), "stderr": se.getvalue(), "error": err}) + "\n")
    out.flush()
"#;

#[derive(Serialize)]
struct Request<'a> {
    code: &'a str,
}

/// One request line, newline included.
pub fn request_line(code: &str) -> String {
    let mut s =
        serde_json::to_string(&Request { code }).unwrap_or_else(|_| "{\"code\":\"\"}".into());
    s.push('\n');
    s
}

pub fn parse_response(line: &str) -> Result<InterpreterOutput, String> {
    serde_json::from_str(line.trim_end())
        .map_err(|e| format!("interpreter sent an unreadable reply: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_escapes_code() {
        let l = request_line("print(\"a\\nb\")\nx = 1");
        assert!(l.ends_with('\n') && !l[..l.len() - 1].contains('\n'));
        let v: serde_json::Value = serde_json::from_str(&l).unwrap();
        assert_eq!(v["code"], "print(\"a\\nb\")\nx = 1");
    }

    #[test]
    fn parses_reply() {
        let r = parse_response("{\"stdout\":\"2\\n\",\"stderr\":\"\",\"error\":null}\n").unwrap();
        let e = parse_response("{\"stdout\":\"\",\"stderr\":\"\",\"error\":{\"name\":\"ValueError\",\"value\":\"x\",\"traceback\":\"tb\"}}").unwrap();
        assert_eq!(e.error.map(|e| e.name).as_deref(), Some("ValueError"));
        assert_eq!(r.stdout, "2\n");
        assert_eq!(r.error, None);
        assert!(parse_response("garbage").is_err());
    }
}
