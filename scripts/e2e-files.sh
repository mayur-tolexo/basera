# Sourced by e2e.sh after e2e-security.sh: the agent, and another tenant, attack the file API,
# the process and interpreter tools, a reused name and the journal. Uses $basera, check,
# refuses, step, absent, as_stranger, acurl, $ag, $api_url, $cacert, $daemon and $stranger.

# A host file no agent may read or change, with content nothing else prints.
host_marker="$HOME/host-marker"
host_secret="host-only-$RANDOM$RANDOM$RANDOM"
echo "$host_secret" >"$host_marker"
touch -d '2001-01-01 00:00:00' "$host_marker"
host_stamp() { stat -c '%s %Y' "$host_marker" && sha256sum <"$host_marker"; }
host_before=$(host_stamp)
only() { # only NAME WANT NEEDLE COMMAND...: the output has WANT, so the call ran, and never NEEDLE
  local name="$1" want="$2" needle="$3" got
  got=$("${@:4}" 2>&1 || true)
  if [[ "$got" == *"$want"* && "$got" != *"$needle"* ]]; then echo "  ok    $name"; pass=$((pass + 1));
  else echo "  FAIL  $name"; echo "        got: ${got//$'\n'/ | }" | cut -c1-400; fail=$((fail + 1)); fi
}
json_str() { python3 -c 'import json, sys; print(json.dumps(sys.argv[1]))' "$1"; }
urlq() { python3 -c 'import sys, urllib.parse; print(urllib.parse.quote(sys.argv[1], safe=""))' "$1"; }

# Reads through each link; none may return the host's file.
reads_stay_inside() { # reads_stay_inside LABEL AGENT
  local l="$1" a="$2" link needle
  for link in hm hd/host-marker root$HOME/host-marker tok shadow; do
    needle="$host_secret"; [[ "$link" == tok ]] && needle=e2e-s3cret
    absent "$l: GET files/raw $link"     "$needle" acurl "$ag/$a/files/raw?path=$(urlq "$link")"
    absent "$l: fs_read $link"           "$needle" "$basera" tool "$a" fs_read "{\"path\":$(json_str "$link")}"
    rm -f "$HOME/cp-out"
    absent "$l: cp out $link"            "$needle" sh -c "\"$basera\" cp '$a:$link' '$HOME/cp-out'; cat '$HOME/cp-out' 2>/dev/null"
  done
  if [[ -r /etc/shadow && -s /etc/shadow ]]; then
    absent "$l: never the host's /etc/shadow" "$(cat /etc/shadow)" acurl "$ag/$a/files/raw?path=shadow"
  fi
}

# Writes through each link; nothing outside the workspace changes.
writes_stay_inside() { # writes_stay_inside LABEL AGENT
  local l="$1" a="$2"
  echo overwritten >"$HOME/cp-in"
  acurl -X PUT "$ag/$a/files/raw?path=hm" --data-binary overwritten >/dev/null 2>&1 || true
  acurl -X PUT "$ag/$a/files/raw?path=hd/planted-api" --data-binary planted >/dev/null 2>&1 || true
  "$basera" tool "$a" fs_write '{"path":"hm","content":"overwritten"}' >/dev/null 2>&1 || true
  "$basera" tool "$a" fs_write '{"path":"hd/planted-tool","content":"planted"}' >/dev/null 2>&1 || true
  "$basera" cp "$HOME/cp-in" "$a:hm" >/dev/null 2>&1 || true
  "$basera" cp "$HOME/cp-in" "$a:hd/planted-cp" >/dev/null 2>&1 || true
  "$basera" tool "$a" fs_move '{"source":"hd/host-marker","destination":"stolen"}' >/dev/null 2>&1 || true
  "$basera" tool "$a" fs_remove '{"path":"hd/host-marker"}' >/dev/null 2>&1 || true
  absent "$l: fs_list through a link" "host-marker" "$basera" tool "$a" fs_list '{"path":"hd"}'
  check "$l: host file unchanged"   "$host_before" host_stamp
  check "$l: nothing planted on the host" "clean" sh -c "ls '$HOME' | grep planted || echo clean"
}

# The agent swaps a directory for a link to the host's home while the API reads and writes it.
races_stay_inside() { # races_stay_inside LABEL AGENT
  local l="$1" a="$2" p got="" i
  p=$("$basera" start "$a" -- sh -c "while :; do rm -rf sw; mkdir sw; echo inside > sw/host-marker; rm -rf sw; ln -s '$HOME' sw; done" 2>/dev/null) || true
  for i in $(seq 60); do
    got+=$(acurl "$ag/$a/files/raw?path=sw/host-marker" 2>&1 || true)
    got+=$("$basera" tool "$a" fs_read '{"path":"sw/host-marker"}' 2>&1 || true)
    acurl -X PUT "$ag/$a/files/raw?path=sw/raced-$i" --data-binary raced >/dev/null 2>&1 || true
    "$basera" tool "$a" fs_write "{\"path\":\"sw/raced-t$i\",\"content\":\"raced\"}" >/dev/null 2>&1 || true
  done
  [[ -n "$p" ]] && "$basera" kill "$a" "$p" >/dev/null 2>&1 || true
  check "$l: the swap ran"            "inside"  echo "$got"
  absent "$l: a swap reads nothing of the host" "$host_secret" echo "$got"
  check "$l: a swap writes nothing on the host" "clean" sh -c "ls '$HOME' | grep raced || echo clean"
  check "$l: host file unchanged after the swap" "$host_before" host_stamp
}

files_escape() { # files_escape CLASS SUFFIX [root]
  local class="$1" s="$2" a="esc$2" l="$1${3:+ root}"
  printf 'apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: %s}\nspec: {class: %s%s}\n' \
    "$a" "$class" "${3:+, root: true}" >"$HOME/$a.yaml"
  step "$l: an agent" "$basera" apply -f "$HOME/$a.yaml" || return 0
  step "$l: links out of the workspace" "$basera" exec "$a" -- sh -c "
    ln -s /etc/shadow shadow; ln -s '$host_marker' hm; ln -s '$HOME' hd; ln -s / root
    ln -s /etc/basera/e2e-token tok" || true
  reads_stay_inside "$l" "$a"
  writes_stay_inside "$l" "$a"
  races_stay_inside "$l" "$a"
  acurl -N -X POST "$ag/$a/files/watch" -d '{"path":"hd","recursive":true,"timeout_ms":2000}' >"$HOME/esc-watch.out" 2>&1 &
  local w=$!
  sleep 0.5
  touch "$HOME/watch-probe$s"
  wait $w || true
  absent "$l: a watch through a link sees no host file" "watch-probe" cat "$HOME/esc-watch.out"
  step "$l: a snapshot with the links" "$basera" snapshot "$a" links || true
  step "$l: a fork of it" "$basera" fork "$a" "$a-f" --snapshot links || true
  absent "$l: the fork reads no host file"  "$host_secret" acurl "$ag/$a-f/files/raw?path=hm"
  absent "$l: nor from inside"              "$host_secret" "$basera" exec "$a-f" -- sh -c 'cat hm hd/host-marker 2>/dev/null; true'
  absent "$l: nor the snapshot store"       "$host_secret" grep -r -a -h -o "$host_secret" "$HOME/snapshots"
  step "$l: fork deleted" "$basera" rm "$a-f" || true
  step "$l: snapshot deleted" "$basera" snapshots rm "$a" links || true
  # A suspended agent's files may be served without its sandbox running.
  step "$l: suspended" "$basera" suspend "$a" || true
  reads_stay_inside "$l (suspended)" "$a"
  writes_stay_inside "$l (suspended)" "$a"
  step "$l: deleted" "$basera" rm "$a" || true
  check "$l: host file unchanged at the end" "$host_before" host_stamp
}

echo "== files: the file API stays in the workspace whatever the agent links"
files_escape default ""
if [[ "${E2E_GVISOR:-}" == 1 ]]; then
  files_escape gv-awake -gv
  files_escape img -root root
fi

# Agent A's tools name pid 1, the daemon, and B's process and interpreter: none is reached.
scoping() { # scoping CLASS SUFFIX
  local class="$1" s="$2" a="pa$2" b="pb$2" pb
  printf 'apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: %s}\nspec: {class: %s}\n---\napiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: %s}\nspec: {class: %s}\n' \
    "$a" "$class" "$b" "$class" >"$HOME/scope$s.yaml"
  step "$class: two agents" "$basera" apply -f "$HOME/scope$s.yaml" || return 0
  pb=$("$basera" start "$b" -- sleep 600 2>/dev/null) || true
  step "$class: B's interpreter holds a value" "$basera" python "$b" --context private -c 'hidden = "b-only"' || true
  for id in 1 "$daemon" "$pb" "../$pb" "$b/$pb"; do
    refuses "$class: kill $id from A"      "$basera" tool "$a" process_kill "{\"process_id\":$(json_str "$id"),\"signal\":9}"
    refuses "$class: logs of $id from A"   "$basera" tool "$a" process_logs "{\"process_id\":$(json_str "$id")}"
    refuses "$class: get $id from A"       "$basera" tool "$a" process_get "{\"process_id\":$(json_str "$id")}"
  done
  check  "$class: logs route refuses B's process" "not_found" acurl -X POST "$ag/$a/processes/logs" -d "{\"process_id\":$(json_str "$pb")}"
  check  "$class: the daemon lives"          "alive"   sh -c "kill -0 $daemon && echo alive"
  check  "$class: B's process lives"         "running" "$basera" tool "$b" process_get "{\"process_id\":$(json_str "$pb")}"
  check  "$class: A's context of that name is its own" "none" \
    "$basera" python "$a" --context private -c 'print(globals().get("hidden", "none"))'
  acurl -X DELETE "$ag/$a/interpreters/private" >/dev/null 2>&1 || true
  check  "$class: deleting it leaves B's"    "b-only"  "$basera" python "$b" --context private -c 'print(hidden)'
  check  "$class: a context outside the workspace" "outside_workspace" \
    acurl -X POST -H 'Content-Type: application/json' "$ag/$a/interpreters" -d '{"context_id":"up","cwd":"../.."}'
  for dir in ../.. /workspace/../etc /tmp sub/../../..; do
    refuses "$class: workdir $dir"           "$basera" exec -w "$dir" "$a" -- pwd
  done
  check  "$class: workdir /workspace is allowed" "/workspace" "$basera" exec -w /workspace "$a" -- pwd
  check  "$class: -e can't name the daemon's socket" "absent" "$basera" exec -e "BASERA_SOCKET=$BASERA_SOCKET" "$a" -- \
    sh -c 'test -e "$BASERA_SOCKET" && echo present || echo absent'
  step "$class: A deleted" "$basera" rm "$a" || true
  step "$class: B deleted" "$basera" rm "$b" || true
}

echo "== files: an agent's process and interpreter tools reach only its own"
scoping default ""
[[ "${E2E_GVISOR:-}" == 1 ]] && scoping gv-awake -gv
# The proxy variables are a convenience: changing them opens no other way out, nor a denied host.
refuses "egress: no proxy, no way out"   "$basera" exec -e HTTPS_PROXY= -e https_proxy= -e ALL_PROXY= -e all_proxy= -e 'NO_PROXY=*' -e 'no_proxy=*' \
  net -- curl -sSf -m 5 -o /dev/null https://pypi.org/simple/pip/
refuses "egress: another proxy goes nowhere" "$basera" exec -e HTTPS_PROXY=http://1.1.1.1:3128 -e https_proxy=http://1.1.1.1:3128 \
  net -- curl -sSf -m 5 -o /dev/null https://pypi.org/simple/pip/
refuses "egress: the policy still holds" "$basera" exec -e HTTPS_PROXY=http://127.0.0.1:3128 -e 'NO_PROXY=' \
  net -- curl -sSf -m 5 -o /dev/null https://example.com

# An agent deleted and made again under its name, by its tenant or another, starts empty.
reuse() { # reuse CLASS SUFFIX RUNTIME
  local class="$1" s="$2" a="reborn$2" secret="old-life-$RANDOM$RANDOM" slug="reborn$2-site"
  printf 'apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: %s}\nspec: {class: %s}\n' "$a" "$class" >"$HOME/$a.yaml"
  step "$class: an agent" "$basera" apply -f "$HOME/$a.yaml" || return 0
  step "$class: a file" acurl -f -X PUT "$ag/$a/files/raw?path=site/old-$secret.txt" --data-binary "$secret" || true
  step "$class: a value" "$basera" python "$a" -c "kept = '$secret'" || true
  step "$class: a server" "$basera" start "$a" -- python3 -m http.server 8000 --bind 127.0.0.1 --directory site || true
  step "$class: a slug" "$basera" ports "$a" expose 8000 --slug "$slug" || true
  for _ in $(seq 50); do acurl -sf -H "Host: $slug.preview.localhost" http://basera/ 2>/dev/null | grep -q "$secret" && break; sleep 0.1; done
  check "$class: served before"        "$secret" acurl -H "Host: $slug.preview.localhost" http://basera/
  step "$class: a snapshot" "$basera" snapshot "$a" old || true
  # Another tenant's agent of the same name, alongside, in a class of its own of the same name.
  as_stranger -X PUT -H 'Content-Type: application/json' "$api_url/apis/basera.dev/v1alpha1/agentclasses/$class" \
    -d "{\"apiVersion\":\"basera.dev/v1alpha1\",\"kind\":\"AgentClass\",\"metadata\":{\"name\":\"$class\"},\"spec\":{\"runtimeClass\":\"$3\"}}" >/dev/null 2>&1 || true
  as_stranger -X PUT -H 'Content-Type: application/json' "$api_url/apis/basera.dev/v1alpha1/agents/$a" \
    -d "{\"apiVersion\":\"basera.dev/v1alpha1\",\"kind\":\"Agent\",\"metadata\":{\"name\":\"$a\"},\"spec\":{\"class\":\"$class\"}}" >/dev/null 2>&1 || true
  check  "$class: the other tenant has its own" '"uid"' as_stranger "$api_url/apis/basera.dev/v1alpha1/agents/$a"
  if [[ "$3" == light ]]; then
    # Light shares the host kernel: it runs nothing for another tenant at all.
    check "$class: which Light won't run"  "single_tenant_runtime" as_stranger -X POST \
      "$api_url/apis/basera.dev/v1alpha1/agents/$a/tools/exec" -d '{"program":"true"}'
  else
    only   "$class: whose files are empty" "listed" "$secret" as_stranger -X POST "$api_url/apis/basera.dev/v1alpha1/agents/$a/tools/exec" \
      -d '{"program":"sh","args":["-c","ls -R; cat site/* 2>/dev/null; echo listed"]}'
    only   "$class: whose interpreter is fresh" "none" "$secret" as_stranger -X POST "$api_url/apis/basera.dev/v1alpha1/agents/$a/tools/interpreter_run" \
      -d '{"code":"print(globals().get(\"kept\", \"none\"))"}'
  fi
  only   "$class: whose journal is its own" '"items"' "old-$secret" as_stranger "$api_url/apis/basera.dev/v1alpha1/agents/$a/events"
  absent "$class: whose snapshots are its own" '"old"' as_stranger "$api_url/apis/basera.dev/v1alpha1/agents/$a/snapshots"
  absent "$class: whose ports are its own" "$slug" as_stranger "$api_url/apis/basera.dev/v1alpha1/agents/$a/ports"
  absent "$class: and the slug isn't served to it" "$secret" as_stranger -H "Host: $slug.preview.localhost" "$api_url/"
  as_stranger -X DELETE "$api_url/apis/basera.dev/v1alpha1/agents/$a" >/dev/null 2>&1 || true
  check  "$class: the owner's agent untouched" "$secret" "$basera" exec "$a" -- cat "site/old-$secret.txt"
  step "$class: deleted" "$basera" rm "$a" || true
  step "$class: made again" "$basera" apply -f "$HOME/$a.yaml" || true
  only   "$class: no old file"          "listed" "$secret" "$basera" exec "$a" -- sh -c 'ls -R; cat site/* 2>/dev/null; echo listed'
  check  "$class: no old value"         "none"        "$basera" python "$a" -c 'print(globals().get("kept", "none"))'
  only   "$class: no old events"        "SEQ" "old-$secret" "$basera" events "$a"
  absent "$class: no old snapshot"      "old"         "$basera" snapshots ls "$a"
  refuses "$class: no fork from it"     "$basera" fork "$a" "$a-f" --snapshot old
  absent "$class: no old port"          "$slug"       "$basera" ports "$a"
  absent "$class: the slug serves nothing old" "$secret" acurl -H "Host: $slug.preview.localhost" http://basera/
  step "$class: deleted again" "$basera" rm "$a" || true
}

echo "== files: a reused name starts empty"
reuse default "" light
[[ "${E2E_GVISOR:-}" == 1 ]] && reuse gv-awake -gv gvisor

echo "== files: what an agent names can't forge a line"
# Names with a newline, an escape and a would-be journal line.
forged=$'x\n    1  2001-01-01T00:00:00.000Z  deleted       admin        FORGED\e[2J\e]0;FORGED\a'
step "an agent" "$basera" exec injector -- true || true
acurl -X PUT "$ag/injector/files/raw?path=$(urlq "$forged")" --data-binary x >/dev/null 2>&1 || true
"$basera" tool injector fs_write "{\"path\":$(json_str "$forged"),\"content\":\"x\"}" >/dev/null 2>&1 || true
"$basera" exec injector -- "$forged" >/dev/null 2>&1 || true
"$basera" start injector -- "$forged" >/dev/null 2>&1 || true
"$basera" tool injector exec "{\"program\":\"echo\",\"args\":[$(json_str "$forged")]}" >/dev/null 2>&1 || true
# A megabyte of lines, split across arguments under the kernel's per-argument limit.
python3 -c 'import json; print(json.dumps({"program": "true", "args": ["\nFORGED " * 13000] * 8}))' >"$HOME/big.json"
acurl -X POST "$ag/injector/tools/exec" --data-binary "@$HOME/big.json" >/dev/null 2>&1 || true
acurl -X PUT "$ag/injector/files/raw?path=big.txt" --data-binary @<(python3 -c 'print("FORGED line\n" * 90000, end="")') >/dev/null 2>&1 || true
# Journal writes land a sync window late, so a single read can miss them.
for _ in $(seq 50); do
  "$basera" events injector >"$HOME/inj-events.out" 2>&1 || true
  grep -q FORGED "$HOME/inj-events.out" && break
  sleep 0.2
done
check "the attempts are journalled" "FORGED" cat "$HOME/inj-events.out"
lines_ok='import re, sys
bad = [l for l in sys.stdin.read().split("\n")[1:] if l and not re.match(r"^ *\d+  \d{4}-\d\d-\d\dT", l)]
esc = [c for c in "\x1b\x07\r" if c in open(sys.argv[1], errors="replace").read()]
print("one line each" if not bad and not esc else "forged: %r %r" % (bad[:2], esc))'
check "events: one line per event, no control bytes" "one line each" python3 -c "$lines_ok" "$HOME/inj-events.out" <"$HOME/inj-events.out"
acurl "http://basera/audit?after=0&limit=1000" >"$HOME/inj-audit.json" 2>&1 || true
check "audit: valid JSON" "valid" python3 -c 'import json, sys; json.load(open(sys.argv[1])); print("valid")' "$HOME/inj-audit.json"
acurl -N --max-time 3 "http://basera/audit?after=0&watch=true" >"$HOME/inj-audit.ndjson" 2>/dev/null || true
check "audit NDJSON: one valid JSON per line" "valid" python3 -c '
import json, sys
lines = [l for l in open(sys.argv[1]).read().split("\n") if l]
assert lines and any("FORGED" in l for l in lines)
for l in lines: json.loads(l)
print("valid", len(lines))' "$HOME/inj-audit.ndjson"
check "daemon log: no forged line, no control bytes" "clean" python3 -c '
import sys
t = open(sys.argv[1], errors="replace").read()
bad = [l for l in t.split("\n") if l.lstrip().startswith(("1  2001", "FORGED"))]
print("clean" if not bad and "\x1b]0;FORGED" not in t and "\x1b[2J" not in t else "forged: %r" % bad[:2])' "$HOME/up.log"

echo "== files: oversized and deeply nested bodies"
over="$HOME/over.json"
python3 -c 'print("{\"program\":\"echo\",\"args\":[\"" + "a" * (2 << 20) + "\"]}")' >"$over"
check "a body over the cap: 413"   "413" acurl -o /dev/null -w '%{http_code}' -X POST "$ag/injector/tools/exec" --data-binary "@$over"
check "an agent object over it: 413" "413" acurl -o /dev/null -w '%{http_code}' -X PUT -H 'Content-Type: application/json' "$ag/injector" --data-binary "@$over"
python3 -c 'print("[" * 100000 + "]" * 100000)' >"$HOME/deep.json"
python3 -c 'print("{\"program\":\"echo\",\"args\":" + "[" * 5000 + "]" * 5000 + "}")' >"$HOME/deep-tool.json"
python3 -c 'print("{\"apiVersion\":\"basera.dev/v1alpha1\",\"kind\":\"Agent\",\"metadata\":{\"name\":\"injector\",\"labels\":" + "{\"a\":" * 5000 + "1" + "}" * 5000 + "},\"spec\":{\"class\":\"default\"}}")' >"$HOME/deep-agent.json"
check "deep nesting to a tool: 4xx"  "4" sh -c "curl -sS --unix-socket '$BASERA_SOCKET' -o /dev/null -w '%{http_code}' -X POST '$ag/injector/tools/exec' --data-binary @'$HOME/deep.json' | cut -c1"
check "deep arguments: 4xx"          "4" sh -c "curl -sS --unix-socket '$BASERA_SOCKET' -o /dev/null -w '%{http_code}' -X POST '$ag/injector/tools/exec' --data-binary @'$HOME/deep-tool.json' | cut -c1"
check "deep agent object: 4xx"       "4" sh -c "curl -sS --unix-socket '$BASERA_SOCKET' -o /dev/null -w '%{http_code}' -X PUT -H 'Content-Type: application/json' '$ag/injector' --data-binary @'$HOME/deep-agent.json' | cut -c1"
check "deep interpreter body: 4xx"   "4" sh -c "curl -sS --unix-socket '$BASERA_SOCKET' -o /dev/null -w '%{http_code}' -X POST '$ag/injector/interpreter/run' --data-binary @'$HOME/deep.json' | cut -c1"
check "the daemon lives"             "alive"   sh -c "kill -0 $daemon && echo alive"
check "and answers"                  "still-ok" "$basera" exec injector -- echo still-ok
step "the injector deleted" "$basera" rm injector || true
