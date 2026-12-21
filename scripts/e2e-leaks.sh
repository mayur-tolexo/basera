# Sourced by e2e.sh: agents that come and go leave nothing behind. Runs every lifecycle step
# many times, then checks the daemon and the host are back where they started. Uses $basera,
# check, $daemon (the daemon's pid) and $HOME.

state="$HOME/.basera/state"
leak_class=default
[[ "${E2E_GVISOR:-}" == 1 ]] && leak_class=gv-awake
rounds="${E2E_LEAK_ROUNDS:-12}"

# Every process descended from the daemon, sandboxes included.
descendants() {
  ps -e -o pid=,ppid=,stat= | awk -v root="$daemon" '
    { parent[$1] = $2; stat[$1] = $3 }
    END { for (p in parent) { q = p; while (q in parent && q != root && q != 1 && q != 0) q = parent[q]
          if (q == root && p != root) { n++; if (stat[p] ~ /^Z/) z++ } }
          printf "%d %d\n", n, z }'
}
fds() { ls "/proc/$daemon/fd" 2>/dev/null | wc -l; }
# gVisor's sandboxes are reparented away from the daemon: count them host-wide.
sandboxes() { pgrep -c -f 'runsc-sandbox|runsc-gofer|runsc boot' 2>/dev/null || true; }
rss_kib() { awk '/^VmRSS/ {print $2}' "/proc/$daemon/status"; }
mounts() { grep -c -F "$state" /proc/self/mountinfo || true; }

# lifecycle NAME: every step an agent can take, ending deleted; its uid goes to $HOME/leak-uids.
lifecycle() {
  local n="$1"
  printf 'apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: %s}\nspec: {class: %s}\n' \
    "$n" "$leak_class" >"$HOME/leak.yaml"
  step "$n: created" "$basera" apply -f "$HOME/leak.yaml" || return 0
  "$basera" get agents "$n" -o json 2>/dev/null \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["metadata"]["uid"])' >>"$HOME/leak-uids" || true
  step "$n: exec" "$basera" exec "$n" -- sh -c 'echo data > note' || true
  step "$n: background process" "$basera" start "$n" -- sleep 300 || true
  step "$n: port exposed" "$basera" ports "$n" expose 8000 || true
  step "$n: snapshot" "$basera" snapshot "$n" keep || true
  step "$n: fork" "$basera" fork "$n" "$n-f" --snapshot keep || true
  step "$n: suspend" "$basera" suspend "$n" || true
  step "$n: resume" "$basera" resume "$n" || true
  step "$n: files kept" "$basera" exec "$n" -- cat note || true
  step "$n: fork deleted" "$basera" rm "$n-f" || true
  step "$n: snapshot deleted" "$basera" snapshots rm "$n" keep || true
  step "$n: deleted" "$basera" rm "$n" || true
}

echo "== leaks: $rounds full lifecycles leave nothing behind ($leak_class)"
# One round first, so caches and pools that fill once are in the baseline.
lifecycle leak-warm
: >"$HOME/leak-uids"
sleep 2
read -r procs0 zombies0 <<<"$(descendants)"
fds0=$(fds); rss0=$(rss_kib); mounts0=$(mounts); sandboxes0=$(sandboxes)
half=$((rounds / 2))
for i in $(seq "$rounds"); do
  lifecycle "leak-$i"
  [[ "$i" -eq "$half" ]] && rss_half=$(rss_kib)
done
mapfile -t uids <"$HOME/leak-uids"
# Deletes finish in the background: give stragglers a moment to go.
for _ in $(seq 50); do
  read -r procs zombies <<<"$(descendants)"
  [[ "$procs" -le "$procs0" && "$(mounts)" -le "$mounts0" ]] && break
  sleep 0.2
done
read -r procs zombies <<<"$(descendants)"
fds1=$(fds); rss1=$(rss_kib); mounts1=$(mounts)
for _ in $(seq 50); do [[ "$(sandboxes)" -le "$sandboxes0" ]] && break; sleep 0.2; done
sandboxes1=$(sandboxes)
echo "MEASURE leaks rounds=$rounds processes=$procs0->$procs zombies=$zombies0->$zombies fds=$fds0->$fds1 rss_kib=$rss0->${rss_half:-?}->$rss1 mounts=$mounts0->$mounts1 sandboxes=$sandboxes0->$sandboxes1"
within() { # within NAME BEFORE AFTER SLACK
  if [[ "$3" -le $(($2 + $4)) ]]; then echo "  ok    $1 ($2 -> $3)"; pass=$((pass + 1));
  else echo "  FAIL  $1 grew: $2 -> $3"; fail=$((fail + 1)); fi
}
within "no processes left"       "$procs0"   "$procs"   0
within "no zombies"              "$zombies0" "$zombies" 0
within "no mounts left"          "$mounts0"  "$mounts1" 0
within "no sandboxes left"       "$sandboxes0" "$sandboxes1" 0
within "daemon file descriptors" "$fds0"     "$fds1"    8
# Memory settles slowly; a leak of a sandbox's worth per round is what this catches.
within "daemon memory (KiB)"     "$rss0"     "$rss1"    $((rounds * 1024 + 20480))
# A steady leak keeps climbing in the second half; warm-up growth doesn't.
within "daemon memory, second half (KiB)" "${rss_half:-$rss1}" "$rss1" $((half * 512 + 4096))
left=()
for uid in "${uids[@]}"; do
  [[ -n "$uid" ]] || continue
  while IFS= read -r f; do left+=("$f"); done < <(find "$state" "${BASERA_SNAPSHOTS__DIR:-/nonexistent}" \
    -path "*$uid*" ! -type d 2>/dev/null | head -5)
done
dirs=0
for uid in "${uids[@]}"; do
  [[ -n "$uid" ]] && dirs=$((dirs + $(find "$state" "${BASERA_SNAPSHOTS__DIR:-/nonexistent}" -type d -path "*$uid*" 2>/dev/null | wc -l)))
done
echo "MEASURE leaks empty_dirs_of_deleted_agents=$dirs"
if [[ ${#left[@]} -eq 0 ]]; then
  echo "  ok    no file of a deleted agent left in the state directory or snapshot store"; pass=$((pass + 1))
else
  echo "  FAIL  files of deleted agents remain:"; printf '        %s\n' "${left[@]}"; fail=$((fail + 1))
fi
