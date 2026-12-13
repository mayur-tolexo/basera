#!/usr/bin/env bash
# GPU agents end to end (RFC-0007), on a host with an NVIDIA GPU and Basera's gVisor tier running
# (root daemon, NVIDIA driver, CDI specs from `nvidia-ctk cdi generate`). An agent that asks for
# one GPU gets it: nvidia-smi sees it and a CUDA driver API program allocates and copies memory on
# it inside the gVisor sandbox. While it holds the host's GPUs, another agent asking is refused
# with 409, and deleting the first frees them. Nothing here is faked: no GPU, no pass.
#
#   scripts/gpu-smoke.sh                     # against the local daemon
#   BASERA_URL=... BASERA_TOKEN=... scripts/gpu-smoke.sh
#   TORCH_IMAGE=docker.io/pytorch/pytorch:2.5.1-cuda12.4-cudnn9-runtime scripts/gpu-smoke.sh
set -euo pipefail

basera="${BASERA:-basera}"
class="${CLASS:-nvidia.com/gpu}"
image="${IMAGE:-docker.io/library/python:3.12-slim}"
torch_image="${TORCH_IMAGE:-}"
run="gpu-smoke-$$"
pass=0
fail=0

ok() { echo "  ok    $1"; pass=$((pass + 1)); }
bad() { echo "  FAIL  $1"; [[ -n "${2:-}" ]] && echo "        ${2//$'\n'/$'\n'        }"; fail=$((fail + 1)); }

cleanup() {
  for a in "$run-a" "$run-b" "$run-c" "$run-torch"; do "$basera" rm "$a" >/dev/null 2>&1 || true; done
  "$basera" delete agentclass "$run" >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "== the host offers GPUs"
if [[ -z "${BASERA_URL:-}" ]]; then
  if out=$("$basera" doctor --accelerators 2>&1); then ok "doctor: a runsc here drives the GPUs"; else bad "doctor --accelerators" "$out"; fi
  echo "        ${out//$'\n'/$'\n'        }"
fi
count=$("$basera" get runtimeclasses gvisor -o json \
  | python3 -c "import json,sys; s=json.load(sys.stdin)['status']; print(sum(c['devices'] - c['unavailable'] for c in s.get('accelerators', []) if c['class'] == '$class'))")
if [[ "$count" -gt 0 ]]; then ok "gvisor offers $count $class"; else bad "gvisor offers no $class: see 'basera doctor --accelerators'"; exit 1; fi

apply() { printf '%s\n' "$1" | "$basera" apply -f - >/dev/null; }
apply "apiVersion: basera.dev/v1alpha1
kind: AgentClass
metadata: {name: $run}
spec:
  runtimeClass: gvisor
  image: $image
  idleTimeout: 30m"
agent() { # agent NAME GPUS [IMAGE]
  apply "apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: $1}
spec:
  class: $run
  ${3:+image: $3}
  resources:
    memory: 4Gi
    accelerators: {\"$class\": $2}"
}

echo "== an agent with one GPU"
agent "$run-a" 1
if out=$("$basera" exec "$run-a" -- nvidia-smi -L 2>&1) && [[ $(grep -c '^GPU' <<<"$out") -eq 1 ]]; then
  ok "exactly one GPU in the sandbox: ${out%%$'\n'*}"
else
  bad "a one-GPU agent sees exactly one GPU" "$out"
fi
held=$("$basera" get agents "$run-a" -o json | python3 -c "import json,sys; print(json.load(sys.stdin)['status'].get('accelerators', {}))")
if [[ "$held" == *"$class"* ]]; then ok "status.accelerators: $held"; else bad "status.accelerators" "$held"; fi

# The CUDA driver API through ctypes: no toolkit in the image, only libcuda from the host's driver.
cuda=$(cat <<'PY'
import ctypes
cuda = ctypes.CDLL("libcuda.so.1")
def check(r, what):
    if r != 0:
        raise SystemExit(f"{what} failed: CUresult {r}")
check(cuda.cuInit(0), "cuInit")
n = ctypes.c_int()
check(cuda.cuDeviceGetCount(ctypes.byref(n)), "cuDeviceGetCount")
dev = ctypes.c_int()
check(cuda.cuDeviceGet(ctypes.byref(dev), 0), "cuDeviceGet")
name = ctypes.create_string_buffer(256)
check(cuda.cuDeviceGetName(name, 256, dev), "cuDeviceGetName")
ctx = ctypes.c_void_p()
check(cuda.cuCtxCreate_v2(ctypes.byref(ctx), 0, dev), "cuCtxCreate")
size = 64 << 20
src = (ctypes.c_ubyte * size).from_buffer(bytearray(b"\x5a" * size))
back = (ctypes.c_ubyte * size)()
ptr = ctypes.c_uint64()
check(cuda.cuMemAlloc_v2(ctypes.byref(ptr), ctypes.c_size_t(size)), "cuMemAlloc")
check(cuda.cuMemcpyHtoD_v2(ptr, src, ctypes.c_size_t(size)), "cuMemcpyHtoD")
check(cuda.cuMemcpyDtoH_v2(back, ptr, ctypes.c_size_t(size)), "cuMemcpyDtoH")
assert bytes(back[:16]) == b"\x5a" * 16 and back[size - 1] == 0x5a, "the copy came back wrong"
check(cuda.cuMemFree_v2(ptr), "cuMemFree")
print(f"cuda ok: {n.value} device(s), {name.value.decode()}, 64 MiB there and back")
PY
)
if out=$("$basera" exec "$run-a" -- python3 -c "$cuda" 2>&1) && [[ "$out" == *"cuda ok"* ]]; then ok "$out"; else bad "CUDA driver API" "$out"; fi

echo "== a GPU is never in two sandboxes"
uuid() { "$basera" exec "$1" -- nvidia-smi --query-gpu=uuid --format=csv,noheader 2>&1; }
if [[ "$count" -ge 2 ]]; then
  agent "$run-c" 1
  first=$(uuid "$run-a") second=$(uuid "$run-c")
  if [[ "$first" == GPU-* && "$second" == GPU-* && "$first" != "$second" ]]; then
    ok "two one-GPU agents see different GPUs: $first, $second"
  else
    bad "two one-GPU agents see different GPUs" "$first | $second"
  fi
  "$basera" rm "$run-c" >/dev/null
else
  echo "  skip  two agents on different GPUs: this host offers one"
fi
# Ask for every GPU the host offers: none is left while $run-a holds one.
if out=$(printf '%s\n' "apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: $run-b}
spec: {class: $run, resources: {accelerators: {\"$class\": $count}}}" | "$basera" apply -f - 2>&1); then
  bad "an agent asking for all $count GPUs was created while one is held" "$out"
elif [[ "$out" == *accelerators_unavailable* || "$out" == *409* || "$out" == *free* ]]; then
  ok "refused while held: ${out%%$'\n'*}"
else
  bad "refused, but not as accelerators_unavailable" "$out"
fi

echo "== suspend keeps files only and frees the GPU; resume takes one again"
used() {
  "$basera" get runtimeclasses gvisor -o json \
    | python3 -c "import json,sys; s=json.load(sys.stdin)['status']; print(sum(c['used'] for c in s.get('accelerators', []) if c['class'] == '$class'))"
}
status() { "$basera" get agents "$1" -o json | python3 -c "import json,sys; print(json.load(sys.stdin)['status'].get('$2') or '')"; }
"$basera" exec "$run-a" -- sh -c 'echo kept > note' >/dev/null
"$basera" suspend "$run-a" >/dev/null
for _ in $(seq 100); do [[ $(status "$run-a" phase) == Suspended ]] && break; sleep 0.2; done
if [[ $(status "$run-a" phase) == Suspended && -z $(status "$run-a" snapshot) ]]; then ok "suspended with its files only"; else bad "suspended without a memory checkpoint" "$(status "$run-a" phase) $(status "$run-a" snapshot)"; fi
if [[ $(used) == 0 ]]; then ok "suspend freed the GPU"; else bad "suspend freed the GPU" "used: $(used)"; fi
"$basera" resume "$run-a" >/dev/null
if out=$("$basera" exec "$run-a" -- sh -c 'cat note && nvidia-smi -L' 2>&1) && [[ "$out" == kept*GPU* ]]; then ok "resumed: its files and a GPU"; else bad "resume" "$out"; fi
"$basera" rm "$run-a" >/dev/null
for _ in $(seq 50); do [[ $(used) == 0 ]] && break; sleep 0.2; done
agent "$run-b" "$count"
if out=$("$basera" exec "$run-b" -- nvidia-smi -L 2>&1) && [[ $(grep -c GPU <<<"$out") -eq "$count" ]]; then ok "deleted: all $count GPU(s) go to the next agent"; else bad "the next agent gets every GPU" "$out"; fi
"$basera" rm "$run-b" >/dev/null

if [[ -n "$torch_image" ]]; then
  echo "== PyTorch"
  agent "$run-torch" 1 "$torch_image"
  torch='import torch; a = torch.randn(1024, 1024, device="cuda"); same = torch.allclose((a @ a).cpu(), a.cpu() @ a.cpu(), rtol=1e-3, atol=1e-2); print("torch ok:" if same else "torch MISMATCH:", torch.cuda.get_device_name(0), "CUDA", torch.version.cuda)'
  if out=$("$basera" exec "$run-torch" -- python -c "$torch" 2>&1) && [[ "$out" == *"torch ok"* ]]; then ok "$out"; else bad "PyTorch matmul on the GPU" "$out"; fi
fi

echo "== $pass passed, $fail failed"
[[ "$fail" -eq 0 ]]
