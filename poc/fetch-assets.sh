#!/usr/bin/env bash
# Downloads the third-party binaries the PoC measures. Kept out of git.
set -euo pipefail
A="$(cd "$(dirname "$0")" && pwd)/wasm-tier0/assets"
mkdir -p "$A"
curl -sSL -o "$A/py.zip" https://github.com/brettcannon/cpython-wasi-build/releases/download/v3.15.2/python-3.15.2-wasi_sdk-33.zip
unzip -q -o "$A/py.zip" -d "$A/python" && rm "$A/py.zip"
curl -sSL -o "$A/py3.tar.xz" https://github.com/brettcannon/cpython-wasi-build/releases/download/v3.16.0a2/python-3.16.0a2-wasm32-wasip3.tar.xz
mkdir -p "$A/python-p3" && tar xf "$A/py3.tar.xz" -C "$A/python-p3" && rm "$A/py3.tar.xz"
curl -sSL -o "$A/wt.tar.xz" "https://github.com/bytecodealliance/wasmtime/releases/download/v51.0.0/wasmtime-v51.0.0-$(uname -m | sed 's/arm64/aarch64/')-$(uname -s | tr '[:upper:]' '[:lower:]' | sed 's/darwin/macos/').tar.xz"
tar xf "$A/wt.tar.xz" -C "$A" && rm "$A/wt.tar.xz"
