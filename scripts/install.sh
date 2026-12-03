#!/bin/sh
# Install Basera on Linux:
#
#   curl -fsSL https://raw.githubusercontent.com/mayur-tolexo/basera/main/scripts/install.sh | sh
#
# It downloads the static binaries for this CPU, checks their SHA-256, and installs them to
# ~/.local/bin. Where Ubuntu's AppArmor restricts user namespaces it installs Basera's profile
# (with sudo), and where systemd runs user services it starts `basera up` as one, with a
# delegated cgroup so per-agent limits work. No step needs root except the AppArmor profile.
#
# Options:
#   --version vX.Y.Z   a specific release (default: the latest)
#   --prefix DIR       where binaries go (default: ~/.local/bin)
#   --from PATH        install from a local directory of binaries or a release tarball
#   --no-service       don't install or start the systemd user service
#   --no-apparmor      don't install the AppArmor profile
#   --gvisor           also install gVisor (runsc, checksum-verified) and run Basera as the
#                      system service basera-gvisor, as root: a tenant boundary, per-sandbox
#                      limits, and suspend that keeps memory. Needs sudo; binaries go to
#                      /usr/local/bin unless --prefix says otherwise.
#
# BASERA_DOWNLOAD_BASE overrides where release assets are downloaded from.
set -eu

repo="mayur-tolexo/basera"
version="latest"
prefix="${HOME}/.local/bin"
from=""
service=1
apparmor=1
gvisor=0
prefix_set=0

while [ $# -gt 0 ]; do
  case "$1" in
    --version) version="$2"; shift 2 ;;
    --prefix) prefix="$2"; prefix_set=1; shift 2 ;;
    --gvisor) gvisor=1; shift ;;
    --from) from="$2"; shift 2 ;;
    --no-service) service=0; shift ;;
    --no-apparmor) apparmor=0; shift ;;
    -h|--help) sed -n '2,/^set -eu/p' "$0" | sed '$d; s/^# \{0,1\}//'; exit 0 ;;
    *) echo "install.sh: unknown option $1" >&2; exit 2 ;;
  esac
done

say() { printf '  %s\n' "$*"; }
[ "$gvisor" -eq 1 ] && [ "$prefix_set" -eq 0 ] && prefix=/usr/local/bin
die() { printf 'install.sh: %s\n' "$*" >&2; exit 1; }
as_root() {
  if [ "$(id -u)" -eq 0 ]; then "$@"
  elif command -v sudo >/dev/null 2>&1; then sudo "$@"
  else return 1
  fi
}

[ "$(uname -s)" = "Linux" ] || die "Basera's sandboxes need Linux. On macOS or Windows, run the container image: see https://github.com/${repo}/blob/main/docs/INSTALL.md#container-image"
case "$(uname -m)" in
  x86_64|amd64) arch="x86_64" ;;
  aarch64|arm64) arch="aarch64" ;;
  *) die "no release for $(uname -m); build from source with cargo" ;;
esac

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# 1. Get the binaries.
if [ -n "$from" ] && [ -d "$from" ]; then
  src="$from"
else
  if [ -n "$from" ]; then
    tarball="$from"
  else
    name="basera-${arch}-unknown-linux-musl.tar.gz"
    if [ -n "${BASERA_DOWNLOAD_BASE:-}" ]; then
      base="$BASERA_DOWNLOAD_BASE"   # a mirror holding the release assets
    elif [ "$version" = "latest" ]; then
      base="https://github.com/${repo}/releases/latest/download"
    else
      base="https://github.com/${repo}/releases/download/${version}"
    fi
    say "downloading ${name} (${version})"
    command -v curl >/dev/null 2>&1 || die "curl is required"
    curl -fsSL -o "$work/$name" "$base/$name" || die "download failed: $base/$name"
    curl -fsSL -o "$work/$name.sha256" "$base/$name.sha256" || die "checksum download failed"
    (cd "$work" && sha256sum -c "$name.sha256" >/dev/null) || die "checksum mismatch for $name"
    say "checksum ok"
    tarball="$work/$name"
  fi
  tar -xzf "$tarball" -C "$work"
  src=$(dirname "$(find "$work" -name basera-exec -type f | head -n 1)")
  [ -n "$src" ] || die "no basera-exec in $tarball"
fi

# 2. Install them. basera-exec must sit next to baserad and basera: that's where they look.
# A system prefix (the gVisor service's /usr/local/bin) needs root.
put() { if [ -w "$prefix" ] || mkdir -p "$prefix" 2>/dev/null && [ -w "$prefix" ]; then "$@"; else as_root "$@"; fi; }
put mkdir -p "$prefix"
for b in basera baserad basera-exec; do
  [ -f "$src/$b" ] || die "missing $src/$b"
  put install -m 0755 "$src/$b" "$prefix/$b.new" && put mv -f "$prefix/$b.new" "$prefix/$b"
done
bindir=$(cd "$prefix" && pwd -P)
say "installed basera, baserad and basera-exec to $bindir"
share=$(dirname "$src")
[ -d "$src/dist" ] && share="$src"

# 3. AppArmor, where it restricts unprivileged user namespaces (Ubuntu 23.10 and later).
restricted=$(cat /proc/sys/kernel/apparmor_restrict_unprivileged_userns 2>/dev/null || echo 0)
if [ "$apparmor" -eq 1 ] && [ "$restricted" = "1" ]; then
  profile_src="$share/dist/apparmor/basera"
  [ -f "$profile_src" ] || profile_src="$(dirname "$0")/../dist/apparmor/basera"
  if [ -f "$profile_src" ] && command -v apparmor_parser >/dev/null 2>&1; then
    sed "s|@BINDIR@|$bindir|g" "$profile_src" >"$work/basera.apparmor"
    if as_root install -m 0644 "$work/basera.apparmor" /etc/apparmor.d/basera && as_root apparmor_parser -r /etc/apparmor.d/basera; then
      say "AppArmor profile installed for $bindir (lets Basera create user namespaces)"
    else
      say "could not install the AppArmor profile (needs sudo); see https://github.com/${repo}/blob/main/docs/INSTALL.md#linux"
    fi
  else
    say "AppArmor restricts user namespaces here and the profile could not be installed"
  fi
fi

# 4. gVisor: runsc, then a root system service in place of the user service.
started=0
if [ "$gvisor" -eq 1 ]; then
  as_root true || die "--gvisor needs root or sudo"
  # The release the container image pins (Dockerfile GVISOR_RELEASE): checkpoints restore only
  # under a compatible runsc.
  url="https://storage.googleapis.com/gvisor/releases/release/${BASERA_GVISOR_RELEASE:-20261123.2}/$(uname -m)"
  # gVisor ships runsc only inside its release tarball.
  command -v zstd >/dev/null 2>&1 || die "--gvisor needs zstd to unpack gVisor (apt install zstd)"
  curl -fsSL -o "$work/gvisor.tar.zstd" "$url/gvisor.tar.zstd" || die "could not download gVisor"
  curl -fsSL -o "$work/gvisor.tar.zstd.sha512" "$url/gvisor.tar.zstd.sha512" || die "could not download gVisor's checksum"
  (cd "$work" && sha512sum -c gvisor.tar.zstd.sha512 >/dev/null) || die "gVisor checksum mismatch"
  mkdir -p "$work/gvisor" && zstd -dc "$work/gvisor.tar.zstd" | tar -xf - -C "$work/gvisor" || die "could not unpack gVisor"
  runsc_bin=$(find "$work/gvisor" -type f -name runsc | head -n 1)
  [ -n "$runsc_bin" ] || die "the gVisor release has no runsc"
  as_root install -m 0755 "$runsc_bin" /usr/local/bin/runsc
  say "installed gVisor $(/usr/local/bin/runsc --version 2>/dev/null | head -1)"
  if [ "$service" -eq 1 ] && command -v systemctl >/dev/null 2>&1; then
    unit_src="$share/dist/systemd/basera-gvisor.service"
    [ -f "$unit_src" ] || unit_src="$(dirname "$0")/../dist/systemd/basera-gvisor.service"
    sed "s|@BINDIR@|$bindir|g" "$unit_src" >"$work/basera-gvisor.service"
    as_root install -m 0644 "$work/basera-gvisor.service" /etc/systemd/system/basera-gvisor.service
    as_root systemctl daemon-reload
    if as_root systemctl enable --now basera-gvisor.service >/dev/null 2>&1; then
      started=1
      say "started the basera-gvisor system service (systemctl status basera-gvisor)"
      say "the CLI talks to it as root: sudo basera exec demo -- uname -a"
    fi
  fi
  service=0
fi

# 5. systemd user service, so the daemon runs in the background with a delegated cgroup.
if [ "$service" -eq 1 ] && command -v systemctl >/dev/null 2>&1 && systemctl --user show-environment >/dev/null 2>&1; then
  unit_src="$share/dist/systemd/basera.service"
  [ -f "$unit_src" ] || unit_src="$(dirname "$0")/../dist/systemd/basera.service"
  if [ -f "$unit_src" ]; then
    unit_dir="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"
    mkdir -p "$unit_dir"
    sed "s|@BINDIR@|$bindir|g" "$unit_src" >"$unit_dir/basera.service"
    systemctl --user daemon-reload
    if systemctl --user enable --now basera.service >/dev/null 2>&1; then
      started=1
      say "started the basera user service (systemctl --user status basera)"
      # Keeps the service running when you log out.
      loginctl enable-linger "$(id -un)" >/dev/null 2>&1 || true
    fi
  fi
fi

echo
"$bindir/basera" doctor | sed 's/^/  /'
echo
case ":$PATH:" in *":$bindir:"*) ;; *) say "add $bindir to your PATH:  export PATH=\"$bindir:\$PATH\"" ;; esac
[ "$started" -eq 1 ] || say "start the daemon:   basera up"
say "then try:           basera exec demo -- sh -c 'echo hello from \$(hostname)'"
say "and for Claude:     claude mcp add basera -- basera mcp --agent my-project"
