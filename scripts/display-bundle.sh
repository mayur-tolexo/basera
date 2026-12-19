#!/usr/bin/env bash
# Builds the display bundle from a root filesystem with tigervnc-standalone-server,
# x11-xkb-utils, xkb-data and dash installed, and, for reading the screen's text,
# tesseract-ocr and tesseract-ocr-eng when they are. Libraries are resolved by that root's own loader
# and must come from that root, so none is taken from the host by mistake.
#   scripts/display-bundle.sh <root> <basera-display> <out-dir>
# Writes <out-dir>/<id>/ and <out-dir>/current (the id). The id hashes the contents, so the same
# inputs give the same id.
set -euo pipefail
export LC_ALL=C

if [[ $# -ne 3 ]]; then
  echo "usage: $0 <root> <basera-display> <out-dir>" >&2
  exit 2
fi
root=$(cd "$1" && pwd -P)
root=${root%/}
ctl=$2
out=$3

loaders=("$root"/usr/lib/*-linux-gnu/ld-linux-*.so.[0-9])
if [[ ${#loaders[@]} -ne 1 || ! -x ${loaders[0]} ]]; then
  echo "want one loader in $root/usr/lib/*-linux-gnu, found: ${loaders[*]}" >&2
  exit 1
fi
loader=${loaders[0]}
libdir=$(dirname "$loader")

mkdir -p "$out"
stage=$(mktemp -d "$out/.stage.XXXXXX")
trap 'if [[ -d $stage ]]; then rm -r -- "$stage"; fi' EXIT

# put <path in the root>: copies it, symlinks resolved, to the same path in the bundle.
put() {
  mkdir -p "$stage$(dirname "$1")"
  cp -L "$root$1" "$stage$1"
}

declare -A libs=()
interp=
bins=(/usr/bin/Xtigervnc /usr/bin/xkbcomp /usr/bin/dash)
eng=$(find "$root/usr/share/tesseract-ocr" -path '*/tessdata/eng.traineddata' 2>/dev/null | head -1 || true)
if [[ -x $root/usr/bin/tesseract && -n $eng ]]; then
  bins+=(/usr/bin/tesseract)
fi
for bin in "${bins[@]}"; do
  put "$bin"
  listing=$("$loader" --library-path "$libdir" --list "$root$bin")
  while read -r name arrow path _; do
    [[ $arrow == "=>" ]] || continue
    if [[ $path == not ]]; then
      echo "$bin: $name not found in $root" >&2
      exit 1
    fi
    if [[ $path != "$root"/* ]]; then
      echo "$bin: $name resolved outside $root, to $path" >&2
      exit 1
    fi
    libs[${path#"$root"}]=1
    if [[ $name == /* ]]; then interp=$name; fi
  done <<<"$listing"
done
for lib in "${!libs[@]}"; do put "$lib"; done

# The path binaries name their loader by (/lib/ld-linux-aarch64.so.1,
# /lib64/ld-linux-x86-64.so.2), through merged-/usr links as on Debian.
if [[ -z $interp ]]; then
  echo "no loader in $loader --list output" >&2
  exit 1
fi
idir=$(dirname "$interp")
ln -s "usr$idir" "$stage$idir"
mkdir -p "$stage/usr$idir"
ln -sf "$(realpath -m --relative-to="/usr$idir" "${loader#"$root"}")" "$stage/usr$interp"
[[ -e $stage/bin ]] || ln -s usr/bin "$stage/bin"
ln -s dash "$stage/usr/bin/sh"

if [[ " ${bins[*]} " == *" /usr/bin/tesseract "* ]]; then
  mkdir -p "$stage/usr/share/tessdata"
  cp "$eng" "$stage/usr/share/tessdata/"
fi

mkdir -p "$stage/usr/share/X11"
cp -a "$root/usr/share/X11/xkb" "$stage/usr/share/X11/"
if [[ -f $root/usr/share/X11/XErrorDB ]]; then put /usr/share/X11/XErrorDB; fi
cp "$ctl" "$stage/basera-display"
mkdir "$stage/proc" "$stage/dev" "$stage/tmp"

find "$stage" -type d -exec chmod 0755 {} +
find "$stage" -type f -perm /111 -exec chmod 0755 {} +
find "$stage" -type f ! -perm /111 -exec chmod 0644 {} +
find "$stage" -exec touch -h -d @0 {} +

id=$(cd "$stage" && find . -mindepth 1 | sort | while IFS= read -r p; do
  if [[ -L $p ]]; then
    printf '%s l %s\n' "$p" "$(readlink "$p")"
  elif [[ -d $p ]]; then
    printf '%s d %s\n' "$p" "$(stat -c %a "$p")"
  else
    printf '%s f %s %s\n' "$p" "$(stat -c %a "$p")" "$(sha256sum <"$p" | cut -c1-64)"
  fi
done | sha256sum | cut -c1-16)

if [[ -e $out/$id ]]; then
  rm -r -- "$stage"
else
  mv "$stage" "$out/$id"
fi
echo "$id" >"$out/current.tmp" && mv "$out/current.tmp" "$out/current"
echo "$id $(du -sh "$out/$id" | cut -f1)"
