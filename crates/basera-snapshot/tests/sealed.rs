#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::expect_used)]
//! Encrypted snapshots (RFC-0008): what packs sealed unpacks only whole, under a key it was
//! written with, as the agent it was written for.

use basera_snapshot::{Key, Keyring, pack, pack_sealed, read_file_sealed, unpack, unpack_sealed};
use std::io::Read;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};

const ME: &str = "acme/uid-1";

fn key(byte: u8) -> Key {
    Key::from_file_contents(&[byte; 32]).unwrap()
}

fn ring(byte: u8) -> Keyring {
    Keyring {
        current: Some(key(byte)),
        ..Default::default()
    }
}

fn write(p: &Path, data: &[u8]) {
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(p, data).unwrap();
}

/// A workspace with a file, a mode, an inner symlink and an empty directory, plus a record.
fn source() -> (tempfile::TempDir, PathBuf, PathBuf) {
    let src = tempfile::tempdir().unwrap();
    let ws = src.path().join("ws");
    write(&ws.join("a/b.txt"), b"hello");
    std::fs::set_permissions(ws.join("a/b.txt"), std::fs::Permissions::from_mode(0o750)).unwrap();
    symlink("b.txt", ws.join("a/link")).unwrap();
    std::fs::create_dir_all(ws.join("empty")).unwrap();
    // Enough to span several segments.
    write(&ws.join("big.bin"), &pattern(300_000));
    let rec = src.path().join("rec");
    write(&rec.join("manifest.json"), b"{\"v\":2}");
    (src, ws, rec)
}

fn pattern(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i % 251) as u8).collect()
}

fn sealed_tar(keys: &Keyring, bound_to: &str) -> (tempfile::TempDir, PathBuf) {
    let (src, ws, rec) = source();
    let out = src.path().join("snap.tar");
    pack_sealed(
        &[("basera", &rec), ("workspace", &ws)],
        &out,
        Some((keys, bound_to)),
    )
    .unwrap();
    (src, out)
}

fn err_text(e: basera_snapshot::SnapshotError) -> String {
    e.to_string()
}

#[test]
fn a_sealed_snapshot_round_trips_and_holds_nothing_in_the_clear() {
    let keys = ring(7);
    let (_src, out) = sealed_tar(&keys, ME);
    let raw = std::fs::read(&out).unwrap();
    assert_eq!(&raw[..4], b"BSN1");
    assert!(!raw.windows(5).any(|w| w == b"hello"), "no plaintext");
    assert!(!raw.windows(8).any(|w| w == b"manifest"), "no names");

    let dst = tempfile::tempdir().unwrap();
    unpack_sealed(&out, dst.path(), Some((&keys, ME))).unwrap();
    let ws = dst.path().join("workspace");
    assert_eq!(std::fs::read(ws.join("a/b.txt")).unwrap(), b"hello");
    assert_eq!(
        std::fs::metadata(ws.join("a/b.txt"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o750
    );
    assert_eq!(
        std::fs::read_link(ws.join("a/link")).unwrap(),
        Path::new("b.txt")
    );
    assert!(ws.join("empty").is_dir());
    assert_eq!(std::fs::read(ws.join("big.bin")).unwrap(), pattern(300_000));
    let mut leftovers = std::fs::read_dir(out.parent().unwrap())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.ends_with(".plain"))
        .peekable();
    assert!(leftovers.peek().is_none(), "the plaintext tar is removed");
}

#[test]
fn another_key_or_another_agent_is_refused() {
    let (_src, out) = sealed_tar(&ring(7), ME);
    let dst = tempfile::tempdir().unwrap();
    let e = err_text(unpack_sealed(&out, dst.path(), Some((&ring(8), ME))).unwrap_err());
    assert!(e.contains("a key this daemon doesn't have"), "{e}");
    let e = err_text(unpack_sealed(&out, dst.path(), Some((&ring(7), "acme/uid-2"))).unwrap_err());
    assert!(e.contains("not this agent's snapshot"), "{e}");
    assert_eq!(std::fs::read_dir(dst.path()).unwrap().count(), 0);
}

#[test]
fn a_flipped_byte_or_a_truncation_fails_and_touches_nothing() {
    let keys = ring(7);
    let (_src, out) = sealed_tar(&keys, ME);
    let good = std::fs::read(&out).unwrap();

    let mut bad = good.clone();
    let mid = bad.len() / 2;
    bad[mid] ^= 1;
    std::fs::write(&out, &bad).unwrap();
    let dst = tempfile::tempdir().unwrap();
    let e = err_text(unpack_sealed(&out, dst.path(), Some((&keys, ME))).unwrap_err());
    assert!(e.contains("snapshot damaged at segment"), "{e}");
    assert_eq!(
        std::fs::read_dir(dst.path()).unwrap().count(),
        0,
        "nothing unpacked"
    );

    // Cut at a segment boundary: every segment left is intact, but the last one is missing.
    let header = 4 + 8 + 12 + 48 + 7;
    let segment = 64 * 1024 + 16;
    assert!(good.len() > header + 2 * segment);
    std::fs::write(&out, &good[..header + segment]).unwrap();
    let e = err_text(unpack_sealed(&out, dst.path(), Some((&keys, ME))).unwrap_err());
    assert!(e.contains("snapshot truncated"), "{e}");
    std::fs::write(&out, &good[..header]).unwrap();
    let e = err_text(unpack_sealed(&out, dst.path(), Some((&keys, ME))).unwrap_err());
    assert!(e.contains("snapshot truncated"), "{e}");
    // Cut mid-segment: refused all the same.
    std::fs::write(&out, &good[..good.len() - 100]).unwrap();
    assert!(unpack_sealed(&out, dst.path(), Some((&keys, ME))).is_err());
    assert_eq!(std::fs::read_dir(dst.path()).unwrap().count(), 0);
}

#[test]
fn plaintext_snapshots_unpack_unless_encryption_is_required() {
    let (src, ws, rec) = source();
    let out = src.path().join("plain.tar");
    pack(&[("basera", &rec), ("workspace", &ws)], &out).unwrap();
    let keys = ring(7);
    let dst = tempfile::tempdir().unwrap();
    unpack_sealed(&out, dst.path(), Some((&keys, ME))).unwrap();
    assert_eq!(
        std::fs::read(dst.path().join("workspace/a/b.txt")).unwrap(),
        b"hello"
    );
    let strict = Keyring {
        require_encryption: true,
        ..ring(7)
    };
    let dst = tempfile::tempdir().unwrap();
    let e = err_text(unpack_sealed(&out, dst.path(), Some((&strict, ME))).unwrap_err());
    assert!(e.contains("require_encryption"), "{e}");
    assert!(read_file_sealed(&out, "basera/manifest.json", 1024, Some((&strict, ME))).is_err());
}

#[test]
fn an_encrypted_snapshot_without_a_key_names_the_setting() {
    let (_src, out) = sealed_tar(&ring(7), ME);
    let dst = tempfile::tempdir().unwrap();
    let e = err_text(unpack(&out, dst.path()).unwrap_err());
    assert!(e.contains("set [snapshots] secret_key_file"), "{e}");
    let e = err_text(basera_snapshot::read_file(&out, "basera/manifest.json", 1024).unwrap_err());
    assert!(e.contains("set [snapshots] secret_key_file"), "{e}");
}

#[test]
fn a_previous_key_still_decrypts() {
    let (_src, out) = sealed_tar(&ring(7), ME);
    let rotated = Keyring {
        current: Some(key(9)),
        previous: vec![key(8), key(7)],
        require_encryption: true,
    };
    let dst = tempfile::tempdir().unwrap();
    unpack_sealed(&out, dst.path(), Some((&rotated, ME))).unwrap();
    assert_eq!(
        std::fs::read(dst.path().join("workspace/a/b.txt")).unwrap(),
        b"hello"
    );
}

#[test]
fn a_keyring_without_a_current_key_packs_plaintext() {
    let (src, ws, _) = source();
    let out = src.path().join("snap.tar");
    let decrypt_only = Keyring {
        previous: vec![key(7)],
        ..Default::default()
    };
    pack_sealed(&[("workspace", &ws)], &out, Some((&decrypt_only, ME))).unwrap();
    assert_ne!(&std::fs::read(&out).unwrap()[..4], b"BSN1");
    let dst = tempfile::tempdir().unwrap();
    unpack(&out, dst.path()).unwrap();
}

#[test]
fn the_record_reads_out_of_a_sealed_snapshot() {
    let keys = ring(7);
    let (_src, out) = sealed_tar(&keys, ME);
    let got = read_file_sealed(&out, "basera/manifest.json", 1024, Some((&keys, ME))).unwrap();
    assert_eq!(got.as_deref(), Some(&b"{\"v\":2}"[..]));
    assert!(
        read_file_sealed(&out, "basera/missing", 1024, Some((&keys, ME)))
            .unwrap()
            .is_none()
    );
    assert!(read_file_sealed(&out, "basera/manifest.json", 1024, Some((&keys, "x/y"))).is_err());
}

#[test]
fn the_record_reads_without_decrypting_the_rest() {
    let keys = ring(7);
    let (_src, out) = sealed_tar(&keys, ME);
    // Damage the last segment: the record is in the first, so it still reads.
    let mut raw = std::fs::read(&out).unwrap();
    let n = raw.len();
    raw[n - 5] ^= 1;
    std::fs::write(&out, &raw).unwrap();
    let got = read_file_sealed(&out, "basera/manifest.json", 1024, Some((&keys, ME))).unwrap();
    assert_eq!(got.as_deref(), Some(&b"{\"v\":2}"[..]));
}

#[test]
fn empty_and_whole_segment_payloads_round_trip() {
    use basera_snapshot::seal::{SEGMENT, SealWriter, open};
    for len in [0, 1, SEGMENT - 1, SEGMENT, SEGMENT + 1, 3 * SEGMENT] {
        let data = pattern(len);
        let mut w = SealWriter::new(Vec::new(), &key(7), ME).unwrap();
        // Odd write sizes, as a tar builder makes them.
        for chunk in data.chunks(1000) {
            std::io::Write::write_all(&mut w, chunk).unwrap();
        }
        let sealed = w.finish().unwrap();
        let mut got = Vec::new();
        open(&sealed[..], Some(&ring(7)), ME)
            .unwrap()
            .read_to_end(&mut got)
            .unwrap();
        assert_eq!(got.len(), len, "length {len}");
        assert_eq!(got, data, "length {len}");
    }
}

/// Measures sealing and opening 256 MiB in memory; run with
/// `cargo test --release -p basera-snapshot --test sealed -- --ignored --nocapture`.
#[test]
#[ignore]
fn throughput() {
    use basera_snapshot::seal::{SealWriter, open};
    let data = pattern(256 << 20);
    let started = std::time::Instant::now();
    let mut w = SealWriter::new(Vec::with_capacity(data.len() + (1 << 20)), &key(7), ME).unwrap();
    std::io::Write::write_all(&mut w, &data).unwrap();
    let sealed = w.finish().unwrap();
    let seal = started.elapsed();
    let started = std::time::Instant::now();
    let mut got = Vec::with_capacity(data.len());
    open(&sealed[..], Some(&ring(7)), ME)
        .unwrap()
        .read_to_end(&mut got)
        .unwrap();
    let open_t = started.elapsed();
    assert_eq!(got.len(), data.len());
    let mb = data.len() as f64 / 1e6;
    println!(
        "seal {:.0} MB/s, open {:.0} MB/s (256 MiB)",
        mb / seal.as_secs_f64(),
        mb / open_t.as_secs_f64()
    );
}
