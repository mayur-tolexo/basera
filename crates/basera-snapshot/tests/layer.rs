#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used)]
//! An overlay upper layer survives a snapshot: owners, deletions of lower files (whiteouts) and
//! directories that hide the lower ones (opaque). Needs root, as the daemon running gVisor is.

use std::ffi::CString;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::Path;

fn root() -> bool {
    // SAFETY: geteuid has no preconditions.
    unsafe { libc::geteuid() == 0 }
}

/// False where device nodes can't be made (inside gVisor, or an overlay root).
fn mknod_whiteout(p: &Path) -> bool {
    let c = CString::new(p.as_os_str().as_encoded_bytes()).unwrap();
    // SAFETY: c is a valid path; a 0/0 character device is an overlay whiteout.
    unsafe { libc::mknod(c.as_ptr(), libc::S_IFCHR, 0) == 0 }
}

fn xattr(p: &Path, name: &str) -> Option<Vec<u8>> {
    let c = CString::new(p.as_os_str().as_encoded_bytes()).unwrap();
    let n = CString::new(name).unwrap();
    let mut buf = [0u8; 16];
    // SAFETY: valid strings and buffer.
    let r = unsafe { libc::lgetxattr(c.as_ptr(), n.as_ptr(), buf.as_mut_ptr().cast(), buf.len()) };
    (r >= 0).then(|| buf[..r as usize].to_vec())
}

fn set_opaque(p: &Path) {
    let c = CString::new(p.as_os_str().as_encoded_bytes()).unwrap();
    let n = CString::new("trusted.overlay.opaque").unwrap();
    // SAFETY: valid strings and value.
    assert_eq!(
        unsafe { libc::lsetxattr(c.as_ptr(), n.as_ptr(), b"y".as_ptr().cast(), 1, 0) },
        0
    );
}

#[test]
fn an_upper_layer_keeps_owners_whiteouts_and_opaque_dirs() {
    if !root() {
        return eprintln!("SKIP: needs root");
    }
    let src = tempfile::tempdir().unwrap();
    let up = src.path().join("upper");
    std::fs::create_dir_all(up.join("usr/bin")).unwrap();
    std::fs::create_dir_all(up.join("etc/apt")).unwrap();
    std::fs::create_dir_all(up.join("var/lib/pg")).unwrap();
    std::fs::write(up.join("usr/bin/tool"), "#!/bin/sh\necho hi\n").unwrap();
    std::fs::set_permissions(
        up.join("usr/bin/tool"),
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    std::os::unix::fs::lchown(up.join("var/lib/pg"), Some(70), Some(70)).unwrap();
    if !mknod_whiteout(&up.join("usr/bin/removed")) {
        return eprintln!("SKIP: this host can't make the device node a whiteout is");
    }
    set_opaque(&up.join("etc/apt"));
    let ws = src.path().join("workspace");
    std::fs::create_dir_all(&ws).unwrap();
    std::fs::write(ws.join(".wh.notes"), "a workspace file, not a whiteout").unwrap();

    let keys = basera_snapshot::Keyring {
        current: Some(basera_snapshot::Key::from_file_contents(&[7; 32]).unwrap()),
        ..Default::default()
    };
    for seal in [None, Some((&keys, "acme/uid-1"))] {
        let tar = src.path().join("s.tar");
        basera_snapshot::pack_sealed(&[("workspace", &ws), ("upper", &up)], &tar, seal).unwrap();
        let dst = tempfile::tempdir().unwrap();
        basera_snapshot::unpack_sealed(&tar, dst.path(), seal).unwrap();
        check(dst.path());
    }
}

fn check(dst: &Path) {
    let got = dst.join("upper");
    assert_eq!(
        std::fs::read_to_string(got.join("usr/bin/tool")).unwrap(),
        "#!/bin/sh\necho hi\n"
    );
    assert_eq!(
        std::fs::metadata(got.join("usr/bin/tool")).unwrap().mode() & 0o777,
        0o755
    );
    let pg = std::fs::metadata(got.join("var/lib/pg")).unwrap();
    assert_eq!((pg.uid(), pg.gid()), (70, 70), "owners kept");
    let wh = std::fs::symlink_metadata(got.join("usr/bin/removed")).unwrap();
    assert!(
        std::os::unix::fs::FileTypeExt::is_char_device(&wh.file_type()) && wh.rdev() == 0,
        "the whiteout is back"
    );
    assert_eq!(
        xattr(&got.join("etc/apt"), "trusted.overlay.opaque").as_deref(),
        Some(&b"y"[..])
    );
    assert!(!got.join("etc/apt/.wh..wh..opq").exists());
    assert_eq!(
        std::fs::read_to_string(dst.join("workspace/.wh.notes")).unwrap(),
        "a workspace file, not a whiteout",
        "markers mean something only in the upper layer"
    );
}
