use crate::SnapshotError;
use crate::seal::{Keyring, SealWriter};
use cap_fs_ext::{DirExt, FollowSymlinks, OpenOptionsFollowExt};
use cap_std::fs::{Dir, OpenOptions};
use std::fs::File;
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};

/// The part holding an overlay upper layer: owners are kept, and the layer's deletions and
/// opaque directories are stored as OCI layers store them (`.wh.<name>`, `.wh..wh..opq`).
pub const LAYER: &str = "upper";
const WHITEOUT: &str = ".wh.";
const OPAQUE: &str = ".wh..wh..opq";

/// Writes `parts` into a tar at `out`, each under its own top-level name. The directories are
/// tenant-controlled and may change while this runs, so every level is opened relative to its
/// parent without following symlinks; links are stored as links. Returns the tar's size.
pub fn pack(parts: &[(&str, &Path)], out: &Path) -> Result<u64, SnapshotError> {
    pack_sealed(parts, out, None)
}

/// [`pack`], encrypted for agent `bound_to` (`<tenant>/<uid>`) when the keyring has a current
/// key: the tar is sealed as it is written, so no plaintext copy reaches the disk.
pub fn pack_sealed(
    parts: &[(&str, &Path)],
    out: &Path,
    seal: Option<(&Keyring, &str)>,
) -> Result<u64, SnapshotError> {
    pack_with(parts, out, seal, false)
}

/// [`pack_sealed`] for trees that are being written while they are read: a file that shrinks
/// while it is read fails the pack, rather than being stored padded with zeros.
pub fn pack_sealed_live(
    parts: &[(&str, &Path)],
    out: &Path,
    seal: Option<(&Keyring, &str)>,
) -> Result<u64, SnapshotError> {
    pack_with(parts, out, seal, true)
}

fn pack_with(
    parts: &[(&str, &Path)],
    out: &Path,
    seal: Option<(&Keyring, &str)>,
    strict: bool,
) -> Result<u64, SnapshotError> {
    let f = File::create(out)?;
    let f = match seal.and_then(|(k, b)| Some((k.current.as_ref()?, b))) {
        Some((key, bound_to)) => {
            build(SealWriter::new(f, key, bound_to)?, parts, strict)?.finish()?
        }
        None => build(f, parts, strict)?,
    };
    f.sync_all()?;
    Ok(std::fs::metadata(out)?.len())
}

fn build<W: Write>(w: W, parts: &[(&str, &Path)], strict: bool) -> Result<W, SnapshotError> {
    let mut b = tar::Builder::new(w);
    for (name, dir) in parts {
        let Some(d) = open_part(dir)? else { continue };
        append_dir(&mut b, &d, Path::new(name), *name == LAYER, strict)?;
    }
    Ok(b.into_inner()?)
}

/// Opens `dir` through its parent, refusing a symlink; `None` when it doesn't exist.
fn open_part(dir: &Path) -> Result<Option<Dir>, SnapshotError> {
    let (Some(parent), Some(leaf)) = (dir.parent(), dir.file_name()) else {
        return Err(SnapshotError::Refused(format!(
            "{} has no parent",
            dir.display()
        )));
    };
    let parent = match Dir::open_ambient_dir(parent, cap_std::ambient_authority()) {
        Ok(p) => p,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    match parent.symlink_metadata(leaf) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
        Ok(m) if !m.is_dir() => {
            return Err(SnapshotError::Refused(format!(
                "{} is not a directory",
                dir.display()
            )));
        }
        Ok(_) => {}
    }
    Ok(Some(parent.open_dir_nofollow(leaf)?))
}

/// A file's permission bits; hosts without them get `fallback`.
#[cfg(unix)]
fn mode_of(m: &cap_std::fs::Metadata, _fallback: u32) -> u32 {
    use cap_fs_ext::OsMetadataExt;
    m.mode()
}

#[cfg(not(unix))]
fn mode_of(_: &cap_std::fs::Metadata, fallback: u32) -> u32 {
    fallback
}

fn header(kind: tar::EntryType, mode: u32, size: u64) -> tar::Header {
    let mut h = tar::Header::new_gnu();
    h.set_entry_type(kind);
    h.set_mode(mode & 0o7777);
    h.set_size(size);
    h.set_mtime(0);
    h
}

/// `h` with `m`'s owner, for the layer part.
#[cfg(unix)]
fn owned(mut h: tar::Header, m: &cap_std::fs::Metadata, layer: bool) -> tar::Header {
    use cap_fs_ext::OsMetadataExt;
    if layer {
        h.set_uid(m.uid().into());
        h.set_gid(m.gid().into());
    }
    h
}

#[cfg(not(unix))]
fn owned(h: tar::Header, _: &cap_std::fs::Metadata, _: bool) -> tar::Header {
    h
}

fn empty_marker<W: Write>(b: &mut tar::Builder<W>, path: &Path) -> Result<(), SnapshotError> {
    b.append_data(
        &mut header(tar::EntryType::Regular, 0o644, 0),
        path,
        std::io::empty(),
    )?;
    Ok(())
}

fn append_dir<W: Write>(
    b: &mut tar::Builder<W>,
    d: &Dir,
    at: &Path,
    layer: bool,
    strict: bool,
) -> Result<(), SnapshotError> {
    let meta = d.dir_metadata()?;
    let mode = mode_of(&meta, 0o755);
    b.append_data(
        &mut owned(header(tar::EntryType::Directory, mode, 0), &meta, layer),
        at,
        std::io::empty(),
    )?;
    if layer && overlay::is_opaque(d) {
        empty_marker(b, &at.join(OPAQUE))?;
    }
    for entry in d.entries()? {
        let e = entry?;
        let name = e.file_name();
        let path = at.join(&name);
        // The entry's own type: a symlink is never resolved.
        let ft = e.file_type()?;
        if ft.is_dir() {
            match d.open_dir_nofollow(&name) {
                Ok(sub) => append_dir(b, &sub, &path, layer, strict)?,
                // Swapped for a link or removed since it was listed: leave it out.
                Err(_) => continue,
            }
        } else if ft.is_file() {
            let mut opts = OpenOptions::new();
            opts.read(true).follow(FollowSymlinks::No);
            let Ok(f) = d.open_with(&name, &opts) else {
                continue;
            };
            let m = f.metadata()?;
            if !m.is_file() {
                continue;
            }
            let size = m.len();
            let mut h = owned(
                header(tar::EntryType::Regular, mode_of(&m, 0o644), size),
                &m,
                layer,
            );
            b.append_data(&mut h, &path, Exact::new(f.into_std(), size, strict))?;
        } else if ft.is_symlink() {
            let Ok(target) = d.read_link_contents(&name) else {
                continue;
            };
            let m = d.symlink_metadata(&name)?;
            let mut h = owned(header(tar::EntryType::Symlink, 0o777, 0), &m, layer);
            b.append_link(&mut h, &path, &target)?;
        } else if layer
            && let Ok(m) = d.symlink_metadata(&name)
            && overlay::is_whiteout(&m)
        {
            let mut marker = std::ffi::OsString::from(WHITEOUT);
            marker.push(&name);
            empty_marker(b, &at.join(marker))?;
        }
        // Sockets, fifos and other devices are never part of a snapshot.
    }
    Ok(())
}

/// Exactly `size` bytes of a file that may shrink or grow while it is read: a short file is
/// padded with zeros, so the tar stays well-formed, or with `strict` is an error.
struct Exact {
    inner: std::io::Take<File>,
    left: u64,
    strict: bool,
}

impl Exact {
    fn new(f: File, size: u64, strict: bool) -> Self {
        Self {
            inner: f.take(size),
            left: size,
            strict,
        }
    }
}

impl Read for Exact {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.left == 0 {
            return Ok(0);
        }
        let n = match self.inner.read(buf)? {
            0 if self.strict => {
                return Err(std::io::Error::other("a file shrank while it was read"));
            }
            0 => {
                let n = buf.len().min(self.left as usize);
                buf[..n].fill(0);
                n
            }
            n => n,
        };
        self.left -= n as u64;
        Ok(n)
    }
}

/// The relative path of an entry, refusing anything that could leave the target.
fn safe_relative(p: &Path) -> Result<PathBuf, SnapshotError> {
    let mut out = PathBuf::new();
    for c in p.components() {
        match c {
            Component::Normal(s) => out.push(s),
            Component::CurDir => {}
            _ => {
                return Err(SnapshotError::Refused(format!(
                    "entry {} leaves the target",
                    p.display()
                )));
            }
        }
    }
    if out.as_os_str().is_empty() {
        return Err(SnapshotError::Refused("an entry with an empty name".into()));
    }
    Ok(out)
}

/// Every existing ancestor of `path` below `target` must be a real directory, never a symlink,
/// so nothing is written through a link.
fn no_links_on_the_way(target: &Path, rel: &Path) -> Result<(), SnapshotError> {
    let mut cur = target.to_path_buf();
    let parents: Vec<_> = rel
        .parent()
        .map(|p| p.components().collect())
        .unwrap_or_default();
    for c in parents {
        cur.push(c);
        match std::fs::symlink_metadata(&cur) {
            Ok(m) if m.file_type().is_symlink() => {
                return Err(SnapshotError::Refused(format!(
                    "{} goes through a symlink",
                    rel.display()
                )));
            }
            Ok(m) if !m.is_dir() => {
                return Err(SnapshotError::Refused(format!(
                    "{} is not under a directory",
                    rel.display()
                )));
            }
            _ => {}
        }
    }
    Ok(())
}

/// Unpacks a tar written by `pack` into `target`. Only directories, regular files and symlinks
/// are accepted; nothing is written outside `target` or through a symlink.
pub fn unpack(tar_path: &Path, target: &Path) -> Result<(), SnapshotError> {
    unpack_sealed(tar_path, target, None)
}

/// [`unpack`] of a snapshot that may be encrypted, opened as agent `bound_to`. An encrypted one
/// is decrypted and checked whole into `<tar>.plain` first, so a damaged snapshot fails before
/// `target` is touched; that costs one more plaintext copy on disk while it unpacks.
pub fn unpack_sealed(
    tar_path: &Path,
    target: &Path,
    open: Option<(&Keyring, &str)>,
) -> Result<(), SnapshotError> {
    let (keys, bound_to) = open.unzip();
    let opened = crate::seal::open(File::open(tar_path)?, keys, bound_to.unwrap_or_default())?;
    if !opened.is_sealed() {
        return unpack_from(opened, target);
    }
    // The decrypted copy has no name: removed as soon as it is made, so a crash can't leave it
    // behind and no one else can open it.
    let mut path = tar_path.as_os_str().to_owned();
    path.push(".plain");
    let path = PathBuf::from(path);
    let _ = std::fs::remove_file(&path);
    let mut o = std::fs::OpenOptions::new();
    o.read(true).write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut o, 0o600);
    let mut f = o.open(&path)?;
    let _ = std::fs::remove_file(&path);
    let mut opened = opened;
    std::io::copy(&mut opened, &mut f)?;
    std::io::Seek::rewind(&mut f)?;
    let unpacked = unpack_from(f, target);
    // Where an open file can't be removed (Windows), it goes once closed.
    let _ = std::fs::remove_file(&path);
    unpacked
}

fn unpack_from(r: impl Read, target: &Path) -> Result<(), SnapshotError> {
    let mut a = tar::Archive::new(r);
    for entry in a.entries()? {
        let mut e = entry?;
        let raw = e.path()?.into_owned();
        let rel = safe_relative(&raw)?;
        no_links_on_the_way(target, &rel)?;
        let dst = target.join(&rel);
        if std::fs::symlink_metadata(&dst).is_ok_and(|m| m.file_type().is_symlink()) {
            return Err(SnapshotError::Refused(format!(
                "{} would replace a symlink",
                rel.display()
            )));
        }
        let mode = e.header().mode().unwrap_or(0o644) & 0o7777;
        let layer = rel.starts_with(LAYER);
        if layer && let Some(marker) = rel.file_name().and_then(|n| n.to_str()) {
            let parent = dst.parent().unwrap_or(target);
            if marker == OPAQUE {
                std::fs::create_dir_all(parent)?;
                overlay::set_opaque(parent)?;
                continue;
            }
            if let Some(hidden) = marker.strip_prefix(WHITEOUT)
                && !hidden.is_empty()
                && hidden != "."
                && hidden != ".."
            {
                std::fs::create_dir_all(parent)?;
                overlay::whiteout(&parent.join(hidden))?;
                continue;
            }
        }
        let owner = layer.then(|| {
            let h = e.header();
            (h.uid().unwrap_or(0) as u32, h.gid().unwrap_or(0) as u32)
        });
        match e.header().entry_type() {
            tar::EntryType::Directory => {
                std::fs::create_dir_all(&dst)?;
                chown(&dst, owner)?;
                set_mode(&dst, mode)?;
            }
            tar::EntryType::Regular | tar::EntryType::Continuous => {
                if let Some(parent) = dst.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                let mut f = File::create(&dst)?;
                std::io::copy(&mut e, &mut f)?;
                chown(&dst, owner)?;
                set_mode(&dst, mode)?;
            }
            tar::EntryType::Symlink => {
                let link = e
                    .link_name()?
                    .ok_or_else(|| {
                        SnapshotError::Refused(format!("{} has no target", rel.display()))
                    })?
                    .into_owned();
                if let Some(parent) = dst.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                make_symlink(&link, &dst)?;
                chown(&dst, owner)?;
            }
            other => {
                return Err(SnapshotError::Refused(format!(
                    "{} is a {other:?}, which a snapshot never contains",
                    rel.display()
                )));
            }
        }
    }
    Ok(())
}

/// Gives a layer entry its recorded owner; other parts keep the unpacker's.
#[cfg(unix)]
fn chown(p: &Path, owner: Option<(u32, u32)>) -> std::io::Result<()> {
    match owner {
        Some((u, g)) => std::os::unix::fs::lchown(p, Some(u), Some(g)),
        None => Ok(()),
    }
}

#[cfg(not(unix))]
fn chown(_: &Path, _: Option<(u32, u32)>) -> std::io::Result<()> {
    Ok(())
}

/// Overlayfs markers in an upper layer: a 0/0 character device hides a lower file, and the
/// `trusted.overlay.opaque` attribute makes a directory hide the lower one.
#[cfg(target_os = "linux")]
mod overlay {
    use std::ffi::CString;
    use std::os::fd::AsRawFd;
    use std::path::Path;

    const OPAQUE_XATTR: &std::ffi::CStr = c"trusted.overlay.opaque";

    pub fn is_opaque(d: &cap_std::fs::Dir) -> bool {
        // Through /proc: the directory may be open with O_PATH, which fgetxattr refuses.
        let Ok(c) = CString::new(format!("/proc/self/fd/{}", d.as_raw_fd())) else {
            return false;
        };
        let mut v = [0u8; 2];
        // SAFETY: a valid path, attribute name and buffer.
        let n = unsafe {
            libc::getxattr(
                c.as_ptr(),
                OPAQUE_XATTR.as_ptr(),
                v.as_mut_ptr().cast(),
                v.len(),
            )
        };
        n == 1 && v[0] == b'y'
    }

    pub fn is_whiteout(m: &cap_std::fs::Metadata) -> bool {
        use cap_fs_ext::OsMetadataExt;
        m.mode() & libc::S_IFMT == libc::S_IFCHR && m.rdev() == 0
    }

    fn cpath(p: &Path) -> std::io::Result<CString> {
        CString::new(p.as_os_str().as_encoded_bytes()).map_err(std::io::Error::other)
    }

    pub fn set_opaque(dir: &Path) -> std::io::Result<()> {
        let c = cpath(dir)?;
        // SAFETY: valid strings and value.
        let r = unsafe {
            libc::lsetxattr(
                c.as_ptr(),
                OPAQUE_XATTR.as_ptr(),
                c"y".as_ptr().cast(),
                1,
                0,
            )
        };
        if r == 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
    }

    pub fn whiteout(p: &Path) -> std::io::Result<()> {
        let c = cpath(p)?;
        // SAFETY: a valid path; a 0/0 character device.
        if unsafe { libc::mknod(c.as_ptr(), libc::S_IFCHR, 0) } == 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
    }
}

/// Elsewhere there are no overlay layers to keep.
#[cfg(not(target_os = "linux"))]
mod overlay {
    use std::path::Path;
    pub fn is_opaque(_: &cap_std::fs::Dir) -> bool {
        false
    }
    pub fn is_whiteout(_: &cap_std::fs::Metadata) -> bool {
        false
    }
    pub fn set_opaque(_: &Path) -> std::io::Result<()> {
        Ok(())
    }
    pub fn whiteout(_: &Path) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(unix)]
fn set_mode(p: &Path, mode: u32) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode))
}

#[cfg(not(unix))]
fn set_mode(_: &Path, _: u32) -> std::io::Result<()> {
    Ok(())
}

#[cfg(unix)]
fn make_symlink(link: &Path, dst: &Path) -> std::io::Result<()> {
    std::os::unix::fs::symlink(link, dst)
}

#[cfg(not(unix))]
fn make_symlink(_: &Path, _: &Path) -> std::io::Result<()> {
    Err(std::io::Error::other(
        "symlinks in snapshots need a Unix host",
    ))
}

/// The contents of `path` inside the tar, or `None` when it has no such file; refuses a file over
/// `max` bytes, so a crafted snapshot can't make the reader buffer it all.
pub fn read_file(tar_path: &Path, path: &str, max: u64) -> Result<Option<Vec<u8>>, SnapshotError> {
    read_file_sealed(tar_path, path, max, None)
}

/// [`read_file`] of a snapshot that may be encrypted, opened as agent `bound_to`; it decrypts
/// only as far as the file, so the record at the front costs one segment.
pub fn read_file_sealed(
    tar_path: &Path,
    path: &str,
    max: u64,
    open: Option<(&Keyring, &str)>,
) -> Result<Option<Vec<u8>>, SnapshotError> {
    let want = Path::new(path);
    let (keys, bound_to) = open.unzip();
    let opened = crate::seal::open(File::open(tar_path)?, keys, bound_to.unwrap_or_default())?;
    let mut a = tar::Archive::new(opened);
    for entry in a.entries()? {
        let mut e = entry?;
        if !e.header().entry_type().is_file() || e.path()?.as_ref() != want {
            continue;
        }
        if e.size() > max {
            return Err(SnapshotError::Refused(format!(
                "{path} in the snapshot is over {max} bytes"
            )));
        }
        let mut out = Vec::with_capacity(e.size() as usize);
        e.read_to_end(&mut out)?;
        return Ok(Some(out));
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_that_shrank_is_padded_or_with_strict_refused() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("f");
        std::fs::write(&p, "abc").unwrap();
        let mut out = Vec::new();
        Exact::new(File::open(&p).unwrap(), 5, false)
            .read_to_end(&mut out)
            .unwrap();
        assert_eq!(out, b"abc\0\0");
        let mut out = Vec::new();
        assert!(
            Exact::new(File::open(&p).unwrap(), 5, true)
                .read_to_end(&mut out)
                .is_err()
        );
    }
}
