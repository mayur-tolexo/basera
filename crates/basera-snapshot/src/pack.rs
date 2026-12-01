use crate::SnapshotError;
use cap_fs_ext::{DirExt, FollowSymlinks, OpenOptionsFollowExt};
use cap_std::fs::{Dir, OpenOptions};
use std::fs::File;
use std::io::Read;
use std::path::{Component, Path, PathBuf};

/// Writes `parts` into a tar at `out`, each under its own top-level name. The directories are
/// tenant-controlled and may change while this runs, so every level is opened relative to its
/// parent without following symlinks; links are stored as links. Returns the tar's size.
pub fn pack(parts: &[(&str, &Path)], out: &Path) -> Result<u64, SnapshotError> {
    let f = File::create(out)?;
    let mut b = tar::Builder::new(f);
    for (name, dir) in parts {
        let Some(d) = open_part(dir)? else { continue };
        append_dir(&mut b, &d, Path::new(name))?;
    }
    b.into_inner()?.sync_all()?;
    Ok(std::fs::metadata(out)?.len())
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

fn append_dir(b: &mut tar::Builder<File>, d: &Dir, at: &Path) -> Result<(), SnapshotError> {
    let mode = mode_of(&d.dir_metadata()?, 0o755);
    b.append_data(
        &mut header(tar::EntryType::Directory, mode, 0),
        at,
        std::io::empty(),
    )?;
    for entry in d.entries()? {
        let e = entry?;
        let name = e.file_name();
        let path = at.join(&name);
        // The entry's own type: a symlink is never resolved.
        let ft = e.file_type()?;
        if ft.is_dir() {
            match d.open_dir_nofollow(&name) {
                Ok(sub) => append_dir(b, &sub, &path)?,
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
            let mut h = header(tar::EntryType::Regular, mode_of(&m, 0o644), size);
            b.append_data(&mut h, &path, Exact::new(f.into_std(), size))?;
        } else if ft.is_symlink() {
            let Ok(target) = d.read_link_contents(&name) else {
                continue;
            };
            let mut h = header(tar::EntryType::Symlink, 0o777, 0);
            b.append_link(&mut h, &path, &target)?;
        }
        // Sockets, fifos and devices are never part of a snapshot.
    }
    Ok(())
}

/// Exactly `size` bytes of a file that may shrink or grow while it is read: a short file is
/// padded with zeros, so the tar stays well-formed.
struct Exact {
    inner: std::io::Take<File>,
    left: u64,
}

impl Exact {
    fn new(f: File, size: u64) -> Self {
        Self {
            inner: f.take(size),
            left: size,
        }
    }
}

impl Read for Exact {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.left == 0 {
            return Ok(0);
        }
        let n = match self.inner.read(buf)? {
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
    let mut a = tar::Archive::new(File::open(tar_path)?);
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
        match e.header().entry_type() {
            tar::EntryType::Directory => {
                std::fs::create_dir_all(&dst)?;
                set_mode(&dst, mode)?;
            }
            tar::EntryType::Regular | tar::EntryType::Continuous => {
                if let Some(parent) = dst.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                let mut f = File::create(&dst)?;
                std::io::copy(&mut e, &mut f)?;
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
    let want = Path::new(path);
    let mut a = tar::Archive::new(File::open(tar_path)?);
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
