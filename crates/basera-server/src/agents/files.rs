//! The `fs_*` tools. They run in the daemon against the agent's workspace through a `cap-std`
//! directory handle, so `..`, absolute paths and symlinks cannot reach outside it, and every
//! call is checked against the agent's effective policy first.

use base64::Engine;
use cap_std::ambient_authority;
use cap_std::fs::Dir;
use serde::Serialize;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};

/// Largest single read; bigger files are read in ranges with `offset` and `length`.
pub const MAX_READ: u64 = 8 << 20;

#[derive(Debug)]
pub enum FsError {
    /// The path leaves the workspace.
    Outside(String),
    NotFound(String),
    Invalid(String),
    Io(std::io::Error),
}

/// What cap-std says when a path (a symlink, say) would resolve outside the directory.
const ESCAPE: &str = "a path led outside of the filesystem";

impl From<std::io::Error> for FsError {
    fn from(e: std::io::Error) -> Self {
        match e.kind() {
            std::io::ErrorKind::NotFound => FsError::NotFound(e.to_string()),
            std::io::ErrorKind::PermissionDenied if e.to_string() == ESCAPE => {
                FsError::Outside("the path leads out of /workspace".into())
            }
            _ => FsError::Io(e),
        }
    }
}

pub type Result<T> = std::result::Result<T, FsError>;

#[derive(Debug, Clone, Serialize)]
pub struct Entry {
    pub name: String,
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub path: String,
    pub size: u64,
    pub mode: u32,
    pub permissions: String,
    pub modified_time: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symlink_target: Option<String>,
}

/// Resolves a tool path (relative to `cwd`, itself relative to the workspace, or absolute
/// under `/workspace`) to a path relative to the workspace root, with no `.` or `..`.
pub fn resolve(path: &str, cwd: Option<&str>) -> Result<PathBuf> {
    let joined = if let Some(rest) = path.strip_prefix("/workspace") {
        PathBuf::from(rest.trim_start_matches('/'))
    } else if path.starts_with('/') {
        return Err(FsError::Outside(format!("{path} is outside /workspace")));
    } else {
        let base = match cwd {
            Some(c) => resolve(c, None)?,
            None => PathBuf::new(),
        };
        base.join(path)
    };
    let mut out = PathBuf::new();
    for c in joined.components() {
        match c {
            Component::Normal(p) => out.push(p),
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    return Err(FsError::Outside(format!("{path} climbs out of /workspace")));
                }
            }
            _ => return Err(FsError::Outside(format!("{path} is outside /workspace"))),
        }
    }
    Ok(out)
}

/// A workspace-relative path with `/` separators on every OS: the API speaks Linux paths.
pub fn slash_path(rel: &Path) -> String {
    rel.components()
        .map(|c| c.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}

/// The path as the agent sees it, for policy checks and messages.
pub fn in_sandbox(rel: &Path) -> PathBuf {
    Path::new("/workspace").join(rel)
}

pub fn open(workspace: &Path) -> Result<Dir> {
    Ok(Dir::open_ambient_dir(workspace, ambient_authority())?)
}

fn dot(rel: &Path) -> &Path {
    if rel.as_os_str().is_empty() {
        Path::new(".")
    } else {
        rel
    }
}

fn rwx(mode: u32) -> String {
    let mut s = String::with_capacity(9);
    for shift in [6, 3, 0] {
        let bits = (mode >> shift) & 7;
        s.push(if bits & 4 != 0 { 'r' } else { '-' });
        s.push(if bits & 2 != 0 { 'w' } else { '-' });
        s.push(if bits & 1 != 0 { 'x' } else { '-' });
    }
    s
}

#[cfg(unix)]
fn mode_of(m: &cap_std::fs::Metadata) -> u32 {
    use cap_std::fs::MetadataExt;
    m.mode()
}

#[cfg(not(unix))]
fn mode_of(m: &cap_std::fs::Metadata) -> u32 {
    if m.is_dir() { 0o040755 } else { 0o100644 }
}

pub fn entry(dir: &Dir, rel: &Path) -> Result<Entry> {
    let meta = dir.symlink_metadata(dot(rel))?;
    let kind = if meta.is_symlink() {
        "symlink"
    } else if meta.is_dir() {
        "directory"
    } else {
        "file"
    };
    let symlink_target = if meta.is_symlink() {
        dir.read_link(rel).ok().map(|t| t.display().to_string())
    } else {
        None
    };
    let modified: chrono::DateTime<chrono::Utc> = meta
        .modified()
        .map(|t| t.into_std().into())
        .unwrap_or_default();
    let mode = mode_of(&meta);
    Ok(Entry {
        name: rel
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| ".".into()),
        kind,
        path: slash_path(rel),
        size: if meta.is_dir() { 0 } else { meta.len() },
        mode,
        permissions: rwx(mode),
        modified_time: modified.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        symlink_target,
    })
}

#[derive(Debug)]
pub struct ReadOut {
    pub content: String,
    pub size: u64,
    pub eof: bool,
}

pub fn read(
    dir: &Dir,
    rel: &Path,
    offset: u64,
    length: Option<u64>,
    base64: bool,
) -> Result<ReadOut> {
    let mut f = dir.open(rel)?;
    let size = f.metadata()?.len();
    let want = length.unwrap_or(size.saturating_sub(offset)).min(MAX_READ);
    f.seek(SeekFrom::Start(offset))?;
    let mut buf = Vec::with_capacity(want as usize);
    f.take(want).read_to_end(&mut buf)?;
    let eof = offset + buf.len() as u64 >= size;
    let content = if base64 {
        base64::engine::general_purpose::STANDARD.encode(&buf)
    } else {
        String::from_utf8(buf).map_err(|_| {
            FsError::Invalid("file is not UTF-8; read it with encoding=base64".into())
        })?
    };
    Ok(ReadOut { content, size, eof })
}

pub fn write(
    dir: &Dir,
    rel: &Path,
    content: &str,
    offset: Option<u64>,
    base64: bool,
) -> Result<u64> {
    let bytes = if base64 {
        base64::engine::general_purpose::STANDARD
            .decode(content)
            .map_err(|e| FsError::Invalid(format!("content is not base64: {e}")))?
    } else {
        content.as_bytes().to_vec()
    };
    if let Some(parent) = rel.parent()
        && !parent.as_os_str().is_empty()
    {
        dir.create_dir_all(parent)?;
    }
    match offset {
        None => dir.write(rel, &bytes)?,
        Some(off) => {
            let mut opts = cap_std::fs::OpenOptions::new();
            opts.write(true).create(true);
            let mut f = dir.open_with(rel, &opts)?;
            f.seek(SeekFrom::Start(off))?;
            f.write_all(&bytes)?;
        }
    }
    own(dir, rel)?;
    Ok(bytes.len() as u64)
}

/// Gives `rel` and its parents the workspace's owner, for files written outside the tools.
pub fn own_path(dir: &Dir, rel: &Path) -> Result<()> {
    own(dir, rel)
}

/// Gives `rel` and its parents the workspace's owner. A root daemon (the gVisor tier) would
/// otherwise leave them root's, and the agent's unprivileged user couldn't change them.
#[cfg(unix)]
fn own(dir: &Dir, rel: &Path) -> Result<()> {
    use cap_std::fs::MetadataExt;
    use std::os::unix::fs::fchown;
    let root = dir.dir_metadata()?;
    let (uid, gid) = (root.uid(), root.gid());
    let mut path = PathBuf::new();
    for c in rel.components() {
        path.push(c);
        let m = dir.symlink_metadata(&path)?;
        if m.is_symlink() || (m.uid() == uid && m.gid() == gid) {
            continue;
        }
        // A read-only open, not open_dir: its O_PATH descriptor can't be chowned.
        fchown(dir.open(&path)?, Some(uid), Some(gid))?;
    }
    Ok(())
}

#[cfg(not(unix))]
fn own(_: &Dir, _: &Path) -> Result<()> {
    Ok(())
}

pub fn list(dir: &Dir, rel: &Path, recursive: bool, max: usize) -> Result<Vec<Entry>> {
    let mut out = vec![];
    let mut stack = vec![rel.to_path_buf()];
    while let Some(d) = stack.pop() {
        for item in dir.read_dir(dot(&d))? {
            let item = item?;
            let child = d.join(item.file_name());
            let e = entry(dir, &child)?;
            if recursive && e.kind == "directory" {
                stack.push(child);
            }
            out.push(e);
            if out.len() >= max {
                return Ok(out);
            }
        }
    }
    out.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(out)
}

pub fn remove(dir: &Dir, rel: &Path, recursive: bool) -> Result<bool> {
    if rel.as_os_str().is_empty() {
        return Err(FsError::Invalid(
            "refusing to remove the workspace root".into(),
        ));
    }
    let meta = match dir.symlink_metadata(rel) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e.into()),
    };
    if meta.is_dir() {
        if recursive {
            dir.remove_dir_all(rel)?;
        } else {
            dir.remove_dir(rel)?;
        }
    } else {
        dir.remove_file(rel)?;
    }
    Ok(true)
}

pub fn rename(dir: &Dir, from: &Path, to: &Path) -> Result<Entry> {
    if from.as_os_str().is_empty() || to.as_os_str().is_empty() {
        return Err(FsError::Invalid("cannot move the workspace root".into()));
    }
    if let Some(parent) = to.parent()
        && !parent.as_os_str().is_empty()
    {
        dir.create_dir_all(parent)?;
    }
    dir.rename(from, dir, to)?;
    if let Some(parent) = to.parent()
        && !parent.as_os_str().is_empty()
    {
        own(dir, parent)?;
    }
    entry(dir, to)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_inside_the_workspace_only() {
        let ok = [
            ("a/b", None, "a/b"),
            ("/workspace/a", None, "a"),
            ("x", Some("sub"), "sub/x"),
            ("../y", Some("sub"), "y"),
            ("./a/./b", None, "a/b"),
            ("/workspace", None, ""),
        ];
        for (p, cwd, want) in ok {
            assert_eq!(
                resolve(p, cwd).unwrap(),
                PathBuf::from(want),
                "{p} in {cwd:?}"
            );
        }
        for (p, cwd) in [
            ("/etc/passwd", None),
            ("../x", None),
            ("a/../../x", None),
            ("x", Some("/etc")),
        ] {
            assert!(
                matches!(resolve(p, cwd), Err(FsError::Outside(_))),
                "{p} in {cwd:?}"
            );
        }
    }

    #[test]
    fn round_trip_and_symlinks_stay_inside() {
        let ws = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("secret"), "s3cr3t").unwrap();
        let dir = open(ws.path()).unwrap();
        assert_eq!(
            write(&dir, Path::new("d/f.txt"), "hello", None, false).unwrap(),
            5
        );
        let r = read(&dir, Path::new("d/f.txt"), 1, Some(3), false).unwrap();
        assert_eq!((r.content.as_str(), r.size, r.eof), ("ell", 5, false));
        write(&dir, Path::new("d/f.txt"), "J", Some(0), false).unwrap();
        assert_eq!(
            read(&dir, Path::new("d/f.txt"), 0, None, false)
                .unwrap()
                .content,
            "Jello"
        );
        let b = write(
            &dir,
            Path::new("bin"),
            &base64::engine::general_purpose::STANDARD.encode([0u8, 255]),
            None,
            true,
        )
        .unwrap();
        assert_eq!(b, 2);
        assert!(matches!(
            read(&dir, Path::new("bin"), 0, None, false),
            Err(FsError::Invalid(_))
        ));

        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(outside.path().join("secret"), ws.path().join("escape"))
                .unwrap();
            assert!(
                matches!(
                    read(&dir, Path::new("escape"), 0, None, false),
                    Err(FsError::Outside(_))
                ),
                "absolute symlink out of the workspace"
            );
            std::os::unix::fs::symlink("../../../../../../etc/passwd", ws.path().join("climb"))
                .unwrap();
            assert!(matches!(
                read(&dir, Path::new("climb"), 0, None, false),
                Err(FsError::Outside(_))
            ));
            assert_eq!(entry(&dir, Path::new("escape")).unwrap().kind, "symlink");
        }

        let names: Vec<_> = list(&dir, Path::new(""), true, 100)
            .unwrap()
            .into_iter()
            .map(|e| e.path)
            .collect();
        assert!(names.contains(&"d/f.txt".to_string()), "{names:?}");
        let moved = rename(&dir, Path::new("d/f.txt"), Path::new("e/g.txt")).unwrap();
        assert_eq!(
            (moved.path.as_str(), moved.kind, moved.size),
            ("e/g.txt", "file", 5)
        );
        assert!(remove(&dir, Path::new("e"), true).unwrap());
        assert!(!remove(&dir, Path::new("e"), true).unwrap());
        assert!(remove(&dir, Path::new(""), true).is_err());
    }
}
