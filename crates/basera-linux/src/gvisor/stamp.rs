//! What a memory checkpoint was written under. runsc restores one only under a compatible runsc
//! and container spec, and says no more than a restore error when they differ, so the checkpoint
//! carries both and a restore that can't work is refused with the reason, before runsc is asked.

use serde::{Deserialize, Serialize};
use std::path::Path;

/// The file in a checkpoint directory that holds the stamp. Checkpoints from before it existed
/// have none, and are restored as they always were.
pub const STAMP_FILE: &str = "runtime.json";

/// Where a Basera image says what its files are pinned to (Dockerfile `DEBIAN_DIGEST`,
/// `DEBIAN_SNAPSHOT`), under its root.
const PIN_DIRS: [&str; 3] = ["usr", "share", "basera"];
const PIN_FILE: &str = "root-id";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stamp {
    /// The first line of `runsc --version`, e.g. `runsc version release-20261123.2`.
    pub runsc: String,
    /// The OCI version the sandbox spec declares.
    pub oci: String,
    /// What the sandbox ran programs from beside its own layer and workspace, which a restore
    /// reads again: a Basera image's pin, or an image's digest. `None` where nothing says, as
    /// for an agent without an image on a host installed with the script.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<String>,
    /// The pid 1 binary the checkpoint keeps beside it. A restore never needs it to match.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exec: Option<Exec>,
    /// The display bundle the sandbox's display ran from, which a restore must
    /// bind again; `None` for a sandbox without a display.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display: Option<String>,
    /// The sandbox's run directory was read-only, as a restore must mount it again; `false`
    /// for checkpoints from releases that mounted it read-write.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub run_read_only: bool,
    /// The tokens the restored pid 1 may present; empty for checkpoints whose pid 1 never got
    /// one, which take the first connection as before.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub control_tokens: Vec<String>,
    /// The bound on its `/tmp`, as a restore must mount it again; `None` for checkpoints whose
    /// `/tmp` had none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tmp_size: Option<u64>,
    /// The bound on its `/dev/shm`; `None` for checkpoints from before it had one, which
    /// restore at 64 MiB.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shm_size: Option<u64>,
    /// Its pid 1 kills its own largest process when asked, for memory; `false` for checkpoints
    /// whose pid 1 predates that and would drop the connection over the request.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub reclaims: bool,
    /// Its pid 1 holds a command's output until the daemon passes it on; `false` for
    /// checkpoints whose pid 1 predates that and would drop the connection over the credit.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub flow: bool,
}

/// A pid 1 binary (`basera-exec`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Exec {
    /// The release it came with; `None` for one taken from a checkpoint that didn't say.
    pub version: Option<String>,
    /// Its SHA-256, in hex.
    pub sha256: String,
}

/// Why a checkpoint whose programs ran from `was` (`Stamp::root`) can't restore over `is`, if
/// it can't: its processes would run code that is no longer in those files.
pub fn root_moved(was: Option<&str>, is: Option<&str>) -> Option<String> {
    match (was, is) {
        (Some(was), Some(is)) if was != is => Some(format!(
            "the checkpoint's programs ran from {was}, and the sandbox's files are now {is}"
        )),
        (Some(was), None) => Some(format!(
            "the checkpoint's programs ran from {was}, and the sandbox's files are no longer pinned"
        )),
        _ => None,
    }
}

/// The pin a Basera image under `root` records, read following no link (an image is tenant
/// data); `None` if it has none.
pub fn pin(root: &Path) -> Option<String> {
    use std::io::Read;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::os::unix::fs::OpenOptionsExt;
    let flags = libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK;
    let mut fd: OwnedFd = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | flags)
        .open(root)
        .ok()?
        .into();
    for (name, dir) in PIN_DIRS
        .iter()
        .map(|d| (*d, libc::O_DIRECTORY))
        .chain([(PIN_FILE, 0)])
    {
        let name = std::ffi::CString::new(name).ok()?;
        // SAFETY: openat on a descriptor we own, with a NUL-terminated name.
        let next =
            unsafe { libc::openat(fd.as_raw_fd(), name.as_ptr(), libc::O_RDONLY | dir | flags) };
        if next < 0 {
            return None;
        }
        // SAFETY: openat just returned this descriptor, owned by nobody else.
        fd = unsafe { OwnedFd::from_raw_fd(next) };
    }
    let f = std::fs::File::from(fd);
    if !f.metadata().ok()?.is_file() {
        return None;
    }
    let mut s = String::new();
    f.take(256).read_to_string(&mut s).ok()?;
    let s = s.trim();
    (!s.is_empty() && s.chars().all(|c| c.is_ascii_graphic() || c == ' ')).then(|| s.to_owned())
}

/// Why a checkpoint whose pid 1 is `exec` (`None`: it doesn't say) is older than `min`, the
/// oldest pid 1 the daemon restores, if it is.
pub fn too_old(exec: Option<&Exec>, min: &str) -> Option<String> {
    match exec.and_then(|e| e.version.as_deref()) {
        Some(v) if semver_cmp(v, min).is_ge() => None,
        Some(v) => Some(format!(
            "the checkpoint's pid 1 is basera-exec {v}, older than gvisor.min_exec_version {min}"
        )),
        None => Some(format!(
            "the checkpoint doesn't say which basera-exec it ran, and gvisor.min_exec_version is {min}"
        )),
    }
}

/// Semver precedence: `0.5` is `0.5.0`, a pre-release comes before its release, and build
/// metadata doesn't count.
fn semver_cmp(a: &str, b: &str) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let split = |v: &str| {
        let v = v.split('+').next().unwrap_or_default();
        let (core, pre) = match v.split_once('-') {
            Some((c, p)) => (c, Some(p.to_owned())),
            None => (v, None),
        };
        let mut nums: Vec<u64> = core.split('.').map(|n| n.parse().unwrap_or(0)).collect();
        nums.resize(nums.len().max(3), 0);
        (nums, pre)
    };
    let ((mut na, pa), (mut nb, pb)) = (split(a), split(b));
    let len = na.len().max(nb.len());
    na.resize(len, 0);
    nb.resize(len, 0);
    na.cmp(&nb).then_with(|| match (pa, pb) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Greater,
        (Some(_), None) => Ordering::Less,
        (Some(pa), Some(pb)) => {
            let ids = |p: &str| p.split('.').map(str::to_owned).collect::<Vec<_>>();
            let (ia, ib) = (ids(&pa), ids(&pb));
            for (x, y) in ia.iter().zip(&ib) {
                let o = match (x.parse::<u64>(), y.parse::<u64>()) {
                    (Ok(x), Ok(y)) => x.cmp(&y),
                    (Ok(_), Err(_)) => Ordering::Less,
                    (Err(_), Ok(_)) => Ordering::Greater,
                    (Err(_), Err(_)) => x.cmp(y),
                };
                if o.is_ne() {
                    return o;
                }
            }
            ia.len().cmp(&ib.len())
        }
    })
}

impl Stamp {
    /// What this host's runsc and spec are; `None` when runsc can't say.
    pub fn probe(runsc: &Path, oci: &str) -> Option<Stamp> {
        let out = std::process::Command::new(runsc)
            .arg("--version")
            .output()
            .ok()?;
        let first = String::from_utf8_lossy(&out.stdout)
            .lines()
            .next()?
            .trim()
            .to_owned();
        (out.status.success() && !first.is_empty()).then(|| Stamp {
            runsc: first,
            oci: oci.to_owned(),
            root: None,
            exec: None,
            display: None,
            run_read_only: false,
            control_tokens: Vec::new(),
            tmp_size: None,
            shm_size: None,
            reclaims: false,
            flow: false,
        })
    }

    pub fn write(&self, dir: &Path) -> std::io::Result<()> {
        std::fs::write(dir.join(STAMP_FILE), serde_json::to_vec(self)?)
    }

    /// The stamp a checkpoint was written under, if it has a readable one.
    pub fn read(dir: &Path) -> Option<Stamp> {
        serde_json::from_slice(&std::fs::read(dir.join(STAMP_FILE)).ok()?).ok()
    }

    /// Why a checkpoint written under `self` can't be restored under `now`, if it can't.
    pub fn refuse(&self, now: &Stamp) -> Option<String> {
        if self.runsc != now.runsc {
            return Some(format!(
                "the checkpoint was written by {}, and this host runs {}",
                self.runsc, now.runsc
            ));
        }
        if self.oci != now.oci {
            return Some(format!(
                "the checkpoint was written for OCI spec {}, and this host writes {}",
                self.oci, now.oci
            ));
        }
        None
    }
}

/// The runsc binary that can restore a checkpoint written under `written`, with its stamp:
/// `current` when it matches (or the checkpoint predates stamps), else the first of `previous`
/// that does. `Err` says why none can.
pub fn choose<'a>(
    written: Option<&Stamp>,
    current: (&'a Path, Option<&'a Stamp>),
    previous: &'a [(std::path::PathBuf, Stamp)],
) -> Result<(&'a Path, Option<&'a Stamp>), String> {
    let (Some(written), Some(now)) = (written, current.1) else {
        return Ok(current);
    };
    let Some(why) = written.refuse(now) else {
        return Ok(current);
    };
    previous
        .iter()
        .find(|(_, s)| written.refuse(s).is_none())
        .map(|(p, s)| (p.as_path(), Some(s)))
        .ok_or_else(|| {
            if previous.is_empty() {
                why
            } else {
                format!("{why}, and no runsc kept beside it matches")
            }
        })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn only_a_stamp_that_says_so_lets_a_restored_pid_1_be_asked_to_reclaim() {
        let d = tempfile::tempdir().unwrap();
        std::fs::write(d.path().join(STAMP_FILE), r#"{"runsc":"r","oci":"1"}"#).unwrap();
        assert!(
            !Stamp::read(d.path()).unwrap().reclaims,
            "an older checkpoint's pid 1"
        );
        let mut s = Stamp::read(d.path()).unwrap();
        s.reclaims = true;
        s.write(d.path()).unwrap();
        assert!(
            Stamp::read(d.path()).unwrap().reclaims,
            "kept across a checkpoint"
        );
        s.reclaims = false;
        s.write(d.path()).unwrap();
        let raw = std::fs::read_to_string(d.path().join(STAMP_FILE)).unwrap();
        assert!(
            !raw.contains("reclaims"),
            "absent unless true, as older releases wrote"
        );
    }

    fn stamp(runsc: &str, oci: &str) -> Stamp {
        Stamp {
            runsc: runsc.into(),
            oci: oci.into(),
            root: None,
            exec: None,
            display: None,
            run_read_only: false,
            control_tokens: Vec::new(),
            tmp_size: None,
            shm_size: None,
            reclaims: false,
            flow: false,
        }
    }

    #[test]
    fn a_stamp_carries_the_control_token_and_older_ones_have_none() {
        let old: Stamp = serde_json::from_str(r#"{"runsc":"r","oci":"1"}"#).unwrap();
        assert!(old.control_tokens.is_empty());
        let mut s = stamp("r", "1");
        assert!(
            !serde_json::to_string(&s)
                .unwrap()
                .contains("control_tokens")
        );
        s.control_tokens = vec!["ab12".into(), "cd34".into()];
        let back: Stamp = serde_json::from_str(&serde_json::to_string(&s).unwrap()).unwrap();
        assert_eq!(back.control_tokens, ["ab12", "cd34"]);
    }

    #[test]
    fn checkpoints_from_before_the_field_had_a_writable_run_directory() {
        let old: Stamp = serde_json::from_str(r#"{"runsc":"r","oci":"1"}"#).unwrap();
        assert!(!old.run_read_only);
        let mut s = stamp("r", "1");
        assert!(!serde_json::to_string(&s).unwrap().contains("run_read_only"));
        s.run_read_only = true;
        let back: Stamp = serde_json::from_str(&serde_json::to_string(&s).unwrap()).unwrap();
        assert!(back.run_read_only);
    }

    #[test]
    fn a_stamp_survives_the_checkpoint_directory() {
        let dir = tempfile::tempdir().unwrap();
        let s = stamp("runsc version release-20261123.2", "1.0.2");
        s.write(dir.path()).unwrap();
        assert_eq!(Stamp::read(dir.path()), Some(s));
    }

    #[test]
    fn a_stamp_names_its_display_bundle_and_older_ones_have_none() {
        let dir = tempfile::tempdir().unwrap();
        let mut s = stamp("runsc version release-1", "1.0.2");
        s.display = Some("ab12".into());
        s.write(dir.path()).unwrap();
        assert_eq!(
            Stamp::read(dir.path()).unwrap().display.as_deref(),
            Some("ab12")
        );
        std::fs::write(
            dir.path().join(STAMP_FILE),
            r#"{"runsc":"runsc version release-1","oci":"1.0.2"}"#,
        )
        .unwrap();
        assert_eq!(Stamp::read(dir.path()).unwrap().display, None);
    }

    #[test]
    fn a_checkpoint_without_a_readable_stamp_is_restored_as_before() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(Stamp::read(dir.path()), None, "written before stamps");
        std::fs::write(dir.path().join(STAMP_FILE), b"not json").unwrap();
        assert_eq!(Stamp::read(dir.path()), None);
    }

    #[test]
    fn a_different_runsc_or_spec_refuses_with_the_reason() {
        let was = stamp("runsc version release-20261109", "1.0.2");
        let why = was
            .refuse(&stamp("runsc version release-20261123.2", "1.0.2"))
            .unwrap();
        assert!(
            why.contains("release-20261109") && why.contains("release-20261123.2"),
            "{why}"
        );
        let why = was
            .refuse(&stamp("runsc version release-20261109", "1.3.0"))
            .unwrap();
        assert!(why.contains("1.0.2") && why.contains("1.3.0"), "{why}");
        assert_eq!(was.refuse(&was.clone()), None, "the same host restores");
    }

    #[test]
    fn a_checkpoint_restores_with_the_runsc_that_wrote_it() {
        let new = stamp("runsc version release-new", "1.0.2");
        let old = stamp("runsc version release-old", "1.0.2");
        let previous = vec![(std::path::PathBuf::from("/old/runsc"), old.clone())];
        let current = (Path::new("/new/runsc"), Some(&new));

        let (bin, s) = choose(Some(&new), current, &previous).unwrap();
        assert_eq!(
            (bin, s),
            (Path::new("/new/runsc"), Some(&new)),
            "the current one wrote it"
        );
        let (bin, s) = choose(Some(&old), current, &previous).unwrap();
        assert_eq!(
            (bin, s),
            (Path::new("/old/runsc"), Some(&old)),
            "the one kept beside it"
        );
        let (bin, _) = choose(None, current, &previous).unwrap();
        assert_eq!(
            bin,
            Path::new("/new/runsc"),
            "a checkpoint from before stamps"
        );

        let gone = stamp("runsc version release-older", "1.0.2");
        let why = choose(Some(&gone), current, &previous).unwrap_err();
        assert!(
            why.contains("release-older") && why.contains("no runsc kept beside it"),
            "{why}"
        );
        let why = choose(Some(&gone), current, &[]).unwrap_err();
        assert!(!why.contains("kept beside"), "nothing is kept: {why}");
    }

    #[test]
    fn the_probe_reads_the_first_line_of_runsc_version() {
        let dir = tempfile::tempdir().unwrap();
        let fake = dir.path().join("runsc");
        std::fs::write(
            &fake,
            "#!/bin/sh\necho 'runsc version release-1'\necho 'spec: 1.2.1'\n",
        )
        .unwrap();
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(
            Stamp::probe(&fake, "1.0.2"),
            Some(stamp("runsc version release-1", "1.0.2"))
        );
        assert_eq!(Stamp::probe(&dir.path().join("missing"), "1.0.2"), None);
    }

    #[test]
    fn pid_1_is_kept_in_the_stamp_and_never_has_to_match() {
        let dir = tempfile::tempdir().unwrap();
        let exec = Exec {
            version: Some("0.4.8".into()),
            sha256: "ab".into(),
        };
        let mut s = stamp("runsc version release-1", "1.0.2");
        s.exec = Some(exec.clone());
        s.write(dir.path()).unwrap();
        assert_eq!(Stamp::read(dir.path()).unwrap().exec, Some(exec));
        assert_eq!(
            s.refuse(&stamp("runsc version release-1", "1.0.2")),
            None,
            "a new release's pid 1 restores it"
        );
    }

    #[test]
    fn a_pid_1_older_than_the_minimum_is_refused_with_the_reason() {
        let at = |v: Option<&str>| Exec {
            version: v.map(str::to_owned),
            sha256: "ab".into(),
        };
        assert_eq!(too_old(Some(&at(Some("0.4.8"))), "0.4.8"), None);
        assert_eq!(too_old(Some(&at(Some("0.10.0"))), "0.4.8"), None);
        let why = too_old(Some(&at(Some("0.4.7"))), "0.4.8").unwrap();
        assert!(why.contains("0.4.7") && why.contains("0.4.8"), "{why}");
        assert!(
            too_old(Some(&at(None)), "0.4.8").is_some(),
            "one that doesn't say"
        );
        assert!(too_old(None, "0.4.8").is_some(), "a checkpoint from before");
        assert!(
            too_old(Some(&at(Some("0.4.8-rc.1"))), "0.4.8").is_some(),
            "a pre-release"
        );
        assert_eq!(too_old(Some(&at(Some("0.5"))), "0.5.0"), None);
    }

    #[test]
    fn a_checkpoint_restores_only_over_the_files_it_ran_from() {
        let why = root_moved(Some("debian@a 20261207"), Some("debian@b 20270101")).unwrap();
        assert!(
            why.contains("20261207") && why.contains("20270101"),
            "{why}"
        );
        assert!(
            root_moved(Some("image sha256-a"), None).is_some(),
            "no longer pinned"
        );
        assert_eq!(root_moved(Some("x"), Some("x")), None);
        assert_eq!(
            root_moved(None, Some("x")),
            None,
            "a checkpoint from before"
        );
    }

    #[test]
    fn a_pin_is_read_following_no_link() {
        let t = tempfile::tempdir().unwrap();
        let dir = t.path().join("usr/share/basera");
        std::fs::create_dir_all(&dir).unwrap();
        assert_eq!(pin(t.path()), None, "none recorded");
        std::fs::write(dir.join("root-id"), "debian@sha256:ab 20261207T000000Z\n").unwrap();
        assert_eq!(
            pin(t.path()).as_deref(),
            Some("debian@sha256:ab 20261207T000000Z")
        );

        let host = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(host.path().join("share/basera")).unwrap();
        std::fs::write(host.path().join("share/basera/root-id"), "host file").unwrap();
        let linked = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(host.path(), linked.path().join("usr")).unwrap();
        assert_eq!(pin(linked.path()), None, "a linked directory");
        std::fs::remove_file(dir.join("root-id")).unwrap();
        std::os::unix::fs::symlink(
            host.path().join("share/basera/root-id"),
            dir.join("root-id"),
        )
        .unwrap();
        assert_eq!(pin(t.path()), None, "a linked file");
    }

    #[test]
    fn versions_compare_as_semver() {
        use std::cmp::Ordering::*;
        for (a, b, want) in [
            ("0.4.8-rc.1", "0.4.8", Less),
            ("0.5", "0.5.0", Equal),
            ("0.10.0", "0.9.9", Greater),
            ("0.4.8-rc.2", "0.4.8-rc.10", Less),
            ("0.4.8-alpha", "0.4.8-rc.1", Less),
            ("0.4.8-rc.1", "0.4.8-rc.1.1", Less),
            ("0.4.8+build.5", "0.4.8", Equal),
        ] {
            assert_eq!(semver_cmp(a, b), want, "{a} vs {b}");
        }
    }
}
