//! What a memory checkpoint was written under. runsc restores one only under a compatible runsc
//! and container spec, and says no more than a restore error when they differ, so the checkpoint
//! carries both and a restore that can't work is refused with the reason, before runsc is asked.

use serde::{Deserialize, Serialize};
use std::path::Path;

/// The file in a checkpoint directory that holds the stamp. Checkpoints from before it existed
/// have none, and are restored as they always were.
pub const STAMP_FILE: &str = "runtime.json";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stamp {
    /// The first line of `runsc --version`, e.g. `runsc version release-20261123.2`.
    pub runsc: String,
    /// The OCI version the sandbox spec declares.
    pub oci: String,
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

    fn stamp(runsc: &str, oci: &str) -> Stamp {
        Stamp {
            runsc: runsc.into(),
            oci: oci.into(),
        }
    }

    #[test]
    fn a_stamp_survives_the_checkpoint_directory() {
        let dir = tempfile::tempdir().unwrap();
        let s = stamp("runsc version release-20261123.2", "1.0.2");
        s.write(dir.path()).unwrap();
        assert_eq!(Stamp::read(dir.path()), Some(s));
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
}
