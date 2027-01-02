use serde::{Deserialize, Serialize};

/// Observed lifecycle of an agent (`status.phase`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub enum Phase {
    Created,
    Running,
    /// Parked with its processes and memory intact (cgroup freezer). Thaws in microseconds.
    Frozen,
    Suspending,
    Suspended,
    Resuming,
    Failed,
    Deleted,
}

impl Phase {
    pub const ALL: [Phase; 8] = [
        Phase::Created,
        Phase::Running,
        Phase::Frozen,
        Phase::Suspending,
        Phase::Suspended,
        Phase::Resuming,
        Phase::Failed,
        Phase::Deleted,
    ];

    /// The edges of RFC-0001's lifecycle. Staying in the same phase is always allowed so a
    /// controller can update other status fields.
    pub fn can_transition_to(self, to: Phase) -> bool {
        use Phase::*;
        self == to
            || matches!(
                (self, to),
                (Created, Running)
                    | (Created, Failed)
                    // Restored from a snapshot: it begins suspended, to resume from that state.
                    | (Created, Suspended)
                    | (Running, Frozen)
                    | (Frozen, Running)
                    | (Frozen, Suspending)
                    | (Frozen, Failed)
                    | (Frozen, Deleted)
                    | (Running, Suspending)
                    | (Suspending, Suspended)
                    | (Suspended, Resuming)
                    | (Resuming, Running)
                    | (Running, Failed)
                    | (Suspending, Failed)
                    | (Resuming, Failed)
                    | (Failed, Resuming)
                    | (Created, Deleted)
                    | (Running, Deleted)
                    | (Suspended, Deleted)
                    | (Failed, Deleted)
            )
    }
}

/// What the owner asks for (`spec.state`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub enum DesiredState {
    /// Available: may be parked when idle and resumed by the next request.
    #[default]
    Running,
    /// Parked by its owner: requests are refused until the owner sets `Running`.
    Suspended,
    /// Frozen in place by its owner, memory kept, so `Running` thaws it at once. Requests are
    /// refused meanwhile, and after `suspendAfter` (or when its node needs the room) it is suspended.
    Frozen,
}

#[cfg(test)]
mod tests {
    use super::Phase::{self, *};

    #[test]
    fn full_transition_table() {
        let legal: &[(Phase, Phase)] = &[
            (Created, Running),
            (Created, Failed),
            (Created, Suspended),
            (Running, Frozen),
            (Frozen, Running),
            (Frozen, Suspending),
            (Frozen, Failed),
            (Frozen, Deleted),
            (Running, Suspending),
            (Suspending, Suspended),
            (Suspended, Resuming),
            (Resuming, Running),
            (Running, Failed),
            (Suspending, Failed),
            (Resuming, Failed),
            (Failed, Resuming),
            (Created, Deleted),
            (Running, Deleted),
            (Suspended, Deleted),
            (Failed, Deleted),
        ];
        for from in Phase::ALL {
            for to in Phase::ALL {
                let expected = from == to || legal.contains(&(from, to));
                assert_eq!(from.can_transition_to(to), expected, "{from:?} -> {to:?}");
            }
        }
    }

    #[test]
    fn deleted_is_terminal() {
        for to in Phase::ALL {
            assert_eq!(
                Deleted.can_transition_to(to),
                to == Deleted,
                "Deleted -> {to:?}"
            );
        }
    }
}
