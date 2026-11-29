//! The Light tier's seccomp filter: a denylist (ADR-010, M2 design D3). It removes the calls
//! that could undo the sandbox (new namespaces, mounts, ptrace) or reach the kernel's
//! administrative surface. Everything else an agent's toolchain needs stays available.

use super::{Failure, Result, fail_msg};
use seccompiler::{
    BpfProgram, SeccompAction, SeccompCmpArgLen, SeccompCmpOp, SeccompCondition, SeccompFilter,
    SeccompRule, TargetArch,
};
use std::collections::BTreeMap;

/// musl's libc lacks this name on some architectures; the numbers are the kernel's own.
#[cfg(target_arch = "x86_64")]
const SYS_KEXEC_FILE_LOAD: i64 = 320;
#[cfg(target_arch = "aarch64")]
const SYS_KEXEC_FILE_LOAD: i64 = 294;
#[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
const SYS_KEXEC_FILE_LOAD: i64 = libc::SYS_kexec_file_load;

fn denied() -> Vec<i64> {
    #[allow(unused_mut)]
    let mut v = vec![
        libc::SYS_mount,
        libc::SYS_umount2,
        libc::SYS_pivot_root,
        libc::SYS_unshare,
        libc::SYS_setns,
        libc::SYS_bpf,
        libc::SYS_ptrace,
        libc::SYS_process_vm_readv,
        libc::SYS_process_vm_writev,
        libc::SYS_keyctl,
        libc::SYS_add_key,
        libc::SYS_request_key,
        libc::SYS_kexec_load,
        SYS_KEXEC_FILE_LOAD,
        libc::SYS_init_module,
        libc::SYS_finit_module,
        libc::SYS_delete_module,
        libc::SYS_open_by_handle_at,
        libc::SYS_name_to_handle_at,
        libc::SYS_perf_event_open,
        libc::SYS_userfaultfd,
        libc::SYS_swapon,
        libc::SYS_swapoff,
        libc::SYS_reboot,
        libc::SYS_syslog,
        libc::SYS_acct,
        libc::SYS_settimeofday,
        libc::SYS_clock_settime,
        libc::SYS_quotactl,
        libc::SYS_fsopen,
        libc::SYS_fsmount,
        libc::SYS_fspick,
        libc::SYS_move_mount,
        libc::SYS_open_tree,
        libc::SYS_mount_setattr,
    ];
    #[cfg(target_arch = "x86_64")]
    v.extend([libc::SYS_iopl, libc::SYS_ioperm]);
    v
}

fn arch() -> Result<TargetArch> {
    TargetArch::try_from(std::env::consts::ARCH).map_err(|e| fail_msg("seccomp", e.to_string()))
}

fn program(rules: BTreeMap<i64, Vec<SeccompRule>>, errno: u32) -> Result<BpfProgram> {
    let filter = SeccompFilter::new(
        rules,
        SeccompAction::Allow,
        SeccompAction::Errno(errno),
        arch()?,
    )
    .map_err(|e| fail_msg("seccomp", e.to_string()))?;
    BpfProgram::try_from(filter).map_err(|e| fail_msg("seccomp", e.to_string()))
}

pub fn install() -> Result<()> {
    let mut rules: BTreeMap<i64, Vec<SeccompRule>> =
        denied().into_iter().map(|n| (n, vec![])).collect();
    // clone(CLONE_NEWUSER | ...) would create namespaces just like unshare: refuse clone when
    // any namespace flag is set, one rule per flag since a rule matches on equality.
    let clone_arg = 0;
    let mut clone_rules = vec![];
    for flag in [
        libc::CLONE_NEWUSER,
        libc::CLONE_NEWNS,
        libc::CLONE_NEWPID,
        libc::CLONE_NEWNET,
        libc::CLONE_NEWUTS,
        libc::CLONE_NEWIPC,
        libc::CLONE_NEWCGROUP,
    ] {
        let f = flag as u64;
        let c = SeccompCondition::new(
            clone_arg,
            SeccompCmpArgLen::Qword,
            SeccompCmpOp::MaskedEq(f),
            f,
        )
        .map_err(|e| fail_msg("seccomp", e.to_string()))?;
        clone_rules
            .push(SeccompRule::new(vec![c]).map_err(|e| fail_msg("seccomp", e.to_string()))?);
    }
    rules.insert(libc::SYS_clone, clone_rules);
    let deny = program(rules, libc::EPERM as u32)?;
    // clone3 passes flags in memory seccomp cannot inspect; ENOSYS makes libc fall back to clone.
    let clone3 = program(
        BTreeMap::from([(libc::SYS_clone3, vec![])]),
        libc::ENOSYS as u32,
    )?;
    for p in [&deny, &clone3] {
        seccompiler::apply_filter(p).map_err(|e| Failure {
            stage: "seccomp",
            errno: 0,
            message: e.to_string(),
        })?;
    }
    Ok(())
}
