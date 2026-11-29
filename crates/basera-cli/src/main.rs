use basera_platform::{HostReport, ProbeStatus};
use clap::{Parser, Subcommand};
use std::io::Write;

#[derive(Debug, Parser)]
#[command(
    name = "basera",
    version,
    about = "Run AI agents in isolated, suspendable sandboxes"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Report what this host supports: kernel, Landlock ABI, seccomp, cgroups, namespaces, runsc, KVM.
    Doctor {
        /// Print the report as JSON.
        #[arg(long)]
        json: bool,
    },
}

fn main() -> anyhow::Result<()> {
    match Cli::parse().command {
        Command::Doctor { json } => {
            let report = baserad::host::report();
            let mut out = std::io::stdout().lock();
            if json {
                serde_json::to_writer_pretty(&mut out, &report)?;
                writeln!(out)?;
            } else {
                write_text(&mut out, &report)?;
            }
            Ok(())
        }
    }
}

fn write_text(out: &mut impl Write, r: &HostReport) -> std::io::Result<()> {
    writeln!(out, "{:<20} {} ({})", "os", r.os, r.arch)?;
    writeln!(out, "{:<20} {}", "kernel", r.kernel)?;
    for p in &r.probes {
        let status = match p.status {
            ProbeStatus::Ok => "ok",
            ProbeStatus::Disabled => "disabled",
            ProbeStatus::Missing => "missing",
            ProbeStatus::Unknown => "unknown",
            ProbeStatus::Unsupported => "unsupported",
        };
        writeln!(out, "{:<20} {:<12} {}", p.name, status, p.detail)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use basera_platform::Probe;

    #[test]
    fn text_report() {
        let r = HostReport {
            os: "linux".into(),
            arch: "aarch64".into(),
            kernel: "7.0.12".into(),
            probes: vec![Probe::new("landlock", ProbeStatus::Ok, "ABI 7")],
        };
        let mut buf = Vec::new();
        write_text(&mut buf, &r).unwrap();
        let s = String::from_utf8(buf).unwrap();
        assert!(s.contains("linux (aarch64)"));
        assert!(
            s.lines()
                .any(|l| l.starts_with("landlock") && l.contains("ok") && l.ends_with("ABI 7"))
        );
    }
}
