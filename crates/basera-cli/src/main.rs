#[cfg(unix)]
mod client;
#[cfg(unix)]
mod commands;

use basera_platform::{HostReport, ProbeStatus};
use clap::{Parser, Subcommand, ValueEnum};
use std::io::Write;
use std::path::PathBuf;

#[derive(Debug, Parser)]
#[command(
    name = "basera",
    version,
    about = "Run AI agents in isolated, suspendable sandboxes"
)]
struct Cli {
    /// The daemon's control socket.
    #[arg(
        long,
        global = true,
        env = "BASERA_SOCKET",
        default_value = "/run/basera/basera.sock"
    )]
    socket: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum Output {
    Table,
    Yaml,
    Json,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Report what this host supports: kernel, Landlock ABI, seccomp, cgroups, namespaces, runsc, KVM.
    Doctor {
        /// Print the report as JSON.
        #[arg(long)]
        json: bool,
    },
    /// List the kinds the daemon serves.
    ApiResources,
    /// Create or update objects from a YAML file (`-` for stdin); documents are separated by `---`.
    Apply {
        #[arg(short, long)]
        filename: PathBuf,
    },
    /// Show objects of a kind (plural, kind, or plural.group).
    Get {
        resource: String,
        name: Option<String>,
        #[arg(short, long, value_enum, default_value_t = Output::Table)]
        output: Output,
    },
    /// Delete one object.
    Delete { resource: String, name: String },
    /// Show an object's journal. Defaults to agents.
    Events {
        name: String,
        /// Kind of the object, if not an agent.
        #[arg(long, default_value = "agents")]
        resource: String,
        /// Only entries after this per-object sequence number.
        #[arg(long, default_value_t = 0)]
        since: i64,
        /// Journal of a deleted object.
        #[arg(long)]
        uid: Option<String>,
        /// Keep streaming new entries.
        #[arg(short, long)]
        follow: bool,
    },
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Command::Doctor { json } => doctor(json),
        #[cfg(unix)]
        other => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(commands::run(client::Client::new(cli.socket), other)),
        #[cfg(not(unix))]
        _ => anyhow::bail!("only `basera doctor` is available on this platform"),
    }
}

fn doctor(json: bool) -> anyhow::Result<()> {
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
