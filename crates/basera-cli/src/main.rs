#[cfg(unix)]
mod agent;
#[cfg(unix)]
mod bench;
#[cfg(unix)]
mod client;
#[cfg(unix)]
mod commands;
#[cfg(unix)]
mod mcp;
#[cfg(unix)]
mod router;
#[cfg(unix)]
mod up;

use basera_platform::{HostReport, ProbeStatus};
use clap::{Parser, Subcommand, ValueEnum};
use std::io::Write;
use std::path::PathBuf;

#[derive(Debug, Parser)]
#[command(
    name = "basera",
    version,
    about = "Run AI agents in isolated, suspendable sandboxes",
    after_help = "Start here:\n  basera up                          start a local daemon\n  basera exec demo -- uname -a       run a command in agent \"demo\" (created on first use)\n  claude mcp add basera -- basera mcp    give Claude Code a sandbox"
)]
struct Cli {
    /// The daemon's control socket. Defaults to /run/basera/basera.sock when it exists,
    /// otherwise ~/.basera/run/basera.sock (where `basera up` listens).
    #[arg(long, global = true, env = "BASERA_SOCKET")]
    socket: Option<PathBuf>,
    /// A remote daemon's API, e.g. https://basera.example.com:7878, instead of the socket.
    #[arg(long, global = true, env = "BASERA_URL")]
    url: Option<String>,
    /// Bearer token for --url (from `basera token create`).
    #[arg(long, global = true, env = "BASERA_TOKEN", hide_env_values = true)]
    token: Option<String>,
    /// Extra CA certificate (PEM) to trust for --url, e.g. a self-signed daemon certificate.
    #[arg(long, global = true, env = "BASERA_CA")]
    ca: Option<PathBuf>,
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
    /// Start a local daemon in the foreground with per-user defaults (state in ~/.basera).
    Up {
        /// Tenant that owns this machine's agents; defaults to your user name.
        #[arg(long)]
        tenant: Option<String>,
        /// Run Light agents even when the host delegates no cgroup for resource limits.
        #[arg(long)]
        allow_without_cgroup: bool,
    },
    /// Run a cluster router: places agents on chunks and forwards their calls.
    Router(Box<RouterArgs>),
    /// Print a pool's secret, derived from the router key: give it to that pool's chunks.
    PoolSecret {
        /// File holding the router key (the routers' `--cluster-secret-file`).
        #[arg(long, env = "BASERA_ROUTER_CLUSTER_SECRET_FILE")]
        cluster_secret_file: PathBuf,
        pool: String,
    },
    /// Report what this host supports: kernel, Landlock ABI, seccomp, cgroups, namespaces, runsc, KVM.
    Doctor {
        /// Print the report as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Run a program in an agent and stream its output; exits with the program's exit code.
    /// The agent is created from the `default` class if it does not exist.
    Exec {
        agent: String,
        /// Extra environment, KEY=VALUE (repeatable).
        #[arg(short, long = "env")]
        env: Vec<String>,
        /// Working directory, relative to /workspace or absolute inside it.
        #[arg(short = 'w', long)]
        cwd: Option<String>,
        /// Kill the program after this many seconds.
        #[arg(long, default_value_t = 300)]
        timeout: u64,
        /// The program and its arguments.
        #[arg(last = true, required = true)]
        command: Vec<String>,
    },
    /// Run Python in an agent's persistent interpreter: `-c CODE`, a file, or stdin.
    Python {
        agent: String,
        #[arg(short = 'c')]
        code: Option<String>,
        file: Option<PathBuf>,
        /// Interpreter context; each keeps its own variables.
        #[arg(long, default_value = "default")]
        context: String,
    },
    /// Copy files between this machine and an agent: `basera cp app.py demo:app.py` or
    /// `basera cp demo:out/report.csv .`
    Cp { source: String, destination: String },
    /// List an agent's background processes.
    Ps { agent: String },
    /// Start a background process in an agent.
    Start {
        agent: String,
        #[arg(last = true, required = true)]
        command: Vec<String>,
    },
    /// Show a background process's output.
    Logs {
        agent: String,
        process: String,
        #[arg(short, long)]
        follow: bool,
    },
    /// Signal a background process (TERM by default).
    Kill {
        agent: String,
        process: String,
        #[arg(short, long, default_value_t = 15)]
        signal: i32,
    },
    /// Call any agent tool with JSON input, e.g. `basera tool demo fs_list '{"recursive":true}'`.
    Tool {
        agent: String,
        tool: String,
        #[arg(default_value = "{}")]
        input: String,
    },
    /// Create an agent.
    New {
        agent: String,
        #[arg(long, default_value = "default")]
        class: String,
    },
    /// Serve the agent tools over MCP on stdin/stdout, for Claude Code, Cursor and other clients.
    Mcp {
        /// Agent the tools act on; created from the `default` class if missing.
        #[arg(long, default_value = "agent")]
        agent: String,
    },
    /// Measure this host end to end: cold start, exec, file tools, interpreter, resume,
    /// throughput and density. Run it on the daemon's host; it creates and deletes bench-* agents.
    Bench {
        /// RuntimeClass to measure: light, or gvisor (needs a root daemon with runsc).
        #[arg(long, default_value = "light")]
        runtime: String,
        /// Samples per latency measurement.
        #[arg(long, default_value_t = 30)]
        samples: usize,
        /// Agents to start concurrently for the density measurement.
        #[arg(long, default_value_t = 100)]
        density: usize,
        /// Concurrent callers for the throughput measurement.
        #[arg(long, default_value_t = 32)]
        concurrency: usize,
        /// Seconds the throughput measurement runs.
        #[arg(long, default_value_t = 5)]
        seconds: u64,
        #[arg(long)]
        json: bool,
    },
    /// Manage API tokens for remote callers (platform admins).
    Token {
        #[command(subcommand)]
        action: TokenAction,
    },
    /// Print the daemon's Prometheus metrics (the same text `GET /metrics` serves).
    Metrics {
        /// Only lines whose metric name contains this text.
        filter: Option<String>,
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

#[derive(Debug, clap::Args)]
pub struct RouterArgs {
    /// File holding the cluster store's Postgres DSN.
    #[arg(long, env = "BASERA_ROUTER_STORE_DSN_FILE")]
    pub store_dsn_file: PathBuf,
    /// File holding the router key: every pool's secret is derived from it.
    #[arg(long, env = "BASERA_ROUTER_CLUSTER_SECRET_FILE")]
    pub cluster_secret_file: PathBuf,
    /// A pool to create or update at start: `shared:<id>[:<tier>,...]` or
    /// `dedicated:<id>:<tenant>`. Repeatable.
    #[arg(long = "pool", env = "BASERA_ROUTER_POOLS", value_delimiter = ' ')]
    pub pools: Vec<String>,
    /// Where snapshots live: `local` (a directory this router serves) or `s3`.
    #[arg(long, env = "BASERA_ROUTER_SNAPSHOTS_KIND")]
    pub snapshots_kind: Option<String>,
    /// The directory of a `local` snapshot store.
    #[arg(long, env = "BASERA_ROUTER_SNAPSHOTS_DIR")]
    pub snapshots_dir: Option<PathBuf>,
    #[arg(long, env = "BASERA_ROUTER_S3_ENDPOINT")]
    pub s3_endpoint: Option<String>,
    #[arg(long, default_value = "us-east-1", env = "BASERA_ROUTER_S3_REGION")]
    pub s3_region: String,
    #[arg(long, env = "BASERA_ROUTER_S3_BUCKET")]
    pub s3_bucket: Option<String>,
    #[arg(long, default_value = "", env = "BASERA_ROUTER_S3_PREFIX")]
    pub s3_prefix: String,
    /// `access_key = ...` and `secret_key = ...` lines.
    #[arg(long, env = "BASERA_ROUTER_S3_CREDENTIALS_FILE")]
    pub s3_credentials_file: Option<PathBuf>,
    #[arg(long, env = "BASERA_ROUTER_S3_PATH_STYLE")]
    pub s3_path_style: bool,
    /// Where lifecycle events go, as `<name>=<url>`: POSTed in order, at least once. The name
    /// keeps the delivery cursor, so keep it stable. Repeatable.
    #[arg(
        long = "event-webhook",
        env = "BASERA_ROUTER_EVENT_WEBHOOKS",
        value_delimiter = ' '
    )]
    pub event_webhooks: Vec<String>,
    /// A secret that signs every webhook body (`X-Basera-Signature: sha256=<hmac>`).
    #[arg(long, env = "BASERA_ROUTER_EVENT_WEBHOOK_SECRET_FILE")]
    pub event_webhook_secret_file: Option<PathBuf>,
    /// How a pool is sized, applied at start: `<pool>=kubernetes:<ns>/<deployment>,min=N,max=N,headroom=N`
    /// or `<pool>=webhook:<url>,...`. Repeatable.
    #[arg(
        long = "pool-scale",
        env = "BASERA_ROUTER_POOL_SCALES",
        value_delimiter = ' '
    )]
    pub pool_scales: Vec<String>,
    /// A secret that signs scale webhook requests (`X-Basera-Signature: sha256=<hmac>`).
    #[arg(long, env = "BASERA_ROUTER_SCALE_WEBHOOK_SECRET_FILE")]
    pub scale_webhook_secret_file: Option<PathBuf>,
    /// Serve per-pool capacity metrics here (`/metrics`), for Prometheus, an HPA or KEDA.
    #[arg(long, env = "BASERA_ROUTER_METRICS_LISTEN")]
    pub metrics_listen: Option<String>,
    /// A TOML file of plugins: `[placement] strategy`, `[[auth.oidc]]`, `[[auth.webhook]]`,
    /// `[[admission.webhook]]`.
    #[arg(long, env = "BASERA_ROUTER_PLUGINS")]
    pub plugins: Option<PathBuf>,
    /// Serve the gateway tool protocol here, like a daemon's `[gateway]`. It checks no
    /// credentials: let only the gateway reach it.
    #[arg(long, env = "BASERA_ROUTER_GATEWAY_LISTEN")]
    pub gateway_listen: Option<String>,
    /// The tenant gateway agents live in.
    #[arg(long, default_value = "gateway", env = "BASERA_ROUTER_GATEWAY_TENANT")]
    pub gateway_tenant: String,
    /// The header naming the agent.
    #[arg(
        long,
        default_value = "x-sandbox-id",
        env = "BASERA_ROUTER_GATEWAY_AGENT_HEADER"
    )]
    pub gateway_agent_header: String,
    /// Where the router serves the Basera API.
    #[arg(long, default_value = "0.0.0.0:7878", env = "BASERA_ROUTER_LISTEN")]
    pub listen: String,
    /// Seconds between reads of the chunk list.
    #[arg(long, default_value_t = 2)]
    pub refresh: u64,
    /// What an agent without resources is placed as.
    #[arg(long, default_value = "250m")]
    pub default_cpu: String,
    #[arg(long, default_value = "256Mi")]
    pub default_memory: String,
    /// A token to register as a platform admin, as `api.admin_token_file` does on a daemon.
    #[arg(long, env = "BASERA_ROUTER_ADMIN_TOKEN_FILE")]
    pub admin_token_file: Option<PathBuf>,
    /// The admin token's tenant.
    #[arg(long, default_value = "admin")]
    pub admin_tenant: String,
    /// Seconds after its lease runs out before a chunk is declared lost.
    #[arg(long, default_value_t = 10)]
    pub lost_after: u64,
    /// Seconds a create or wake with no room waits for a scaled pool below its max to grow; 0
    /// answers 507 at once.
    #[arg(long, env = "BASERA_ROUTER_CAPACITY_WAIT", default_value_t = 20)]
    pub capacity_wait: u64,
}

#[derive(Debug, Subcommand)]
pub enum TokenAction {
    /// Create a token; it is printed once and never shown again.
    Create {
        name: String,
        /// Tenant the token acts as.
        #[arg(long)]
        tenant: String,
        /// Also allow platform-admin actions (RuntimeClasses, quotas, tokens).
        #[arg(long)]
        admin: bool,
        /// Lifetime, e.g. 30d, 12h; never expires when unset.
        #[arg(long)]
        ttl: Option<String>,
    },
    List,
    Revoke {
        id: String,
    },
}

/// `/run/basera/basera.sock` for a system daemon, else the per-user one `basera up` uses.
pub fn default_socket() -> PathBuf {
    let system = PathBuf::from("/run/basera/basera.sock");
    if system.exists() {
        return system;
    }
    user_dir().join("run/basera.sock")
}

pub fn user_dir() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".basera")
}

fn main() -> anyhow::Result<()> {
    // Rust ignores SIGPIPE, which turns `basera events | head` into a panic; a CLI should just
    // stop when its reader goes away.
    #[cfg(unix)]
    // SAFETY: restoring the default disposition before any threads exist.
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_DFL);
    }
    let cli = Cli::parse();
    let socket = cli.socket.unwrap_or_else(default_socket);
    match cli.command {
        Command::Doctor { json } => doctor(json),
        #[cfg(unix)]
        other => {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?;
            let remote = cli.url.map(|u| (u, cli.token, cli.ca));
            let code = rt.block_on(dispatch(socket, remote, other))?;
            // Shut down before exiting so the exit code is the program's, not a panic's.
            drop(rt);
            std::process::exit(code)
        }
        #[cfg(not(unix))]
        _ => {
            let _ = (socket, cli.url, cli.token, cli.ca);
            anyhow::bail!(
                "only `basera doctor` is available on this platform; run Basera in WSL2 or Docker"
            )
        }
    }
}

#[cfg(unix)]
async fn dispatch(
    socket: PathBuf,
    remote: Option<(String, Option<String>, Option<PathBuf>)>,
    cmd: Command,
) -> anyhow::Result<i32> {
    let client = match &remote {
        Some((url, token, ca)) => client::Client::remote(url, token.clone(), ca.as_deref())?,
        None => client::Client::new(socket.clone()),
    };
    match cmd {
        Command::Router(args) => router::run(*args).await.map(|_| 0),
        Command::PoolSecret {
            cluster_secret_file,
            pool,
        } => router::pool_secret(&cluster_secret_file, &pool).map(|_| 0),
        Command::Up {
            tenant,
            allow_without_cgroup,
        } => up::run(socket, tenant, allow_without_cgroup)
            .await
            .map(|_| 0),
        Command::Exec {
            agent,
            env,
            cwd,
            timeout,
            command,
        } => agent::exec(&client, &agent, env, cwd, timeout, command).await,
        Command::Python {
            agent,
            code,
            file,
            context,
        } => agent::python(&client, &agent, code, file, &context).await,
        Command::Cp {
            source,
            destination,
        } => agent::cp(&client, &source, &destination).await.map(|_| 0),
        Command::Ps { agent } => agent::ps(&client, &agent).await.map(|_| 0),
        Command::Start { agent, command } => {
            agent::start(&client, &agent, command).await.map(|_| 0)
        }
        Command::Logs {
            agent,
            process,
            follow,
        } => agent::logs(&client, &agent, &process, follow)
            .await
            .map(|_| 0),
        Command::Kill {
            agent,
            process,
            signal,
        } => agent::kill(&client, &agent, &process, signal)
            .await
            .map(|_| 0),
        Command::Tool { agent, tool, input } => {
            agent::tool(&client, &agent, &tool, &input).await.map(|_| 0)
        }
        Command::New { agent, class } => agent::create(&client, &agent, &class, true)
            .await
            .map(|_| 0),
        Command::Mcp { agent } => mcp::serve(client, agent).await.map(|_| 0),
        Command::Token { action } => commands::token(&client, action).await.map(|_| 0),
        Command::Metrics { filter } => {
            use http_body_util::BodyExt;
            let resp = client.send(hyper::Method::GET, "/metrics", None).await?;
            let body = resp.into_body().collect().await?.to_bytes();
            for line in String::from_utf8_lossy(&body).lines() {
                if filter.as_deref().is_none_or(|f| line.contains(f)) {
                    println!("{line}");
                }
            }
            Ok(0)
        }
        Command::Bench {
            runtime,
            samples,
            density,
            concurrency,
            seconds,
            json,
        } => {
            let opts = bench::Options {
                runtime: &runtime,
                samples,
                density,
                concurrency,
                seconds,
            };
            bench::run(client, opts, json).await.map(|_| 0)
        }
        other => commands::run(client, other).await.map(|_| 0),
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

    #[test]
    fn cli_parses() {
        use clap::CommandFactory;
        Cli::command().debug_assert();
        let c = Cli::try_parse_from([
            "basera", "exec", "demo", "-e", "A=1", "--", "python3", "-c", "print(1)",
        ])
        .unwrap();
        match c.command {
            Command::Exec {
                agent,
                env,
                command,
                ..
            } => {
                assert_eq!(agent, "demo");
                assert_eq!(env, ["A=1"]);
                assert_eq!(command, ["python3", "-c", "print(1)"]);
            }
            other => panic!("{other:?}"),
        }
    }
}
