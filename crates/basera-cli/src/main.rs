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
mod pipe;
#[cfg(unix)]
mod router;
#[cfg(unix)]
mod shell;
#[cfg(unix)]
mod up;

use basera_platform::{HostReport, ProbeStatus};
use clap::{Parser, Subcommand, ValueEnum};
use std::io::Write;
use std::path::PathBuf;

/// The top-level help, grouped by what you want to do. `grouped_help_lists_every_command` keeps
/// it in step with the commands below.
const HELP_TEMPLATE: &str = "\
{about-with-newline}
{usage-heading} {usage}

Getting started:
  up             Start a local daemon (state in ~/.basera)
  doctor         Check what this host supports

Run code in an agent:
  exec           Run a command and stream its output (-i: your stdin, -it: a terminal)
  run            Copy a local script in and run it (python, node, bash, perl, C, ...)
  python         Run Python in the agent's persistent interpreter
  shell          Open an interactive terminal in an agent
  start          Start a background process
  ps             List background processes
  logs           Show a background process's output
  kill           Signal a background process
  cp             Copy files in or out of an agent
  display        See and drive an agent's display: screenshots, mouse and keyboard
  recording      What an agent did on its display, step by step, or all of it as a tar
  tool           Call any agent tool with JSON input

Manage agents:
  new            Create an agent
  ls             List agents and their phases
  status         Show one agent: phase, class, resources, recent events
  suspend        Suspend an agent (files kept; memory too on gVisor)
  freeze         Freeze an agent in place, memory kept, until resumed
  resume         Resume an agent and wait until it answers
  rm             Delete agents
  events         Show an agent's journal: everything it did
  ports          Expose an agent's server ports by slug or path
  port-forward   Reach a port inside an agent from a local port
  snapshot       Save an agent under a name (files; memory too on gVisor)
  snapshots      List or delete an agent's snapshots; restore agents after losing the database
  rollback       Put an agent back to one of its snapshots
  fork           Start a new agent from another agent, as it is now or from a snapshot

Any resource (YAML, like kubectl):
  apply          Create or update objects from a YAML file
  get            List or show objects of any kind
  delete         Delete one object
  api-resources  List the kinds the daemon serves

Integrations:
  mcp            Serve an agent's tools over MCP (Claude Code, Cursor, ...)

Operate:
  token          Create, list and revoke API tokens
  metrics        Print the daemon's Prometheus metrics
  bench          Measure this host end to end

Cluster mode:
  router         Run a cluster router
  pool-secret    Print a pool's secret for its chunks

Run `basera <command> --help` for a command's options and examples.

Options:
{options}{after-help}";

#[derive(Debug, Parser)]
#[command(
    name = "basera",
    version,
    about = "Run AI agents in isolated, suspendable sandboxes",
    help_template = HELP_TEMPLATE,
    after_help = "Start here:
  basera up                                    start a local daemon
  basera exec demo -- python3 -c 'print(42)'   run a command in agent \"demo\" (created on first use)
  basera run demo analyze.py                   copy a script in and run it
  basera ls                                    see your agents
  claude mcp add basera -- basera mcp          give Claude Code a sandbox"
)]
struct Cli {
    /// The daemon's control socket. Defaults to /run/basera/basera.sock when it exists,
    /// otherwise ~/.basera/run/basera.sock (where `basera up` listens).
    #[arg(
        long,
        global = true,
        env = "BASERA_SOCKET",
        help_heading = "Connection"
    )]
    socket: Option<PathBuf>,
    /// A remote daemon's or router's API, e.g. https://basera.example.com:7878, instead of the
    /// socket.
    #[arg(long, global = true, env = "BASERA_URL", help_heading = "Connection")]
    url: Option<String>,
    /// Bearer token for --url (from `basera token create`).
    #[arg(
        long,
        global = true,
        env = "BASERA_TOKEN",
        hide_env_values = true,
        help_heading = "Connection"
    )]
    token: Option<String>,
    /// Extra CA certificate (PEM) to trust for --url, e.g. a self-signed daemon certificate.
    #[arg(long, global = true, env = "BASERA_CA", help_heading = "Connection")]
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
pub enum PortsAction {
    /// List the agent's exposed ports (the default).
    Ls,
    /// Expose a port the agent listens on (127.0.0.1 inside is enough).
    Expose {
        /// The port inside the agent.
        port: u16,
        /// A DNS label for `<slug>.<preview domain>`; derived from the agent and port if omitted.
        #[arg(long)]
        slug: Option<String>,
        /// Reachable without a Basera token (the app does its own auth).
        #[arg(long)]
        public: bool,
    },
    /// Stop exposing a port.
    Rm {
        /// The port inside the agent.
        port: u16,
    },
}

#[derive(Debug, Subcommand)]
pub enum DisplayAction {
    /// Whether the display is up, and its size (the default).
    Status,
    /// Save what the display shows as an image.
    Screenshot {
        /// The file to write, or - for stdout.
        #[arg(short, long)]
        output: PathBuf,
        /// png (the default) or jpeg.
        #[arg(long, value_enum, default_value_t = ImageKind::Png)]
        format: ImageKind,
        /// JPEG quality, 1 to 100.
        #[arg(long, value_parser = clap::value_parser!(u8).range(1..=100))]
        quality: Option<u8>,
        /// Fit inside xga (1024x768), wxga (1280x800) or a longest edge in pixels.
        #[arg(long)]
        scale_to: Option<String>,
        /// Only this rectangle of the display: x,y,width,height in display pixels.
        #[arg(long)]
        region: Option<String>,
    },
    /// The open windows: title, position, size and focus, top first.
    Windows,
    /// What the programs say is on the screen, from their accessibility tree: role, name, box
    /// and the node id that act's a11y_invoke and a11y_focus take.
    Find {
        /// Only this role: button, link, entry, ...
        #[arg(long)]
        role: Option<String>,
        /// Only names containing this, any case.
        #[arg(long)]
        name: Option<String>,
        /// Only things a person acts on.
        #[arg(long)]
        interactive: bool,
        /// Only what shows on the screen.
        #[arg(long)]
        visible: bool,
    },
    /// The text on the screen, read with OCR, each word with its box; with --find, where it is.
    Text {
        /// Text to find, any case.
        #[arg(long)]
        find: Option<String>,
        /// Only this rectangle of the display: x,y,width,height.
        #[arg(long)]
        region: Option<String>,
    },
    /// Save a screenshot with numbered boxes on what to act on, and list the boxes; act's
    /// {"type": "click", "mark": N} clicks one.
    Marks {
        /// The file to write, or - for stdout.
        #[arg(short, long)]
        output: PathBuf,
        /// all (the default), a11y or ocr.
        #[arg(long, default_value = "all")]
        from: String,
        /// Fit inside xga (1024x768), wxga (1280x800) or a longest edge in pixels.
        #[arg(long)]
        scale_to: Option<String>,
    },
    /// Run mouse and keyboard actions in order, given as JSON: a list, or {"actions": [...]}.
    Act {
        /// The actions; read from --file, or else stdin, when absent.
        actions: Option<String>,
        /// A file holding the actions.
        #[arg(long, conflicts_with = "actions")]
        file: Option<PathBuf>,
        /// Where to write the image a last `screenshot` action takes.
        #[arg(short, long)]
        output: Option<PathBuf>,
    },
    /// Wait until the agent holds its display again after a handoff: prints how it ended.
    Wait {
        /// How long to wait at most, e.g. 10m; waits on past 5 minutes by asking again.
        #[arg(long, default_value = "30m")]
        timeout: String,
    },
    /// Who may give the display input; with a holder, give it to them.
    Control {
        /// shared (the agent and people in live views), agent, or human.
        #[arg(value_enum)]
        holder: Option<HolderKind>,
        /// Why, shown to the person.
        #[arg(long)]
        message: Option<String>,
        /// For human: when it returns to the agent, e.g. 10m (default 10 minutes).
        #[arg(long)]
        timeout: Option<String>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum HolderKind {
    Shared,
    Agent,
    Human,
}

#[derive(Debug, Subcommand)]
pub enum RecordingAction {
    /// The recorded steps, oldest first (the default).
    Ls {
        /// At most this many.
        #[arg(long, default_value_t = 100)]
        limit: usize,
    },
    /// All of it as a tar: steps.jsonl and frames/<id>.jpg.
    Export {
        /// The file to write, or - for stdout.
        #[arg(short, long)]
        output: PathBuf,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum ImageKind {
    Png,
    Jpeg,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Start a local daemon in the foreground with per-user defaults (state in ~/.basera).
    #[command(
        long_about = "Start a local daemon in the foreground with per-user defaults: state in \
~/.basera, the API on ~/.basera/run/basera.sock, Light sandboxes owned by your user. Leave it \
running and use the other commands from another terminal.",
        after_help = "Examples:
  basera up
  basera up --tenant alice
  basera up --allow-without-cgroup     # no cgroup delegation: run Light agents without limits"
    )]
    Up {
        /// Tenant that owns this machine's agents; defaults to your user name.
        #[arg(long)]
        tenant: Option<String>,
        /// Run Light agents even when the host delegates no cgroup for resource limits.
        #[arg(long)]
        allow_without_cgroup: bool,
    },
    /// Run a cluster router: places agents on chunks and forwards their calls.
    #[command(after_help = "Examples:
  basera router --store-dsn-file /etc/basera/dsn --cluster-secret-file /etc/basera/key
  basera router --store-dsn-file dsn --cluster-secret-file key --pool shared:default \\
      --pool-scale 'default=kubernetes:basera/basera-chunk,min=1,max=10,headroom=1'

The Helm chart (mode=cluster) runs this for you; see docs/INSTALL.md.")]
    Router(Box<RouterArgs>),
    /// Print a pool's secret, derived from the router key: give it to that pool's chunks.
    #[command(after_help = "Example:
  basera pool-secret org-a --cluster-secret-file router.key > org-a.secret")]
    PoolSecret {
        /// File holding the router key (the routers' `--cluster-secret-file`).
        #[arg(long, env = "BASERA_ROUTER_CLUSTER_SECRET_FILE")]
        cluster_secret_file: PathBuf,
        /// The pool's id.
        pool: String,
    },
    /// Report what this host supports: kernel, Landlock ABI, seccomp, cgroups, namespaces, runsc, KVM.
    #[command(after_help = "Examples:
  basera doctor
  basera doctor --json
  basera doctor --accelerators
  basera doctor --accelerators --driver 615.78.08              # before a driver upgrade
  basera doctor --accelerators --runsc /opt/runsc-new/runsc    # before a Basera upgrade

With --accelerators it exits 1 when a class has devices that no runsc checked can drive.")]
    Doctor {
        /// Print the report as JSON.
        #[arg(long)]
        json: bool,
        /// Report each accelerator class instead: its devices, the host's driver, and which
        /// runsc drives them.
        #[arg(long)]
        accelerators: bool,
        /// Check this runsc instead of the daemon's own.
        #[arg(long, requires = "accelerators")]
        runsc: Option<PathBuf>,
        /// Check this driver version instead of the host's.
        #[arg(long, requires = "accelerators")]
        driver: Option<String>,
        /// The daemon's configuration, for its accelerator and runsc settings.
        #[arg(long, env = "BASERA_CONFIG")]
        config: Option<PathBuf>,
    },
    /// Run a command in an agent and stream its output; exits with the command's exit code.
    #[command(
        long_about = "Run a command in an agent and stream its output; `basera` exits with the \
command's exit code. Any program the sandbox has works: python3, node, bash, gcc, git, ... The \
agent is created from the `default` class if it does not exist. Put the command after `--`.",
        after_help = "Examples:
  basera exec demo -- python3 -c 'print(6 * 7)'
  basera exec demo -- node -e 'console.log(process.version)'
  basera exec demo -w src -e DEBUG=1 -- make test
  basera exec demo --timeout 10 -- sh -c 'echo $HOSTNAME; ls -la'
  basera exec -it demo -- bash              # an interactive terminal, like docker exec -it
  basera exec -t demo -- top -b -n 1        # a terminal for output, no keyboard
  basera exec -i demo -- sh -c 'cat > a.tgz' < a.tgz    # your stdin, byte for byte"
    )]
    Exec {
        /// Send your stdin to the program: byte for byte without -t, as keys with -t.
        #[arg(short, long)]
        interactive: bool,
        /// Run the program in a terminal (colours, ^C, window size), like `basera shell`.
        #[arg(short, long)]
        tty: bool,
        /// The agent; created from the `default` class on first use.
        agent: String,
        /// Extra environment, KEY=VALUE (repeatable).
        #[arg(short, long = "env")]
        env: Vec<String>,
        /// Working directory, relative to /workspace or absolute inside it.
        #[arg(short = 'w', long)]
        cwd: Option<String>,
        /// Kill the command after this many seconds (default 300); not with -i or -t.
        #[arg(long)]
        timeout: Option<u64>,
        /// The program and its arguments, after `--`.
        #[arg(last = true, required = true)]
        command: Vec<String>,
    },
    /// Copy a local script into an agent and run it, picking the interpreter from its extension.
    #[command(
        long_about = "Copy a local file into the agent's /workspace and run it, picking the \
interpreter from its extension:

  .py python3   .js .mjs .cjs node   .ts node (needs Node 22.6+)   .sh bash
  .pl perl      .rb ruby   .php php   .go go run   .lua lua   .c cc   .cpp c++

The official image has python3, node 20, bash, perl and gcc/g++. Other languages need an image \
or host that has them (see `spec.image`), or name the program with --with. Arguments after `--` \
go to the script; `basera` exits with its exit code.",
        after_help = "Examples:
  basera run demo analyze.py
  basera run demo build.sh -- --release
  basera run demo server.js -e PORT=8000
  basera run demo job --with 'python3 -u'"
    )]
    Run {
        /// The agent; created from the `default` class on first use.
        agent: String,
        /// The local file to copy in and run.
        file: PathBuf,
        /// Program to run the file with, instead of choosing by extension (e.g. `python3 -u`).
        #[arg(long = "with", value_name = "PROGRAM")]
        with: Option<String>,
        /// Extra environment, KEY=VALUE (repeatable).
        #[arg(short, long = "env")]
        env: Vec<String>,
        /// Kill the script after this many seconds.
        #[arg(long, default_value_t = 300)]
        timeout: u64,
        /// Arguments for the script, after `--`.
        #[arg(last = true)]
        args: Vec<String>,
    },
    /// Open an interactive terminal in an agent.
    #[command(
        long_about = "Open an interactive terminal in an agent: a shell by default, or the program after `--`. Keys like ^C and ^Z reach the remote program, and the terminal follows your window size. Piped input works too; the command then runs until it exits. `basera` exits with the remote program's exit code.",
        after_help = "Examples:
  basera shell demo
  basera shell demo -- python3
  basera shell demo -w src -- bash -l
  printf 'echo hi\\nexit\\n' | basera shell demo"
    )]
    Shell {
        /// The agent; created from the `default` class on first use.
        agent: String,
        /// Working directory, relative to /workspace or absolute inside it.
        #[arg(short = 'w', long)]
        cwd: Option<String>,
        /// The program and its arguments, after `--`; a shell when absent.
        #[arg(last = true)]
        command: Vec<String>,
    },
    /// Run Python in the agent's persistent interpreter; variables and imports survive between calls.
    #[command(
        long_about = "Run Python in the agent's persistent interpreter: variables, imports and \
open files survive between calls, like a notebook. Give the code with -c, as a file, or on stdin. \
Use --context for separate sessions in one agent. Other languages run through `basera exec` or \
`basera run`.",
        after_help = "Examples:
  basera python demo -c 'import pandas as pd; df = pd.DataFrame({\"x\": [1, 2, 3]})'
  basera python demo -c 'df.x.sum()'          # 6: df is still there
  basera python demo notebook_cell.py
  echo 'print(1 + 1)' | basera python demo
  basera python demo --context scratch -c 'x = 1'"
    )]
    Python {
        /// The agent; created from the `default` class on first use.
        agent: String,
        /// Code to run.
        #[arg(short = 'c', value_name = "CODE")]
        code: Option<String>,
        /// A local Python file to run (stdin when neither -c nor a file is given).
        file: Option<PathBuf>,
        /// Interpreter context; each keeps its own variables.
        #[arg(long, default_value = "default")]
        context: String,
    },
    /// Copy a file between this machine and an agent's /workspace.
    #[command(after_help = "Examples:
  basera cp app.py demo:app.py          # into the agent
  basera cp data.csv demo:inputs/       # into a directory, keeping the name
  basera cp demo:out/report.csv .       # out of the agent")]
    Cp {
        /// Where to copy from: a local path, or AGENT:PATH.
        source: String,
        /// Where to copy to: a local path, or AGENT:PATH.
        destination: String,
    },
    /// List an agent's background processes.
    #[command(after_help = "Example:
  basera ps demo")]
    Ps {
        /// The agent.
        agent: String,
    },
    /// Start a background process in an agent and print its id.
    #[command(after_help = "Examples:
  basera start demo -- python3 -m http.server 8000
  basera start demo -- sh -c 'while true; do date; sleep 5; done'")]
    Start {
        /// The agent; created from the `default` class on first use.
        agent: String,
        /// The program and its arguments, after `--`.
        #[arg(last = true, required = true)]
        command: Vec<String>,
    },
    /// Show a background process's output.
    #[command(after_help = "Examples:
  basera logs demo p-1
  basera logs demo p-1 -f       # keep following until it exits")]
    Logs {
        /// The agent.
        agent: String,
        /// The process id, from `basera start` or `basera ps`.
        process: String,
        /// Keep following the output until the process exits.
        #[arg(short, long)]
        follow: bool,
    },
    /// List, expose or revoke the ports an agent serves to callers outside it.
    #[command(after_help = "Examples:
  basera ports demo                              # list
  basera ports demo expose 8000                  # https://<slug>.<preview domain>
  basera ports demo expose 3000 --slug docs --public
  basera ports demo rm 3000")]
    Ports {
        /// The agent.
        agent: String,
        #[command(subcommand)]
        action: Option<PortsAction>,
    },
    /// See and drive an agent's display: its status, a screenshot, mouse and keyboard actions.
    #[command(
        long_about = "See and drive the display of an agent created with spec.display: \
its status, a screenshot, or mouse and keyboard actions run in order. Coordinates are display \
pixels. Actions: move, click, mouse_down, mouse_up, drag, scroll, type, key, wait, cursor, and \
screenshot as the last one.",
        after_help = "Examples:
  basera display desk                                   # status
  basera display desk screenshot -o screen.png
  basera display desk screenshot -o screen.jpg --format jpeg --quality 70
  basera display desk act '[{\"type\":\"click\",\"x\":200,\"y\":120},{\"type\":\"type\",\"text\":\"hello\"}]'
  basera display desk act --file steps.json -o after.png
  basera display desk control human --message 'solve the CAPTCHA' --timeout 5m
  basera display desk control agent                      # hand it back"
    )]
    Display {
        /// The agent.
        agent: String,
        #[command(subcommand)]
        action: Option<DisplayAction>,
    },
    /// An agent's display recording (`spec.recording`): its steps, or all of it as a tar.
    #[command(after_help = "Examples:
  basera recording desk                         # the steps
  basera recording desk export -o desk.tar
  basera recording desk --uid 0193f0c2-... ls   # an agent deleted since")]
    Recording {
        /// The agent.
        agent: String,
        /// The uid of an agent deleted since.
        #[arg(long)]
        uid: Option<String>,
        #[command(subcommand)]
        action: Option<RecordingAction>,
    },
    /// Reach a port inside an agent from a local port, like `kubectl port-forward`.
    #[command(
        long_about = "Listen on 127.0.0.1 and tunnel each connection to a port on the agent's own \
loopback, until Ctrl-C. The port needn't be exposed: this is your own access, like exec. Give \
LOCAL:REMOTE, or one port for both; LOCAL 0 picks a free port.",
        after_help = "Examples:
  basera port-forward demo 8000              # localhost:8000 reaches port 8000 in demo
  basera port-forward demo 15432:5432        # a database inside, on local port 15432"
    )]
    PortForward {
        /// The agent.
        agent: String,
        /// LOCAL:REMOTE, or one port for both.
        ports: String,
    },
    /// Signal a background process (TERM by default).
    #[command(after_help = "Examples:
  basera kill demo p-1
  basera kill demo p-1 -s 9")]
    Kill {
        /// The agent.
        agent: String,
        /// The process id, from `basera start` or `basera ps`.
        process: String,
        /// Signal number.
        #[arg(short, long, default_value_t = 15)]
        signal: i32,
    },
    /// Call any agent tool with JSON input and print its JSON output.
    #[command(
        long_about = "Call any agent tool with JSON input and print its JSON output. The 14 tools: \
exec, fs_read, fs_write, fs_list, fs_stat, fs_exists, fs_remove, fs_move, process_start, \
process_get, process_list, process_logs, process_kill, interpreter_run.",
        after_help = "Examples:
  basera tool demo fs_list '{\"recursive\": true}'
  basera tool demo fs_stat '{\"path\": \"app.py\"}'
  basera tool demo exec '{\"program\": \"uname\", \"args\": [\"-a\"]}'"
    )]
    Tool {
        /// The agent; created from the `default` class on first use.
        agent: String,
        /// The tool's name.
        tool: String,
        /// The tool's input as JSON.
        #[arg(default_value = "{}")]
        input: String,
    },
    /// Create an agent (commands that run code also create one on first use).
    #[command(after_help = "Examples:
  basera new demo
  basera new researcher --class gvisor-default

For a policy, resources or an image, write an Agent in YAML and `basera apply -f` it.")]
    New {
        /// The agent's name.
        agent: String,
        /// The AgentClass to create it from.
        #[arg(long, default_value = "default")]
        class: String,
    },
    /// List agents: name, phase, class and age.
    #[command(
        visible_alias = "agents",
        after_help = "Examples:
  basera ls
  basera ls -o json"
    )]
    Ls {
        /// Output format.
        #[arg(short, long, value_enum, default_value_t = Output::Table)]
        output: Output,
    },
    /// Show one agent: phase, class, resources, timers and its latest journal entries.
    #[command(after_help = "Examples:
  basera status demo
  basera status demo -o yaml")]
    Status {
        /// The agent.
        agent: String,
        /// Output format; json and yaml print the whole object.
        #[arg(short, long, value_enum, default_value_t = Output::Table)]
        output: Output,
    },
    /// Suspend an agent: its processes stop and its files stay (memory too, on gVisor).
    #[command(
        long_about = "Suspend an agent: set its desired state to Suspended. Its processes stop \
and its files stay; on gVisor its memory is checkpointed too. Calls are refused until \
`basera resume`. Idle agents also suspend on their own after `suspendAfter`.",
        after_help = "Examples:
  basera suspend demo
  basera suspend demo --no-wait"
    )]
    Suspend {
        /// The agent.
        agent: String,
        /// Return as soon as the change is accepted instead of waiting for Suspended.
        #[arg(long)]
        no_wait: bool,
    },
    /// Freeze an agent in place: its processes pause and its memory stays, so it resumes at once.
    #[command(
        long_about = "Freeze an agent in place: set its desired state to Frozen. Its processes \
pause with their memory kept, so `basera resume` thaws it at once. Calls are refused meanwhile. \
After `suspendAfter`, or sooner when its node needs the room, it is suspended. On a runtime \
that can't freeze it is suspended at once.",
        after_help = "Examples:
  basera freeze demo
  basera freeze demo --suspend-after 10m"
    )]
    Freeze {
        /// The agent.
        agent: String,
        /// How long it stays frozen before it is suspended, e.g. 10m; sets its suspendAfter.
        #[arg(long)]
        suspend_after: Option<String>,
    },
    /// Resume an agent and wait until it answers.
    #[command(after_help = "Examples:
  basera resume demo")]
    Resume {
        /// The agent.
        agent: String,
    },
    /// Delete agents and their workspaces.
    #[command(after_help = "Examples:
  basera rm demo
  basera rm job-1 job-2 job-3")]
    Rm {
        /// The agents to delete.
        #[arg(required = true)]
        agents: Vec<String>,
    },
    /// Serve an agent's tools over MCP on stdin/stdout, for Claude Code, Cursor and other clients.
    #[command(after_help = "Examples:
  claude mcp add basera -- basera mcp --agent my-project
  claude mcp add basera -- docker exec -i basera basera mcp --agent my-project")]
    Mcp {
        /// Agent the tools act on; created from the `default` class if missing.
        #[arg(long, default_value = "agent")]
        agent: String,
    },
    /// Measure this host end to end: cold start, exec, file tools, interpreter, resume,
    /// throughput and density.
    #[command(
        long_about = "Measure this host end to end: cold start, exec, file tools, interpreter, \
resume, throughput and density. Run it on the daemon's host; it creates and deletes bench-* \
agents and takes about 30 seconds.",
        after_help = "Examples:
  basera bench
  basera bench --runtime gvisor
  basera bench --json > bench.json"
    )]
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
        /// Print the results as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Create, list and revoke API tokens for remote callers (platform admins).
    #[command(after_help = "Examples:
  basera token create ci --tenant acme --ttl 30d
  basera token list
  basera token revoke tok_123")]
    Token {
        #[command(subcommand)]
        action: TokenAction,
    },
    /// Save an agent's files, and its memory on gVisor, as a named snapshot.
    #[command(
        long_about = "Save an agent's files as a named snapshot in the snapshot store, with its \
memory and processes on gVisor (the agent pauses while it is checkpointed). Snapshots are kept \
until deleted, or until `spec.snapshots.keep` newer ones exist. Roll back to one with `basera \
rollback`, or start a new agent from one with `basera fork`. Needs [snapshots] configured.",
        after_help = "Examples:
  basera snapshot demo before-upgrade
  basera snapshot demo files --no-memory
  basera snapshots ls demo"
    )]
    Snapshot {
        /// The agent.
        agent: String,
        /// The snapshot's name: lowercase letters, digits and '-'.
        name: String,
        /// Keep its files only, never its memory: a rollback to it starts the agent fresh.
        #[arg(long)]
        no_memory: bool,
    },
    /// List or delete an agent's snapshots, or recreate agents after losing the database.
    #[command(
        long_about = "List or delete an agent's named snapshots. `restore` recreates agents from \
the snapshot store after the daemon lost its database (basera.db, platform admins): each suspend \
snapshot carries its agent's record, so the agents come back as Suspended with their uid, spec, \
class and tenant policy, and wake from the snapshot on their next call. An agent that exists is \
never overwritten. Needs [snapshots] configured.",
        after_help = "Examples:
  basera snapshots ls demo
  basera snapshots rm demo before-upgrade
  basera snapshots restore --all --dry-run   # what would come back
  basera snapshots restore --all
  basera snapshots restore researcher acme/notebook"
    )]
    Snapshots {
        #[command(subcommand)]
        action: SnapshotsAction,
    },
    /// Put an agent back to one of its snapshots: files, and memory on gVisor.
    #[command(
        long_about = "Put an agent back to one of its named snapshots, in place: it keeps its \
name and uid, its files become the snapshot's, and on gVisor its memory and processes too. A \
running agent is stopped and started again from the snapshot. The journal records the rollback.",
        after_help = "Examples:
  basera rollback demo before-upgrade"
    )]
    Rollback {
        /// The agent.
        agent: String,
        /// The snapshot to go back to.
        snapshot: String,
    },
    /// Start a new agent from another agent as it is now, or from one of its snapshots (its files, and memory on gVisor).
    #[command(
        long_about = "Create a new agent with AGENT's spec that starts from one of AGENT's \
snapshots: its files, and on gVisor its memory and processes. The new agent has its own uid and \
journal; nothing it does reaches AGENT. Without --snapshot, NEW starts from AGENT as it is now \
(a snapshot taken for the fork and deleted once NEW has it).",
        after_help = "Examples:
  basera fork demo demo-try --snapshot before-upgrade
  basera fork demo demo-copy"
    )]
    Fork {
        /// The agent to fork.
        agent: String,
        /// The new agent's name.
        new: String,
        /// Which of AGENT's snapshots to start from; AGENT as it is now when omitted.
        #[arg(long)]
        snapshot: Option<String>,
        /// Make this many copies, NEW-1 to NEW-N, from one snapshot, started at once.
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=32))]
        count: Option<u32>,
    },
    /// Print the daemon's Prometheus metrics (the same text `GET /metrics` serves).
    #[command(after_help = "Examples:
  basera metrics
  basera metrics tool_call")]
    Metrics {
        /// Only lines whose metric name contains this text.
        filter: Option<String>,
    },
    /// List the kinds the daemon serves.
    #[command(after_help = "Example:
  basera api-resources")]
    ApiResources,
    /// Create or update objects from a YAML file (`-` for stdin); documents are separated by `---`.
    #[command(after_help = "Examples:
  basera apply -f researcher.yaml
  cat agents.yaml | basera apply -f -")]
    Apply {
        /// The YAML file, or `-` for stdin.
        #[arg(short, long)]
        filename: PathBuf,
    },
    /// List or show objects of any kind (plural, kind, or plural.group).
    #[command(after_help = "Examples:
  basera get agents
  basera get agentclasses default -o yaml
  basera get notebooks.example.com")]
    Get {
        /// The kind: plural, kind, or plural.group.
        resource: String,
        /// One object's name; every object when omitted.
        name: Option<String>,
        /// Output format.
        #[arg(short, long, value_enum, default_value_t = Output::Table)]
        output: Output,
    },
    /// Delete one object of any kind.
    #[command(after_help = "Examples:
  basera delete agentclass old-class
  basera delete policy strict")]
    Delete {
        /// The kind: plural, kind, or plural.group.
        resource: String,
        /// The object's name.
        name: String,
    },
    /// Show an object's journal: every tool call, file write, process and denial. Defaults to agents.
    #[command(after_help = "Examples:
  basera events demo
  basera events demo -f                 # keep streaming
  basera events demo --since 120
  basera events default --resource agentclasses")]
    Events {
        /// The object's name.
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
    /// The S3-compatible endpoint, e.g. https://s3.us-east-1.amazonaws.com.
    #[arg(long, env = "BASERA_ROUTER_S3_ENDPOINT")]
    pub s3_endpoint: Option<String>,
    /// The bucket's region.
    #[arg(long, default_value = "us-east-1", env = "BASERA_ROUTER_S3_REGION")]
    pub s3_region: String,
    /// The bucket snapshots go to.
    #[arg(long, env = "BASERA_ROUTER_S3_BUCKET")]
    pub s3_bucket: Option<String>,
    /// A key prefix inside the bucket.
    #[arg(long, default_value = "", env = "BASERA_ROUTER_S3_PREFIX")]
    pub s3_prefix: String,
    /// `access_key = ...` and `secret_key = ...` lines.
    #[arg(long, env = "BASERA_ROUTER_S3_CREDENTIALS_FILE")]
    pub s3_credentials_file: Option<PathBuf>,
    /// Address the bucket as a path (MinIO and most self-hosted stores) instead of a host.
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
    /// A secret that signs every webhook body the Standard Webhooks way (`webhook-signature`);
    /// `whsec_<base64>` is decoded, anything else used as is.
    #[arg(long, env = "BASERA_ROUTER_EVENT_WEBHOOK_SECRET_FILE")]
    pub event_webhook_secret_file: Option<PathBuf>,
    /// Keep every agent's audit trail (its journal, shipped by the chunks) in the cluster store,
    /// readable at `/cluster/v1/audit`.
    #[arg(long, env = "BASERA_ROUTER_AUDIT")]
    pub audit: bool,
    /// Also send the audit trail to the event webhooks, as CloudEvents. Turns on `--audit`.
    #[arg(long, env = "BASERA_ROUTER_EVENT_WEBHOOK_AUDIT")]
    pub event_webhook_audit: bool,
    /// The name this cluster goes by in events' `source`: `basera://<name>/<tenant>/<agent>`.
    #[arg(long, env = "BASERA_ROUTER_CLUSTER_NAME", default_value = "basera")]
    pub cluster_name: String,
    /// How a pool is sized, applied at start: `<pool>=kubernetes:<ns>/<deployment>,min=N,max=N,headroom=N`
    /// or `<pool>=webhook:<url>,...`. Repeatable.
    #[arg(
        long = "pool-scale",
        env = "BASERA_ROUTER_POOL_SCALES",
        value_delimiter = ' '
    )]
    pub pool_scales: Vec<String>,
    /// A secret that signs scale webhook requests the Standard Webhooks way.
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
    /// What an agent without resources is placed as (CPU).
    #[arg(long, default_value = "250m")]
    pub default_cpu: String,
    /// What an agent without resources is placed as (memory).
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
    /// Seconds an agent waits for its lost chunk before it wakes elsewhere from its last backup
    /// (or, without one, fails).
    #[arg(long, default_value_t = 900)]
    pub move_after: u64,
    /// Seconds the snapshots of copies rescued from returning chunks are kept.
    #[arg(long, default_value_t = 7 * 86400)]
    pub rescue_retention: u64,
    /// Seconds an agent stays suspended on its chunk before it is released to the snapshot store,
    /// freeing the chunk's disk; it then wakes from the store on any chunk. 0 keeps every copy.
    #[arg(long, default_value_t = 86400)]
    pub release_suspended_after: u64,
    /// Seconds between sweeps that delete snapshots no agent or named snapshot refers to; 0
    /// turns them off.
    #[arg(long, default_value_t = 3600)]
    pub snapshot_gc_every: u64,
    /// Seconds an unreferenced snapshot must be old before a sweep deletes it.
    #[arg(long, default_value_t = 86400)]
    pub snapshot_gc_grace: u64,
    /// Seconds a create or wake with no room waits for a scaled pool below its max to grow; 0
    /// answers 507 at once.
    #[arg(long, env = "BASERA_ROUTER_CAPACITY_WAIT", default_value_t = 20)]
    pub capacity_wait: u64,
    /// Serve exposed ports at `<slug>.<domain>` (point `*.<domain>` at the routers).
    #[arg(long, env = "BASERA_PREVIEW_DOMAIN")]
    pub preview_domain: Option<String>,
    /// Seconds a stopping router (SIGTERM) keeps serving after `/readyz` fails, while load
    /// balancers stop sending to it.
    #[arg(long, env = "BASERA_ROUTER_DRAIN_DELAY", default_value_t = 5)]
    pub drain_delay: u64,
    /// Seconds calls still in flight then get to finish; streams and WebSockets still open after
    /// that are closed. Above --chunk-retry, so a call waiting out a chunk restart isn't cut.
    #[arg(long, env = "BASERA_ROUTER_DRAIN_TIMEOUT", default_value_t = 35)]
    pub drain_timeout: u64,
    /// Seconds a call is tried again while its chunk refuses connections and the chunk's lease
    /// holds, as while it restarts; 0 fails at once.
    #[arg(long, env = "BASERA_ROUTER_CHUNK_RETRY", default_value_t = 30)]
    pub chunk_retry: u64,
}

#[derive(Debug, Subcommand)]
pub enum TokenAction {
    /// Create a token; it is printed once and never shown again.
    Create {
        /// A name to recognise the token by.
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
        /// A detail its callers' audit events carry, KEY=VALUE. Repeatable.
        #[arg(long = "label")]
        labels: Vec<String>,
    },
    /// List tokens (never the secrets).
    List,
    /// Revoke a token by id.
    Revoke {
        /// The token's id, from `basera token list`.
        id: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum SnapshotsAction {
    /// List an agent's named snapshots: name, size, what they keep, age.
    Ls {
        /// The agent.
        agent: String,
        /// Output format.
        #[arg(short, long, value_enum, default_value_t = Output::Table)]
        output: Output,
    },
    /// Delete named snapshots of an agent.
    Rm {
        /// The agent.
        agent: String,
        /// The snapshots to delete.
        #[arg(required = true)]
        names: Vec<String>,
    },
    /// Recreate agents from their latest snapshots, as Suspended.
    Restore {
        /// Agents to recreate: NAME (your tenant) or TENANT/NAME.
        #[arg(required_unless_present = "all", conflicts_with = "all")]
        agents: Vec<String>,
        /// Every agent the store has a snapshot of.
        #[arg(long)]
        all: bool,
        /// Report what would be recreated without changing anything.
        #[arg(long)]
        dry_run: bool,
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

/// For the commands that serve. main gives the CLI's commands SIGPIPE back, but a server must
/// outlive a peer that goes away while it writes: a sandbox mid-upload, a client mid-answer
/// (sockets written with writev raise it).
pub fn serving() {
    #[cfg(unix)]
    // SAFETY: changes one signal's disposition; nothing in a server relies on SIGPIPE.
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_IGN);
    }
}

fn main() -> anyhow::Result<()> {
    // Rust ignores SIGPIPE, which turns `basera events | head` into a panic; a CLI should just
    // stop when its reader goes away.
    #[cfg(unix)]
    // SAFETY: restoring the default disposition before any threads exist.
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_DFL);
    }
    // `basera up` as a container's command is pid 1, which must reap orphans.
    #[cfg(unix)]
    baserad::init::if_pid1();
    // clap's command tree is large; Windows gives the main thread 1 MiB, so parse on a roomier one.
    std::thread::Builder::new()
        .name("basera".into())
        .stack_size(16 << 20)
        .spawn(run)?
        .join()
        .map_err(|_| anyhow::anyhow!("basera panicked"))?
}

fn run() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let socket = cli.socket.unwrap_or_else(default_socket);
    match cli.command {
        Command::Doctor {
            json,
            accelerators: false,
            ..
        } => doctor(json),
        Command::Doctor {
            json,
            accelerators: true,
            runsc,
            driver,
            config,
        } => {
            let config = baserad::config::Config::load(config.as_deref())?;
            let checks = baserad::host::accelerators(&config, runsc, driver);
            let mut out = std::io::stdout().lock();
            if json {
                serde_json::to_writer_pretty(&mut out, &checks)?;
                writeln!(out)?;
            } else {
                write_accelerators(&mut out, &checks)?;
            }
            if checks.iter().any(|c| c.stranded()) {
                std::process::exit(1);
            }
            Ok(())
        }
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
            interactive,
            tty,
            agent,
            env,
            cwd,
            timeout,
            command,
        } => match exec_mode(interactive, tty, timeout)? {
            ExecMode::Stream { timeout } => {
                agent::exec(&client, &agent, env, cwd, timeout, command).await
            }
            ExecMode::Terminal { stdin } => {
                shell::run(&client, &agent, command, cwd, env, stdin).await
            }
            ExecMode::Pipe => pipe::run(&client, &agent, command, cwd, env).await,
        },
        Command::PortForward { agent, ports } => pipe::forward(&client, &agent, &ports).await,
        Command::Shell {
            agent,
            cwd,
            command,
        } => shell::run(&client, &agent, command, cwd, Vec::new(), true).await,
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
        Command::Ports { agent, action } => agent::ports(&client, &agent, action).await.map(|_| 0),
        Command::Display { agent, action } => {
            agent::display(&client, &agent, action).await.map(|_| 0)
        }
        Command::Recording { agent, uid, action } => {
            agent::recording(&client, &agent, uid.as_deref(), action)
                .await
                .map(|_| 0)
        }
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
        Command::Run {
            agent,
            file,
            with,
            env,
            timeout,
            args,
        } => agent::run(&client, &agent, &file, with.as_deref(), env, timeout, args).await,
        Command::Ls { output } => agent::ls(&client, output).await.map(|_| 0),
        Command::Status { agent, output } => {
            agent::status(&client, &agent, output).await.map(|_| 0)
        }
        Command::Suspend { agent, no_wait } => {
            agent::suspend(&client, &agent, !no_wait).await.map(|_| 0)
        }
        Command::Freeze {
            agent,
            suspend_after,
        } => agent::freeze(&client, &agent, suspend_after.as_deref())
            .await
            .map(|_| 0),
        Command::Resume { agent } => agent::resume(&client, &agent).await.map(|_| 0),
        Command::Rm { agents } => agent::rm(&client, &agents).await.map(|_| 0),
        Command::Tool { agent, tool, input } => {
            agent::tool(&client, &agent, &tool, &input).await.map(|_| 0)
        }
        Command::New { agent, class } => agent::create(&client, &agent, &class, true)
            .await
            .map(|_| 0),
        Command::Mcp { agent } => mcp::serve(client, agent).await.map(|_| 0),
        Command::Token { action } => commands::token(&client, action).await.map(|_| 0),
        Command::Snapshot {
            agent,
            name,
            no_memory,
        } => agent::snapshot(&client, &agent, &name, !no_memory)
            .await
            .map(|_| 0),
        Command::Snapshots {
            action: SnapshotsAction::Ls { agent, output },
        } => agent::snapshots_ls(&client, &agent, output)
            .await
            .map(|_| 0),
        Command::Snapshots {
            action: SnapshotsAction::Rm { agent, names },
        } => agent::snapshots_rm(&client, &agent, &names)
            .await
            .map(|_| 0),
        Command::Snapshots {
            action:
                SnapshotsAction::Restore {
                    agents,
                    all,
                    dry_run,
                },
        } => commands::snapshots(&client, agents, all, dry_run).await,
        Command::Rollback { agent, snapshot } => {
            agent::rollback(&client, &agent, &snapshot).await.map(|_| 0)
        }
        Command::Fork {
            agent,
            new,
            snapshot,
            count: None,
        } => agent::fork(&client, &agent, &new, snapshot.as_deref())
            .await
            .map(|_| 0),
        Command::Fork {
            agent,
            new,
            snapshot,
            count: Some(count),
        } => agent::forks(&client, &agent, &new, snapshot.as_deref(), count)
            .await
            .map(|_| 0),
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

fn write_accelerators(
    out: &mut impl Write,
    checks: &[baserad::host::AcceleratorCheck],
) -> std::io::Result<()> {
    if checks.is_empty() {
        return writeln!(out, "no accelerator drivers on this platform");
    }
    for c in checks {
        let models: std::collections::BTreeSet<&str> = c
            .devices
            .iter()
            .filter_map(|d| d.model.as_deref())
            .collect();
        let ids: Vec<&str> = c.devices.iter().map(|d| d.id.as_str()).collect();
        writeln!(
            out,
            "{:<20} {} device(s) {}{}",
            c.class,
            c.devices.len(),
            if ids.is_empty() {
                String::new()
            } else {
                format!("[{}]", ids.join(", "))
            },
            if models.is_empty() {
                String::new()
            } else {
                format!(" {}", models.into_iter().collect::<Vec<_>>().join(", "))
            }
        )?;
        if !c.enabled {
            writeln!(
                out,
                "{:<20} off: set [accelerators] enabled = true",
                "  enabled"
            )?;
        }
        if let Some(d) = &c.driver {
            writeln!(out, "{:<20} {d}", "  driver")?;
        }
        if let Some(e) = &c.error {
            writeln!(out, "{:<20} {e}", "  error")?;
        }
        for (i, r) in c.runsc.iter().enumerate() {
            let verdict = match (&r.refused, i) {
                (None, 0) => "ok".to_owned(),
                (None, _) => "ok (kept for older checkpoints: DriverAging)".to_owned(),
                (Some(why), _) => format!("no: {why}"),
            };
            writeln!(out, "{:<20} {} {verdict}", "  runsc", r.runsc.display())?;
        }
        if c.stranded() {
            writeln!(
                out,
                "{:<20} no runsc checked drives these devices",
                "  offered"
            )?;
        }
    }
    Ok(())
}

/// How `basera exec` runs its command.
#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(not(unix), allow(dead_code))]
enum ExecMode {
    /// Streamed output, separate stdout and stderr, killed after `timeout` seconds.
    Stream { timeout: u64 },
    /// In a terminal on the agent's PTY; `stdin` sends the keyboard.
    Terminal { stdin: bool },
    /// No terminal: this process's stdin, stdout and stderr are the program's.
    Pipe,
}

#[cfg_attr(not(unix), allow(dead_code))]
fn exec_mode(interactive: bool, tty: bool, timeout: Option<u64>) -> anyhow::Result<ExecMode> {
    match (interactive, tty, timeout) {
        (true, false, Some(_)) => anyhow::bail!("--timeout applies only without -i or -t"),
        (true, false, None) => Ok(ExecMode::Pipe),
        (_, true, Some(_)) => anyhow::bail!("--timeout applies only without -i or -t"),
        (_, true, None) => Ok(ExecMode::Terminal { stdin: interactive }),
        (false, false, t) => Ok(ExecMode::Stream {
            timeout: t.unwrap_or(300),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use basera_platform::Probe;

    #[test]
    fn accelerator_report() {
        use baserad::host::{AcceleratorCheck, RunscCheck};
        let device = |id: &str| basera_platform::Device {
            id: id.into(),
            model: Some("Model-X".into()),
            ..Default::default()
        };
        let check = AcceleratorCheck {
            class: "nvidia.com/gpu".into(),
            enabled: true,
            devices: vec![device("0"), device("1")],
            driver: Some("550.54.15".into()),
            error: None,
            runsc: vec![
                RunscCheck {
                    runsc: "/new/runsc".into(),
                    refused: Some("driver 550.54.15 is not supported by runsc new".into()),
                },
                RunscCheck {
                    runsc: "/old/runsc".into(),
                    refused: None,
                },
            ],
        };
        assert!(!check.stranded());
        let mut buf = Vec::new();
        write_accelerators(&mut buf, std::slice::from_ref(&check)).unwrap();
        let s = String::from_utf8(buf).unwrap();
        assert!(s.contains("2 device(s) [0, 1] Model-X"), "{s}");
        assert!(s.contains("/new/runsc no: driver 550.54.15"), "{s}");
        assert!(
            s.contains("/old/runsc ok (kept for older checkpoints"),
            "{s}"
        );
        let mut none = check;
        none.runsc.truncate(1);
        assert!(none.stranded());
        let mut buf = Vec::new();
        write_accelerators(&mut buf, &[none]).unwrap();
        assert!(
            String::from_utf8(buf)
                .unwrap()
                .contains("no runsc checked drives")
        );
    }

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

    /// Commands named in the grouped help: the first word of each indented line between the
    /// usage and the closing hint.
    fn grouped_commands() -> Vec<String> {
        let body = HELP_TEMPLATE
            .split("{usage}")
            .nth(1)
            .and_then(|s| s.split("Run `basera <command> --help`").next())
            .unwrap();
        body.lines()
            .filter(|l| l.starts_with("  ") && !l.starts_with("   "))
            .filter_map(|l| l.split_whitespace().next().map(str::to_owned))
            .collect()
    }

    #[test]
    fn grouped_help_lists_every_command() {
        use clap::CommandFactory;
        let listed = grouped_commands();
        let real: Vec<String> = Cli::command()
            .get_subcommands()
            .filter(|c| !c.is_hide_set() && c.get_name() != "help")
            .map(|c| c.get_name().to_owned())
            .collect();
        for name in &real {
            let n = listed.iter().filter(|l| *l == name).count();
            assert_eq!(n, 1, "`{name}` listed {n} times in the grouped help");
        }
        for name in &listed {
            assert!(
                real.contains(name),
                "grouped help names `{name}`, which is not a command"
            );
        }
    }

    #[test]
    fn snapshot_commands_parse_and_sit_with_agent_management() {
        let manage = HELP_TEMPLATE
            .split("Manage agents:")
            .nth(1)
            .and_then(|s| s.split("\n\n").next())
            .unwrap();
        for c in ["snapshot", "snapshots", "rollback", "fork"] {
            assert!(
                manage
                    .lines()
                    .any(|l| l.split_whitespace().next() == Some(c)),
                "{c} under Manage agents"
            );
        }
        let parse = |args: &[&str]| Cli::try_parse_from(args).unwrap().command;
        assert!(matches!(
            parse(&["basera", "snapshot", "demo", "s1"]),
            Command::Snapshot { agent, name, no_memory: false } if agent == "demo" && name == "s1"
        ));
        assert!(matches!(
            parse(&["basera", "snapshot", "demo", "s1", "--no-memory"]),
            Command::Snapshot {
                no_memory: true,
                ..
            }
        ));
        assert!(matches!(
            parse(&["basera", "snapshots", "ls", "demo"]),
            Command::Snapshots { action: SnapshotsAction::Ls { agent, .. } } if agent == "demo"
        ));
        assert!(matches!(
            parse(&["basera", "snapshots", "rm", "demo", "a", "b"]),
            Command::Snapshots { action: SnapshotsAction::Rm { names, .. } } if names == ["a", "b"]
        ));
        assert!(matches!(
            parse(&["basera", "snapshots", "restore", "--all"]),
            Command::Snapshots {
                action: SnapshotsAction::Restore { all: true, .. }
            }
        ));
        assert!(matches!(
            parse(&["basera", "rollback", "demo", "s1"]),
            Command::Rollback { snapshot, .. } if snapshot == "s1"
        ));
        assert!(matches!(
            parse(&["basera", "fork", "demo", "copy", "--snapshot", "s1"]),
            Command::Fork { new, snapshot: Some(s), .. } if new == "copy" && s == "s1"
        ));
        assert!(matches!(
            parse(&["basera", "fork", "demo", "copy"]),
            Command::Fork { snapshot: None, .. }
        ));
    }

    #[test]
    fn every_argument_is_described() {
        use clap::CommandFactory;
        fn walk(c: &clap::Command, path: &str) {
            for a in c.get_arguments() {
                let id = a.get_id().as_str();
                if id == "help" || id == "version" {
                    continue;
                }
                assert!(a.get_help().is_some(), "{path} {id} has no description");
            }
            for s in c.get_subcommands() {
                if s.get_name() != "help" {
                    walk(s, &format!("{path} {}", s.get_name()));
                }
            }
        }
        walk(&Cli::command(), "basera");
    }

    #[test]
    fn ports_parse_with_ls_as_the_default() {
        let c = Cli::try_parse_from([
            "basera", "ports", "web", "expose", "8000", "--slug", "docs", "--public",
        ])
        .unwrap();
        match c.command {
            Command::Ports {
                agent,
                action: Some(PortsAction::Expose { port, slug, public }),
            } => assert_eq!(
                (agent.as_str(), port, slug.as_deref(), public),
                ("web", 8000, Some("docs"), true)
            ),
            other => panic!("{other:?}"),
        }
        let c = Cli::try_parse_from(["basera", "ports", "web"]).unwrap();
        assert!(matches!(c.command, Command::Ports { action: None, .. }));
        assert!(Cli::try_parse_from(["basera", "ports", "web", "rm", "x"]).is_err());
    }

    #[test]
    fn control_and_recording_parse() {
        let c = Cli::try_parse_from([
            "basera",
            "display",
            "desk",
            "control",
            "human",
            "--message",
            "log in",
            "--timeout",
            "5m",
        ])
        .unwrap();
        match c.command {
            Command::Display {
                action:
                    Some(DisplayAction::Control {
                        holder,
                        message,
                        timeout,
                    }),
                ..
            } => assert_eq!(
                (holder, message.as_deref(), timeout.as_deref()),
                (Some(HolderKind::Human), Some("log in"), Some("5m"))
            ),
            other => panic!("{other:?}"),
        }
        assert!(Cli::try_parse_from(["basera", "display", "desk", "control", "bob"]).is_err());
        let c = Cli::try_parse_from([
            "basera",
            "recording",
            "desk",
            "--uid",
            "u1",
            "export",
            "-o",
            "d.tar",
        ])
        .unwrap();
        assert!(matches!(
            c.command,
            Command::Recording {
                uid: Some(_),
                action: Some(RecordingAction::Export { .. }),
                ..
            }
        ));
        let c = Cli::try_parse_from(["basera", "recording", "desk"]).unwrap();
        assert!(matches!(c.command, Command::Recording { action: None, .. }));
    }

    #[test]
    fn display_parses_with_status_as_the_default() {
        let c = Cli::try_parse_from([
            "basera",
            "display",
            "desk",
            "screenshot",
            "-o",
            "s.jpg",
            "--format",
            "jpeg",
        ])
        .unwrap();
        match c.command {
            Command::Display {
                agent,
                action:
                    Some(DisplayAction::Screenshot {
                        format, quality, ..
                    }),
            } => assert_eq!(
                (agent.as_str(), format, quality),
                ("desk", ImageKind::Jpeg, None)
            ),
            other => panic!("{other:?}"),
        }
        let c = Cli::try_parse_from(["basera", "display", "desk"]).unwrap();
        assert!(matches!(c.command, Command::Display { action: None, .. }));
        assert!(
            Cli::try_parse_from([
                "basera",
                "display",
                "d",
                "screenshot",
                "-o",
                "x",
                "--quality",
                "0"
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from(["basera", "display", "d", "act", "[]", "--file", "f"]).is_err(),
            "actions or a file, not both"
        );
    }

    #[test]
    fn exec_it_opens_a_terminal() {
        let c = Cli::try_parse_from(["basera", "exec", "-it", "demo", "--", "bash"]).unwrap();
        match c.command {
            Command::Exec {
                interactive,
                tty,
                timeout,
                ..
            } => {
                assert!(interactive && tty);
                assert_eq!(
                    exec_mode(interactive, tty, timeout).unwrap(),
                    ExecMode::Terminal { stdin: true }
                );
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(
            exec_mode(false, true, None).unwrap(),
            ExecMode::Terminal { stdin: false }
        );
        assert_eq!(
            exec_mode(false, false, None).unwrap(),
            ExecMode::Stream { timeout: 300 }
        );
        assert_eq!(
            exec_mode(false, false, Some(5)).unwrap(),
            ExecMode::Stream { timeout: 5 }
        );
        assert_eq!(
            exec_mode(true, false, None).unwrap(),
            ExecMode::Pipe,
            "-i alone pipes stdin"
        );
        assert!(exec_mode(true, false, Some(5)).is_err());
        assert!(
            exec_mode(true, true, Some(5)).is_err(),
            "a terminal has no timeout"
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
