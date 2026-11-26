//! The `gpuq` binary: `gpuq serve` runs the coordinator, everything else is a client.

mod cli;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::{Args, Parser, Subcommand};
use gpuq::api::{Reads, Settings};
use gpuq::config::{self, Config};
use gpuq::coordinator::{Coordinator, Timing};
use gpuq::host::Ssh;
use gpuq::shell::ShellSettings;
use gpuq::store::Store;
use gpuq::units;

/// Queue GPU work across SSH hosts.
#[derive(Parser)]
#[command(name = "gpuq", version)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the coordinator, its API and the web UI.
    Serve(ServeArgs),
    /// Queue a command, stream its output and exit with its status.
    Run(cli::RunArgs),
    /// Wait for a GPU and hold its host lock for a while.
    Lease(cli::LeaseArgs),
    /// Run a command inside a lease.
    Exec(cli::ExecArgs),
    /// Extend a lease.
    Renew {
        id: i64,
        /// New remaining length, such as 30m.
        #[arg(long = "for", value_parser = units::parse_duration, default_value = "30m")]
        secs: u64,
    },
    /// End a lease.
    Release { id: i64 },
    /// Print a job's output.
    Logs {
        id: i64,
        /// Keep printing until the job ends.
        #[arg(short, long)]
        follow: bool,
    },
    /// Cancel a queued or running job or lease.
    Cancel { id: i64 },
    /// Set the manual priority of a queued item; higher runs first.
    Prio {
        id: i64,
        #[arg(allow_hyphen_values = true)]
        priority: i64,
    },
    /// Show GPUs, the queue and running work.
    Status {
        #[arg(long)]
        json: bool,
    },
    /// List recent jobs and leases.
    Jobs {
        #[arg(short = 'n', long, default_value_t = 30)]
        limit: u32,
        #[arg(long)]
        json: bool,
    },
    /// Print the web UI address with the token, for opening on another device.
    Url,
    /// Make the coordinator reread its host list now.
    Reload,
}

#[derive(Args)]
struct ServeArgs {
    /// Address to listen on. Use a private-network address to reach the UI
    /// from other devices.
    #[arg(long, default_value = "127.0.0.1:7733")]
    listen: SocketAddr,
    /// Host list.
    #[arg(long, default_value_os_t = config::default_path())]
    config: PathBuf,
    /// Database, logs and token.
    #[arg(long, env = "GPUQ_STATE", default_value_os_t = config::default_state_dir())]
    state: PathBuf,
    /// Serve status and logs without the token. Writes still need it. For
    /// local development only: requests through a proxy such as Tailscale
    /// Serve arrive from loopback too.
    #[arg(long)]
    open_reads: bool,
    /// Serve a terminal on any configured host in the web UI. Anyone with
    /// the token gets a shell on every host; see the README before using it.
    #[arg(long)]
    shell: bool,
    /// Close a shell after this long without input.
    #[arg(long, default_value = "15m", value_parser = parse_secs)]
    shell_idle: Duration,
}

fn parse_secs(s: &str) -> Result<Duration, units::ParseUnitError> {
    units::parse_duration(s).map(Duration::from_secs)
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let runtime = tokio::runtime::Runtime::new().expect("tokio runtime starts");
    match runtime.block_on(run(cli)) {
        Ok(code) => code,
        Err(e) => {
            eprintln!("gpuq: {e:#}");
            ExitCode::from(2)
        }
    }
}

async fn run(cli: Cli) -> Result<ExitCode> {
    let client = || cli::Client::from_env();
    match cli.cmd {
        Cmd::Serve(args) => serve(args).await.map(|()| ExitCode::SUCCESS),
        Cmd::Run(args) => cli::run(&client()?, args).await,
        Cmd::Lease(args) => cli::lease(&client()?, args).await,
        Cmd::Exec(args) => cli::exec(&client()?, args).await,
        Cmd::Renew { id, secs } => cli::renew(&client()?, id, secs).await,
        Cmd::Release { id } => cli::release(&client()?, id).await,
        Cmd::Logs { id, follow } => cli::logs(&client()?, id, follow).await,
        Cmd::Cancel { id } => cli::cancel(&client()?, id).await,
        Cmd::Prio { id, priority } => cli::prio(&client()?, id, priority).await,
        Cmd::Status { json } => cli::status(&client()?, json).await,
        Cmd::Jobs { limit, json } => cli::jobs(&client()?, limit, json).await,
        Cmd::Url => cli::url(&client()?),
        Cmd::Reload => cli::reload(&client()?).await,
    }
}

async fn serve(args: ServeArgs) -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "gpuq=info".into()),
        )
        .init();
    let config = Config::load(&args.config).with_context(|| {
        format!(
            "loading the host list; copy config.example.toml to {} and edit it",
            args.config.display()
        )
    })?;
    let logs_dir = args.state.join("logs");
    std::fs::create_dir_all(&logs_dir)
        .with_context(|| format!("creating {}", logs_dir.display()))?;
    // Held until the process exits; the OS releases it even after a crash.
    let _instance = lock_instance(&args.state)?;
    let token = load_or_create_token(&args.state)?;
    let store = Store::open(&args.state.join("gpuq.db")).context("opening the database")?;
    let timing = Timing {
        probe: None,
        follow: Duration::from_secs(1),
    };
    let backend = Ssh::new(config.ssh.clone(), Duration::from_secs(30));
    let shell = args.shell.then(|| ShellSettings {
        ssh: config.ssh.clone(),
        idle: args.shell_idle,
    });
    let hosts = config.hosts.len();
    let coord = Coordinator::new(backend, config, store, logs_dir, timing)?;
    coord.watch_config(args.config.clone());
    coord.start()?;
    reload_on_hangup(coord.clone())?;
    let reads = if args.open_reads {
        Reads::Open
    } else {
        Reads::Token
    };
    let app = gpuq::api::router(
        coord,
        Settings {
            token,
            reads,
            shell,
        },
    );
    let listener = tokio::net::TcpListener::bind(args.listen)
        .await
        .with_context(|| format!("listening on {}", args.listen))?;
    tracing::info!(
        "serving {hosts} hosts on http://{}; reads {}",
        args.listen,
        if reads == Reads::Token {
            "need the token"
        } else {
            "are open"
        }
    );
    if args.shell {
        tracing::warn!(
            "the remote shell is on: anyone with the token can open a shell on every host"
        );
    }
    serve_until(listener, app, stop_signal()?, SHUTDOWN_GRACE).await
}

/// How long open connections get to finish after SIGINT or SIGTERM. Event
/// streams and shells never finish by themselves, so without a bound a
/// dashboard left open would keep the server from exiting.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(3);

/// Resolves on the first SIGINT or SIGTERM.
fn stop_signal() -> Result<impl std::future::Future<Output = ()>> {
    use tokio::signal::unix::{SignalKind, signal};

    let mut terminate = signal(SignalKind::terminate()).context("listening for SIGTERM")?;
    Ok(async move {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    })
}

/// Serves `app` until `stop` resolves, then stops accepting connections and
/// gives open ones `grace` to finish before returning.
async fn serve_until(
    listener: tokio::net::TcpListener,
    app: axum::Router,
    stop: impl std::future::Future<Output = ()> + Send + 'static,
    grace: Duration,
) -> Result<()> {
    let (stopped_tx, stopped) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        stop.await;
        let _ = stopped_tx.send(true);
    });
    let mut graceful = stopped.clone();
    let server = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
        let _ = graceful.wait_for(|s| *s).await;
        tracing::info!(
            "shutting down; open connections get {}",
            units::format_duration(grace.as_secs())
        );
    });
    let mut deadline = stopped;
    tokio::select! {
        result = async { server.await } => result.context("serving HTTP"),
        () = async {
            let _ = deadline.wait_for(|s| *s).await;
            tokio::time::sleep(grace).await;
        } => {
            tracing::info!("closing the connections still open");
            Ok(())
        }
    }
}

/// Takes `state/serve.lock` so that only one coordinator uses the state directory.
fn lock_instance(state: &Path) -> Result<std::fs::File> {
    use std::io::{Read, Seek, Write};

    let path = state.join("serve.lock");
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .with_context(|| format!("opening {}", path.display()))?;
    match file.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => {
            let mut pid = String::new();
            let _ = file.read_to_string(&mut pid);
            let pid = pid.trim();
            let holder = if pid.is_empty() {
                String::new()
            } else {
                format!(" (pid {pid})")
            };
            anyhow::bail!(
                "another gpuq serve is running{holder}; it holds {}",
                path.display()
            );
        }
        Err(std::fs::TryLockError::Error(e)) => {
            return Err(e).with_context(|| format!("locking {}", path.display()));
        }
    }
    file.set_len(0)?;
    file.rewind()?;
    write!(file, "{}", std::process::id())?;
    file.flush()?;
    Ok(file)
}

/// Reloads the host list on SIGHUP.
fn reload_on_hangup(coord: Coordinator<Ssh>) -> Result<()> {
    use tokio::signal::unix::{SignalKind, signal};

    let mut hangups = signal(SignalKind::hangup()).context("listening for SIGHUP")?;
    tokio::spawn(async move {
        while hangups.recv().await.is_some() {
            tracing::info!("SIGHUP: reloading the host list");
            // Errors are logged and recorded by reload.
            let _ = coord.reload();
        }
    });
    Ok(())
}

/// Reads `state/token`, creating it with 128 random bits on first start.
fn load_or_create_token(state: &Path) -> Result<String> {
    use std::fmt::Write as _;
    use std::io::Read;
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

    let path = state.join("token");
    if let Ok(token) = std::fs::read_to_string(&path) {
        let token = token.trim().to_owned();
        if !token.is_empty() {
            return Ok(token);
        }
    }
    let mut bytes = [0u8; 16];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut bytes))
        .context("reading /dev/urandom")?;
    let token = bytes.iter().fold(String::new(), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    });
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&path)
        .with_context(|| format!("creating {}", path.display()))?;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
    std::io::Write::write_all(&mut file, token.as_bytes())?;
    Ok(token)
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::time::{Duration, Instant};

    use axum::response::sse::{Event, Sse};
    use axum::routing::get;

    use super::serve_until;

    /// An open event stream must not keep the server from stopping.
    #[tokio::test]
    async fn stops_within_the_grace_despite_an_open_stream() {
        let app = axum::Router::new().route(
            "/events",
            get(|| async {
                Sse::new(futures_util::stream::pending::<Result<Event, Infallible>>())
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(serve_until(
            listener,
            app,
            async move {
                let _ = stop_rx.await;
            },
            Duration::from_millis(300),
        ));

        let response = reqwest::get(format!("http://{addr}/events")).await.unwrap();
        assert!(response.status().is_success());
        let started = Instant::now();
        stop_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("the server stopped despite the open stream")
            .unwrap()
            .unwrap();
        assert!(started.elapsed() < Duration::from_secs(2));
        drop(response);
    }
}
