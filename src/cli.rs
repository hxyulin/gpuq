//! The CLI: a thin client of the coordinator's HTTP API.

use std::io::Write;
use std::process::ExitCode;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::Args;
use futures_util::StreamExt;
use gpuq::config;
use gpuq::model::{
    Item, ItemId, JobRequest, Kind, LeaseRequest, PriorityRequest, ReloadReport, RenewRequest,
    Requirements, State, Status,
};
use gpuq::units::{self, format_duration};
use serde::Serialize;
use serde::de::DeserializeOwned;

const DEFAULT_URL: &str = "http://127.0.0.1:7733";

/// The requirement flags shared by `run` and `lease`.
#[derive(Args)]
pub struct ReqArgs {
    /// Accepted compute capabilities, such as `sm_120`. Repeat or separate with commas.
    #[arg(long = "cap", value_delimiter = ',')]
    caps: Vec<String>,
    /// Minimum GPU memory, such as 24G or 500M.
    #[arg(long, value_parser = units::parse_mem)]
    mem: Option<u64>,
    /// Accepted hosts or host tags. Repeat or separate with commas.
    #[arg(long = "host", value_delimiter = ',')]
    hosts: Vec<String>,
    /// Manual priority; higher runs first.
    #[arg(long, default_value_t = 0, allow_hyphen_values = true)]
    prio: i64,
    /// A short description shown in the queue.
    #[arg(long)]
    label: Option<String>,
    /// Who submitted this.
    #[arg(long, env = "GPUQ_AGENT")]
    agent: Option<String>,
}

impl ReqArgs {
    fn requirements(&self) -> Requirements {
        Requirements {
            caps: self.caps.clone(),
            min_mem_mib: self.mem,
            hosts: self.hosts.clone(),
        }
    }
}

#[derive(Args)]
pub struct RunArgs {
    #[command(flatten)]
    req: ReqArgs,
    /// Expected run time, such as 10m.
    #[arg(long, value_parser = units::parse_duration)]
    est: Option<u64>,
    /// Hard time limit; the job is stopped after it.
    #[arg(long, value_parser = units::parse_duration)]
    limit: Option<u64>,
    /// Working directory on the host; defaults to the home directory.
    #[arg(long)]
    cwd: Option<String>,
    /// Print the job id and return instead of streaming output.
    #[arg(short, long)]
    detach: bool,
    /// The command, run by the host user's shell like an ssh command.
    #[arg(last = true, required = true)]
    command: Vec<String>,
}

#[derive(Args)]
pub struct LeaseArgs {
    #[command(flatten)]
    req: ReqArgs,
    /// Lease length, such as 30m.
    #[arg(long = "for", value_parser = units::parse_duration)]
    secs: u64,
    #[arg(long)]
    json: bool,
}

#[derive(Args)]
pub struct ExecArgs {
    /// The lease id.
    lease: ItemId,
    /// Working directory on the host; defaults to the home directory.
    #[arg(long)]
    cwd: Option<String>,
    /// Print the job id and return instead of streaming output.
    #[arg(short, long)]
    detach: bool,
    #[arg(last = true, required = true)]
    command: Vec<String>,
}

/// An HTTP client for the coordinator.
pub struct Client {
    base: String,
    token: Option<String>,
    http: reqwest::Client,
}

impl Client {
    /// Reads `GPUQ_URL` and the token from `GPUQ_TOKEN` or the state directory.
    pub fn from_env() -> Result<Self> {
        let base = std::env::var("GPUQ_URL")
            .unwrap_or_else(|_| DEFAULT_URL.into())
            .trim_end_matches('/')
            .to_owned();
        let token = std::env::var("GPUQ_TOKEN").ok().or_else(|| {
            let dir =
                std::env::var_os("GPUQ_STATE").map_or_else(config::default_state_dir, Into::into);
            std::fs::read_to_string(dir.join("token"))
                .ok()
                .map(|t| t.trim().to_owned())
        });
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .build()?;
        Ok(Self { base, token, http })
    }

    /// Starts a GET request carrying the token, if there is one.
    fn authed_get(&self, url: &str) -> reqwest::RequestBuilder {
        let req = self.http.get(url);
        match &self.token {
            Some(token) => req.bearer_auth(token),
            None => req,
        }
    }

    async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        let resp = self
            .authed_get(&format!("{}{path}", self.base))
            .send()
            .await;
        decode(self.check_connect(resp)?).await
    }

    async fn post<T: DeserializeOwned, B: Serialize>(&self, path: &str, body: &B) -> Result<T> {
        let mut req = self.http.post(format!("{}{path}", self.base)).json(body);
        if let Some(token) = &self.token {
            req = req.bearer_auth(token);
        }
        decode(self.check_connect(req.send().await)?).await
    }

    fn check_connect(&self, resp: reqwest::Result<reqwest::Response>) -> Result<reqwest::Response> {
        resp.with_context(|| {
            format!(
                "cannot reach the coordinator at {}; is `gpuq serve` running? (set GPUQ_URL)",
                self.base
            )
        })
    }

    async fn item(&self, id: ItemId) -> Result<Item> {
        self.get(&format!("/api/items/{id}")).await
    }

    /// Long-polls an item, retrying while the coordinator is unreachable, so
    /// that a coordinator restart doesn't end a waiting `gpuq run`.
    async fn wait(&self, id: ItemId, until: &str) -> Result<Item> {
        let path = format!("/api/items/{id}/wait?until={until}&timeout=60");
        let mut warned = false;
        loop {
            match self.get(&path).await {
                Err(e) if is_unreachable(&e) => {
                    if !warned {
                        eprintln!("gpuq: lost the coordinator; retrying");
                        warned = true;
                    }
                    tokio::time::sleep(RETRY).await;
                }
                other => return other,
            }
        }
    }

    async fn cancel(&self, id: ItemId) -> Result<Item> {
        self.post(&format!("/api/items/{id}/cancel"), &serde_json::json!({}))
            .await
    }
}

/// Pause between attempts to reach a restarting coordinator.
const RETRY: Duration = Duration::from_secs(2);

/// Returns true if `e` means the coordinator could not be reached at all.
fn is_unreachable(e: &anyhow::Error) -> bool {
    e.chain()
        .filter_map(|c| c.downcast_ref::<reqwest::Error>())
        .any(|r| r.is_connect() || r.is_timeout() || r.is_request())
}

async fn decode<T: DeserializeOwned>(resp: reqwest::Response) -> Result<T> {
    let status = resp.status();
    if status.is_success() {
        return resp
            .json()
            .await
            .context("decoding the coordinator's reply");
    }
    let body: serde_json::Value = resp.json().await.unwrap_or_default();
    match body.get("error").and_then(|e| e.as_str()) {
        Some(msg) => bail!("{msg}"),
        None => bail!("coordinator replied {status}"),
    }
}

pub async fn run(client: &Client, args: RunArgs) -> Result<ExitCode> {
    let req = JobRequest {
        command: args.command.join(" "),
        cwd: args.cwd,
        req: args.req.requirements(),
        label: args.req.label.clone(),
        agent: args.req.agent.clone(),
        priority: args.req.prio,
        est_secs: args.est,
        limit_secs: args.limit,
        lease_id: None,
    };
    let item: Item = client.post("/api/jobs", &req).await?;
    if args.detach {
        println!("{}", item.id);
        return Ok(ExitCode::SUCCESS);
    }
    let status: Status = client.get("/api/status").await?;
    if let Some((pos, entry)) = status
        .queue
        .iter()
        .enumerate()
        .find(|(_, e)| e.item.id == item.id)
    {
        eprintln!(
            "gpuq: job {} queued, position {} of {}, fits {} GPUs",
            item.id,
            pos + 1,
            status.queue.len(),
            entry.eligible
        );
        if entry.eligible == 0 {
            eprintln!("gpuq: warning: no known GPU meets the requirements");
        }
    }
    follow(client, item.id).await
}

pub async fn exec(client: &Client, args: ExecArgs) -> Result<ExitCode> {
    let req = JobRequest {
        command: args.command.join(" "),
        cwd: args.cwd,
        lease_id: Some(args.lease),
        ..JobRequest::default()
    };
    let item: Item = client.post("/api/jobs", &req).await?;
    if args.detach {
        println!("{}", item.id);
        return Ok(ExitCode::SUCCESS);
    }
    follow(client, item.id).await
}

/// Streams a job's output until it ends; Ctrl-C cancels the job.
async fn follow(client: &Client, id: ItemId) -> Result<ExitCode> {
    let mut interrupted = false;
    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);
    let work = async {
        let mut item = client.item(id).await?;
        while item.state == State::Queued {
            item = client.wait(id, "dispatched").await?;
        }
        if !item.state.is_terminal() {
            eprintln!(
                "gpuq: job {id} on {} gpu {}",
                item.host.as_deref().unwrap_or("?"),
                item.gpu_index.map_or_else(|| "?".into(), |g| g.to_string())
            );
        }
        stream_log(client, id).await?;
        client.item(id).await
    };
    tokio::pin!(work);
    let item = loop {
        tokio::select! {
            res = &mut work => break res?,
            _ = &mut ctrl_c, if !interrupted => {
                interrupted = true;
                eprintln!("\ngpuq: cancelling job {id}; Ctrl-C again to leave it running");
                if let Err(e) = client.cancel(id).await {
                    eprintln!("gpuq: {e:#}");
                }
                tokio::spawn(async {
                    let _ = tokio::signal::ctrl_c().await;
                    std::process::exit(130);
                });
            }
        }
    };
    Ok(report_end(&item))
}

/// Copies a job's log to stdout until it ends, reconnecting after drops.
async fn stream_log(client: &Client, id: ItemId) -> Result<()> {
    let mut offset: u64 = 0;
    let mut stdout = std::io::stdout();
    loop {
        let url = format!(
            "{}/api/items/{id}/log?follow=true&offset={offset}",
            client.base
        );
        if let Ok(resp) = client.authed_get(&url).send().await
            && resp.status().is_success()
        {
            let mut body = resp.bytes_stream();
            while let Some(Ok(chunk)) = body.next().await {
                stdout.write_all(&chunk)?;
                stdout.flush()?;
                offset += chunk.len() as u64;
            }
        }
        match client.item(id).await {
            Ok(item) if item.state.is_terminal() => {
                // Pick up anything written between the last chunk and the end.
                let url = format!("{}/api/items/{id}/log?offset={offset}", client.base);
                if let Ok(resp) = client.authed_get(&url).send().await
                    && let Ok(rest) = resp.bytes().await
                {
                    stdout.write_all(&rest)?;
                }
                return Ok(());
            }
            Ok(_) => {}
            Err(e) => eprintln!("gpuq: {e:#}; retrying"),
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

/// Prints how an item ended and returns the exit code the CLI should use.
fn report_end(item: &Item) -> ExitCode {
    let code: u8 = match item.state {
        State::Exited => {
            let code = item.exit_code.unwrap_or(255);
            if code != 0 {
                eprintln!("gpuq: job {} exited with status {code}", item.id);
            }
            u8::try_from(code).unwrap_or(255)
        }
        State::TimedOut => 124,
        State::Cancelled => 130,
        _ => 255,
    };
    if item.state != State::Exited {
        let why = item
            .error
            .as_deref()
            .map(|e| format!(": {e}"))
            .unwrap_or_default();
        eprintln!("gpuq: job {} {}{why}", item.id, item.state);
    }
    ExitCode::from(code)
}

pub async fn lease(client: &Client, args: LeaseArgs) -> Result<ExitCode> {
    let req = LeaseRequest {
        secs: args.secs,
        req: args.req.requirements(),
        label: args.req.label.clone(),
        agent: args.req.agent.clone(),
        priority: args.req.prio,
    };
    let mut item: Item = client.post("/api/leases", &req).await?;
    eprintln!("gpuq: lease {} requested; waiting for a GPU", item.id);
    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);
    while !matches!(item.state, State::Running) && !item.state.is_terminal() {
        tokio::select! {
            res = client.wait(item.id, "running") => item = res?,
            _ = &mut ctrl_c => {
                client.cancel(item.id).await?;
                eprintln!("\ngpuq: lease {} cancelled", item.id);
                return Ok(ExitCode::from(130));
            }
        }
    }
    if args.json {
        println!("{}", serde_json::to_string_pretty(&item)?);
    } else if item.state == State::Running {
        let left = item.expires_at.map_or(0, |e| e - gpuq::model::now());
        println!(
            "lease {} on {} gpu {} for {}",
            item.id,
            item.host.as_deref().unwrap_or("?"),
            item.gpu_index.map_or_else(|| "?".into(), |g| g.to_string()),
            format_duration(u64::try_from(left).unwrap_or(0))
        );
        eprintln!(
            "gpuq: run commands with `gpuq exec {} -- <command>`; end it with `gpuq release {}`",
            item.id, item.id
        );
    }
    if item.state == State::Running {
        Ok(ExitCode::SUCCESS)
    } else {
        eprintln!("gpuq: lease {} {}", item.id, item.state);
        Ok(ExitCode::from(1))
    }
}

pub async fn renew(client: &Client, id: ItemId, secs: u64) -> Result<ExitCode> {
    let item: Item = client
        .post(&format!("/api/leases/{id}/renew"), &RenewRequest { secs })
        .await?;
    eprintln!(
        "gpuq: lease {} renewed for {}",
        item.id,
        format_duration(secs)
    );
    Ok(ExitCode::SUCCESS)
}

pub async fn release(client: &Client, id: ItemId) -> Result<ExitCode> {
    let _: Item = client
        .post(&format!("/api/leases/{id}/release"), &serde_json::json!({}))
        .await?;
    eprintln!("gpuq: releasing lease {id}");
    Ok(ExitCode::SUCCESS)
}

pub async fn cancel(client: &Client, id: ItemId) -> Result<ExitCode> {
    let item = client.cancel(id).await?;
    if item.state.is_terminal() {
        eprintln!("gpuq: {} {id} {}", kind_name(item.kind), item.state);
    } else {
        eprintln!("gpuq: stopping {} {id}", kind_name(item.kind));
    }
    Ok(ExitCode::SUCCESS)
}

pub async fn prio(client: &Client, id: ItemId, priority: i64) -> Result<ExitCode> {
    let _: Item = client
        .post(
            &format!("/api/items/{id}/priority"),
            &PriorityRequest { priority },
        )
        .await?;
    Ok(ExitCode::SUCCESS)
}

pub async fn logs(client: &Client, id: ItemId, follow: bool) -> Result<ExitCode> {
    if follow {
        stream_log(client, id).await?;
        return Ok(ExitCode::SUCCESS);
    }
    client.item(id).await?;
    let resp = client
        .authed_get(&format!("{}/api/items/{id}/log", client.base))
        .send()
        .await?;
    std::io::stdout().write_all(&resp.bytes().await?)?;
    Ok(ExitCode::SUCCESS)
}

pub async fn reload(client: &Client) -> Result<ExitCode> {
    let report: ReloadReport = client.post("/api/reload", &serde_json::json!({})).await?;
    let mut parts = Vec::new();
    for (label, names) in [
        ("added", &report.added),
        ("changed", &report.changed),
        ("removed", &report.removed),
    ] {
        if !names.is_empty() {
            parts.push(format!("{label} {}", names.join(", ")));
        }
    }
    parts.extend(report.notes.iter().cloned());
    if parts.is_empty() {
        eprintln!("gpuq: reloaded; no host changes");
    } else {
        eprintln!("gpuq: reloaded: {}", parts.join("; "));
    }
    Ok(ExitCode::SUCCESS)
}

/// The Tailscale CLI inside the macOS app, used when `tailscale` is not on PATH.
const TAILSCALE_APP_CLI: &str = "/Applications/Tailscale.app/Contents/MacOS/Tailscale";

pub fn url(client: &Client) -> Result<ExitCode> {
    let token = client
        .token
        .as_deref()
        .context("no token: set GPUQ_TOKEN or run on the coordinator's machine")?;
    let base = std::env::var("GPUQ_PUBLIC_URL")
        .ok()
        .or_else(|| serve_url(&client.base))
        .unwrap_or_else(|| client.base.clone());
    println!("{}/#token={token}", base.trim_end_matches('/'));
    Ok(ExitCode::SUCCESS)
}

/// Returns the Tailscale Serve URL that proxies to `local`, if any.
fn serve_url(local: &str) -> Option<String> {
    let port = local.rsplit(':').next()?.trim_end_matches('/');
    let output = ["tailscale", TAILSCALE_APP_CLI].iter().find_map(|cli| {
        std::process::Command::new(cli)
            .args(["serve", "status", "--json"])
            .output()
            .ok()
            .filter(|o| o.status.success())
    })?;
    let status: serde_json::Value = serde_json::from_slice(&output.stdout).ok()?;
    serve_target(&status, port)
}

/// Finds a Serve web handler that proxies to a local `port`.
fn serve_target(status: &serde_json::Value, port: &str) -> Option<String> {
    let web = status.get("Web")?.as_object()?;
    web.iter().find_map(|(host_port, site)| {
        let handlers = site.get("Handlers")?.as_object()?;
        let proxies_to_us = handlers.values().any(|h| {
            h.get("Proxy")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|p| {
                    p.trim_end_matches('/').ends_with(&format!(":{port}")) || p == port
                })
        });
        let host = host_port.strip_suffix(":443").unwrap_or(host_port);
        proxies_to_us.then(|| format!("https://{host}"))
    })
}

pub async fn status(client: &Client, json: bool) -> Result<ExitCode> {
    let status: Status = client.get("/api/status").await?;
    if json {
        println!("{}", serde_json::to_string_pretty(&status)?);
        return Ok(ExitCode::SUCCESS);
    }
    let now = status.now;
    for host in &status.hosts {
        let state = match (&host.error, host.seen_at) {
            (Some(e), _) => format!("unreachable: {e}"),
            (None, None) => "not probed yet".into(),
            (None, Some(_)) if host.holders.is_empty() => "lock free".into(),
            (None, Some(_)) => {
                let h: Vec<String> = host
                    .holders
                    .iter()
                    .map(|h| format!("{} {}", h.pid, h.cmd))
                    .collect();
                format!("lock held by {}", h.join("; "))
            }
        };
        let removed = if host.removed {
            "  removed from config; finishing its work"
        } else {
            ""
        };
        println!("{}  {state}{removed}", host.name);
        for g in &host.gpus {
            println!(
                "  gpu {}  {}  {}  {:.1}/{:.1} GiB  {}  {}",
                g.index,
                g.name,
                g.cap,
                mib_to_gib(g.mem_used_mib),
                mib_to_gib(g.mem_total_mib),
                g.util_pct.map_or_else(|| "-".into(), |u| format!("{u}%")),
                g.power_w
                    .map_or_else(|| "-".into(), |p| format!("{p:.0} W")),
            );
            for p in &g.procs {
                let mem = p
                    .mem_mib
                    .map(|m| format!(" {:.1} GiB", mib_to_gib(m)))
                    .unwrap_or_default();
                println!("    pid {} {}{mem}", p.pid, p.name);
            }
        }
    }
    if !status.active.is_empty() {
        println!("\nactive");
        for item in &status.active {
            let since = item.started_at.unwrap_or(item.submitted_at);
            println!(
                "  {}  {} on {}  {}",
                describe(item),
                item.state,
                item.host.as_deref().unwrap_or("?"),
                age(now, since)
            );
        }
    }
    if !status.queue.is_empty() {
        println!("\nqueue");
        for entry in &status.queue {
            let fits = if entry.unplaceable {
                "no configured GPU fits".to_owned()
            } else {
                format!("fits {}", entry.eligible)
            };
            println!(
                "  {}  prio {}  {fits}  waiting {}",
                describe(&entry.item),
                entry.item.priority,
                age(now, entry.item.submitted_at)
            );
        }
    }
    Ok(ExitCode::SUCCESS)
}

pub async fn jobs(client: &Client, limit: u32, json: bool) -> Result<ExitCode> {
    let items: Vec<Item> = client.get(&format!("/api/items?limit={limit}")).await?;
    if json {
        println!("{}", serde_json::to_string_pretty(&items)?);
        return Ok(ExitCode::SUCCESS);
    }
    let now = gpuq::model::now();
    for item in &items {
        let result = match (item.state, item.exit_code) {
            (State::Exited, Some(code)) => format!("exit {code}"),
            (state, _) => state.to_string(),
        };
        println!(
            "{}  {result}  {}  {} ago",
            describe(item),
            item.host.as_deref().unwrap_or("-"),
            age(now, item.ended_at.unwrap_or(item.submitted_at))
        );
    }
    Ok(ExitCode::SUCCESS)
}

/// One-line summary: id, kind, agent, label and command.
fn describe(item: &Item) -> String {
    let mut parts = vec![format!("{:>4} {}", item.id, kind_name(item.kind))];
    if let Some(agent) = &item.agent {
        parts.push(format!("[{agent}]"));
    }
    if let Some(label) = &item.label {
        parts.push(label.clone());
    }
    match (&item.command, item.lease_secs) {
        (Some(cmd), _) => parts.push(truncate(cmd, 60)),
        (None, Some(secs)) => parts.push(format!("for {}", format_duration(secs))),
        (None, None) => {}
    }
    parts.join("  ")
}

fn kind_name(kind: Kind) -> &'static str {
    match kind {
        Kind::Job => "job",
        Kind::Lease => "lease",
    }
}

fn truncate(s: &str, max: usize) -> String {
    let line = s.lines().next().unwrap_or_default();
    if line.chars().count() <= max && line.len() == s.len() {
        line.to_owned()
    } else {
        format!("{}…", line.chars().take(max).collect::<String>())
    }
}

fn age(now: i64, since: i64) -> String {
    format_duration(u64::try_from(now - since).unwrap_or(0))
}

#[expect(clippy::cast_precision_loss, reason = "display only")]
fn mib_to_gib(mib: u64) -> f64 {
    mib as f64 / 1024.0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_the_serve_url_for_our_port() {
        let status = serde_json::json!({
            "TCP": {"443": {"HTTPS": true}},
            "Web": {
                "box.example.ts.net:443": {"Handlers": {"/": {"Proxy": "http://127.0.0.1:7733"}}}
            }
        });
        assert_eq!(
            serve_target(&status, "7733").as_deref(),
            Some("https://box.example.ts.net")
        );
        assert_eq!(serve_target(&status, "8080"), None);
        assert_eq!(serve_target(&serde_json::json!({}), "7733"), None);
    }
}
