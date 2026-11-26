//! API tests against a fake host backend: no SSH involved.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use gpuq::api::{Reads, Settings};
use gpuq::config::{Config, HostConfig, LockConfig};
use gpuq::coordinator::{Coordinator, Timing};
use gpuq::host::{Backend, Files, HostError, Launch, Mode, Poll, Probe};
use gpuq::model::{
    Gpu, GpuHistory, GpuProc, Item, LockHolder, LogEntry, ReloadReport, State, Status,
};
use gpuq::shell::ShellSettings;
use gpuq::store::Store;
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;

const TOKEN: &str = "test-token";

#[derive(Default)]
struct FakeState {
    gpus: HashMap<String, Vec<Gpu>>,
    holders: HashMap<String, Vec<LockHolder>>,
    jobs: HashMap<String, Files>,
    launches: Vec<(HostConfig, Launch)>,
    /// Job directory and host workdir of every poll.
    polls: Vec<(String, String)>,
    deadlines: Vec<(String, u64)>,
    signals: Vec<String>,
}

/// A fleet in memory. Launched jobs run until the test finishes them.
#[derive(Clone, Default)]
struct Fake(Arc<Mutex<FakeState>>);

impl Fake {
    fn state(&self) -> std::sync::MutexGuard<'_, FakeState> {
        self.0.lock().expect("fake lock")
    }

    fn add_host(&self, name: &str, cap: &str, mem_gib: u64) {
        let gpu = Gpu {
            index: 0,
            uuid: format!("GPU-{name}"),
            name: "Fake GPU".into(),
            cap: cap.into(),
            mem_total_mib: mem_gib * 1024,
            mem_used_mib: 0,
            util_pct: Some(0),
            power_w: Some(20.0),
            procs: Vec::new(),
        };
        self.state().gpus.insert(name.into(), vec![gpu]);
    }

    fn set_holders(&self, host: &str, holders: Vec<LockHolder>) {
        self.state().holders.insert(host.into(), holders);
    }

    fn set_procs(&self, host: &str, procs: Vec<GpuProc>) {
        self.state().gpus.get_mut(host).expect("host")[0].procs = procs;
    }

    fn dir_of(&self, id: i64) -> Option<String> {
        let prefix = format!("{id}-");
        self.state()
            .jobs
            .keys()
            .find(|k| k.starts_with(&prefix))
            .cloned()
    }

    fn finish(&self, id: i64, code: i32, output: &[u8]) {
        let dir = self.dir_of(id).expect("job was launched");
        let mut state = self.state();
        let files = state.jobs.get_mut(&dir).expect("job");
        files.log.extend_from_slice(output);
        files.exit = Some(code);
        files.alive = false;
    }

    fn launches(&self) -> Vec<(HostConfig, Launch)> {
        self.state().launches.clone()
    }
}

#[expect(clippy::unused_async_trait_impl, reason = "the fake answers at once")]
impl Backend for Fake {
    async fn probe(&self, host: &HostConfig) -> Result<Probe, HostError> {
        let state = self.state();
        let gpus = state
            .gpus
            .get(&host.name)
            .cloned()
            .ok_or_else(|| HostError::Unreachable {
                host: host.name.clone(),
                detail: "down".into(),
            })?;
        Ok(Probe {
            gpus,
            holders: state.holders.get(&host.name).cloned().unwrap_or_default(),
        })
    }

    async fn launch(&self, host: &HostConfig, launch: &Launch) -> Result<(), HostError> {
        let mut state = self.state();
        state.launches.push((host.clone(), launch.clone()));
        state.jobs.insert(
            launch.dir.clone(),
            Files {
                started: Some(gpuq::model::now()),
                exit: None,
                alive: true,
                log: Vec::new(),
            },
        );
        Ok(())
    }

    async fn poll(&self, host: &HostConfig, dir: &str, offset: u64) -> Result<Poll, HostError> {
        let mut state = self.state();
        state.polls.push((dir.to_owned(), host.workdir.clone()));
        Ok(match state.jobs.get(dir) {
            None => Poll::Missing,
            Some(files) => {
                let start = usize::try_from(offset).expect("small").min(files.log.len());
                Poll::Present(Files {
                    log: files.log[start..].to_vec(),
                    ..files.clone()
                })
            }
        })
    }

    async fn signal(&self, _host: &HostConfig, dir: &str) -> Result<(), HostError> {
        let mut state = self.state();
        state.signals.push(dir.into());
        if let Some(files) = state.jobs.get_mut(dir) {
            files.exit = Some(143);
            files.alive = false;
        }
        Ok(())
    }

    async fn set_deadline(
        &self,
        _host: &HostConfig,
        dir: &str,
        secs: u64,
    ) -> Result<(), HostError> {
        let mut state = self.state();
        state.deadlines.push((dir.into(), secs));
        if secs == 0
            && let Some(files) = state.jobs.get_mut(dir)
        {
            files.exit = Some(0);
            files.alive = false;
        }
        Ok(())
    }
}

fn host(name: &str, tags: &[&str]) -> HostConfig {
    HostConfig {
        name: name.into(),
        alias: None,
        workdir: "~/gpuq".into(),
        tags: tags.iter().map(|t| (*t).to_owned()).collect(),
        ignore_procs: Vec::new(),
        lock: LockConfig {
            file: "/tmp/gpu.lock".into(),
            wrapper: None,
        },
    }
}

fn scratch(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "api-{name}-{}-{}",
        std::process::id(),
        gpuq::model::now()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("logs")).expect("scratch dir");
    dir
}

const TIMING: Timing = Timing {
    probe: Some(Duration::from_millis(30)),
    follow: Duration::from_millis(10),
};

/// Starts a coordinator over `fake` with hosts `a` (`sm_120`, 32 GiB) and
/// `b` (`sm_89`, 24 GiB), keeping its database in `dir`.
fn start(fake: &Fake, dir: &std::path::Path) -> Router {
    start_with(fake, dir, Reads::Token)
}

fn start_with(fake: &Fake, dir: &std::path::Path, reads: Reads) -> Router {
    start_settings(
        fake,
        dir,
        Settings {
            reads,
            ..Settings::new(TOKEN.into())
        },
    )
}

fn start_settings(fake: &Fake, dir: &std::path::Path, settings: Settings) -> Router {
    let config = Config {
        probe_secs: 1,
        ssh: vec!["ssh".into()],
        hosts: vec![host("a", &["big"]), host("b", &[])],
    };
    let store = Store::open(&dir.join("gpuq.db")).expect("store");
    let coord =
        Coordinator::new(fake.clone(), config, store, dir.join("logs"), TIMING).expect("coord");
    coord.start().expect("start");
    gpuq::api::router(coord, settings)
}

fn fleet() -> Fake {
    let fake = Fake::default();
    fake.add_host("a", "sm_120", 32);
    fake.add_host("b", "sm_89", 24);
    fake
}

async fn call(app: &Router, method: &str, uri: &str, body: Option<Value>) -> (StatusCode, Vec<u8>) {
    let mut req = Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", format!("Bearer {TOKEN}"));
    if method == "POST" {
        req = req.header("content-type", "application/json");
    }
    let body = body.map_or_else(Body::empty, |b| Body::from(b.to_string()));
    let resp = app
        .clone()
        .oneshot(req.body(body).expect("request"))
        .await
        .expect("response");
    let status = resp.status();
    let bytes = resp.into_body().collect().await.expect("body").to_bytes();
    (status, bytes.to_vec())
}

async fn json_call<T: serde::de::DeserializeOwned>(
    app: &Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> T {
    let (status, bytes) = call(app, method, uri, body).await;
    assert!(
        status.is_success(),
        "{method} {uri}: {status} {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).expect("json body")
}

async fn wait(app: &Router, id: i64, until: &str) -> Item {
    json_call(
        app,
        "GET",
        &format!("/api/items/{id}/wait?until={until}&timeout=5"),
        None,
    )
    .await
}

async fn submit(app: &Router, body: Value) -> Item {
    json_call(app, "POST", "/api/jobs", Some(body)).await
}

#[tokio::test]
async fn job_runs_and_reports_exit_code_and_log() {
    let fake = fleet();
    let app = start(&fake, &scratch("job"));

    let item = submit(&app, json!({"command": "nvidia-smi", "agent": "tester"})).await;
    assert_eq!(item.state, State::Queued);
    let item = wait(&app, item.id, "running").await;
    assert_eq!(item.state, State::Running);
    assert!(item.host.is_some());

    fake.finish(item.id, 3, b"hello\nworld\n");
    let item = wait(&app, item.id, "ended").await;
    assert_eq!(item.state, State::Exited);
    assert_eq!(item.exit_code, Some(3));

    let (status, log) = call(&app, "GET", &format!("/api/items/{}/log", item.id), None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(log, b"hello\nworld\n");
    let (_, followed) = call(
        &app,
        "GET",
        &format!("/api/items/{}/log?follow=true&offset=6", item.id),
        None,
    )
    .await;
    assert_eq!(followed, b"world\n");

    let events: Vec<(i64, String)> =
        json_call(&app, "GET", &format!("/api/items/{}/events", item.id), None).await;
    assert!(
        events
            .iter()
            .any(|(_, e)| e.contains("exited with status 3")),
        "{events:?}"
    );
}

async fn status_without_token(app: &Router, method: &str, uri: &str) -> StatusCode {
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(json!({"command": "true"}).to_string()))
        .expect("request");
    app.clone().oneshot(req).await.expect("response").status()
}

#[tokio::test]
async fn token_guards_writes_and_optionally_reads() {
    let fake = fleet();
    let guarded = start(&fake, &scratch("token"));
    assert_eq!(
        status_without_token(&guarded, "POST", "/api/jobs").await,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        status_without_token(&guarded, "GET", "/api/status").await,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        status_without_token(&guarded, "GET", "/api/items/1/log").await,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        status_without_token(&guarded, "GET", "/").await,
        StatusCode::OK
    );
    let with_query = format!("/api/status?token={TOKEN}");
    assert_eq!(
        status_without_token(&guarded, "GET", &with_query).await,
        StatusCode::OK
    );
    assert_eq!(
        status_without_token(&guarded, "GET", "/api/status?token=wrong").await,
        StatusCode::UNAUTHORIZED
    );

    let open = start_with(&fleet(), &scratch("open"), Reads::Open);
    assert_eq!(
        status_without_token(&open, "GET", "/api/status").await,
        StatusCode::OK
    );
    assert_eq!(
        status_without_token(&open, "POST", "/api/jobs").await,
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn requirements_pick_the_host() {
    let fake = fleet();
    let app = start(&fake, &scratch("req"));
    let small = submit(&app, json!({"command": "x", "req": {"caps": ["sm_89"]}})).await;
    let big = submit(&app, json!({"command": "x", "req": {"min_mem_mib": 30000}})).await;
    let tagged = submit(&app, json!({"command": "x", "req": {"hosts": ["big"]}})).await;
    assert_eq!(
        wait(&app, small.id, "running").await.host.as_deref(),
        Some("b")
    );
    assert_eq!(
        wait(&app, big.id, "running").await.host.as_deref(),
        Some("a")
    );
    // Host a is busy with `big`, so the tagged job waits.
    let status: Status = json_call(&app, "GET", "/api/status", None).await;
    let entry = status
        .queue
        .iter()
        .find(|e| e.item.id == tagged.id)
        .expect("tagged job is queued");
    assert_eq!(entry.eligible, 1);
    fake.finish(big.id, 0, b"");
    assert_eq!(
        wait(&app, tagged.id, "running").await.host.as_deref(),
        Some("a")
    );
}

#[tokio::test]
async fn foreign_lock_holders_and_processes_block_dispatch() {
    let fake = fleet();
    fake.set_holders(
        "a",
        vec![LockHolder {
            pid: 42,
            cmd: "flock /tmp/gpu.lock python train.py".into(),
        }],
    );
    fake.set_procs(
        "b",
        vec![GpuProc {
            pid: 7,
            name: "someone-elses-job".into(),
            mem_mib: Some(1000),
        }],
    );
    let app = start(&fake, &scratch("block"));
    let item = submit(&app, json!({"command": "x"})).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let status: Status = json_call(&app, "GET", "/api/status", None).await;
    assert_eq!(status.queue.len(), 1, "both GPUs are busy");
    assert_eq!(status.hosts[0].holders.len(), 1);
    assert_eq!(fake.launches(), Vec::new());

    fake.set_procs("b", Vec::new());
    assert_eq!(
        wait(&app, item.id, "running").await.host.as_deref(),
        Some("b")
    );
    assert_eq!(
        fake.state().signals,
        Vec::<String>::new(),
        "foreign work untouched"
    );
}

#[tokio::test]
async fn priority_and_cancel() {
    let fake = fleet();
    fake.set_holders(
        "a",
        vec![LockHolder {
            pid: 1,
            cmd: "x".into(),
        }],
    );
    fake.set_holders(
        "b",
        vec![LockHolder {
            pid: 1,
            cmd: "x".into(),
        }],
    );
    let app = start(&fake, &scratch("prio"));
    let first = submit(&app, json!({"command": "one"})).await;
    let second = submit(&app, json!({"command": "two"})).await;
    let _: Item = json_call(
        &app,
        "POST",
        &format!("/api/items/{}/priority", second.id),
        Some(json!({"priority": 5})),
    )
    .await;
    let status: Status = json_call(&app, "GET", "/api/status", None).await;
    let order: Vec<i64> = status.queue.iter().map(|e| e.item.id).collect();
    assert_eq!(order, [second.id, first.id]);

    let cancelled: Item = json_call(
        &app,
        "POST",
        &format!("/api/items/{}/cancel", first.id),
        None,
    )
    .await;
    assert_eq!(cancelled.state, State::Cancelled);

    fake.set_holders("b", Vec::new());
    let running = wait(&app, second.id, "running").await;
    let _: Item = json_call(
        &app,
        "POST",
        &format!("/api/items/{}/cancel", running.id),
        None,
    )
    .await;
    let ended = wait(&app, running.id, "ended").await;
    assert_eq!(ended.state, State::Cancelled);
    assert_eq!(fake.state().signals.len(), 1);

    let (status, _) = call(
        &app,
        "POST",
        &format!("/api/items/{}/cancel", ended.id),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
}

#[tokio::test]
async fn lease_exec_renew_release() {
    let fake = fleet();
    let app = start(&fake, &scratch("lease"));
    let lease: Item = json_call(
        &app,
        "POST",
        "/api/leases",
        Some(json!({"secs": 600, "req": {"caps": ["sm_120"]}})),
    )
    .await;
    let lease = wait(&app, lease.id, "running").await;
    assert_eq!(lease.state, State::Running);
    assert_eq!(lease.host.as_deref(), Some("a"));
    assert!(lease.expires_at.is_some());

    let job = submit(&app, json!({"command": "nvidia-smi", "lease_id": lease.id})).await;
    assert_eq!(job.state, State::Starting);
    assert_eq!(job.host.as_deref(), Some("a"));
    let job = wait(&app, job.id, "running").await;
    let launch = fake
        .launches()
        .into_iter()
        .find(|(_, l)| l.dir.starts_with(&format!("{}-", job.id)))
        .expect("exec launched");
    let Mode::Job { lease_dir, .. } = launch.1.mode else {
        panic!("exec launches a job");
    };
    assert_eq!(lease_dir, fake.dir_of(lease.id), "exec skips the lock");
    fake.finish(job.id, 0, b"ok\n");
    assert_eq!(wait(&app, job.id, "ended").await.exit_code, Some(0));

    let renewed: Item = json_call(
        &app,
        "POST",
        &format!("/api/leases/{}/renew", lease.id),
        Some(json!({"secs": 1200})),
    )
    .await;
    assert!(renewed.expires_at > lease.expires_at);

    let _: Item = json_call(
        &app,
        "POST",
        &format!("/api/leases/{}/release", lease.id),
        None,
    )
    .await;
    let ended = wait(&app, lease.id, "ended").await;
    assert_eq!(ended.state, State::Released);
    let deadlines: Vec<u64> = fake.state().deadlines.iter().map(|d| d.1).collect();
    assert_eq!(deadlines, [1200, 0]);

    // Exec into an ended lease is refused.
    let (status, _) = call(
        &app,
        "POST",
        "/api/jobs",
        Some(json!({"command": "x", "lease_id": lease.id})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
}

#[tokio::test]
async fn restart_reconciles_with_host_files() {
    let fake = fleet();
    let dir = scratch("restart");
    // Run the first coordinator on its own runtime, so that dropping the
    // runtime stops all of its tasks, as a coordinator restart would.
    let id = {
        let (fake, dir) = (fake.clone(), dir.clone());
        std::thread::spawn(move || {
            let rt = tokio::runtime::Runtime::new().expect("runtime");
            rt.block_on(async {
                let app = start(&fake, &dir);
                let item = submit(&app, json!({"command": "long"})).await;
                wait(&app, item.id, "running").await.id
            })
        })
        .join()
        .expect("first coordinator")
    };
    // The job ends on the host while no coordinator runs.
    fake.finish(id, 7, b"done while away\n");
    let app = start(&fake, &dir);
    let item = wait(&app, id, "ended").await;
    assert_eq!(item.state, State::Exited);
    assert_eq!(item.exit_code, Some(7));
    let (_, log) = call(&app, "GET", &format!("/api/items/{id}/log"), None).await;
    assert_eq!(log, b"done while away\n");
}

#[tokio::test]
async fn items_that_vanish_from_the_host_are_lost() {
    let fake = fleet();
    let dir = scratch("requeue");
    let app = start(&fake, &dir);
    let item = submit(&app, json!({"command": "x", "req": {"hosts": ["b"]}})).await;
    wait(&app, item.id, "running").await;
    // The host loses the job directory, for example to a wiped disk.
    {
        let mut state = fake.state();
        let key = state
            .jobs
            .keys()
            .find(|k| k.starts_with(&format!("{}-", item.id)))
            .cloned()
            .expect("launched");
        state.jobs.remove(&key);
    }
    let ended = wait(&app, item.id, "ended").await;
    assert_eq!(ended.state, State::Lost);
}

// ----- Config reload -----

fn host_block(name: &str, workdir: &str, extra: &str) -> String {
    format!(
        "[[host]]\nname = \"{name}\"\nworkdir = \"{workdir}\"\nlock = {{ file = \"/tmp/gpu.lock\" }}\n{extra}\n"
    )
}

/// Starts a coordinator whose host list is `dir/hosts.toml`, holding `toml`.
fn start_from_file(fake: &Fake, dir: &std::path::Path, toml: &str) -> Router {
    let path = dir.join("hosts.toml");
    std::fs::write(&path, toml).expect("write config");
    let config = Config::load(&path).expect("valid config");
    let store = Store::open(&dir.join("gpuq.db")).expect("store");
    let coord =
        Coordinator::new(fake.clone(), config, store, dir.join("logs"), TIMING).expect("coord");
    coord.watch_config(path);
    coord.start().expect("start");
    gpuq::api::router(coord, Settings::new(TOKEN.into()))
}

fn rewrite(dir: &std::path::Path, toml: &str) {
    std::fs::write(dir.join("hosts.toml"), toml).expect("write config");
}

async fn reload(app: &Router) -> ReloadReport {
    json_call(app, "POST", "/api/reload", None).await
}

async fn status(app: &Router) -> Status {
    json_call(app, "GET", "/api/status", None).await
}

/// Polls the status until `done` holds, for up to five seconds.
async fn status_until(app: &Router, done: impl Fn(&Status) -> bool) -> Status {
    for _ in 0..250 {
        let st = status(app).await;
        if done(&st) {
            return st;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!(
        "status never reached the expected state: {:?}",
        status(app).await
    );
}

#[tokio::test]
async fn reload_adds_and_changes_hosts() {
    let fake = fleet();
    let dir = scratch("reload-add");
    let app = start_from_file(&fake, &dir, &host_block("a", "~/gpuq", ""));
    let on_b = submit(&app, json!({"command": "x", "req": {"hosts": ["b"]}})).await;
    let st = status_until(&app, |st| {
        st.hosts.len() == 1 && st.hosts[0].seen_at.is_some()
    })
    .await;
    let entry = st
        .queue
        .iter()
        .find(|e| e.item.id == on_b.id)
        .expect("queued");
    assert!(entry.unplaceable, "no configured host is called b yet");

    let toml = host_block("a", "~/gpuq", "tags = [\"new\"]") + &host_block("b", "~/gpuq", "");
    rewrite(&dir, &toml);
    let report = reload(&app).await;
    assert_eq!(report.added, ["b"]);
    assert_eq!(report.changed, ["a"]);
    assert_eq!(report.removed, Vec::<String>::new());

    assert_eq!(
        wait(&app, on_b.id, "running").await.host.as_deref(),
        Some("b")
    );
    let tagged = submit(&app, json!({"command": "x", "req": {"hosts": ["new"]}})).await;
    assert_eq!(
        wait(&app, tagged.id, "running").await.host.as_deref(),
        Some("a")
    );
}

#[tokio::test]
async fn invalid_config_keeps_the_old_one() {
    let fake = fleet();
    let dir = scratch("reload-bad");
    let toml = host_block("a", "~/gpuq", "") + &host_block("b", "~/gpuq", "");
    let app = start_from_file(&fake, &dir, &toml);
    rewrite(&dir, "[[host]\nname = ");
    let (code, body) = call(&app, "POST", "/api/reload", None).await;
    assert_eq!(code, StatusCode::BAD_REQUEST);
    let body = String::from_utf8_lossy(&body);
    assert!(body.contains("keeping the previous config"), "{body}");

    // A duplicate host is caught by validation, not just parsing.
    rewrite(
        &dir,
        &(host_block("a", "~/gpuq", "") + &host_block("a", "~/gpuq", "")),
    );
    let (code, _) = call(&app, "POST", "/api/reload", None).await;
    assert_eq!(code, StatusCode::BAD_REQUEST);

    let st = status(&app).await;
    let names: Vec<&str> = st.hosts.iter().map(|h| h.name.as_str()).collect();
    assert_eq!(names, ["a", "b"]);
    let item = submit(&app, json!({"command": "x", "req": {"hosts": ["b"]}})).await;
    assert_eq!(
        wait(&app, item.id, "running").await.host.as_deref(),
        Some("b")
    );
}

#[tokio::test]
async fn removed_host_finishes_its_work_then_leaves() {
    let fake = fleet();
    let dir = scratch("reload-remove");
    let toml = host_block("a", "~/gpuq", "") + &host_block("b", "~/gpuq", "");
    let app = start_from_file(&fake, &dir, &toml);
    let running = submit(&app, json!({"command": "x", "req": {"hosts": ["b"]}})).await;
    wait(&app, running.id, "running").await;

    rewrite(&dir, &host_block("a", "~/gpuq", ""));
    assert_eq!(reload(&app).await.removed, ["b"]);
    let waiting = submit(&app, json!({"command": "y", "req": {"hosts": ["b"]}})).await;

    let st = status(&app).await;
    let b = st
        .hosts
        .iter()
        .find(|h| h.name == "b")
        .expect("b stays while busy");
    assert!(b.removed);
    assert!(st.active.iter().any(|i| i.id == running.id));
    let entry = st
        .queue
        .iter()
        .find(|e| e.item.id == waiting.id)
        .expect("queued");
    assert!(entry.unplaceable);

    fake.finish(running.id, 0, b"done\n");
    assert_eq!(wait(&app, running.id, "ended").await.state, State::Exited);
    let st = status_until(&app, |st| st.hosts.iter().all(|h| h.name != "b")).await;
    let entry = st.queue.iter().find(|e| e.item.id == waiting.id);
    assert!(
        entry.is_some_and(|e| e.unplaceable),
        "stays queued, not cancelled"
    );
}

#[tokio::test]
async fn running_jobs_keep_the_host_settings_they_started_with() {
    let fake = fleet();
    let dir = scratch("reload-change");
    let app = start_from_file(&fake, &dir, &host_block("a", "~/gpuq", ""));
    let first = submit(&app, json!({"command": "x"})).await;
    wait(&app, first.id, "running").await;
    let first_dir = fake.dir_of(first.id).expect("launched");

    rewrite(&dir, &host_block("a", "/elsewhere", ""));
    assert_eq!(reload(&app).await.changed, ["a"]);
    tokio::time::sleep(Duration::from_millis(100)).await;
    fake.finish(first.id, 0, b"");
    wait(&app, first.id, "ended").await;
    let workdirs: Vec<String> = fake
        .state()
        .polls
        .iter()
        .filter(|(d, _)| *d == first_dir)
        .map(|(_, w)| w.clone())
        .collect();
    assert_ne!(workdirs, Vec::<String>::new());
    assert!(workdirs.iter().all(|w| w == "~/gpuq"), "{workdirs:?}");

    let second = submit(&app, json!({"command": "x"})).await;
    wait(&app, second.id, "running").await;
    let launched_in: Vec<String> = fake
        .launches()
        .iter()
        .map(|(host, _)| host.workdir.clone())
        .collect();
    assert_eq!(launched_in, ["~/gpuq", "/elsewhere"]);
}

#[tokio::test]
async fn config_file_changes_reload_without_a_request() {
    let fake = fleet();
    let dir = scratch("reload-auto");
    let app = start_from_file(&fake, &dir, &host_block("a", "~/gpuq", ""));
    rewrite(
        &dir,
        &(host_block("a", "~/gpuq", "") + &host_block("b", "~/gpuq", "")),
    );
    let st = status_until(&app, |st| st.hosts.iter().any(|h| h.name == "b")).await;
    assert!(st.hosts.iter().all(|h| !h.removed));
}

// ----- Hardware monitor -----

#[tokio::test]
async fn status_carries_the_probe_interval_and_history_grows() {
    let fake = fleet();
    let app = start(&fake, &scratch("history"));
    let st = status_until(&app, |st| st.hosts.iter().all(|h| h.seen_at.is_some())).await;
    // The UI marks a host stale after three probe intervals.
    assert_eq!(st.probe_secs, 1);
    assert!(!st.shell);

    fake.state().gpus.get_mut("a").expect("host a")[0].util_pct = Some(87);
    let mut history: Vec<GpuHistory> = Vec::new();
    for _ in 0..250 {
        history = json_call(&app, "GET", "/api/history", None).await;
        let a = history.iter().find(|h| h.host == "a");
        if a.is_some_and(|a| a.samples.last().and_then(|s| s.util_pct) == Some(87)) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let a = history
        .iter()
        .find(|h| h.host == "a")
        .expect("history of a");
    assert_eq!(a.uuid, "GPU-a");
    assert!(a.samples.len() >= 2, "{a:?}");
    assert_eq!(a.samples[0].util_pct, Some(0));
    assert_eq!(a.samples.last().and_then(|s| s.util_pct), Some(87));
    assert!(a.samples.windows(2).all(|w| w[0].at <= w[1].at));
    assert!(history.iter().any(|h| h.host == "b"));
}

// ----- Web UI -----

#[tokio::test]
async fn serves_the_built_ui_and_its_assets() {
    let app = start(&fleet(), &scratch("ui"));
    let req = Request::builder()
        .uri("/")
        .body(Body::empty())
        .expect("request");
    let resp = app.clone().oneshot(req).await.expect("response");
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(
        resp.headers()["content-type"]
            .to_str()
            .expect("ascii")
            .starts_with("text/html")
    );
    let html = resp.into_body().collect().await.expect("body").to_bytes();
    let html = String::from_utf8(html.to_vec()).expect("utf-8");
    // Every file the page loads is compiled in, so `web/dist` is complete.
    let assets: Vec<&str> = html
        .split('"')
        .filter(|s| s.starts_with("/assets/"))
        .collect();
    assert!(!assets.is_empty(), "index.html loads no assets: {html}");
    for path in assets {
        let req = Request::builder()
            .uri(path)
            .body(Body::empty())
            .expect("request");
        let resp = app.clone().oneshot(req).await.expect("response");
        assert_eq!(resp.status(), StatusCode::OK, "{path}");
        assert!(
            resp.headers()["cache-control"]
                .to_str()
                .expect("ascii")
                .contains("immutable")
        );
    }
    let req = Request::builder()
        .uri("/nope.js")
        .body(Body::empty())
        .expect("request");
    let resp = app.clone().oneshot(req).await.expect("response");
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

// ----- Remote shell -----

/// A stand-in for `ssh`: `sh -c <script>` gets `-tt` as `$0` and the host
/// alias as `$1`.
fn fake_ssh(script: &str) -> Vec<String> {
    vec!["sh".into(), "-c".into(), script.into()]
}

fn shell_settings(script: &str, idle: Duration) -> Settings {
    Settings {
        shell: Some(ShellSettings {
            ssh: fake_ssh(script),
            idle,
        }),
        ..Settings::new(TOKEN.into())
    }
}

async fn shell_status(
    app: &Router,
    uri: &str,
    token: Option<&str>,
    origin: Option<&str>,
) -> StatusCode {
    let mut req = Request::builder()
        .uri(uri)
        .header("host", "127.0.0.1:7733")
        .header("connection", "upgrade")
        .header("upgrade", "websocket")
        .header("sec-websocket-version", "13")
        .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==");
    if let Some(t) = token {
        req = req.header("authorization", format!("Bearer {t}"));
    }
    if let Some(o) = origin {
        req = req.header("origin", o);
    }
    let req = req.body(Body::empty()).expect("request");
    app.clone().oneshot(req).await.expect("response").status()
}

#[tokio::test]
async fn shell_is_off_by_default() {
    let app = start(&fleet(), &scratch("shell-off"));
    let origin = Some("http://127.0.0.1:7733");
    assert_eq!(
        shell_status(&app, "/api/shell?host=a", Some(TOKEN), origin).await,
        StatusCode::NOT_FOUND
    );
    assert!(!status(&app).await.shell);
}

#[tokio::test]
async fn shell_needs_the_token_the_origin_and_a_configured_host() {
    let fake = fleet();
    let settings = Settings {
        reads: Reads::Open,
        ..shell_settings("true", Duration::from_secs(60))
    };
    let app = start_settings(&fake, &scratch("shell-guard"), settings);
    let origin = Some("http://127.0.0.1:7733");
    assert!(status(&app).await.shell);
    // Open reads don't open the shell.
    assert_eq!(
        shell_status(&app, "/api/shell?host=a", None, origin).await,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        shell_status(&app, "/api/shell?host=a", Some("wrong"), origin).await,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        shell_status(&app, "/api/shell?host=a", Some(TOKEN), None).await,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        shell_status(
            &app,
            "/api/shell?host=a",
            Some(TOKEN),
            Some("https://evil.example")
        )
        .await,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        shell_status(&app, "/api/shell?host=elsewhere", Some(TOKEN), origin).await,
        StatusCode::NOT_FOUND
    );
    // Without a real connection to upgrade, a request that passes every
    // check fails only at the upgrade itself.
    let passed = shell_status(&app, "/api/shell?host=a", Some(TOKEN), origin).await;
    assert!(
        ![
            StatusCode::UNAUTHORIZED,
            StatusCode::FORBIDDEN,
            StatusCode::NOT_FOUND
        ]
        .contains(&passed),
        "{passed}"
    );
}

/// Serves `app` on a loopback port and returns its address.
async fn serve_tcp(app: Router) -> std::net::SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .await
        .expect("serve");
    });
    addr
}

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn open_shell(addr: std::net::SocketAddr, host: &str) -> Socket {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let mut req = format!("ws://{addr}/api/shell?host={host}&token={TOKEN}")
        .into_client_request()
        .expect("request");
    req.headers_mut()
        .insert("origin", format!("http://{addr}").parse().expect("header"));
    tokio_tungstenite::connect_async(req)
        .await
        .expect("upgrade")
        .0
}

/// Reads terminal output until the server closes the socket; returns the
/// output and the close reason.
async fn read_until_close(socket: &mut Socket) -> (String, String) {
    use futures_util::StreamExt;
    use tokio_tungstenite::tungstenite::Message;
    let mut out = Vec::new();
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(10), socket.next())
            .await
            .expect("shell answers within 10 s");
        match msg {
            Some(Ok(Message::Binary(b))) => out.extend_from_slice(&b),
            Some(Ok(Message::Close(frame))) => {
                let reason = frame.map(|f| f.reason.to_string()).unwrap_or_default();
                return (String::from_utf8_lossy(&out).into_owned(), reason);
            }
            Some(Ok(_)) => {}
            other => panic!("socket ended without a close frame: {other:?}"),
        }
    }
}

async fn log_texts(app: &Router) -> Vec<String> {
    let log: Vec<LogEntry> = json_call(app, "GET", "/api/log?limit=50", None).await;
    log.into_iter().map(|e| e.text).collect()
}

#[tokio::test]
async fn shell_session_runs_on_a_pty_and_is_logged() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;
    let script = r#"[ -t 0 ] && echo "tty for $1"; read line; echo "got:$line""#;
    let app = start_settings(
        &fleet(),
        &scratch("shell-run"),
        shell_settings(script, Duration::from_secs(60)),
    );
    let addr = serve_tcp(app.clone()).await;
    let mut socket = open_shell(addr, "a").await;
    socket
        .send(Message::Text(r#"{"cols":100,"rows":30}"#.into()))
        .await
        .expect("resize");
    socket
        .send(Message::Binary(b"ping\r".to_vec().into()))
        .await
        .expect("send");
    let (out, reason) = read_until_close(&mut socket).await;
    assert!(out.contains("tty for a"), "{out:?}");
    assert!(out.contains("got:ping"), "{out:?}");
    assert_eq!(reason, "the shell exited");

    let log = log_texts(&app).await;
    let opened = log
        .iter()
        .find(|t| t.starts_with("shell on a opened by 127.0.0.1:"));
    assert!(opened.is_some(), "{log:?}");
    assert!(
        log.iter()
            .any(|t| t.starts_with("shell on a opened by 127.0.0.1:")
                && t.ends_with(": the shell exited")),
        "{log:?}"
    );
}

#[tokio::test]
async fn idle_shell_is_closed() {
    let app = start_settings(
        &fleet(),
        &scratch("shell-idle"),
        shell_settings("sleep 30", Duration::from_millis(300)),
    );
    let addr = serve_tcp(app.clone()).await;
    let mut socket = open_shell(addr, "b").await;
    let (_, reason) = read_until_close(&mut socket).await;
    assert_eq!(reason, "idle timeout");
    assert!(
        log_texts(&app)
            .await
            .iter()
            .any(|t| t.ends_with(": idle timeout"))
    );
}
