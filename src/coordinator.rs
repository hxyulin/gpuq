//! The coordinator: queue, dispatch, host monitoring and job following.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::time::{Duration, SystemTime};

use tokio::io::AsyncWriteExt;
use tokio::sync::{Notify, watch};

use crate::config::{Config, HostConfig};
use crate::dispatch::{self, Assignment, FleetGpu, Queued};
use crate::host::{Backend, HostError, Launch, Mode, Poll};
use crate::model::{
    self, Gpu, GpuHistory, HostStatus, Item, ItemId, JobRequest, Kind, LeaseRequest, LogEntry,
    QueueEntry, ReloadReport, Sample, State, Status, Stop,
};
use crate::reconcile::{self, Step};
use crate::store::{Store, StoreError};

/// How often the coordinator talks to hosts.
#[derive(Clone, Copy, Debug)]
pub struct Timing {
    /// Between probes of each host; `None` uses `probe_secs` from the config.
    pub probe: Option<Duration>,
    /// Between polls of each item on a host.
    pub follow: Duration,
}

/// What [`Coordinator::wait`] waits for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Until {
    /// The item left the queue.
    Dispatched,
    /// The item holds the host lock, or ended.
    Running,
    /// The item ended.
    Ended,
}

impl Until {
    fn reached(self, state: State) -> bool {
        match self {
            Self::Dispatched => state != State::Queued,
            Self::Running => state == State::Running || state.is_terminal(),
            Self::Ended => state.is_terminal(),
        }
    }
}

/// Why a coordinator request failed.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("no item {0}")]
    NotFound(ItemId),
    #[error("{0}")]
    Conflict(String),
    #[error("{0}")]
    Invalid(String),
    /// The config file could not be loaded; the old config stays in effect.
    #[error("{0}")]
    Config(String),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Host(#[from] HostError),
}

/// Recently finished items shown in the status.
const RECENT: u32 = 20;

/// A probe older than this many probe intervals makes a host count as down.
const STALE_PROBES: u32 = 3;

/// Readings kept per GPU for `/api/history`: 30 minutes at the default
/// 5-second probe interval.
const HISTORY: usize = 360;

/// The coordinator. Clones share one state.
pub struct Coordinator<B> {
    inner: Arc<Inner<B>>,
}

impl<B> Clone for Coordinator<B> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

/// The config file and the modification stamp of its last load attempt.
struct ConfigFile {
    path: PathBuf,
    stamp: Option<(SystemTime, u64)>,
}

struct Inner<B> {
    backend: B,
    config: RwLock<Arc<Config>>,
    config_file: Mutex<Option<ConfigFile>>,
    /// Hosts that have a monitor task.
    monitors: Mutex<HashSet<String>>,
    timing: Timing,
    logs_dir: PathBuf,
    store: Mutex<Store>,
    hosts: Mutex<HashMap<String, HostStatus>>,
    /// The GPUs last seen on each host, kept while a host is down.
    inventory: Mutex<HashMap<String, Vec<Gpu>>>,
    /// Recent readings per host and GPU UUID, oldest first.
    history: Mutex<HashMap<(String, String), VecDeque<Sample>>>,
    following: Mutex<HashSet<ItemId>>,
    wake: Mutex<HashMap<String, Arc<Notify>>>,
    changes: watch::Sender<u64>,
    log_ticks: watch::Sender<u64>,
    dispatching: tokio::sync::Mutex<()>,
}

impl<B: Backend> Coordinator<B> {
    /// Creates a coordinator. Call [`Coordinator::start`] to begin work.
    ///
    /// # Errors
    ///
    /// Returns an error if the inventory cannot be read from `store`.
    pub fn new(
        backend: B,
        config: Config,
        store: Store,
        logs_dir: PathBuf,
        timing: Timing,
    ) -> Result<Self, Error> {
        let inventory = store.inventory()?.into_iter().collect();
        Ok(Self {
            inner: Arc::new(Inner {
                backend,
                config: RwLock::new(Arc::new(config)),
                config_file: Mutex::new(None),
                monitors: Mutex::new(HashSet::new()),
                timing,
                logs_dir,
                store: Mutex::new(store),
                hosts: Mutex::new(HashMap::new()),
                inventory: Mutex::new(inventory),
                history: Mutex::new(HashMap::new()),
                following: Mutex::new(HashSet::new()),
                wake: Mutex::new(HashMap::new()),
                changes: watch::channel(0).0,
                log_ticks: watch::channel(0).0,
                dispatching: tokio::sync::Mutex::new(()),
            }),
        })
    }

    /// Starts host monitors and resumes following items left on hosts.
    ///
    /// # Errors
    ///
    /// Returns an error if the database cannot be read.
    pub fn start(&self) -> Result<(), Error> {
        let on_hosts = self.store().in_states(&[State::Starting, State::Running])?;
        self.event(
            None,
            &format!("coordinator started; {} items on hosts", on_hosts.len()),
        );
        for item in on_hosts {
            self.spawn_follow(item.id);
        }
        for host in &self.config().hosts {
            self.spawn_monitor(&host.name);
        }
        if self.config_file().is_some() {
            let this = self.clone();
            tokio::spawn(async move { this.watch_config_file().await });
        }
        Ok(())
    }

    /// Reloads the config from `path` when it changes, from [`Coordinator::reload`]
    /// and from a check of its modification time every probe interval. Call
    /// before [`Coordinator::start`].
    ///
    /// # Panics
    ///
    /// Panics if an internal lock is poisoned.
    pub fn watch_config(&self, path: PathBuf) {
        let stamp = file_stamp(&path);
        *self
            .inner
            .config_file
            .lock()
            .expect("config file lock poisoned") = Some(ConfigFile { path, stamp });
    }

    fn config_file(&self) -> Option<PathBuf> {
        self.inner
            .config_file
            .lock()
            .expect("config file lock poisoned")
            .as_ref()
            .map(|f| f.path.clone())
    }

    /// The configuration in effect now.
    ///
    /// # Panics
    ///
    /// Panics if an internal lock is poisoned.
    #[must_use]
    pub fn config(&self) -> Arc<Config> {
        Arc::clone(&self.inner.config.read().expect("config lock poisoned"))
    }

    fn probe_interval(&self, config: &Config) -> Duration {
        self.inner
            .timing
            .probe
            .unwrap_or_else(|| Duration::from_secs(config.probe_secs))
    }

    /// Returns a receiver that changes whenever the status does.
    #[must_use]
    pub fn changes(&self) -> watch::Receiver<u64> {
        self.inner.changes.subscribe()
    }

    /// Returns a receiver that changes whenever a log grows.
    #[must_use]
    pub fn log_ticks(&self) -> watch::Receiver<u64> {
        self.inner.log_ticks.subscribe()
    }

    /// Where the coordinator keeps an item's log.
    #[must_use]
    pub fn log_path(&self, id: ItemId) -> PathBuf {
        log_file(&self.inner.logs_dir, id)
    }

    fn store(&self) -> MutexGuard<'_, Store> {
        self.inner.store.lock().expect("store lock poisoned")
    }

    fn bump(&self) {
        self.inner.changes.send_modify(|v| *v += 1);
    }

    /// Records `text` in the event log, outside any item.
    pub fn note(&self, text: &str) {
        self.event(None, text);
    }

    /// Returns the `limit` most recent events, newest first.
    ///
    /// # Errors
    ///
    /// Returns an error if the database cannot be read.
    pub fn log(&self, limit: u32) -> Result<Vec<LogEntry>, Error> {
        Ok(self.store().log(limit)?)
    }

    /// Returns the recent readings of every GPU, oldest first.
    ///
    /// # Panics
    ///
    /// Panics if an internal lock is poisoned.
    #[must_use]
    pub fn history(&self) -> Vec<GpuHistory> {
        let history = self.inner.history.lock().expect("history lock poisoned");
        let mut out: Vec<GpuHistory> = history
            .iter()
            .map(|((host, uuid), samples)| GpuHistory {
                host: host.clone(),
                uuid: uuid.clone(),
                samples: samples.iter().copied().collect(),
            })
            .collect();
        out.sort_by(|a, b| (&a.host, &a.uuid).cmp(&(&b.host, &b.uuid)));
        out
    }

    fn event(&self, item: Option<ItemId>, text: &str) {
        if let Some(id) = item {
            tracing::info!(item = id, "{text}");
        } else {
            tracing::info!("{text}");
        }
        if let Err(e) = self.store().event(model::now(), item, text) {
            tracing::warn!("recording event: {e}");
        }
    }

    fn wake_host(&self, host: &str) {
        if let Some(n) = self
            .inner
            .wake
            .lock()
            .expect("wake lock poisoned")
            .get(host)
        {
            n.notify_one();
        }
    }

    // ----- Requests -----

    /// Queues a job, or starts it at once inside a lease.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Invalid`] for an empty command and [`Error::Conflict`]
    /// if the named lease is not active.
    pub fn submit_job(&self, req: JobRequest) -> Result<Item, Error> {
        if req.command.trim().is_empty() {
            return Err(Error::Invalid("empty command".into()));
        }
        let mut item = blank(Kind::Job);
        item.command = Some(req.command);
        item.cwd = req.cwd;
        item.req = req.req;
        item.label = req.label;
        item.agent = req.agent;
        item.priority = req.priority;
        item.est_secs = req.est_secs;
        item.limit_secs = req.limit_secs;
        let lease = match req.lease_id {
            None => None,
            Some(lid) => {
                let lease = self.store().get(lid)?.ok_or(Error::NotFound(lid))?;
                if lease.kind != Kind::Lease || lease.state != State::Running {
                    return Err(Error::Conflict(format!("lease {lid} is not active")));
                }
                item.lease_id = Some(lid);
                if item.agent.is_none() {
                    item.agent.clone_from(&lease.agent);
                }
                item.state = State::Starting;
                item.host.clone_from(&lease.host);
                item.gpu_index = lease.gpu_index;
                item.gpu_uuid.clone_from(&lease.gpu_uuid);
                Some(lease)
            }
        };
        let item = self.store().insert(&item, &self.inner.logs_dir)?;
        if let Some(lease) = &lease {
            // An exec runs with the settings its lease started with.
            let store = self.store();
            if let Some(host) = store.host_config(lease.id)? {
                store.set_host_config(item.id, &host)?;
            }
            drop(store);
            self.event(Some(item.id), &format!("exec in lease {}", lease.id));
            self.spawn_launch(item.clone(), Some(dir_name(lease)));
        } else {
            self.event(Some(item.id), "queued");
            self.spawn_dispatch();
        }
        self.bump();
        Ok(item)
    }

    /// Queues a lease request.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Invalid`] for a zero length.
    pub fn submit_lease(&self, req: LeaseRequest) -> Result<Item, Error> {
        if req.secs == 0 {
            return Err(Error::Invalid("lease length must be positive".into()));
        }
        let mut item = blank(Kind::Lease);
        item.lease_secs = Some(req.secs);
        item.req = req.req;
        item.label = req.label;
        item.agent = req.agent;
        item.priority = req.priority;
        let item = self.store().insert(&item, &self.inner.logs_dir)?;
        self.event(Some(item.id), "lease queued");
        self.spawn_dispatch();
        self.bump();
        Ok(item)
    }

    /// Looks up an item.
    ///
    /// # Errors
    ///
    /// Returns [`Error::NotFound`] for an unknown id.
    pub fn item(&self, id: ItemId) -> Result<Item, Error> {
        self.store().get(id)?.ok_or(Error::NotFound(id))
    }

    /// Returns an item's events, oldest first.
    ///
    /// # Errors
    ///
    /// Returns an error if the database cannot be read.
    pub fn events(&self, id: ItemId) -> Result<Vec<(i64, String)>, Error> {
        Ok(self.store().events(id)?)
    }

    /// Returns the `limit` most recent items, newest first.
    ///
    /// # Errors
    ///
    /// Returns an error if the database cannot be read.
    pub fn items(&self, limit: u32) -> Result<Vec<Item>, Error> {
        Ok(self.store().recent(limit, false)?)
    }

    /// Waits until `id` reaches `until` or `timeout` passes, then returns it.
    ///
    /// # Errors
    ///
    /// Returns [`Error::NotFound`] for an unknown id.
    pub async fn wait(&self, id: ItemId, until: Until, timeout: Duration) -> Result<Item, Error> {
        let mut changes = self.changes();
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let item = self.item(id)?;
            if until.reached(item.state) {
                return Ok(item);
            }
            tokio::select! {
                res = changes.changed() => if res.is_err() { return Ok(item) },
                () = tokio::time::sleep_until(deadline) => return Ok(item),
            }
        }
    }

    /// Changes an item's manual priority.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Conflict`] for an item that has ended.
    pub fn set_priority(&self, id: ItemId, priority: i64) -> Result<Item, Error> {
        let mut item = self.item(id)?;
        if item.state.is_terminal() {
            return Err(Error::Conflict(format!("item {id} has ended")));
        }
        item.priority = priority;
        self.store().save(&item)?;
        self.event(Some(id), &format!("priority {priority}"));
        self.bump();
        self.spawn_dispatch();
        Ok(item)
    }

    /// Cancels an item. A queued item ends at once; an item on a host gets
    /// SIGTERM and ends when its host reports it gone.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Conflict`] for an item that has ended, or a host error
    /// if the signal could not be sent; the coordinator then still treats the
    /// item as cancelled once it ends.
    pub async fn cancel(&self, id: ItemId) -> Result<Item, Error> {
        self.stop(id, Stop::Cancel).await
    }

    /// Releases a lease.
    ///
    /// # Errors
    ///
    /// As for [`Coordinator::cancel`], and [`Error::Conflict`] for a job.
    pub async fn release(&self, id: ItemId) -> Result<Item, Error> {
        if self.item(id)?.kind != Kind::Lease {
            return Err(Error::Conflict(format!("item {id} is not a lease")));
        }
        self.stop(id, Stop::Release).await
    }

    async fn stop(&self, id: ItemId, stop: Stop) -> Result<Item, Error> {
        let mut item = self.item(id)?;
        if item.state.is_terminal() {
            return Err(Error::Conflict(format!(
                "item {id} has ended ({})",
                item.state
            )));
        }
        item.stop = Some(stop);
        if item.state == State::Queued {
            item.state = reconcile::final_state(item.kind, Some(stop), None, false);
            item.ended_at = Some(model::now());
            self.store().save(&item)?;
            self.event(Some(id), &format!("{} while queued", item.state));
            self.bump();
            return Ok(item);
        }
        self.store().save(&item)?;
        self.event(Some(id), &format!("{stop:?} requested").to_lowercase());
        let host = self.host_of(&item)?;
        let dir = dir_name(&item);
        // A running lease ends cleanly through its deadline; anything else,
        // including a lease still waiting for the lock, gets a signal.
        if stop == Stop::Release && item.state == State::Running {
            self.inner.backend.set_deadline(&host, &dir, 0).await?;
        } else {
            self.inner.backend.signal(&host, &dir).await?;
        }
        self.bump();
        Ok(item)
    }

    /// Extends an active lease to end `secs` from now.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Conflict`] unless the item is an active lease, or a host
    /// error if the new deadline could not be written.
    pub async fn renew(&self, id: ItemId, secs: u64) -> Result<Item, Error> {
        let mut item = self.item(id)?;
        if item.kind != Kind::Lease || item.state != State::Running || item.stop.is_some() {
            return Err(Error::Conflict(format!("item {id} is not an active lease")));
        }
        if secs == 0 {
            return Err(Error::Invalid("lease length must be positive".into()));
        }
        let host = self.host_of(&item)?;
        self.inner
            .backend
            .set_deadline(&host, &dir_name(&item), secs)
            .await?;
        item.expires_at = Some(model::now() + to_i64(secs));
        self.store().save(&item)?;
        self.event(Some(id), &format!("renewed for {secs}s"));
        self.bump();
        Ok(item)
    }

    /// The host settings for an item: those it was launched with, or the
    /// current config's for an item launched before they were recorded.
    fn host_of(&self, item: &Item) -> Result<HostConfig, Error> {
        if let Some(host) = self.store().host_config(item.id)? {
            return Ok(host);
        }
        let name = item.host.as_deref().unwrap_or_default();
        self.config()
            .host(name)
            .cloned()
            .ok_or_else(|| Error::Conflict(format!("host {name:?} is not configured")))
    }

    // ----- Status -----

    /// Returns the hosts, the queue in dispatch order, active and recent items.
    ///
    /// # Errors
    ///
    /// Returns an error if the database cannot be read.
    ///
    /// # Panics
    ///
    /// Panics if an internal lock is poisoned.
    pub fn status(&self) -> Result<Status, Error> {
        let now = model::now();
        let (queued, active, recent) = {
            let store = self.store();
            (
                store.in_states(&[State::Queued])?,
                store.in_states(&[State::Starting, State::Running])?,
                store.recent(RECENT, true)?,
            )
        };
        let config = self.config();
        let hosts: Vec<HostStatus> = {
            let live = self.inner.hosts.lock().expect("hosts lock poisoned");
            let mut hosts: Vec<HostStatus> = config
                .hosts
                .iter()
                .map(|h| {
                    let mut status = live.get(&h.name).cloned().unwrap_or_default();
                    status.name.clone_from(&h.name);
                    status.tags.clone_from(&h.tags);
                    status.removed = false;
                    status
                })
                .collect();
            // Removed hosts stay listed while their monitor runs, that is,
            // while work started there is still going.
            let mut removed: Vec<HostStatus> = live
                .values()
                .filter(|s| config.host(&s.name).is_none())
                .map(|s| HostStatus {
                    removed: true,
                    ..s.clone()
                })
                .collect();
            removed.sort_by(|a, b| a.name.cmp(&b.name));
            hosts.extend(removed);
            hosts
        };
        let inventory = self
            .inner
            .inventory
            .lock()
            .expect("inventory lock poisoned")
            .clone();
        let fleet = self.fleet(&config, &inventory, &hosts, &active, now);
        let queue_refs: Vec<Queued<'_>> = queued.iter().map(queued_ref).collect();
        let order = dispatch::ordered(&queue_refs, &fleet, now);
        let queue = order
            .into_iter()
            .map(|(q, eligible)| QueueEntry {
                item: queued
                    .iter()
                    .find(|i| i.id == q.id)
                    .expect("ordered returns queued items")
                    .clone(),
                eligible,
                unplaceable: eligible == 0,
            })
            .collect();
        Ok(Status {
            now,
            hosts,
            queue,
            active,
            recent,
            probe_secs: self.probe_interval(&config).as_secs().max(1),
            shell: false,
        })
    }

    /// Builds the dispatch view of every known GPU.
    fn fleet<'a>(
        &self,
        config: &'a Config,
        inventory: &'a HashMap<String, Vec<Gpu>>,
        hosts: &[HostStatus],
        active: &[Item],
        now: i64,
    ) -> Vec<FleetGpu<'a>> {
        let stale_after =
            to_i64(self.probe_interval(config).as_secs().max(1)) * i64::from(STALE_PROBES);
        let mut fleet = Vec::new();
        for host in &config.hosts {
            let Some(gpus) = inventory.get(&host.name) else {
                continue;
            };
            let live = hosts.iter().find(|s| s.name == host.name);
            let host_free = live.is_some_and(|s| {
                s.error.is_none()
                    && s.seen_at.is_some_and(|t| now - t <= stale_after)
                    && s.holders.is_empty()
            }) && !active.iter().any(|i| i.host.as_deref() == Some(&host.name));
            for gpu in gpus {
                let idle = live
                    .and_then(|s| s.gpus.iter().find(|g| g.uuid == gpu.uuid))
                    .is_some_and(|g| g.procs.iter().all(|p| host.ignores(&p.name)));
                fleet.push(FleetGpu {
                    host,
                    gpu,
                    free: host_free && idle,
                });
            }
        }
        fleet
    }

    // ----- Monitoring -----

    fn spawn_monitor(&self, name: &str) {
        if !self
            .inner
            .monitors
            .lock()
            .expect("monitors lock poisoned")
            .insert(name.to_owned())
        {
            return;
        }
        self.inner
            .wake
            .lock()
            .expect("wake lock poisoned")
            .insert(name.to_owned(), Arc::new(Notify::new()));
        let this = self.clone();
        let name = name.to_owned();
        tokio::spawn(async move { this.monitor(&name).await });
    }

    /// Probes a host every interval with its current settings. After the host
    /// leaves the config, it keeps probing with the last settings while work
    /// started there runs, then removes the host from the status.
    async fn monitor(&self, name: &str) {
        let wake = Arc::clone(&self.inner.wake.lock().expect("wake lock poisoned")[name]);
        let mut last: Option<HostConfig> = None;
        loop {
            let config = self.config();
            if let Some(host) = config.host(name) {
                last = Some(host.clone());
            } else if !self.has_work_on(name) {
                break;
            }
            let Some(host) = last.clone() else { break };
            let result = self.inner.backend.probe(&host).await;
            self.record_probe(&host, result);
            self.bump();
            self.dispatch().await;
            tokio::select! {
                () = tokio::time::sleep(self.probe_interval(&config)) => {}
                () = wake.notified() => {}
            }
        }
        self.inner
            .hosts
            .lock()
            .expect("hosts lock poisoned")
            .remove(name);
        self.inner
            .wake
            .lock()
            .expect("wake lock poisoned")
            .remove(name);
        self.inner
            .monitors
            .lock()
            .expect("monitors lock poisoned")
            .remove(name);
        self.inner
            .history
            .lock()
            .expect("history lock poisoned")
            .retain(|(h, _), _| h != name);
        tracing::info!(host = name, "host removed from the status");
        self.bump();
    }

    fn has_work_on(&self, host: &str) -> bool {
        self.store()
            .in_states(&[State::Starting, State::Running])
            .map_or(true, |items| {
                items.iter().any(|i| i.host.as_deref() == Some(host))
            })
    }

    // ----- Config -----

    /// Rereads the config file and applies it.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if the coordinator has no config file or the
    /// file is invalid; the old config then stays in effect.
    ///
    /// # Panics
    ///
    /// Panics if an internal lock is poisoned.
    pub fn reload(&self) -> Result<ReloadReport, Error> {
        let path = self
            .config_file()
            .ok_or_else(|| Error::Config("the coordinator has no config file".into()))?;
        let stamp = file_stamp(&path);
        if let Some(file) = self
            .inner
            .config_file
            .lock()
            .expect("config file lock poisoned")
            .as_mut()
        {
            file.stamp = stamp;
        }
        match Config::load(&path) {
            Ok(config) => Ok(self.apply_config(config)),
            Err(e) => {
                let msg = format!("{}; keeping the previous config", error_chain(&e));
                tracing::error!("config reload failed: {msg}");
                if let Err(e) =
                    self.store()
                        .event(model::now(), None, &format!("config reload failed: {msg}"))
                {
                    tracing::warn!("recording event: {e}");
                }
                Err(Error::Config(msg))
            }
        }
    }

    fn apply_config(&self, new: Config) -> ReloadReport {
        let old = self.config();
        let mut report = ReloadReport::default();
        for host in &new.hosts {
            match old.host(&host.name) {
                None => report.added.push(host.name.clone()),
                Some(prev) if prev != host => report.changed.push(host.name.clone()),
                Some(_) => {}
            }
        }
        report.removed = old
            .hosts
            .iter()
            .filter(|h| new.host(&h.name).is_none())
            .map(|h| h.name.clone())
            .collect();
        if old.probe_secs != new.probe_secs {
            report
                .notes
                .push(format!("probe interval now {}s", new.probe_secs));
        }
        if old.ssh != new.ssh {
            report
                .notes
                .push("the ssh command applies after a restart".into());
        }
        *self.inner.config.write().expect("config lock poisoned") = Arc::new(new);
        for name in &report.added {
            self.spawn_monitor(name);
        }
        for name in report.changed.iter().chain(&report.removed) {
            self.wake_host(name);
        }
        let summary = |label: &str, names: &[String]| {
            (!names.is_empty()).then(|| format!("{label} {}", names.join(", ")))
        };
        let parts: Vec<String> = [
            summary("added", &report.added),
            summary("changed", &report.changed),
            summary("removed", &report.removed),
        ]
        .into_iter()
        .flatten()
        .chain(report.notes.iter().cloned())
        .collect();
        let text = if parts.is_empty() {
            "config reloaded; no host changes".to_owned()
        } else {
            format!("config reloaded: {}", parts.join("; "))
        };
        self.event(None, &text);
        self.bump();
        self.spawn_dispatch();
        report
    }

    /// Reloads the config file whenever its modification time or size changes.
    async fn watch_config_file(&self) {
        loop {
            tokio::time::sleep(self.probe_interval(&self.config())).await;
            let changed = {
                let guard = self
                    .inner
                    .config_file
                    .lock()
                    .expect("config file lock poisoned");
                guard
                    .as_ref()
                    .is_some_and(|f| file_stamp(&f.path) != f.stamp)
            };
            if changed {
                // Errors are logged and recorded by reload.
                let _ = self.reload();
            }
        }
    }

    fn record_probe(&self, host: &HostConfig, result: Result<crate::host::Probe, HostError>) {
        let mut hosts = self.inner.hosts.lock().expect("hosts lock poisoned");
        let status = hosts
            .entry(host.name.clone())
            .or_insert_with(|| HostStatus {
                name: host.name.clone(),
                tags: host.tags.clone(),
                ..HostStatus::default()
            });
        match result {
            Ok(probe) => {
                if status.error.is_some() {
                    tracing::info!(host = host.name, "host reachable again");
                }
                let now = model::now();
                status.seen_at = Some(now);
                status.error = None;
                self.record_history(&host.name, &probe.gpus, now);
                status.holders = probe.holders;
                let mut inventory = self
                    .inner
                    .inventory
                    .lock()
                    .expect("inventory lock poisoned");
                let known = inventory.get(&host.name);
                if known.is_none_or(|k| !same_gpus(k, &probe.gpus)) {
                    let mut gpus = probe.gpus.clone();
                    for g in &mut gpus {
                        g.procs.clear();
                    }
                    if let Err(e) = self.store().save_inventory(&host.name, &gpus) {
                        tracing::warn!("saving inventory: {e}");
                    }
                    inventory.insert(host.name.clone(), gpus);
                }
                status.gpus = probe.gpus;
            }
            Err(e) => {
                if status.error.is_none() {
                    tracing::warn!(host = host.name, "probe failed: {e}");
                }
                status.error = Some(e.to_string());
            }
        }
    }

    fn record_history(&self, host: &str, gpus: &[Gpu], at: i64) {
        let mut history = self.inner.history.lock().expect("history lock poisoned");
        // GPUs that left the host, or a host that left the config, drop out.
        history.retain(|(h, uuid), _| h != host || gpus.iter().any(|g| &g.uuid == uuid));
        for g in gpus {
            let samples = history
                .entry((host.to_owned(), g.uuid.clone()))
                .or_default();
            if samples.len() == HISTORY {
                samples.pop_front();
            }
            samples.push_back(Sample {
                at,
                util_pct: g.util_pct,
                mem_used_mib: g.mem_used_mib,
                power_w: g.power_w,
            });
        }
    }

    // ----- Dispatch -----

    fn spawn_dispatch(&self) {
        let this = self.clone();
        tokio::spawn(async move { this.dispatch().await });
    }

    /// Starts every queued item that fits a free GPU.
    pub async fn dispatch(&self) {
        let _guard = self.inner.dispatching.lock().await;
        let assignments = match self.plan() {
            Ok(a) => a,
            Err(e) => {
                tracing::error!("planning dispatch: {e}");
                return;
            }
        };
        for a in assignments {
            if let Err(e) = self.assign(&a) {
                tracing::error!(item = a.id, "dispatching: {e}");
            }
        }
    }

    fn plan(&self) -> Result<Vec<Assignment>, Error> {
        let now = model::now();
        let (queued, active) = {
            let store = self.store();
            (
                store.in_states(&[State::Queued])?,
                store.in_states(&[State::Starting, State::Running])?,
            )
        };
        if queued.is_empty() {
            return Ok(Vec::new());
        }
        let hosts: Vec<HostStatus> = self
            .inner
            .hosts
            .lock()
            .expect("hosts lock poisoned")
            .values()
            .cloned()
            .collect();
        let inventory = self
            .inner
            .inventory
            .lock()
            .expect("inventory lock poisoned")
            .clone();
        let config = self.config();
        let fleet = self.fleet(&config, &inventory, &hosts, &active, now);
        let queue: Vec<Queued<'_>> = queued.iter().map(queued_ref).collect();
        Ok(dispatch::plan(&queue, &fleet, now))
    }

    fn assign(&self, a: &Assignment) -> Result<(), Error> {
        let mut item = self.item(a.id)?;
        if item.state != State::Queued {
            return Ok(());
        }
        item.state = State::Starting;
        item.host = Some(a.host.clone());
        item.gpu_index = Some(a.gpu_index);
        item.gpu_uuid = Some(a.gpu_uuid.clone());
        self.store().save(&item)?;
        self.event(
            Some(item.id),
            &format!("dispatched to {} gpu {}", a.host, a.gpu_index),
        );
        self.bump();
        self.spawn_launch(item, None);
        Ok(())
    }

    fn spawn_launch(&self, item: Item, lease_dir: Option<String>) {
        let this = self.clone();
        tokio::spawn(async move {
            if this.launch(&item, lease_dir).await {
                this.follow(item.id).await;
            }
        });
    }

    /// Starts `item` on its host. Returns false if it failed for good.
    async fn launch(&self, item: &Item, lease_dir: Option<String>) -> bool {
        let Ok(host) = self.host_of(item) else {
            self.finish_with_error(item.id, State::Failed, "host is not configured");
            return false;
        };
        // Later config changes don't apply to work already started.
        if let Err(e) = self.store().set_host_config(item.id, &host) {
            tracing::warn!(item = item.id, "recording host settings: {e}");
        }
        let mode = match item.kind {
            Kind::Job => Mode::Job {
                command: item.command.clone().unwrap_or_default(),
                cwd: item.cwd.clone(),
                limit_secs: item.limit_secs,
                lease_dir,
            },
            Kind::Lease => Mode::Lease {
                secs: item.lease_secs.unwrap_or(0),
            },
        };
        let launch = Launch {
            dir: dir_name(item),
            gpu_uuid: item.gpu_uuid.clone().unwrap_or_default(),
            mode,
        };
        match self.inner.backend.launch(&host, &launch).await {
            Ok(()) => true,
            // The launch may or may not have happened; following finds out.
            Err(e) if e.is_unreachable() => {
                self.event(Some(item.id), &format!("launch unconfirmed: {e}"));
                true
            }
            Err(e) => {
                self.finish_with_error(item.id, State::Failed, &e.to_string());
                false
            }
        }
    }

    fn finish_with_error(&self, id: ItemId, state: State, error: &str) {
        let result = (|| -> Result<(), Error> {
            let mut item = self.item(id)?;
            item.state = state;
            item.error = Some(error.to_owned());
            item.ended_at = Some(model::now());
            self.store().save(&item)?;
            Ok(())
        })();
        if let Err(e) = result {
            tracing::error!(item = id, "recording failure: {e}");
        }
        self.event(Some(id), &format!("{state}: {error}"));
        self.bump();
    }

    // ----- Following -----

    fn spawn_follow(&self, id: ItemId) {
        let this = self.clone();
        tokio::spawn(async move { this.follow(id).await });
    }

    /// Polls an item on its host until it ends, copying its log.
    async fn follow(&self, id: ItemId) {
        if !self
            .inner
            .following
            .lock()
            .expect("following lock poisoned")
            .insert(id)
        {
            return;
        }
        if let Err(e) = self.follow_loop(id).await {
            tracing::error!(item = id, "following: {e}");
        }
        self.inner
            .following
            .lock()
            .expect("following lock poisoned")
            .remove(&id);
    }

    async fn follow_loop(&self, id: ItemId) -> Result<(), Error> {
        let log_path = self.log_path(id);
        let mut offset = tokio::fs::metadata(&log_path).await.map_or(0, |m| m.len());
        let mut reported_error = false;
        loop {
            let item = self.item(id)?;
            if item.state.is_terminal() {
                return Ok(());
            }
            let Ok(host) = self.host_of(&item) else {
                self.finish_with_error(id, State::Lost, "host is no longer configured");
                return Ok(());
            };
            let poll = match self
                .inner
                .backend
                .poll(&host, &dir_name(&item), offset)
                .await
            {
                Ok(poll) => {
                    reported_error = false;
                    poll
                }
                Err(e) => {
                    if !reported_error {
                        tracing::warn!(item = id, "poll failed, retrying: {e}");
                        reported_error = true;
                    }
                    tokio::time::sleep(self.inner.timing.follow).await;
                    continue;
                }
            };
            if let Poll::Present(files) = &poll
                && !files.log.is_empty()
            {
                append(&log_path, &files.log)
                    .await
                    .map_err(|e| Error::Invalid(format!("writing {}: {e}", log_path.display())))?;
                offset += files.log.len() as u64;
                self.inner.log_ticks.send_modify(|v| *v += 1);
            }
            let step = reconcile::step(item.state, &poll);
            if self.apply(item, step)? {
                return Ok(());
            }
            tokio::time::sleep(self.inner.timing.follow).await;
        }
    }

    /// Applies a reconcile step. Returns true once the item left the host.
    fn apply(&self, mut item: Item, step: Step) -> Result<bool, Error> {
        let id = item.id;
        // Reread so that a stop requested during the poll is not overwritten.
        let fresh = self.item(id)?;
        item.stop = fresh.stop;
        item.priority = fresh.priority;
        item.expires_at = fresh.expires_at;
        match step {
            Step::Wait => Ok(false),
            Step::Started(at) => {
                item.state = State::Running;
                item.started_at = Some(at);
                if item.kind == Kind::Lease {
                    item.expires_at = Some(at + to_i64(item.lease_secs.unwrap_or(0)));
                }
                self.store().save(&item)?;
                self.event(Some(id), "took the host lock");
                self.bump();
                Ok(false)
            }
            Step::Ended(code) => {
                self.end(item, Some(code))?;
                Ok(true)
            }
            Step::Lost => {
                self.end(item, None)?;
                Ok(true)
            }
            Step::Requeue => {
                item.state = State::Queued;
                item.host = None;
                item.gpu_index = None;
                item.gpu_uuid = None;
                if item.stop.is_some() {
                    item.state = reconcile::final_state(item.kind, item.stop, None, false);
                    item.ended_at = Some(model::now());
                }
                self.store().save(&item)?;
                self.event(Some(id), "never reached its host; back in the queue");
                self.bump();
                self.spawn_dispatch();
                Ok(true)
            }
        }
    }

    fn end(&self, mut item: Item, exit: Option<i32>) -> Result<(), Error> {
        item.state = reconcile::final_state(item.kind, item.stop, exit, item.limit_secs.is_some());
        item.exit_code = exit;
        item.ended_at = Some(model::now());
        if exit.is_none() && item.error.is_none() {
            item.error = Some("process vanished without an exit status".into());
        }
        self.store().save(&item)?;
        let text = match exit {
            Some(code) => format!("{} with status {code}", item.state),
            None => item.state.to_string(),
        };
        self.event(Some(item.id), &text);
        self.bump();
        if let Some(host) = &item.host {
            self.wake_host(host);
        }
        Ok(())
    }
}

fn queued_ref(item: &Item) -> Queued<'_> {
    Queued {
        id: item.id,
        req: &item.req,
        priority: item.priority,
        submitted_at: item.submitted_at,
    }
}

fn same_gpus(a: &[Gpu], b: &[Gpu]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(x, y)| {
            x.uuid == y.uuid && x.index == y.index && x.mem_total_mib == y.mem_total_mib
        })
}

fn blank(kind: Kind) -> Item {
    Item {
        id: 0,
        kind,
        state: State::Queued,
        label: None,
        agent: None,
        command: None,
        cwd: None,
        req: model::Requirements::default(),
        priority: 0,
        est_secs: None,
        limit_secs: None,
        lease_secs: None,
        lease_id: None,
        submitted_at: model::now(),
        started_at: None,
        ended_at: None,
        expires_at: None,
        host: None,
        gpu_index: None,
        gpu_uuid: None,
        exit_code: None,
        error: None,
        stop: None,
    }
}

/// The directory name of an item on its host. The submission time keeps
/// names unique even if the database is recreated and ids repeat.
fn dir_name(item: &Item) -> String {
    format!("{}-{}", item.id, item.submitted_at)
}

fn log_file(dir: &Path, id: ItemId) -> PathBuf {
    dir.join(format!("{id}.log"))
}

fn to_i64(v: u64) -> i64 {
    i64::try_from(v).unwrap_or(i64::MAX)
}

async fn append(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let mut file = tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .await?;
    file.write_all(bytes).await?;
    file.flush().await
}

/// The modification time and size of a file, to notice edits.
fn file_stamp(path: &Path) -> Option<(SystemTime, u64)> {
    let meta = std::fs::metadata(path).ok()?;
    Some((meta.modified().ok()?, meta.len()))
}

/// Formats an error with its sources, such as the TOML parse position.
fn error_chain(e: &dyn std::error::Error) -> String {
    let mut msg = e.to_string().trim_end().to_owned();
    let mut source = e.source();
    while let Some(s) = source {
        msg.push_str(": ");
        msg.push_str(s.to_string().trim_end());
        source = s.source();
    }
    msg
}
