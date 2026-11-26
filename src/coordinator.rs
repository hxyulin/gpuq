//! The coordinator: queue, dispatch, host monitoring and job following.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::io::AsyncWriteExt;
use tokio::sync::{Notify, watch};

use crate::config::{Config, HostConfig};
use crate::dispatch::{self, Assignment, FleetGpu, Queued};
use crate::host::{Backend, HostError, Launch, Mode, Poll};
use crate::model::{
    self, Gpu, HostStatus, Item, ItemId, JobRequest, Kind, LeaseRequest, QueueEntry, State, Status,
    Stop,
};
use crate::reconcile::{self, Step};
use crate::store::{Store, StoreError};

/// How often the coordinator talks to hosts.
#[derive(Clone, Copy, Debug)]
pub struct Timing {
    /// Between probes of each host.
    pub probe: Duration,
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
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Host(#[from] HostError),
}

/// Recently finished items shown in the status.
const RECENT: u32 = 20;

/// A probe older than this many probe intervals makes a host count as down.
const STALE_PROBES: u32 = 3;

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

struct Inner<B> {
    backend: B,
    config: Config,
    timing: Timing,
    logs_dir: PathBuf,
    store: Mutex<Store>,
    hosts: Mutex<HashMap<String, HostStatus>>,
    /// The GPUs last seen on each host, kept while a host is down.
    inventory: Mutex<HashMap<String, Vec<Gpu>>>,
    following: Mutex<HashSet<ItemId>>,
    wake: HashMap<String, Notify>,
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
        let wake = config
            .hosts
            .iter()
            .map(|h| (h.name.clone(), Notify::new()))
            .collect();
        Ok(Self {
            inner: Arc::new(Inner {
                backend,
                config,
                timing,
                logs_dir,
                store: Mutex::new(store),
                hosts: Mutex::new(HashMap::new()),
                inventory: Mutex::new(inventory),
                following: Mutex::new(HashSet::new()),
                wake,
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
        for host in &self.inner.config.hosts {
            let this = self.clone();
            let name = host.name.clone();
            tokio::spawn(async move { this.monitor(&name).await });
        }
        Ok(())
    }

    /// The configuration the coordinator runs with.
    #[must_use]
    pub fn config(&self) -> &Config {
        &self.inner.config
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
        if let Some(n) = self.inner.wake.get(host) {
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
            self.inner.backend.set_deadline(host, &dir, 0).await?;
        } else {
            self.inner.backend.signal(host, &dir).await?;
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
            .set_deadline(host, &dir_name(&item), secs)
            .await?;
        item.expires_at = Some(model::now() + to_i64(secs));
        self.store().save(&item)?;
        self.event(Some(id), &format!("renewed for {secs}s"));
        self.bump();
        Ok(item)
    }

    fn host_of(&self, item: &Item) -> Result<&HostConfig, Error> {
        let name = item.host.as_deref().unwrap_or_default();
        self.inner
            .config
            .host(name)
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
        let hosts: Vec<HostStatus> = {
            let live = self.inner.hosts.lock().expect("hosts lock poisoned");
            self.inner
                .config
                .hosts
                .iter()
                .map(|h| {
                    live.get(&h.name).cloned().unwrap_or_else(|| HostStatus {
                        name: h.name.clone(),
                        tags: h.tags.clone(),
                        ..HostStatus::default()
                    })
                })
                .collect()
        };
        let inventory = self
            .inner
            .inventory
            .lock()
            .expect("inventory lock poisoned")
            .clone();
        let fleet = self.fleet(&inventory, &hosts, &active, now);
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
            })
            .collect();
        Ok(Status {
            now,
            hosts,
            queue,
            active,
            recent,
        })
    }

    /// Builds the dispatch view of every known GPU.
    fn fleet<'a>(
        &'a self,
        inventory: &'a HashMap<String, Vec<Gpu>>,
        hosts: &[HostStatus],
        active: &[Item],
        now: i64,
    ) -> Vec<FleetGpu<'a>> {
        let stale_after =
            to_i64(self.inner.timing.probe.as_secs().max(1)) * i64::from(STALE_PROBES);
        let mut fleet = Vec::new();
        for host in &self.inner.config.hosts {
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

    async fn monitor(&self, name: &str) {
        let host = self
            .inner
            .config
            .host(name)
            .expect("monitor runs for configured hosts");
        let wake = &self.inner.wake[name];
        loop {
            let result = self.inner.backend.probe(host).await;
            self.record_probe(host, result);
            self.bump();
            self.dispatch().await;
            tokio::select! {
                () = tokio::time::sleep(self.inner.timing.probe) => {}
                () = wake.notified() => {}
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
                status.seen_at = Some(model::now());
                status.error = None;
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
        let fleet = self.fleet(&inventory, &hosts, &active, now);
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
        match self.inner.backend.launch(host, &launch).await {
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
                .poll(host, &dir_name(&item), offset)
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
