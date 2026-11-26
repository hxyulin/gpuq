//! Types shared by the coordinator, the HTTP API and the CLI.

use serde::{Deserialize, Serialize};

/// Identifies a job or a lease. Jobs and leases share one id space.
pub type ItemId = i64;

/// Whether an item runs a command or holds a host for a while.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Job,
    Lease,
}

/// Where an item is in its life.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    /// Waiting for a matching free GPU.
    Queued,
    /// Launched on a host and waiting for the host lock.
    Starting,
    /// Holds the host lock: the command runs, or the lease is active.
    Running,
    /// The command finished; `exit_code` holds its status.
    Exited,
    /// The command ran past its hard time limit and was stopped.
    TimedOut,
    /// Stopped by `gpuq cancel`.
    Cancelled,
    /// The lease was released by its owner.
    Released,
    /// The lease ran out.
    Expired,
    /// The host lost track of the item, for example after a reboot.
    Lost,
    /// The coordinator could not start the item.
    Failed,
}

impl State {
    /// Returns true once the item can no longer change.
    #[must_use]
    pub fn is_terminal(self) -> bool {
        !matches!(self, Self::Queued | Self::Starting | Self::Running)
    }

    /// Returns true while the item occupies a host.
    #[must_use]
    pub fn is_on_host(self) -> bool {
        matches!(self, Self::Starting | Self::Running)
    }

    /// The name used in the database and the API.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Exited => "exited",
            Self::TimedOut => "timed_out",
            Self::Cancelled => "cancelled",
            Self::Released => "released",
            Self::Expired => "expired",
            Self::Lost => "lost",
            Self::Failed => "failed",
        }
    }
}

impl std::fmt::Display for State {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for State {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(match s {
            "queued" => Self::Queued,
            "starting" => Self::Starting,
            "running" => Self::Running,
            "exited" => Self::Exited,
            "timed_out" => Self::TimedOut,
            "cancelled" => Self::Cancelled,
            "released" => Self::Released,
            "expired" => Self::Expired,
            "lost" => Self::Lost,
            "failed" => Self::Failed,
            other => return Err(format!("unknown state {other:?}")),
        })
    }
}

/// Why the coordinator asked a running item to stop.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stop {
    Cancel,
    Release,
}

/// What a job or lease needs from a GPU. Empty lists match everything.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Requirements {
    /// Accepted compute capabilities, such as `sm_120`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub caps: Vec<String>,
    /// Minimum total GPU memory in MiB.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_mem_mib: Option<u64>,
    /// Accepted host names or tags.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hosts: Vec<String>,
}

/// A job or a lease, as stored and as returned by the API.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Item {
    pub id: ItemId,
    pub kind: Kind,
    pub state: State,
    pub label: Option<String>,
    pub agent: Option<String>,
    /// The shell command of a job; `None` for a lease.
    pub command: Option<String>,
    /// Working directory on the host; `None` means the home directory.
    pub cwd: Option<String>,
    pub req: Requirements,
    pub priority: i64,
    pub est_secs: Option<u64>,
    pub limit_secs: Option<u64>,
    /// Requested lease length.
    pub lease_secs: Option<u64>,
    /// The lease a job runs inside, for `gpuq exec`.
    pub lease_id: Option<ItemId>,
    pub submitted_at: i64,
    pub started_at: Option<i64>,
    pub ended_at: Option<i64>,
    /// When a lease runs out.
    pub expires_at: Option<i64>,
    pub host: Option<String>,
    pub gpu_index: Option<u32>,
    pub gpu_uuid: Option<String>,
    pub exit_code: Option<i32>,
    pub error: Option<String>,
    pub stop: Option<Stop>,
}

/// A request to run a command, posted to `/api/jobs`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct JobRequest {
    pub command: String,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub req: Requirements,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default)]
    pub priority: i64,
    #[serde(default)]
    pub est_secs: Option<u64>,
    #[serde(default)]
    pub limit_secs: Option<u64>,
    /// Run inside this lease instead of queueing.
    #[serde(default)]
    pub lease_id: Option<ItemId>,
}

/// A request for a lease, posted to `/api/leases`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct LeaseRequest {
    pub secs: u64,
    #[serde(default)]
    pub req: Requirements,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default)]
    pub priority: i64,
}

/// One process using a GPU, from `nvidia-smi --query-compute-apps`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GpuProc {
    pub pid: u32,
    pub name: String,
    pub mem_mib: Option<u64>,
}

/// One GPU, from `nvidia-smi --query-gpu`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Gpu {
    pub index: u32,
    pub uuid: String,
    pub name: String,
    /// Compute capability as a target name, such as `sm_120`.
    pub cap: String,
    pub mem_total_mib: u64,
    pub mem_used_mib: u64,
    pub util_pct: Option<u32>,
    pub power_w: Option<f64>,
    #[serde(default)]
    pub procs: Vec<GpuProc>,
}

/// A process holding a host lock.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LockHolder {
    pub pid: u32,
    pub cmd: String,
}

/// The last thing the coordinator saw on a host.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct HostStatus {
    pub name: String,
    pub tags: Vec<String>,
    /// Unix time of the last successful probe.
    pub seen_at: Option<i64>,
    /// The error of the last probe, if it failed.
    pub error: Option<String>,
    pub holders: Vec<LockHolder>,
    pub gpus: Vec<Gpu>,
    /// The host left the config; it stays listed until its work ends.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub removed: bool,
}

/// A queued item with its place in the dispatch order.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct QueueEntry {
    #[serde(flatten)]
    pub item: Item,
    /// How many GPUs in the fleet match the item's requirements.
    pub eligible: usize,
    /// No configured GPU matches, so the item cannot start until the config changes.
    #[serde(default)]
    pub unplaceable: bool,
}

/// What a config reload changed, from `POST /api/reload`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReloadReport {
    pub added: Vec<String>,
    pub changed: Vec<String>,
    pub removed: Vec<String>,
    /// Changes that need more than a reload, such as a new `ssh` command.
    pub notes: Vec<String>,
}

/// Everything the UI and `gpuq status` show, from `/api/status`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Status {
    pub now: i64,
    pub hosts: Vec<HostStatus>,
    /// Queued items, best first.
    pub queue: Vec<QueueEntry>,
    /// Items on a host: starting or running.
    pub active: Vec<Item>,
    /// The most recently finished items, newest first.
    pub recent: Vec<Item>,
    /// Seconds between probes of each host, for judging how old `seen_at` is.
    #[serde(default)]
    pub probe_secs: u64,
    /// Whether the coordinator serves the remote shell.
    #[serde(default)]
    pub shell: bool,
}

/// One probe's reading of a GPU.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct Sample {
    /// Unix time of the probe.
    pub at: i64,
    pub util_pct: Option<u32>,
    pub mem_used_mib: u64,
    pub power_w: Option<f64>,
}

/// Recent readings of one GPU, oldest first, from `/api/history`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GpuHistory {
    pub host: String,
    pub uuid: String,
    pub samples: Vec<Sample>,
}

/// An entry of the coordinator's event log, from `/api/log`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    pub at: i64,
    pub item: Option<ItemId>,
    pub text: String,
}

/// Body of `POST /api/items/{id}/priority`.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct PriorityRequest {
    pub priority: i64,
}

/// Body of `POST /api/leases/{id}/renew`.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct RenewRequest {
    pub secs: u64,
}

/// Returns the current Unix time in seconds.
#[must_use]
pub fn now() -> i64 {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    i64::try_from(secs).unwrap_or(i64::MAX)
}
