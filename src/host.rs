//! Running work on GPU hosts.
//!
//! [`Backend`] is what the coordinator needs from a host. [`Ssh`] implements
//! it with the system `ssh` binary and small POSIX shell scripts, so hosts
//! need no daemon: only `sh`, `setsid`, `flock`, `base64`, `timeout` and
//! `nvidia-smi`.
//!
//! Each job or lease gets a directory `<workdir>/jobs/<dir>` on its host:
//!
//! - `cmd.sh`: the job's command, verbatim;
//! - `run.sh`: started with `setsid`, it takes the host lock, runs `inner.sh`
//!   and writes the exit status;
//! - `pid`: the process group of `run.sh`, used to stop the job;
//! - `started`: Unix time at which the lock was taken;
//! - `log`: combined stdout and stderr;
//! - `exit`: the exit status, written last;
//! - `deadline`: for a lease, the host time at which it ends, first written
//!   when the lease takes the lock;
//! - `members/<dir>`: for a lease, the process groups of `gpuq exec` jobs.

use std::future::Future;
use std::process::Stdio;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

use crate::config::HostConfig;
use crate::model::{Gpu, LockHolder};
use crate::smi;

/// The most log bytes one [`Backend::poll`] returns.
pub const LOG_CHUNK: usize = 1 << 20;

/// Seconds a stopped job gets between SIGTERM and SIGKILL.
const KILL_GRACE_SECS: u64 = 15;

/// What a probe of a host found.
#[derive(Clone, Debug, PartialEq)]
pub struct Probe {
    /// GPUs with their compute processes filled in.
    pub gpus: Vec<Gpu>,
    /// Processes holding the host lock.
    pub holders: Vec<LockHolder>,
}

/// The files of one job or lease on its host.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Files {
    /// When the host lock was taken.
    pub started: Option<i64>,
    pub exit: Option<i32>,
    /// Whether the `run.sh` process is alive.
    pub alive: bool,
    /// Log bytes from the requested offset, at most [`LOG_CHUNK`].
    pub log: Vec<u8>,
}

/// The result of polling a job directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Poll {
    /// The directory does not exist: the item was never launched.
    Missing,
    Present(Files),
}

/// What to start on a host.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Launch {
    /// Directory name under `<workdir>/jobs`.
    pub dir: String,
    pub gpu_uuid: String,
    pub mode: Mode,
}

/// Whether a launch runs a command or holds the lock.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Mode {
    Job {
        command: String,
        cwd: Option<String>,
        limit_secs: Option<u64>,
        /// The directory of the lease this job runs inside. Such a job skips
        /// the host lock, which the lease already holds.
        lease_dir: Option<String>,
    },
    Lease {
        secs: u64,
    },
}

/// Why a host operation failed.
#[derive(Debug, thiserror::Error)]
pub enum HostError {
    /// The host could not be reached; retrying later may work.
    #[error("cannot reach {host}: {detail}")]
    Unreachable { host: String, detail: String },
    /// The host ran the script and it failed.
    #[error("{host}: {detail}")]
    Remote { host: String, detail: String },
    #[error("{host}: {source}")]
    Parse {
        host: String,
        #[source]
        source: smi::ParseSmiError,
    },
    #[error("{host}: malformed reply {reply:?}")]
    Reply { host: String, reply: String },
}

impl HostError {
    /// Returns true if the host could not be reached.
    #[must_use]
    pub fn is_unreachable(&self) -> bool {
        matches!(self, Self::Unreachable { .. })
    }
}

/// What the coordinator needs from GPU hosts.
pub trait Backend: Send + Sync + 'static {
    /// Reads GPUs, their processes and the lock holders.
    fn probe(&self, host: &HostConfig) -> impl Future<Output = Result<Probe, HostError>> + Send;

    /// Starts a job or a lease detached from the connection.
    fn launch(
        &self,
        host: &HostConfig,
        launch: &Launch,
    ) -> impl Future<Output = Result<(), HostError>> + Send;

    /// Reads a job's state files and its log from byte `offset`.
    fn poll(
        &self,
        host: &HostConfig,
        dir: &str,
        offset: u64,
    ) -> impl Future<Output = Result<Poll, HostError>> + Send;

    /// Stops a job or lease: SIGTERM to its process group, SIGKILL later.
    fn signal(
        &self,
        host: &HostConfig,
        dir: &str,
    ) -> impl Future<Output = Result<(), HostError>> + Send;

    /// Moves a lease's end to `secs` from now on the host clock; 0 ends it.
    fn set_deadline(
        &self,
        host: &HostConfig,
        dir: &str,
        secs: u64,
    ) -> impl Future<Output = Result<(), HostError>> + Send;
}

/// A [`Backend`] that runs shell scripts over the system `ssh`.
#[derive(Clone, Debug)]
pub struct Ssh {
    command: Vec<String>,
    timeout: Duration,
}

impl Ssh {
    /// Creates a backend that runs `command <alias> sh -s` for each operation.
    ///
    /// # Panics
    ///
    /// Panics if `command` is empty; [`crate::config::Config::validate`] rejects that.
    #[must_use]
    pub fn new(command: Vec<String>, timeout: Duration) -> Self {
        assert!(!command.is_empty(), "ssh command must not be empty");
        Self { command, timeout }
    }

    async fn run(&self, host: &HostConfig, script: String) -> Result<Vec<u8>, HostError> {
        let unreachable = |detail: String| HostError::Unreachable {
            host: host.name.clone(),
            detail,
        };
        let mut child = Command::new(&self.command[0])
            .args(&self.command[1..])
            .arg(host.alias())
            .arg("sh -s")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| unreachable(format!("starting {}: {e}", self.command[0])))?;
        let mut stdin = child.stdin.take().expect("stdin is piped");
        let work = async move {
            stdin.write_all(script.as_bytes()).await?;
            drop(stdin);
            child.wait_with_output().await
        };
        let output = tokio::time::timeout(self.timeout, work)
            .await
            .map_err(|_| unreachable(format!("no reply in {:?}", self.timeout)))?
            .map_err(|e| unreachable(e.to_string()))?;
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
        match output.status.code() {
            Some(0) => Ok(output.stdout),
            // ssh itself exits with 255 when it cannot connect.
            Some(255) | None => Err(unreachable(stderr)),
            Some(code) => Err(HostError::Remote {
                host: host.name.clone(),
                detail: if stderr.is_empty() {
                    format!("exit {code}")
                } else {
                    stderr
                },
            }),
        }
    }
}

impl Backend for Ssh {
    async fn probe(&self, host: &HostConfig) -> Result<Probe, HostError> {
        let out = self.run(host, probe_script(host)).await?;
        parse_probe(&String::from_utf8_lossy(&out)).map_err(|e| match e {
            ProbeError::Smi(source) => HostError::Parse {
                host: host.name.clone(),
                source,
            },
            ProbeError::Shape => HostError::Reply {
                host: host.name.clone(),
                reply: String::from_utf8_lossy(&out).into_owned(),
            },
        })
    }

    async fn launch(&self, host: &HostConfig, launch: &Launch) -> Result<(), HostError> {
        self.run(host, launch_script(host, launch)).await.map(drop)
    }

    async fn poll(&self, host: &HostConfig, dir: &str, offset: u64) -> Result<Poll, HostError> {
        let out = self.run(host, poll_script(host, dir, offset)).await?;
        parse_poll(&out).ok_or_else(|| HostError::Reply {
            host: host.name.clone(),
            reply: String::from_utf8_lossy(&out[..out.len().min(200)]).into_owned(),
        })
    }

    async fn signal(&self, host: &HostConfig, dir: &str) -> Result<(), HostError> {
        self.run(host, signal_script(host, dir)).await.map(drop)
    }

    async fn set_deadline(&self, host: &HostConfig, dir: &str, secs: u64) -> Result<(), HostError> {
        self.run(host, deadline_script(host, dir, secs))
            .await
            .map(drop)
    }
}

/// Quotes `s` as one shell word.
#[must_use]
pub fn quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', r"'\''"))
}

/// Quotes a path as one shell word, expanding a leading `~` to `$HOME`.
#[must_use]
pub fn quote_path(p: &str) -> String {
    if p == "~" {
        "\"$HOME\"".to_owned()
    } else if let Some(rest) = p.strip_prefix("~/") {
        format!("\"$HOME\"/{}", quote(rest))
    } else {
        quote(p)
    }
}

fn job_dir(host: &HostConfig, dir: &str) -> String {
    format!("D={}/jobs/{}", quote_path(&host.workdir), quote(dir))
}

/// The command prefix that runs its arguments under the host lock.
fn lock_prefix(host: &HostConfig) -> String {
    match &host.lock.wrapper {
        Some(wrapper) => quote_path(wrapper),
        None => format!("flock {}", quote_path(&host.lock.file)),
    }
}

fn probe_script(host: &HostConfig) -> String {
    format!(
        r#"echo '#gpus'
nvidia-smi --query-gpu={gpu} --format=csv,noheader,nounits 2>&1
echo '#apps'
nvidia-smi --query-compute-apps={app} --format=csv,noheader,nounits 2>&1
echo '#lock'
F={file}
if [ -e "$F" ] && [ -r /proc/locks ]; then
  ino=$(stat -c %i "$F")
  for p in $(awk -v i="$ino" '$2 != "->" {{ n = split($6, a, ":"); if (a[n] == i) print $5 }}' /proc/locks); do
    echo "$p $(ps -o args= -p "$p" 2>/dev/null)"
  done
fi
echo '#end'
"#,
        gpu = smi::GPU_FIELDS,
        app = smi::APP_FIELDS,
        file = quote_path(&host.lock.file),
    )
}

fn launch_script(host: &HostConfig, launch: &Launch) -> String {
    let (cmd, run, inner) = match &launch.mode {
        Mode::Job {
            command,
            cwd,
            limit_secs,
            lease_dir,
        } => {
            let cwd = cwd
                .as_deref()
                .map_or_else(|| "\"$HOME\"".into(), quote_path);
            let timeout = limit_secs
                .map(|s| format!("timeout -k {KILL_GRACE_SECS} {s} "))
                .unwrap_or_default();
            let inner = format!(
                "D=$1\n\
                 date +%s > \"$D/started\"\n\
                 cd {cwd} || exit 126\n\
                 export CUDA_VISIBLE_DEVICES={uuid} GPUQ_JOB={dir}\n\
                 SH=$(command -v bash || echo /bin/sh)\n\
                 exec {timeout}\"$SH\" \"$D/cmd.sh\"\n",
                uuid = quote(&launch.gpu_uuid),
                dir = quote(&launch.dir),
            );
            let run = match lease_dir {
                None => job_run(&lock_prefix(host), "", ""),
                Some(lease) => {
                    let lease = quote(lease);
                    let me = quote(&launch.dir);
                    let before = format!(
                        "L=\"$D/../\"{lease}\n\
                         [ -e \"$L/exit\" ] && {{ echo 125 > \"$D/exit\"; exit 0; }}\n\
                         mkdir -p \"$L/members\" && echo $$ > \"$L/members/\"{me}\n"
                    );
                    let after = format!("rm -f \"$L/members/\"{me}\n");
                    job_run("", &before, &after)
                }
            };
            (command.clone(), run, inner)
        }
        Mode::Lease { secs } => {
            let inner = format!(
                "D=$1\n\
                 echo $(( $(date +%s) + {secs} )) > \"$D/deadline\"\n\
                 date +%s > \"$D/started\"\n\
                 while [ \"$(date +%s)\" -lt \"$(cat \"$D/deadline\" 2>/dev/null || echo 0)\" ]; do sleep 2; done\n"
            );
            let after = "for f in \"$D\"/members/*; do\n  \
                 [ -f \"$f\" ] && kill -TERM -\"$(cat \"$f\")\" 2>/dev/null\n\
                 done\n";
            let run = job_run(&lock_prefix(host), "", after);
            (String::new(), run, inner)
        }
    };
    format!(
        "set -e\n\
         {dir}\n\
         mkdir -p \"$D\"\n\
         printf %s {cmd} | base64 -d > \"$D/cmd.sh\"\n\
         printf %s {run} | base64 -d > \"$D/run.sh\"\n\
         printf %s {inner} | base64 -d > \"$D/inner.sh\"\n\
         setsid sh \"$D/run.sh\" \"$D\" > /dev/null 2>&1 < /dev/null &\n\
         i=0\n\
         while [ ! -s \"$D/pid\" ] && [ $i -lt 100 ]; do sleep 0.1; i=$((i + 1)); done\n\
         [ -s \"$D/pid\" ] || {{ echo 'run.sh did not start' >&2; exit 1; }}\n",
        dir = job_dir(host, &launch.dir),
        cmd = quote(&BASE64.encode(cmd)),
        run = quote(&BASE64.encode(run)),
        inner = quote(&BASE64.encode(inner)),
    )
}

/// The `run.sh` of a job or lease. It survives SIGTERM itself, so that after
/// its children exit it can still clean up and write the exit status.
fn job_run(prefix: &str, before: &str, after: &str) -> String {
    let prefix = if prefix.is_empty() {
        String::new()
    } else {
        format!("{prefix} ")
    };
    format!(
        "D=$1\n\
         trap : TERM INT HUP\n\
         echo $$ > \"$D/pid\"\n\
         {before}\
         {prefix}sh \"$D/inner.sh\" \"$D\" >> \"$D/log\" 2>&1 < /dev/null\n\
         code=$?\n\
         {after}\
         echo \"$code\" > \"$D/exit.tmp\" && mv \"$D/exit.tmp\" \"$D/exit\"\n"
    )
}

fn poll_script(host: &HostConfig, dir: &str, offset: u64) -> String {
    format!(
        "{dir}\n\
         [ -d \"$D\" ] || {{ echo missing; exit 0; }}\n\
         s=$(cat \"$D/started\" 2>/dev/null) || s=-\n\
         e=$(cat \"$D/exit\" 2>/dev/null) || e=-\n\
         a=0\n\
         p=$(cat \"$D/pid\" 2>/dev/null) && kill -0 \"$p\" 2>/dev/null && a=1\n\
         echo \"files ${{s:--}} ${{e:--}} $a\"\n\
         tail -c +{start} \"$D/log\" 2>/dev/null | head -c {LOG_CHUNK}\n\
         exit 0\n",
        dir = job_dir(host, dir),
        start = offset + 1,
    )
}

fn signal_script(host: &HostConfig, dir: &str) -> String {
    format!(
        "{dir}\n\
         p=$(cat \"$D/pid\" 2>/dev/null) || exit 0\n\
         kill -TERM -\"$p\" 2>/dev/null || true\n\
         setsid sh -c \"sleep {KILL_GRACE_SECS}; kill -KILL -$p 2>/dev/null\" > /dev/null 2>&1 < /dev/null &\n",
        dir = job_dir(host, dir),
    )
}

fn deadline_script(host: &HostConfig, dir: &str, secs: u64) -> String {
    format!(
        "{dir}\n\
         [ -d \"$D\" ] || {{ echo 'no such lease on the host' >&2; exit 1; }}\n\
         echo $(( $(date +%s) + {secs} )) > \"$D/deadline.tmp\"\n\
         mv \"$D/deadline.tmp\" \"$D/deadline\"\n",
        dir = job_dir(host, dir),
    )
}

/// Why probe output could not be parsed.
#[derive(Debug)]
enum ProbeError {
    Smi(smi::ParseSmiError),
    Shape,
}

/// Parses the output of the probe script.
fn parse_probe(out: &str) -> Result<Probe, ProbeError> {
    let section = |name: &str, next: &str| -> Option<&str> {
        let start = out.find(name)? + name.len();
        let len = out[start..].find(next)?;
        Some(&out[start..start + len])
    };
    let (Some(gpus), Some(apps), Some(lock)) = (
        section("#gpus\n", "#apps\n"),
        section("#apps\n", "#lock\n"),
        section("#lock\n", "#end"),
    ) else {
        return Err(ProbeError::Shape);
    };
    let mut gpus = smi::parse_gpus(gpus).map_err(ProbeError::Smi)?;
    for (uuid, proc) in smi::parse_apps(apps).map_err(ProbeError::Smi)? {
        if let Some(gpu) = gpus.iter_mut().find(|g| g.uuid == uuid) {
            gpu.procs.push(proc);
        }
    }
    let holders = lock
        .lines()
        .filter_map(|line| {
            let (pid, cmd) = line.trim().split_once(' ').unwrap_or((line.trim(), ""));
            Some(LockHolder {
                pid: pid.parse().ok()?,
                cmd: cmd.trim().to_owned(),
            })
        })
        .collect();
    Ok(Probe { gpus, holders })
}

/// Parses the output of the poll script.
fn parse_poll(out: &[u8]) -> Option<Poll> {
    let newline = out.iter().position(|&b| b == b'\n')?;
    let head = std::str::from_utf8(&out[..newline]).ok()?;
    if head == "missing" {
        return Some(Poll::Missing);
    }
    let mut words = head.split(' ');
    let (Some("files"), Some(started), Some(exit), Some(alive), None) = (
        words.next(),
        words.next(),
        words.next(),
        words.next(),
        words.next(),
    ) else {
        return None;
    };
    Some(Poll::Present(Files {
        started: started.parse().ok(),
        exit: exit.parse().ok(),
        alive: alive == "1",
        log: out[newline + 1..].to_vec(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::LockConfig;

    fn host(wrapper: Option<&str>) -> HostConfig {
        HostConfig {
            name: "orchid".into(),
            alias: None,
            workdir: "~/.cache/gpuq".into(),
            tags: Vec::new(),
            ignore_procs: Vec::new(),
            lock: LockConfig {
                file: "~/.cache/gpu.lock".into(),
                wrapper: wrapper.map(str::to_owned),
            },
        }
    }

    #[test]
    fn quoting() {
        assert_eq!(quote("a b"), "'a b'");
        assert_eq!(quote("it's"), r"'it'\''s'");
        assert_eq!(quote_path("~/x y"), "\"$HOME\"/'x y'");
        assert_eq!(quote_path("/abs"), "'/abs'");
    }

    #[test]
    fn parses_probe_output() {
        let out = "#gpus\n\
                   0, GPU-aaaa, NVIDIA GeForce RTX 5090, 12.0, 32607, 31012, 98, 451.20\n\
                   #apps\n\
                   GPU-aaaa, 4242, 30120, /usr/bin/python3\n\
                   GPU-zzzz, 1, 1, ghost\n\
                   #lock\n\
                   812 flock /home/u/.cache/gpu.lock python3 bench.py\n\
                   #end\n";
        let probe = parse_probe(out).expect("valid probe");
        assert_eq!(probe.gpus.len(), 1);
        assert_eq!(probe.gpus[0].procs.len(), 1);
        assert_eq!(probe.gpus[0].procs[0].pid, 4242);
        assert_eq!(
            probe.holders,
            [LockHolder {
                pid: 812,
                cmd: "flock /home/u/.cache/gpu.lock python3 bench.py".into()
            }]
        );
    }

    #[test]
    fn probe_reports_nvidia_smi_failures() {
        let out = "#gpus\nsh: 1: nvidia-smi: not found\n#apps\n#lock\n#end\n";
        assert!(matches!(parse_probe(out), Err(ProbeError::Smi(_))));
        assert!(matches!(parse_probe("garbage"), Err(ProbeError::Shape)));
    }

    #[test]
    fn parses_poll_output() {
        assert_eq!(parse_poll(b"missing\n"), Some(Poll::Missing));
        assert_eq!(
            parse_poll(b"files 1700000000 - 1\nhello\nworld\n"),
            Some(Poll::Present(Files {
                started: Some(1_700_000_000),
                exit: None,
                alive: true,
                log: b"hello\nworld\n".to_vec(),
            }))
        );
        assert_eq!(
            parse_poll(b"files - 3 0\n"),
            Some(Poll::Present(Files {
                started: None,
                exit: Some(3),
                alive: false,
                log: Vec::new(),
            }))
        );
        assert_eq!(parse_poll(b"Welcome to the host\n"), None);
    }

    #[test]
    fn job_runs_under_the_lock_and_exec_does_not() {
        let job = |lease_dir: Option<&str>| Launch {
            dir: "7-100".into(),
            gpu_uuid: "GPU-aaaa".into(),
            mode: Mode::Job {
                command: "nvidia-smi".into(),
                cwd: None,
                limit_secs: Some(60),
                lease_dir: lease_dir.map(str::to_owned),
            },
        };
        let decoded = |script: &str, file: &str| -> String {
            let marker = format!("| base64 -d > \"$D/{file}\"");
            let line = script
                .lines()
                .find(|l| l.ends_with(&marker))
                .expect("file is written");
            let b64 = line
                .trim_start_matches("printf %s '")
                .split('\'')
                .next()
                .expect("quoted payload");
            String::from_utf8(BASE64.decode(b64).expect("base64")).expect("utf-8")
        };
        let plain = launch_script(&host(None), &job(None));
        let run = decoded(&plain, "run.sh");
        assert!(run.contains("flock \"$HOME\"/'.cache/gpu.lock' sh \"$D/inner.sh\""));
        assert_eq!(decoded(&plain, "cmd.sh"), "nvidia-smi");
        assert!(decoded(&plain, "inner.sh").contains("timeout -k 15 60 "));

        let wrapped = launch_script(&host(Some("/opt/hold.sh")), &job(None));
        assert!(decoded(&wrapped, "run.sh").contains("'/opt/hold.sh' sh \"$D/inner.sh\""));

        let exec = launch_script(&host(None), &job(Some("6-90")));
        let run = decoded(&exec, "run.sh");
        assert!(!run.contains("flock"));
        assert!(run.contains("members/\"'7-100'"));
    }
}
