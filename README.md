# gpuq

gpuq queues GPU work across machines that you reach over SSH. AI coding
agents submit work with the CLI, and you watch and steer it in a web UI.

- `gpuq serve` is the coordinator. It probes every host over `ssh`, keeps the
  queue in SQLite, starts work on free GPUs and serves the HTTP API and the UI.
- Every other subcommand is a client of that API.

The hosts need no daemon, only `sh`, `setsid`, `flock`, `base64`, `timeout`,
`ps` and `nvidia-smi`. Work always runs inside the host's existing lock file,
so people and scripts that still call `flock` by hand stay compatible.

## Setup

```sh
cargo install --path .
mkdir -p ~/.config/gpuq
cp config.example.toml ~/.config/gpuq/hosts.toml   # then edit it
gpuq serve
```

`gpuq serve` listens on `127.0.0.1:7733`. To reach the UI from a phone or
another machine, listen on a private-network address, such as
`gpuq serve --listen 10.0.0.5:7733`, and open the link that `gpuq url` prints.
That link carries the token, which the page stores.

On first start the coordinator writes a random token to
`~/.local/state/gpuq/token`. Requests that change state need it. The CLI reads
it from `GPUQ_TOKEN` or from that file, and finds the server through `GPUQ_URL`
(default `http://127.0.0.1:7733`). The database (`gpuq.db`) and the job logs
(`logs/`) live in the same directory.

## Config

```toml
probe_secs = 5                 # seconds between probes of each host

[[host]]
name = "orchid"                # used in --host and shown in the UI
alias = "orchid.example"       # ssh alias; defaults to name
workdir = "~/.cache/gpuq"      # job files on the host
tags = ["home", "sm120"]
lock = { file = "~/.cache/gpu.lock" }

[[host]]
name = "juniper"
workdir = "/workspace/gpuq"
lock = { file = "/workspace/gpu.lock", wrapper = "/workspace/hold.sh" }
```

- `alias` is passed to the system `ssh`, so keys, ports, jump hosts and
  `ControlMaster` come from `~/.ssh/config`. The coordinator never runs
  `ssh -O exit`.
- A top-level `ssh = ["ssh", "-o", "BatchMode=yes"]` replaces the command
  used to reach hosts; the default adds `BatchMode=yes` and
  `ConnectTimeout=10`.
- `lock.file` is the host lock. The coordinator reads its holders from
  `/proc/locks`, without taking it.
- Without `lock.wrapper`, work runs as `flock <file> <command>`. With it, work
  runs as `<wrapper> <command>`, so the wrapper must run its arguments while
  it holds the lock.

## Using the CLI

```sh
gpuq run --cap sm_120 --mem 24G --label "attention bench" -- 'cd ~/proj && cargo bench'
gpuq run --host orchid --limit 30m -- ./scripts/check.sh
gpuq run -d -- python train.py     # print the job id and return
gpuq logs 12 -f
gpuq cancel 12
gpuq status                        # GPUs, lock holders, running work, queue
gpuq jobs                          # recent jobs and leases
gpuq prio 12 5                     # higher runs first
```

`gpuq run` waits in the queue, streams the output and exits with the
command's status: 124 when the time limit stopped it, 130 when it was
cancelled. Ctrl-C cancels the job; a second Ctrl-C leaves it running.

The command is joined with spaces and run by the host user's shell in the
home directory, like an `ssh host '<command>'` command. Use `--cwd` to start
elsewhere. The job sees `CUDA_VISIBLE_DEVICES` set to its GPU's UUID and
`GPUQ_JOB` set to its job directory name.

Requirement flags, for `run` and `lease`:

| Flag | Meaning |
|---|---|
| `--cap sm_120,sm_90` | accepted compute capabilities |
| `--mem 24G` | minimum total GPU memory |
| `--host orchid,rented` | accepted host names or tags |
| `--est 10m` | expected run time, shown in the queue |
| `--limit 1h` | hard time limit (`run` only) |
| `--label`, `--agent` | shown in the queue; `--agent` defaults to `GPUQ_AGENT` |
| `--prio 2` | manual priority |

### Leases

A lease holds a host lock for a while, for interactive work that runs
several commands:

```sh
gpuq lease --cap sm_120 --for 30m      # waits, then prints the lease id and host
gpuq exec 14 -- nvidia-smi             # runs inside the lease, without the lock
gpuq renew 14 --for 30m
gpuq release 14
```

The host enforces the end of a lease, even while the coordinator is down.
When a lease ends, its holder process exits and sends SIGTERM to the commands
started with `gpuq exec` in that lease. Nothing else is touched.

## For agents

Paste this into agent briefs:

> Run GPU work with `gpuq run [--cap sm_120] [--host NAME] [--limit 30m] --label "<what>" -- '<command>'`.
> It waits for a free matching GPU, streams the output and exits with the
> command's status, so call it like any other command and read its output.
> Don't flock or ssh to GPU hosts by hand, and don't sleep-poll: `gpuq run`
> blocks until the job ends. For several commands on one GPU, take a lease with
> `gpuq lease --for 30m`, run each with `gpuq exec <lease> -- '<command>'`, and
> `gpuq release <lease>` when done. Use `gpuq status` to see the fleet and
> `gpuq logs <id> -f` to reattach to a detached job.

Set `GPUQ_AGENT` in each agent's environment so the queue shows who submitted
what.

## How it works

**Dispatch.** A GPU is free when its host lock has no holder, the
coordinator has nothing on that host, and `nvidia-smi` shows no compute
process on it. Processes the coordinator didn't start block dispatch and are
never touched. When a GPU is free, the highest-ranked queued item that fits
it starts there. Items rank by:

1. manual priority;
2. effective width: the number of GPUs in the fleet the item fits, divided by
   `1 + waited / 10 min`, smaller first;
3. waiting time.

A job that fits one card beats a fresh job that fits four. The job that fits
four overtakes after waiting 30 minutes, so nothing waits forever at a given
priority. The ranking lives in `src/dispatch.rs` as pure functions.

**Running.** The coordinator writes a job directory,
`<workdir>/jobs/<id>-<submit time>/`, and starts `run.sh` there with
`setsid`. `run.sh` takes the host lock, runs the command with output into
`log`, and writes the status into `exit`. The job doesn't depend on the SSH
connection, so it survives a dropped network or the Mac sleeping. The
coordinator polls the directory every second and copies new log bytes to
`~/.local/state/gpuq/logs/<id>.log`.

**Recovery.** After a restart or a wake from sleep, the coordinator
reads each unfinished item's directory on its host:

- an `exit` file means the item finished while the coordinator was away;
- a dead `run.sh` without `exit` means the item is lost;
- a missing directory for an item that never took the lock puts it back in
  the queue.

**Stopping.** Cancel sends SIGTERM to the job's process group and SIGKILL 15
seconds later. A time limit runs the command under `timeout`.

## API

Reads are open. Writes need `Authorization: Bearer <token>`.

| Method and path | Purpose |
|---|---|
| `GET /api/status` | hosts, queue in dispatch order, active and recent items |
| `GET /api/events` | server-sent `status` events with the same body |
| `GET /api/items?limit=50` | recent items |
| `GET /api/items/{id}` | one item |
| `GET /api/items/{id}/events` | an item's history |
| `GET /api/items/{id}/wait?until=dispatched\|running\|ended&timeout=60` | long poll |
| `GET /api/items/{id}/log?offset=0&follow=true` | log, streamed until the item ends |
| `POST /api/jobs` | submit a job (`JobRequest`; `lease_id` runs it in a lease) |
| `POST /api/leases` | request a lease (`LeaseRequest`) |
| `POST /api/items/{id}/cancel` | cancel |
| `POST /api/items/{id}/priority` | `{"priority": n}` |
| `POST /api/leases/{id}/renew` | `{"secs": n}` |
| `POST /api/leases/{id}/release` | release |

Request and response types are in `src/model.rs`.

## Trying it without GPUs

`sim/` runs a host in a Docker container with a fake `nvidia-smi`, reached
through a stand-in for `ssh`:

```sh
sim/start.sh
cargo run -- serve --config sim/hosts.toml --state target/sim-state --listen 127.0.0.1:7799
GPUQ_URL=http://127.0.0.1:7799 GPUQ_STATE=target/sim-state cargo run -- run -- 'echo hi; nvidia-smi'
```

## Development

```sh
cargo fmt
cargo clippy --all-targets -- -D warnings
cargo test
```

The API tests in `tests/api.rs` run the coordinator against an in-memory
fake of `host::Backend`, so they need no SSH.

Dependencies beyond tokio, axum, serde and clap:

- `rusqlite` with `bundled` compiles SQLite from source, so no system library
  is needed.
- `reqwest` without default features gives the CLI a plain-HTTP client that
  shares hyper with axum.
- `base64` encodes job scripts for the host.
- `toml`, `thiserror`, `anyhow` and `tracing` round out the list.
