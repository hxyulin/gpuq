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

`gpuq serve` listens on `127.0.0.1:7733`.

On first start the coordinator writes a random token to
`~/.local/state/gpuq/token`. Every API request needs it, reads included, so
job commands and logs stay private on a shared network. `--open-reads` serves
reads without the token, for local development only. The CLI reads the token
from `GPUQ_TOKEN` or from that file, and finds the server through `GPUQ_URL`
(default `http://127.0.0.1:7733`). The database (`gpuq.db`) and the job logs
(`logs/`) live in the same directory. A second `gpuq serve` on the same
state directory refuses to start; `serve.lock` there holds the running
coordinator's pid.

`gpuq url` prints the UI address with the token. Opening it once stores the
token in the browser's local storage and removes it from the address bar.

The UI shows each host with its lock holder and, per GPU, utilization, memory
and power with the last 30 minutes as sparklines. Below are running jobs and
leases with live logs, the queue with editable priorities, and recent items.
If the event stream drops, for example while the coordinator restarts behind
Tailscale Serve, the page dims the numbers, shows how old they are and
reconnects on its own.

### Reaching the UI over Tailscale

Keep `gpuq serve` on loopback and let Tailscale Serve proxy it to the tailnet
over HTTPS:

```sh
tailscale serve --bg 7733    # macOS app: /Applications/Tailscale.app/Contents/MacOS/Tailscale
```

Serve keeps this setting across restarts. Don't use Funnel, which makes the
page public. Requests through Serve arrive from loopback, which is why reads
need the token whatever the listen address. When Serve proxies the
coordinator's port, `gpuq url` prints the tailnet HTTPS address; set
`GPUQ_PUBLIC_URL` to override it.

### Starting at login on macOS

A launchd user agent starts `gpuq serve` at login and restarts it if it exits.
Save this as `~/Library/LaunchAgents/dev.gpuq.serve.plist`, with your home
directory in place of `/Users/me`, since launchd doesn't expand `~`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>dev.gpuq.serve</string>
  <key>ProgramArguments</key>
  <array>
    <string>/Users/me/.cargo/bin/gpuq</string>
    <string>serve</string>
  </array>
  <key>EnvironmentVariables</key>
  <dict>
    <key>PATH</key>
    <string>/usr/bin:/bin:/usr/sbin:/sbin:/opt/homebrew/bin</string>
  </dict>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
  <key>ThrottleInterval</key>
  <integer>10</integer>
  <key>StandardOutPath</key>
  <string>/Users/me/.local/state/gpuq/serve.log</string>
  <key>StandardErrorPath</key>
  <string>/Users/me/.local/state/gpuq/serve.log</string>
</dict>
</plist>
```

```sh
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/dev.gpuq.serve.plist
launchctl kickstart -k gui/$(id -u)/dev.gpuq.serve   # restart, e.g. after cargo install
launchctl bootout gui/$(id -u)/dev.gpuq.serve        # stop and unload
```

The agent runs `ssh` without your shell's environment. Keys need to come
from `~/.ssh/config` or the macOS ssh-agent, which launchd agents can use.

## Config

```toml
probe_secs = 5                 # seconds between probes of each host

[[host]]
name = "orchid"                # used in --host and shown in the UI
alias = "orchid.example"       # ssh alias; defaults to name
workdir = "~/.cache/gpuq"      # job files on the host
tags = ["home", "sm120"]
lock = { file = "~/.cache/gpu.lock" }
ignore_procs = ["kwin_wayland"]   # GPU processes that don't block dispatch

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
- Remote scripts reach the host as `sh -s` on stdin, so a non-POSIX login
  shell such as fish works.
- `ignore_procs` lists GPU processes, by executable name, that don't make a
  GPU busy, such as a desktop compositor. Every other process blocks
  dispatch.
- `lock.file` is the host lock. The coordinator reads its holders from
  `/proc/locks`, without taking it.
- Without `lock.wrapper`, work runs as `flock <file> <command>`. With it, work
  runs as `<wrapper> <command>`, so the wrapper must run its arguments while
  it holds the lock.

### Changing the host list

The coordinator rereads `hosts.toml` without a restart:

- on its own, within one probe interval after the file's modification time
  or size changes;
- on `gpuq reload`, which prints what changed and exits non-zero if the file
  is invalid;
- on SIGHUP.

It parses and validates the whole file first. An invalid file leaves the old
config in effect; the error goes to the log, the coordinator's events and
`gpuq reload`. A valid file applies as follows:

| Change | Effect |
|---|---|
| New host | Probed at once, then dispatched to like any other. |
| Changed host (tags, workdir, lock, `ignore_procs`) | New dispatch uses the new settings. Jobs and leases already started keep the settings they started with. |
| Removed host | No new dispatch. Its running jobs and leases are followed until they end; the host stays in the status, marked removed, until then. |
| `probe_secs` | Used from the next probe. |
| `ssh` | Applies after a restart. |

Queued items that no configured host can run stay queued. The status marks
them unplaceable, and they start if a matching host returns. The UI shows
each change on its next update.

## Remote shell

`gpuq serve --shell` adds a terminal to the UI: each host gets a Shell
button that opens `ssh -tt <alias>` on the coordinator's machine, on a
pseudo-terminal streamed to the browser over a WebSocket.

**It is off by default, and turning it on gives everyone who has the token
an interactive shell on every configured host, as the user that runs
`gpuq serve`.** On a shared tailnet, anyone who gets the token, from a
copied `gpuq url` link, browser storage or shell history, can read and
change everything those SSH keys reach. Leave it off unless only you can
reach the UI, and rotate the token (delete `token` in the state directory
and restart) if it may have leaked.

What limits it:

- The WebSocket upgrade needs the token even with `--open-reads`.
- The `Origin` header must match the address serving the page (`Host`, or
  `X-Forwarded-Host` behind a proxy), so other sites can't open a shell
  with a token stored in your browser.
- The client sends only a host name. The coordinator runs the configured
  `ssh` command with `-tt` and that host's alias; a name that isn't in
  `hosts.toml` is refused. There is no way to pass a command or another
  host.
- Each session's start and end, the host and the client address go to the
  event log (`GET /api/log`); behind Tailscale Serve the entry includes the
  tailnet user and address that Serve forwards.
- A session closes after 15 minutes without input; `--shell-idle 30m`
  changes that.

The shell doesn't take the GPU lock, and the UI says so. Don't benchmark
from it: use `gpuq run` or a lease.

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
gpuq reload                        # reread hosts.toml now
```

`gpuq run` waits in the queue, streams the output and exits with the
command's status: 124 when the time limit stopped it, 130 when it was
cancelled. Ctrl-C cancels the job; a second Ctrl-C leaves it running.

The command is joined with spaces and run by `bash` (`sh` if the host has no
bash) in the home directory, whatever the host user's login shell is. Use `--cwd` to start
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

**Shutdown.** SIGINT or SIGTERM stops `gpuq serve`: it stops accepting
connections, gives open ones 3 seconds, then closes event streams and shells.
Jobs keep running on their hosts and are picked up at the next start.

**Recovery.** After a restart or a wake from sleep, the coordinator
reads each unfinished item's directory on its host:

- an `exit` file means the item finished while the coordinator was away;
- a dead `run.sh` without `exit` means the item is lost;
- a missing directory for an item that never took the lock puts it back in
  the queue.

**Stopping.** Cancel sends SIGTERM to the job's process group and SIGKILL 15
seconds later. A time limit runs the command under `timeout`.

## API

Every request needs `Authorization: Bearer <token>`, or a `token` query
parameter for `EventSource` and WebSocket. Only the UI's files are served without it.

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
| `POST /api/reload` | reread the host list (`ReloadReport`) |
| `GET /api/history` | recent readings of every GPU (`GpuHistory`) |
| `GET /api/log?limit=100` | the event log, newest first (`LogEntry`) |
| `GET /api/shell?host=NAME` | WebSocket to a shell on a host; only with `--shell` |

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

### Web UI

The UI is a Preact and TypeScript app in `web/`, built with
[Vite+](https://viteplus.dev) (`vite-plus`, the `vp` command). The built
files in `web/dist` are committed and compiled into the binary with
`include_dir`, so `cargo install` needs no Node. After changing anything in
`web/`, rebuild and commit `web/dist` with it; `cargo test` checks that every
file `index.html` loads is there.

Node and pnpm come from `flake.nix`. With [direnv](https://direnv.net),
`direnv allow` once loads them on `cd`; without it, prefix commands with
`nix develop -c`.

```sh
cd web
pnpm install
pnpm vp dev          # http://localhost:5173, proxies /api to 127.0.0.1:7733
pnpm vp check        # format, lint and type check
pnpm vp test run     # unit tests
pnpm vp build        # writes web/dist
```

Open the dev server with `#token=<token>` once, as with `gpuq url`.

The API tests in `tests/api.rs` run the coordinator against an in-memory
fake of `host::Backend`, so they need no SSH.

Dependencies beyond tokio, axum, serde and clap:

- `rusqlite` with `bundled` compiles SQLite from source, so no system library
  is needed.
- `reqwest` without default features gives the CLI a plain-HTTP client that
  shares hyper with axum.
- `base64` encodes job scripts for the host.
- `include_dir` compiles `web/dist` into the binary.
- `portable-pty` runs the remote shell's `ssh` on a pseudo-terminal, and
  axum's `ws` feature carries it to the browser.
- `toml`, `thiserror`, `anyhow` and `tracing` round out the list.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.
