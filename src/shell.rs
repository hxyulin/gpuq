//! The remote shell: `ssh <host>` on a PTY, streamed over a WebSocket.
//!
//! Off unless `gpuq serve --shell`. The API checks the token, the `Origin`
//! header and the host name before it upgrades the connection; this module
//! runs the session and records its start and end in the event log.
//!
//! On the socket, binary messages carry terminal bytes both ways. A text
//! message from the client, `{"cols":120,"rows":40}`, resizes the terminal.

use std::io::{Read, Write};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use axum::extract::ConnectInfo;
use axum::extract::ws::{CloseFrame, Message, WebSocket};
use axum::http::{HeaderMap, header, request::Parts};
use portable_pty::{CommandBuilder, PtySize, native_pty_system};
use serde::Deserialize;

use crate::config::HostConfig;
use crate::coordinator::Coordinator;
use crate::host::Backend;

/// How the coordinator starts shells.
#[derive(Clone, Debug)]
pub struct ShellSettings {
    /// The command that reaches a host; `-tt` and the host alias follow it.
    pub ssh: Vec<String>,
    /// A session with no input from the client for this long is closed.
    pub idle: Duration,
}

/// Returns true if the request's `Origin` is the origin serving the page.
///
/// Browsers always send `Origin` on a WebSocket upgrade, and a page on
/// another site cannot change it, so this stops other sites from opening a
/// shell with a token stored in the browser. Behind a proxy such as Tailscale
/// Serve, the origin may match `X-Forwarded-Host` instead of `Host`.
#[must_use]
pub fn origin_allowed(headers: &HeaderMap) -> bool {
    let Some(origin) = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let Some(authority) = origin
        .strip_prefix("https://")
        .or_else(|| origin.strip_prefix("http://"))
    else {
        return false;
    };
    if authority.is_empty() || authority.contains('/') {
        return false;
    }
    [header::HOST.as_str(), "x-forwarded-host"]
        .iter()
        .filter_map(|name| headers.get(*name).and_then(|v| v.to_str().ok()))
        .any(|host| host.eq_ignore_ascii_case(authority))
}

/// Describes who opened a session, for the event log: the peer address and,
/// behind Tailscale Serve, the tailnet user and address it forwards.
#[must_use]
pub fn client_name(parts: &Parts) -> String {
    let peer = parts
        .extensions
        .get::<ConnectInfo<SocketAddr>>()
        .map_or_else(|| "unknown address".to_owned(), |c| c.0.to_string());
    let header = |name: &str| {
        parts
            .headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(|v| v.chars().take(100).collect::<String>())
    };
    let via: Vec<String> = [
        header("tailscale-user-login"),
        header("x-forwarded-for").map(|f| format!("from {f}")),
    ]
    .into_iter()
    .flatten()
    .collect();
    if via.is_empty() {
        peer
    } else {
        format!("{peer} ({})", via.join(" "))
    }
}

#[derive(Deserialize)]
struct Resize {
    cols: u16,
    rows: u16,
}

/// Runs one shell session on `host` until the shell exits, the client
/// leaves or the session is idle, then closes the socket.
pub async fn session<B: Backend>(
    coord: Coordinator<B>,
    settings: ShellSettings,
    mut socket: WebSocket,
    host: HostConfig,
    client: String,
) {
    let started = Instant::now();
    coord.note(&format!("shell on {} opened by {client}", host.name));
    let reason = match run(&settings, &mut socket, &host).await {
        Ok(reason) => reason.to_owned(),
        Err(e) => format!("failed: {e}"),
    };
    coord.note(&format!(
        "shell on {} opened by {client} closed after {}s: {reason}",
        host.name,
        started.elapsed().as_secs()
    ));
    let frame = CloseFrame {
        code: 1000,
        reason: reason.chars().take(120).collect::<String>().into(),
    };
    let _ = socket.send(Message::Close(Some(frame))).await;
}

async fn run(
    settings: &ShellSettings,
    socket: &mut WebSocket,
    host: &HostConfig,
) -> anyhow::Result<&'static str> {
    let pty = native_pty_system().openpty(PtySize {
        rows: 24,
        cols: 80,
        pixel_width: 0,
        pixel_height: 0,
    })?;
    let (program, args) = settings
        .ssh
        .split_first()
        .ok_or_else(|| anyhow::anyhow!("no ssh command"))?;
    let mut cmd = CommandBuilder::new(program);
    cmd.args(args);
    cmd.arg("-tt");
    cmd.arg(host.alias());
    cmd.env("TERM", "xterm-256color");
    let mut child = pty.slave.spawn_command(cmd)?;
    drop(pty.slave);

    // The PTY has a blocking interface, so a thread each side moves bytes.
    let mut reader = pty.master.try_clone_reader()?;
    let mut writer = pty.master.take_writer()?;
    let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<Vec<u8>>(64);
    std::thread::spawn(move || {
        let mut buf = [0u8; 16 * 1024];
        while let Ok(n @ 1..) = reader.read(&mut buf) {
            if out_tx.blocking_send(buf[..n].to_vec()).is_err() {
                break;
            }
        }
    });
    let (in_tx, in_rx) = std::sync::mpsc::channel::<Vec<u8>>();
    std::thread::spawn(move || {
        for bytes in in_rx {
            if writer
                .write_all(&bytes)
                .and_then(|()| writer.flush())
                .is_err()
            {
                break;
            }
        }
    });

    let mut deadline = tokio::time::Instant::now() + settings.idle;
    let reason = loop {
        tokio::select! {
            out = out_rx.recv() => match out {
                Some(bytes) => {
                    if socket.send(Message::Binary(bytes.into())).await.is_err() {
                        break "the client went away";
                    }
                }
                None => break "the shell exited",
            },
            msg = socket.recv() => match msg {
                Some(Ok(Message::Binary(bytes))) => {
                    deadline = tokio::time::Instant::now() + settings.idle;
                    if in_tx.send(bytes.to_vec()).is_err() {
                        break "the shell exited";
                    }
                }
                Some(Ok(Message::Text(text))) => {
                    if let Ok(size) = serde_json::from_str::<Resize>(&text) {
                        let _ = pty.master.resize(PtySize {
                            rows: size.rows.clamp(2, 500),
                            cols: size.cols.clamp(2, 1000),
                            pixel_width: 0,
                            pixel_height: 0,
                        });
                    }
                }
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                Some(Ok(Message::Close(_)) | Err(_)) | None => break "closed by the client",
            },
            () = tokio::time::sleep_until(deadline) => break "idle timeout",
        }
    };
    drop(in_tx);
    // SIGHUP, then SIGKILL if ssh is still there after 250 ms.
    let _ = tokio::task::spawn_blocking(move || {
        let _ = child.kill();
        child.wait()
    })
    .await;
    Ok(reason)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn headers(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.insert(*k, HeaderValue::from_static(v));
        }
        h
    }

    #[test]
    fn origin_must_match_the_serving_host() {
        let ok = headers(&[
            ("host", "127.0.0.1:7733"),
            ("origin", "http://127.0.0.1:7733"),
        ]);
        assert!(origin_allowed(&ok));
        let other_site = headers(&[
            ("host", "127.0.0.1:7733"),
            ("origin", "https://evil.example"),
        ]);
        assert!(!origin_allowed(&other_site));
        let other_port = headers(&[
            ("host", "127.0.0.1:7733"),
            ("origin", "http://127.0.0.1:8080"),
        ]);
        assert!(!origin_allowed(&other_port));
        let missing = headers(&[("host", "127.0.0.1:7733")]);
        assert!(!origin_allowed(&missing));
        let null = headers(&[("host", "127.0.0.1:7733"), ("origin", "null")]);
        assert!(!origin_allowed(&null));
    }

    #[test]
    fn origin_may_match_the_forwarded_host() {
        let proxied = headers(&[
            ("host", "127.0.0.1:7733"),
            ("x-forwarded-host", "box.example.ts.net"),
            ("origin", "https://box.example.ts.net"),
        ]);
        assert!(origin_allowed(&proxied));
    }
}
