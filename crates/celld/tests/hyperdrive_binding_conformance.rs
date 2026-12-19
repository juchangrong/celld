// A black-box runner, not node code: it boots the binary and polls TCP with
// wall-clock deadlines, so the execution boundary's injected clock rules do
// not apply to it.
#![allow(clippy::disallowed_methods)]

//! Conformance for `hyperdrive` bindings: a `celld dev` node with
//! `CELLD_HYPERDRIVE` naming the fixture's id hands the Worker a frozen
//! `env.DB` with Cloudflare's fields, the connection string escapes its
//! parts, and the Worker can `connect()` to the host and port it names (a
//! loopback echo listener stands in for a database proxy). A node without
//! the variable refuses to load the deployment instead of serving a binding
//! that cannot connect.

use serde_json::Value;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn celld_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_celld"))
}

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/hyperdrive")
        .canonicalize()
        .expect("fixture exists")
}

fn copy_fixture(dst: &Path) {
    for file in ["worker.js", "wrangler.json"] {
        std::fs::copy(fixture_dir().join(file), dst.join(file)).expect("copy fixture");
    }
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("probe bind");
    listener.local_addr().expect("probe addr").port()
}

struct Node {
    child: Child,
    public: String,
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn spawn(project: &Path, hyperdrive: Option<&str>) -> Node {
    let port = free_port();
    let mut command = Command::new(celld_binary());
    command.env_remove("CELLD_HYPERDRIVE");
    if let Some(value) = hyperdrive {
        command.env("CELLD_HYPERDRIVE", value);
    }
    let child = command
        .arg("dev")
        .arg(project)
        .arg("--port")
        .arg(port.to_string())
        .arg("--no-watch")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn celld dev");
    Node {
        child,
        public: format!("127.0.0.1:{port}"),
    }
}

fn request(addr: &str, path: &str, timeout: Duration) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect(addr).map_err(|error| format!("connect: {error}"))?;
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|error| format!("timeout: {error}"))?;
    let wire = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream
        .write_all(wire.as_bytes())
        .map_err(|error| format!("write: {error}"))?;
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|error| format!("read: {error}"))?;
    let raw = String::from_utf8(raw).map_err(|error| format!("utf8: {error}"))?;
    let (head, body) = raw
        .split_once("\r\n\r\n")
        .ok_or_else(|| format!("no header/body split in {raw:?}"))?;
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| format!("no status in {head:?}"))?;
    // celld answers chunked; the fixture's bodies are one chunk each.
    let body = if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        body.split_once("\r\n")
            .map(|(_, rest)| rest.split("\r\n").next().unwrap_or("").to_string())
            .unwrap_or_default()
    } else {
        body.to_string()
    };
    Ok((status, body))
}

fn wait_ready(node: &mut Node) -> Result<(), String> {
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(120) {
        if let Some(status) = node.child.try_wait().expect("poll child") {
            return Err(format!("celld dev exited: {status}"));
        }
        if matches!(
            request(&node.public, "/health", Duration::from_secs(2)),
            Ok((200, _))
        ) {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    Err("not ready within the deadline".to_string())
}

/// Echoes one read back on every accepted connection.
fn echo_listener() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("echo bind");
    let port = listener.local_addr().expect("echo addr").port();
    std::thread::spawn(move || {
        for mut stream in listener.incoming().flatten() {
            let mut buf = [0u8; 64];
            if let Ok(n) = stream.read(&mut buf) {
                let _ = stream.write_all(&buf[..n]);
            }
        }
    });
    port
}

#[test]
fn hyperdrive_binding_conformance() {
    let project = tempfile::tempdir().expect("project dir");
    copy_fixture(project.path());
    let echo = echo_listener();
    let config = serde_json::json!({
        "main": {
            "host": "127.0.0.1",
            "port": echo,
            "user": "app user",
            "password": "p@ss/word",
            "database": "d0",
        }
    })
    .to_string();
    let mut node = spawn(project.path(), Some(&config));
    wait_ready(&mut node).expect("node with CELLD_HYPERDRIVE boots");

    let (status, body) =
        request(&node.public, "/binding", Duration::from_secs(30)).expect("GET /binding");
    assert_eq!(status, 200, "{body}");
    let binding: Value = serde_json::from_str(&body).expect("JSON");
    assert_eq!(binding["frozen"], true, "{binding}");
    assert_eq!(
        binding["keys"],
        serde_json::json!([
            "connectionString",
            "database",
            "host",
            "password",
            "port",
            "user"
        ]),
        "{binding}"
    );
    assert_eq!(binding["host"], "127.0.0.1");
    assert_eq!(binding["port"], echo);
    assert_eq!(binding["user"], "app user");
    assert_eq!(binding["password"], "p@ss/word");
    assert_eq!(binding["database"], "d0");
    assert_eq!(
        binding["connectionString"],
        format!("postgresql://app%20user:p%40ss%2Fword@127.0.0.1:{echo}/d0"),
    );

    let (status, body) =
        request(&node.public, "/dial", Duration::from_secs(30)).expect("GET /dial");
    assert_eq!(
        (status, body.as_str()),
        (200, "ping"),
        "connect() to the binding"
    );
    drop(node);

    let mut refused = spawn(project.path(), None);
    let outcome = wait_ready(&mut refused);
    let served = request(&refused.public, "/binding", Duration::from_secs(5));
    assert!(
        outcome.is_err() || !matches!(served, Ok((200, _))),
        "a node without CELLD_HYPERDRIVE must not serve the binding: {served:?}"
    );
}
