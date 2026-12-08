// Modified by ryuzcorp (ryuzcorp/celld): node:http server, node:url and node:zlib callback conformance. Apache-2.0.

// A black-box runner, not node code: it boots the binary, copies fixtures,
// and polls TCP with wall-clock deadlines, so the execution boundary's
// injected clock/filesystem/async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! Conformance for the Node.js pieces a Cloudflare build of a Node server
//! needs on celld: the node:zlib callback and stream forms, node:url's
//! file-URL helpers, Node.js `Timeout` objects from the global timers
//! (`enable_nodejs_global_timers`), and a node:http server reached in-process through
//! cloudflare:node's `httpServerHandler`, the way workerd serves one. The
//! node:http exchanges are read off the wire, so status, headers and
//! streamed bodies are what a client sees. Disconnects are a client that
//! drops its socket mid-stream; the fixture records what the server saw,
//! including `request.signal` aborting under a streamed response.
//!
//! One `celld dev` serves the fixture. There are no fixed sleeps: every
//! wait polls an observable condition with a deadline, and the server guard
//! kills the child on every exit path.

use serde_json::Value;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn celld_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_celld"))
}

fn fixture_source() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/node-compat")
        .canonicalize()
        .expect("fixture exists")
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .map(|addr| addr.port())
        .expect("reserve a free port")
}

fn copy_fixture(dst: &Path) {
    std::fs::create_dir_all(dst).expect("create fixture dir");
    for file in ["wrangler.json", "worker.js"] {
        std::fs::copy(fixture_source().join(file), dst.join(file)).expect("copy fixture");
    }
}

/// A booted `celld dev`. Kills the child on drop, so a failing assertion
/// cannot leak a server onto its port.
struct TestNode {
    child: Child,
    public: String,
}

impl TestNode {
    fn boot(project: &Path) -> Self {
        let port = free_port();
        let mut child = Command::new(celld_binary())
            .arg("dev")
            .arg(project)
            .arg("--port")
            .arg(port.to_string())
            .arg("--no-watch")
            .arg("--logs")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn celld dev");
        let mut stdout = child.stdout.take().expect("piped stdout");
        let mut stderr = child.stderr.take().expect("piped stderr");
        // Drain both pipes so a chatty child can never block on a full one.
        std::thread::spawn(move || {
            let _ = stdout.read_to_end(&mut Vec::new());
        });
        std::thread::spawn(move || {
            let _ = stderr.read_to_end(&mut Vec::new());
        });
        let mut node = Self {
            child,
            public: format!("127.0.0.1:{port}"),
        };
        let public = node.public.clone();
        poll_until("boot", Duration::from_secs(120), || {
            if let Some(status) = node.child.try_wait().expect("poll child") {
                panic!("celld dev exited during boot: {status}");
            }
            matches!(
                exchange(&public, "GET", "/health", &[], b"", Duration::from_secs(2)),
                Ok(response) if response.status == 200
            )
            .then_some(())
        });
        node
    }
}

impl Drop for TestNode {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Wire {
    status: u16,
    reason: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Wire {
    fn header(&self, name: &str) -> Vec<&str> {
        self.headers
            .iter()
            .filter(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
            .collect()
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

/// Decode a chunked body; anything else is returned as read.
fn dechunk(raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut rest = raw;
    loop {
        let Some(line_end) = rest.windows(2).position(|w| w == b"\r\n") else {
            return out;
        };
        let size = std::str::from_utf8(&rest[..line_end])
            .ok()
            .and_then(|size| usize::from_str_radix(size.trim(), 16).ok())
            .unwrap_or(0);
        if size == 0 {
            return out;
        }
        let start = line_end + 2;
        out.extend_from_slice(&rest[start..start + size]);
        rest = &rest[start + size + 2..];
    }
}

fn exchange(
    addr: &str,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &[u8],
    timeout: Duration,
) -> Result<Wire, String> {
    let mut stream = TcpStream::connect(addr).map_err(|error| format!("connect: {error}"))?;
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|error| format!("timeout: {error}"))?;
    let mut wire = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (name, value) in headers {
        wire.push_str(&format!("{name}: {value}\r\n"));
    }
    wire.push_str("\r\n");
    stream
        .write_all(wire.as_bytes())
        .and_then(|()| stream.write_all(body))
        .map_err(|error| format!("write: {error}"))?;
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|error| format!("read: {error}"))?;
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| format!("no header/body split in {raw:?}"))?;
    let head = String::from_utf8_lossy(&raw[..split]).into_owned();
    let mut lines = head.lines();
    let status_line = lines.next().unwrap_or_default();
    let mut parts = status_line.splitn(3, ' ');
    let _version = parts.next();
    let status = parts
        .next()
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| format!("no status in {head:?}"))?;
    let reason = parts.next().unwrap_or_default().to_string();
    let headers: Vec<(String, String)> = lines
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.trim().to_string(), value.trim().to_string()))
        .collect();
    let raw_body = &raw[split + 4..];
    let chunked = headers.iter().any(|(name, value)| {
        name.eq_ignore_ascii_case("transfer-encoding") && value.eq_ignore_ascii_case("chunked")
    });
    let body = if chunked {
        dechunk(raw_body)
    } else {
        raw_body.to_vec()
    };
    Ok(Wire {
        status,
        reason,
        headers,
        body,
    })
}

fn get(node: &TestNode, path: &str) -> Wire {
    exchange(&node.public, "GET", path, &[], b"", Duration::from_secs(60))
        .unwrap_or_else(|error| panic!("GET {path}: {error}"))
}

fn get_json(node: &TestNode, path: &str) -> Value {
    let response = get(node, path);
    assert_eq!(response.status, 200, "GET {path}: {}", response.text());
    serde_json::from_slice(&response.body).expect("JSON body")
}

/// Open a streamed response, read until `marker` arrives, then drop the
/// socket: a client that leaves mid-stream.
fn open_and_leave(node: &TestNode, path: &str, marker: &str) {
    let mut stream = TcpStream::connect(&node.public).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .expect("timeout");
    let wire = format!(
        "GET {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
        node.public
    );
    stream.write_all(wire.as_bytes()).expect("write");
    let mut seen = Vec::new();
    let mut chunk = [0u8; 1024];
    while !String::from_utf8_lossy(&seen).contains(marker) {
        let n = stream.read(&mut chunk).expect("read the open stream");
        assert!(n > 0, "{path} ended before {marker:?}: {seen:?}");
        seen.extend_from_slice(&chunk[..n]);
    }
    drop(stream);
}

fn poll_until<T>(name: &str, deadline: Duration, mut condition: impl FnMut() -> Option<T>) -> T {
    let start = Instant::now();
    loop {
        if let Some(done) = condition() {
            return done;
        }
        if start.elapsed() > deadline {
            panic!("{name}: condition unmet within the deadline");
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn node_compat_conformance() {
    let dir = tempfile::Builder::new()
        .prefix("celld-node-compat-")
        .tempdir()
        .expect("tempdir");
    let project = dir.path().join("app");
    copy_fixture(&project);
    // The fixture's module scope creates a node:http server and never
    // listens on it; booting at all proves that no longer throws.
    let node = TestNode::boot(&project);

    // In-isolate checks: each answers the list of assertions that failed.
    for path in ["/check/zlib", "/check/url", "/check/http", "/check/timers"] {
        let result = get_json(&node, path);
        assert_eq!(result["ok"], true, "{path}: {result}");
    }

    // A one-shot response: status, repeated and custom headers, and the
    // request as the server saw it.
    let json = exchange(
        &node.public,
        "GET",
        "/node/json?q=1",
        &[("X-Custom", "c"), ("Cookie", "k=v")],
        b"",
        Duration::from_secs(60),
    )
    .expect("GET /node/json");
    assert_eq!(json.status, 201, "{}", json.text());
    assert_eq!(json.reason, "Created");
    assert_eq!(json.header("set-cookie"), ["a=1", "b=2"]);
    assert_eq!(json.header("x-multi"), ["v"]);
    let seen: Value = serde_json::from_slice(&json.body).expect("JSON body");
    assert_eq!(seen["method"], "GET", "{seen}");
    assert_eq!(seen["url"], "/node/json?q=1", "{seen}");
    assert_eq!(seen["custom"], "c", "{seen}");
    assert_eq!(seen["cookie"], "k=v", "{seen}");
    assert_eq!(seen["httpVersion"], "1.1", "{seen}");
    assert_eq!(seen["rawHeadersEven"], true, "{seen}");
    assert_eq!(seen["headersSentBefore"], false, "{seen}");
    assert_eq!(seen["encrypted"], false, "{seen}");
    assert_eq!(seen["localPort"], 8080, "{seen}");
    assert_eq!(seen["hasCloudflare"], true, "{seen}");
    assert_eq!(json.header("content-length"), [json.body.len().to_string()]);

    // The request body streams in; writeHead's array headers reach the
    // wire. (celld writes the canonical reason phrase on the wire, so
    // the custom one is checked in the isolate, on the Response.)
    let echo = exchange(
        &node.public,
        "POST",
        "/node/echo",
        &[],
        b"abc def",
        Duration::from_secs(60),
    )
    .expect("POST /node/echo");
    assert_eq!(echo.status, 200);
    assert_eq!(echo.header("x-len"), ["7"]);
    assert_eq!(echo.text(), "ABC DEF");

    // Writes after the head stream out, with backpressure honoured.
    let streamed = get(&node, "/node/stream");
    assert_eq!(streamed.status, 200);
    assert_eq!(streamed.text(), "part0;part1;part2;part3;part4;done");

    let empty = get(&node, "/node/empty");
    assert_eq!(empty.status, 204);
    assert!(empty.body.is_empty());

    let head = exchange(
        &node.public,
        "HEAD",
        "/node/head",
        &[],
        b"",
        Duration::from_secs(60),
    )
    .expect("HEAD /node/head");
    assert_eq!(head.status, 200);
    assert_eq!(head.header("content-type"), ["text/plain"]);
    assert!(head.body.is_empty());

    // A rejected request listener fails the exchange, as on workerd.
    let throws = get(&node, "/node/throws");
    assert_eq!(throws.status, 500, "{}", throws.text());

    // A client that leaves an event stream: the server sees `aborted` and
    // `close` on the request and `close` on the response.
    open_and_leave(&node, "/node/sse", "data: hello");
    // A handler that answered at once with an endless body: the client
    // leaving mid-stream aborts request.signal.
    open_and_leave(&node, "/signal/stream", "open");
    let events = poll_until("disconnect events", Duration::from_secs(30), || {
        let events = get_json(&node, "/check/sse-events")["events"].clone();
        let list: Vec<String> = events
            .as_array()?
            .iter()
            .filter_map(|event| event.as_str().map(str::to_string))
            .collect();
        let want = [
            "req aborted",
            "res close",
            "req close",
            "signal aborted: The client has disconnected",
        ];
        want.iter()
            .all(|event| list.iter().any(|seen| seen == event))
            .then_some(list)
    });
    let first_close = events.iter().position(|event| event == "res close");
    let aborted = events.iter().position(|event| event == "req aborted");
    assert!(aborted < first_close, "aborted precedes close: {events:?}");
}
