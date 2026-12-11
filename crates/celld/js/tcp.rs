// Modified by ryuzcorp (ryuzcorp/celld): tenant egress policy.
//! Outbound TCP host ops for `cloudflare:sockets` `connect()`.
//!
//! A socket is a split tokio stream in a process-global registry: the
//! read and write halves live behind separate async mutexes so a
//! pending read never blocks a write. `startTls()` takes both halves
//! back, reunites them, runs the rustls handshake, and registers the
//! upgraded stream under a new id — the old id is gone, which is what
//! makes the old Socket's streams fail instead of leaking plaintext.
//!
//! Every op is an `asyncrt` promise. The ops do their own tokio I/O
//! instead of going through a connector task: unlike an outbound
//! WebSocket, a TCP socket never outlives the event that created it
//! (the request context frees it at retirement), so nothing has to
//! survive the request driver.

use super::*;
use std::collections::HashMap;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;

trait Stream: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Stream for T {}

type Duplex = Box<dyn Stream>;
type ReadHalf = tokio::io::ReadHalf<Duplex>;
type WriteHalf = tokio::io::WriteHalf<Duplex>;

struct TcpSocket {
    read: Arc<tokio::sync::Mutex<Option<ReadHalf>>>,
    write: Arc<tokio::sync::Mutex<Option<WriteHalf>>>,
    /// Cancelled by `free`. A pending op holds a clone of its half, so
    /// removing the registry entry alone does not drop the stream: a read
    /// parked on an idle peer would keep the connection open for as long
    /// as the op lives. Every op races this token, so freeing a socket
    /// ends its in-flight ops, releases their halves, and closes the
    /// connection, whoever still holds the op future.
    closed: tokio_util::sync::CancellationToken,
}

impl TcpSocket {
    fn empty() -> Self {
        TcpSocket {
            read: Arc::new(tokio::sync::Mutex::new(None)),
            write: Arc::new(tokio::sync::Mutex::new(None)),
            closed: tokio_util::sync::CancellationToken::new(),
        }
    }
}

fn registry() -> &'static Mutex<HashMap<u64, TcpSocket>> {
    static SOCKETS: OnceLock<Mutex<HashMap<u64, TcpSocket>>> = OnceLock::new();
    SOCKETS.get_or_init(Default::default)
}

fn next_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// Drop one socket's registry entry and cancel its in-flight ops, which
/// closes the connection. The request context calls this for every socket
/// the event opened, so an abandoned socket cannot outlive its event, even
/// when an op on it is still pending somewhere that outlives the event
/// (a cell isolate keeps a cron or alarm event's ops). Idempotent.
pub(super) fn free(id: u64) {
    let removed = registry().lock().unwrap().remove(&id);
    if let Some(socket) = removed {
        socket.closed.cancel();
    }
}

/// Reserve an id's entry before its stream exists, so a `free` that comes
/// while the dial or handshake is still running has something to cancel.
/// Returns the socket's close signal, which the dial races.
fn reserve(id: u64) -> tokio_util::sync::CancellationToken {
    let socket = TcpSocket::empty();
    let closed = socket.closed.clone();
    registry().lock().unwrap().insert(id, socket);
    closed
}

/// Give a reserved id its stream. A socket freed in the meantime is gone
/// from the registry, and the stream is dropped here instead of being
/// registered under an id nobody will free again.
async fn attach(id: u64, stream: Duplex) -> Result<(), String> {
    let halves = registry()
        .lock()
        .unwrap()
        .get(&id)
        .map(|socket| (socket.read.clone(), socket.write.clone()));
    let (read_slot, write_slot) = halves.ok_or("socket is closed")?;
    let (read, write) = tokio::io::split(stream);
    *read_slot.lock().await = Some(read);
    *write_slot.lock().await = Some(write);
    Ok(())
}

/// One half of a socket and its close signal, as an op needs them.
fn half_of<T>(
    id: u64,
    pick: impl FnOnce(&TcpSocket) -> Arc<tokio::sync::Mutex<Option<T>>>,
) -> Option<(
    Arc<tokio::sync::Mutex<Option<T>>>,
    tokio_util::sync::CancellationToken,
)> {
    registry()
        .lock()
        .unwrap()
        .get(&id)
        .map(|socket| (pick(socket), socket.closed.clone()))
}

/// Run an op until it finishes or its socket is freed. Losing the race
/// drops the op's future, and with it the half it held.
async fn until_closed<T>(
    closed: tokio_util::sync::CancellationToken,
    op: impl std::future::Future<Output = Result<T, String>>,
) -> Result<T, String> {
    asyncrt::select_biased! {
        "a freed socket wins a tie, so its op never hands back data after the close";
        _ = closed.cancelled() => Err("socket is closed".to_string()),
        result = op => result,
    }
}

/// Mozilla's roots, the same choice `ws_client` makes and for the same
/// reason: a downloaded celld must reach TLS hosts on a machine with no
/// `/etc/ssl/certs`. Test TLS servers use a root injected through the
/// gated seam below.
#[cfg(celld_internal_tests)]
fn test_root() -> &'static Mutex<Option<Vec<u8>>> {
    static ROOT: OnceLock<Mutex<Option<Vec<u8>>>> = OnceLock::new();
    ROOT.get_or_init(Default::default)
}

/// Trust one extra DER root for outbound TLS, so test servers with
/// self-signed certificates verify. No compatibility guarantee.
#[cfg(celld_internal_tests)]
#[doc(hidden)]
pub fn test_extra_tls_root(der: Vec<u8>) {
    *test_root().lock().unwrap() = Some(der);
}

// Rebuilt per handshake only under the internal-tests cfg, where the
// injected root must be visible; production caches the connector.
#[cfg(celld_internal_tests)]
fn tls_connector() -> tokio_rustls::TlsConnector {
    build_tls_connector(test_root().lock().unwrap().clone())
}

#[cfg(not(celld_internal_tests))]
fn tls_connector() -> tokio_rustls::TlsConnector {
    static CONNECTOR: OnceLock<tokio_rustls::TlsConnector> = OnceLock::new();
    CONNECTOR.get_or_init(|| build_tls_connector(None)).clone()
}

fn build_tls_connector(extra_root: Option<Vec<u8>>) -> tokio_rustls::TlsConnector {
    let mut roots = rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    if let Some(der) = extra_root {
        let _ = roots.add(rustls::pki_types::CertificateDer::from(der));
    }
    let config = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    tokio_rustls::TlsConnector::from(Arc::new(config))
}

async fn handshake(stream: Duplex, host: String) -> Result<Duplex, String> {
    let name = rustls::pki_types::ServerName::try_from(host)
        .map_err(|error| format!("invalid TLS server name: {error}"))?;
    let tls = tls_connector()
        .connect(name, stream)
        .await
        .map_err(|error| format!("TLS handshake failed: {error}"))?;
    Ok(Box::new(tls))
}

#[derive(serde::Deserialize)]
struct ConnectArgs {
    hostname: String,
    port: u16,
    secure: bool,
    #[serde(default)]
    expected_host: Option<String>,
}

pub(super) fn op_tcp_connect(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    match &actor_runtime_state(scope).egress {
        EgressPolicy::Allow => {}
        EgressPolicy::Deny => {
            return loader_throw(
                scope,
                "This worker is not permitted to access the internet via global functions.",
            );
        }
        // A Fetcher is still an authority boundary for sockets. celld's
        // service protocol has no bidirectional CONNECT tunnel, so refusing is
        // required: a direct TcpStream here would silently bypass the broker.
        EgressPolicy::Broker(_) => {
            return loader_throw(
                scope,
                "A globalOutbound Fetcher cannot broker connect() in celld.",
            );
        }
    }
    let raw = args.get(0).to_rust_string_lossy(scope);
    let request: ConnectArgs = match serde_json::from_str(&raw) {
        Ok(request) => request,
        Err(error) => return loader_throw(scope, &format!("connect(): {error}")),
    };
    // The id exists before the connection does, so the request context
    // can own the socket even if the event ends mid-connect.
    let id = next_id();
    let closed = reserve(id);
    current_context().tcp_sockets.lock().unwrap().push(id);
    let gate = egress_gate_request(&event_context(scope), celld_logic::Channel::Tcp);
    let async_id =
        asyncrt::enqueue(until_closed(closed, async move {
            await_egress_gate(gate).await?;
            // The tenant egress policy judges the resolved address before
            // the dial; open mode dials exactly as before.
            let policy = crate::egress::EgressPolicy::global();
            let stream =
                match crate::egress::policed_tcp_connect(&policy, &request.hostname, request.port)
                    .await
                {
                    Ok(stream) => stream,
                    Err(error) => {
                        let detail = match error {
                            crate::egress::DialError::Refused(refusal) => refusal.to_string(),
                            crate::egress::DialError::Resolve(error) => error,
                            crate::egress::DialError::Tcp(error) => error,
                        };
                        return Err(format!(
                            "connection to {}:{} failed: {detail}",
                            request.hostname, request.port
                        ));
                    }
                };
            let remote = stream.peer_addr().map(|a| a.to_string()).ok();
            let local = stream.local_addr().map(|a| a.to_string()).ok();
            let mut stream: Duplex = Box::new(stream);
            if request.secure {
                let host = request.expected_host.unwrap_or(request.hostname);
                stream = handshake(stream, host).await?;
            }
            attach(id, stream).await?;
            Ok::<String, String>(
                serde_json::json!({
                    "id": id,
                    "remoteAddress": remote,
                    "localAddress": local,
                })
                .to_string(),
            )
        }));
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_tcp_read(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let async_id = asyncrt::enqueue(read_once(id));
    rv.set(promise_for(scope, async_id));
}

/// One read, as `__tcp_read` runs it: the half and its close signal are
/// taken now, the read itself runs when the future is polled.
fn read_once(id: u64) -> impl std::future::Future<Output = Result<Vec<u8>, String>> {
    let socket = half_of(id, |s| s.read.clone());
    async move {
        let (half, closed) = socket.ok_or("socket is closed")?;
        until_closed(closed, async move {
            let mut guard = half.lock().await;
            let read = guard.as_mut().ok_or("socket is closed")?;
            let mut buffer = vec![0u8; 16 * 1024];
            let n = read
                .read(&mut buffer)
                .await
                .map_err(|error| format!("read failed: {error}"))?;
            buffer.truncate(n);
            Ok::<Vec<u8>, String>(buffer)
        })
        .await
    }
}

pub(super) fn op_tcp_write(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let Some(bytes) = view_bytes(args.get(1)) else {
        return loader_throw(scope, "socket write needs bytes");
    };
    let socket = half_of(id, |s| s.write.clone());
    let gate = egress_gate_request(&event_context(scope), celld_logic::Channel::Tcp);
    let async_id = asyncrt::enqueue(async move {
        await_egress_gate(gate).await?;
        let (half, closed) = socket.ok_or("socket is closed")?;
        until_closed(closed, async move {
            let mut guard = half.lock().await;
            let write = guard.as_mut().ok_or("socket is closed")?;
            write
                .write_all(&bytes)
                .await
                .map_err(|error| format!("write failed: {error}"))?;
            write
                .flush()
                .await
                .map_err(|error| format!("flush failed: {error}"))?;
            Ok::<String, String>(String::new())
        })
        .await
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_tcp_shutdown(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let socket = half_of(id, |s| s.write.clone());
    let gate = egress_gate_request(&event_context(scope), celld_logic::Channel::Tcp);
    let async_id = asyncrt::enqueue(async move {
        await_egress_gate(gate).await?;
        let (half, closed) = socket.ok_or("socket is closed")?;
        until_closed(closed, async move {
            let mut guard = half.lock().await;
            let write = guard.as_mut().ok_or("socket is closed")?;
            write
                .shutdown()
                .await
                .map_err(|error| format!("shutdown failed: {error}"))?;
            Ok::<String, String>(String::new())
        })
        .await
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_tcp_close(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    free(id);
}

#[derive(serde::Deserialize)]
struct StartTlsArgs {
    id: u64,
    host: String,
}

pub(super) fn op_tcp_starttls(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let raw = args.get(0).to_rust_string_lossy(scope);
    let request: StartTlsArgs = match serde_json::from_str(&raw) {
        Ok(request) => request,
        Err(error) => return loader_throw(scope, &format!("startTls(): {error}")),
    };
    let new_id = next_id();
    let closed = reserve(new_id);
    current_context().tcp_sockets.lock().unwrap().push(new_id);
    let gate = egress_gate_request(&event_context(scope), celld_logic::Channel::Tcp);
    let async_id = asyncrt::enqueue(until_closed(closed, async move {
        await_egress_gate(gate).await?;
        // The plaintext socket remains registered while the gate waits so the
        // event cleanup can close it. Consume it only when the TLS handshake can
        // start, and make every later operation on the old id fail.
        let taken = registry().lock().unwrap().remove(&request.id);
        let socket = taken.ok_or("socket is closed")?;
        // The old id is consumed: its pending ops end with it.
        socket.closed.cancel();
        let read = socket.read.lock().await.take().ok_or("socket is closed")?;
        let write = socket.write.lock().await.take().ok_or("socket is closed")?;
        let stream = read.unsplit(write);
        let stream = handshake(stream, request.host).await?;
        attach(new_id, stream).await?;
        Ok::<String, String>(serde_json::json!({ "id": new_id }).to_string())
    }));
    rv.set(promise_for(scope, async_id));
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    async fn connected() -> (u64, tokio::net::TcpStream) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let id = next_id();
        reserve(id);
        attach(id, Box::new(client)).await.unwrap();
        (id, server)
    }

    async fn sees_eof(server: &mut tokio::net::TcpStream) -> bool {
        let mut buffer = [0u8; 16];
        matches!(
            tokio::time::timeout(Duration::from_secs(5), server.read(&mut buffer)).await,
            Ok(Ok(0))
        )
    }

    // A cron or alarm event's ops live in the cell isolate, which outlives
    // the event. Freeing the socket must close the connection even though
    // the read op parked on the idle peer is still held there.
    #[tokio::test]
    async fn free_closes_a_socket_with_a_pending_read() {
        let (id, mut server) = connected().await;
        let pending = tokio::spawn(read_once(id));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!pending.is_finished(), "the read waits on an idle peer");
        free(id);
        let result = tokio::time::timeout(Duration::from_secs(5), pending)
            .await
            .expect("freeing the socket ends its pending read")
            .unwrap();
        assert_eq!(result, Err("socket is closed".to_string()));
        assert!(
            sees_eof(&mut server).await,
            "the peer sees the connection close"
        );
    }

    // The same without any op: nothing but the registry held the stream.
    #[tokio::test]
    async fn free_closes_an_idle_socket() {
        let (id, mut server) = connected().await;
        free(id);
        assert!(sees_eof(&mut server).await);
    }

    // A socket freed while its dial is still running must not be
    // registered afterwards under an id nobody will free again.
    #[tokio::test]
    async fn a_socket_freed_mid_connect_is_not_registered() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let id = next_id();
        reserve(id);
        free(id);
        let client = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (mut server, _) = listener.accept().await.unwrap();
        assert_eq!(
            attach(id, Box::new(client)).await,
            Err("socket is closed".to_string())
        );
        assert!(registry().lock().unwrap().get(&id).is_none());
        assert!(sees_eof(&mut server).await);
    }
}
