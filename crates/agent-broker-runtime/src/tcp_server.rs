use std::io::{self, BufRead, BufReader, Write};
use std::net::{IpAddr, Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use agent_broker_application::{BrokerError, BrokerErrorCode, BrokerErrorDisposition};
use agent_broker_consensus::{is_accept_resource_exhaustion, is_retryable_accept_error};
use agent_broker_protocol::{
    BrokerResponse, BrokerWireRequest, PROTOCOL_VERSION, PROTOCOL_VERSION_V2, PROTOCOL_VERSION_V3,
    RequestId, decode_wire_request_with_limit, encode_response_v2_with_limit,
    encode_response_v3_with_limit, encode_response_with_limit, request_version_hint,
};

use crate::clock::system_clock_ms;
use crate::{RuntimeError, StateOwnerHandle};

const DEFAULT_MAX_FRAME_BYTES: usize = 128 * 1024;
const MIN_FRAME_BYTES: usize = 4_096;
const MAX_FRAME_BYTES: usize = 1024 * 1024;
const DEFAULT_MAX_CONNECTIONS: usize = 256;
const MAX_CONNECTIONS: usize = 4_096;
const DEFAULT_CONNECTION_IO_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_CONNECTION_IO_TIMEOUT: Duration = Duration::from_mins(5);
const ACCEPT_POLL_INTERVAL: Duration = Duration::from_millis(10);

/// TCP framing/resource policy for the Broker protocol boundary.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct BrokerServerConfig {
    pub address: SocketAddr,
    pub max_frame_bytes: usize,
    pub max_connections: usize,
    pub connection_io_timeout: Duration,
}

/// Read-only bounded Broker listener load for operations/readiness composition.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct BrokerServerLoad {
    pub serving: bool,
    pub active_connections: usize,
    pub max_connections: usize,
}

/// Cloneable observer for Broker TCP listener lifecycle and connection pressure.
#[derive(Debug, Clone)]
pub struct BrokerServerObserver {
    serving: Arc<AtomicBool>,
    active_connections: Arc<AtomicUsize>,
    max_connections: usize,
}

impl BrokerServerObserver {
    /// Read the current listener lifecycle and bounded connection load without queueing work.
    #[must_use]
    pub fn load(&self) -> BrokerServerLoad {
        BrokerServerLoad {
            serving: self.serving.load(Ordering::Acquire),
            active_connections: self.active_connections.load(Ordering::Acquire),
            max_connections: self.max_connections,
        }
    }
}

/// Exposure policy shared by the Broker and operations listeners.
#[derive(Debug, Copy, Clone, Default, Eq, PartialEq)]
pub enum BrokerBindPolicy {
    /// Require a loopback listener address.
    #[default]
    LocalOnly,
    /// Permit the configured listener address after resource validation.
    ContainerBridge,
}

impl Default for BrokerServerConfig {
    fn default() -> Self {
        Self {
            address: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8_811),
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            connection_io_timeout: DEFAULT_CONNECTION_IO_TIMEOUT,
        }
    }
}

impl BrokerServerConfig {
    /// Validate bounded resources and listener exposure.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::InvalidConfiguration`] when a non-local address is used without an
    /// explicit bridge policy or when configured resource bounds are invalid.
    pub fn validate_with_policy(self, bind_policy: BrokerBindPolicy) -> Result<Self, RuntimeError> {
        if bind_policy == BrokerBindPolicy::LocalOnly && !self.address.ip().is_loopback() {
            return Err(RuntimeError::InvalidConfiguration(
                "Broker server address must be loopback-only",
            ));
        }
        if !(MIN_FRAME_BYTES..=MAX_FRAME_BYTES).contains(&self.max_frame_bytes) {
            return Err(RuntimeError::InvalidConfiguration(
                "max_frame_bytes must be between 4096 and 1048576",
            ));
        }
        if !(1..=MAX_CONNECTIONS).contains(&self.max_connections) {
            return Err(RuntimeError::InvalidConfiguration(
                "max_connections must be between 1 and 4096",
            ));
        }
        if self.connection_io_timeout.is_zero()
            || self.connection_io_timeout > MAX_CONNECTION_IO_TIMEOUT
        {
            return Err(RuntimeError::InvalidConfiguration(
                "connection_io_timeout must be between 1ns and 300s",
            ));
        }
        Ok(self)
    }
}

/// Bound TCP server that delegates all state mutation to one state-owner thread.
pub struct TcpBrokerServer {
    listener: TcpListener,
    config: BrokerServerConfig,
    state_owner: StateOwnerHandle,
    fallback_request_id: RequestId,
    observer: BrokerServerObserver,
}

impl TcpBrokerServer {
    /// Bind the loopback listener and switch it to stop-aware nonblocking accept polling.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError`] for invalid configuration, bind failure, or listener setup failure.
    pub fn bind(
        config: BrokerServerConfig,
        state_owner: StateOwnerHandle,
    ) -> Result<Self, RuntimeError> {
        Self::bind_with_policy(config, state_owner, BrokerBindPolicy::LocalOnly)
    }

    /// Bind the listener using an explicit exposure policy.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError`] for invalid configuration, bind failure, or listener setup failure.
    pub fn bind_with_policy(
        config: BrokerServerConfig,
        state_owner: StateOwnerHandle,
        bind_policy: BrokerBindPolicy,
    ) -> Result<Self, RuntimeError> {
        let config = config.validate_with_policy(bind_policy)?;
        let listener = TcpListener::bind(config.address)
            .map_err(|error| RuntimeError::io("Broker TCP bind failed", error))?;
        listener
            .set_nonblocking(true)
            .map_err(|error| RuntimeError::io("Broker TCP nonblocking setup failed", error))?;
        let fallback_request_id = RequestId::new("unknown").map_err(|_| {
            RuntimeError::InvalidConfiguration("internal fallback request_id is invalid")
        })?;
        let observer = BrokerServerObserver {
            serving: Arc::new(AtomicBool::new(false)),
            active_connections: Arc::new(AtomicUsize::new(0)),
            max_connections: config.max_connections,
        };
        Ok(Self {
            listener,
            config,
            state_owner,
            fallback_request_id,
            observer,
        })
    }

    /// Return the actual bound address, including an ephemeral port selected from port zero.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError`] when the listener address cannot be queried.
    pub fn local_addr(&self) -> Result<SocketAddr, RuntimeError> {
        self.listener
            .local_addr()
            .map_err(|error| RuntimeError::io("Broker TCP local address read failed", error))
    }

    /// Create a cloneable read-only observer for runtime operations/readiness composition.
    #[must_use]
    pub fn observer(&self) -> BrokerServerObserver {
        self.observer.clone()
    }

    /// Serve connections until the supplied stop flag becomes true, then close them and wait up to
    /// `connection_io_timeout` for their threads.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError`] when accept or connection-thread creation fails.
    pub fn serve_until(&self, stop: &AtomicBool) -> Result<(), RuntimeError> {
        self.observer.serving.store(true, Ordering::Release);
        let _serving_guard = ServingGuard(&self.observer.serving);
        let state_owner = self.state_owner.clone();
        let fallback_request_id = self.fallback_request_id.clone();
        let config = self.config;
        serve_connections(
            &self.listener,
            stop,
            &self.observer.active_connections,
            config.max_connections,
            config.connection_io_timeout,
            "agent-broker-connection",
            move |stream| handle_connection(stream, &state_owner, &fallback_request_id, config),
        )
        .map_err(|error| RuntimeError::io("Broker TCP serving failed", error))
    }
}

/// The socket of a connection that is still being served, and its thread.
type Connection = (Weak<TcpStream>, JoinHandle<()>);

/// Accept connections until `stop` is set, running each on its own thread and closing any beyond
/// `max_connections`. Before returning, close the open ones and wait up to `join_timeout` for their
/// threads.
pub(crate) fn serve_connections(
    listener: &TcpListener,
    stop: &AtomicBool,
    active: &Arc<AtomicUsize>,
    max_connections: usize,
    join_timeout: Duration,
    thread_name: &'static str,
    handle: impl Fn(&TcpStream) -> Result<(), RuntimeError> + Clone + Send + 'static,
) -> io::Result<()> {
    let mut connections = Vec::new();
    let result = accept_connections(
        listener,
        stop,
        active,
        max_connections,
        thread_name,
        &handle,
        &mut connections,
    );
    for (stream, _thread) in &connections {
        if let Some(stream) = stream.upgrade() {
            let _shutdown_result = stream.shutdown(Shutdown::Both);
        }
    }
    let deadline = Instant::now() + join_timeout;
    for (_stream, thread) in connections {
        if let Err(error) = join_until(thread, deadline) {
            eprintln!("agentbrokerd {thread_name} shutdown failed: {error}");
        }
    }
    result
}

/// Join a stopping thread, abandoning it to process exit at `deadline`.
///
/// # Errors
///
/// Returns [`RuntimeError`] when the thread panicked or was still running at the deadline.
pub fn join_until<T>(thread: JoinHandle<T>, deadline: Instant) -> Result<T, RuntimeError> {
    while !thread.is_finished() {
        if Instant::now() >= deadline {
            return Err(RuntimeError::io(
                "Broker thread join failed",
                io::Error::new(io::ErrorKind::TimedOut, "still running at the deadline"),
            ));
        }
        thread::sleep(ACCEPT_POLL_INTERVAL);
    }
    thread
        .join()
        .map_err(|_| RuntimeError::io("Broker thread join failed", io::Error::other("panicked")))
}

fn accept_connections(
    listener: &TcpListener,
    stop: &AtomicBool,
    active: &Arc<AtomicUsize>,
    max_connections: usize,
    thread_name: &'static str,
    handle: &(impl Fn(&TcpStream) -> Result<(), RuntimeError> + Clone + Send + 'static),
    connections: &mut Vec<Connection>,
) -> io::Result<()> {
    let mut exhausted = false;
    while !stop.load(Ordering::Acquire) {
        match listener.accept() {
            Ok((stream, _peer)) => {
                exhausted = false;
                let previous = active.fetch_add(1, Ordering::AcqRel);
                let guard = ConnectionCountGuard(Arc::clone(active));
                if previous >= max_connections {
                    continue;
                }
                connections.retain(|(_stream, thread)| !thread.is_finished());
                let stream = Arc::new(stream);
                let open_stream = Arc::downgrade(&stream);
                let handle = handle.clone();
                let thread =
                    thread::Builder::new()
                        .name(thread_name.to_owned())
                        .spawn(move || {
                            let _guard = guard;
                            if let Err(error) = handle(&stream) {
                                eprintln!("agentbrokerd {thread_name} failed: {error}");
                            }
                        })?;
                connections.push((open_stream, thread));
            }
            Err(error) if is_retryable_accept_error(&error) => {
                if !exhausted && is_accept_resource_exhaustion(&error) {
                    exhausted = true;
                    eprintln!(
                        "agentbrokerd {thread_name} accept is out of resources, retrying: {error}"
                    );
                }
                thread::sleep(ACCEPT_POLL_INTERVAL);
            }
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

struct ServingGuard<'a>(&'a AtomicBool);

impl Drop for ServingGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

struct ConnectionCountGuard(Arc<AtomicUsize>);

impl Drop for ConnectionCountGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

pub(crate) enum FrameRead {
    Eof,
    Frame(Vec<u8>),
    TooLarge,
}

fn handle_connection(
    stream: &TcpStream,
    state_owner: &StateOwnerHandle,
    fallback_request_id: &RequestId,
    config: BrokerServerConfig,
) -> Result<(), RuntimeError> {
    let max_frame_bytes = config.max_frame_bytes;
    configure_connection(stream, config.connection_io_timeout)?;
    let mut reader = BufReader::new(stream);
    loop {
        let invalid_request = |message: String| {
            BrokerResponse::error(
                fallback_request_id.clone(),
                BrokerError::new(BrokerErrorCode::InvalidRequest, message),
            )
        };
        let frame = match read_request_frame(&mut reader, max_frame_bytes)? {
            FrameRead::Eof => return Ok(()),
            FrameRead::TooLarge => {
                let response =
                    invalid_request("Request frame exceeds the configured byte limit.".to_owned());
                let encoded = encode_for_version(PROTOCOL_VERSION, &response, max_frame_bytes)?;
                return write_frame(reader.get_mut(), &encoded);
            }
            FrameRead::Frame(frame) => frame,
        };
        let (version, response) = match decode_wire_request_with_limit(&frame, max_frame_bytes) {
            Ok(request) => (request.protocol_version(), respond(state_owner, request)),
            Err(error) => (
                request_version_hint(&frame).unwrap_or(PROTOCOL_VERSION),
                invalid_request(error.to_string()),
            ),
        };
        let encoded = encode_for_version(version, &response, max_frame_bytes)?;
        write_frame(reader.get_mut(), &encoded)?;
    }
}

fn respond(state_owner: &StateOwnerHandle, request: BrokerWireRequest) -> BrokerResponse {
    let request_id = request.request_id().clone();
    let error = match system_clock_ms()
        .and_then(|observed_at_ms| state_owner.dispatch_wire(request, observed_at_ms))
    {
        Ok(response) => return response,
        Err(RuntimeError::StateOwnerSaturated) => BrokerError::new(
            BrokerErrorCode::CapacityExceeded,
            "Broker request queue is saturated.",
        )
        .with_disposition(BrokerErrorDisposition::Rejected),
        Err(_) => BrokerError::new(
            BrokerErrorCode::InternalError,
            "Broker request failed unexpectedly.",
        ),
    };
    BrokerResponse::error(request_id, error)
}

/// Encode in the request's protocol version; an unknown version is answered in v1.
fn encode_for_version(
    version: u32,
    response: &BrokerResponse,
    max_frame_bytes: usize,
) -> Result<Vec<u8>, RuntimeError> {
    match version {
        PROTOCOL_VERSION_V2 => encode_response_v2_with_limit(response, max_frame_bytes),
        PROTOCOL_VERSION_V3 => encode_response_v3_with_limit(response, max_frame_bytes),
        _ => encode_response_with_limit(response, max_frame_bytes),
    }
    .map_err(RuntimeError::from)
}

pub(crate) fn configure_connection(
    stream: &TcpStream,
    connection_io_timeout: Duration,
) -> Result<(), RuntimeError> {
    stream
        .set_nonblocking(false)
        .map_err(|error| RuntimeError::io("Broker connection blocking-mode setup failed", error))?;
    stream
        .set_nodelay(true)
        .map_err(|error| RuntimeError::io("Broker TCP_NODELAY setup failed", error))?;
    stream
        .set_read_timeout(Some(connection_io_timeout))
        .map_err(|error| RuntimeError::io("Broker connection read-timeout setup failed", error))?;
    stream
        .set_write_timeout(Some(connection_io_timeout))
        .map_err(|error| RuntimeError::io("Broker connection write-timeout setup failed", error))?;
    Ok(())
}

pub(crate) fn read_request_frame(
    reader: &mut impl BufRead,
    max_frame_bytes: usize,
) -> Result<FrameRead, RuntimeError> {
    let mut frame = Vec::new();
    loop {
        let available = reader
            .fill_buf()
            .map_err(|error| RuntimeError::io("Broker request read failed", error))?;
        if available.is_empty() {
            return Ok(FrameRead::Eof);
        }
        let newline = available.iter().position(|byte| *byte == b'\n');
        let consumed = newline.map_or(available.len(), |position| position + 1);
        if frame.len().saturating_add(consumed) > max_frame_bytes {
            return Ok(FrameRead::TooLarge);
        }
        frame.extend_from_slice(&available[..consumed]);
        reader.consume(consumed);
        if newline.is_some() {
            return Ok(FrameRead::Frame(frame));
        }
    }
}

pub(crate) fn write_frame(stream: &mut impl Write, frame: &[u8]) -> Result<(), RuntimeError> {
    stream
        .write_all(frame)
        .map_err(|error| RuntimeError::io("Broker response write failed", error))?;
    stream
        .flush()
        .map_err(|error| RuntimeError::io("Broker response flush failed", error))
}

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, mpsc};
    use std::thread;
    use std::time::{Duration, Instant};

    use super::{BufReader, configure_connection, read_request_frame, serve_connections};

    #[test]
    fn stopping_closes_idle_connections_and_abandons_a_stuck_one()
    -> Result<(), Box<dyn std::error::Error>> {
        const JOIN_TIMEOUT: Duration = Duration::from_millis(200);
        let listener = TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        let address = listener.local_addr()?;
        let stop = Arc::new(AtomicBool::new(false));
        let active = Arc::new(AtomicUsize::new(0));
        let (entered_sender, entered) = mpsc::channel();
        let (release, blocked) = mpsc::channel::<()>();
        let blocked = Arc::new(Mutex::new(blocked));
        let server = {
            let (stop, active) = (Arc::clone(&stop), Arc::clone(&active));
            thread::spawn(move || {
                serve_connections(
                    &listener,
                    &stop,
                    &active,
                    2,
                    JOIN_TIMEOUT,
                    "test-connection",
                    move |mut stream| {
                        configure_connection(stream, Duration::from_mins(5))?;
                        let mut kind = [0];
                        let _ = stream.read(&mut kind);
                        let _ = entered_sender.send(());
                        if kind == *b"s" {
                            let _ = blocked.lock().map(|blocked| blocked.recv());
                        } else {
                            let _ = stream.read(&mut kind);
                        }
                        Ok(())
                    },
                )
            })
        };
        let mut clients = Vec::new();
        for kind in [b"s", b"i"] {
            let mut client = TcpStream::connect(address)?;
            std::io::Write::write_all(&mut client, kind)?;
            entered.recv_timeout(Duration::from_secs(10))?;
            clients.push(client);
        }

        let stopped_at = Instant::now();
        stop.store(true, Ordering::Release);
        server.join().map_err(|_| "server thread panicked")??;

        assert!(stopped_at.elapsed() >= JOIN_TIMEOUT);
        assert_eq!(active.load(Ordering::Acquire), 1);
        release.send(())?;
        Ok(())
    }

    #[test]
    fn idle_connection_read_is_bounded_by_configured_timeout()
    -> Result<(), Box<dyn std::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let client = TcpStream::connect(listener.local_addr()?)?;
        let (server, _peer) = listener.accept()?;
        let timeout = Duration::from_millis(50);
        configure_connection(&server, timeout)?;
        assert_eq!(server.read_timeout()?, Some(timeout));
        assert_eq!(server.write_timeout()?, Some(timeout));

        let mut reader = BufReader::new(server);
        let result = read_request_frame(&mut reader, 4_096);
        assert!(result.is_err());
        drop(client);
        Ok(())
    }
}
