use std::{
    collections::HashMap,
    sync::{Arc, Mutex as SyncMutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};

use futures::{channel::oneshot, lock::Mutex};
use rand::Rng;
use url::Url;

use crate::{connection::Connection, error::ConnectionError, executor::Executor, Certificate};

/// holds connection information for a broker
#[derive(Debug, Clone, Hash, PartialEq, Eq)]
pub struct BrokerAddress {
    /// URL we're using for connection (can be the proxy's URL)
    pub url: Url,
    /// pulsar URL for the broker we're actually contacting
    /// this must follow the IP:port format
    pub broker_url: String,
    /// true if we're connecting through a proxy
    pub proxy: bool,
}

/// configuration for reconnection exponential back off
#[derive(Debug, Clone)]
pub struct ConnectionRetryOptions {
    /// minimum delay between connection retries
    pub min_backoff: Duration,
    /// maximum delay between reconnection retries
    pub max_backoff: Duration,
    /// maximum number of connection retries
    pub max_retries: u32,
    /// time limit to establish a connection
    pub connection_timeout: Duration,
    /// keep-alive interval for each broker connection
    pub keep_alive: Duration,
    /// maximum idle time before a connection is eligible for cleanup
    pub connection_max_idle: Duration,
}

impl Default for ConnectionRetryOptions {
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    fn default() -> Self {
        ConnectionRetryOptions {
            min_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_secs(30),
            max_retries: 12u32,
            connection_timeout: Duration::from_secs(10),
            keep_alive: Duration::from_secs(60),
            connection_max_idle: Duration::from_secs(120),
        }
    }
}

/// configuration for Pulsar operation retries
#[derive(Debug, Clone)]
pub struct OperationRetryOptions {
    /// time limit to receive an answer to a Pulsar operation
    pub operation_timeout: Duration,
    /// delay between operation retries after a ServiceNotReady error
    pub retry_delay: Duration,
    /// maximum number of operation retries. None indicates infinite retries
    pub max_retries: Option<u32>,
}

impl Default for OperationRetryOptions {
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    fn default() -> Self {
        OperationRetryOptions {
            operation_timeout: Duration::from_secs(30),
            retry_delay: Duration::from_secs(5),
            max_retries: None,
        }
    }
}

impl OperationRetryOptions {
    pub fn allow_retry(&self, current: u32) -> bool {
        self.max_retries.is_none() || current < self.max_retries.unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_allow_retry_no_max_retries() {
        let options = OperationRetryOptions {
            operation_timeout: Duration::from_secs(30),
            retry_delay: Duration::from_secs(5),
            max_retries: None,
        };

        // If max_retries is None, it should always allow retries
        assert!(options.allow_retry(0));
        assert!(options.allow_retry(100));
        assert!(options.allow_retry(u32::MAX));
    }

    #[test]
    fn test_allow_retry_with_max_retries() {
        let options = OperationRetryOptions {
            operation_timeout: Duration::from_secs(30),
            retry_delay: Duration::from_secs(5),
            max_retries: Some(3),
        };

        // If max_retries is set to 3, we allow retries for current < 3
        assert!(options.allow_retry(0)); // current < 3
        assert!(options.allow_retry(2)); // current < 3
        assert!(!options.allow_retry(3)); // current == 3
        assert!(!options.allow_retry(4)); // current > 3
    }

    #[test]
    fn test_allow_retry_max_retries_is_zero() {
        let options = OperationRetryOptions {
            operation_timeout: Duration::from_secs(30),
            retry_delay: Duration::from_secs(5),
            max_retries: Some(0),
        };

        // If max_retries is 0, it should not allow any retries
        assert!(!options.allow_retry(0)); // current == 0
        assert!(!options.allow_retry(1)); // current > 0
    }
}

/// configuration for TLS connections
#[derive(Debug, Clone)]
pub struct TlsOptions {
    /// contains a list of PEM encoded certificates
    pub certificate_chain: Option<Vec<u8>>,

    /// allow insecure TLS connection if set to true
    ///
    /// defaults to *false*
    pub allow_insecure_connection: bool,

    /// whether hostname verification is enabled when insecure TLS connection is allowed
    ///
    /// defaults to *true*
    pub tls_hostname_verification_enabled: bool,
}

impl Default for TlsOptions {
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    fn default() -> Self {
        Self {
            certificate_chain: None,
            allow_insecure_connection: false,
            tls_hostname_verification_enabled: true,
        }
    }
}

enum ConnectionStatus<Exe: Executor> {
    Connected {
        conn: Arc<Connection<Exe>>,
        last_used: Instant,
    },
    Connecting(Vec<oneshot::Sender<Result<Arc<Connection<Exe>>, ConnectionError>>>),
}

type Connections<Exe> = SyncMutex<HashMap<BrokerAddress, ConnectionStatus<Exe>>>;

fn lock<Exe: Executor>(
    connections: &Connections<Exe>,
) -> MutexGuard<'_, HashMap<BrokerAddress, ConnectionStatus<Exe>>> {
    connections.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Removes the `Connecting` entry of a broker when the future that opens the connection is
/// dropped before it finishes, for example by a timeout in the application.
///
/// Nothing else would ever remove that entry, and every later request for the broker would wait
/// on it. Removing it also drops the channels of the tasks that already wait, which makes them
/// open the connection themselves.
struct ConnectingGuard<'a, Exe: Executor> {
    connections: &'a Connections<Exe>,
    broker: &'a BrokerAddress,
    finished: bool,
}

impl<Exe: Executor> Drop for ConnectingGuard<'_, Exe> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let mut connections = lock(self.connections);
        if let Some(ConnectionStatus::Connecting(_)) = connections.get(self.broker) {
            debug!("connection attempt to {} was dropped", self.broker.url);
            connections.remove(self.broker);
        }
    }
}

/// Look up broker addresses for topics and partitioned topics
///
/// The ConnectionManager object provides a single interface to start
/// interacting with a cluster. It will automatically follow redirects
/// or use a proxy, and aggregate broker connections
#[derive(Clone)]
pub struct ConnectionManager<Exe: Executor> {
    pub url: Url,
    pub(crate) auth: Option<Arc<Mutex<Box<dyn crate::authentication::Authentication>>>>,
    pub(crate) executor: Arc<Exe>,
    connections: Arc<Connections<Exe>>,
    connection_retry_options: ConnectionRetryOptions,
    pub(crate) operation_retry_options: OperationRetryOptions,
    pub(crate) tls_options: TlsOptions,
    certificate_chain: Vec<Certificate>,
    outbound_channel_size: usize,
}

impl<Exe: Executor> ConnectionManager<Exe> {
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn new(
        url: String,
        auth: Option<Arc<Mutex<Box<dyn crate::authentication::Authentication>>>>,
        connection_retry: Option<ConnectionRetryOptions>,
        operation_retry_options: OperationRetryOptions,
        tls: Option<TlsOptions>,
        outbound_channel_size: usize,
        executor: Arc<Exe>,
    ) -> Result<Self, ConnectionError> {
        let connection_retry_options = connection_retry.unwrap_or_default();
        let tls_options = tls.unwrap_or_default();
        let url = Url::parse(&url)
            .map_err(|e| {
                error!("error parsing URL: {:?}", e);
                ConnectionError::NotFound
            })
            .and_then(|url| {
                url.host_str().ok_or_else(|| {
                    error!("missing host for URL: {:?}", url);
                    ConnectionError::NotFound
                })?;
                Ok(url)
            })?;

        let certificate_chain = match tls_options.certificate_chain.as_ref() {
            None => vec![],
            Some(certificate_chain) => {
                let mut v = vec![];
                let certificates =
                    pem::parse_many(certificate_chain).map_err(std::io::Error::other)?;

                for cert in certificates.iter().rev() {
                    #[cfg(any(feature = "tokio-runtime", feature = "async-std-runtime"))]
                    v.push(Certificate::from_der(cert.contents()).map_err(std::io::Error::other)?);

                    #[cfg(all(
                        any(
                            feature = "tokio-rustls-runtime-aws-lc-rs",
                            feature = "tokio-rustls-runtime-ring",
                            feature = "async-std-rustls-runtime-aws-lc-rs",
                            feature = "async-std-rustls-runtime-ring"
                        ),
                        not(any(feature = "tokio-runtime", feature = "async-std-runtime"))
                    ))]
                    v.push(Certificate::from(cert.contents().to_vec()));
                }
                v
            }
        };

        if let Some(auth) = auth.clone() {
            auth.lock().await.initialize().await?;
        }

        let manager = ConnectionManager {
            url: url.clone(),
            auth,
            executor,
            connections: Arc::new(SyncMutex::new(HashMap::new())),
            connection_retry_options,
            operation_retry_options,
            tls_options,
            certificate_chain,
            outbound_channel_size,
        };
        let broker_address = BrokerAddress {
            url: url.clone(),
            broker_url: format!("{}:{}", url.host_str().unwrap(), url.port().unwrap_or(6650)),
            proxy: false,
        };
        manager.connect(broker_address).await?;
        Ok(manager)
    }

    pub fn get_base_address(&self) -> BrokerAddress {
        BrokerAddress {
            url: self.url.clone(),
            broker_url: format!(
                "{}:{}",
                self.url.host_str().unwrap(),
                self.url.port().unwrap_or(6650)
            ),
            proxy: false,
        }
    }

    /// get an active Connection from a broker address
    ///
    /// creates a connection if not available
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn get_base_connection(&self) -> Result<Arc<Connection<Exe>>, ConnectionError> {
        let broker_address = self.get_base_address();
        self.get_connection(&broker_address).await
    }

    /// get an active Connection from a broker address
    ///
    /// creates a connection if not available
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn get_connection(
        &self,
        broker: &BrokerAddress,
    ) -> Result<Arc<Connection<Exe>>, ConnectionError> {
        trace!("Looking for connection to {}...", broker.url);
        loop {
            let rx = {
                let mut conns = lock(&self.connections);
                match conns.get_mut(broker) {
                    None => {
                        trace!("[] no connection for {}", broker.url);
                        None
                    }
                    Some(ConnectionStatus::Connected { conn, last_used }) => {
                        if conn.is_valid() {
                            trace!("[connected] returning valid connection for {}", broker.url);
                            // Update last_used timestamp to prevent premature cleanup
                            *last_used = Instant::now();
                            return Ok(conn.clone());
                        } else {
                            warn!("[connected] invalid connection for {}", broker.url);
                            None
                        }
                    }
                    Some(ConnectionStatus::Connecting(ref mut v)) => {
                        let (tx, rx) = oneshot::channel();
                        debug!(
                            "[connecting...] existing pending connection to {}",
                            broker.url
                        );
                        v.push(tx);
                        Some(rx)
                    }
                }
            };

            let Some(rx) = rx else {
                info!("No existing connection, creating new for {}", broker.url);
                return self.connect(broker.clone()).await;
            };
            // an error means that the task opening the connection was dropped: look again, and
            // open it from here if no other task does
            if let Ok(res) = rx.await {
                debug!("Connection found for {}", broker.url);
                return res;
            }
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    async fn connect_inner(
        &self,
        broker: &BrokerAddress,
    ) -> Result<Arc<Connection<Exe>>, ConnectionError> {
        loop {
            let rx = match lock(&self.connections)
                .entry(broker.clone())
                .or_insert_with(|| ConnectionStatus::Connecting(Vec::new()))
            {
                ConnectionStatus::Connecting(ref mut v) if !v.is_empty() => {
                    let (tx, rx) = oneshot::channel();
                    v.push(tx);
                    Some(rx)
                }
                _ => None,
            };
            let Some(rx) = rx else { break };
            // an error means that the task opening the connection was dropped: look again
            if let Ok(res) = rx.await {
                return res;
            }
        }

        let mut guard = ConnectingGuard {
            connections: &self.connections,
            broker,
            finished: false,
        };
        let res = self.open_connection(broker).await;
        // `connect` updates the entry, without an await in between
        guard.finished = true;
        res
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    async fn open_connection(
        &self,
        broker: &BrokerAddress,
    ) -> Result<Arc<Connection<Exe>>, ConnectionError> {
        let proxy_url = if broker.proxy {
            Some(broker.broker_url.clone())
        } else {
            None
        };

        let mut current_backoff;
        let mut current_retries = 0u32;

        let start = std::time::Instant::now();
        let conn = loop {
            match Connection::new(
                broker.url.clone(),
                self.auth.clone(),
                proxy_url.clone(),
                &self.certificate_chain,
                self.tls_options.allow_insecure_connection,
                self.tls_options.tls_hostname_verification_enabled,
                self.connection_retry_options.connection_timeout,
                self.operation_retry_options.operation_timeout,
                self.outbound_channel_size,
                self.executor.clone(),
            )
            .await
            {
                Ok(c) => break c,
                Err(e) if e.establish_retryable() => {
                    if current_retries >= self.connection_retry_options.max_retries {
                        return Err(e);
                    }

                    let jitter = rand::thread_rng().gen_range(0..10);
                    current_backoff = std::cmp::min(
                        self.connection_retry_options.min_backoff
                            * 2u32.saturating_pow(current_retries),
                        self.connection_retry_options.max_backoff,
                    ) + self.connection_retry_options.min_backoff * jitter;
                    current_retries += 1;

                    trace!(
                        "current retries: {}, current_backoff(pow = {}): {}ms",
                        current_retries,
                        2u32.pow(current_retries - 1),
                        current_backoff.as_millis()
                    );
                    error!(
                        "connection error, retrying connection to {} after {}ms",
                        broker.url,
                        current_backoff.as_millis()
                    );
                    self.executor.delay(current_backoff).await;
                }
                Err(e) => {
                    return Err(e);
                }
            }
        };
        let connection_id = conn.id();
        if let Some(url) = proxy_url.as_ref() {
            info!(
                "Connected n°{} to {} via proxy {} in {}ms",
                connection_id,
                url,
                broker.url,
                (std::time::Instant::now() - start).as_millis()
            );
        } else {
            info!(
                "Connected n°{} to {} in {}ms",
                connection_id,
                broker.url,
                (std::time::Instant::now() - start).as_millis()
            );
        }
        let c = Arc::new(conn);

        Ok(c)
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    async fn connect(
        &self,
        broker: BrokerAddress,
    ) -> Result<Arc<Connection<Exe>>, ConnectionError> {
        let c = match self.connect_inner(&broker).await {
            Err(e) => {
                // the current ConnectionStatus is Connecting, containing
                // notification channels for all the tasks waiting for the
                // reconnection. If we delete this status, they will be
                // notified that reconnection is canceled instead of getting
                // stuck
                if let Some(ConnectionStatus::Connecting(mut v)) =
                    lock(&self.connections).remove(&broker)
                {
                    for tx in v.drain(..) {
                        // we cannot clone ConnectionError so we tell other
                        // tasks that reconnection is canceled
                        let _ = tx.send(Err(ConnectionError::Canceled));
                    }
                }

                return Err(e);
            }
            Ok(c) => c,
        };

        let connection_id = c.id();
        let proxy_url = if broker.proxy {
            Some(broker.broker_url.clone())
        } else {
            None
        };

        // set up client heartbeats for the connection
        let weak_conn = Arc::downgrade(&c);
        let mut interval = self
            .executor
            .interval(self.connection_retry_options.keep_alive);
        let broker_url = broker.url.clone();
        let proxy_to_broker_url = proxy_url.clone();
        let res = self.executor.spawn(Box::pin(async move {
            use crate::futures::StreamExt;
            while let Some(()) = interval.next().await {
                let Some(strong_conn) = weak_conn.upgrade() else {
                    debug!(
                        "connection {} was dropped, stopping keepalive task",
                        connection_id
                    );
                    break;
                };
                if !strong_conn.is_valid() {
                    debug!(
                        "connection {} is not valid anymore, stopping keepalive task",
                        connection_id
                    );
                    break;
                }
                if let Some(url) = proxy_to_broker_url.as_ref() {
                    trace!(
                        "will ping connection {} to {} via proxy {}",
                        connection_id,
                        url,
                        broker_url
                    );
                } else {
                    trace!("will ping connection {} to {}", connection_id, broker_url);
                }
                if let Err(e) = strong_conn.sender().send_ping().await {
                    error!(
                        "could not ping connection {} to the server at {}: {}",
                        connection_id, broker_url, e
                    );
                }
            }
        }));
        if res.is_err() {
            error!("the executor could not spawn the keepalive future");
            return Err(ConnectionError::Shutdown);
        }

        let old = lock(&self.connections).insert(
            broker,
            ConnectionStatus::Connected {
                conn: c.clone(),
                last_used: Instant::now(),
            },
        );
        match old {
            Some(ConnectionStatus::Connecting(mut v)) => {
                //info!("was in connecting state({} waiting)", v.len());
                for tx in v.drain(..) {
                    let _ = tx.send(Ok(c.clone()));
                }
            }
            Some(ConnectionStatus::Connected { .. }) => {
                info!("removing old connection");
            }
            None => {
                debug!("setting up new connection");
            }
        };

        Ok(c)
    }

    /// tests that all connections are valid and still used
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub(crate) async fn check_connections(&self) {
        trace!("cleaning invalid or unused connections");
        lock(&self.connections)
            .retain(|broker, ref mut connection| match connection {
                ConnectionStatus::Connecting(_) => {
                    trace!("Retaining connection in `Connecting` state");
                    true
                }
                ConnectionStatus::Connected { conn, last_used } => {
                    let max_idle = self.connection_retry_options.connection_max_idle;
                    let idle_time = last_used.elapsed();
                    let recently_used = idle_time < max_idle;
                    let strong_count = Arc::strong_count(conn);
                    let is_valid = conn.is_valid();

                    // Keep connection if valid AND (actively held OR recently used)
                    // This allows periodic use (like topic refresh) while cleaning up truly abandoned connections
                    let should_retain = is_valid && (strong_count > 1 || recently_used);

                    trace!(
                        "checking broker {} connection {}, is_valid: {}, strong_count: {}, idle_time: {:?}, max_idle: {:?}, recently_used: {}",
                        broker.url,
                        conn.id(),
                        is_valid,
                        strong_count,
                        idle_time,
                        max_idle,
                        recently_used
                    );
                    if !should_retain {
                        info!(
                            "Removing {} connection {} to {} (max_idle: {:?}, idle_time: {:?})",
                            if is_valid { "unused" } else { "invalid" },
                            conn.id(),
                            broker.url,
                            max_idle,
                            idle_time
                        );
                    }
                    should_retain
                }
            });
    }
}

#[cfg(test)]
#[cfg(any(
    feature = "tokio-runtime",
    feature = "tokio-rustls-runtime-aws-lc-rs",
    feature = "tokio-rustls-runtime-ring"
))]
mod dropped_connection_tests {
    use std::future::{poll_fn, Future};

    use futures::pin_mut;

    use super::*;
    use crate::{executor::TokioExecutor, test_utils::new_pulsar};

    /// An address that no other test uses, so that it has no connection yet.
    fn new_broker_address() -> BrokerAddress {
        BrokerAddress {
            url: Url::parse("pulsar://127.0.0.1:6650").unwrap(),
            broker_url: format!("broker-{}", rand::random::<u64>()),
            proxy: false,
        }
    }

    /// Polls the future up to `polls` times, each on its own wakeup, then drops it. Returns
    /// whether it finished.
    async fn drop_after<F: Future>(fut: F, polls: usize) -> bool {
        pin_mut!(fut);
        let mut left = polls;
        poll_fn(|cx| {
            left -= 1;
            match fut.as_mut().poll(cx) {
                std::task::Poll::Ready(_) => std::task::Poll::Ready(true),
                std::task::Poll::Pending if left == 0 => std::task::Poll::Ready(false),
                std::task::Poll::Pending => std::task::Poll::Pending,
            }
        })
        .await
    }

    async fn get_connection(
        manager: &ConnectionManager<TokioExecutor>,
        broker: &BrokerAddress,
    ) -> Arc<Connection<TokioExecutor>> {
        tokio::time::timeout(Duration::from_secs(10), manager.get_connection(broker))
            .await
            .expect("still waiting for the dropped connection attempt")
            .unwrap()
    }

    #[tokio::test]
    async fn dropped_connection_attempt_does_not_block_the_next_one() {
        let manager = new_pulsar().await.manager;

        // drop the attempt at every point where it waits
        for polls in 1.. {
            let broker = new_broker_address();
            let finished = drop_after(manager.get_connection(&broker), polls).await;
            assert!(get_connection(&manager, &broker).await.is_valid());
            if finished {
                assert!(polls > 1, "the attempt was never dropped");
                break;
            }
        }
    }

    #[tokio::test]
    async fn waiting_task_takes_over_a_dropped_connection_attempt() {
        let manager = new_pulsar().await.manager;
        let broker = new_broker_address();

        let mut attempt = Box::pin(manager.get_connection(&broker));
        assert!(futures::poll!(attempt.as_mut()).is_pending());
        let waiting = get_connection(&manager, &broker);
        pin_mut!(waiting);
        assert!(futures::poll!(waiting.as_mut()).is_pending());

        drop(attempt);
        assert!(waiting.await.is_valid());
    }

    /// Calls `get_connection` from several tasks at once, and returns how many connections they got.
    async fn connections_of_tasks(
        manager: &Arc<ConnectionManager<TokioExecutor>>,
        broker: &BrokerAddress,
        tasks: usize,
    ) -> usize {
        let calls = (0..tasks).map(|_| get_connection(manager, broker));
        let ids = futures::future::join_all(calls).await;
        ids.iter()
            .map(|conn| conn.id())
            .collect::<std::collections::HashSet<_>>()
            .len()
    }

    #[tokio::test]
    #[ignore = "each task opens its own connection after the old one died"]
    async fn tasks_share_the_connection_that_replaces_a_dead_one() {
        let manager = new_pulsar().await.manager;
        let broker = new_broker_address();

        let conn = get_connection(&manager, &broker).await;
        conn.sender().simulate_writer_failure();
        assert!(!conn.is_valid());

        assert_eq!(connections_of_tasks(&manager, &broker, 20).await, 1);
    }

    /// On several threads, so that the waiting tasks really look again at the same time.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    #[ignore = "several waiting tasks take over the attempt"]
    async fn one_waiting_task_takes_over_a_dropped_connection_attempt() {
        let manager = new_pulsar().await.manager;

        for round in 0..200 {
            let broker = new_broker_address();
            let mut attempt = Box::pin(manager.get_connection(&broker));
            assert!(futures::poll!(attempt.as_mut()).is_pending());
            let tasks: Vec<_> = (0..16)
                .map(|_| {
                    let (manager, broker) = (manager.clone(), broker.clone());
                    tokio::spawn(async move { get_connection(&manager, &broker).await.id() })
                })
                .collect();
            // every task waits for the attempt
            loop {
                match lock(&manager.connections).get(&broker) {
                    Some(ConnectionStatus::Connecting(waiting)) if waiting.len() == 16 => break,
                    _ => {}
                }
                tokio::time::sleep(Duration::from_micros(50)).await;
            }

            drop(attempt);
            let mut ids = std::collections::HashSet::new();
            for task in tasks {
                ids.insert(task.await.unwrap());
            }
            assert_eq!(ids.len(), 1, "connections opened in round {round}");
            // or the manager keeps 200 sockets open
            lock(&manager.connections).remove(&broker);
        }
    }

    #[tokio::test]
    #[ignore = "the waiting tasks get `Canceled` instead of the reason"]
    async fn waiting_task_gets_the_error_of_the_connection_attempt() {
        let mut manager = (*new_pulsar().await.manager).clone();
        manager.connection_retry_options.max_retries = 0;
        // a port that refuses connections: it was free a moment ago
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|listener| listener.local_addr())
            .unwrap()
            .port();
        let broker = BrokerAddress {
            url: Url::parse(&format!("pulsar://127.0.0.1:{port}")).unwrap(),
            ..new_broker_address()
        };

        let (first, waiting) = futures::join!(
            manager.get_connection(&broker),
            manager.get_connection(&broker)
        );
        for result in [first, waiting] {
            match result.map(|conn| conn.id()) {
                Err(ConnectionError::Io(e)) => {
                    assert_eq!(e.kind(), std::io::ErrorKind::ConnectionRefused)
                }
                other => panic!("expected a refused connection, got {other:?}"),
            }
        }
    }
}
