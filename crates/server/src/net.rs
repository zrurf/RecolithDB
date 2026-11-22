//! TCP and TLS server runtime and session handling.

pub(crate) mod convert;
mod metadata;
mod operations;
mod session;
mod tls;

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use recolith_backend::StorageBackend;
use recolith_protocol::messages::SecurityMode;
use recolith_security::Authenticator;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::document::DocumentStore;
use crate::metrics::{ServerMetrics, SessionGuard};

/// Server version reported during the handshake.
pub const SERVER_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Time allowed for active sessions to finish during shutdown.
pub const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// TLS certificate and key paths.
#[derive(Clone, Debug)]
pub struct TlsServerConfig {
    /// PEM certificate chain.
    pub certificate_chain: PathBuf,
    /// PEM private key.
    pub private_key: PathBuf,
}

/// TCP server configuration.
#[derive(Clone, Debug)]
pub struct ServerConfig {
    /// Address the caller binds to before calling [`serve`].
    pub listen: SocketAddr,
    /// Optional shared bearer token. When absent, plaintext is limited to loopback.
    pub auth_token: Option<Vec<u8>>,
    /// Allows plaintext non-loopback sessions. Intended only for development.
    pub allow_plaintext_remote: bool,
    /// Optional TLS 1.3 listener configuration.
    pub tls: Option<TlsServerConfig>,
    /// Maximum frame payload size.
    pub max_frame_size: usize,
    /// Maximum concurrent TCP sessions. Zero means unlimited.
    pub max_connections: usize,
    /// Maximum number of subframes in a batch.
    pub max_batch_subframes: usize,
    /// Maximum batch payload size.
    pub max_batch_bytes: usize,
    /// Maximum decompressed payload size.
    pub max_decompressed_size: usize,
    /// Server compression threshold.
    pub compression_threshold: usize,
    /// Threshold in milliseconds for slow-operation logs. Zero disables logging.
    pub slow_query_threshold_ms: u64,
    /// Process-local server counters.
    pub metrics: Arc<ServerMetrics>,
    /// Optional token and role-based authenticator.
    pub auth: Option<Arc<Authenticator>>,
    /// Leader endpoint for write proxy forwarding. When set, write requests
    /// rejected by placement are forwarded to this leader transparently.
    pub leader_proxy: Option<String>,
}

impl ServerConfig {
    /// Creates a loopback-safe plaintext configuration.
    #[must_use]
    pub fn new(listen: SocketAddr) -> Self {
        Self {
            listen,
            auth_token: None,
            allow_plaintext_remote: false,
            tls: None,
            max_frame_size: 16 * 1024 * 1024,
            max_connections: 1024,
            max_batch_subframes: 64,
            max_batch_bytes: 1024 * 1024,
            max_decompressed_size: 16 * 1024 * 1024,
            compression_threshold: 512,
            slow_query_threshold_ms: 200,
            metrics: Arc::new(ServerMetrics::new()),
            auth: None,
            leader_proxy: None,
        }
    }

    /// Sets the token and role-based authenticator.
    #[must_use]
    pub fn with_auth(mut self, authenticator: Authenticator) -> Self {
        self.auth = Some(Arc::new(authenticator));
        self
    }

    /// Returns the shared metrics collector.
    #[must_use]
    pub fn metrics(&self) -> Arc<ServerMetrics> {
        Arc::clone(&self.metrics)
    }

    /// Sets the concurrent session limit. Zero means unlimited.
    #[must_use]
    pub fn with_max_connections(mut self, max_connections: usize) -> Self {
        self.max_connections = max_connections;
        self
    }

    /// Sets the shared bearer token.
    #[must_use]
    pub fn with_auth_token(mut self, token: impl Into<Vec<u8>>) -> Self {
        self.auth_token = Some(token.into());
        self
    }

    /// Enables TLS 1.3 using a PEM certificate chain and private key.
    #[must_use]
    pub fn with_tls(
        mut self,
        certificate_chain: impl Into<PathBuf>,
        private_key: impl Into<PathBuf>,
    ) -> Self {
        self.tls = Some(TlsServerConfig {
            certificate_chain: certificate_chain.into(),
            private_key: private_key.into(),
        });
        self
    }
}

/// Accepts TCP connections until the listener fails.
///
/// # Errors
///
/// Returns a listener or TLS configuration I/O error. Per-session errors are
/// contained by their tasks.
pub async fn serve<B: StorageBackend>(
    listener: TcpListener,
    config: ServerConfig,
    store: Arc<DocumentStore<B>>,
) -> io::Result<()> {
    serve_with_shutdown(listener, config, store, std::future::pending()).await
}

/// Accepts TCP connections until `shutdown` completes, then drains sessions.
///
/// Active sessions receive up to [`SHUTDOWN_DRAIN_TIMEOUT`] to finish before
/// they are aborted.
///
/// # Errors
///
/// Returns a listener or TLS configuration I/O error. Per-session errors are
/// contained by their tasks.
pub async fn serve_with_shutdown<B: StorageBackend, F>(
    listener: TcpListener,
    config: ServerConfig,
    store: Arc<DocumentStore<B>>,
    shutdown: F,
) -> io::Result<()>
where
    F: Future<Output = ()> + Send,
{
    let tls = config.tls.as_ref().map(tls::acceptor).transpose()?;
    let connection_limit =
        (config.max_connections > 0).then(|| Arc::new(Semaphore::new(config.max_connections)));
    let config = Arc::new(config);
    let mut sessions = JoinSet::new();
    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, peer) = accepted?;
                let permit = match &connection_limit {
                    Some(limit) => match Arc::clone(limit).try_acquire_owned() {
                        Ok(permit) => Some(permit),
                        Err(_) => {
                            config.metrics.connection_rejected();
                            tracing::debug!(%peer, "connection limit reached");
                            continue;
                        }
                    },
                    None => None,
                };
                let config = Arc::clone(&config);
                let store = Arc::clone(&store);
                let tls = tls.clone();
                sessions.spawn(async move {
                    let _permit = permit;
                    let metrics = Arc::clone(&config.metrics);
                    let _guard = SessionGuard::new(Arc::clone(&metrics));
                    if let Some(acceptor) = tls {
                        match acceptor.accept(stream).await {
                            Ok(stream) => {
                                if let Err(error) =
                                    session::run(stream, peer, config, store, SecurityMode::Tls13).await
                                {
                                    metrics.session_error();
                                    tracing::debug!(%peer, %error, "TLS session ended with error");
                                }
                            }
                            Err(error) => {
                                metrics.session_error();
                                tracing::debug!(%peer, %error, "TLS handshake failed");
                            }
                        }
                    } else if let Err(error) =
                        session::run(stream, peer, config, store, SecurityMode::None).await
                    {
                        metrics.session_error();
                        tracing::debug!(%peer, %error, "session ended with error");
                    }
                });
            }
            () = &mut shutdown => break,
        }
    }

    drop(listener);
    drain_sessions(&mut sessions).await;

    Ok(())
}

async fn drain_sessions(sessions: &mut JoinSet<()>) {
    if sessions.is_empty() {
        return;
    }

    let drain = tokio::time::sleep(SHUTDOWN_DRAIN_TIMEOUT);
    tokio::pin!(drain);
    loop {
        tokio::select! {
            _ = sessions.join_next() => {
                if sessions.is_empty() {
                    break;
                }
            }
            () = &mut drain => {
                sessions.abort_all();
                while sessions.join_next().await.is_some() {}
                break;
            }
        }
    }
}
