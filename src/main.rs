mod cache;
mod command;
mod policy;
#[cfg(test)]
mod tests;
mod wire;

use std::{
    collections::HashMap,
    env,
    error::Error,
    io,
    net::SocketAddr,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};

use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    signal,
    sync::mpsc,
};

use tokio_rustls::{
    rustls::{pki_types::ServerName, ClientConfig, RootCertStore},
    TlsConnector,
};

use tracing::{error, info, warn};

use cache::{Cache, CacheConfig, Ticket};
use command::{Class, Scope};

/// What we're waiting for when an upstream reply arrives, keyed by the request's id.
enum Pending {
    /// A cacheable read: on reply, maybe store it.
    Read { key: u128, ns: String, ticket: Ticket },
    /// A write: on reply, invalidate again.
    Write(Scope),
}

struct Proxy {
    upstream_host: String,
    upstream_port: u16,
    connections: AtomicU64,
    tls: TlsConnector,
    cache: Cache,
}

impl Proxy {
    fn new(host: String, port: u16, cache: Cache) -> Self {
        let mut roots = RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());

        let config = ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();

        Self {
            upstream_host: host,
            upstream_port: port,
            connections: AtomicU64::new(0),
            tls: TlsConnector::from(Arc::new(config)),
            cache,
        }
    }

    async fn handle_connection(self: Arc<Self>, client: TcpStream, address: SocketAddr) {
        let id = self.connections.fetch_add(1, Ordering::Relaxed) + 1;

        info!(id, client = %address, "New client connection");

        let upstream_address = format!("{}:{}", self.upstream_host, self.upstream_port);

        let upstream_tcp = match TcpStream::connect(&upstream_address).await {
            Ok(stream) => stream,
            Err(err) => {
                error!(id, error = %err, "Upstream TCP connection failed");
                return;
            }
        };
        let _ = upstream_tcp.set_nodelay(true);

        let server_name = match ServerName::try_from(self.upstream_host.clone()) {
            Ok(name) => name,
            Err(err) => {
                error!(id, error = %err, "Invalid TLS server name");
                return;
            }
        };

        let upstream = match self.tls.connect(server_name, upstream_tcp).await {
            Ok(stream) => stream,
            Err(err) => {
                error!(id, error = %err, "Atlas TLS handshake failed");
                return;
            }
        };

        let _ = client.set_nodelay(true);

        info!(id, upstream = %upstream_address, "Connected securely to MongoDB Atlas");

        match self.relay(client, upstream).await {
            Ok(()) => info!(id, "Connection closed"),
            Err(err) => warn!(id, error = %err, "Relay error"),
        }
    }

    /// Message-aware relay. Three concurrent jobs per connection:
    ///
    ///   client -> upstream : frame each request, classify it, serve cache hits directly
    ///   upstream -> client : frame each reply, offer cacheable ones to the cache
    ///   writer             : the single owner of the client's write half
    ///
    /// When any job ends (EOF or error) the others are dropped and both sockets close.
    async fn relay<C, U>(&self, client: C, upstream: U) -> io::Result<()>
    where
        C: AsyncRead + AsyncWrite + Unpin,
        U: AsyncRead + AsyncWrite + Unpin,
    {
        let (client_r, mut client_w) = tokio::io::split(client);
        let (upstream_r, mut upstream_w) = tokio::io::split(upstream);
        let mut client_r = BufReader::with_capacity(64 * 1024, client_r);
        let mut upstream_r = BufReader::with_capacity(64 * 1024, upstream_r);

        let (tx, mut rx) = mpsc::channel::<Vec<u8>>(256);
        let tx_from_client = tx.clone();
        let tx_from_upstream = tx;

        let pending: Mutex<HashMap<i32, Pending>> = Mutex::new(HashMap::new());
        let pending = &pending;
        let cache = &self.cache;

        let writer = async move {
            while let Some(buf) = rx.recv().await {
                client_w.write_all(&buf).await?;
                client_w.flush().await?;
            }
            Ok::<(), io::Error>(())
        };

        let client_to_upstream = async move {
            loop {
                let Some(msg) = wire::read_message(&mut client_r).await? else {
                    break;
                };
                let request_id = wire::request_id(&msg);

                if cache.enabled() {
                    match command::classify(&msg, cache.config()) {
                        Class::Passthrough => {}
                        Class::Read { key, ns } => {
                            if let Some(hit) = cache.lookup(key, &ns) {
                                // Answer from memory: re-address the stored reply to this request.
                                let mut reply = hit.as_ref().clone();
                                wire::set_response_to(&mut reply, request_id);
                                if tx_from_client.send(reply).await.is_err() {
                                    break;
                                }
                                continue;
                            }
                            let ticket = cache.begin(&ns);
                            pending
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .insert(request_id, Pending::Read { key, ns, ticket });
                        }
                        Class::Write { scope, expects_reply } => {
                            cache.write_forwarded(&scope);
                            if expects_reply {
                                pending
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .insert(request_id, Pending::Write(scope));
                            } else {
                                cache.write_completed_later(scope);
                            }
                        }
                    }
                }

                upstream_w.write_all(&msg).await?;
                upstream_w.flush().await?;
            }
            Ok::<(), io::Error>(())
        };

        let upstream_to_client = async move {
            loop {
                let Some(msg) = wire::read_message(&mut upstream_r).await? else {
                    break;
                };

                let waiting = pending
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&wire::response_to(&msg));

                match waiting {
                    Some(Pending::Read { key, ns, ticket }) => {
                        if command::response_is_cacheable(&msg) {
                            cache.complete(key, &ns, ticket, &msg);
                        }
                    }
                    Some(Pending::Write(scope)) => cache.write_completed(&scope),
                    None => {}
                }

                if tx_from_upstream.send(msg).await.is_err() {
                    break;
                }
            }
            Ok::<(), io::Error>(())
        };

        tokio::select! {
            r = client_to_upstream => r,
            r = upstream_to_client => r,
            r = writer => r,
        }
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    dotenvy::dotenv().ok();
    run()
}

#[tokio::main]
async fn run() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(env::var("RUST_LOG").unwrap_or_else(|_| "info".to_string()))
        .init();

    let listen_address =
        env::var("PROXY_LISTEN").unwrap_or_else(|_| "127.0.0.1:27018".to_string());

    let upstream_host = env::var("MONGO_UPSTREAM_HOST")?;

    let upstream_port = env::var("MONGO_UPSTREAM_PORT")
        .unwrap_or_else(|_| "27017".to_string())
        .parse::<u16>()?;

    let listener = TcpListener::bind(&listen_address).await?;

    let cache_config = CacheConfig::from_env();
    info!(
        enabled = cache_config.enabled,
        max_mb = cache_config.max_bytes / (1024 * 1024),
        max_ttl_secs = cache_config.max_ttl.as_secs(),
        excluded_dbs = ?cache_config.excluded_dbs,
        "Cache configuration"
    );
    let cache = Cache::new(cache_config);
    let _background = cache.spawn_background();

    let proxy = Arc::new(Proxy::new(
        upstream_host.clone(),
        upstream_port,
        cache.clone(),
    ));

    info!("fasDB TLS proxy started");
    info!("Listening on {}", listen_address);
    info!("Atlas upstream: {}:{}", upstream_host, upstream_port);

    loop {
        tokio::select! {
            result = listener.accept() => {
                match result {
                    Ok((client, address)) => {
                        let proxy = Arc::clone(&proxy);

                        tokio::spawn(async move {
                            proxy.handle_connection(client, address).await;
                        });
                    }
                    Err(err) => {
                        error!(error = %err, "Accept failed");
                    }
                }
            }

            _ = signal::ctrl_c() => {
                info!("Shutdown signal received");
                break;
            }
        }
    }

    cache.save_policy();
    info!("Learned policy saved");

    Ok(())
}
