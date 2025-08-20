use dashmap::DashMap;
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, Semaphore};
use tokio::time::timeout;
use uuid::Uuid;

use crate::error::{NetworkError, NetworkResult};

#[derive(Debug, Clone)]
pub struct PoolConfig {
    pub max_connections_per_peer: usize,
    pub max_idle_time: Duration,
    pub connection_timeout: Duration,
    pub max_pool_size: usize,
    pub health_check_interval: Duration,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            max_connections_per_peer: 5,
            max_idle_time: Duration::from_secs(300), // 5 minutes
            connection_timeout: Duration::from_secs(5),
            max_pool_size: 1000,
            health_check_interval: Duration::from_secs(30),
        }
    }
}

#[derive(Debug)]
pub struct PooledConnection {
    pub stream: TcpStream,
    pub created_at: Instant,
    pub last_used: Instant,
    pub connection_id: String,
}

impl PooledConnection {
    pub fn new(stream: TcpStream) -> Self {
        let now = Instant::now();
        Self {
            stream,
            created_at: now,
            last_used: now,
            connection_id: Uuid::new_v4().to_string(),
        }
    }

    pub fn touch(&mut self) {
        self.last_used = Instant::now();
    }

    pub fn is_idle(&self, max_idle: Duration) -> bool {
        self.last_used.elapsed() > max_idle
    }
}

#[derive(Debug)]
pub struct ConnectionPool {
    pools: Arc<DashMap<SocketAddr, Arc<Mutex<VecDeque<PooledConnection>>>>>,
    semaphore: Arc<Semaphore>,
    config: PoolConfig,
}

impl ConnectionPool {
    pub fn new(config: PoolConfig) -> Self {
        Self {
            pools: Arc::new(DashMap::new()),
            semaphore: Arc::new(Semaphore::new(config.max_pool_size)),
            config,
        }
    }

    pub async fn get_connection(&self, addr: SocketAddr) -> NetworkResult<PooledConnection> {
        // Try to get from pool first
        if let Some(pool) = self.pools.get(&addr) {
            let mut pool_guard = pool.lock().await;
            while let Some(mut conn) = pool_guard.pop_front() {
                // Check if connection is still valid
                if !conn.is_idle(self.config.max_idle_time) {
                    conn.touch();
                    return Ok(conn);
                }
                // Connection is idle, drop it
            }
        }

        // No valid connection in pool, create new one
        self.create_new_connection(addr).await
    }

    async fn create_new_connection(&self, addr: SocketAddr) -> NetworkResult<PooledConnection> {
        // Acquire semaphore permit to limit total connections
        let _permit = self
            .semaphore
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| NetworkError::PoolExhausted)?;

        let stream = timeout(self.config.connection_timeout, TcpStream::connect(addr))
            .await
            .map_err(|_| NetworkError::Timeout)?
            .map_err(|e| NetworkError::ConnectionFailed(e.to_string()))?;

        // Configure TCP stream for optimal performance
        if let Ok(socket) = stream.peer_addr() {
            logger::debug(&format!("Created new connection to {}", socket));
        }

        // Set TCP options for better performance using std conversion
        let std_stream = stream.into_std().map_err(|e| NetworkError::Io(e))?;
        let socket = socket2::Socket::from(std_stream);
        socket.set_nodelay(true).ok();
        socket.set_keepalive(true).ok();

        let std_stream: std::net::TcpStream = socket.into();
        let stream =
            tokio::net::TcpStream::from_std(std_stream).map_err(|e| NetworkError::Io(e))?;

        Ok(PooledConnection::new(stream))
    }

    pub async fn return_connection(&self, addr: SocketAddr, conn: PooledConnection) {
        if conn.is_idle(self.config.max_idle_time) {
            return; // Don't return idle connections
        }

        let pool = self
            .pools
            .entry(addr)
            .or_insert_with(|| Arc::new(Mutex::new(VecDeque::new())))
            .clone();

        let mut pool_guard = pool.lock().await;
        if pool_guard.len() < self.config.max_connections_per_peer {
            pool_guard.push_back(conn);
        }
    }

    pub async fn cleanup_idle_connections(&self) {
        let mut addrs_to_remove = Vec::new();

        for entry in self.pools.iter() {
            let addr = *entry.key();
            let pool = entry.value().clone();
            let mut pool_guard = pool.lock().await;

            // Remove idle connections
            pool_guard.retain(|conn| !conn.is_idle(self.config.max_idle_time));

            // Mark empty pools for removal
            if pool_guard.is_empty() {
                addrs_to_remove.push(addr);
            }
        }

        // Remove empty pools
        for addr in addrs_to_remove {
            self.pools.remove(&addr);
        }
    }

    pub fn start_health_checker(&self) -> tokio::task::JoinHandle<()> {
        let pool = Arc::clone(&self.pools);
        let cleanup_interval = self.config.health_check_interval;

        tokio::spawn(async move {
            let mut interval = tokio::time::interval(cleanup_interval);
            loop {
                interval.tick().await;

                let mut addrs_to_remove = Vec::new();
                for entry in pool.iter() {
                    let addr = *entry.key();
                    let pool_mutex = entry.value().clone();
                    let mut pool_guard = pool_mutex.lock().await;

                    pool_guard.retain(|conn| !conn.is_idle(Duration::from_secs(300)));

                    if pool_guard.is_empty() {
                        addrs_to_remove.push(addr);
                    }
                }

                for addr in addrs_to_remove {
                    pool.remove(&addr);
                }
            }
        })
    }

    pub async fn get_pool_stats(&self) -> Vec<(SocketAddr, usize)> {
        let mut stats = Vec::new();
        for entry in self.pools.iter() {
            let addr = *entry.key();
            let pool = entry.value().lock().await;
            stats.push((addr, pool.len()));
        }
        stats
    }
}
