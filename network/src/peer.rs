use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::RwLock;
use tokio::time::Instant;
use uuid::Uuid;

use crate::connection_pool::{ConnectionPool, PooledConnection};
use crate::error::{NetworkError, NetworkResult};
use store::get_db_path;
use store::sqlite::peer::{create_peer, fetch_peer_by_ip, remove_blacklist};

#[derive(Debug, Clone)]
pub struct PeerStats {
    pub total_requests: u64,
    pub successful_requests: u64,
    pub failed_requests: u64,
    pub avg_response_time_ms: f64,
    pub last_seen: SystemTime,
    pub uptime_percentage: f64,
}

impl Default for PeerStats {
    fn default() -> Self {
        Self {
            total_requests: 0,
            successful_requests: 0,
            failed_requests: 0,
            avg_response_time_ms: 0.0,
            last_seen: UNIX_EPOCH,
            uptime_percentage: 100.0,
        }
    }
}

#[derive(Debug)]
pub struct AsyncPeer {
    id: String,
    addr: SocketAddr,
    nick: Arc<RwLock<String>>,
    whitelisted: AtomicBool,
    ping_time: AtomicU32,
    last_responded: Arc<RwLock<SystemTime>>,
    connected: AtomicBool,
    connection_pool: Arc<ConnectionPool>,
    stats: Arc<RwLock<PeerStats>>,
    created_at: Instant,
}

impl AsyncPeer {
    pub async fn new(
        addr: SocketAddr,
        nick: &str,
        connection_pool: Arc<ConnectionPool>,
    ) -> NetworkResult<Self> {
        let id = Uuid::new_v4().to_string();
        let addr_str = addr.to_string();

        // Create peer in database
        create_peer(
            get_db_path().as_str(),
            &id,
            &addr_str,
            nick,
            9999,
            false,
            UNIX_EPOCH,
        )
        .map_err(|e| NetworkError::Database(e))?;

        // Remove from blacklist if present
        let _ = remove_blacklist(get_db_path().as_str(), &addr_str);

        let peer = Self {
            id: id.clone(),
            addr,
            nick: Arc::new(RwLock::new(nick.to_string())),
            whitelisted: AtomicBool::new(false),
            ping_time: AtomicU32::new(9999),
            last_responded: Arc::new(RwLock::new(UNIX_EPOCH)),
            connected: AtomicBool::new(false),
            connection_pool,
            stats: Arc::new(RwLock::new(PeerStats::default())),
            created_at: Instant::now(),
        };

        // Try to fetch existing peer data from database
        if let Ok(result) = fetch_peer_by_ip(get_db_path().as_str(), &addr_str) {
            if let Ok(ping) = result.get("ping").unwrap().parse::<u32>() {
                peer.ping_time.store(ping, Ordering::Relaxed);
            }

            peer.whitelisted.store(
                result.get("whitelisted").unwrap() == "true",
                Ordering::Relaxed,
            );

            if let Ok(last_responded) = result.get("last_responded").unwrap().parse::<u64>() {
                *peer.last_responded.write().await =
                    UNIX_EPOCH + Duration::from_secs(last_responded);
            }

            let mut nick_guard = peer.nick.write().await;
            *nick_guard = result.get("nick").unwrap().to_string();
        }

        Ok(peer)
    }

    pub fn get_id(&self) -> &str {
        &self.id
    }

    pub fn get_addr(&self) -> SocketAddr {
        self.addr
    }

    pub async fn get_nick(&self) -> String {
        self.nick.read().await.clone()
    }

    pub fn get_ping_time(&self) -> u32 {
        self.ping_time.load(Ordering::Relaxed)
    }

    pub async fn get_last_responded(&self) -> SystemTime {
        *self.last_responded.read().await
    }

    pub fn is_whitelisted(&self) -> bool {
        self.whitelisted.load(Ordering::Relaxed)
    }

    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Relaxed)
    }

    pub async fn set_nick(&self, nick: &str) {
        let mut nick_guard = self.nick.write().await;
        *nick_guard = nick.to_string();
    }

    pub fn set_ping_time(&self, ping: u32) {
        self.ping_time.store(ping, Ordering::Relaxed);
    }

    pub fn set_whitelisted(&self, whitelisted: bool) {
        self.whitelisted.store(whitelisted, Ordering::Relaxed);
    }

    pub fn set_connected(&self, connected: bool) {
        self.connected.store(connected, Ordering::Relaxed);
    }

    pub async fn update_last_responded(&self) {
        let mut last_responded = self.last_responded.write().await;
        *last_responded = SystemTime::now();
    }

    pub async fn get_connection(&self) -> NetworkResult<PooledConnection> {
        self.connection_pool.get_connection(self.addr).await
    }

    pub async fn return_connection(&self, conn: PooledConnection) {
        self.connection_pool
            .return_connection(self.addr, conn)
            .await;
    }

    pub async fn update_stats<F>(&self, update_fn: F)
    where
        F: FnOnce(&mut PeerStats),
    {
        let mut stats = self.stats.write().await;
        update_fn(&mut *stats);
    }

    pub async fn get_stats(&self) -> PeerStats {
        self.stats.read().await.clone()
    }

    pub async fn health_check(&self) -> bool {
        match self.get_connection().await {
            Ok(conn) => {
                // Simple connection test - if we can get a connection, peer is healthy
                self.return_connection(conn).await;
                self.set_connected(true);
                true
            }
            Err(_) => {
                self.set_connected(false);
                false
            }
        }
    }

    pub fn uptime(&self) -> Duration {
        self.created_at.elapsed()
    }

    // Calculate peer score for load balancing
    pub async fn calculate_score(&self) -> f64 {
        let stats = self.stats.read().await;
        let ping = self.get_ping_time() as f64;
        let success_rate = if stats.total_requests > 0 {
            stats.successful_requests as f64 / stats.total_requests as f64
        } else {
            1.0
        };

        // Score formula: success_rate * uptime_percentage / (ping + 1)
        // Higher score = better peer
        success_rate * stats.uptime_percentage / (ping + 1.0)
    }
}

impl Clone for AsyncPeer {
    fn clone(&self) -> Self {
        Self {
            id: self.id.clone(),
            addr: self.addr,
            nick: Arc::clone(&self.nick),
            whitelisted: AtomicBool::new(self.whitelisted.load(Ordering::Relaxed)),
            ping_time: AtomicU32::new(self.ping_time.load(Ordering::Relaxed)),
            last_responded: Arc::clone(&self.last_responded),
            connected: AtomicBool::new(self.connected.load(Ordering::Relaxed)),
            connection_pool: Arc::clone(&self.connection_pool),
            stats: Arc::clone(&self.stats),
            created_at: self.created_at,
        }
    }
}
