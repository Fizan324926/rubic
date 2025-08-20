use logger::{debug, error};
use network::AsyncPeerSet;
use std::sync::Arc;
use std::time::Duration;
use store::{get_db_path, sqlite};

const DISCONNECT_PEER_TIMEOUT: u64 = 50 * 1000;

pub async fn handle_disconnected_peers_async(peer_set: Arc<AsyncPeerSet>) {
    loop {
        tokio::time::sleep(Duration::from_millis(DISCONNECT_PEER_TIMEOUT)).await;

        // The AsyncPeerSet automatically handles disconnected peers through its health checker
        // But we can still perform additional checks here if needed

        let peer_stats = peer_set.get_peer_stats().await;
        let mut peers_to_check = Vec::new();

        for (peer_id, stats) in peer_stats {
            // Check if peer has been failing too much
            if stats.total_requests > 10 && stats.successful_requests == 0 {
                peers_to_check.push(peer_id);
            }
        }

        for peer_id in peers_to_check {
            match sqlite::peer::fetch_peer_by_id(get_db_path().as_str(), &peer_id) {
                Ok(peer_data) => {
                    let connected = peer_data.get("connected").unwrap_or(&"0".to_string()) == "1";
                    if !connected {
                        // Remove peer that's marked as disconnected in database
                        peer_set.remove_peer(&peer_id).await;
                        debug!("Removed disconnected peer: {}", peer_id);
                    }
                }
                Err(err) => {
                    error!("Error Fetching Peer {} By Id! {}", peer_id, err);
                    // If peer doesn't exist in database, remove it
                    peer_set.remove_peer(&peer_id).await;
                }
            }
        }

        // Also trigger a manual health check
        peer_set.health_check_all_peers().await;
    }
}

// Legacy function for backward compatibility - spawns async task
pub fn handle_disconnected_peers(peer_set: Arc<AsyncPeerSet>) {
    tokio::spawn(handle_disconnected_peers_async(peer_set));
}
