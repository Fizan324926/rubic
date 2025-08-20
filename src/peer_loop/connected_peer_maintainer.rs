use crate::env;
use logger::{debug, error};
use network::AsyncPeerSet;
use std::sync::Arc;
use std::time::Duration;
use store::{get_db_path, sqlite};

pub async fn maintain_peers_async(peer_set: Arc<AsyncPeerSet>) {
    // Add initial seed peers
    let peer_ips = vec![
        "62.2.98.75:21841",
        "31.204.159.145:21841",
        "144.2.106.163:21841",
        "31.204.159.155:21841",
    ];

    for ip in peer_ips {
        debug!("Adding Peer {}", ip);
        if let Ok(addr) = ip.parse() {
            match peer_set.add_peer(addr, "seed-peer").await {
                Ok(peer_id) => {
                    debug!("Peer Added: {} ({})", peer_id, ip);
                }
                Err(e) => {
                    debug!("Failed to add peer {}: {}", ip, e);
                }
            }
        }
    }

    loop {
        tokio::time::sleep(Duration::from_millis(1000)).await;

        /*
         *   SECTION <Connect To New Peers As Needed>
         */
        // Try To Spin up New Peers Until We Reach The Min Number
        let min_peers: usize = env::get_min_peers();
        let max_peers: usize = env::get_max_peers();

        let num_peers: usize = peer_set.get_peer_count();
        let connected_peers: usize = peer_set.get_connected_peer_count();

        if connected_peers < min_peers {
            debug!("Number Of Connected Peers.({}) Less Than Min Peers.({}). Adding More... (Max of {})", 
                connected_peers, min_peers, max_peers);

            match sqlite::peer::fetch_disconnected_peers(get_db_path().as_str()) {
                Ok(disconnected_peers) => {
                    let num_to_add = (max_peers - connected_peers).min(disconnected_peers.len());
                    let mut count = 0;
                    debug!("Fetched {} Disconnected Peers", disconnected_peers.len());

                    for p in disconnected_peers {
                        if count >= num_to_add {
                            break;
                        }

                        let _peer_id = &p[0];
                        let peer_ip = &p[1];

                        if let Ok(addr) = peer_ip.parse() {
                            match peer_set.add_peer(addr, "reconnected-peer").await {
                                Ok(new_peer_id) => {
                                    debug!(
                                        "Peer.({}) Added {} ({} left)",
                                        peer_ip,
                                        new_peer_id,
                                        num_to_add - count
                                    );
                                    count += 1;
                                }
                                Err(err) => {
                                    debug!("Failed To Add Peer.({}) : ({:?})", peer_ip, err);
                                }
                            }
                        } else {
                            debug!("Invalid peer address: {}", peer_ip);
                        }
                    }
                }
                Err(_) => error!("Db Error Fetching Disconnected Peers"),
            }
        } else if num_peers > max_peers {
            // Remove excess peers - the health checker will handle disconnected ones
            let num_to_disconnect = num_peers - max_peers;
            debug!(
                "Too many peers ({}), need to remove {}",
                num_peers, num_to_disconnect
            );

            // Get peer statistics to remove worst performing peers
            let best_peers = peer_set.get_best_peers(max_peers).await;
            let best_peer_ids: std::collections::HashSet<String> =
                best_peers.iter().map(|p| p.get_id().to_string()).collect();

            // Remove peers not in the best performers list
            let peer_stats = peer_set.get_peer_stats().await;
            let mut removed_count = 0;

            for (peer_id, _) in peer_stats {
                if removed_count >= num_to_disconnect {
                    break;
                }

                if !best_peer_ids.contains(&peer_id) {
                    peer_set.remove_peer(&peer_id).await;
                    debug!("Removed peer: {}", peer_id);
                    removed_count += 1;
                }
            }
        }
    }
}

// Legacy function for backward compatibility - spawns async task
pub fn maintain_peers(peer_set: Arc<AsyncPeerSet>) {
    tokio::spawn(maintain_peers_async(peer_set));
}
