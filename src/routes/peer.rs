use crate::env::{get_max_peers, get_min_peers};
use network::AsyncPeerSet;
use rocket::{get, State};
use std::str::FromStr;
use std::sync::Arc;
use store;

// Type alias for the shared peer set state
type SharedPeerSet = Arc<AsyncPeerSet>;

#[get("/peers")]
pub fn peers() -> String {
    logger::info!("Fetching all peers from database...");
    logger::debug!("Database path: {}", store::get_db_path());

    match store::sqlite::peer::fetch_all_peers(store::get_db_path().as_str()) {
        Ok(value) => {
            logger::info!("Successfully fetched {} peers from database", value.len());
            if value.is_empty() {
                println!(
                    "WARNING: No peers found in database - this may indicate initialization issues"
                );
            } else {
                logger::debug!("Peer data: {:?}", value);
            }
            format!("{:?}", value)
        }
        Err(err) => {
            logger::error!("Failed to fetch peers from database: {}", err);
            logger::debug!("Database error details: {:?}", err);
            format!("Error! : {}", err.to_string())
        }
    }
}

#[get("/peers/add/<address>")]
pub async fn add_peer(address: &str, peer_set: &State<SharedPeerSet>) -> String {
    match std::net::SocketAddr::from_str(address) {
        Ok(addr) => match peer_set.add_peer(addr, "manual-add").await {
            Ok(peer_id) => {
                logger::info!("Manually added peer: {} ({})", peer_id, address);
                peer_id
            }
            Err(e) => {
                logger::error!("Failed to add peer {}: {}", address, e);
                format!("Failed to add peer: {}", e)
            }
        },
        Err(_) => "Invalid peer address format".to_string(),
    }
}

#[get("/peers/delete/<peer_id>")]
pub async fn delete_peer(peer_id: &str, peer_set: &State<SharedPeerSet>) -> String {
    logger::info!("Attempting to delete peer: {}", peer_id);
    logger::debug!(
        "Current peer count before deletion: {}",
        peer_set.get_peer_count()
    );
    logger::debug!(
        "Current connected peer count before deletion: {}",
        peer_set.get_connected_peer_count()
    );

    // Remove from the active peer set
    let removed = peer_set.remove_peer(peer_id).await;
    if removed {
        logger::info!("Successfully removed active peer: {}", peer_id);
        logger::debug!(
            "New peer count after removal: {}",
            peer_set.get_peer_count()
        );
        logger::debug!(
            "New connected peer count after removal: {}",
            peer_set.get_connected_peer_count()
        );
    } else {
        println!("Peer {} was not found in active peer set", peer_id);
    }

    // Also blacklist in the database to prevent reconnection
    logger::debug!("Attempting to blacklist peer {} in database", peer_id);
    match store::sqlite::peer::blacklist(store::get_db_path().as_str(), peer_id) {
        Ok(_) => {
            logger::info!("Successfully blacklisted peer: {}", peer_id);
            "Peer Deleted".to_string()
        }
        Err(err) => {
            logger::error!("Error blacklisting peer {}: {}", peer_id, err);
            logger::debug!("Database error details: {:?}", err);
            "Failed To Delete Peer".to_string()
        }
    }
}

#[get("/peers/limit")]
pub fn get_peer_limit() -> String {
    let current_min = get_min_peers();
    let current_max = get_max_peers();
    format!(
        r####"{{"min": {}, "max": {}}}"####,
        current_min, current_max
    )
}

#[get("/peers/limit/<min_max>/<limit>")]
pub fn set_peer_limit(min_max: &str, limit: u8) -> String {
    let current_min = get_min_peers();
    let current_max = get_max_peers();

    if limit < 1 {
        return "Invalid Min/Max Limit".to_string();
    }

    match min_max.to_lowercase().as_str() {
        "min" => {
            if (limit as usize) > current_max {
                return "Can't Set Min More Than Max!".to_string();
            } else {
                std::env::set_var("RUBIC_MIN_PEERS", limit.to_string().as_str());
                logger::info!("Set minimum peers to: {}", limit);
            }
        }
        "max" => {
            if (limit as usize) < current_min {
                return "Can't Set Max Less Than Min!".to_string();
            } else {
                std::env::set_var("RUBIC_MAX_PEERS", limit.to_string().as_str());
                logger::info!("Set maximum peers to: {}", limit);
            }
        }
        _ => {
            return "Invalid Min/Max Option".to_string();
        }
    }
    "Ok".to_string()
}

// New route to get real-time peer statistics
#[get("/peers/stats")]
pub async fn peer_stats(peer_set: &State<SharedPeerSet>) -> String {
    logger::info!("Fetching peer statistics...");
    logger::debug!("Getting peer stats from peer set...");

    let stats = peer_set.get_peer_stats().await;
    let connected_count = peer_set.get_connected_peer_count();
    let total_count = peer_set.get_peer_count();

    logger::info!(
        "Peer statistics: {} connected, {} total peers",
        connected_count,
        total_count
    );
    logger::debug!("Retrieved stats for {} peers", stats.len());

    if stats.is_empty() {
        println!(
            "WARNING: No peer statistics available - this may indicate network connectivity issues"
        );
    }

    let mut response = format!(
        "{{\"connected\": {}, \"total\": {}, \"peers\": [",
        connected_count, total_count
    );

    let mut first = true;
    let mut total_requests_sum = 0u64;
    let mut total_successful_sum = 0u64;

    for (peer_id, peer_stats) in stats {
        logger::debug!(
            "Processing stats for peer {}: {} requests, {} successful",
            peer_id,
            peer_stats.total_requests,
            peer_stats.successful_requests
        );

        total_requests_sum += peer_stats.total_requests;
        total_successful_sum += peer_stats.successful_requests;

        if !first {
            response.push(',');
        }
        first = false;

        let success_rate = if peer_stats.total_requests > 0 {
            (peer_stats.successful_requests as f64 / peer_stats.total_requests as f64) * 100.0
        } else {
            100.0
        };

        logger::debug!(
            "Peer {} success rate: {:.1}%, avg response time: {:.2}ms",
            peer_id,
            success_rate,
            peer_stats.avg_response_time_ms
        );

        response.push_str(&format!(
            "{{\"id\":\"{}\",\"requests\":{},\"success_rate\":{:.1},\"avg_response_ms\":{:.2}}}",
            peer_id, peer_stats.total_requests, success_rate, peer_stats.avg_response_time_ms
        ));
    }

    logger::info!(
        "Overall network stats: {} total requests, {} successful across all peers",
        total_requests_sum,
        total_successful_sum
    );

    if total_requests_sum == 0 {
        println!("WARNING: No network requests have been made - this indicates potential network connectivity issues");
    }

    response.push_str("]}");
    logger::debug!("Returning response: {}", response);
    response
}

// New route to get the best performing peers
#[get("/peers/best/<count>")]
pub async fn best_peers(count: usize, peer_set: &State<SharedPeerSet>) -> String {
    logger::info!("Fetching {} best performing peers", count);

    if count > 20 {
        println!(
            "WARNING: Requested {} peers, but maximum allowed is 20",
            count
        );
        return "Maximum 20 peers allowed".to_string();
    }

    logger::debug!("Getting best peers from peer set...");
    let best_peers = peer_set.get_best_peers(count).await;
    logger::info!("Retrieved {} best peers", best_peers.len());

    if best_peers.is_empty() {
        println!("WARNING: No best peers available - this may indicate no active peer connections");
    }

    let mut response = String::from("[");

    let mut first = true;
    for peer in best_peers {
        let peer_id = peer.get_id();
        logger::debug!("Processing best peer: {}", peer_id);

        if !first {
            response.push(',');
        }
        first = false;

        let score = peer.calculate_score().await;
        logger::debug!("Peer {} has score: {:.2}", peer_id, score);

        response.push_str(&format!(
            "{{\"id\":\"{}\",\"score\":{:.2}}}",
            peer_id, score
        ));
    }

    response.push(']');
    logger::debug!("Returning best peers response: {}", response);
    response
}
