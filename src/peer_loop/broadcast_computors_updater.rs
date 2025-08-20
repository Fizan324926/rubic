use logger::error;
use network::AsyncPeerSet;
use std::sync::Arc;
use std::time::Duration;

pub async fn update_broadcast_computors_async(peer_set: Arc<AsyncPeerSet>) {
    loop {
        /*
         *   SECTION Fetch BroadcastComputors For This Epoch
         */
        let request = api::QubicApiPacket::get_computors();

        if let Err(_err) = peer_set.make_request(request).await {
            error!("Failed To Request Computors");
        }

        tokio::time::sleep(Duration::from_millis(10000)).await;
    }
}

// Legacy function for backward compatibility - spawns async task
pub fn update_broadcast_computors(peer_set: Arc<AsyncPeerSet>) {
    tokio::spawn(update_broadcast_computors_async(peer_set));
}
