use logger::error;
use network::AsyncPeerSet;
use std::sync::Arc;
use std::time::Duration;

pub async fn monitor_latest_tick_async(peer_set: Arc<AsyncPeerSet>) {
    loop {
        tokio::time::sleep(Duration::from_millis(800)).await;

        /*
         *   SECTION <Update Latest Tick And Update Balances>
         */

        let request = api::QubicApiPacket::get_latest_tick();

        if let Err(err) = peer_set.make_request(request).await {
            error!("{}", err);
        }
    }
}

// Legacy function for backward compatibility - spawns async task
pub fn monitor_latest_tick(peer_set: Arc<AsyncPeerSet>) {
    tokio::spawn(monitor_latest_tick_async(peer_set));
}
