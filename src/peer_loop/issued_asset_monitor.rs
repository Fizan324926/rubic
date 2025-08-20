use logger::error;
use network::AsyncPeerSet;
use std::sync::Arc;
use std::time::Duration;

pub async fn monitor_issued_assets_async(peer_set: Arc<AsyncPeerSet>) {
    loop {
        /*
         *   SECTION <Query for Known Issued Assets>
         */

        let request = api::QubicApiPacket::request_issued_assets(None, None);

        if let Err(err) = peer_set.make_request(request).await {
            error!("{}", err);
        } else {
            // println!("Requested Issued Assets");
        }

        tokio::time::sleep(Duration::from_millis(5 * 1000)).await;
    }
}

// Legacy function for backward compatibility - spawns async task
pub fn monitor_issued_assets(peer_set: Arc<AsyncPeerSet>) {
    tokio::spawn(monitor_issued_assets_async(peer_set));
}
