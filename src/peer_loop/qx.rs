use logger::error;
use network::AsyncPeerSet;
use smart_contract::qx::orderbook::AssetOrdersRequest;
use smart_contract::qx::QxFunctions;
use std::sync::Arc;
use std::time::Duration;
use store::get_db_path;

pub async fn monitor_qx_orderbook_async(peer_set: Arc<AsyncPeerSet>) {
    loop {
        tokio::time::sleep(Duration::from_millis(3000)).await;

        /*
         *   SECTION <Update QX Orderbooks>
         */
        match store::sqlite::asset::asset_issuance::fetch_issued_assets_with_data(
            get_db_path().as_str(),
        ) {
            Ok(assets) => {
                for asset in assets {
                    let name = asset.get(&"name".to_string()).unwrap();
                    let issuer = asset.get(&"issuer".to_string()).unwrap();

                    // Request bid orders
                    let asset_bid_request: AssetOrdersRequest = AssetOrdersRequest::new(
                        QxFunctions::QxGetAssetBidOrder,
                        name.as_str(),
                        issuer.as_str(),
                        0,
                    );
                    let bid_request = api::QubicApiPacket::get_asset_qx_orders(&asset_bid_request);

                    if let Err(err) = peer_set.make_request(bid_request).await {
                        error!("Failed to request bid orders for {}: {}", name, err);
                    }

                    // Request ask orders
                    let asset_ask_request: AssetOrdersRequest = AssetOrdersRequest::new(
                        QxFunctions::QxGetAssetAskOrder,
                        name.as_str(),
                        issuer.as_str(),
                        0,
                    );
                    let ask_request = api::QubicApiPacket::get_asset_qx_orders(&asset_ask_request);

                    if let Err(err) = peer_set.make_request(ask_request).await {
                        error!("Failed to request ask orders for {}: {}", name, err);
                    }

                    // Small delay between asset requests to avoid overwhelming the network
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
            Err(err) => {
                error!("Failed to fetch issued assets: {}", err);
            }
        }
    }
}

// Legacy function for backward compatibility - spawns async task
pub fn monitor_qx_orderbook(peer_set: Arc<AsyncPeerSet>) {
    tokio::spawn(monitor_qx_orderbook_async(peer_set));
}
