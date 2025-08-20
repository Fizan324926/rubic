use crypto::qubic_identities::get_public_key_from_identity;
use logger::{debug, error};
use network::AsyncPeerSet;
use std::sync::Arc;
use std::time::Duration;
use store::sqlite::tick;
use store::{get_db_path, sqlite};

const OLD_ENTITIES_DELETE_TICK: u32 = 100;

pub async fn update_balances_async(peer_set: Arc<AsyncPeerSet>) {
    let mut latest_tick: u32 = 0;
    let mut last_deleted_tick: u32 = 0;

    loop {
        tokio::time::sleep(Duration::from_millis(2500)).await;

        /*
         *   SECTION <Update Latest Tick And Update Balances>
         */
        let temp_latest_tick: u32 = match tick::fetch_latest_tick(get_db_path().as_str()) {
            Ok(tick) => tick.parse::<u32>().unwrap_or(0),
            Err(_) => 0,
        };

        if temp_latest_tick > latest_tick {
            debug("Updating Balances!");
            match sqlite::identity::fetch_all_identities(get_db_path().as_str()) {
                Ok(identities) => {
                    for identity in identities {
                        let request = api::QubicApiPacket::get_identity_balance(identity.as_str());
                        let possessed_asset_request = api::QubicApiPacket::request_possessed_assets(
                            &get_public_key_from_identity(&identity).unwrap(),
                        );
                        let _owned_asset_request = api::QubicApiPacket::request_owned_assets(
                            &get_public_key_from_identity(&identity).unwrap(),
                        );

                        if let Err(err) = peer_set.make_request(request).await {
                            error!("{}", err);
                        }

                        if let Err(err) = peer_set.make_request(possessed_asset_request).await {
                            error!("{}", err);
                        }

                        // Commented out as in original
                        /*
                        if let Err(err) = peer_set.make_request(_owned_asset_request).await {
                            error!("{}", err);
                        }
                        */
                    }
                }
                Err(err) => {
                    error(&format!("Error: {:?}", err));
                }
            }

            if latest_tick > last_deleted_tick
                && latest_tick - last_deleted_tick > OLD_ENTITIES_DELETE_TICK
            {
                debug!(
                    "Deleting Before Tick {}",
                    latest_tick - OLD_ENTITIES_DELETE_TICK
                );
                match sqlite::identity::delete_all_response_entities_before_tick(
                    get_db_path().as_str(),
                    latest_tick - OLD_ENTITIES_DELETE_TICK,
                ) {
                    Ok(_) => {
                        if let Err(err) = sqlite::asset::delete_all_assets_before_tick(
                            get_db_path().as_str(),
                            latest_tick - OLD_ENTITIES_DELETE_TICK,
                        ) {
                            eprintln!("Error Deleting Assets! {}", err);
                        }
                    }
                    Err(err) => {
                        println!("Failed To Delete Old Entities {}", err);
                    }
                }
                last_deleted_tick = latest_tick;
            }
            latest_tick = temp_latest_tick;
        }
    }
}

// Legacy function for backward compatibility - spawns async task
pub fn update_balances(peer_set: Arc<AsyncPeerSet>) {
    tokio::spawn(update_balances_async(peer_set));
}
