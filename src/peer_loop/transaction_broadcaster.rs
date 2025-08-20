use crypto::qubic_identities::get_public_key_from_identity;
use logger::{error, info};
use network::AsyncPeerSet;
use protocol::transfer::TransferTransaction;
use smart_contract::qx::asset_transfer::AssetTransferTransaction;
use smart_contract::qx::order::QxOrderTransaction;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use store::sqlite::transfer;
use store::sqlite::transfer::set_transfer_as_broadcast;
use store::{get_db_path, sqlite};

pub async fn broadcast_transactions_async(peer_set: Arc<AsyncPeerSet>) {
    loop {
        tokio::time::sleep(Duration::from_millis(1000)).await;

        /*
         *   SECTION <Look For Pending Transfers To Broadcast>
         */

        match transfer::fetch_transfers_to_broadcast(get_db_path().as_str()) {
            Ok(transfers_to_broadcast) => {
                for transfer_map in transfers_to_broadcast {
                    let source_id = transfer_map.get("source").unwrap();
                    let dest_id = transfer_map.get("destination").unwrap();
                    let amount = transfer_map.get("amount").unwrap();
                    let tick = transfer_map.get("tick").unwrap();

                    let amt: u64 = amount.parse().unwrap_or(0);
                    let tck: u32 = tick.parse().unwrap_or(0);

                    let source_pub_key = match get_public_key_from_identity(source_id) {
                        Ok(key) => key,
                        Err(_) => {
                            error!(
                                "Failed to get public key for source identity: {}",
                                source_id
                            );
                            continue;
                        }
                    };

                    let des_pub_key = match get_public_key_from_identity(dest_id) {
                        Ok(key) => key,
                        Err(_) => {
                            error!(
                                "Failed to get public key for destination identity: {}",
                                dest_id
                            );
                            continue;
                        }
                    };

                    let signature = transfer_map.get("signature").unwrap();
                    let sig_arr = match hex::decode(signature) {
                        Ok(sig) => sig,
                        Err(_) => {
                            error!("Failed to decode signature for transaction");
                            continue;
                        }
                    };
                    let txid = transfer_map.get("txid").unwrap();

                    let mut tx = TransferTransaction::from_signed_data(
                        &source_pub_key,
                        &des_pub_key,
                        amt,
                        tck,
                        0,
                        0,
                        sig_arr.as_slice(),
                    );

                    let broadcast_packet: Option<api::QubicApiPacket>;

                    // Check if this is an asset transfer
                    match sqlite::asset::asset_transfer::fetch_transfer_by_txid(
                        get_db_path().as_str(),
                        txid.as_str(),
                    ) {
                        Ok(asset_tx_opt) => {
                            if let Some(asset_tx) = asset_tx_opt {
                                // This is an Asset Transfer
                                let issuer = asset_tx.get("issuer").unwrap();
                                let name = asset_tx.get("name").unwrap();
                                let _num_shares = asset_tx.get("num_shares").unwrap();
                                let input_size = asset_tx.get("input_size").unwrap();
                                let input_type = asset_tx.get("input_type").unwrap();
                                let new_owner_and_possessor =
                                    asset_tx.get("new_owner_and_possessor").unwrap();

                                tx._input_size = u16::from_str(input_size).unwrap_or(0);
                                tx._input_type = u16::from_str(input_type).unwrap_or(0);

                                let atx: AssetTransferTransaction =
                                    AssetTransferTransaction::from_signed_data(
                                        tx,
                                        issuer,
                                        new_owner_and_possessor,
                                        name.as_str(),
                                        i64::from_str(_num_shares).unwrap_or(0),
                                        sig_arr.as_slice(),
                                    );
                                broadcast_packet =
                                    Some(api::QubicApiPacket::broadcast_transaction(atx));
                            } else {
                                // Check if this is a QX order
                                match sqlite::qx::order::fetch_qx_order_by_txid(
                                    get_db_path().as_str(),
                                    txid.as_str(),
                                ) {
                                    Ok(order_tx_opt) => {
                                        if let Some(order_tx) = order_tx_opt {
                                            // This is a QX Order
                                            let issuer = order_tx.get("issuer").unwrap();
                                            let name = order_tx.get("name").unwrap();
                                            let _num_shares = order_tx.get("num_shares").unwrap();
                                            let input_size = order_tx.get("input_size").unwrap();
                                            let input_type = order_tx.get("input_type").unwrap();
                                            let price = order_tx.get("price").unwrap();

                                            tx._input_size = u16::from_str(input_size).unwrap_or(0);
                                            tx._input_type = u16::from_str(input_type).unwrap_or(0);

                                            let otx: QxOrderTransaction =
                                                QxOrderTransaction::from_signed_data(
                                                    tx,
                                                    issuer,
                                                    name.as_str(),
                                                    u64::from_str(price).unwrap_or(0),
                                                    u64::from_str(_num_shares).unwrap_or(0),
                                                    sig_arr.as_slice(),
                                                );
                                            broadcast_packet = Some(
                                                api::QubicApiPacket::broadcast_transaction(otx),
                                            );
                                        } else {
                                            // Regular transfer
                                            broadcast_packet = Some(
                                                api::QubicApiPacket::broadcast_transaction(tx),
                                            );
                                        }
                                    }
                                    Err(_) => {
                                        // Regular transfer
                                        broadcast_packet =
                                            Some(api::QubicApiPacket::broadcast_transaction(tx));
                                    }
                                }
                            }
                        }
                        Err(_) => {
                            // Regular transfer
                            broadcast_packet = Some(api::QubicApiPacket::broadcast_transaction(tx));
                        }
                    };

                    if let Some(broadcast) = broadcast_packet {
                        match peer_set.make_request(broadcast).await {
                            Ok(_) => {
                                match set_transfer_as_broadcast(
                                    get_db_path().as_str(),
                                    txid.as_str(),
                                ) {
                                    Ok(_) => {
                                        println!("Transaction {} Broadcast", txid);
                                        info!("Transaction {} Broadcast", txid);
                                    }
                                    Err(err) => {
                                        error!(
                                            "Failed To Set Transaction <{}> as Broadcast! ({})",
                                            txid, err
                                        );
                                    }
                                }
                            }
                            Err(err) => {
                                error!("Failed to broadcast transaction {}: {}", txid, err);
                            }
                        }
                    }

                    // Small delay between broadcasts to avoid overwhelming the network
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
            Err(err) => {
                error!("Failed to fetch transfers to broadcast: {}", err);
            }
        }
    }
}

// Legacy function for backward compatibility - spawns async task
pub fn broadcast_transactions(peer_set: Arc<AsyncPeerSet>) {
    tokio::spawn(broadcast_transactions_async(peer_set));
}
