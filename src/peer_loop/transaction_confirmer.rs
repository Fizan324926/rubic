use base64::engine::general_purpose;
use base64::Engine;
use crypto::qubic_identities::get_identity;
use logger::error;
use network::AsyncPeerSet;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use store::get_db_path;
use store::sqlite::{tick, transfer};

pub async fn confirm_transactions_async(peer_set: Arc<AsyncPeerSet>) {
    loop {
        tokio::time::sleep(Duration::from_millis(1000)).await;

        /*
         *   SECTION <Look For Broadcasted Transfers That Are Executed To Confirm>
         */
        let latest_tick: u32 = match tick::fetch_latest_tick(get_db_path().as_str()) {
            Ok(tick) => tick.parse::<u32>().unwrap_or(0),
            Err(_) => 0,
        };

        match transfer::fetch_expired_and_broadcasted_transfers_with_unknown_status(
            get_db_path().as_str(),
            latest_tick,
        ) {
            Ok(transfers) => {
                for transfer in transfers {
                    let _tick = transfer.get("tick").unwrap();
                    let txid = transfer.get("txid").unwrap();
                    let tick = u32::from_str(_tick.as_str()).unwrap_or(0);

                    // Mark very old transactions as failed
                    if latest_tick > tick && latest_tick - tick > 35000 {
                        match transfer::set_broadcasted_transfer_as_failure(
                            get_db_path().as_str(),
                            txid.as_str(),
                        ) {
                            Ok(_) => {
                                println!("Transaction <{}> Too Old. Marking Failed.", txid);
                                continue;
                            }
                            Err(err) => {
                                println!(
                                    "Failed To Set Old Transaction As Failed {} ({})",
                                    txid.as_str(),
                                    err
                                );
                                continue;
                            }
                        }
                    }

                    match tick::fetch_tick(get_db_path().as_str(), tick) {
                        Ok(tick_result) => {
                            let _valid = tick_result.get(&"valid".to_string()).unwrap();
                            let valid: i32 = _valid.to_lowercase().parse::<i32>().unwrap_or(0);

                            if valid > 0 {
                                let tx_digests_hash = tick_result
                                    .get(&"transaction_digests_hash".to_string())
                                    .unwrap();
                                let tx_digests =
                                    tick_result.get(&"transaction_digests".to_string()).unwrap();

                                if tx_digests_hash.len() < 8 {
                                    // We have the Tick but not the tx_digests hash. Fetch Tick
                                    if let Err(_) = peer_set
                                        .make_request(api::QubicApiPacket::request_quorum_tick(
                                            tick,
                                        ))
                                        .await
                                    {
                                        // Failed to request quorum tick
                                    }
                                } else {
                                    // We have the Tick and tx_digests hash but not the full tx_digests. Fetch TickData
                                    if tx_digests.len() < 8 {
                                        if let Err(_) = peer_set
                                            .make_request(api::QubicApiPacket::request_tick_data(
                                                tick,
                                            ))
                                            .await
                                        {
                                            println!("TransactionConfirmer: Failed To Request Tick Data!");
                                        }
                                    } else {
                                        // We have full tick data, check if transaction is included
                                        let mut tx_included: bool = false;

                                        match general_purpose::STANDARD_NO_PAD
                                            .decode::<&String>(tx_digests)
                                        {
                                            Ok(transactions) => {
                                                for tx_chunk in transactions.chunks_exact(32) {
                                                    if let Ok(tx_array) =
                                                        <[u8; 32]>::try_from(tx_chunk.to_vec())
                                                    {
                                                        let hash = get_identity(&tx_array);
                                                        if txid.as_str().to_lowercase()
                                                            == hash.to_lowercase()
                                                        {
                                                            tx_included = true;
                                                            // Transaction confirmed!
                                                            match transfer::set_broadcasted_transfer_as_success(get_db_path().as_str(), txid.as_str()) {
                                                                Ok(_) => {
                                                                    println!("Transaction <{}> confirmed.", txid);
                                                                },
                                                                Err(err) => {
                                                                    println!("Failed To Confirm Transaction {} ({})", txid.as_str(), err);
                                                                }
                                                            }
                                                            break;
                                                        }
                                                    }
                                                }

                                                if !tx_included {
                                                    // Transaction not found in tick, mark as failed
                                                    match transfer::set_broadcasted_transfer_as_failure(get_db_path().as_str(), txid.as_str()) {
                                                        Ok(_) => {
                                                            println!("Transaction <{}> Failed.", txid);
                                                        },
                                                        Err(err) => {
                                                            println!("Failed To Set Failed Transaction {} ({})", txid.as_str(), err);
                                                        }
                                                    }
                                                }
                                            }
                                            Err(_) => {
                                                error!("Failed to decode transaction digests for tick {}", tick);
                                            }
                                        }
                                    }
                                }
                            } else {
                                // Invalid tick, request it again
                                tokio::time::sleep(Duration::from_millis(750)).await;
                                if let Err(_) = peer_set
                                    .make_request(api::QubicApiPacket::request_quorum_tick(tick))
                                    .await
                                {
                                    // Failed to request quorum tick
                                }
                            }
                        }
                        Err(_) => {
                            // We don't have this tick, fetch it (unless it's too old)
                            tokio::time::sleep(Duration::from_millis(500)).await;
                            if let Err(_) = peer_set
                                .make_request(api::QubicApiPacket::request_quorum_tick(tick))
                                .await
                            {
                                // Failed to request quorum tick
                            }
                        }
                    }

                    // Small delay between transaction confirmations
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            Err(_) => {
                error!("Db Error Fetching Transfers to Confirm")
            }
        }
    }
}

// Legacy function for backward compatibility - spawns async task
pub fn confirm_transactions(peer_set: Arc<AsyncPeerSet>) {
    tokio::spawn(confirm_transactions_async(peer_set));
}
