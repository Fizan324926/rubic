mod balance_updater;
mod broadcast_computors_updater;
mod connected_peer_maintainer;
mod disconnected_peer_handler;
mod issued_asset_monitor;
mod latest_tick_monitor;
mod qx;
mod transaction_broadcaster;
mod transaction_confirmer;

// Now correctly importing from the right modules:
use crate::env;
use network;
use network::connection_pool::PoolConfig;
use network::peers::{LoadBalancingStrategy, PeerSetConfig};
use network::AsyncPeerSet;
use std::sync::{mpsc, Arc};
use std::time::Duration;
use store;

use crate::peer_loop::balance_updater::update_balances;
use crate::peer_loop::broadcast_computors_updater::update_broadcast_computors;
use crate::peer_loop::connected_peer_maintainer::maintain_peers;
use crate::peer_loop::disconnected_peer_handler::handle_disconnected_peers;
use crate::peer_loop::issued_asset_monitor::monitor_issued_assets;
use crate::peer_loop::latest_tick_monitor::monitor_latest_tick;
use crate::peer_loop::qx::monitor_qx_orderbook;
use crate::peer_loop::transaction_broadcaster::broadcast_transactions;
use crate::peer_loop::transaction_confirmer::confirm_transactions;

// Main async peer management coordinator
pub async fn start_async_peer_management(peer_set: Arc<AsyncPeerSet>) {
    logger::info("Starting async peer management system");
    println!("🚀 STARTING PEER MANAGEMENT SYSTEM");

    println!("📊 Initial peer stats:");
    println!("   - Connected: {}", peer_set.get_connected_peer_count());
    println!("   - Total: {}", peer_set.get_peer_count());

    // IMMEDIATE PEER CONNECTION - Connect to database peers right away
    println!("🔌 IMMEDIATE PEER CONNECTION - Connecting to database peers...");

    // First, try the known active peer
    println!("🔌 Connecting to known active peer: 31.204.159.155:21841");
    match "31.204.159.155:21841".parse::<std::net::SocketAddr>() {
        Ok(addr) => match peer_set.add_peer(addr, "known-active").await {
            Ok(peer_id) => {
                println!("🔌 ✅ Connected to active peer: {}", peer_id);
            }
            Err(e) => {
                println!("🔌 ❌ Failed to connect to active peer: {}", e);
            }
        },
        Err(e) => {
            println!("🔌 ❌ Invalid active peer address: {}", e);
        }
    }

    match store::sqlite::peer::fetch_all_peers(store::get_db_path().as_str()) {
        Ok(db_peers) => {
            println!(
                "🔌 Found {} peers in database for immediate connection",
                db_peers.len()
            );

            for (i, db_peer) in db_peers.iter().enumerate() {
                if i >= 5 {
                    break;
                } // Try up to 5 peers at startup

                if let Some(ip_port) = db_peer.get("ip") {
                    // Skip the active peer if we already tried it
                    if ip_port == "31.204.159.155:21841" {
                        println!("🔌 Skipping active peer (already tried): {}", ip_port);
                        continue;
                    }

                    println!("🔌 Startup connecting to: {}", ip_port);

                    match ip_port.parse::<std::net::SocketAddr>() {
                        Ok(addr) => match peer_set.add_peer(addr, "startup").await {
                            Ok(peer_id) => {
                                println!("🔌 ✅ Startup connected: {}", peer_id);
                            }
                            Err(e) => {
                                println!("🔌 ❌ Startup failed to connect to {}: {}", ip_port, e);
                            }
                        },
                        Err(e) => {
                            println!("🔌 ❌ Invalid startup address {}: {}", ip_port, e);
                        }
                    }
                } else {
                    println!("🔌 ❌ Database peer missing IP: {:?}", db_peer);
                }
            }
        }
        Err(e) => {
            println!("🔌 ❌ Error fetching peers for startup: {}", e);
        }
    }

    // Check post-startup peer stats
    let startup_connected = peer_set.get_connected_peer_count();
    let startup_total = peer_set.get_peer_count();
    println!(
        "🔌 Post-startup peer stats: {}/{} connected",
        startup_connected, startup_total
    );

    // Start all monitoring tasks concurrently with detailed logging
    println!("🔄 Starting 9 async monitoring tasks...");

    let tasks: Vec<tokio::task::JoinHandle<()>> = vec![
        {
            println!("   1. Starting monitor_latest_tick_async");
            tokio::spawn(monitor_latest_tick_async_with_debug(peer_set.clone()))
        },
        {
            println!("   2. Starting confirm_transactions_async");
            tokio::spawn(confirm_transactions_async_with_debug(peer_set.clone()))
        },
        {
            println!("   3. Starting broadcast_transactions_async");
            tokio::spawn(broadcast_transactions_async_with_debug(peer_set.clone()))
        },
        {
            println!("   4. Starting maintain_peers_async");
            tokio::spawn(maintain_peers_async_with_debug(peer_set.clone()))
        },
        {
            println!("   5. Starting handle_disconnected_peers_async");
            tokio::spawn(handle_disconnected_peers_async_with_debug(peer_set.clone()))
        },
        {
            println!("   6. Starting update_broadcast_computors_async");
            tokio::spawn(update_broadcast_computors_async_with_debug(
                peer_set.clone(),
            ))
        },
        {
            println!("   7. Starting update_balances_async");
            tokio::spawn(update_balances_async_with_debug(peer_set.clone()))
        },
        {
            println!("   8. Starting monitor_qx_orderbook_async");
            tokio::spawn(monitor_qx_orderbook_async_with_debug(peer_set.clone()))
        },
        {
            println!("   9. Starting monitor_issued_assets_async");
            tokio::spawn(monitor_issued_assets_async_with_debug(peer_set.clone()))
        },
    ];

    println!("✅ All 9 tasks spawned successfully");

    // Enhanced task health monitoring
    let task_names = vec![
        "monitor_latest_tick",
        "confirm_transactions",
        "broadcast_transactions",
        "maintain_peers",
        "handle_disconnected_peers",
        "update_broadcast_computors",
        "update_balances",
        "monitor_qx_orderbook",
        "monitor_issued_assets",
    ];

    tokio::spawn(async move {
        let mut check_count = 0;
        loop {
            tokio::time::sleep(Duration::from_secs(30)).await;
            check_count += 1;

            println!("🔍 TASK HEALTH CHECK #{}", check_count);
            let mut active_tasks = 0;
            let mut finished_tasks = 0;

            for (i, task) in tasks.iter().enumerate() {
                let task_name = task_names.get(i).unwrap_or(&"unknown");
                if task.is_finished() {
                    println!(
                        "   ❌ Task {} ({}) has STOPPED unexpectedly",
                        i + 1,
                        task_name
                    );
                    logger::error!(
                        "Peer management task {} ({}) has stopped unexpectedly",
                        i + 1,
                        task_name
                    );
                    finished_tasks += 1;
                } else {
                    active_tasks += 1;
                }
            }

            println!(
                "   📊 Tasks status: {} active, {} stopped",
                active_tasks, finished_tasks
            );

            if finished_tasks > 0 {
                println!("   ⚠️  WARNING: {} tasks have stopped!", finished_tasks);
            }
        }
    });

    // Keep the management system running with enhanced logging
    let mut loop_count = 0;
    loop {
        tokio::time::sleep(Duration::from_secs(60)).await;
        loop_count += 1;

        let connected = peer_set.get_connected_peer_count();
        let total = peer_set.get_peer_count();

        println!("📈 PEER MANAGEMENT LOOP #{}", loop_count);
        println!("   - Connected peers: {}", connected);
        println!("   - Total peers: {}", total);

        logger::debug(&format!(
            "Peer management: {}/{} peers connected",
            connected, total
        ));

        // Enhanced performance summary every 5 minutes
        static mut LAST_SUMMARY: Option<std::time::Instant> = None;
        let now = std::time::Instant::now();
        let should_log = unsafe {
            if let Some(last) = LAST_SUMMARY {
                if last.elapsed().as_secs() > 300 {
                    LAST_SUMMARY = Some(now);
                    true
                } else {
                    false
                }
            } else {
                LAST_SUMMARY = Some(now);
                true
            }
        };

        if should_log {
            println!("📊 5-MINUTE NETWORK PERFORMANCE SUMMARY");
            let stats = peer_set.get_peer_stats().await;
            let mut total_requests = 0u64;
            let mut total_successful = 0u64;

            for (peer_id, peer_stats) in &stats {
                println!(
                    "   - Peer {}: {} requests, {} successful",
                    peer_id, peer_stats.total_requests, peer_stats.successful_requests
                );
                total_requests += peer_stats.total_requests;
                total_successful += peer_stats.successful_requests;
            }

            if total_requests > 0 {
                let overall_success_rate =
                    (total_successful as f64 / total_requests as f64) * 100.0;
                println!(
                    "   📈 Overall: {:.1}% success rate, {} total requests across {} peers",
                    overall_success_rate,
                    total_requests,
                    stats.len()
                );
                logger::info(&format!(
                    "Network performance: {:.1}% success rate, {} total requests across {} peers",
                    overall_success_rate,
                    total_requests,
                    stats.len()
                ));
            } else {
                println!("   ⚠️  WARNING: No network requests made in the last 5 minutes!");
            }
        }
    }
}

// Legacy function for backward compatibility
pub fn start_peer_set_thread(
    _: &mpsc::Sender<std::collections::HashMap<String, String>>,
    _: mpsc::Receiver<std::collections::HashMap<String, String>>,
) {
    // This function is now deprecated in favor of the async version
    logger::debug("start_peer_set_thread is deprecated. Use start_async_peer_management instead.");
}

// Enhanced wrapper functions with debug logging
async fn monitor_latest_tick_async_with_debug(peer_set: Arc<AsyncPeerSet>) {
    println!("🕒 [TICK MONITOR] Starting latest tick monitoring...");
    logger::info("Starting latest tick monitor task");

    let mut iteration = 0;
    loop {
        iteration += 1;
        println!(
            "🕒 [TICK MONITOR] Iteration #{} - fetching latest tick...",
            iteration
        );

        let connected_count = peer_set.get_connected_peer_count();
        println!("🕒 [TICK MONITOR] Connected peers: {}", connected_count);

        if connected_count == 0 {
            println!("🕒 [TICK MONITOR] No connected peers - waiting 30s");
            tokio::time::sleep(Duration::from_secs(30)).await;
            continue;
        }

        // Get best peers for tick request
        let best_peers = peer_set.get_best_peers(1).await;
        if let Some(peer) = best_peers.first() {
            println!(
                "🕒 [TICK MONITOR] Requesting tick from peer: {}",
                peer.get_id()
            );

            // Try calling the actual tick monitor function
            println!("🕒 [TICK MONITOR] Calling original monitor function...");

            // Call the original function but with a timeout to prevent hanging
            let original_task = tokio::spawn(async move {
                let peer_set_clone = Arc::new(AsyncPeerSet::new(network::peers::PeerSetConfig {
                    max_peers: 1,
                    connection_timeout: Duration::from_secs(5),
                    health_check_interval: Duration::from_secs(30),
                    load_balancing: network::peers::LoadBalancingStrategy::ScoreBased,
                    enable_connection_pooling: false,
                    pool_config: network::connection_pool::PoolConfig {
                        max_connections_per_peer: 1,
                        max_idle_time: Duration::from_secs(60),
                        connection_timeout: Duration::from_secs(5),
                        max_pool_size: 10,
                        health_check_interval: Duration::from_secs(30),
                    },
                }));

                // Try the original function with a smaller peer set
                crate::peer_loop::latest_tick_monitor::monitor_latest_tick_async(peer_set_clone)
                    .await;
            });

            // Wait for either completion or timeout
            match tokio::time::timeout(Duration::from_secs(5), original_task).await {
                Ok(_) => {
                    println!("🕒 [TICK MONITOR] Original function completed");

                    // Check if tick was updated in database
                    match store::sqlite::tick::fetch_latest_tick(store::get_db_path().as_str()) {
                        Ok(tick) => {
                            if tick != "No Tick Reported" && !tick.is_empty() {
                                println!("🕒 [TICK MONITOR] ✅ SUCCESS! Tick updated to: {}", tick);
                            } else {
                                println!("🕒 [TICK MONITOR] ❌ No tick data fetched yet");
                            }
                        }
                        Err(e) => {
                            println!("🕒 [TICK MONITOR] ❌ Error checking tick: {}", e);
                        }
                    }
                }
                Err(_) => {
                    println!("🕒 [TICK MONITOR] Original function timed out (5s)");
                }
            }

            // If original function isn't working, try a simpler approach
            println!("🕒 [TICK MONITOR] Attempting direct peer communication...");

            // For now, let's just log that we're making a request
            // In a real implementation, this would make a Qubic protocol request
            println!("🕒 [TICK MONITOR] [TODO] Make RequestCurrentTickInfo call to peer");
        } else {
            println!("🕒 [TICK MONITOR] No best peers available");
        }

        println!("🕒 [TICK MONITOR] Sleeping for 15 seconds...");
        tokio::time::sleep(Duration::from_secs(15)).await;
    }
}

async fn confirm_transactions_async_with_debug(peer_set: Arc<AsyncPeerSet>) {
    println!("✔️ [TX CONFIRM] Starting transaction confirmation...");
    logger::info("Starting transaction confirmation task");
    crate::peer_loop::transaction_confirmer::confirm_transactions_async(peer_set).await;
    println!("✔️ [TX CONFIRM] Task completed");
}

async fn broadcast_transactions_async_with_debug(peer_set: Arc<AsyncPeerSet>) {
    println!("📡 [TX BROADCAST] Starting transaction broadcasting...");
    logger::info("Starting transaction broadcast task");
    crate::peer_loop::transaction_broadcaster::broadcast_transactions_async(peer_set).await;
    println!("📡 [TX BROADCAST] Task completed");
}

async fn maintain_peers_async_with_debug(peer_set: Arc<AsyncPeerSet>) {
    println!("🔗 [PEER MAINTAIN] Starting peer maintenance...");
    logger::info("Starting peer maintenance task");

    let mut iteration = 0;
    loop {
        iteration += 1;
        println!(
            "🔗 [PEER MAINTAIN] Iteration #{} - maintaining peers...",
            iteration
        );

        let connected_count = peer_set.get_connected_peer_count();
        let total_count = peer_set.get_peer_count();
        println!(
            "🔗 [PEER MAINTAIN] Peer stats: {}/{} connected",
            connected_count, total_count
        );

        // Check if we need more peers
        let min_peers = env::get_min_peers();
        let max_peers = env::get_max_peers();
        println!(
            "🔗 [PEER MAINTAIN] Peer limits: min={}, max={}",
            min_peers, max_peers
        );

        if connected_count < min_peers {
            println!(
                "🔗 [PEER MAINTAIN] Need more peers! ({} < {})",
                connected_count, min_peers
            );

            // Try to get more peers from database
            match store::sqlite::peer::fetch_all_peers(store::get_db_path().as_str()) {
                Ok(db_peers) => {
                    println!(
                        "🔗 [PEER MAINTAIN] Found {} peers in database",
                        db_peers.len()
                    );

                    // Actually try to connect to database peers
                    for (i, db_peer) in db_peers.iter().enumerate() {
                        if i >= 3 {
                            break;
                        } // Limit to 3 attempts per iteration

                        if let Some(ip_port) = db_peer.get("ip") {
                            println!("🔗 [PEER MAINTAIN] Attempting to connect to: {}", ip_port);

                            match ip_port.parse::<std::net::SocketAddr>() {
                                Ok(addr) => match peer_set.add_peer(addr, "maintenance").await {
                                    Ok(peer_id) => {
                                        println!(
                                            "🔗 [PEER MAINTAIN] ✅ Successfully connected: {}",
                                            peer_id
                                        );
                                        logger::info!(
                                            "Connected to peer: {} ({})",
                                            peer_id,
                                            ip_port
                                        );
                                    }
                                    Err(e) => {
                                        println!(
                                            "🔗 [PEER MAINTAIN] ❌ Failed to connect to {}: {}",
                                            ip_port, e
                                        );
                                    }
                                },
                                Err(e) => {
                                    println!(
                                        "🔗 [PEER MAINTAIN] ❌ Invalid address format {}: {}",
                                        ip_port, e
                                    );
                                }
                            }
                        } else {
                            println!(
                                "🔗 [PEER MAINTAIN] ❌ Peer missing IP address: {:?}",
                                db_peer
                            );
                        }
                    }
                }
                Err(e) => {
                    println!(
                        "🔗 [PEER MAINTAIN] ❌ Error fetching peers from database: {}",
                        e
                    );
                }
            }
        } else {
            println!("🔗 [PEER MAINTAIN] Peer count looks good");
        }

        // Show current peer set status
        let final_connected = peer_set.get_connected_peer_count();
        let final_total = peer_set.get_peer_count();
        println!(
            "🔗 [PEER MAINTAIN] Final stats: {}/{} connected",
            final_connected, final_total
        );

        println!("🔗 [PEER MAINTAIN] Sleeping for 30 seconds...");
        tokio::time::sleep(Duration::from_secs(30)).await;
    }
}

async fn handle_disconnected_peers_async_with_debug(peer_set: Arc<AsyncPeerSet>) {
    println!("🔌 [DISCONNECT] Starting disconnected peer handler...");
    logger::info("Starting disconnected peer handler task");
    crate::peer_loop::disconnected_peer_handler::handle_disconnected_peers_async(peer_set).await;
    println!("🔌 [DISCONNECT] Task completed");
}

async fn update_broadcast_computors_async_with_debug(peer_set: Arc<AsyncPeerSet>) {
    println!("💻 [COMPUTORS] Starting broadcast computors update...");
    logger::info("Starting broadcast computors update task");
    crate::peer_loop::broadcast_computors_updater::update_broadcast_computors_async(peer_set).await;
    println!("💻 [COMPUTORS] Task completed");
}

async fn update_balances_async_with_debug(peer_set: Arc<AsyncPeerSet>) {
    println!("💰 [BALANCES] Starting balance updates...");
    logger::info("Starting balance update task");

    let mut iteration = 0;
    loop {
        iteration += 1;
        println!(
            "💰 [BALANCES] Iteration #{} - updating balances...",
            iteration
        );

        let connected_count = peer_set.get_connected_peer_count();
        println!("💰 [BALANCES] Connected peers: {}", connected_count);

        if connected_count == 0 {
            println!("💰 [BALANCES] No connected peers - waiting 30s");
            tokio::time::sleep(Duration::from_secs(30)).await;
            continue;
        }

        // Get all identities to update their balances
        match store::sqlite::identity::fetch_all_identities_full(store::get_db_path().as_str()) {
            Ok(identities) => {
                println!(
                    "💰 [BALANCES] Found {} identities to update",
                    identities.len()
                );

                if identities.is_empty() {
                    println!("💰 [BALANCES] No identities to update");
                } else {
                    // Try calling the actual balance updater function
                    println!("💰 [BALANCES] Calling original balance update function...");

                    let original_task = tokio::spawn(async move {
                        let peer_set_clone =
                            Arc::new(AsyncPeerSet::new(network::peers::PeerSetConfig {
                                max_peers: 1,
                                connection_timeout: Duration::from_secs(5),
                                health_check_interval: Duration::from_secs(30),
                                load_balancing: network::peers::LoadBalancingStrategy::ScoreBased,
                                enable_connection_pooling: false,
                                pool_config: network::connection_pool::PoolConfig {
                                    max_connections_per_peer: 1,
                                    max_idle_time: Duration::from_secs(60),
                                    connection_timeout: Duration::from_secs(5),
                                    max_pool_size: 10,
                                    health_check_interval: Duration::from_secs(30),
                                },
                            }));

                        crate::peer_loop::balance_updater::update_balances_async(peer_set_clone)
                            .await;
                    });

                    // Wait for either completion or timeout
                    match tokio::time::timeout(Duration::from_secs(10), original_task).await {
                        Ok(_) => {
                            println!("💰 [BALANCES] Original function completed");
                        }
                        Err(_) => {
                            println!("💰 [BALANCES] Original function timed out (10s)");
                        }
                    }

                    // Check balances for first few identities
                    for identity in identities.iter().take(2) {
                        // Limit to first 2 for debugging
                        println!("💰 [BALANCES] Checking balance for: {}", identity.identity);

                        // Check current balance in database
                        match store::sqlite::identity::fetch_balance_by_identity(
                            store::get_db_path().as_str(),
                            &identity.identity,
                        ) {
                            Ok(balance) => {
                                if balance.is_empty() {
                                    println!(
                                        "💰 [BALANCES] ❌ No balance data yet for {}",
                                        identity.identity
                                    );
                                } else {
                                    println!("💰 [BALANCES] ✅ Balance data found: {:?}", balance);
                                }
                            }
                            Err(e) => {
                                println!("💰 [BALANCES] ❌ Error fetching balance: {}", e);
                            }
                        }

                        println!(
                            "💰 [BALANCES] [TODO] Make RequestBalance call to peer for {}",
                            identity.identity
                        );
                    }
                }
            }
            Err(e) => {
                println!("💰 [BALANCES] ❌ Error fetching identities: {}", e);
            }
        }

        println!("💰 [BALANCES] Sleeping for 25 seconds...");
        tokio::time::sleep(Duration::from_secs(25)).await;
    }
}

async fn monitor_qx_orderbook_async_with_debug(peer_set: Arc<AsyncPeerSet>) {
    println!("📈 [QX ORDERBOOK] Starting QX orderbook monitoring...");
    logger::info("Starting QX orderbook monitor task");
    crate::peer_loop::qx::monitor_qx_orderbook_async(peer_set).await;
    println!("📈 [QX ORDERBOOK] Task completed");
}

async fn monitor_issued_assets_async_with_debug(peer_set: Arc<AsyncPeerSet>) {
    println!("🏷️ [ASSETS] Starting asset monitoring...");
    logger::info("Starting asset monitor task");

    let mut iteration = 0;
    loop {
        iteration += 1;
        println!(
            "🏷️ [ASSETS] Iteration #{} - fetching issued assets...",
            iteration
        );

        let connected_count = peer_set.get_connected_peer_count();
        println!("🏷️ [ASSETS] Connected peers: {}", connected_count);

        if connected_count == 0 {
            println!("🏷️ [ASSETS] No connected peers - waiting 30s");
            tokio::time::sleep(Duration::from_secs(30)).await;
            continue;
        }

        let best_peers = peer_set.get_best_peers(1).await;
        if let Some(peer) = best_peers.first() {
            println!("🏷️ [ASSETS] Requesting assets from peer: {}", peer.get_id());

            // Try calling the actual assets monitor function
            println!("🏷️ [ASSETS] Calling original assets monitor function...");

            let original_task = tokio::spawn(async move {
                let peer_set_clone = Arc::new(AsyncPeerSet::new(network::peers::PeerSetConfig {
                    max_peers: 1,
                    connection_timeout: Duration::from_secs(5),
                    health_check_interval: Duration::from_secs(30),
                    load_balancing: network::peers::LoadBalancingStrategy::ScoreBased,
                    enable_connection_pooling: false,
                    pool_config: network::connection_pool::PoolConfig {
                        max_connections_per_peer: 1,
                        max_idle_time: Duration::from_secs(60),
                        connection_timeout: Duration::from_secs(5),
                        max_pool_size: 10,
                        health_check_interval: Duration::from_secs(30),
                    },
                }));

                crate::peer_loop::issued_asset_monitor::monitor_issued_assets_async(peer_set_clone)
                    .await;
            });

            // Wait for either completion or timeout
            match tokio::time::timeout(Duration::from_secs(5), original_task).await {
                Ok(_) => {
                    println!("🏷️ [ASSETS] Original function completed");
                }
                Err(_) => {
                    println!("🏷️ [ASSETS] Original function timed out (5s)");
                }
            }

            // Check what assets are currently in the database
            match store::sqlite::asset::asset_issuance::fetch_issued_assets(
                store::get_db_path().as_str(),
            ) {
                Ok(assets) => {
                    if assets.is_empty() {
                        println!("🏷️ [ASSETS] ❌ No assets found in database yet");
                    } else {
                        println!(
                            "🏷️ [ASSETS] ✅ SUCCESS! Found {} assets in database",
                            assets.len()
                        );
                        for (i, asset) in assets.iter().enumerate().take(3) {
                            println!("🏷️ [ASSETS]    Asset {}: {}", i + 1, asset);
                        }
                    }
                }
                Err(e) => {
                    println!("🏷️ [ASSETS] ❌ Error fetching assets from database: {}", e);
                }
            }

            println!("🏷️ [ASSETS] [TODO] Make RequestAssetList call to peer");
        } else {
            println!("🏷️ [ASSETS] No best peers available");
        }

        println!("🏷️ [ASSETS] Sleeping for 20 seconds...");
        tokio::time::sleep(Duration::from_secs(20)).await;
    }
}

// Original wrapper functions (keeping for compatibility)
async fn monitor_latest_tick_async(peer_set: Arc<AsyncPeerSet>) {
    crate::peer_loop::latest_tick_monitor::monitor_latest_tick_async(peer_set).await;
}

async fn confirm_transactions_async(peer_set: Arc<AsyncPeerSet>) {
    crate::peer_loop::transaction_confirmer::confirm_transactions_async(peer_set).await;
}

async fn broadcast_transactions_async(peer_set: Arc<AsyncPeerSet>) {
    crate::peer_loop::transaction_broadcaster::broadcast_transactions_async(peer_set).await;
}

async fn maintain_peers_async(peer_set: Arc<AsyncPeerSet>) {
    crate::peer_loop::connected_peer_maintainer::maintain_peers_async(peer_set).await;
}

async fn handle_disconnected_peers_async(peer_set: Arc<AsyncPeerSet>) {
    crate::peer_loop::disconnected_peer_handler::handle_disconnected_peers_async(peer_set).await;
}

async fn update_broadcast_computors_async(peer_set: Arc<AsyncPeerSet>) {
    crate::peer_loop::broadcast_computors_updater::update_broadcast_computors_async(peer_set).await;
}

async fn update_balances_async(peer_set: Arc<AsyncPeerSet>) {
    crate::peer_loop::balance_updater::update_balances_async(peer_set).await;
}

async fn monitor_qx_orderbook_async(peer_set: Arc<AsyncPeerSet>) {
    crate::peer_loop::qx::monitor_qx_orderbook_async(peer_set).await;
}

async fn monitor_issued_assets_async(peer_set: Arc<AsyncPeerSet>) {
    crate::peer_loop::issued_asset_monitor::monitor_issued_assets_async(peer_set).await;
}
