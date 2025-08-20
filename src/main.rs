use rocket::routes;
use std::collections::HashMap;
use std::sync::{mpsc, Arc};
use std::time::Duration;

extern crate dotenv_codegen;
use logger::{info, setup_logger};

mod env;
mod peer_loop;
mod routes;

// Now correctly importing from the right modules:
use network::connection_pool::PoolConfig;
use network::peers::{LoadBalancingStrategy, PeerSetConfig};
use network::AsyncPeerSet;
use rocket::fairing::{Fairing, Info, Kind};
use rocket::http::Header;
use rocket::{Request, Response};
use store::sqlite;

// Type alias for shared peer set state
type SharedPeerSet = Arc<AsyncPeerSet>;

#[rocket::main]
async fn main() {
    let qubic_ascii_art_logo: &str = "
   ....................
   .....          .....
   ...    || |||    ...
   ..     || |||     ..
   ..        |||    ...
   ...       |||   ....
   ......        ......
   ....................
     ";

    let version: String = env!("CARGO_PKG_VERSION").to_string();

    match setup_logger() {
        Ok(_) => {}
        Err(error) => {
            eprintln!("Failed To Set Up Logging!: {}", error);
        }
    }

    logger::info(&format!("Starting Rubic v{} - A Qubic Wallet", version));
    println!("{}", qubic_ascii_art_logo);
    println!("Starting Rubic v{} - A Qubic Wallet", version);
    println!("Warning! This software comes with no warranty, real or implied. Secure storage of seeds and passwords is paramount; total loss of funds may ensue otherwise.");
    info("Warning! This software comes with no warranty, real or implied. Secure storage of seeds and passwords is paramount; total loss of funds may ensue otherwise.");

    crypto::initialize();

    let path = store::get_db_path();
    match sqlite::create::open_database(path.as_str(), true) {
        Ok(_) => info!("Database successfully opened"),
        Err(error) => {
            logger::error(&format!("Database Failed To Open/Create: {}", error));
            panic!("Failed To Open Database!");
        }
    }

    sqlite::peer::set_all_peers_disconnected(path.as_str()).unwrap();

    // Create the async peer set with optimized configuration
    let peer_config = PeerSetConfig {
        max_peers: env::get_max_peers(),
        connection_timeout: Duration::from_secs(5),
        health_check_interval: Duration::from_secs(30),
        load_balancing: LoadBalancingStrategy::ScoreBased,
        enable_connection_pooling: true,
        pool_config: PoolConfig {
            max_connections_per_peer: 5,
            max_idle_time: Duration::from_secs(300),
            connection_timeout: Duration::from_secs(5),
            max_pool_size: 1000,
            health_check_interval: Duration::from_secs(30),
        },
    };

    let peer_set: SharedPeerSet = Arc::new(AsyncPeerSet::new(peer_config));

    // Start the health checker
    let _health_checker = peer_set.start_health_checker();

    info!("Created async peer set with advanced networking features");

    let (tx, rx) = mpsc::channel::<std::collections::HashMap<String, String>>();
    let (_, rx_server_route_responses_from_thread) =
        spmc::channel::<std::collections::HashMap<String, String>>();

    let (tx_incoming_api_request, rx_incoming_api_request) =
        mpsc::channel::<HashMap<String, String>>();

    // Start the async peer set thread with the shared peer set
    start_peer_set_thread_with_async(&tx, rx_incoming_api_request, peer_set.clone()).await;

    {
        let tx = tx_incoming_api_request;
        let rx = rx;
        std::thread::spawn(move || {
            loop {
                match rx.recv() {
                    Ok(map) => match tx.send(map) {
                        Ok(_) => {
                            println!("Received API Route Request, Forwarding to Peer Set Thread.");
                        }
                        Err(_) => {
                            println!("Error Passing API Route Message To Peer Set Thread!");
                        }
                    },
                    Err(_) => { /* Got Nothing :( */ }
                }
            }
        });
    }

    let host = env::get_host();
    let port: u32 = match env::get_port().parse() {
        Ok(v) => v,
        Err(err) => panic!("Invalid Server Port! {}", err.to_string()),
    };
    info!("Starting Rubic Server at.({}:{})", &host, port);

    pub struct CORS;

    #[rocket::async_trait]
    impl Fairing for CORS {
        fn info(&self) -> Info {
            Info {
                name: "Add CORS headers to responses",
                kind: Kind::Response,
            }
        }

        async fn on_response<'r>(&self, _request: &'r Request<'_>, response: &mut Response<'r>) {
            response.set_header(Header::new("Access-Control-Allow-Origin", "*"));
            response.set_header(Header::new(
                "Access-Control-Allow-Methods",
                "POST, GET, PATCH, OPTIONS",
            ));
            response.set_header(Header::new("Access-Control-Allow-Headers", "*"));
            response.set_header(Header::new("Access-Control-Allow-Credentials", "true"));
        }
    }

    let figment = rocket::Config::figment()
        .merge(("log_level", "critical"))
        .merge(("port", port))
        .merge(("address", host.as_str()));

    rocket::custom(figment)
        .mount(
            "/",
            routes![
                // Asset routes
                routes::asset::all_asset_balances,
                routes::asset::balance,
                routes::asset::fetch_transfers,
                routes::asset::get_assets,
                routes::asset::transfer,
                // Identity routes
                routes::identity::balance,
                routes::identity::add_identity,
                routes::identity::add_identity_with_password,
                routes::identity::create_random_identity,
                routes::identity::delete_identity,
                routes::identity::get_identities,
                routes::identity::get_identity_from_seed,
                // Info routes
                routes::info::info,
                routes::info::latest_tick,
                // Peer routes (updated with new async functionality)
                routes::peer::peers,
                routes::peer::add_peer,
                routes::peer::delete_peer,
                routes::peer::get_peer_limit,
                routes::peer::set_peer_limit,
                routes::peer::peer_stats, // New route for real-time stats
                routes::peer::best_peers, // New route for best performing peers
                // QX routes
                routes::qx::fetch_orders,
                routes::qx::get_orderbook,
                routes::qx::place_order,
                // Transaction routes
                routes::transaction::fetch_transfers,
                routes::transaction::transfer,
                // Wallet routes
                routes::wallet::is_wallet_encrypted,
                routes::wallet::encrypt_wallet,
                routes::wallet::set_master_password,
                routes::wallet::download_wallet
            ],
        )
        .manage(std::sync::Mutex::new(tx))
        .manage(std::sync::Mutex::new(rx_server_route_responses_from_thread))
        .manage(peer_set) // Add the async peer set to Rocket's managed state
        .attach(CORS)
        .launch()
        .await
        .expect("Failed To Create Server");
}

// Updated function to start peer set thread with async networking
async fn start_peer_set_thread_with_async(
    _tx: &mpsc::Sender<std::collections::HashMap<String, String>>,
    _rx: mpsc::Receiver<std::collections::HashMap<String, String>>,
    peer_set: SharedPeerSet,
) {
    // Add initial seed peers
    let seed_peers = vec![
        "86.105.224.48:21841",
        "31.204.159.145:21841",
        "144.2.106.163:21841",
    ];

    for peer_ip in seed_peers {
        if let Ok(addr) = peer_ip.parse() {
            match peer_set.add_peer(addr, "seed-peer").await {
                Ok(peer_id) => {
                    info!("Added seed peer: {} ({})", peer_id, peer_ip);
                }
                Err(e) => {
                    logger::error!("Failed to add seed peer {}: {}", peer_ip, e);
                }
            }
        } else {
            logger::error!("Invalid seed peer address: {}", peer_ip);
        }
    }

    // Start the peer management tasks
    let peer_set_clone = peer_set.clone();
    tokio::spawn(async move {
        peer_loop::start_async_peer_management(peer_set_clone).await;
    });

    info!(
        "Async peer management system started with {} initial peers",
        peer_set.get_peer_count()
    );
}
