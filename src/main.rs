pub mod state;
pub mod crypto;
pub mod discovery;
pub mod network;
pub mod ui;

use tokio::sync::mpsc;
use std::net::SocketAddr;
use state::ChatMessage;

#[derive(Debug)]
pub enum AppEvent {
    PeerFound {
        peer_id: u64,
        username: String,
        tcp_addr: SocketAddr,
        status: String,
    },
    MessageReceived(ChatMessage),
    SendInput,
    UIKeyPress(crossterm::event::KeyEvent),
    Tick,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Read command line arguments for initial testing (username, room_key)
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 3 {
        println!("Usage: ghostnet <username> <room_key>");
        return Ok(());
    }
    let username = args[1].clone();
    let room_key = args[2].clone();

    let my_peer_id = rand::random::<u64>();
    let my_status = std::sync::Arc::new(std::sync::RwLock::new("Online".to_string()));

    let (tx, rx) = mpsc::unbounded_channel::<AppEvent>();

    // Start network server
    let tcp_port = network::start_tcp_server(tx.clone(), room_key.clone()).await;

    // Start discovery
    discovery::start_discovery(my_peer_id, username.clone(), tcp_port, tx.clone(), my_status.clone()).await;

    // Run UI
    ui::run_ui(username, room_key, my_peer_id, my_status, tx, rx).await?;

    Ok(())
}
