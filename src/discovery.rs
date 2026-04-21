use serde::{Serialize, Deserialize};
use tokio::net::UdpSocket;
use std::sync::Arc;
use std::time::Duration;
use std::net::SocketAddr;
use tokio::sync::mpsc::UnboundedSender;
use crate::AppEvent;

#[derive(Serialize, Deserialize)]
struct Beacon {
    peer_id: u64,
    username: String,
    tcp_port: u16,
    status: String,
}

pub async fn start_discovery(my_peer_id: u64, username: String, tcp_port: u16, tx: UnboundedSender<AppEvent>, status_arc: Arc<std::sync::RwLock<String>>) {
    let sock = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::DGRAM,
        Some(socket2::Protocol::UDP),
    ).unwrap();
    
    // Set reuse options BEFORE binding so multiple local instances can listen on 5555
    sock.set_reuse_port(true).unwrap();
    sock.set_reuse_address(true).unwrap();
    sock.bind(&"0.0.0.0:5555".parse::<SocketAddr>().unwrap().into()).unwrap();
    sock.set_nonblocking(true).unwrap();
    
    let socket = UdpSocket::from_std(sock.into()).unwrap();
    
    socket.set_broadcast(true).unwrap();
    let socket = Arc::new(socket);

    let broadcast_addr: SocketAddr = "255.255.255.255:5555".parse().unwrap();

    // Beacon sender
    let sock_sender = socket.clone();
    let name_clone = username.clone();
    tokio::spawn(async move {
        loop {
            let status = status_arc.read().unwrap().clone();
            let payload = bincode::serialize(&Beacon {
                peer_id: my_peer_id,
                username: name_clone.clone(),
                tcp_port,
                status,
            }).unwrap();
            let _ = sock_sender.send_to(&payload, broadcast_addr).await;
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });

    // Listener
    let sock_receiver = socket;
    tokio::spawn(async move {
        let mut buf = [0u8; 1024];
        loop {
            if let Ok((len, addr)) = sock_receiver.recv_from(&mut buf).await {
                if let Ok(beacon) = bincode::deserialize::<Beacon>(&buf[..len]) {
                    if beacon.peer_id != my_peer_id {
                        let mut tcp_addr = addr;
                        tcp_addr.set_port(beacon.tcp_port);
                        let _ = tx.send(AppEvent::PeerFound {
                            peer_id: beacon.peer_id,
                            username: beacon.username,
                            tcp_addr,
                            status: beacon.status,
                        });
                    }
                }
            }
        }
    });
}
