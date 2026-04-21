use tokio::net::{TcpListener, TcpStream};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use std::net::SocketAddr;
use tokio::sync::mpsc::UnboundedSender;
use crate::AppEvent;

pub async fn start_tcp_server(tx: UnboundedSender<AppEvent>, room_key: String) -> u16 {
    let listener = TcpListener::bind("0.0.0.0:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    
    let key = room_key.clone();
    tokio::spawn(async move {
        loop {
            if let Ok((stream, _)) = listener.accept().await {
                let tx_clone = tx.clone();
                let key_clone = key.clone();
                tokio::spawn(handle_connection(stream, tx_clone, key_clone));
            }
        }
    });
    port
}

async fn handle_connection(mut stream: TcpStream, tx: UnboundedSender<AppEvent>, room_key: String) {
    let mut len_buf = [0u8; 4];
    loop {
        if stream.read_exact(&mut len_buf).await.is_err() {
            break;
        }
        let len = u32::from_be_bytes(len_buf) as usize;
        let mut buf = vec![0u8; len];
        if stream.read_exact(&mut buf).await.is_err() {
            break;
        }
        
        // Decrypt
        let decrypted = match crate::crypto::decrypt_message(&room_key, &buf) {
            Some(d) => d,
            None => continue,
        };
        
        // Deserialize
        if let Ok(msg) = bincode::deserialize::<crate::state::ChatMessage>(&decrypted) {
            let _ = tx.send(AppEvent::MessageReceived(msg));
        }
    }
}

pub async fn send_message(target: SocketAddr, msg: crate::state::ChatMessage, room_key: &str) -> std::io::Result<()> {
    let mut stream = TcpStream::connect(target).await?;
    let payload = bincode::serialize(&msg).unwrap();
    let encrypted = match crate::crypto::encrypt_message(room_key, &payload) {
        Some(e) => e,
        None => return Err(std::io::Error::new(std::io::ErrorKind::Other, "Encryption failed")),
    };
    
    let len = encrypted.len() as u32;
    stream.write_all(&len.to_be_bytes()).await?;
    stream.write_all(&encrypted).await?;
    Ok(())
}
