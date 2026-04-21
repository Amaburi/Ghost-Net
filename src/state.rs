use serde::{Serialize, Deserialize};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Instant;
use std::fs;

#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum PayloadType {
    Text(String),
    FileTransfer { filename: String, file_data: Vec<u8>, is_last: bool },
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct ChatMessage {
    pub peer_id: u64,
    pub author: String,
    pub timestamp: i64,
    pub payload: PayloadType,
}

#[derive(Debug, Clone)]
pub struct Peer {
    pub id: u64,
    pub name: String,
    pub tcp_addr: SocketAddr,
    pub last_seen: Instant,
    pub status: String,
}

pub struct AppState {
    pub my_peer_id: u64,
    pub username: String,
    pub room_key: String,
    pub my_status: std::sync::Arc<std::sync::RwLock<String>>,
    pub peers: HashMap<u64, Peer>,
    pub peer_list: Vec<u64>,
    pub selected_peer_idx: usize,
    pub messages: HashMap<u64, Vec<ChatMessage>>,
    pub input: String,
    pub should_quit: bool,
    pub error_msg: Option<String>,
}

impl AppState {
    pub fn new(username: String, room_key: String, my_peer_id: u64, status_arc: std::sync::Arc<std::sync::RwLock<String>>) -> Self {
        let messages = match fs::read_to_string("chat_history.json") {
            Ok(data) => serde_json::from_str(&data).unwrap_or_default(),
            Err(_) => HashMap::new(),
        };

        Self {
            my_peer_id,
            username,
            room_key,
            my_status: status_arc,
            peers: HashMap::new(),
            peer_list: Vec::new(),
            selected_peer_idx: 0,
            messages,
            input: String::new(),
            should_quit: false,
            error_msg: None,
        }
    }

    pub fn save_history(&self) {
        if let Ok(json) = serde_json::to_string_pretty(&self.messages) {
            let _ = fs::write("chat_history.json", json);
        }
    }

    pub fn cleanup_dead_peers(&mut self) {
        let now = Instant::now();
        let dead_peers: Vec<u64> = self.peers.iter()
            .filter(|(_, p)| now.duration_since(p.last_seen).as_secs() > 10)
            .map(|(&id, _)| id)
            .collect();
        
        for id in dead_peers {
            self.peers.remove(&id);
            if let Some(pos) = self.peer_list.iter().position(|x| *x == id) {
                self.peer_list.remove(pos);
            }
        }
        if self.selected_peer_idx >= self.peer_list.len() && !self.peer_list.is_empty() {
            self.selected_peer_idx = self.peer_list.len() - 1;
        }
    }
}
