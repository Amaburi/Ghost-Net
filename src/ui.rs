use ratatui::{
    backend::CrosstermBackend,
    layout::{Constraint, Direction, Layout},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, List, ListItem, Paragraph, Wrap},
    Terminal,
};
use crossterm::{
    event::{self, Event, KeyCode, EventStream},
    execute,
    terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen},
};
use futures::StreamExt;
use std::io;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use std::time::{Duration, Instant};
use chrono::Local;

use crate::state::{AppState, Peer};
use crate::AppEvent;

pub async fn run_ui(
    username: String,
    room_key: String,
    my_peer_id: u64,
    my_status: std::sync::Arc<std::sync::RwLock<String>>,
    tx: UnboundedSender<AppEvent>,
    mut rx: UnboundedReceiver<AppEvent>,
) -> Result<(), Box<dyn std::error::Error>> {
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let mut state = AppState::new(username, room_key, my_peer_id, my_status);
    let mut reader = EventStream::new();
    let mut tick_interval = tokio::time::interval(Duration::from_millis(250));

    loop {
        terminal.draw(|f| draw_ui(f, &state))?;

        if state.should_quit {
            // Send instantaneous "Offline" death-rattle UDP packet
            if let Ok(socket) = std::net::UdpSocket::bind("0.0.0.0:0") {
                let _ = socket.set_broadcast(true);
                #[derive(serde::Serialize)]
                struct Beacon {
                    peer_id: u64,
                    username: String,
                    tcp_port: u16,
                    status: String,
                }
                let payload = bincode::serialize(&Beacon {
                    peer_id: state.my_peer_id,
                    username: state.username.clone(),
                    tcp_port: 0,
                    status: "Offline".to_string(),
                }).unwrap_or_default();
                let _ = socket.send_to(&payload, "255.255.255.255:5555");
            }
            break;
        }

        tokio::select! {
            _ = tick_interval.tick() => {
                let _ = tx.send(AppEvent::Tick);
            }
            Some(Ok(Event::Key(key))) = reader.next() => {
                let _ = tx.send(AppEvent::UIKeyPress(key));
            }
            Some(event) = rx.recv() => {
                match event {
                    AppEvent::Tick => {
                        state.cleanup_dead_peers();
                    }
                    AppEvent::UIKeyPress(key) => {
                        handle_key(&mut state, key, &tx).await;
                    }
                    AppEvent::PeerFound { peer_id, username, tcp_addr, status } => {
                        if status == "Offline" {
                            state.peers.remove(&peer_id);
                            if let Some(pos) = state.peer_list.iter().position(|x| *x == peer_id) {
                                state.peer_list.remove(pos);
                            }
                            if state.selected_peer_idx >= state.peer_list.len() && !state.peer_list.is_empty() {
                                state.selected_peer_idx = state.peer_list.len() - 1;
                            }
                        } else {
                            if !state.peers.contains_key(&peer_id) {
                                state.peer_list.push(peer_id);
                            }
                            state.peers.insert(peer_id, Peer {
                                id: peer_id,
                                name: username,
                                tcp_addr,
                                last_seen: Instant::now(),
                                status,
                            });
                        }
                    }
                    AppEvent::MessageReceived(mut msg) => {
                        let mut should_add_to_history = true;
                        
                        if let crate::state::PayloadType::FileTransfer { filename, file_data, is_last } = &msg.payload {
                            use std::io::Write;
                            if let Ok(mut file) = std::fs::OpenOptions::new().create(true).append(true).open(filename) {
                                let _ = file.write_all(file_data);
                            }
                            if *is_last {
                                msg.payload = crate::state::PayloadType::Text(format!("📁 File received and saved as: {}", filename));
                            } else {
                                should_add_to_history = false;
                            }
                        }
                        
                        if should_add_to_history {
                            state.messages.entry(msg.peer_id).or_insert_with(Vec::new).push(msg);
                            state.save_history();
                        }
                    }
                    AppEvent::SendInput => {
                        if !state.input.is_empty() && state.selected_peer_idx < state.peer_list.len() {
                            let peer_id = state.peer_list[state.selected_peer_idx];
                            if let Some(peer) = state.peers.get(&peer_id) {
                                let time_now = Local::now().timestamp();
                                let input = state.input.clone();
                                state.input.clear();
                                
                                if input.starts_with("/status ") {
                                    let new_status = input.replace("/status ", "");
                                    *state.my_status.write().unwrap() = new_status;
                                    continue;
                                } else if input.starts_with("/send ") {
                                    let filepath = input.replace("/send ", "");
                                    if let Ok(mut file) = std::fs::File::open(&filepath) {
                                        use std::io::Read;
                                        let filename = std::path::Path::new(&filepath).file_name().unwrap().to_string_lossy().to_string();
                                        
                                        let room_key = state.room_key.clone();
                                        let target = peer.tcp_addr;
                                        let author = state.username.clone();
                                        let my_peer_id = state.my_peer_id;
                                        
                                        tokio::spawn(async move {
                                            let mut buffer = [0; 65536]; // 64KB chunks
                                            loop {
                                                let bytes_read = file.read(&mut buffer).unwrap_or(0);
                                                let is_last = bytes_read < 65536;
                                                
                                                let msg = crate::state::ChatMessage {
                                                    peer_id: my_peer_id,
                                                    author: author.clone(),
                                                    timestamp: time_now,
                                                    payload: crate::state::PayloadType::FileTransfer {
                                                        filename: filename.clone(),
                                                        file_data: buffer[..bytes_read].to_vec(),
                                                        is_last,
                                                    }
                                                };
                                                
                                                let _ = crate::network::send_message(target, msg, &room_key).await;
                                                if is_last {
                                                    break;
                                                }
                                            }
                                        });
                                        
                                        let msg = crate::state::ChatMessage {
                                            peer_id: state.my_peer_id,
                                            author: state.username.clone(),
                                            timestamp: time_now,
                                            payload: crate::state::PayloadType::Text(format!("📁 Sent file: {}", filepath)),
                                        };
                                        state.messages.entry(peer_id).or_insert_with(Vec::new).push(msg);
                                        state.save_history();
                                        continue;
                                    } else {
                                        // File not found error pseudo-message
                                        let msg = crate::state::ChatMessage {
                                            peer_id: state.my_peer_id,
                                            author: "System".to_string(),
                                            timestamp: time_now,
                                            payload: crate::state::PayloadType::Text("❌ File not found!".to_string()),
                                        };
                                        state.messages.entry(peer_id).or_insert_with(Vec::new).push(msg);
                                        continue;
                                    }
                                }
                                
                                let msg = crate::state::ChatMessage {
                                    peer_id: state.my_peer_id,
                                    author: state.username.clone(),
                                    timestamp: time_now,
                                    payload: crate::state::PayloadType::Text(input),
                                };
                                
                                state.messages.entry(peer_id).or_insert_with(Vec::new).push(msg.clone());
                                state.save_history();
                                
                                let target = peer.tcp_addr;
                                let room_key = state.room_key.clone();
                                
                                tokio::spawn(async move {
                                    let _ = crate::network::send_message(target, msg, &room_key).await;
                                });
                            }
                        }
                    }
                }
            }
        }
    }

    disable_raw_mode()?;
    execute!(terminal.backend_mut(), LeaveAlternateScreen)?;
    terminal.show_cursor()?;
    Ok(())
}

async fn handle_key(state: &mut AppState, key: crossterm::event::KeyEvent, tx: &UnboundedSender<AppEvent>) {
    match key.code {
        KeyCode::Char('c') if key.modifiers.contains(crossterm::event::KeyModifiers::CONTROL) => {
            state.should_quit = true;
        }
        KeyCode::Esc => {
            state.should_quit = true;
        }
        KeyCode::Up => {
            if state.selected_peer_idx > 0 {
                state.selected_peer_idx -= 1;
            }
        }
        KeyCode::Down => {
            if state.selected_peer_idx + 1 < state.peer_list.len() {
                state.selected_peer_idx += 1;
            }
        }
        KeyCode::Enter => {
            let _ = tx.send(AppEvent::SendInput);
        }
        KeyCode::Backspace => {
            let _ = state.input.pop();
        }
        KeyCode::Char(c) => {
            state.input.push(c);
        }
        _ => {}
    }
}

fn draw_ui(f: &mut ratatui::Frame, state: &AppState) {
    let chunks = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(30), Constraint::Percentage(70)].as_ref())
        .split(f.area());

    // Left Sidebar (Peers)
    let peer_items: Vec<ListItem> = state.peer_list.iter().enumerate().map(|(i, &id)| {
        if let Some(peer) = state.peers.get(&id) {
            let style = if i == state.selected_peer_idx {
                Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)
            } else {
                Style::default().fg(Color::White)
            };
            
            let status_color = match peer.status.as_str() {
                "Online" => Color::Green,
                "Away" => Color::Yellow,
                "Do Not Disturb" | "Busy" => Color::Red,
                _ => Color::Cyan,
            };
            
            ListItem::new(Line::from(vec![
                Span::styled(format!("👤 {} ", peer.name), style),
                Span::styled(format!("[{}]", peer.status), Style::default().fg(status_color)),
            ]))
        } else {
            ListItem::new(Line::from("Unknown"))
        }
    }).collect();

    let peers_list = List::new(peer_items)
        .block(Block::default().borders(Borders::ALL).title("Lobby").style(Style::default().fg(Color::Cyan)));
    f.render_widget(peers_list, chunks[0]);

    // Right Side (Chat & Input)
    let right_chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Min(3), Constraint::Length(3)].as_ref())
        .split(chunks[1]);

    // Chat History
    let mut chat_lines = Vec::new();
    if state.selected_peer_idx < state.peer_list.len() {
        let peer_id = state.peer_list[state.selected_peer_idx];
        if let Some(msgs) = state.messages.get(&peer_id) {
            for m in msgs {
                use chrono::TimeZone;
                let dt = Local.timestamp_opt(m.timestamp, 0).unwrap();
                let time_str = dt.format("%H:%M:%S").to_string();
                
                let is_me = m.peer_id == state.my_peer_id;
                let author_color = if m.author == "System" {
                    Color::Red 
                } else if is_me { 
                    Color::LightGreen 
                } else { 
                    Color::LightBlue 
                };
                
                let body_text = match &m.payload {
                    crate::state::PayloadType::Text(t) => t.clone(),
                    crate::state::PayloadType::FileTransfer { filename, .. } => format!("📁 Receiving chunks for: {}...", filename),
                };
                
                let line = Line::from(vec![
                    Span::styled(format!("[{}] ", time_str), Style::default().fg(Color::DarkGray)),
                    Span::styled(format!("{}: ", m.author), Style::default().fg(author_color).add_modifier(Modifier::BOLD)),
                    Span::raw(body_text),
                ]);
                chat_lines.push(line);
            }
        }
    }

    let text_height = chat_lines.len() as u16;
    let box_height = right_chunks[0].height.saturating_sub(2);
    let scroll = if text_height > box_height {
        text_height - box_height
    } else {
        0
    };

    let chat_box = Paragraph::new(chat_lines)
        .block(Block::default().borders(Borders::ALL).title("Encrypted Chat (PrivateRoom: Active)").style(Style::default().fg(Color::Green)))
        .wrap(Wrap { trim: true })
        .scroll((scroll, 0));
    f.render_widget(chat_box, right_chunks[0]);

    // Input Box
    let my_status = state.my_status.read().unwrap();
    let title_str = format!("Typing as {} [{}]... (/status <msg>, /send <path>)", state.username, my_status);
    let input_box = Paragraph::new(state.input.as_str())
        .block(Block::default().borders(Borders::ALL).title(title_str).style(Style::default().fg(Color::White)));
    f.render_widget(input_box, right_chunks[1]);
}
