# Ghost-Net 👻

**Ghost-Net** is a decentralized, peer-to-peer (P2P) terminal chat application for local networks. Features auto-discovery, end-to-end encryption, and a modern interactive TUI.

## 🚀 Features
- **Zero Config Discovery:** Uses UDP broadcasting to automatically find peers on the same Wi-Fi/LAN.
- **E2E Encryption:** All chats are encrypted using `AES-GCM-256` matching your Room Key.  
- **Dynamic Peer Tracking:** Automatically pruning peers when they disconnect.
- **Interactive TUI:** Built with `ratatui` & `crossterm` for a sleek hacker-like terminal interface.

## 🛠️ Usage

To launch Ghost-Net, navigate to the folder and pass your chosen **Username** and the **Room Key**. Only participants with the same exact Room Key can read your messages.

```sh
cargo run --bin ghostnet <USERNAME> <ROOM_KEY>
```

**Example:**
```sh
# Terminal A (Alice)
cargo run --bin ghostnet Alice SecureRoom123

# Terminal B (Bob) - Same LAN
cargo run --bin ghostnet Bob SecureRoom123
```

### Controls 🎮
- **Up / Down Arrays:** Select a peer from the Lobby.
- **Enter:** Send the typed message to the selected peer.
- **Esc / Ctrl-C:** Exit the chat room safely. 
