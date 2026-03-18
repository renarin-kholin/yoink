use serde::{Deserialize, Serialize};
use std::fmt::Display;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Sender {
    #[default]
    Me,
    Peer(String),
}

impl Display for Sender {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Me => write!(f, "You"),
            Self::Peer(id) => write!(f, "{}", id),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    pub content: String,
    pub sender: Sender,
    pub timestamp: Duration,
}

impl Message {
    pub fn new(content: String, sender: Sender) -> Self {
        Self {
            content,
            sender,
            timestamp: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default(),
        }
    }

    pub fn from_peer(peer_id: String, content: String) -> Self {
        Self::new(content, Sender::Peer(peer_id))
    }

    pub fn from_me(content: String) -> Self {
        Self::new(content, Sender::Me)
    }
}

impl Display for Message {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.sender, self.content)
    }
}
