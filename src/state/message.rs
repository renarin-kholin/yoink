use serde::{Deserialize, Serialize};
use std::fmt::Display;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MessageKind {
    User,
    Join,
    Leave,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    pub content: String,
    pub sender_name: String,
    pub sender_id: String,
    pub is_me: bool,
    pub kind: MessageKind,
    pub timestamp: Duration,
}

impl Message {
    pub fn new(
        content: String,
        sender_name: String,
        sender_id: String,
        is_me: bool,
        kind: MessageKind,
    ) -> Self {
        Self {
            content,
            sender_name,
            sender_id,
            is_me,
            kind,
            timestamp: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default(),
        }
    }

    pub fn from_peer(sender_name: String, peer_id: String, content: String) -> Self {
        Self::new(content, sender_name, peer_id, false, MessageKind::User)
    }

    pub fn from_me(username: String, peer_id: String, content: String) -> Self {
        Self::new(content, username, peer_id, true, MessageKind::User)
    }

    pub fn join(sender_name: String, sender_id: String) -> Self {
        Self::new(
            format!("{} joined the chat", sender_name),
            sender_name,
            sender_id,
            false,
            MessageKind::Join,
        )
    }

    pub fn leave(sender_name: String, sender_id: String) -> Self {
        Self::new(
            format!("{} left the chat", sender_name),
            sender_name,
            sender_id,
            false,
            MessageKind::Leave,
        )
    }
}

impl Display for Message {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.sender_name, self.content)
    }
}
