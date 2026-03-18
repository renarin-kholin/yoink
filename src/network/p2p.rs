use crate::state::Message;
use libp2p::{
    futures::StreamExt,
    gossipsub, mdns,
    swarm::{NetworkBehaviour, SwarmEvent},
    yamux,
};
use serde::{Deserialize, Serialize};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::mpsc;

#[derive(Error, Debug)]
pub enum P2pError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("Multiaddr error: {0}")]
    Multiaddr(#[from] libp2p::multiaddr::Error),
    #[error("Noise error: {0}")]
    Noise(#[from] libp2p::noise::Error),
    #[error("Behaviour error")]
    Behaviour(String),
    #[error("Transport error: {0}")]
    Transport(String),
}

#[derive(Clone)]
pub struct P2pServiceConfig {
    pub username: String,
}

pub struct P2pService {
    pub config: P2pServiceConfig,
    command_tx: mpsc::UnboundedSender<P2pCommand>,
    event_rx: mpsc::UnboundedReceiver<P2pEvent>,
}

#[derive(Debug)]
pub enum P2pCommand {
    SendMessage(String),
    Shutdown,
}

#[derive(Debug, Clone)]
pub enum P2pEvent {
    MessageReceived(Message),
    PeerConnected(String),
    PeerDisconnected(String),
    Listening(Vec<String>),
    PeerJoined { peer_id: String, username: String },
}

impl P2pService {
    pub fn new(username: String) -> Result<Self, P2pError> {
        let (command_tx, command_rx) = mpsc::unbounded_channel();
        let (event_tx, event_rx) = mpsc::unbounded_channel();

        let config = P2pServiceConfig {
            username: username.clone(),
        };

        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("Failed to create runtime");

            rt.block_on(async move {
                if let Err(e) = run_p2p(command_rx, event_tx, username).await {
                    tracing::error!("P2P error: {}", e);
                }
            });
        });

        Ok(Self {
            config,
            command_tx,
            event_rx,
        })
    }

    pub fn send_message(&self, content: String) -> Result<(), P2pError> {
        self.command_tx
            .send(P2pCommand::SendMessage(content))
            .map_err(|_| P2pError::Behaviour("Channel closed".into()))
    }

    pub fn try_recv_event(&mut self) -> Option<P2pEvent> {
        self.event_rx.try_recv().ok()
    }
}

#[derive(NetworkBehaviour)]
struct ChatBehavior {
    gossipsub: gossipsub::Behaviour,
    mdns: mdns::tokio::Behaviour,
}

const TOPIC: &str = "yoink-chat";

#[derive(Serialize, Deserialize)]
enum ChatMessage {
    UserMessage {
        content: String,
        sender_name: String,
    },
    Join {
        username: String,
    },
    Leave {
        username: String,
    },
}

async fn run_p2p(
    mut command_rx: mpsc::UnboundedReceiver<P2pCommand>,
    event_tx: mpsc::UnboundedSender<P2pEvent>,
    username: String,
) -> Result<(), P2pError> {
    let mut swarm = libp2p::SwarmBuilder::with_new_identity()
        .with_tokio()
        .with_tcp(
            libp2p::tcp::Config::default(),
            libp2p::noise::Config::new,
            yamux::Config::default,
        )?
        .with_quic()
        .with_behaviour(|key| {
            let gossipsub_config = gossipsub::ConfigBuilder::default()
                .heartbeat_interval(Duration::from_secs(1))
                .validation_mode(gossipsub::ValidationMode::Strict)
                .message_id_fn(|msg: &gossipsub::Message| {
                    let mut s = DefaultHasher::new();
                    msg.data.hash(&mut s);
                    gossipsub::MessageId::from(s.finish().to_string())
                })
                .duplicate_cache_time(Duration::from_secs(2))
                .build()
                .map_err(|e| std::io::Error::other(e.to_string()))?;

            let gossipsub = gossipsub::Behaviour::new(
                gossipsub::MessageAuthenticity::Signed(key.clone()),
                gossipsub_config,
            )?;

            let mdns =
                mdns::tokio::Behaviour::new(mdns::Config::default(), key.public().to_peer_id())?;

            Ok(ChatBehavior { gossipsub, mdns })
        })
        .map_err(|e| P2pError::Behaviour(e.to_string()))?
        .build();

    let topic = gossipsub::IdentTopic::new(TOPIC);
    swarm
        .behaviour_mut()
        .gossipsub
        .subscribe(&topic)
        .map_err(|e| P2pError::Behaviour(e.to_string()))?;

    swarm
        .listen_on("/ip4/0.0.0.0/udp/0/quic-v1".parse().unwrap())
        .map_err(|e| P2pError::Transport(e.to_string()))?;
    swarm
        .listen_on("/ip4/0.0.0.0/tcp/0".parse().unwrap())
        .map_err(|e| P2pError::Transport(e.to_string()))?;

    let local_peer_id = swarm.local_peer_id().to_string();
    tracing::info!("Local peer ID: {}", local_peer_id);

    let join_msg = ChatMessage::Join {
        username: username.clone(),
    };
    let data = serde_json::to_vec(&join_msg).unwrap();
    tracing::info!("Broadcasting join message for user: {}", username);
    let _ = swarm.behaviour_mut().gossipsub.publish(topic.clone(), data);

    loop {
        tokio::select! {
            Some(cmd) = command_rx.recv() => {
                match cmd {
                    P2pCommand::SendMessage(content) => {
                        let msg = ChatMessage::UserMessage {
                            content,
                            sender_name: username.clone(),
                        };
                        let data = serde_json::to_vec(&msg).unwrap();
                        if let Err(e) = swarm.behaviour_mut().gossipsub.publish(topic.clone(), data) {
                            tracing::error!("Publish error: {:?}", e);
                        }
                    }
                    P2pCommand::Shutdown => {
                        let leave_msg = ChatMessage::Leave {
                            username: username.clone(),
                        };
                        let data = serde_json::to_vec(&leave_msg).unwrap();
                        let _ = swarm.behaviour_mut().gossipsub.publish(topic.clone(), data);
                        break;
                    }
                }
            }
            event = swarm.select_next_some() => {
                match event {
                    SwarmEvent::Behaviour(ChatBehaviorEvent::Mdns(mdns::Event::Discovered(list))) => {
                        for (peer_id, _) in list {
                            tracing::info!("Discovered peer via mdns: {}", peer_id);
                            swarm.behaviour_mut().gossipsub.add_explicit_peer(&peer_id);
                            let sent = event_tx.send(P2pEvent::PeerConnected(peer_id.to_string())).is_ok();
                            tracing::debug!("PeerConnected event sent: {}", sent);
                        }
                    }
                    SwarmEvent::Behaviour(ChatBehaviorEvent::Mdns(mdns::Event::Expired(list))) => {
                        for (peer_id, _) in list {
                            tracing::info!("Expired peer: {}", peer_id);
                            swarm.behaviour_mut().gossipsub.remove_explicit_peer(&peer_id);
                            let _ = event_tx.send(P2pEvent::PeerDisconnected(peer_id.to_string()));
                        }
                    }
                    SwarmEvent::Behaviour(ChatBehaviorEvent::Gossipsub(gossipsub::Event::Message {
                        propagation_source: peer_id,
                        message,
                        ..
                    })) => {
                        if let Ok(chat_msg) = serde_json::from_slice::<ChatMessage>(&message.data) {
                            match chat_msg {
                                ChatMessage::UserMessage { content, sender_name } => {
                                    if sender_name != username {
                                        let msg = Message::from_peer(sender_name, peer_id.to_string(), content);
                                        let _ = event_tx.send(P2pEvent::MessageReceived(msg));
                                    }
                                }
                                ChatMessage::Join { username: join_username } => {
                                    let peer_id_str = peer_id.to_string();
                                    if peer_id_str != local_peer_id {
                                        tracing::info!("Received join from peer: {} ({})", join_username, peer_id_str);
                                        let msg = Message::join(join_username.clone(), peer_id_str.clone());
                                        let peer_joined_sent = event_tx.send(P2pEvent::PeerJoined {
                                            peer_id: peer_id_str.clone(),
                                            username: join_username.clone(),
                                        }).is_ok();
                                        let msg_sent = event_tx.send(P2pEvent::MessageReceived(msg)).is_ok();
                                        tracing::debug!("PeerJoined sent: {}, MessageReceived sent: {}", peer_joined_sent, msg_sent);
                                    }
                                }
                                ChatMessage::Leave { username: leave_username } => {
                                    let peer_id_str = peer_id.to_string();
                                    if peer_id_str != local_peer_id {
                                        let msg = Message::leave(leave_username, peer_id_str);
                                        let _ = event_tx.send(P2pEvent::MessageReceived(msg));
                                    }
                                }
                            }
                        }
                    }
                    SwarmEvent::NewListenAddr { address, .. } => {
                        let _ = event_tx.send(P2pEvent::Listening(vec![address.to_string()]));
                    }
                    _ => {}
                }
            }
        }
    }

    Ok(())
}
