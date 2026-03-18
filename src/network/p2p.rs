use crate::state::Message;
use libp2p::{
    futures::StreamExt,
    gossipsub, mdns,
    swarm::{NetworkBehaviour, SwarmEvent},
    yamux,
};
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

pub struct P2pService {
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
}

impl P2pService {
    pub fn new() -> Result<Self, P2pError> {
        let (command_tx, command_rx) = mpsc::unbounded_channel();
        let (event_tx, event_rx) = mpsc::unbounded_channel();

        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("Failed to create runtime");

            rt.block_on(async move {
                if let Err(e) = run_p2p(command_rx, event_tx).await {
                    tracing::error!("P2P error: {}", e);
                }
            });
        });

        Ok(Self {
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

async fn run_p2p(
    mut command_rx: mpsc::UnboundedReceiver<P2pCommand>,
    event_tx: mpsc::UnboundedSender<P2pEvent>,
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
                .heartbeat_interval(Duration::from_secs(10))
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
        .listen_on("/ip4/0.0.0.0/udp/0/quic-v1".parse()?)
        .map_err(|e| P2pError::Transport(e.to_string()))?;
    swarm
        .listen_on("/ip4/0.0.0.0/tcp/0".parse()?)
        .map_err(|e| P2pError::Transport(e.to_string()))?;

    loop {
        tokio::select! {
            Some(cmd) = command_rx.recv() => {
                match cmd {
                    P2pCommand::SendMessage(content) => {
                        let msg = Message::from_me(content);
                        let data = serde_json::to_vec(&msg)?;
                        if let Err(e) = swarm.behaviour_mut().gossipsub.publish(topic.clone(), data) {
                            tracing::error!("Publish error: {:?}", e);
                        }
                    }
                    P2pCommand::Shutdown => break,
                }
            }
            event = swarm.select_next_some() => {
                match event {
                    SwarmEvent::Behaviour(ChatBehaviorEvent::Mdns(mdns::Event::Discovered(list))) => {
                        for (peer_id, _) in list {
                            tracing::info!("Discovered peer: {}", peer_id);
                            swarm.behaviour_mut().gossipsub.add_explicit_peer(&peer_id);
                            let _ = event_tx.send(P2pEvent::PeerConnected(peer_id.to_string()));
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
                        if let Ok(msg) = serde_json::from_slice::<Message>(&message.data) {
                            let peer_msg = Message::from_peer(peer_id.to_string(), msg.content);
                            let _ = event_tx.send(P2pEvent::MessageReceived(peer_msg));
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
