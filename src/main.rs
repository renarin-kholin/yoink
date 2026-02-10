use std::{
    fmt::Display,
    hash::{DefaultHasher, Hash, Hasher},
    time::{Duration, SystemTime, UNIX_EPOCH},
    vec,
};

use libp2p::{
    BehaviourBuilderError, TransportError,
    futures::StreamExt,
    gossipsub, mdns, noise,
    swarm::{NetworkBehaviour, SwarmEvent},
    tcp, yamux,
};
use serde::{Deserialize, Serialize};
use tokio::{
    select,
    sync::mpsc::{UnboundedReceiver, UnboundedSender},
};
use tracing_subscriber::EnvFilter;
use xilem::{
    EventLoop, WidgetView, WindowOptions, Xilem,
    masonry::properties::types::AsUnit,
    view::{
        Axis, CrossAxisAlignment, FlexExt, FlexSpacer, button, flex, flex_col, flex_row, label,
        portal, prose, text_input, worker,
    },
    winit::error::EventLoopError,
};
use xilem_core::{MessageProxy, fork};
#[derive(Default)]
enum CurrentState {
    Disconnected,
    Connecting(Identifier),
    #[default]
    Connected,
}
#[derive(NetworkBehaviour)]
struct MyBehavior {
    gossipsub: gossipsub::Behaviour,
    mdns: mdns::tokio::Behaviour,
}
struct Messenger {
    c_message: Message,
    messages: Vec<Message>,
    current_state: CurrentState,
    c_other_identifier: Identifier,
    message_sender: Option<UnboundedSender<Communication>>,
}
impl Messenger {
    fn new() -> Self {
        Self {
            c_message: Message::default(),
            messages: vec![],
            current_state: CurrentState::default(),
            c_other_identifier: Identifier::default(),
            message_sender: None,
        }
    }
}

impl Messenger {
    pub fn connnect(&mut self) {
        todo!()
    }
    pub fn send_message(&mut self) {
        if self.c_message.content.trim() != ""
            && let Some(sender) = &self.message_sender
        {
            self.c_message.prepare();
            if let Ok(_sent) = sender.send(Communication::SendMessage(self.c_message.clone())) {
                self.messages.push(self.c_message.clone());
                self.c_message = Default::default();
            }
        }
    }
    pub fn receive_message(&mut self, message: Message) {
        self.messages.push(message);
    }
}

type Identifier = String;
#[derive(Clone, Default, Debug, Serialize, Deserialize)]
enum User {
    #[default]
    You,
    Other(Identifier),
}
impl Display for User {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::You => write!(f, "You"),
            Self::Other(identifier) => write!(f, "{}", identifier),
        }
    }
}
#[derive(Serialize, Deserialize, Debug, Clone)]
struct MessageTime(Duration);
impl Default for MessageTime {
    fn default() -> Self {
        let start = SystemTime::now();
        MessageTime(start.duration_since(UNIX_EPOCH).unwrap())
    }
}

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
struct Message {
    content: String,
    user: User,
    timestamp: MessageTime,
}

impl Display for Message {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.user, self.content)
    }
}
impl Message {
    //Updates the timestamp before sending
    fn prepare(&mut self) {
        self.timestamp = MessageTime::default();
    }
}

fn message_view(msg: Message) -> impl WidgetView<Messenger> + use<> {
    flex_row(
        prose(msg.to_string())
            .text_alignment(xilem::TextAlign::Start)
            .flex(CrossAxisAlignment::Fill),
    )
    .must_fill_major_axis(true)
}
fn message_send_view(data: &mut Messenger) -> impl WidgetView<Messenger> + use<> {
    let button_label = label("Send".to_string());
    flex(
        Axis::Horizontal,
        (
            FlexSpacer::Fixed(20.px()),
            text_input(
                data.c_message.content.clone(),
                |state: &mut Messenger, message: String| {
                    state.c_message.content = message;
                },
            )
            .on_enter(|state: &mut Messenger, _message: String| state.send_message())
            .flex(1.0),
            button(button_label, |c: &mut Messenger| c.send_message()),
            FlexSpacer::Fixed(20.px()),
        ),
    )
}

fn connect_view(data: &mut Messenger) -> impl WidgetView<Messenger> + use<> {
    let button_label = label("Connect".to_string());
    flex(
        Axis::Horizontal,
        (
            FlexSpacer::Fixed(20.px()),
            text_input(
                data.c_other_identifier.clone(),
                |state: &mut Messenger, identifier: String| {
                    state.c_other_identifier = identifier;
                },
            )
            .on_enter(|state: &mut Messenger, _sdp: String| state.connnect())
            .flex(1.0),
            button(button_label, |c: &mut Messenger| c.connnect()),
            FlexSpacer::Fixed(20.px()),
        ),
    )
}
fn connecting_view() -> impl WidgetView<Messenger> + use<> {
    label("Connecting".to_string())
}
fn ui_poll(data: &mut Messenger, cmd: Communication) {
    match cmd {
        Communication::ReceiveMessage(message) => {
            println!("Received a message");
            data.receive_message(message.clone());
        }
        _ => {
            todo!()
        }
    }
}
fn app_logic(data: &mut Messenger) -> impl WidgetView<Messenger> + use<> {
    let message_box = flex_col(
        data.messages
            .iter()
            .map(|msg| message_view(msg.clone()))
            .collect::<Vec<_>>(),
    );
    flex(
        Axis::Vertical,
        (
            fork(
                flex_col(portal(message_box))
                    .must_fill_major_axis(true)
                    .flex(1.0),
                worker(
                    |proxy, rx: UnboundedReceiver<Communication>| async move {
                        tokio::task::spawn(async move {
                            let proxy = proxy.clone();
                            let err = communication_handler(proxy, rx).await;
                            if let Err(_err) = err {
                                todo!();
                            }
                        });
                    },
                    |state: &mut Messenger, sender: UnboundedSender<Communication>| {
                        state.message_sender = Some(sender);
                    },
                    ui_poll,
                ),
            ),
            match &data.current_state {
                CurrentState::Disconnected => connect_view(data).into_any_flex(),
                CurrentState::Connecting(_sdp) => connecting_view().into_any_flex(),
                CurrentState::Connected => message_send_view(data).into_any_flex(),
            },
        ),
    )
}
#[derive(Debug)]
enum Communication {
    SendMessage(Message),
    ReceiveMessage(Message),
    NewPeer(Identifier),
    PeerLeft(Identifier),
    Listening(String),
}

async fn communication_handler(
    proxy: MessageProxy<Communication>,
    mut net_rx: UnboundedReceiver<Communication>,
) -> Result<(), AppError> {
    let mut swarm = libp2p::SwarmBuilder::with_new_identity()
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            noise::Config::new,
            yamux::Config::default,
        )?
        .with_quic()
        .with_behaviour(|key| {
            let message_id_fn = |message: &gossipsub::Message| {
                let mut s = DefaultHasher::new();
                message.data.hash(&mut s);
                gossipsub::MessageId::from(s.finish().to_string())
            };
            let gossipsub_config = gossipsub::ConfigBuilder::default()
                .heartbeat_interval(Duration::from_secs(10))
                .validation_mode(gossipsub::ValidationMode::Strict)
                .message_id_fn(message_id_fn)
                .duplicate_cache_time(Duration::from_secs(2))
                .build()
                .map_err(tokio::io::Error::other)?;
            let gossipsub = gossipsub::Behaviour::new(
                gossipsub::MessageAuthenticity::Signed(key.clone()),
                gossipsub_config,
            )?;
            let mdns =
                mdns::tokio::Behaviour::new(mdns::Config::default(), key.public().to_peer_id())?;
            Ok(MyBehavior { gossipsub, mdns })
        })?
        .build();
    let topic = gossipsub::IdentTopic::new("chaos");
    let _subscribed = swarm.behaviour_mut().gossipsub.subscribe(&topic);
    swarm.listen_on("/ip4/0.0.0.0/udp/0/quic-v1".parse()?)?;
    swarm.listen_on("/ip4/0.0.0.0/tcp/0".parse()?)?;

    loop {
        select! {
            Some(Communication::SendMessage(msg)) = net_rx.recv() => {
                    if let Err(e) = swarm.behaviour_mut().gossipsub.publish(topic.clone(), serde_json::to_vec(&msg)?) {
                        println!("Public err: {:?}", e);
                    }
            }
            event = swarm.select_next_some() => match event {
                SwarmEvent::Behaviour(MyBehaviorEvent::Mdns(mdns::Event::Discovered(list))) => {
                    for(peer_id, _multiaddr) in list {
                        println!("mDNS discovered a new peer: {peer_id}");
                        swarm.behaviour_mut().gossipsub.add_explicit_peer(&peer_id);
                    }
                },
                SwarmEvent::Behaviour(MyBehaviorEvent::Mdns(mdns::Event::Expired(list))) =>{
                    for(peer_id, _multiaddr) in list {
                        println!("mDNS discover peer has expired: {peer_id}");
                        swarm.behaviour_mut().gossipsub.remove_explicit_peer(&peer_id);
                    }

                },
                SwarmEvent::Behaviour(MyBehaviorEvent::Gossipsub(gossipsub::Event::Message {
                    propagation_source: peer_id,
                    message_id: id,
                    message
                })) => {
                    let mut msg: Message = serde_json::from_slice(&message.data)?;
                    msg.user = User::
                        Other(peer_id.to_string())
                    ;

                    let _sent = proxy.message(Communication::ReceiveMessage(msg));
                    println!("Got message: {}, id: {} from peer: {}", String::from_utf8_lossy(&message.data), id, peer_id);
                },
                SwarmEvent::NewListenAddr {address, ..} => {
                    println!("Local node is listening on {address}");
                }
                _ => {}
            }
        }
    }
}

#[derive(thiserror::Error, Debug)]
pub enum AppError {
    #[error("Event loop error")]
    EventLoopError(#[from] EventLoopError),
    #[error("Noise error")]
    NoiseError(#[from] libp2p::noise::Error),
    #[error("IO Error")]
    IOError(#[from] tokio::io::Error),
    #[error(transparent)]
    BehaviourBuilderError(#[from] BehaviourBuilderError),
    #[error(transparent)]
    TransportError(#[from] TransportError<std::io::Error>),
    #[error(transparent)]
    MultiAddrError(#[from] libp2p::multiaddr::Error),
    #[error(transparent)]
    SerializationError(#[from] serde_json::Error),
}
fn main() -> Result<(), AppError> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .try_init();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let app = Xilem::new_simple_with_tokio(
        Messenger::new(),
        app_logic,
        WindowOptions::new("Messenger"),
        rt.into(),
    );
    app.run_in(EventLoop::with_user_event())?;
    Ok(())
}
