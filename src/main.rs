use std::{
    fmt::Display,
    hash::{DefaultHasher, Hash, Hasher},
    time::{Duration, SystemTime, UNIX_EPOCH},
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

#[derive(Default, PartialEq)]
enum CurrentState {
    #[default]
    Disconnected,
    Connecting,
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
    status_line: String,
    peer_count: usize,
}

impl Messenger {
    fn new() -> Self {
        Self {
            c_message: Message::default(),
            messages: vec![],
            current_state: CurrentState::default(),
            c_other_identifier: String::new(),
            message_sender: None,
            status_line: "Not connected".to_owned(),
            peer_count: 0,
        }
    }

    pub fn connect(&mut self) {
        if self.current_state == CurrentState::Disconnected {
            self.current_state = CurrentState::Connecting;
            self.status_line = "Connecting…".to_owned();
        }
    }

    pub fn send_message(&mut self) {
        let trimmed = self.c_message.content.trim().to_owned();
        if trimmed.is_empty() {
            return;
        }
        if let Some(sender) = &self.message_sender {
            self.c_message.content = trimmed;
            self.c_message.prepare();
            if sender
                .send(Communication::SendMessage(self.c_message.clone()))
                .is_ok()
            {
                self.messages.push(self.c_message.clone());
                self.c_message = Message::default();
            }
        }
    }

    pub fn receive_message(&mut self, message: Message) {
        self.messages.push(message);
    }

    pub fn add_peer(&mut self, id: Identifier) {
        self.peer_count += 1;
        self.status_line = format!("{} peer(s) online", self.peer_count);
        if self.current_state == CurrentState::Connecting
            || self.current_state == CurrentState::Disconnected
        {
            self.current_state = CurrentState::Connected;
        }
        self.messages.push(Message::system(format!("{id} joined")));
    }

    pub fn remove_peer(&mut self, id: Identifier) {
        self.peer_count = self.peer_count.saturating_sub(1);
        self.status_line = if self.peer_count == 0 {
            "No peers online".to_owned()
        } else {
            format!("{} peer(s) online", self.peer_count)
        };
        self.messages.push(Message::system(format!("{id} left")));
    }

    pub fn mark_listening(&mut self, addr: String) {
        self.status_line = format!("Listening on {addr}");
        if self.current_state == CurrentState::Connecting {}
    }
}

type Identifier = String;

#[derive(Clone, Default, Debug, Serialize, Deserialize, PartialEq)]
enum User {
    #[default]
    You,
    Other(Identifier),
    System,
}

impl Display for User {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::You => write!(f, "You"),
            Self::Other(id) => {
                let short = id.get(..8).unwrap_or(id);
                write!(f, "{short}…")
            }
            Self::System => write!(f, "●"),
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
struct MessageTime(Duration);

impl Default for MessageTime {
    fn default() -> Self {
        MessageTime(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default(),
        )
    }
}

impl MessageTime {
    fn hhmm(&self) -> String {
        let total_secs = self.0.as_secs();
        let h = (total_secs / 3600) % 24;
        let m = (total_secs / 60) % 60;
        format!("{h:02}:{m:02}")
    }
}

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
struct Message {
    content: String,
    user: User,
    timestamp: MessageTime,
}

impl Message {
    fn system(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            user: User::System,
            timestamp: MessageTime::default(),
        }
    }

    fn prepare(&mut self) {
        self.timestamp = MessageTime::default();
    }

    fn display_line(&self) -> String {
        match &self.user {
            User::System => format!("── {} ──", self.content),
            _ => format!("[{}]  {}: {}", self.timestamp.hhmm(), self.user, self.content),
        }
    }
}


fn message_view(msg: &Message) -> impl WidgetView<Messenger> + use<> {
    flex_row(
        prose(msg.display_line())
            .text_alignment(xilem::TextAlign::Start)
            .flex(CrossAxisAlignment::Fill),
    )
    .must_fill_major_axis(true)
}

fn message_send_view(data: &mut Messenger) -> impl WidgetView<Messenger> + use<> {
    flex(
        Axis::Horizontal,
        (
            FlexSpacer::Fixed(12.px()),
            text_input(
                data.c_message.content.clone(),
                |state: &mut Messenger, text: String| {
                    state.c_message.content = text;
                },
            )
            .on_enter(|state: &mut Messenger, _: String| state.send_message())
            .flex(1.0),
            FlexSpacer::Fixed(8.px()),
            button(label("Send"), |s: &mut Messenger| s.send_message()),
            FlexSpacer::Fixed(12.px()),
        ),
    )
}

fn connect_view(data: &mut Messenger) -> impl WidgetView<Messenger> + use<> {
    flex(
        Axis::Horizontal,
        (
            FlexSpacer::Fixed(12.px()),
            text_input(
                data.c_other_identifier.clone(),
                |state: &mut Messenger, id: String| {
                    state.c_other_identifier = id;
                },
            )
            .on_enter(|state: &mut Messenger, _: String| state.connect())
            .flex(1.0),
            FlexSpacer::Fixed(8.px()),
            button(label("Connect"), |s: &mut Messenger| s.connect()),
            FlexSpacer::Fixed(12.px()),
        ),
    )
}

fn connecting_view() -> impl WidgetView<Messenger> + use<> {
    flex_row((
        FlexSpacer::Flex(1.0),
        label("Connecting… waiting for peers"),
        FlexSpacer::Flex(1.0),
    ))
}

fn status_bar(data: &mut Messenger) -> impl WidgetView<Messenger> + use<> {
    flex_row((
        FlexSpacer::Fixed(12.px()),
        label(data.status_line.clone()),
        FlexSpacer::Flex(1.0),
        label(format!("{} peer(s)", data.peer_count)),
        FlexSpacer::Fixed(12.px()),
    ))
    .must_fill_major_axis(true)
}


fn ui_poll(data: &mut Messenger, cmd: Communication) {
    match cmd {
        Communication::ReceiveMessage(msg) => {
            data.receive_message(msg);
        }
        Communication::NewPeer(id) => {
            data.add_peer(id);
        }
        Communication::PeerLeft(id) => {
            data.remove_peer(id);
        }
        Communication::Listening(addr) => {
            data.mark_listening(addr);
        }
        Communication::SendMessage(_) => {}
    }
}


fn app_logic(data: &mut Messenger) -> impl WidgetView<Messenger> + use<> {
    let message_rows = data
        .messages
        .iter()
        .map(message_view)
        .collect::<Vec<_>>();

    let chat_widget = flex(Axis::Vertical, flex_col(message_rows).must_fill_major_axis(true));

    let bottom_bar = match &data.current_state {
        CurrentState::Disconnected => connect_view(data).into_any_flex(),
        CurrentState::Connecting => connecting_view().into_any_flex(),
        CurrentState::Connected => message_send_view(data).into_any_flex(),
    };

    flex(
        Axis::Vertical,
        (
            status_bar(data),
            fork(
                portal(chat_widget).flex(1.0),
                worker(
                    |proxy, rx: UnboundedReceiver<Communication>| async move {
                        tokio::task::spawn(async move {
                            if let Err(_err) = communication_handler(proxy, rx).await {
                            }
                        });
                    },
                    |state: &mut Messenger, sender: UnboundedSender<Communication>| {
                        state.message_sender = Some(sender);
                        state.current_state = CurrentState::Connecting;
                        state.status_line = "Starting…".to_owned();
                    },
                    ui_poll,
                ),
            ),
            FlexSpacer::Fixed(4.px()),
            bottom_bar,
            FlexSpacer::Fixed(8.px()),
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
    let _ = swarm.behaviour_mut().gossipsub.subscribe(&topic);
    swarm.listen_on("/ip4/0.0.0.0/udp/0/quic-v1".parse()?)?;
    swarm.listen_on("/ip4/0.0.0.0/tcp/0".parse()?)?;

    loop {
        select! {
            Some(Communication::SendMessage(msg)) = net_rx.recv() => {
                if let Err(e) = swarm
                    .behaviour_mut()
                    .gossipsub
                    .publish(topic.clone(), serde_json::to_vec(&msg)?)
                {
                    eprintln!("Publish error: {e:?}");
                }
            }
            event = swarm.select_next_some() => match event {
                SwarmEvent::Behaviour(MyBehaviorEvent::Mdns(mdns::Event::Discovered(list))) => {
                    for (peer_id, _addr) in list {
                        eprintln!("mDNS: discovered {peer_id}");
                        swarm.behaviour_mut().gossipsub.add_explicit_peer(&peer_id);
                        let _ = proxy.message(Communication::NewPeer(peer_id.to_string()));
                    }
                }
                SwarmEvent::Behaviour(MyBehaviorEvent::Mdns(mdns::Event::Expired(list))) => {
                    for (peer_id, _addr) in list {
                        eprintln!("mDNS: expired {peer_id}");
                        swarm.behaviour_mut().gossipsub.remove_explicit_peer(&peer_id);
                        let _ = proxy.message(Communication::PeerLeft(peer_id.to_string()));
                    }
                }
                SwarmEvent::Behaviour(MyBehaviorEvent::Gossipsub(
                    gossipsub::Event::Message {
                        propagation_source: peer_id,
                        message_id: id,
                        message,
                    },
                )) => {
                    let mut msg: Message = serde_json::from_slice(&message.data)?;
                    msg.user = User::Other(peer_id.to_string());
                    eprintln!("Message id={id} from {peer_id}: {}", msg.content);
                    let _ = proxy.message(Communication::ReceiveMessage(msg));
                }
                SwarmEvent::NewListenAddr { address, .. } => {
                    eprintln!("Listening on {address}");
                    let _ = proxy.message(Communication::Listening(address.to_string()));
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
