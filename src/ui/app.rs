use crate::network::{P2pEvent, P2pService};
use crate::state::{Message, MessageKind};
use crate::ui::text_input::{ChatTextInputView, Enter};
use gpui::*;
use std::collections::HashSet;

#[derive(Clone, Eq, Hash, PartialEq)]
pub struct User {
    pub id: String,
    pub name: String,
}

pub struct AppState {
    pub messages: Vec<Message>,
    pub users: HashSet<User>,
    pub p2p_service: Option<P2pService>,
    pub username: Option<SharedString>,
    pub is_connected: bool,
    pub text_input: Entity<ChatTextInputView>,
    pub focus_handle: FocusHandle,
    pub username_input: Entity<ChatTextInputView>,
}

impl AppState {
    pub fn new(cx: &mut App) -> Self {
        let text_input = cx.new(|cx| ChatTextInputView::new(cx));
        let username_input =
            cx.new(|cx| ChatTextInputView::with_placeholder(cx, "Enter your username..."));
        let focus_handle = cx.focus_handle();

        Self {
            messages: Vec::new(),
            users: HashSet::new(),
            p2p_service: None,
            username: None,
            is_connected: false,
            text_input,
            focus_handle,
            username_input,
        }
    }

    pub fn set_username(&mut self, username: String, cx: &mut Context<Self>) {
        if username.trim().is_empty() {
            return;
        }

        let username = username.trim().to_string();
        let p2p_service = P2pService::new(username.clone()).ok();
        self.username = Some(username.into());
        self.p2p_service = p2p_service;
        self.username_input.update(cx, |input, cx| input.clear(cx));

        let _entity = cx.entity().downgrade();
        cx.spawn(async move |this: WeakEntity<AppState>, cx: &mut AsyncApp| {
            loop {
                this.update(cx, |state, _| {
                    if let Some(service) = &mut state.p2p_service {
                        while let Some(event) = service.try_recv_event() {
                            match event {
                                P2pEvent::MessageReceived(msg) => {
                                    tracing::info!("Received message: {}: {}", msg.sender_name, msg.content);
                                    state.messages.push(msg);
                                }
                                P2pEvent::PeerConnected(peer_id) => {
                                    tracing::info!("Peer connected: {}", peer_id);
                                    state.is_connected = true;
                                }
                                P2pEvent::PeerDisconnected(peer_id) => {
                                    tracing::info!("Peer disconnected: {}", peer_id);
                                    state.is_connected = !state.users.is_empty();
                                }
                                P2pEvent::Listening(addrs) => {
                                    for addr in addrs {
                                        tracing::info!("Listening on: {}", addr);
                                    }
                                }
                                P2pEvent::PeerJoined { peer_id, username } => {
                                    tracing::info!("User joined: {} ({})", username, peer_id);
                                    state.users.insert(User {
                                        id: peer_id,
                                        name: username,
                                    });
                                    state.is_connected = true;
                                }
                            }
                        }
                    }
                }).ok();
                cx.background_executor().timer(std::time::Duration::from_millis(50)).await;
            }
        }).detach();
    }

    pub fn send_message(&mut self, cx: &mut Context<Self>) {
        let content = self.text_input.read(cx).value(cx);
        if content.trim().is_empty() {
            return;
        }

        if let (Some(service), Some(username)) = (&self.p2p_service, &self.username) {
            if let Err(e) = service.send_message(content.clone()) {
                tracing::error!("Failed to send message: {}", e);
                return;
            }

            let msg = Message::from_me(username.to_string(), "me".to_string(), content);
            self.messages.push(msg);
            self.text_input.update(cx, |input, cx| input.clear(cx));
        }
    }
}

impl Focusable for AppState {
    fn focus_handle(&self, _: &App) -> FocusHandle {
        self.focus_handle.clone()
    }
}

struct MessageGroup {
    pub sender_name: SharedString,
    pub sender_id: String,
    pub is_me: bool,
    pub is_system: bool,
    pub messages: Vec<SharedString>,
}

impl AppState {
    fn group_messages(&self) -> Vec<MessageGroup> {
        let mut groups: Vec<MessageGroup> = Vec::new();

        for msg in &self.messages {
            match msg.kind {
                MessageKind::Join | MessageKind::Leave => {
                    if let Some(last) = groups.last_mut() {
                        if last.is_system && last.sender_id == msg.sender_id {
                            last.messages.push(msg.content.clone().into());
                            continue;
                        }
                    }
                    groups.push(MessageGroup {
                        sender_name: msg.sender_name.clone().into(),
                        sender_id: msg.sender_id.clone(),
                        is_me: msg.is_me,
                        is_system: true,
                        messages: vec![msg.content.clone().into()],
                    });
                }
                MessageKind::User => {
                    let sender_name: SharedString = msg.sender_name.clone().into();
                    let sender_id = msg.sender_id.clone();
                    let content: SharedString = msg.content.clone().into();
                    let is_me = msg.is_me;

                    if let Some(last) = groups.last_mut() {
                        if !last.is_system && last.sender_id == sender_id {
                            last.messages.push(content);
                            continue;
                        }
                    }

                    groups.push(MessageGroup {
                        sender_name,
                        sender_id,
                        is_me,
                        is_system: false,
                        messages: vec![content],
                    });
                }
            }
        }

        groups
    }
}

impl Render for AppState {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        tracing::trace!(
            "Render called, users: {}, messages: {}",
            self.users.len(),
            self.messages.len()
        );

        let user_count = self.users.len();
        let status_text = if self.is_connected {
            format!("Connected ({} users)", user_count)
        } else {
            "Searching for users...".to_string()
        };

        let status_color = if self.is_connected {
            rgb(0x4ade80)
        } else {
            rgb(0xfacc15)
        };

        let username = self.username.clone();
        let message_groups = self.group_messages();
        let text_input_entity = self.text_input.clone();
        let username_input_entity = self.username_input.clone();

        div()
            .size_full()
            .track_focus(&self.focus_handle)
            .flex()
            .flex_col()
            .bg(rgb(0x1e1e1e))
            .on_action(cx.listener(|this, _: &Enter, _window, cx| {
                if this.username.is_none() {
                    let username = this.username_input.read(cx).value(cx);
                    this.set_username(username, cx);
                } else {
                    this.send_message(cx);
                }
            }))
            .child(
                div()
                    .px_4()
                    .py_3()
                    .bg(rgb(0x252526))
                    .border_b_1()
                    .border_color(rgb(0x3e4451))
                    .flex()
                    .items_center()
                    .gap_3()
                    .child(div().size_2().rounded_full().bg(status_color))
                    .child(div().text_sm().text_color(rgb(0xabb2bf)).child("Yoink"))
                    .child(div().text_sm().text_color(rgb(0x636d83)).child(status_text)),
            )
            .child(
                div()
                    .flex_1()
                    .overflow_hidden()
                    .flex_col()
                    .gap_2()
                    .px_4()
                    .py_3()
                    .children(message_groups.iter().map(|group| {
                        if group.is_system {
                            div()
                                .flex_col()
                                .gap_1()
                                .children(group.messages.iter().map(|msg| {
                                    div()
                                        .text_sm()
                                        .text_color(rgb(0x636d83))
                                        .italic()
                                        .child(msg.clone())
                                }))
                        } else {
                            let username_color = if group.is_me {
                                rgb(0x528bff)
                            } else {
                                rgb(0xabb2bf)
                            };

                            let message_div = div()
                                .flex_col()
                                .gap_1()
                                .child(
                                    div()
                                        .text_sm()
                                        .text_color(username_color)
                                        .child(group.sender_name.clone()),
                                )
                                .children(group.messages.iter().map(|msg| {
                                    div().text_sm().text_color(rgb(0xabb2bf)).child(msg.clone())
                                }));

                            if group.is_me {
                                message_div
                            } else {
                                message_div
                                    .flex()
                                    .justify_end()
                            }
                        }
                    })),
            )
            .child(
                div()
                    .p_3()
                    .gap_3()
                    .bg(rgb(0x252526))
                    .border_t_1()
                    .border_color(rgb(0x3e4451))
                    .flex()
                    .items_center()
                    .child(if username.is_none() {
                        div()
                            .flex_1()
                            .flex()
                            .items_center()
                            .child(username_input_entity.clone())
                            .child(
                                div()
                                    .px_3()
                                    .py_1()
                                    .mx_2()
                                    .border_1()
                                    .border_color(rgb(0x3e4451))
                                    .bg(rgb(0x2d2d2d))
                                    .text_sm()
                                    .text_color(rgb(0xabb2bf))
                                    .cursor_pointer()
                                    .hover(|this| this.bg(rgb(0x3d3d3d)))
                                    .on_mouse_down(
                                        MouseButton::Left,
                                        cx.listener(|this, _, _, cx| {
                                            let username = this.username_input.read(cx).value(cx);
                                            this.set_username(username, cx);
                                        }),
                                    )
                                    .child("Join"),
                            )
                    } else {
                        div()
                            .flex_1()
                            .flex()
                            .items_center()
                            .child(text_input_entity.clone())
                            .child(
                                div()
                                    .px_3()
                                    .py_1()
                                    .mx_2()
                                    .border_1()
                                    .border_color(rgb(0x3e4451))
                                    .bg(rgb(0x2d2d2d))
                                    .text_sm()
                                    .text_color(rgb(0xabb2bf))
                                    .cursor_pointer()
                                    .hover(|this| this.bg(rgb(0x3d3d3d)))
                                    .on_mouse_down(
                                        MouseButton::Left,
                                        cx.listener(|this, _, _, cx| {
                                            this.send_message(cx);
                                        }),
                                    )
                                    .child("Send"),
                            )
                    }),
            )
    }
}
