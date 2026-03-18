use crate::network::{P2pEvent, P2pService};
use crate::state::Message;
use crate::ui::text_input::{ChatTextInputView, Enter};
use gpui::*;

pub struct AppState {
    pub messages: Vec<SharedString>,
    pub peers: Vec<SharedString>,
    pub p2p_service: Option<P2pService>,
    pub is_connected: bool,
    pub text_input: Entity<ChatTextInputView>,
    pub focus_handle: FocusHandle,
}

impl AppState {
    pub fn new(cx: &mut App) -> Self {
        let text_input = cx.new(|cx| ChatTextInputView::new(cx));
        let p2p_service = P2pService::new().ok();
        let focus_handle = cx.focus_handle();

        Self {
            messages: Vec::new(),
            peers: Vec::new(),
            p2p_service,
            is_connected: false,
            text_input,
            focus_handle,
        }
    }

    pub fn poll_events(&mut self) {
        if let Some(service) = &mut self.p2p_service {
            while let Some(event) = service.try_recv_event() {
                match event {
                    P2pEvent::MessageReceived(msg) => {
                        let display = format!("{}", msg);
                        self.messages.push(display.into());
                    }
                    P2pEvent::PeerConnected(peer_id) => {
                        tracing::info!("Peer connected: {}", peer_id);
                        self.peers.push(peer_id.into());
                        self.is_connected = true;
                    }
                    P2pEvent::PeerDisconnected(peer_id) => {
                        tracing::info!("Peer disconnected: {}", peer_id);
                        self.peers.retain(|p| p.as_str() != peer_id);
                        if self.peers.is_empty() {
                            self.is_connected = false;
                        }
                    }
                    P2pEvent::Listening(addrs) => {
                        for addr in addrs {
                            tracing::info!("Listening on: {}", addr);
                        }
                    }
                }
            }
        }
    }

    pub fn send_message(&mut self, cx: &mut Context<Self>) {
        let content = self.text_input.read(cx).value(cx);
        if content.trim().is_empty() {
            return;
        }

        if let Some(service) = &self.p2p_service {
            if let Err(e) = service.send_message(content.clone()) {
                tracing::error!("Failed to send message: {}", e);
                return;
            }

            let msg = Message::from_me(content);
            let display = format!("{}", msg);
            self.messages.push(display.into());
            self.text_input.update(cx, |input, cx| input.clear(cx));
        }
    }
}

impl Focusable for AppState {
    fn focus_handle(&self, _: &App) -> FocusHandle {
        self.focus_handle.clone()
    }
}

impl Render for AppState {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        self.poll_events();

        let peer_count = self.peers.len();
        let status_text = if self.is_connected {
            format!("Connected ({} peers)", peer_count)
        } else {
            "Searching for peers...".to_string()
        };

        let status_color = if self.is_connected {
            rgb(0x4ade80)
        } else {
            rgb(0xfacc15)
        };

        let text_input_entity = self.text_input.clone();

        div()
            .size_full()
            .track_focus(&self.focus_handle)
            .flex()
            .flex_col()
            .bg(rgb(0x1e1e1e))
            .on_action(cx.listener(|this, _: &Enter, _window, cx| {
                this.send_message(cx);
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
                    .px_4()
                    .py_3()
                    .flex_col()
                    .gap_2()
                    .children(self.messages.iter().map(|msg| {
                        div()
                            .px_3()
                            .py_2()
                            .bg(rgb(0x2d2d2d))
                            .rounded_md()
                            .w_full()
                            .child(div().text_sm().text_color(rgb(0xabb2bf)).child(msg.clone()))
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
                    .child(text_input_entity.clone())
                    .child(
                        div()
                            .px_3()
                            .py_1()
                            .bg(rgb(0x528bff))
                            .hover(|s| s.bg(rgb(0x4a7ae8)))
                            .rounded_md()
                            .cursor_pointer()
                            .on_mouse_down(
                                MouseButton::Left,
                                cx.listener(|this, _, _, cx| {
                                    this.send_message(cx);
                                }),
                            )
                            .child(div().text_sm().text_color(white()).child("Send")),
                    ),
            )
    }
}
