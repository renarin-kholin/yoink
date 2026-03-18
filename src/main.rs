mod network;
mod state;
mod ui;

use crate::ui::text_input::ChatTextInput;
use crate::ui::AppState;
use gpui::*;
use tracing_subscriber::EnvFilter;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .try_init();

    Application::new().run(|cx: &mut App| {
        ChatTextInput::init(cx);
        let bounds = Bounds::centered(None, size(px(600.0), px(800.0)), cx);

        cx.open_window(
            WindowOptions {
                window_bounds: Some(WindowBounds::Windowed(bounds)),
                focus: true,
                ..Default::default()
            },
            |_, cx| cx.new(|cx| AppState::new(cx)),
        ).unwrap();
    });

    Ok(())
}
