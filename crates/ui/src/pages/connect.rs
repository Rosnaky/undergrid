use eframe::egui;
use mesh::auth::Token;

use crate::{
    net::Target,
    state::{BAD, State, save_token, token_file},
};

const DEFAULT_PORT: u16 = 7070;

pub fn show(ui: &mut egui::Ui, state: &mut State) {
    ui.add_space(60.0);
    ui.vertical_centered(|ui| {
        ui.heading("Undergrid");
        ui.label("Connect to any of your machines. This PC has to be on the same tailnet.");
        ui.add_space(16.0);
        ui.label("Address, for example the one from 'tailscale ip -4'");
        let address = ui.add(
            egui::TextEdit::singleline(&mut state.address)
                .hint_text("100.64.0.1")
                .desired_width(320.0),
        );

        let has_token = token_file().is_some_and(|f| f.exists());
        if !has_token {
            ui.add_space(8.0);
            ui.label("Cluster token, from ~/.undergrid/token on one of the machines");
            ui.add(
                egui::TextEdit::singleline(&mut state.new_token)
                    .password(true)
                    .desired_width(320.0),
            );
            ui.weak("It is saved on this PC. Everyone who has it can change all of your apps.");
        }

        ui.add_space(12.0);
        let entered = address.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter));
        if ui.button("Connect").clicked() || entered {
            let token = if has_token {
                Token::load().map_err(|e| e.to_string())
            } else {
                save_token(&state.new_token).map_err(|e| e.to_string())
            };
            match (token, full_address(&state.address)) {
                (Err(e), _) => state.error = Some(e),
                (_, None) => state.error = Some("Enter an address".to_string()),
                (Ok(token), Some(address)) => {
                    state.error = None;
                    state.new_token.clear();
                    state.connect(Target { address, token });
                }
            }
        }
        if let Some(e) = &state.error {
            ui.colored_label(BAD, e);
        }
    });
}

/// Adds what is usually left out
fn full_address(text: &str) -> Option<String> {
    let host = text.trim().trim_end_matches('/');
    let host = host.strip_prefix("http://").unwrap_or(host);
    if host.is_empty() {
        return None;
    }
    Some(if host.contains(':') {
        format!("http://{}", host)
    } else {
        format!("http://{}:{}", host, DEFAULT_PORT)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addresses_are_completed() {
        assert_eq!(
            full_address(" 100.64.0.1 ").unwrap(),
            "http://100.64.0.1:7070"
        );
        assert_eq!(full_address("http://pc:80/").unwrap(), "http://pc:80");
        assert_eq!(full_address(" "), None);
    }
}
