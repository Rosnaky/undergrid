use eframe::egui;
use mesh::undergrid::run_in_app_request::Place;

use crate::{
    pages::app::{load, running_services},
    remote::run,
    state::State,
};

#[derive(Default)]
pub struct CommandsTab {
    service: String,
    command: String,
    output: String,
}

pub fn show(ui: &mut egui::Ui, state: &mut State) {
    let services = running_services(state);
    let Some(page) = &mut state.app else {
        return;
    };
    let tab = &mut page.commands;
    if !services.contains(&tab.service) {
        let Some(first) = services.first() else {
            ui.weak("No service of this app is running");
            return;
        };
        tab.service = first.clone();
    }
    ui.label("Run a command inside of a service. It has 60 seconds and cannot ask for input.");
    ui.horizontal(|ui| {
        for service in services {
            ui.selectable_value(&mut tab.service, service.clone(), service);
        }
    });
    let mut is_started = false;
    ui.horizontal(|ui| {
        let input = ui.add(
            egui::TextEdit::singleline(&mut tab.command)
                .hint_text("ls -la /")
                .font(egui::TextStyle::Monospace)
                .desired_width(500.0),
        );
        let enter = input.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter));
        let can_run = !page.is_loading && !tab.command.trim().is_empty();
        let clicked = ui.add_enabled(can_run, egui::Button::new("Run")).clicked();
        is_started = can_run && (clicked || enter);
    });
    let mut output = tab.output.as_str();
    egui::ScrollArea::both().auto_shrink(false).show(ui, |ui| {
        ui.add(
            egui::TextEdit::multiline(&mut output)
                .font(egui::TextStyle::Monospace)
                .desired_width(f32::INFINITY),
        );
    });
    if !is_started {
        return;
    }
    let (service, command) = (tab.service.clone(), tab.command.clone());
    tab.output.clear();
    load(
        state,
        |mut client, app| async move {
            let result = run(
                &mut client,
                &app,
                Place::Service(service),
                &command,
                &[],
                vec![],
            )
            .await?;
            let mut output = String::from_utf8_lossy(&result.stdout).to_string();
            output += &String::from_utf8_lossy(&result.stderr);
            if result.truncated {
                output += "\n(there was more output)";
            } else if result.exit_code != 0 {
                output += &format!("\n(exit code {})", result.exit_code);
            }
            Ok(output)
        },
        |page, output| page.commands.output = output,
    );
}
