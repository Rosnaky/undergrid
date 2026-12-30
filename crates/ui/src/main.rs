#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]
mod database;
mod net;
mod pages;
mod remote;
mod state;
#[cfg(all(test, target_os = "linux"))]
mod tests;

use eframe::egui;

struct App(state::State);

impl eframe::App for App {
    fn logic(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.0.update(ctx);
    }

    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        self.0.show(ui);
    }
}

fn main() -> eframe::Result {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default().with_inner_size([1000.0, 700.0]),
        ..Default::default()
    };
    eframe::run_native(
        "Undergrid",
        options,
        Box::new(|cc| {
            let state = state::State::new(cc.egui_ctx.clone())?;
            Ok(Box::new(App(state)))
        }),
    )
}
