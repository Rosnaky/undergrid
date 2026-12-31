pub mod app;
pub mod apps;
pub mod commands;
pub mod connect;
pub mod database;
pub mod files;
pub mod jobs;
pub mod machines;
pub mod settings;

use std::sync::atomic::{AtomicU64, Ordering};

use eframe::egui;

use crate::state::State;

/// A path with a button to choose it
pub fn path_input(
    ui: &mut egui::Ui,
    state: &mut State,
    hint: &str,
    path: fn(&mut State) -> Option<&mut String>,
    pick: fn() -> Option<std::path::PathBuf>,
) {
    if let Some(text) = path(state) {
        ui.add(
            egui::TextEdit::singleline(text)
                .hint_text(hint)
                .desired_width(320.0),
        );
    }
    if ui.button("Browse...").clicked() {
        state.net.spawn(async move {
            let picked = tokio::task::spawn_blocking(pick).await.ok().flatten();
            move |state: &mut State| {
                if let (Some(picked), Some(text)) = (picked, path(state)) {
                    *text = picked.display().to_string();
                }
            }
        });
    }
}

pub fn pick_folder() -> Option<std::path::PathBuf> {
    rfd::FileDialog::new().pick_folder()
}

pub fn gigabytes(bytes: u64) -> String {
    format!("{:.1} GB", bytes as f64 / 1e9)
}

/// For everything that is opened. Text fields with the same ID would share what Ctrl+Z brings back
pub fn new_number() -> u64 {
    static LAST: AtomicU64 = AtomicU64::new(0);
    LAST.fetch_add(1, Ordering::Relaxed)
}

/// Text for an editor, which would hide the \r of Windows line ends
pub fn to_editor(text: &str) -> String {
    text.replace("\r\n", "\n")
}

/// Edited text with the line ends that it had. If they were mixed, all become \n
pub fn from_editor(text: &str, old: &str) -> String {
    if text == to_editor(old) {
        return old.to_string();
    }
    let count = old.matches("\r\n").count();
    if count > 0 && count == old.matches('\n').count() {
        text.replace('\n', "\r\n")
    } else {
        text.to_string()
    }
}
