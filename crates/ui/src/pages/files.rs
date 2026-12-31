use std::path::Path;

use cli::apps;
use eframe::egui;

use crate::{
    pages::{
        app::{load, volumes},
        from_editor, gigabytes, new_number, path_input, pick_folder, to_editor,
    },
    remote::help,
    state::State,
};

#[derive(Default)]
pub struct FilesTab {
    volume: String,
    /// Inside of the volume
    folder: String,
    /// None until they are loaded
    entries: Option<Vec<Entry>>,
    open: Option<OpenFile>,
    pc_path: String,
    replace: bool,
}

#[derive(Debug, PartialEq)]
struct Entry {
    kind: String,
    size: u64,
    name: String,
}

struct OpenFile {
    number: u64,
    path: String,
    /// What is in the volume
    data: String,
    old: String,
    text: String,
}

/// Read what list_files of helper.sh prints, folders first
fn entries(output: &[u8]) -> Vec<Entry> {
    let text = String::from_utf8_lossy(output);
    let entry = |line: &str| {
        let mut parts = line.splitn(3, '/');
        Some(Entry {
            kind: parts.next()?.to_string(),
            size: parts.next()?.parse().ok()?,
            name: parts.next()?.to_string(),
        })
    };
    let mut entries: Vec<_> = text.split('\0').filter_map(entry).collect();
    entries.sort_by(|a, b| (a.kind != "dir", &a.name).cmp(&(b.kind != "dir", &b.name)));
    entries
}

impl FilesTab {
    pub fn is_changed(&self) -> bool {
        self.open.as_ref().is_some_and(|f| f.old != f.text)
    }
}

pub fn show(ui: &mut egui::Ui, state: &mut State) {
    let Some(volumes) = volumes(ui, state) else {
        return;
    };
    let Some(page) = &mut state.app else {
        return;
    };
    let is_loading = page.is_loading;
    let tab = &mut page.files;
    if !volumes.contains(&tab.volume) {
        let Some(first) = volumes.first() else {
            ui.weak("This app has no volumes");
            return;
        };
        tab.volume = first.clone();
    }
    if tab.open.is_some() {
        show_file(ui, state);
        return;
    }

    let mut go_to = None;
    ui.add_enabled_ui(!is_loading, |ui| {
        ui.horizontal(|ui| {
            for volume in volumes {
                if ui.selectable_label(tab.volume == volume, &volume).clicked() {
                    tab.volume = volume;
                    go_to = Some(String::new());
                }
            }
        });
        ui.horizontal(|ui| {
            let parent = tab.folder.rsplit_once('/').map_or("", |(parent, _)| parent);
            let is_inside = !tab.folder.is_empty();
            if ui.add_enabled(is_inside, egui::Button::new("Up")).clicked() {
                go_to = Some(parent.to_string());
            }
            if ui.button("Reload").clicked() {
                go_to = Some(tab.folder.clone());
            }
            ui.monospace(format!("/{}", tab.folder));
        });
    });
    let mut file = None;
    egui::Grid::new("files").striped(true).show(ui, |ui| {
        for entry in tab.entries.iter().flatten() {
            let path = match tab.folder.as_str() {
                "" => entry.name.clone(),
                folder => format!("{}/{}", folder, entry.name),
            };
            let is_dir = entry.kind == "dir";
            let name = if is_dir {
                format!("{}/", entry.name)
            } else {
                entry.name.clone()
            };
            let can_open = !is_loading && entry.kind != "other";
            if ui.add_enabled(can_open, egui::Button::new(name)).clicked() {
                if is_dir {
                    go_to = Some(path);
                } else {
                    file = Some(path);
                }
            }
            ui.weak(match entry.size {
                _ if is_dir => String::new(),
                bytes if bytes < 1_000_000 => format!("{:.1} KB", bytes as f64 / 1e3),
                bytes if bytes < 1_000_000_000 => format!("{:.1} MB", bytes as f64 / 1e6),
                bytes => gigabytes(bytes),
            });
            ui.end_row();
        }
    });
    if tab.entries.as_ref().is_some_and(|e| e.is_empty()) {
        ui.weak("This folder is empty");
    }
    if tab.entries.is_none() && !is_loading && page.error.is_none() {
        go_to = Some(tab.folder.clone());
    }
    if let Some(folder) = go_to {
        list(state, folder);
    } else if let Some(path) = file {
        open(state, path);
    }
    ui.separator();
    show_transfer(ui, state);
}

fn list(state: &mut State, folder: String) {
    let Some(page) = &state.app else {
        return;
    };
    let volume = page.files.volume.clone();
    load(
        state,
        |mut client, app| async move {
            let args = ["list_files", folder.as_str()];
            let output = help(&mut client, &app, &volume, &args, vec![]).await?;
            Ok((folder, entries(&output)))
        },
        |page, (folder, entries)| {
            page.files.folder = folder;
            page.files.entries = Some(entries);
        },
    );
}

fn open(state: &mut State, path: String) {
    let Some(page) = &state.app else {
        return;
    };
    let volume = page.files.volume.clone();
    load(
        state,
        |mut client, app| async move {
            let args = ["read_file", path.as_str()];
            let output = help(&mut client, &app, &volume, &args, vec![]).await?;
            let data = String::from_utf8(output).map_err(|_| format!("{} is not text", path))?;
            let old = to_editor(&data);
            Ok(OpenFile {
                number: new_number(),
                path,
                data,
                text: old.clone(),
                old,
            })
        },
        |page, file| page.files.open = Some(file),
    );
}

fn show_file(ui: &mut egui::Ui, state: &mut State) {
    let Some(page) = &mut state.app else {
        return;
    };
    let is_loading = page.is_loading;
    let is_changed = page.files.is_changed();
    let volume = page.files.volume.clone();
    let Some(file) = &mut page.files.open else {
        return;
    };
    let (mut close, mut save) = (false, false);
    ui.horizontal(|ui| {
        let label = if is_changed { "Discard" } else { "Close" };
        close = ui
            .add_enabled(!is_loading, egui::Button::new(label))
            .clicked();
        let button = egui::Button::new("Save...");
        save = ui.add_enabled(is_changed && !is_loading, button).clicked();
        ui.monospace(format!("/{}", file.path));
    });
    ui.add_enabled(
        !is_loading,
        egui::TextEdit::multiline(&mut file.text)
            .id_salt(file.number)
            .font(egui::TextStyle::Monospace)
            .desired_width(f32::INFINITY),
    );
    if close {
        page.files.open = None;
    }
    if !save {
        return;
    }
    let Some(file) = &page.files.open else {
        return;
    };
    let (path, old) = (file.path.clone(), file.data.clone());
    let new = from_editor(&file.text, &old);
    state.ask(
        format!("Save {}?", path),
        "The app sees the new file at once, but it may only read it when it starts.".to_string(),
        "Save",
        Box::new(move |state| {
            load(
                state,
                |mut client, app| async move {
                    let length = old.len().to_string();
                    let args = ["write_file", path.as_str(), length.as_str()];
                    let input = [old.as_bytes(), new.as_bytes()].concat();
                    help(&mut client, &app, &volume, &args, input).await?;
                    Ok(new)
                },
                |page, new| {
                    if let Some(file) = &mut page.files.open {
                        file.old = file.text.clone();
                        file.data = new;
                    }
                },
            );
        }),
    );
}

fn show_transfer(ui: &mut egui::Ui, state: &mut State) {
    ui.label("Copy a whole volume between this PC and the app. The app stops for a moment.");
    ui.horizontal(|ui| {
        path_input(
            ui,
            state,
            "Folder or .tar file on this PC",
            |s| s.app.as_mut().map(|a| &mut a.files.pc_path),
            pick_folder,
        );
    });
    let Some(page) = &mut state.app else {
        return;
    };
    let (app, volume) = (page.id.clone(), page.files.volume.clone());
    let path = page.files.pc_path.trim().to_string();
    ui.checkbox(
        &mut page.files.replace,
        "Delete the files that are in the volume now",
    );
    let replace = page.files.replace;
    ui.add_enabled_ui(!path.is_empty(), |ui| {
        ui.horizontal(|ui| {
            if ui
                .button("Save volume to this path")
                .on_hover_text("Makes a new folder inside if this folder exists")
                .clicked()
            {
                let title = format!("Save {} of {}", volume, app);
                let (app, volume, mut path) = (app.clone(), volume.clone(), path.clone());
                if Path::new(&path).is_dir() {
                    let folder = Path::new(&path).join(format!("{}-{}", app, volume));
                    path = folder.display().to_string();
                }
                state.start(title, |target, _| async move {
                    let mut client = target.connect().await?;
                    let mut node = apps::node_of(&mut client, &app, &target.token).await?;
                    apps::pull(&mut node, &app, &volume, &path).await
                });
            }
            if ui.button("Copy this path into volume...").clicked() {
                let text = if replace {
                    "The files that are in the volume now are deleted."
                } else {
                    "This only works if the volume is still empty."
                };
                state.ask(
                    format!("Copy '{}' into {} of {}?", path, volume, app),
                    format!("{} The app is stopped for a moment.", text),
                    "Copy",
                    Box::new(move |state| {
                        let title = format!("Copy files into {} of {}", volume, app);
                        state.start(title, |target, _| async move {
                            let mut client = target.connect().await?;
                            let mut node = apps::node_of(&mut client, &app, &target.token).await?;
                            apps::push(&mut node, &app, &volume, &path, replace).await
                        });
                    }),
                );
            }
        });
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entries_are_read() {
        assert!(entries(b"").is_empty());
        let entry = |kind: &str, size, name: &str| Entry {
            kind: kind.to_string(),
            size,
            name: name.to_string(),
        };
        assert_eq!(
            entries(b"file/3/a\nb\0other/0/c\0dir/0/z\0"),
            [
                entry("dir", 0, "z"),
                entry("file", 3, "a\nb"),
                entry("other", 0, "c")
            ]
        );
    }
}
