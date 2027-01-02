use std::collections::HashSet;

use cli::{apps, files::BundledFile};
use eframe::egui;

use crate::{
    pages::{
        app::{load, retry},
        from_editor, new_number, path_input, pick_folder, to_editor,
    },
    state::State,
};

const ENV: &str = ".env";

#[derive(Default)]
pub struct SettingsTab {
    /// None until they are loaded
    files: Option<Vec<BundledFile>>,
    /// What was edited, None if it is not text
    texts: Vec<Option<String>>,
    deployment: String,
    number: u64,
    selected: usize,
    /// Lines of .env with a variable. They stay the same while a value is typed,
    /// or a missing quote would hide the ones after it
    lines: Vec<usize>,
    /// Lines of .env with a visible value
    shown: HashSet<usize>,
    as_text: bool,
    new_name: String,
    folder: String,
}

impl SettingsTab {
    fn new(files: Vec<BundledFile>, deployment: String) -> Self {
        let text = |f: &BundledFile| std::str::from_utf8(&f.data).ok().map(to_editor);
        let env = files.iter().position(|f| f.path == ENV);
        let first = files.iter().position(|f| !f.is_dir());
        let texts: Vec<_> = files.iter().map(text).collect();
        let env_text = env.and_then(|i| texts[i].as_deref());
        Self {
            lines: variables(env_text.unwrap_or_default()),
            texts,
            selected: env.or(first).unwrap_or_default(),
            files: Some(files),
            deployment,
            number: new_number(),
            ..Default::default()
        }
    }

    #[cfg(test)]
    pub fn with_env(text: &str) -> Self {
        let file = BundledFile::new(ENV, text.as_bytes());
        Self::new(vec![file], String::new())
    }

    #[cfg(test)]
    pub fn edit(&mut self, text: &str) {
        self.texts[self.selected] = Some(text.to_string());
    }

    #[cfg(test)]
    pub fn text(&self) -> &str {
        self.texts[self.selected].as_deref().unwrap()
    }

    fn edited(&self) -> Vec<BundledFile> {
        let files = self.files.iter().flatten().zip(&self.texts);
        files
            .map(|(file, text)| {
                let mut file = file.clone();
                if let Some(text) = text {
                    let old = String::from_utf8_lossy(&file.data);
                    file.data = from_editor(text, &old).into_bytes();
                }
                file
            })
            .collect()
    }

    fn changed_paths(&self) -> Vec<String> {
        let files = self.files.iter().flatten().zip(self.edited());
        files
            .filter(|(old, new)| old.data != new.data)
            .map(|(old, _)| old.path.clone())
            .collect()
    }

    pub fn is_changed(&self) -> bool {
        !self.changed_paths().is_empty()
    }
}

/// Name and value of a line in .env
fn variable(line: &str) -> Option<(&str, &str)> {
    let (name, value) = line.split_once('=')?;
    let is_name = |c: char| c.is_ascii_alphanumeric() || c == '_';
    let bare = name.trim().trim_start_matches("export ");
    (!bare.is_empty() && bare.chars().all(is_name)).then_some((name, value))
}

/// Numbers of the lines with a variable that ends in the same line
fn variables(text: &str) -> Vec<usize> {
    let mut found = vec![];
    // Of a value that goes on in the next line
    let mut open_quote = None;
    for (i, line) in text.split('\n').enumerate() {
        if let Some(quote) = open_quote {
            if line.contains(quote) {
                open_quote = None;
            }
            continue;
        }
        let Some((_, value)) = variable(line) else {
            continue;
        };
        let value_start = value.trim_start();
        let quote = value_start.chars().next().filter(|c| "\"'".contains(*c));
        open_quote = quote.filter(|q| !value_start[1..].contains(*q));
        if open_quote.is_none() {
            found.push(i);
        }
    }
    found
}

/// Change one value, everything else stays as it is
fn set_line(text: &str, index: usize, line: &str) -> String {
    let mut lines: Vec<&str> = text.split('\n').collect();
    lines[index] = line;
    lines.join("\n")
}

pub fn show(ui: &mut egui::Ui, state: &mut State) {
    let Some(page) = &mut state.app else {
        return;
    };
    let Some(files) = &page.settings.files else {
        let failed = page.error.is_some();
        if failed && ui.button("Try again").clicked() {
            retry(state);
        } else if !failed && !page.is_loading {
            reload(state);
        }
        return;
    };
    let tab_files: Vec<(usize, String)> = files
        .iter()
        .enumerate()
        .filter(|(_, f)| !f.is_dir())
        .map(|(i, f)| (i, f.path.clone()))
        .collect();
    let is_loading = page.is_loading;
    let tab = &mut page.settings;
    let changed = tab.changed_paths();
    ui.horizontal_wrapped(|ui| {
        for (i, path) in &tab_files {
            let mark = if changed.contains(path) { " *" } else { "" };
            let label = format!("{}{}", path, mark);
            ui.selectable_value(&mut tab.selected, *i, label);
        }
    });
    let is_env = tab_files
        .iter()
        .any(|(i, p)| *i == tab.selected && p == ENV);
    if is_env {
        let as_text = ui.checkbox(&mut tab.as_text, "Show everything as text");
        if as_text.changed() {
            let text = tab.texts[tab.selected].as_deref();
            tab.lines = variables(text.unwrap_or_default());
        }
    }
    ui.add_space(4.0);
    let as_text = tab.as_text;
    // The answer replaces everything that is typed here
    ui.add_enabled_ui(!is_loading, |ui| {
        match tab.texts.get_mut(tab.selected).and_then(Option::as_mut) {
            None => drop(ui.weak("This file is not text")),
            Some(text) if is_env && !as_text => {
                show_env(
                    ui,
                    tab.number,
                    text,
                    &mut tab.lines,
                    &mut tab.shown,
                    &mut tab.new_name,
                );
            }
            Some(text) => {
                ui.add(
                    egui::TextEdit::multiline(text)
                        .id_salt((tab.number, tab.selected))
                        .font(egui::TextStyle::Monospace)
                        .desired_width(f32::INFINITY),
                );
            }
        }
    });
    ui.separator();

    ui.add_enabled_ui(!is_loading, |ui| {
        ui.horizontal(|ui| {
            let can_save = !changed.is_empty();
            if ui
                .add_enabled(can_save, egui::Button::new("Save and restart app..."))
                .clicked()
            {
                ask_to_save(state, &changed);
            }
            let label = if can_save {
                "Discard changes"
            } else {
                "Reload"
            };
            if ui.button(label).clicked() {
                reload(state);
            }
        });
    });
    ui.add_space(8.0);
    ui.label(
        "The folder on your PC does not change. Save the files there before you deploy it again.",
    );
    ui.horizontal(|ui| {
        path_input(
            ui,
            state,
            "Folder on this PC",
            |s| s.app.as_mut().map(|a| &mut a.settings.folder),
            pick_folder,
        );
        let folder = state.app.as_ref().map(|a| a.settings.folder.trim());
        let folder = folder.unwrap_or_default().to_string();
        let button = egui::Button::new("Save to folder...");
        if ui.add_enabled(!folder.is_empty(), button).clicked() {
            ask_for_folder(state, folder);
        }
    });
}

fn show_env(
    ui: &mut egui::Ui,
    number: u64,
    text: &mut String,
    lines: &mut Vec<usize>,
    shown: &mut HashSet<usize>,
    new_name: &mut String,
) {
    let mut changed = None;
    egui::Grid::new("env").num_columns(3).show(ui, |ui| {
        let all: Vec<&str> = text.split('\n').collect();
        for i in lines.iter().copied() {
            let Some((name, value)) = all.get(i).and_then(|line| variable(line)) else {
                continue;
            };
            ui.monospace(name);
            let mut value = value.to_string();
            let is_shown = shown.contains(&i);
            let input = egui::TextEdit::singleline(&mut value)
                .id_salt((number, i, name))
                .password(!is_shown)
                .font(egui::TextStyle::Monospace)
                .min_size(egui::vec2(420.0, 0.0));
            if ui.add(input).changed() {
                changed = Some((i, format!("{}={}", name, value)));
            }
            let label = if is_shown { "Hide" } else { "Show" };
            if ui.small_button(label).clicked() && !shown.remove(&i) {
                shown.insert(i);
            }
            ui.end_row();
        }
    });
    if let Some((i, line)) = changed {
        *text = set_line(text, i, &line);
    }
    ui.horizontal(|ui| {
        ui.add(
            egui::TextEdit::singleline(new_name)
                .hint_text("NEW_NAME")
                .desired_width(180.0),
        );
        let line = format!("{}=", new_name.trim());
        let can_add = variable(&line).is_some();
        if ui.add_enabled(can_add, egui::Button::new("Add")).clicked() {
            if !text.is_empty() && !text.ends_with('\n') {
                text.push('\n');
            }
            lines.push(text.matches('\n').count());
            text.push_str(&line);
            text.push('\n');
            new_name.clear();
        }
    });
}

fn reload(state: &mut State) {
    let Some(token) = state.target.as_ref().map(|t| t.token.clone()) else {
        return;
    };
    load(
        state,
        |mut client, app| async move { apps::get_files(&mut client, &token, &app).await },
        |page, (files, deployment)| {
            let folder = std::mem::take(&mut page.settings.folder);
            page.settings = SettingsTab::new(files, deployment);
            page.settings.folder = folder;
        },
    );
}

fn ask_to_save(state: &mut State, changed: &[String]) {
    let Some(page) = &state.app else {
        return;
    };
    let tab = &page.settings;
    let (files, deployment) = (tab.edited(), tab.deployment.clone());
    let old = tab.files.clone().unwrap_or_default();
    let mut text = format!(
        "This deploys the app again with your changes to {}. All of its containers restart, \
         also if it is stopped now.",
        changed.join(", ")
    );
    let env = |files: &[BundledFile]| -> Vec<String> {
        let env = files.iter().find(|f| f.path == ENV);
        let env = env.map(|f| String::from_utf8_lossy(&f.data).to_string());
        let lines = env.unwrap_or_default();
        let postgres = lines.lines().filter(|l| l.starts_with("POSTGRES_"));
        postgres.map(str::to_string).collect()
    };
    if env(&files) != env(&old) {
        text += "\n\nPostgres only reads its POSTGRES_ values for a new database. \
                 Change the user or password in the database as well, \
                 or the app cannot log in anymore.";
    }
    if changed.iter().any(|path| path == "undergrid.toml") {
        text += "\n\nIf its machine does not have enough room for new limits, the app moves to \
                 another one with its data. If none can take it, nothing changes.";
    }
    let app = page.id.clone();
    state.ask(
        format!("Save the settings of {}?", app),
        text,
        "Save and restart",
        Box::new(move |state| {
            let Some(token) = state.target.as_ref().map(|t| t.token.clone()) else {
                return;
            };
            load(
                state,
                |mut client, app| async move {
                    apps::replace_files(&mut client, &token, &app, &old, &files, deployment)
                        .await?;
                    apps::get_files(&mut client, &token, &app).await
                },
                |page, (files, deployment)| {
                    let folder = std::mem::take(&mut page.settings.folder);
                    page.settings = SettingsTab::new(files, deployment);
                    page.settings.folder = folder;
                },
            );
        }),
    );
}

fn ask_for_folder(state: &mut State, folder: String) {
    let Some(page) = &state.app else {
        return;
    };
    // What the app runs with, not what was edited since
    let files = page.settings.files.clone().unwrap_or_default();
    state.ask(
        format!("Save the files to '{}'?", folder),
        "Files with the same names there are replaced. The .env contains secrets.".to_string(),
        "Save",
        Box::new(move |state| {
            let title = format!("Save files to {}", folder);
            state.start(title, |_, _| async move {
                cli::files::save_to(&files, &folder)?;
                Ok("Saved".to_string())
            });
        }),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn env_keeps_comments_and_order() {
        let text = "# A=1\nA=1\n\nexport B=\"x=y\"\nnot a value\nC=";
        assert_eq!(variables(text), [1, 3, 5]);
        let line = |i: usize| variable(text.split('\n').nth(i).unwrap()).unwrap();
        assert_eq!(line(3), ("export B", "\"x=y\""));
        assert_eq!(line(5), ("C", ""));
        let text_with_key = "KEY=\"-----\nsecret==\n-----\"\nD=4";
        assert_eq!(variables(text_with_key), [3]);
        assert_eq!(
            set_line(text, 1, "A=2"),
            "# A=1\nA=2\n\nexport B=\"x=y\"\nnot a value\nC="
        );
        assert_eq!(set_line("A=1\n", 0, "A="), "A=\n");
    }

    #[test]
    fn windows_line_ends_are_kept() {
        for (old, new) in [
            ("A=1\r\nB=2\r\n", "A=1\r\nB=3\r\n"),
            ("A=1\nB=2\r\n", "A=1\nB=3\n"),
        ] {
            let mut tab = SettingsTab::with_env(old);
            assert_eq!(tab.texts[0].as_deref(), Some("A=1\nB=2\n"));
            assert!(!tab.is_changed());
            assert_eq!(tab.edited()[0].data, old.as_bytes());
            tab.edit("A=1\nB=3\n");
            assert!(tab.is_changed());
            assert_eq!(tab.edited()[0].data, new.as_bytes());
        }
    }
}
