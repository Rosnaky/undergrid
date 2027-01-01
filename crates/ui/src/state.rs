use std::{
    path::PathBuf,
    time::{Duration, Instant},
};

use cli::Error;
use eframe::egui::{self, Color32, RichText};

use crate::{
    net::{Net, Snapshot, Target, UpdateSender, load},
    pages::{self, app::AppPage},
};

const REFRESH_INTERVAL: Duration = Duration::from_secs(3);

pub const GOOD: Color32 = Color32::from_rgb(90, 180, 110);
pub const BAD: Color32 = Color32::from_rgb(225, 95, 85);
pub const WAITING: Color32 = Color32::from_rgb(220, 165, 60);

#[derive(Clone, Copy, PartialEq)]
pub enum Page {
    Machines,
    Apps,
    Jobs,
}

/// Something that runs in the background, shown at the bottom
pub struct Task {
    id: u64,
    title: String,
    line: String,
    result: Option<bool>,
}

pub type Action = Box<dyn FnOnce(&mut State)>;

/// A question before something is changed
pub struct Question {
    pub title: String,
    pub text: String,
    pub answers: Vec<(String, Action)>,
}

pub struct State {
    pub net: Net,
    pub page: Page,
    pub address: String,
    pub new_token: String,
    pub target: Option<Target>,
    pub snapshot: Option<Snapshot>,
    pub error: Option<String>,
    refreshed: Option<Instant>,
    is_refreshing: bool,
    pub question: Option<Question>,
    tasks: Vec<Task>,
    last_task: u64,
    can_close: bool,
    /// Counts the folders that were read, to ignore those that were cancelled
    pub last_read: u64,
    /// The app that is open
    pub app: Option<AppPage>,
    pub deploy_dir: String,
    pub job_file: String,
    pub commit: String,
}

impl State {
    pub fn new(ctx: egui::Context) -> std::io::Result<Self> {
        ctx.all_styles_mut(|style| {
            style.spacing.item_spacing = egui::vec2(8.0, 6.0);
            style.spacing.button_padding = egui::vec2(8.0, 4.0);
        });
        Ok(Self {
            net: Net::new(ctx)?,
            page: Page::Apps,
            address: address_file()
                .and_then(|f| std::fs::read_to_string(f).ok())
                .unwrap_or_default(),
            new_token: String::new(),
            target: None,
            snapshot: None,
            error: None,
            refreshed: None,
            is_refreshing: false,
            question: None,
            tasks: vec![],
            last_task: 0,
            can_close: false,
            last_read: 0,
            app: None,
            deploy_dir: String::new(),
            job_file: String::new(),
            commit: String::new(),
        })
    }

    /// Also called while the window is hidden
    pub fn update(&mut self, ctx: &egui::Context) {
        for update in self.net.updates() {
            update(self);
        }
        self.ask_before_closing(ctx);
    }

    pub fn show(&mut self, ui: &mut egui::Ui) {
        self.show_page(ui);
        self.show_question(ui.ctx());
    }

    /// Closing the window stops what runs in the background
    fn ask_before_closing(&mut self, ctx: &egui::Context) {
        let running = self.tasks.iter().filter(|t| t.result.is_none());
        let running: Vec<_> = running.map(|t| t.title.clone()).collect();
        let is_closing = ctx.input(|i| i.viewport().close_requested());
        let is_changed = self.app.as_ref().is_some_and(|a| a.is_changed());
        if !is_closing || self.can_close || (running.is_empty() && !is_changed) {
            return;
        }
        let mut text = String::new();
        if is_changed {
            text += "Your changes are not saved yet. ";
        }
        if !running.is_empty() {
            let running = running.join(", ");
            text += &format!("This is still running and may stop halfway: {}", running);
        }
        ctx.send_viewport_cmd(egui::ViewportCommand::CancelClose);
        ctx.send_viewport_cmd(egui::ViewportCommand::Minimized(false));
        ctx.send_viewport_cmd(egui::ViewportCommand::Focus);
        let ctx = ctx.clone();
        self.ask(
            "Close anyway?".to_string(),
            text,
            "Close",
            Box::new(move |state| {
                state.can_close = true;
                ctx.send_viewport_cmd(egui::ViewportCommand::Close);
            }),
        );
    }

    fn show_page(&mut self, ui: &mut egui::Ui) {
        if self.target.is_none() {
            egui::CentralPanel::default().show(ui, |ui| pages::connect::show(ui, self));
            return;
        }
        self.refresh_if_due();
        ui.ctx().request_repaint_after(REFRESH_INTERVAL);

        egui::Panel::top("pages").show(ui, |ui| self.show_header(ui));
        if !self.tasks.is_empty() {
            egui::Panel::bottom("tasks").show(ui, |ui| self.show_tasks(ui));
        }
        egui::CentralPanel::default().show(ui, |ui| {
            let snapshot = self.snapshot.as_ref();
            let problem = self.error.clone();
            if let Some(e) = problem.or(snapshot.and_then(|s| s.problem.clone())) {
                ui.colored_label(BAD, e);
            }
            if self.snapshot.is_none() {
                ui.label("Loading...");
                return;
            }
            egui::ScrollArea::vertical()
                .auto_shrink(false)
                .show(ui, |ui| match (self.page, self.app.is_some()) {
                    (Page::Machines, _) => pages::machines::show(ui, self),
                    (Page::Apps, false) => pages::apps::show(ui, self),
                    (Page::Apps, true) => pages::app::show(ui, self),
                    (Page::Jobs, _) => pages::jobs::show(ui, self),
                });
        });
    }

    fn show_header(&mut self, ui: &mut egui::Ui) {
        ui.add_space(4.0);
        ui.horizontal(|ui| {
            ui.heading("Undergrid");
            ui.add_space(12.0);
            for (page, name) in [
                (Page::Apps, "Apps"),
                (Page::Machines, "Machines"),
                (Page::Jobs, "Jobs"),
            ] {
                if ui.selectable_label(self.page == page, name).clicked() {
                    self.leave_app(Box::new(move |state| state.page = page));
                }
            }
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                if ui.button("Disconnect").clicked() {
                    self.leave_app(Box::new(|state| state.disconnect()));
                }
                ui.weak(&self.address);
            });
        });
        ui.add_space(4.0);
    }

    fn show_tasks(&mut self, ui: &mut egui::Ui) {
        ui.add_space(4.0);
        let mut closed = None;
        for task in &self.tasks {
            ui.horizontal_wrapped(|ui| {
                match task.result {
                    None => drop(ui.spinner()),
                    Some(ok) => {
                        let color = if ok { GOOD } else { BAD };
                        ui.label(RichText::new(if ok { "Done" } else { "Failed" }).color(color));
                    }
                }
                ui.label(&task.title);
                ui.weak(&task.line);
                if task.result.is_some() && ui.small_button("Close").clicked() {
                    closed = Some(task.id);
                }
            });
        }
        self.tasks.retain(|t| Some(t.id) != closed);
        ui.add_space(4.0);
    }

    fn show_question(&mut self, ctx: &egui::Context) {
        let Some(question) = &self.question else {
            return;
        };
        let mut chosen = None;
        let modal = egui::Modal::new(egui::Id::unique("question")).show(ctx, |ui| {
            ui.set_width(420.0);
            ui.heading(&question.title);
            egui::ScrollArea::vertical()
                .max_height(350.0)
                .show(ui, |ui| ui.label(&question.text));
            ui.add_space(8.0);
            ui.horizontal(|ui| {
                if ui.button("Cancel").clicked() {
                    ui.close();
                }
                for (i, (answer, _)) in question.answers.iter().enumerate() {
                    if ui.button(answer).clicked() {
                        chosen = Some(i);
                    }
                }
            });
        });
        if let Some(i) = chosen {
            let mut question = self.question.take();
            if let Some(question) = &mut question {
                (question.answers.swap_remove(i).1)(self);
            }
        } else if modal.should_close() {
            self.question = None;
        }
    }

    pub fn ask(&mut self, title: String, text: String, answer: &str, action: Action) {
        self.question = Some(Question {
            title,
            text,
            answers: vec![(answer.to_string(), action)],
        });
    }

    /// Close the open app and go on, but ask first if changes would be lost
    pub fn leave_app(&mut self, next: Action) {
        if self.app.as_ref().is_some_and(|a| a.is_changed()) {
            self.ask(
                "Discard your changes?".to_string(),
                "They are not saved yet.".to_string(),
                "Discard",
                Box::new(|state| {
                    state.app = None;
                    next(state);
                }),
            );
        } else {
            self.app = None;
            next(self);
        }
    }

    pub fn connect(&mut self, target: Target) {
        if let Some(file) = address_file() {
            // Only saves typing it again
            let _ = file.parent().map(std::fs::create_dir_all);
            let _ = std::fs::write(file, &target.address);
        }
        self.address = target.address.clone();
        self.target = Some(target);
        self.refresh();
    }

    pub fn disconnect(&mut self) {
        self.target = None;
        self.snapshot = None;
        self.error = None;
        self.app = None;
        self.question = None;
    }

    fn refresh_if_due(&mut self) {
        let is_due = |at: Instant| at.elapsed() >= REFRESH_INTERVAL;
        if self.refreshed.is_none_or(is_due) {
            self.refresh();
        }
    }

    pub fn refresh(&mut self) {
        let Some(target) = self.target.clone().filter(|_| !self.is_refreshing) else {
            return;
        };
        self.is_refreshing = true;
        let address = target.address.clone();
        let new_token = self.new_token.clone();
        self.net.spawn(async move {
            let result = load(target).await;
            move |state: &mut State| {
                state.is_refreshing = false;
                state.refreshed = Some(Instant::now());
                if state.target.as_ref().is_none_or(|t| t.address != address) {
                    return;
                }
                match result {
                    Ok(snapshot) => {
                        state.snapshot = Some(snapshot);
                        state.error = None;
                        if !new_token.is_empty() {
                            match save_token(&new_token) {
                                Ok(()) => state.new_token.clear(),
                                Err(e) => state.error = Some(format!("Token not saved: {}", e)),
                            }
                        }
                    }
                    Err(e) => state.error = Some(e.to_string()),
                }
            }
        });
    }

    /// Do something in the background and show how it goes
    pub fn start<F>(&mut self, title: String, work: impl FnOnce(Target, Progress) -> F)
    where
        F: Future<Output = Result<String, Error>> + Send + 'static,
    {
        let Some(target) = self.target.clone() else {
            return;
        };
        self.last_task += 1;
        let id = self.last_task;
        self.tasks.push(Task {
            id,
            title,
            line: String::new(),
            result: None,
        });
        let progress = Progress {
            id,
            sender: self.net.sender(),
        };
        let work = work(target, progress);
        self.net.spawn(async move {
            let result = work.await;
            move |state: &mut State| {
                if let Some(task) = state.tasks.iter_mut().find(|t| t.id == id) {
                    task.result = Some(result.is_ok());
                    task.line = result.unwrap_or_else(|e| e.to_string());
                }
                state.refresh();
            }
        });
    }
}

/// Shows what a task is doing
#[derive(Clone)]
pub struct Progress {
    id: u64,
    sender: UpdateSender,
}

impl Progress {
    pub fn show(&self, line: String) {
        let id = self.id;
        self.sender.send(Box::new(move |state| {
            if let Some(task) = state.tasks.iter_mut().find(|t| t.id == id) {
                task.line = line;
            }
        }));
    }
}

pub fn token_file() -> Option<PathBuf> {
    Some(std::env::home_dir()?.join(".undergrid").join("token"))
}

fn address_file() -> Option<PathBuf> {
    Some(std::env::home_dir()?.join(".undergrid").join("ui-address"))
}

/// Save a token like the CLI expects it
fn save_token(text: &str) -> Result<(), Error> {
    let file = token_file().ok_or("HOME directory not found")?;
    if let Some(dir) = file.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let mut options = std::fs::OpenOptions::new();
    // Never replaces the token of a node
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    std::io::Write::write_all(&mut options.open(file)?, text.trim().as_bytes())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::net::Node;
    use egui_kittest::{
        Harness,
        kittest::{NodeT, Queryable},
    };
    use mesh::{
        auth::Token,
        undergrid::{App, AppStatus, CopyInfo, CopySource, GetAppsResponse, NodeInfo},
    };

    /// Nothing listens there, so the state is never refreshed
    fn window<'a>(address: &str) -> Harness<'a, State> {
        let mut state = State::new(egui::Context::default()).unwrap();
        state.target = Some(Target {
            address: "http://127.0.0.1:9".to_string(),
            token: Token::new(&"a".repeat(32)).unwrap(),
        });
        let app = App {
            id: "pineventory".to_string(),
            node_id: "a".to_string(),
            running: true,
            ..Default::default()
        };
        state.snapshot = Some(Snapshot {
            apps: GetAppsResponse {
                apps: vec![AppStatus {
                    app: Some(app),
                    hostname: "laptop".to_string(),
                    address: address.to_string(),
                    online: !address.is_empty(),
                    ..Default::default()
                }],
                ..Default::default()
            },
            ..Default::default()
        });
        let show = |ui: &mut egui::Ui, state: &mut State| {
            state.update(ui.ctx());
            state.show(ui);
        };
        Harness::new_ui_state(show, state)
    }

    #[test]
    fn secrets_are_hidden_and_changes_are_not_lost() {
        let mut window = window("http://127.0.0.1:1");
        let mut page = AppPage::new("pineventory".to_string());
        page.open_env("# comment\nTOKEN=hunter2\n");
        window.state_mut().app = Some(page);
        window.run_steps(3);
        assert!(window.query_by_label("TOKEN").is_some());
        assert!(window.query_by_value("hunter2").is_none());
        window.get_by_label("Show").click();
        window.run_steps(3);
        assert!(window.query_all_by_value("hunter2").next().is_some());

        window.get_by_label("Back").click();
        window.run_steps(3);
        assert!(window.state().app.is_none());

        let mut page = AppPage::new("pineventory".to_string());
        page.open_env("TOKEN=hunter2");
        page.settings.edit("TOKEN=new");
        window.state_mut().app = Some(page);
        window.run_steps(3);
        let viewport = egui::ViewportId::ROOT;
        let viewport = window.input_mut().viewports.entry(viewport).or_default();
        viewport.events.push(egui::ViewportEvent::Close);
        window.step();
        assert_eq!(
            window.state().question.as_ref().unwrap().title,
            "Close anyway?"
        );
        window.state_mut().question = None;
        window.run_steps(2);
        window.get_by_label("Back").click();
        window.run_steps(3);
        assert!(window.state().app.is_some());
        window.get_by_label("Discard").click();
        window.run_steps(3);
        assert!(window.state().app.is_none());
    }

    #[test]
    fn late_answers_are_forgotten() {
        let mut state = State::new(egui::Context::default()).unwrap();
        state.target = Some(Target {
            address: "http://127.0.0.1:1".to_string(),
            token: Token::new(&"a".repeat(32)).unwrap(),
        });
        for is_reopened in [false, true] {
            state.app = Some(AppPage::new("pineventory".to_string()));
            pages::app::load(&mut state, |_, _| async { Ok(()) }, |_, _| {});
            if is_reopened {
                state.app = Some(AppPage::new("pineventory".to_string()));
            }
            state.net.wait_for_update()(&mut state);
            let page = state.app.as_ref().unwrap();
            assert_eq!(page.error.is_none(), is_reopened);
        }
    }

    #[test]
    fn undo_stays_in_one_app() {
        let mut window = window("http://127.0.0.1:1");
        for value in ["one", "two"] {
            let mut page = AppPage::new("pineventory".to_string());
            page.open_env(&format!("TOKEN={value}"));
            window.state_mut().app = Some(page);
            window.run_steps(3);
            window.get_by_label("Show").click();
            window.run_steps(3);
            let input = window.get_all_by_value(value).next().unwrap();
            input.focus();
            input.type_text("X");
            window.run_steps(3);
            let text = window.state().app.as_ref().unwrap().settings.text();
            assert!(text.contains('X'));
        }
        for _ in 0..3 {
            window.key_press_modifiers(egui::Modifiers::COMMAND, egui::Key::Z);
            window.run_steps(3);
        }
        let text = window.state().app.as_ref().unwrap().settings.text();
        assert_eq!(text, "TOKEN=two");
    }

    #[test]
    fn missing_quote_hides_no_variables() {
        let mut window = window("http://127.0.0.1:1");
        let mut page = AppPage::new("pineventory".to_string());
        page.open_env("A=\"one\"\nB=two");
        window.state_mut().app = Some(page);
        window.run_steps(3);
        window.get_all_by_label("Show").next().unwrap().click();
        window.run_steps(3);
        window.get_all_by_value("\"one\"").next().unwrap().focus();
        window.run_steps(3);
        window.key_press(egui::Key::End);
        window.key_press(egui::Key::Backspace);
        window.run_steps(3);
        window.get_by_label("A");
        window.get_by_label("B");
        let settings = &window.state().app.as_ref().unwrap().settings;
        assert_eq!(settings.text(), "A=\"one\nB=two");

        // After the visible value of A
        let inputs = window.get_all_by_role(egui::accesskit::Role::TextInput);
        let new_name = inputs.into_iter().nth(1).unwrap();
        new_name.focus();
        new_name.type_text("NEW");
        window.run_steps(3);
        window.get_by_label("Add").click();
        window.run_steps(3);
        window.get_by_label("NEW");
        let settings = &window.state().app.as_ref().unwrap().settings;
        assert_eq!(settings.text(), "A=\"one\nB=two\nNEW=\n");
    }

    #[test]
    fn settings_wait_for_an_answer() {
        let mut window = window("http://127.0.0.1:1");
        let mut page = AppPage::new("pineventory".to_string());
        page.open_env("TOKEN=hunter2");
        page.settings.edit("TOKEN=new");
        window.state_mut().app = Some(page);
        for is_loading in [false, true] {
            window.state_mut().app.as_mut().unwrap().is_loading = is_loading;
            window.run_steps(2);
            for label in ["Show", "Discard changes", "Save and restart app..."] {
                let node = window.get_by_label(label);
                assert_eq!(node.accesskit_node().is_disabled(), is_loading);
            }
        }
    }

    #[test]
    fn changes_need_a_confirmation() {
        let online = "http://127.0.0.1:1";
        for (address, button, answer) in [
            (online, "Stop...", "Stop"),
            (online, "Remove...", "Copy and remove"),
            (online, "Remove...", "Leave data there"),
            ("", "Remove...", "Remove"),
        ] {
            let mut window = window(address);
            window.run_steps(2);
            window.get_by_label(button).click();
            window.run_steps(3);
            assert!(window.state().question.is_some());
            assert!(window.state().tasks.is_empty());

            window.get_by_label("Cancel").click();
            window.run_steps(3);
            assert!(window.state().question.is_none());
            assert!(window.state().tasks.is_empty());

            window.get_by_label(button).click();
            window.run_steps(3);
            window.get_by_label(answer).click();
            window.run_steps(3);
            assert!(window.state().question.is_none());
            assert_eq!(window.state().tasks.len(), 1);
        }
    }

    #[test]
    fn offline_app_can_be_moved() {
        let mut window = window("");
        let snapshot = window.state_mut().snapshot.as_mut().unwrap();
        let node = |id: &str, hostname: &str, version: Option<&str>| Node {
            info: NodeInfo {
                node_id: id.to_string(),
                hostname: hostname.to_string(),
                ..Default::default()
            },
            version: version.map(String::from),
        };
        snapshot.nodes = vec![node("a", "laptop", None), node("b", "desktop", Some("1"))];
        snapshot.apps.copies = vec![CopySource {
            copy: Some(CopyInfo {
                app_id: "pineventory".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        }];
        window.run_steps(2);
        window.get_by_label_contains("Move to").click();
        window.run_steps(3);
        window.get_by_label("desktop").click();
        window.run_steps(3);
        let question = window.state().question.as_ref().unwrap();
        assert_eq!(question.title, "Move pineventory to desktop?");
        assert!(question.text.contains("removed from the cluster"));
        window.get_by_label("Move").click();
        window.run_steps(3);
        assert_eq!(window.state().tasks.len(), 1);
    }

    #[test]
    fn cancelled_folder_is_not_deployed() {
        let dir = std::env::temp_dir().join(format!("undergrid-ui-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("docker-compose.yml"), "").unwrap();
        let app = "[app]\nid = 'x'\ncpu_cores = 1.0\nmemory_bytes = 1\ndisk_bytes = 1";
        std::fs::write(dir.join("undergrid.toml"), app).unwrap();
        let mut window = window("");
        let state = window.state_mut();
        pages::apps::deploy(state, dir.clone());
        state.question = None;
        pages::apps::deploy(state, dir.join("missing"));
        let read = |state: &mut State| {
            let update = state.net.wait_for_update();
            update(state);
        };
        read(state);
        read(state);
        assert!(state.tasks.is_empty());
        let question = state.question.as_ref().unwrap();
        assert_eq!(question.title, "This folder cannot be deployed");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn closing_asks_while_something_runs() {
        let mut window = window("http://127.0.0.1:1");
        for is_running in [false, true] {
            if is_running {
                let wait = |_, _| std::future::pending();
                window.state_mut().start("Copy".to_string(), wait);
            }
            let viewport = egui::ViewportId::ROOT;
            let viewport = window.input_mut().viewports.entry(viewport).or_default();
            viewport.events.push(egui::ViewportEvent::Close);
            window.step();
            assert_eq!(window.state().question.is_some(), is_running);
        }
        window.run_steps(2);
        window.get_by_label("Close").click();
        window.run_steps(2);
        assert!(window.state().can_close);
    }
}
