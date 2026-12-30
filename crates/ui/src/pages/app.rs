use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use cli::{Error, apps, message};
use eframe::egui;
use mesh::undergrid::{AppReport, GetAppLogsRequest, GetAppVolumesRequest};

use crate::{
    pages::{
        commands::{self, CommandsTab},
        database::{self, DatabaseTab},
        files::{self, FilesTab},
        settings::{self, SettingsTab},
    },
    state::{BAD, State},
};

const LOG_INTERVAL: Duration = Duration::from_secs(3);

#[derive(Clone, Copy, PartialEq)]
enum Tab {
    Logs,
    Settings,
    Database,
    Files,
    Commands,
}

/// One app with its tabs
pub struct AppPage {
    pub id: String,
    /// Tells this page from an earlier one of the same app
    opened: Arc<()>,
    tab: Tab,
    pub error: Option<String>,
    pub is_loading: bool,

    /// All services if empty
    service: String,
    logs: String,
    logs_at: Option<Instant>,

    pub volumes: Option<Vec<String>>,
    pub settings: SettingsTab,
    pub database: DatabaseTab,
    pub files: FilesTab,
    pub commands: CommandsTab,
}

impl AppPage {
    pub fn new(id: String) -> Self {
        Self {
            id,
            opened: Arc::new(()),
            tab: Tab::Logs,
            error: None,
            is_loading: false,
            service: String::new(),
            logs: String::new(),
            logs_at: None,
            volumes: None,
            settings: SettingsTab::default(),
            database: DatabaseTab::default(),
            files: FilesTab::default(),
            commands: CommandsTab::default(),
        }
    }

    #[cfg(test)]
    pub fn open_env(&mut self, text: &str) {
        self.tab = Tab::Settings;
        self.settings = SettingsTab::with_env(text);
    }

    /// Something was edited but not saved
    pub fn is_changed(&self) -> bool {
        self.settings.is_changed() || self.database.is_changed() || self.files.is_changed()
    }
}

pub fn show(ui: &mut egui::Ui, state: &mut State) {
    let mut is_closed = false;
    let Some(page) = &mut state.app else {
        return;
    };
    ui.horizontal(|ui| {
        is_closed = ui.button("Back").clicked();
        ui.heading(&page.id);
        for (tab, name) in [
            (Tab::Logs, "Logs"),
            (Tab::Settings, "Settings"),
            (Tab::Database, "Database"),
            (Tab::Files, "Files"),
            (Tab::Commands, "Commands"),
        ] {
            if ui.selectable_label(page.tab == tab, name).clicked() {
                page.tab = tab;
                page.error = None;
            }
        }
        if page.is_loading && page.tab != Tab::Logs {
            ui.spinner();
        }
    });
    if let Some(e) = &page.error {
        ui.colored_label(BAD, e);
    }
    ui.separator();
    match page.tab {
        Tab::Logs => show_logs(ui, state),
        Tab::Settings => settings::show(ui, state),
        Tab::Database => database::show(ui, state),
        Tab::Files => files::show(ui, state),
        Tab::Commands => commands::show(ui, state),
    }
    if is_closed {
        state.leave_app(Box::new(|_| {}));
    }
}

/// What the machine of the app last said about it
pub fn report(state: &State) -> AppReport {
    let (Some(page), Some(snapshot)) = (&state.app, &state.snapshot) else {
        return AppReport::default();
    };
    let status = apps::live(&snapshot.apps, &page.id);
    status.and_then(|s| s.report.clone()).unwrap_or_default()
}

pub fn running_services(state: &State) -> Vec<String> {
    let services = report(state).services.into_iter();
    let running = services.filter(|s| s.state == "running");
    running.map(|s| s.name).collect()
}

/// None until they are loaded
pub fn volumes(ui: &mut egui::Ui, state: &mut State) -> Option<Vec<String>> {
    let page = state.app.as_ref()?;
    if page.volumes.is_some() {
        return page.volumes.clone();
    }
    if !page.is_loading && page.error.is_none() {
        load(
            state,
            |mut client, app_id| async move {
                let request = GetAppVolumesRequest { app_id };
                let response = client.get_app_volumes(request).await.map_err(message)?;
                Ok(response.into_inner().volumes)
            },
            |page, volumes| page.volumes = Some(volumes),
        );
    }
    if page_failed(state) && ui.button("Try again").clicked() {
        retry(state);
    }
    None
}

fn page_failed(state: &State) -> bool {
    state.app.as_ref().is_some_and(|p| p.error.is_some())
}

/// Something that loads by itself waits for this after an error
pub fn retry(state: &mut State) {
    if let Some(page) = &mut state.app {
        page.error = None;
    }
}

/// Ask the machine of the app, and forget the answer if the page was closed meanwhile
pub fn load<T: Send + 'static, F>(
    state: &mut State,
    work: impl FnOnce(cli::Client, String) -> F + Send + 'static,
    done: impl FnOnce(&mut AppPage, T) + Send + 'static,
) where
    F: Future<Output = Result<T, Error>> + Send,
{
    let (Some(page), Some(target)) = (&mut state.app, state.target.clone()) else {
        return;
    };
    page.is_loading = true;
    page.error = None;
    let (id, opened) = (page.id.clone(), page.opened.clone());
    state.net.spawn(async move {
        let result = match target.connect().await {
            Ok(client) => work(client, id).await,
            Err(e) => Err(e),
        };
        move |state: &mut State| {
            let page = state.app.as_mut();
            let Some(page) = page.filter(|p| Arc::ptr_eq(&p.opened, &opened)) else {
                return;
            };
            page.is_loading = false;
            match result {
                Ok(value) => {
                    page.error = None;
                    done(page, value);
                }
                Err(e) => page.error = Some(e.to_string()),
            }
        }
    });
}

fn show_logs(ui: &mut egui::Ui, state: &mut State) {
    let report = report(state);
    let Some(page) = &mut state.app else {
        return;
    };
    ui.horizontal(|ui| {
        let mut choices = vec![(String::new(), "All services".to_string())];
        choices.extend(
            report
                .services
                .into_iter()
                .map(|s| (s.name.clone(), s.name)),
        );
        for (service, name) in choices {
            if ui.selectable_label(page.service == service, name).clicked() {
                page.service = service;
                page.logs.clear();
                page.logs_at = None;
            }
        }
    });
    egui::ScrollArea::both()
        .stick_to_bottom(true)
        .auto_shrink(false)
        .show(ui, |ui| {
            let mut logs = page.logs.as_str();
            ui.add(
                egui::TextEdit::multiline(&mut logs)
                    .font(egui::TextStyle::Monospace)
                    .desired_width(f32::INFINITY),
            );
        });

    let is_due = page.logs_at.is_none_or(|at| at.elapsed() >= LOG_INTERVAL);
    if is_due && !page.is_loading {
        page.logs_at = Some(Instant::now());
        let service = page.service.clone();
        let request_service = service.clone();
        load(
            state,
            |mut client, app_id| async move {
                let request = GetAppLogsRequest {
                    app_id,
                    service: request_service,
                };
                let response = client.get_app_logs(request).await.map_err(message)?;
                Ok(response.into_inner().logs)
            },
            move |page, logs| {
                if page.service == service {
                    page.logs = logs;
                }
            },
        );
    }
}
