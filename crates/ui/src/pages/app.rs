use std::{
    path::Path,
    time::{Duration, Instant},
};

use cli::{Error, apps, message};
use eframe::egui;
use mesh::undergrid::{GetAppLogsRequest, GetAppVolumesRequest};

use crate::{
    pages::{path_input, pick_folder},
    state::{BAD, State},
};

const LOG_INTERVAL: Duration = Duration::from_secs(3);

#[derive(Clone, Copy, PartialEq)]
enum Tab {
    Logs,
    Data,
}

/// One app with its tabs
pub struct AppPage {
    id: String,
    tab: Tab,
    error: Option<String>,
    is_loading: bool,

    /// All services if empty
    service: String,
    logs: String,
    logs_at: Option<Instant>,

    volumes: Option<Vec<String>>,
    volume: String,
    path: String,
    replace: bool,
}

impl AppPage {
    pub fn new(id: String) -> Self {
        Self {
            id,
            tab: Tab::Logs,
            error: None,
            is_loading: false,
            service: String::new(),
            logs: String::new(),
            logs_at: None,
            volumes: None,
            volume: String::new(),
            path: String::new(),
            replace: false,
        }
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
        for (tab, name) in [(Tab::Logs, "Logs"), (Tab::Data, "Data")] {
            if ui.selectable_label(page.tab == tab, name).clicked() {
                page.tab = tab;
                page.error = None;
            }
        }
    });
    if let Some(e) = &page.error {
        ui.colored_label(BAD, e);
    }
    ui.separator();
    match page.tab {
        Tab::Logs => show_logs(ui, state),
        Tab::Data => show_data(ui, state),
    }
    if is_closed {
        state.app = None;
    }
}

/// Ask the machine of the app, and forget the answer if another app was opened meanwhile
fn load<T: Send + 'static, F>(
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
    let id = page.id.clone();
    state.net.spawn(async move {
        let result = match target.connect().await {
            Ok(client) => work(client, id.clone()).await,
            Err(e) => Err(e),
        };
        move |state: &mut State| {
            let Some(page) = state.app.as_mut().filter(|p| p.id == id) else {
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
    let Some(page) = &mut state.app else {
        return;
    };
    let status = state.snapshot.as_ref();
    let status = status.and_then(|s| apps::live(&s.apps, &page.id));
    let report = status.and_then(|s| s.report.clone()).unwrap_or_default();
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

fn show_data(ui: &mut egui::Ui, state: &mut State) {
    let Some(page) = &mut state.app else {
        return;
    };
    let Some(volumes) = page.volumes.clone() else {
        if page.error.is_some() {
            if ui.button("Try again").clicked() {
                page.error = None;
            }
            return;
        }
        if !page.is_loading {
            load(
                state,
                |mut client, app_id| async move {
                    let request = GetAppVolumesRequest { app_id };
                    let response = client.get_app_volumes(request).await.map_err(message)?;
                    Ok(response.into_inner().volumes)
                },
                |page, volumes| {
                    page.volume = volumes.first().cloned().unwrap_or_default();
                    page.volumes = Some(volumes);
                },
            );
        }
        ui.weak("Loading...");
        return;
    };
    if volumes.is_empty() {
        ui.weak("This app has no volumes");
        return;
    }

    ui.label("Copy a whole volume between this PC and the app. The app stops for a moment.");
    ui.horizontal(|ui| {
        ui.label("Volume");
        for volume in volumes {
            ui.selectable_value(&mut page.volume, volume.clone(), volume);
        }
    });
    ui.horizontal(|ui| {
        path_input(
            ui,
            state,
            "Folder or .tar file on this PC",
            |s| s.app.as_mut().map(|a| &mut a.path),
            pick_folder,
        );
    });
    let Some(page) = &mut state.app else {
        return;
    };
    let (app, volume) = (page.id.clone(), page.volume.clone());
    let path = page.path.trim().to_string();
    ui.checkbox(
        &mut page.replace,
        "Delete the files that are in the volume now",
    );
    let replace = page.replace;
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
