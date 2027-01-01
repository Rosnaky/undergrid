use std::path::PathBuf;

use cli::{
    Error,
    apps::{self, Data},
};
use eframe::egui;
use mesh::undergrid::{App, AppStatus, CopyInfo, GetAppsResponse};

use crate::{
    pages::{app::AppPage, path_input, pick_folder},
    state::{Action, BAD, GOOD, Question, State, WAITING},
};

enum Clicked {
    Open(String),
    Start(String),
    Stop(String),
    Move(String, String),
    Remove(String),
    Recover(String, String),
    Forget(String, CopyInfo),
}

pub fn show(ui: &mut egui::Ui, state: &mut State) {
    ui.horizontal(|ui| {
        path_input(
            ui,
            state,
            "Folder with undergrid.toml",
            |s| Some(&mut s.deploy_dir),
            pick_folder,
        );
        let dir = state.deploy_dir.trim().to_string();
        if ui
            .add_enabled(!dir.is_empty(), egui::Button::new("Deploy"))
            .on_hover_text("Starts a new app, or updates one")
            .clicked()
        {
            deploy(state, dir.into());
        }
    });
    ui.separator();

    let Some(snapshot) = &state.snapshot else {
        return;
    };
    let mut clicked = None;
    if snapshot.apps.apps.is_empty() && snapshot.problem.is_none() {
        ui.weak("No apps yet");
    }
    let nodes: Vec<&str> = snapshot
        .nodes
        .iter()
        .filter(|n| n.version.is_some())
        .map(|n| n.info.hostname.as_str())
        .collect();
    for status in &snapshot.apps.apps {
        ui.group(|ui| {
            ui.set_width(ui.available_width());
            show_app(ui, status, &snapshot.apps, &nodes, &mut clicked);
        });
    }

    let removed = apps::removed_apps(&snapshot.apps);
    if !removed.is_empty() {
        ui.add_space(12.0);
        ui.label("Removed apps");
    }
    for (name, copy) in removed {
        ui.horizontal(|ui| {
            ui.strong(&name);
            let places = apps::holders(&snapshot.apps, &copy).join(", ");
            ui.label(format!("{} on {}", apps::describe_copy(&copy), places));
            if ui.button("Start again").clicked() {
                clicked = Some(Clicked::Start(name.clone()));
            }
            if ui.button("Delete copies...").clicked() {
                clicked = Some(Clicked::Forget(name.clone(), copy));
            }
        });
    }
    if let Some(clicked) = clicked {
        handle(state, clicked);
    }
}

fn show_app(
    ui: &mut egui::Ui,
    status: &AppStatus,
    known: &GetAppsResponse,
    nodes: &[&str],
    clicked: &mut Option<Clicked>,
) {
    let app = status.app.clone().unwrap_or_default();
    ui.horizontal(|ui| {
        ui.strong(&app.id);
        let (color, text) = summary(status, &app);
        ui.colored_label(color, text);
    });
    // The first line is already shown
    let details = apps::describe(status);
    for line in details.lines().skip(1) {
        ui.label(line.trim());
    }
    for line in apps::describe_copies(status, known).lines() {
        ui.weak(line.trim());
    }
    ui.horizontal(|ui| {
        if ui.button("Open").clicked() {
            *clicked = Some(Clicked::Open(app.id.clone()));
        }
        if app.running {
            if ui.button("Stop...").clicked() {
                *clicked = Some(Clicked::Stop(app.id.clone()));
            }
        } else if ui.button("Start").clicked() {
            *clicked = Some(Clicked::Start(app.id.clone()));
        }
        if !app.node_id.is_empty() {
            // A machine that was set up again has the same name
            let others = nodes.iter();
            let others = others.filter(|n| !status.online || **n != status.hostname);
            let others: Vec<_> = others.collect();
            ui.add_enabled_ui(!others.is_empty(), |ui| {
                ui.menu_button("Move to", |ui| {
                    for node in others {
                        if ui.button(*node).clicked() {
                            let (app, node) = (app.id.clone(), node.to_string());
                            *clicked = Some(match status.online {
                                true => Clicked::Move(app, node),
                                false => Clicked::Recover(app, node),
                            });
                        }
                    }
                })
                .response
                .on_disabled_hover_text("No other machine is online");
            });
        }
        if ui.button("Remove...").clicked() {
            *clicked = Some(Clicked::Remove(app.id.clone()));
        }
    });
}

fn summary(status: &AppStatus, app: &App) -> (egui::Color32, String) {
    let report = status.report.clone().unwrap_or_default();
    if app.node_id.is_empty() {
        return (
            WAITING,
            "waiting for a machine with enough room".to_string(),
        );
    }
    if !status.online {
        return (BAD, format!("{} is offline", status.hostname));
    }
    if !app.running {
        return (WAITING, format!("stopped on {}", status.hostname));
    }
    let is_bad = report.failing
        || !report.error.is_empty()
        || (report.services.iter()).any(|s| {
            let has_failed = s.state == "exited" && s.exit_code != 0;
            s.health == "unhealthy" || s.state == "restarting" || has_failed
        });
    if is_bad {
        return (BAD, format!("has a problem on {}", status.hostname));
    }
    if report.services.is_empty() || report.services.iter().any(|s| s.health == "starting") {
        return (WAITING, format!("starting on {}", status.hostname));
    }
    if report.services.iter().all(|s| s.state == "exited") {
        return (WAITING, format!("has ended on {}", status.hostname));
    }
    (GOOD, format!("running on {}", status.hostname))
}

fn handle(state: &mut State, clicked: Clicked) {
    match clicked {
        Clicked::Open(app) => state.app = Some(AppPage::new(app)),
        Clicked::Start(app) => state.start(format!("Start {}", app), |target, _| async move {
            apps::start(&mut target.connect().await?, &app).await
        }),
        Clicked::Stop(app) => state.ask(
            format!("Stop {}?", app),
            "It stays stopped until you start it again. Its data is kept.".to_string(),
            "Stop",
            Box::new(move |state| {
                state.start(format!("Stop {}", app), |target, _| async move {
                    apps::stop(&mut target.connect().await?, &app).await
                });
            }),
        ),
        Clicked::Move(app, node) => state.ask(
            format!("Move {} to {}?", app, node),
            "The app is stopped while its data is copied, which can take a while.".to_string(),
            "Move",
            Box::new(move |state| {
                state.start(
                    format!("Move {} to {}", app, node),
                    |target, _| async move {
                        let mut client = target.connect().await?;
                        apps::move_to(&mut client, &target.token, &app, &node).await
                    },
                );
            }),
        ),
        Clicked::Remove(app) => ask_remove(state, app),
        Clicked::Recover(app, node) => {
            let Some(snapshot) = &state.snapshot else {
                return;
            };
            let Some(status) = apps::live(&snapshot.apps, &app) else {
                return;
            };
            let copy = match apps::recoverable(&snapshot.apps, &app) {
                Ok(copy) => copy,
                Err(e) => {
                    state.question = Some(Question {
                        title: format!("{} cannot be recovered", app),
                        text: e.to_string(),
                        answers: vec![],
                    });
                    return;
                }
            };
            let members: Vec<_> = snapshot.nodes.iter().map(|n| &n.info).collect();
            let blocked_by = apps::blocked_by(&members, snapshot.leader_id.as_deref(), status);
            let blocked_by = blocked_by.cloned();
            state.ask(
                format!("Move {} to {}?", app, node),
                apps::describe_recovery(&copy, &status.hostname, blocked_by.is_some()),
                "Move",
                Box::new(move |state| {
                    state.start(
                        format!("Move {} to {}", app, node),
                        |target, _| async move {
                            let mut client = target.connect().await?;
                            apps::recover(&mut client, &app, Some(node), blocked_by.as_ref()).await
                        },
                    );
                }),
            );
        }
        Clicked::Forget(name, copy) => state.ask(
            format!("Delete all copies of {}?", name),
            "Its data is gone for good. Machines that are off keep their copy, \
             so do this again once they are on."
                .to_string(),
            "Delete",
            Box::new(move |state| {
                state.start(format!("Delete copies of {}", name), |target, _| async move {
                    apps::forget(&mut target.connect().await?, copy).await
                });
            }),
        ),
    }
}

fn ask_remove(state: &mut State, app: String) {
    let action = |app: String, keep_volumes| -> Action {
        Box::new(move |state| {
            state.start(format!("Remove {}", app), |target, _| async move {
                let mut client = target.connect().await?;
                apps::remove(&mut client, &target.token, &app, keep_volumes).await
            });
        })
    };
    let known = state.snapshot.as_ref().map(|s| &s.apps);
    let status = known.and_then(|known| apps::live(known, &app));
    if let Some(status) = status.filter(|s| s.address.is_empty()) {
        state.question = Some(Question {
            title: format!("Remove {}?", app),
            text: apps::describe_removal(status, false),
            answers: vec![(
                "Remove".to_string(),
                Box::new(move |state| {
                    state.start(format!("Remove {}", app), |target, _| async move {
                        apps::remove_offline(&mut target.connect().await?, &app).await
                    });
                }),
            )],
        });
        return;
    }
    state.question = Some(Question {
        title: format!("Remove {}?", app),
        text: "A last copy is made first, so you can start the app again later. \
               You can also leave its data on the machine instead, without a new copy."
            .to_string(),
        answers: vec![
            ("Copy and remove".to_string(), action(app.clone(), false)),
            ("Leave data there".to_string(), action(app, true)),
        ],
    });
}

/// Reading a big folder takes a while. Nothing happens if this is cancelled
pub fn deploy(state: &mut State, dir: PathBuf) {
    const READING: &str = "Reading the folder...";
    let Some(target) = state.target.clone() else {
        return;
    };
    state.question = Some(Question {
        title: READING.to_string(),
        text: dir.display().to_string(),
        answers: vec![],
    });
    state.last_read += 1;
    let read = state.last_read;
    state.net.spawn(async move {
        let load = move || apps::load(&dir, &target.token);
        let app = tokio::task::spawn_blocking(load).await;
        let app = app.unwrap_or_else(|e| Err(e.into()));
        move |state: &mut State| {
            let is_open = state.question.as_ref().is_some_and(|q| q.title == READING);
            if is_open && state.last_read == read {
                state.question = None;
                ask_deploy(state, app);
            }
        }
    });
}

fn ask_deploy(state: &mut State, app: Result<App, Error>) {
    let Some(snapshot) = &state.snapshot else {
        return;
    };
    let app = match app {
        Ok(app) => app,
        Err(e) => {
            state.question = Some(Question {
                title: "This folder cannot be deployed".to_string(),
                text: e.to_string(),
                answers: vec![],
            });
            return;
        }
    };
    let id = app.id.clone();
    let action = |data: Option<Data>| -> Action {
        let app = app.clone();
        Box::new(move |state| {
            state.start(format!("Deploy {}", app.id), |target, _| async move {
                let mut client = target.connect().await?;
                let known = apps::get_apps(&mut client).await?;
                apps::deploy(&mut client, &known, app, data).await
            });
        })
    };
    if apps::live(&snapshot.apps, &id).is_some() {
        let text =
            "All of its containers restart with the files from this folder. Its data is kept.";
        state.ask(
            format!("Update {}?", id),
            text.to_string(),
            "Update",
            action(None),
        );
    } else if let Some(copy) = apps::removed(&snapshot.apps, &id) {
        state.question = Some(Question {
            title: format!("{} was removed before", id),
            text: format!("There is a {}.", apps::describe_copy(&copy)),
            answers: vec![
                ("Start with this data".to_string(), action(Some(Data::Last))),
                ("Start empty".to_string(), action(Some(Data::Fresh))),
            ],
        });
    } else {
        action(None)(state);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mesh::undergrid::{AppReport, ServiceReport};

    #[test]
    fn only_running_apps_are_green() {
        let color = |services: &[(&str, i32)]| {
            let services = services.iter().map(|(state, exit_code)| ServiceReport {
                state: state.to_string(),
                exit_code: *exit_code,
                ..Default::default()
            });
            let status = AppStatus {
                online: true,
                report: Some(AppReport {
                    services: services.collect(),
                    ..Default::default()
                }),
                ..Default::default()
            };
            let app = App {
                node_id: "a".to_string(),
                running: true,
                ..Default::default()
            };
            summary(&status, &app).0
        };
        assert_eq!(color(&[("running", 0), ("exited", 0)]), GOOD);
        assert_eq!(color(&[("running", 0), ("exited", 1)]), BAD);
        assert_eq!(color(&[("exited", 0)]), WAITING);
        assert_eq!(color(&[]), WAITING);
    }
}
