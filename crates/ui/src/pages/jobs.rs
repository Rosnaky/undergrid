use cli::jobs;
use eframe::egui;
use mesh::undergrid::JobStatus;

use crate::{
    pages::path_input,
    state::{BAD, GOOD, State, WAITING},
};

pub fn show(ui: &mut egui::Ui, state: &mut State) {
    ui.horizontal(|ui| {
        path_input(
            ui,
            state,
            "Job file, for example job.toml",
            |s| Some(&mut s.job_file),
            || {
                rfd::FileDialog::new()
                    .add_filter("Jobs", &["toml"])
                    .pick_file()
            },
        );
        let file = state.job_file.trim().to_string();
        if ui
            .add_enabled(!file.is_empty(), egui::Button::new("Submit"))
            .clicked()
        {
            state.start(format!("Submit {}", file), |target, _| async move {
                jobs::submit(&mut target.connect().await?, &file).await
            });
        }
    });
    ui.separator();

    let Some(snapshot) = &state.snapshot else {
        return;
    };
    if snapshot.jobs.is_empty() && snapshot.problem.is_none() {
        ui.weak("No jobs. A job runs tasks once, use apps for things that keep running.");
    }
    let hostname = |id: &str| {
        let mut nodes = snapshot.nodes.iter();
        let node = nodes.find(|n| n.info.node_id == id);
        node.map_or(id.to_string(), |n| n.info.hostname.clone())
    };
    let mut jobs: Vec<_> = snapshot.jobs.iter().collect();
    jobs.sort_by_key(|j| (j.elapsed_ms, &j.job_id));
    for job in jobs {
        ui.group(|ui| {
            ui.set_width(ui.available_width());
            ui.horizontal(|ui| {
                ui.strong(&job.job_id);
                show_status(ui, job.status, job.elapsed_ms);
            });
            if !job.error.is_empty() {
                ui.label(&job.error);
            }
            egui::Grid::new(&job.job_id).show(ui, |ui| {
                for task in &job.tasks {
                    let spec = task.spec.clone().unwrap_or_default();
                    ui.label(spec.id);
                    ui.horizontal(|ui| show_status(ui, task.status, task.elapsed_ms));
                    ui.weak(hostname(&task.node_id));
                    ui.label(&task.error);
                    ui.end_row();
                }
            });
        });
    }
}

fn show_status(ui: &mut egui::Ui, status: i32, elapsed_ms: u64) {
    let secs = elapsed_ms / 1000;
    match JobStatus::try_from(status) {
        Ok(JobStatus::Running) => ui.colored_label(WAITING, format!("running for {} s", secs)),
        Ok(JobStatus::Completed) => ui.colored_label(GOOD, format!("completed in {} s", secs)),
        Ok(JobStatus::Failed) => ui.colored_label(BAD, format!("failed after {} s", secs)),
        _ => ui.weak("pending"),
    };
}
