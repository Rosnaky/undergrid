use cli::nodes;
use eframe::egui;
use mesh::{auth::AddToken, undergrid::NodeInfo};

use crate::{
    pages::gigabytes,
    state::{BAD, GOOD, State},
};

enum Clicked {
    Update(Vec<NodeInfo>),
    Remove(NodeInfo),
}

pub fn show(ui: &mut egui::Ui, state: &mut State) {
    let Some(snapshot) = &state.snapshot else {
        return;
    };
    let mut clicked = None;
    for node in &snapshot.nodes {
        ui.group(|ui| {
            ui.set_width(ui.available_width());
            let info = &node.info;
            ui.horizontal(|ui| {
                ui.strong(&info.hostname);
                match &node.version {
                    Some(version) => {
                        ui.colored_label(GOOD, "online");
                        ui.weak(format!("version {}", version));
                    }
                    None => drop(ui.colored_label(BAD, "does not answer")),
                }
                if Some(&info.node_id) == snapshot.leader_id.as_ref() {
                    ui.weak("leader").on_hover_text(
                        "Decides what runs where. Another machine takes over if needed",
                    );
                }
            });
            ui.weak(format!("{}:{}", info.ip_address, info.port));
            if let Some(r) = &info.resources {
                let used = |total: u64, free: u64| {
                    let used = gigabytes(total.saturating_sub(free));
                    format!("{} of {} used", used, gigabytes(total))
                };
                egui::Grid::new(&info.node_id).show(ui, |ui| {
                    ui.label("CPU");
                    ui.label(format!("{} cores", r.cpu_cores));
                    ui.end_row();
                    ui.label("Memory");
                    ui.label(used(r.memory_total_bytes, r.memory_available_bytes));
                    ui.end_row();
                    ui.label("Disk");
                    ui.label(used(r.disk_total_bytes, r.disk_available_bytes));
                    ui.end_row();
                    ui.label("GPU");
                    ui.label(if r.gpu { "NVIDIA" } else { "none" });
                    ui.end_row();
                });
            }
            ui.horizontal(|ui| {
                if node.version.is_some() {
                    if ui.button("Update").clicked() {
                        clicked = Some(Clicked::Update(vec![info.clone()]));
                    }
                } else if ui.button("Remove").clicked() {
                    clicked = Some(Clicked::Remove(info.clone()));
                }
            });
        });
    }

    ui.add_space(8.0);
    ui.horizontal(|ui| {
        if ui.button("Update all").clicked() {
            let nodes = snapshot.nodes.iter();
            clicked = Some(Clicked::Update(nodes.map(|n| n.info.clone()).collect()));
        }
        ui.label("to the latest version, or to the commit");
        ui.add(
            egui::TextEdit::singleline(&mut state.commit)
                .hint_text("latest")
                .desired_width(120.0),
        );
    });

    match clicked {
        Some(Clicked::Update(nodes)) => ask_update(state, nodes),
        Some(Clicked::Remove(node)) => state.ask(
            format!("Remove {}?", node.hostname),
            "Only do this if the machine is gone for good. The other machines continue without it. \
             Its apps stay offline until you recover them."
                .to_string(),
            "Remove",
            Box::new(move |state| {
                state.start(format!("Remove {}", node.hostname), |target, _| async move {
                    nodes::remove(&mut target.connect().await?, &node.node_id).await
                });
            }),
        ),
        None => {}
    }
}

fn ask_update(state: &mut State, mut nodes: Vec<NodeInfo>) {
    // The connection of this window goes last
    nodes.sort_by_key(|n| {
        state
            .address
            .contains(&format!("//{}:{}", n.ip_address, n.port))
    });
    let commit = Some(state.commit.trim().to_string()).filter(|c| !c.is_empty());
    let names: Vec<_> = nodes.iter().map(|n| n.hostname.clone()).collect();
    let names = names.join(", ");
    state.ask(
        format!("Update {}?", names),
        "The agents restart one after another, apps keep running. \
         A machine goes back to its old version if the new one does not work. \
         The update stops at the first machine that could not be updated."
            .to_string(),
        "Update",
        Box::new(move |state| {
            state.start(format!("Update {}", names), |target, progress| async move {
                let token = AddToken(target.token);
                let log = |line| progress.show(line);
                for node in nodes {
                    nodes::update(&node, &token, commit.as_deref(), &log).await?;
                }
                Ok("Up to date".to_string())
            });
        }),
    );
}
