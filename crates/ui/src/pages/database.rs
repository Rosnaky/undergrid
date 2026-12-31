use std::collections::BTreeMap;

use eframe::egui::{self, RichText};

use crate::{
    database::{Database, PAGE, Rows, Table, find, is_cut},
    pages::{
        app::{load, running_services, volumes},
        from_editor, new_number, to_editor,
    },
    state::{BAD, GOOD, State, WAITING},
};

const MAX_CELL: usize = 40;

#[derive(Default)]
pub struct DatabaseTab {
    /// None until they are searched
    found: Option<Vec<Database>>,
    problems: Vec<String>,
    selected: Option<Database>,
    tables: Vec<Table>,
    open: Option<(Table, usize, Rows)>,
    editing: Option<Editing>,
    is_sql: bool,
    sql: String,
    allow_changes: bool,
    output: String,
}

struct Editing {
    number: u64,
    /// Also counts the new rows
    row: usize,
    column: usize,
    old: String,
    text: String,
    is_null: bool,
    can_edit: bool,
}

impl DatabaseTab {
    pub fn is_changed(&self) -> bool {
        self.open.as_ref().is_some_and(|(_, _, r)| changes(r) > 0)
    }
}

fn changes(rows: &Rows) -> usize {
    rows.edits.len() + rows.deleted.len() + rows.added.len()
}

pub fn show(ui: &mut egui::Ui, state: &mut State) {
    let Some(volumes) = volumes(ui, state) else {
        return;
    };
    let services = running_services(state);
    let Some(page) = &mut state.app else {
        return;
    };
    let is_loading = page.is_loading;
    let failed = page.error.is_some();
    let tab = &mut page.database;
    let is_changed = tab.is_changed();
    let Some(found) = &tab.found else {
        if is_loading {
            ui.weak("Looking for databases, the first time can take a minute...");
        } else if !failed || ui.button("Try again").clicked() {
            search(state, services, volumes);
        }
        return;
    };

    let (mut chosen, mut again) = (None, false);
    ui.horizontal_wrapped(|ui| {
        ui.add_enabled_ui(!is_changed && !is_loading, |ui| {
            for database in found {
                let is_selected = tab.selected.as_ref() == Some(database);
                if ui
                    .selectable_label(is_selected, database.to_string())
                    .clicked()
                {
                    chosen = Some(database.clone());
                }
            }
            again = ui.button("Search again").clicked();
        });
    });
    if found.is_empty() {
        ui.weak("No Postgres or SQLite database found. Postgres has to be running.");
    }
    for problem in &tab.problems {
        ui.colored_label(WAITING, problem);
    }
    if again {
        search(state, services, volumes);
        return;
    }
    if let Some(database) = chosen {
        select(state, database);
        return;
    }
    let Some(database) = tab.selected.clone() else {
        return;
    };

    let mut is_new = false;
    ui.horizontal_wrapped(|ui| {
        ui.add_enabled_ui(!is_changed && !is_loading, |ui| {
            if ui.selectable_label(tab.is_sql, "SQL").clicked() {
                tab.is_sql = true;
                tab.open = None;
            }
            ui.separator();
            for table in &tab.tables {
                let is_open = tab.open.as_ref().is_some_and(|(t, _, _)| t == table);
                if ui.selectable_label(is_open, table.to_string()).clicked() {
                    is_new = true;
                    tab.is_sql = false;
                    tab.open = Some((table.clone(), 0, Rows::default()));
                }
            }
        });
    });
    ui.separator();
    if is_new {
        load_rows(state, database, 0);
    } else if tab.is_sql {
        show_sql(ui, state, database);
    } else {
        show_rows(ui, state, database);
    }
}

fn search(state: &mut State, services: Vec<String>, volumes: Vec<String>) {
    load(
        state,
        |mut client, app| async move { Ok(find(&mut client, &app, &services, &volumes).await) },
        |page, (found, problems)| {
            page.database = DatabaseTab {
                found: Some(found),
                problems,
                ..Default::default()
            };
        },
    );
}

fn select(state: &mut State, database: Database) {
    let selected = database.clone();
    load(
        state,
        |mut client, app| async move { database.tables(&mut client, &app).await },
        |page, tables| {
            let tab = &mut page.database;
            tab.selected = Some(selected);
            tab.tables = tables;
            tab.open = None;
            tab.output.clear();
        },
    );
}

fn load_rows(state: &mut State, database: Database, number: usize) {
    let open = state.app.as_ref().and_then(|a| a.database.open.as_ref());
    let Some((table, _, _)) = open else {
        return;
    };
    let table = table.clone();
    load(
        state,
        move |mut client, app| async move {
            let rows = database.load(&mut client, &app, &table, number).await?;
            Ok((table, rows))
        },
        move |page, (table, rows)| {
            page.database.open = Some((table, number, rows));
            page.database.editing = None;
        },
    );
}

fn short(value: &Option<String>) -> RichText {
    let Some(value) = value else {
        return RichText::new("NULL").weak().italics();
    };
    let line = value.lines().next().unwrap_or_default();
    let mut text: String = line.chars().take(MAX_CELL).collect();
    if text.len() < value.len() {
        text.push_str("...");
    }
    RichText::new(text).monospace()
}

fn show_rows(ui: &mut egui::Ui, state: &mut State, database: Database) {
    let Some(page) = &mut state.app else {
        return;
    };
    let is_loading = page.is_loading;
    let tab = &mut page.database;
    let Some((table, number, rows)) = &mut tab.open else {
        ui.weak("Choose a table");
        return;
    };
    let number = *number;
    if rows.columns.is_empty() {
        if !is_loading && ui.button("Try again").clicked() {
            load_rows(state, database, 0);
        }
        return;
    }
    let is_editable = rows.columns.iter().any(|c| c.is_key);
    let count = changes(rows);
    let (mut go_to, mut save) = (None, false);
    ui.add_enabled_ui(!is_loading, |ui| {
        ui.horizontal(|ui| {
            let first = number * PAGE + 1;
            ui.label(match rows.rows.len() {
                0 => "No rows".to_string(),
                n => format!("Rows {} to {}", first, first + n - 1),
            });
            ui.add_enabled_ui(count == 0, |ui| {
                ui.add_enabled_ui(number > 0, |ui| {
                    if ui.button("Previous").clicked() {
                        go_to = Some(number - 1);
                    }
                });
                ui.add_enabled_ui(rows.has_more, |ui| {
                    if ui.button("Next").clicked() {
                        go_to = Some(number + 1);
                    }
                });
                if ui.button("Reload").clicked() {
                    go_to = Some(number);
                }
            });
            if is_editable {
                if ui.button("Add row").clicked() {
                    rows.added.push(BTreeMap::new());
                }
            } else {
                ui.weak("View only, this has no primary key");
            }
            if count > 0 {
                save = ui.button(format!("Save changes ({})...", count)).clicked();
                if ui.button("Discard").clicked() {
                    rows.edits.clear();
                    rows.deleted.clear();
                    rows.added.clear();
                }
            }
        });
        egui::ScrollArea::both().auto_shrink(false).show(ui, |ui| {
            let grid = egui::Grid::new(("rows", table.to_string()));
            grid.striped(true)
                .show(ui, |ui| show_grid(ui, rows, is_editable, &mut tab.editing));
        });
    });
    show_editor(ui, rows, &mut tab.editing);
    if let Some(number) = go_to {
        load_rows(state, database, number);
    } else if save {
        let statements = database.statements(table, rows);
        let app = page.id.clone();
        ask_to_save(state, app, database, number, statements);
    }
}

fn show_grid(ui: &mut egui::Ui, rows: &mut Rows, is_editable: bool, editing: &mut Option<Editing>) {
    ui.label("");
    for column in &rows.columns {
        ui.label(RichText::new(&column.name).strong())
            .on_hover_text(&column.kind);
    }
    ui.end_row();

    let mut dropped = None;
    let old_count = rows.rows.len();
    for i in 0..old_count + rows.added.len() {
        let old = rows.rows.get(i);
        let is_deleted = rows.deleted.contains(&i);
        // A shortened key does not find the row
        let is_known = old.is_none_or(|row| {
            let mut cells = rows.columns.iter().zip(row);
            cells.all(|(c, v)| !c.is_key || (v.is_some() && !is_cut(v)))
        });
        let can_edit = is_editable && is_known;
        if !can_edit {
            ui.label("");
        } else if is_deleted {
            if ui.small_button("Keep").clicked() {
                rows.deleted.remove(&i);
            }
        } else if ui.small_button("Delete").clicked() {
            if old.is_some() {
                rows.deleted.insert(i);
                rows.edits.retain(|(row, _), _| *row != i);
            } else {
                dropped = Some(i - old_count);
            }
        }
        for (j, column) in rows.columns.iter().enumerate() {
            let old = old.map(|row| &row[j]);
            let new = match old {
                Some(_) => rows.edits.get(&(i, j)),
                None => rows.added[i - old_count].get(&j),
            };
            let mut text = match (new, old) {
                (Some(value), _) | (None, Some(value)) => short(value),
                (None, None) => RichText::new("default").weak().italics(),
            };
            if new.is_some() {
                text = text.color(GOOD);
            }
            if is_deleted {
                text = text.color(BAD).strikethrough();
            }
            let label = ui.add(egui::Label::new(text).sense(egui::Sense::click()));
            if label.clicked() && !is_deleted {
                let value = new.or(old).cloned().flatten().unwrap_or_default();
                let is_null = new.or(old).is_some_and(Option::is_none);
                let can_edit = can_edit && column.is_editable && !old.is_some_and(is_cut);
                *editing = Some(Editing {
                    number: new_number(),
                    row: i,
                    column: j,
                    text: to_editor(&value),
                    old: value,
                    is_null,
                    can_edit,
                });
            }
        }
        ui.end_row();
    }
    if let Some(i) = dropped {
        rows.added.remove(i);
    }
}

fn show_editor(ui: &mut egui::Ui, rows: &mut Rows, editing: &mut Option<Editing>) {
    let Some(edit) = editing else {
        return;
    };
    let Some(column) = rows.columns.get(edit.column) else {
        *editing = None;
        return;
    };
    let mut is_done = false;
    let modal = egui::Modal::new(egui::Id::unique("cell")).show(ui.ctx(), |ui| {
        ui.set_width(560.0);
        ui.heading(&column.name);
        ui.weak(&column.kind);
        if !edit.can_edit {
            ui.colored_label(WAITING, "This value can only be viewed here");
        }
        egui::ScrollArea::vertical()
            .max_height(350.0)
            .show(ui, |ui| {
                let mut view = edit.text.as_str();
                let can_type = edit.can_edit && !edit.is_null;
                let input = if can_type {
                    egui::TextEdit::multiline(&mut edit.text)
                } else {
                    egui::TextEdit::multiline(&mut view)
                };
                ui.add(
                    input
                        .id_salt(edit.number)
                        .font(egui::TextStyle::Monospace)
                        .desired_width(f32::INFINITY),
                );
            });
        ui.horizontal(|ui| {
            if ui.button("Close").clicked() {
                ui.close();
            }
            if edit.can_edit {
                ui.checkbox(&mut edit.is_null, "NULL");
                is_done = ui.button("Change").clicked();
            }
        });
    });
    if is_done {
        let value = (!edit.is_null).then(|| from_editor(&edit.text, &edit.old));
        let old_count = rows.rows.len();
        if let Some(new) = edit.row.checked_sub(old_count) {
            if let Some(row) = rows.added.get_mut(new) {
                row.insert(edit.column, value);
            }
        } else if rows.rows[edit.row][edit.column] == value {
            rows.edits.remove(&(edit.row, edit.column));
        } else {
            rows.edits.insert((edit.row, edit.column), value);
        }
    }
    // Not after a click next to it, the text would be lost
    if is_done || modal.response.should_close() {
        *editing = None;
    }
}

fn ask_to_save(
    state: &mut State,
    app: String,
    database: Database,
    number: usize,
    statements: Vec<String>,
) {
    state.ask(
        format!("Change the database of {}?", app),
        format!(
            "This runs now, all of it or nothing:\n\n{};",
            statements.join(";\n\n")
        ),
        "Save",
        Box::new(move |state| {
            let open = state.app.as_ref().and_then(|a| a.database.open.as_ref());
            let Some((table, _, _)) = open else {
                return;
            };
            let table = table.clone();
            load(
                state,
                move |mut client, app| async move {
                    database.save(&mut client, &app, statements).await?;
                    // Without the rows, but never with changes that are saved already
                    let rows = database.load(&mut client, &app, &table, number).await;
                    Ok((table, rows.unwrap_or_default()))
                },
                move |page, (table, rows)| page.database.open = Some((table, number, rows)),
            );
        }),
    );
}

fn show_sql(ui: &mut egui::Ui, state: &mut State, database: Database) {
    let Some(page) = &mut state.app else {
        return;
    };
    let tab = &mut page.database;
    ui.add(
        egui::TextEdit::multiline(&mut tab.sql)
            .hint_text("SELECT ...")
            .font(egui::TextStyle::Monospace)
            .desired_rows(5)
            .desired_width(f32::INFINITY),
    );
    let mut run = false;
    ui.horizontal(|ui| {
        let can_run = !page.is_loading && !tab.sql.trim().is_empty();
        run = ui.add_enabled(can_run, egui::Button::new("Run")).clicked();
        ui.checkbox(&mut tab.allow_changes, "Allow changes");
        if tab.allow_changes {
            ui.colored_label(
                WAITING,
                "Changes are saved at once, unless there is an error",
            );
        }
    });
    let mut output = tab.output.as_str();
    egui::ScrollArea::both().auto_shrink(false).show(ui, |ui| {
        ui.add(
            egui::TextEdit::multiline(&mut output)
                .font(egui::TextStyle::Monospace)
                .desired_width(f32::INFINITY),
        );
    });
    if run {
        let (sql, writable) = (tab.sql.clone(), tab.allow_changes);
        tab.output.clear();
        load(
            state,
            move |mut client, app| async move { database.run(&mut client, &app, sql, writable).await },
            |page, output| page.database.output = output,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database::Column;
    use egui_kittest::{Harness, kittest::Queryable};

    #[test]
    fn windows_line_ends_of_a_value_are_kept() {
        let column = |name: &str, is_key: bool| Column {
            name: name.to_string(),
            kind: "TEXT".to_string(),
            is_key,
            is_editable: true,
        };
        let rows = Rows {
            columns: vec![column("id", true), column("note", false)],
            rows: vec![vec![
                Some("1".to_string()),
                Some("one\r\ntwo\r\n".to_string()),
            ]],
            ..Default::default()
        };
        let show = |ui: &mut egui::Ui, (rows, editing): &mut (Rows, Option<Editing>)| {
            egui::Grid::new("rows").show(ui, |ui| show_grid(ui, rows, true, editing));
            show_editor(ui, rows, editing);
        };
        let mut window = Harness::new_ui_state(show, (rows, None));
        for text in ["", "X"] {
            window.get_by_label("one...").click();
            window.run_steps(3);
            let input = window.get_by_value("one\ntwo\n");
            input.focus();
            input.type_text(text);
            window.run_steps(3);
            window.get_by_label("Change").click();
            window.run_steps(3);
            assert!(window.state().1.is_none());
            assert_eq!(changes(&window.state().0), text.len());
        }
        let value = window.state().0.edits[&(0, 1)].clone().unwrap();
        assert!(value.contains('X') && value.matches("\r\n").count() == 2);
        assert!(!value.replace("\r\n", "").contains(['\r', '\n']));
    }
}
