use std::collections::{BTreeMap, BTreeSet};

use cli::{Client, Error};
use mesh::undergrid::RunInAppResponse;

use crate::remote::{ROW, Row, help, output, rows, run_helper, run_in_service};

/// More would not fit into an answer if a table has many long texts
pub const PAGE: usize = 50;
/// Ends a value that is not shown completely
const CUT: char = '\u{1c}';
const MAX_SHOWN: usize = 2000;

/// Less than the 60 seconds of the agent, which does not stop psql in the container.
/// It would still save the changes after the error
const MAX_SECONDS: u32 = if cfg!(test) { 15 } else { 50 };

/// Only the server in this container, some images also have a client for another one
const PSQL: &str = r#"unset PGHOST PGHOSTADDR PGUSER PGDATABASE PGSERVICE
export PGCLIENTENCODING=UTF8
user="${POSTGRES_USER:-postgres}"
limit=$(command -v timeout)
exec ${limit:+timeout $MAX_SECONDS} psql -X -v ON_ERROR_STOP=1 -v VERBOSITY=terse -1 -U "$user" -d "${POSTGRES_DB:-$user}" "$@""#;
const IS_POSTGRES: &str = "unset PGHOST PGHOSTADDR; pg_isready -q";

#[derive(Clone, PartialEq, Debug)]
pub enum Database {
    Postgres { service: String },
    Sqlite { volume: String, path: String },
}

#[derive(Clone, PartialEq, Debug)]
pub struct Table {
    /// Empty for SQLite
    pub schema: String,
    pub name: String,
}

#[derive(Clone, Debug)]
pub struct Column {
    pub name: String,
    pub kind: String,
    pub is_key: bool,
    pub is_editable: bool,
}

/// Rows of a table with the changes that are not saved yet
#[derive(Clone, Default, Debug)]
pub struct Rows {
    pub columns: Vec<Column>,
    pub rows: Vec<Row>,
    pub has_more: bool,
    /// Row and column
    pub edits: BTreeMap<(usize, usize), Option<String>>,
    pub deleted: BTreeSet<usize>,
    /// Only the columns that were filled in
    pub added: Vec<BTreeMap<usize, Option<String>>>,
}

pub fn is_cut(value: &Option<String>) -> bool {
    value.as_ref().is_some_and(|v| v.ends_with(CUT))
}

fn name(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn value(value: &Option<String>) -> String {
    value.as_deref().map_or("NULL".to_string(), literal)
}

impl std::fmt::Display for Table {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self.schema.as_str() {
            "" | "public" => write!(f, "{}", self.name),
            schema => write!(f, "{}.{}", schema, self.name),
        }
    }
}

impl std::fmt::Display for Database {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            Self::Postgres { service } => write!(f, "Postgres in {}", service),
            Self::Sqlite { volume, path } => write!(f, "{} in {}", path, volume),
        }
    }
}

impl Table {
    fn sql(&self) -> String {
        match self.schema.as_str() {
            "" => name(&self.name),
            schema => format!("{}.{}", name(schema), name(&self.name)),
        }
    }
}

/// Databases of an app, and why some places could not be searched
pub async fn find(
    client: &mut Client,
    app: &str,
    services: &[String],
    volumes: &[String],
) -> (Vec<Database>, Vec<String>) {
    let (mut found, mut problems) = (vec![], vec![]);
    for service in services {
        match run_in_service(client, app, service, IS_POSTGRES, &[], vec![]).await {
            Ok(response) if response.exit_code == 0 => found.push(Database::Postgres {
                service: service.clone(),
            }),
            // Another kind of service, or without a shell
            Ok(_) => {}
            Err(e) => problems.push(format!("{}: {}", service, e)),
        }
    }
    for volume in volumes {
        match help(client, app, volume, &["find_databases"], vec![]).await {
            Ok(output) => {
                let paths = rows(&output).into_iter().flatten().flatten();
                found.extend(paths.map(|path| Database::Sqlite {
                    volume: volume.clone(),
                    path,
                }));
            }
            Err(e) => problems.push(format!("{}: {}", volume, e)),
        }
    }
    (found, problems)
}

impl Database {
    fn is_postgres(&self) -> bool {
        matches!(self, Self::Postgres { .. })
    }

    async fn psql(
        client: &mut Client,
        app: &str,
        service: &str,
        writable: bool,
        args: &[&str],
        sql: String,
    ) -> Result<RunInAppResponse, Error> {
        let read_only = if writable { "off" } else { "on" };
        let script = format!(
            "export PGOPTIONS='-c default_transaction_read_only={} -c statement_timeout=45s \
             -c standard_conforming_strings=on'\nMAX_SECONDS={}\n{}",
            read_only, MAX_SECONDS, PSQL
        );
        let response =
            run_in_service(client, app, service, &script, args, sql.into_bytes()).await?;
        // Of timeout, the second one in Alpine
        if [124, 143].contains(&response.exit_code) {
            return Err("This took too long, nothing was changed".into());
        }
        Ok(response)
    }

    async fn query(&self, client: &mut Client, app: &str, sql: String) -> Result<Vec<Row>, Error> {
        let output = match self {
            Self::Postgres { service } => {
                let args = [
                    "-qAt",
                    "-F",
                    "\u{1f}",
                    "-R",
                    "\u{1e}",
                    "-P",
                    "null=\u{1d}",
                    "-f",
                    "-",
                ];
                output(Self::psql(client, app, service, false, &args, sql).await?)?
            }
            Self::Sqlite { volume, path } => {
                help(client, app, volume, &["query", path], sql.into_bytes()).await?
            }
        };
        Ok(rows(&output))
    }

    pub async fn tables(&self, client: &mut Client, app: &str) -> Result<Vec<Table>, Error> {
        let sql = if self.is_postgres() {
            "SELECT n.nspname, c.relname FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.relkind IN ('r', 'p', 'v', 'm') AND NOT c.relispartition \
             AND n.nspname <> 'information_schema' AND n.nspname NOT LIKE 'pg\\_%' \
             ORDER BY n.nspname <> 'public', 1, 2"
        } else {
            "SELECT '', name FROM sqlite_master WHERE type IN ('table', 'view') \
             AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY name"
        };
        let rows = self.query(client, app, sql.to_string()).await?;
        let tables = rows.into_iter().filter_map(|row| {
            let mut cells = row.into_iter().flatten();
            Some(Table {
                schema: cells.next()?,
                name: cells.next()?,
            })
        });
        Ok(tables.collect())
    }

    fn columns_sql(&self, table: &Table) -> String {
        if self.is_postgres() {
            format!(
                "SELECT a.attname, format_type(a.atttypid, a.atttypmod), \
                 CASE WHEN a.attnum = ANY(i.indkey) THEN 1 ELSE 0 END, \
                 CASE WHEN a.attgenerated = '' THEN 1 ELSE 0 END \
                 FROM pg_attribute a \
                 LEFT JOIN pg_index i ON i.indrelid = a.attrelid AND i.indisprimary \
                 WHERE a.attrelid = {}::regclass AND a.attnum > 0 AND NOT a.attisdropped \
                 ORDER BY a.attnum",
                literal(&table.sql())
            )
        } else {
            // Values of a column without a type would change theirs
            format!(
                "SELECT name, type, pk > 0, hidden = 0 AND type <> '' \
                 FROM pragma_table_xinfo({}) WHERE hidden <> 1 ORDER BY cid",
                literal(&table.name)
            )
        }
    }

    fn rows_sql(&self, table: &Table, columns: &[Column], page: usize) -> String {
        let shown: Vec<String> = columns.iter().map(|c| self.shown(&c.name)).collect();
        let keys: Vec<String> = columns
            .iter()
            .filter(|c| c.is_key)
            // Without the table, Postgres sorts by the shown text
            .map(|c| format!("{}.{}", table.sql(), name(&c.name)))
            .collect();
        let order = match keys.is_empty() {
            true => String::new(),
            false => format!(" ORDER BY {}", keys.join(", ")),
        };
        format!(
            "SELECT {} FROM {}{} LIMIT {} OFFSET {}",
            shown.join(", "),
            table.sql(),
            order,
            PAGE + 1,
            page * PAGE
        )
    }

    fn text(&self, column: &str) -> String {
        format!("CAST({} AS TEXT)", name(column))
    }

    fn shown(&self, column: &str) -> String {
        let text = self.text(column);
        let (cut, blob) = if self.is_postgres() {
            ("chr(28)", String::new())
        } else {
            let column = name(column);
            let blob = format!(
                "WHEN typeof({column}) = 'blob' THEN length({column}) || ' bytes' || char(28) "
            );
            ("char(28)", blob)
        };
        format!(
            "CASE {blob}WHEN length({text}) > {MAX_SHOWN} \
             THEN substr({text}, 1, {MAX_SHOWN}) || {cut} ELSE {text} END"
        )
    }

    pub async fn load(
        &self,
        client: &mut Client,
        app: &str,
        table: &Table,
        page: usize,
    ) -> Result<Rows, Error> {
        let columns = self.query(client, app, self.columns_sql(table)).await?;
        let is_yes = |c: Option<&Option<String>>| c.is_some_and(|c| c.as_deref() == Some("1"));
        let mut columns: Vec<Column> = columns
            .into_iter()
            .map(|row| Column {
                name: row.first().cloned().flatten().unwrap_or_default(),
                kind: row.get(1).cloned().flatten().unwrap_or_default(),
                is_key: is_yes(row.get(2)),
                is_editable: is_yes(row.get(3)),
            })
            .collect();
        if columns.is_empty() {
            return Err(format!("{} has no columns", table).into());
        }
        if columns.iter().all(|c| !c.is_key) {
            // Its rows cannot be told apart
            columns.iter_mut().for_each(|c| c.is_editable = false);
        }
        let sql = self.rows_sql(table, &columns, page);
        let mut rows = self.query(client, app, sql).await?;
        if rows.iter().any(|r| r.len() != columns.len()) {
            return Err("The values contain control characters, use SQL instead".into());
        }
        let has_more = rows.len() > PAGE;
        rows.truncate(PAGE);
        Ok(Rows {
            columns,
            rows,
            has_more,
            ..Default::default()
        })
    }

    /// Finds the row only if these columns still have the same values
    fn condition(&self, rows: &Rows, row: usize, columns: &[usize]) -> String {
        let old = &rows.rows[row];
        let mut parts = vec![];
        for (i, column) in rows.columns.iter().enumerate() {
            if column.is_key {
                // SQLite would not compare numbers with text here
                let kind = column.kind.to_uppercase();
                let key = if ["", "BLOB", "ANY"].contains(&kind.as_str()) {
                    self.text(&column.name)
                } else {
                    name(&column.name)
                };
                parts.push(format!("{} = {}", key, value(&old[i])));
            } else if columns.contains(&i) {
                let now = if is_cut(&old[i]) {
                    self.shown(&column.name)
                } else {
                    self.text(&column.name)
                };
                let is = if self.is_postgres() {
                    "IS NOT DISTINCT FROM"
                } else {
                    "IS"
                };
                parts.push(format!("{} {} {}", now, is, value(&old[i])));
            }
        }
        parts.join(" AND ")
    }

    /// What saves the changes, each one has to change exactly one row
    pub fn statements(&self, table: &Table, rows: &Rows) -> Vec<String> {
        let table = table.sql();
        let column = |i: usize| name(&rows.columns[i].name);
        let mut statements = vec![];
        for row in &rows.deleted {
            let all: Vec<usize> = (0..rows.columns.len()).collect();
            let condition = self.condition(rows, *row, &all);
            statements.push(format!("DELETE FROM {} WHERE {}", table, condition));
        }
        let mut edits: BTreeMap<usize, Vec<(usize, &Option<String>)>> = BTreeMap::new();
        for ((row, i), new) in &rows.edits {
            if !rows.deleted.contains(row) {
                edits.entry(*row).or_default().push((*i, new));
            }
        }
        for (row, cells) in edits {
            let changed: Vec<usize> = cells.iter().map(|(i, _)| *i).collect();
            let set: Vec<String> = cells
                .iter()
                .map(|(i, new)| format!("{} = {}", column(*i), value(new)))
                .collect();
            let condition = self.condition(rows, row, &changed);
            let set = set.join(", ");
            statements.push(format!("UPDATE {} SET {} WHERE {}", table, set, condition));
        }
        for cells in &rows.added {
            if cells.is_empty() {
                statements.push(format!("INSERT INTO {} DEFAULT VALUES", table));
                continue;
            }
            let columns: Vec<String> = cells.keys().map(|i| column(*i)).collect();
            let values: Vec<String> = cells.values().map(value).collect();
            statements.push(format!(
                "INSERT INTO {} ({}) VALUES ({})",
                table,
                columns.join(", "),
                values.join(", ")
            ));
        }
        statements
    }

    /// Save all changes or none
    pub async fn save(
        &self,
        client: &mut Client,
        app: &str,
        statements: Vec<String>,
    ) -> Result<(), Error> {
        match self {
            Self::Postgres { service } => {
                let sql = checked_block(&statements);
                let args = ["-q", "-f", "-"];
                output(Self::psql(client, app, service, true, &args, sql).await?)?;
            }
            Self::Sqlite { volume, path } => {
                let sql = statements.join(&ROW.to_string());
                help(client, app, volume, &["save", path], sql.into_bytes()).await?;
            }
        }
        Ok(())
    }

    /// Run any SQL and return what it prints
    pub async fn run(
        &self,
        client: &mut Client,
        app: &str,
        sql: String,
        writable: bool,
    ) -> Result<String, Error> {
        let mut response = match self {
            Self::Postgres { service } => {
                let args = ["-P", "null=NULL", "-f", "-"];
                Self::psql(client, app, service, writable, &args, sql).await?
            }
            Self::Sqlite { volume, path } => {
                let writable = if writable { "yes" } else { "no" };
                let args = ["run_sql", path, writable];
                run_helper(client, app, volume, &args, sql.into_bytes()).await?
            }
        };
        // Its changes are saved, so this is not an error
        let has_more = response.truncated && response.exit_code == 0;
        response.truncated &= !has_more;
        let mut text = String::from_utf8_lossy(&output(response)?).to_string();
        if has_more {
            text += "\n(there was more output)";
        }
        Ok(text)
    }
}

/// Postgres only knows the number of changed rows inside of a block
fn checked_block(statements: &[String]) -> String {
    // A column can have the name of a variable, like "found"
    let mut body =
        String::from("\n#variable_conflict use_column\nDECLARE undergrid_rows bigint; BEGIN\n");
    for statement in statements {
        body += &format!(
            "{};\nGET DIAGNOSTICS undergrid_rows = ROW_COUNT;\n\
             IF undergrid_rows <> 1 THEN RAISE EXCEPTION \
             'A row was changed meanwhile, nothing was saved'; END IF;\n",
            statement
        );
    }
    body += "END";
    let mut tag = "$undergrid$".to_string();
    while body.contains(&tag) {
        tag.insert(1, 'x');
    }
    format!("DO {} {} {};\n", tag, body, tag)
}
