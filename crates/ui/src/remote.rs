use cli::{Client, Error, message};
use mesh::undergrid::{RunInAppRequest, RunInAppResponse, run_in_app_request::Place};
use tonic::Code;

const HELPER: &str = include_str!("helper.py");

// The same as in helper.py
const COLUMN: char = '\u{1f}';
pub const ROW: char = '\u{1e}';
const NULL: &str = "\u{1d}";

pub type Row = Vec<Option<String>>;

/// Run a command on the machine of the app
pub async fn run(
    client: &mut Client,
    app: &str,
    place: Place,
    command: Vec<String>,
    input: Vec<u8>,
) -> Result<RunInAppResponse, Error> {
    let request = RunInAppRequest {
        app_id: app.to_string(),
        with_python: matches!(place, Place::Volume(_)),
        place: Some(place),
        command,
        input,
    };
    let response = client.run_in_app(request).await.map_err(|e| {
        if e.code() == Code::Unimplemented {
            "Update your machines to use this".into()
        } else {
            message(e)
        }
    })?;
    Ok(response.into_inner())
}

pub async fn run_in_service(
    client: &mut Client,
    app: &str,
    service: &str,
    script: &str,
    args: &[&str],
    input: Vec<u8>,
) -> Result<RunInAppResponse, Error> {
    let shell = ["sh", "-c", script, "sh"];
    let command = shell.iter().chain(args).map(|c| c.to_string()).collect();
    run(
        client,
        app,
        Place::Service(service.to_string()),
        command,
        input,
    )
    .await
}

/// Call a function of helper.py
pub async fn run_helper(
    client: &mut Client,
    app: &str,
    volume: &str,
    args: &[&str],
    input: Vec<u8>,
) -> Result<RunInAppResponse, Error> {
    let command = ["python3", "-c", HELPER].iter().chain(args);
    let command = command.map(|c| c.to_string()).collect();
    let place = Place::Volume(volume.to_string());
    run(client, app, place, command, input).await
}

pub async fn help(
    client: &mut Client,
    app: &str,
    volume: &str,
    args: &[&str],
    input: Vec<u8>,
) -> Result<Vec<u8>, Error> {
    output(run_helper(client, app, volume, args, input).await?)
}

pub fn output(response: RunInAppResponse) -> Result<Vec<u8>, Error> {
    // Something that failed says why
    if response.truncated && response.exit_code <= 0 {
        return Err("This is more than 3 MB, which is too much to show".into());
    }
    if response.exit_code != 0 {
        let errors = String::from_utf8_lossy(&response.stderr).trim().to_string();
        return Err(match errors.as_str() {
            "" => format!("Failed with exit code {}", response.exit_code).into(),
            _ => errors.into(),
        });
    }
    Ok(response.stdout)
}

/// Read rows of helper.py or psql, which both end with a line break
pub fn rows(output: &[u8]) -> Vec<Row> {
    let text = String::from_utf8_lossy(output);
    let Some(text) = text.strip_suffix('\n') else {
        return vec![];
    };
    let cell = |c: &str| Some(c.to_string()).filter(|c| c != NULL);
    let rows = text.split(ROW);
    rows.map(|r| r.split(COLUMN).map(cell).collect()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_are_read() {
        assert!(rows(b"").is_empty());
        assert_eq!(rows(b"\n"), [[Some(String::new())]]);
        let text = "a\nb\u{1f}\u{1d}\u{1e}\u{1f}c\n\n";
        let (a, c) = ("a\nb".to_string(), "c\n".to_string());
        assert_eq!(
            rows(text.as_bytes()),
            [[Some(a), None], [Some(String::new()), Some(c)]]
        );
    }
}
