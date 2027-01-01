use cli::{Client, Error, message};
use mesh::undergrid::{RunInAppRequest, RunInAppResponse, run_in_app_request::Place};
use tonic::Code;

const HELPER: &str = include_str!("helper.sh");

/// Run a shell script on the machine of the app
pub async fn run(
    client: &mut Client,
    app: &str,
    place: Place,
    script: &str,
    args: &[&str],
    input: Vec<u8>,
) -> Result<RunInAppResponse, Error> {
    let shell = ["sh", "-c", script, "sh"];
    let request = RunInAppRequest {
        app_id: app.to_string(),
        place: Some(place),
        command: shell.iter().chain(args).map(|c| c.to_string()).collect(),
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

/// Call a function of helper.sh
pub async fn help(
    client: &mut Client,
    app: &str,
    volume: &str,
    args: &[&str],
    input: Vec<u8>,
) -> Result<Vec<u8>, Error> {
    let place = Place::Volume(volume.to_string());
    let response = run(client, app, place, HELPER, args, input).await?;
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
