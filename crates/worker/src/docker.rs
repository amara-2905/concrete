// crates/worker/src/docker.rs
use std::path::Path;
use bollard::Docker;
use bollard::container::{
    Config, CreateContainerOptions,
    LogsOptions, LogOutput,
    RemoveContainerOptions, StartContainerOptions, WaitContainerOptions,
};
use bollard::models::HostConfig;  
use tokio_stream::StreamExt;
use common::action::BuildAction;

pub struct RunResult {
    pub exit_code: i64,
    pub logs: String,
}

pub async fn run_action(
    action: &BuildAction,
    sandbox: &Path,
    output_dir: &Path,
) -> anyhow::Result<RunResult> {
    let docker = Docker::connect_with_local_defaults()?;
    let image = std::env::var("TOOLCHAIN_IMAGE")
        .unwrap_or_else(|_| "gcc:13".into());

    let env: Vec<String> = action.env.iter()
        .map(|(k, v)| format!("{}={}", k, v))
        .collect();

    let container = docker.create_container(
        None::<CreateContainerOptions<&str>>,
        Config {
            image:            Some(image.as_str()),
            cmd:              Some(action.command.iter().map(|s| s.as_str()).collect()),
            working_dir:      Some("/workspace"),
            network_disabled: Some(true),
            env:              Some(env.iter().map(|s| s.as_str()).collect()),
            host_config: Some(HostConfig {
                binds: Some(vec![
                    format!("{}:/workspace:ro", sandbox.display()),
                    format!("{}:/outputs:rw",  output_dir.display()),
                ]),
                ..Default::default()
            }),
            ..Default::default()
        },
    ).await?;

    docker.start_container(
        &container.id,
        None::<StartContainerOptions<&str>>,
    ).await?;

    let exit = wait_for_exit(&docker, &container.id).await?;
    let logs = collect_logs(&docker, &container.id).await?;

    // Always remove — even if build failed
    docker.remove_container(
        &container.id,
        Some(RemoveContainerOptions { force: true, ..Default::default() }),
    ).await?;

    Ok(RunResult { exit_code: exit, logs })
}

async fn wait_for_exit(docker: &Docker, id: &str) -> anyhow::Result<i64> {
    let mut stream = docker.wait_container(id, None::<WaitContainerOptions<&str>>);
    if let Some(result) = stream.next().await {
        return Ok(result?.status_code);
    }
    Ok(-1)
}

async fn collect_logs(docker: &Docker, id: &str) -> anyhow::Result<String> {
    let mut stream = docker.logs(id, Some(LogsOptions::<&str> {
        stdout: true,
        stderr: true,
        ..Default::default()
    }));
    let mut output = String::new();
    while let Some(msg) = stream.next().await {
        match msg? {
            LogOutput::StdOut { message } | LogOutput::StdErr { message } => {
                output.push_str(&String::from_utf8_lossy(&message));
            }
            _ => {}
        }
    }
    Ok(output)
}