// crates/worker/src/docker.rs
use std::path::Path;
use bollard::Docker;
use bollard::container::{
    Config, CreateContainerOptions, DownloadFromContainerOptions,
    LogsOptions, LogOutput,
    RemoveContainerOptions, StartContainerOptions, WaitContainerOptions,
    UploadToContainerOptions,
};
use bollard::models::HostConfig;
use tokio_stream::StreamExt;
use common::action::BuildAction;

const CCACHE_HOST_PATH: &str = "/var/lib/buildfarm-ccache";
const CCACHE_CONTAINER_PATH: &str = "/ccache";

pub struct RunResult {
    pub exit_code: i64,
    pub logs:      String,
}

pub async fn run_action(
    action:     &BuildAction,
    sandbox:    &Path,
    output_dir: &Path,
) -> anyhow::Result<RunResult> {
    let docker = Docker::connect_with_local_defaults()?;
    let image  = std::env::var("TOOLCHAIN_IMAGE")
        .unwrap_or_else(|_| "gcc:13".into());

    let mut env: Vec<String> = action.env.iter()
        .map(|(k, v)| format!("{}={}", k, v))
        .collect();

    if !env.iter().any(|e| e.starts_with("CCACHE_DIR=")) {
        env.push(format!("CCACHE_DIR={}", CCACHE_CONTAINER_PATH));
    }
    if !env.iter().any(|e| e.starts_with("CCACHE_MAXSIZE=")) {
        env.push("CCACHE_MAXSIZE=10G".to_string());
    }
    if !env.iter().any(|e| e.starts_with("CCACHE_COMPILERCHECK=")) {
        env.push("CCACHE_COMPILERCHECK=content".to_string());
    }
    if !env.iter().any(|e| e.starts_with("CCACHE_BASEDIR=")) {
        env.push("CCACHE_BASEDIR=/workspace".to_string());
    }

    let container = docker.create_container(
        None::<CreateContainerOptions<&str>>,
        Config {
            image:            Some(image.as_str()),
            cmd:              Some(action.command.iter().map(|s| s.as_str()).collect()),
            working_dir:      Some("/workspace"),
            network_disabled: Some(true),
            env:              Some(env.iter().map(|s| s.as_str()).collect()),
            host_config: Some(HostConfig {
                binds: Some(vec![format!("{}:{}", CCACHE_HOST_PATH, CCACHE_CONTAINER_PATH)]),
                ..Default::default()
            }),
            ..Default::default()
        },
    ).await?;

    upload_dir_to_container(&docker, &container.id, sandbox, "/workspace").await
        .map_err(|e| anyhow::anyhow!("failed to upload inputs to container: {}", e))?;

    create_dir_in_container(&docker, &container.id, "/outputs").await
        .map_err(|e| anyhow::anyhow!("failed to create /outputs in container: {}", e))?;

    tracing::info!("running command: {:?}", action.command);
    docker.start_container(
        &container.id,
        None::<StartContainerOptions<&str>>,
    ).await?;

    let exit_code = wait_for_exit(&docker, &container.id).await?;
    let logs      = collect_logs(&docker, &container.id).await?;

    if !logs.is_empty() {
        tracing::info!("container logs: {}", logs);
    }

    if exit_code == 0 {
        download_dir_from_container(&docker, &container.id, "/outputs", output_dir).await
            .map_err(|e| anyhow::anyhow!("failed to download outputs from container: {}", e))?;
    }

    docker.remove_container(
        &container.id,
        Some(RemoveContainerOptions { force: true, ..Default::default() }),
    ).await?;

    Ok(RunResult { exit_code, logs })
}

async fn upload_dir_to_container(
    docker:      &Docker,
    id:          &str,
    local_dir:   &Path,
    remote_path: &str,
) -> anyhow::Result<()> {
    let tar_bytes = pack_dir_to_tar(local_dir)?;
    docker.upload_to_container(
        id,
        Some(UploadToContainerOptions {
            path:                     remote_path.to_string(),
            no_overwrite_dir_non_dir: "false".to_string(),
        }),
        tar_bytes.into(),
    ).await?;
    Ok(())
}

async fn create_dir_in_container(
    docker: &Docker,
    id:     &str,
    path:   &str,
) -> anyhow::Result<()> {
    let mut tar_buf = Vec::new();
    {
        let mut tar = tar::Builder::new(&mut tar_buf);
        let mut header = tar::Header::new_gnu();
        let entry_name = path.trim_start_matches('/');
        header.set_path(entry_name)?;
        header.set_entry_type(tar::EntryType::Directory);
        header.set_mode(0o755);
        header.set_size(0);
        header.set_cksum();
        tar.append(&header, std::io::empty())?;
        tar.finish()?;
    }
    docker.upload_to_container(
        id,
        Some(UploadToContainerOptions {
            path:                     "/".to_string(),
            no_overwrite_dir_non_dir: "false".to_string(),
        }),
        tar_buf.into(),
    ).await?;
    Ok(())
}

async fn download_dir_from_container(
    docker:      &Docker,
    id:          &str,
    remote_path: &str,
    local_dir:   &Path,
) -> anyhow::Result<()> {
    let mut stream = docker.download_from_container(
        id,
        Some(DownloadFromContainerOptions { path: remote_path.to_string() }),
    );
    let mut tar_bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        tar_bytes.extend_from_slice(&chunk?);
    }
    let cursor = std::io::Cursor::new(tar_bytes);
    let mut archive = tar::Archive::new(cursor);
    std::fs::create_dir_all(local_dir)?;
    for entry in archive.entries()? {
        let mut entry = entry?;
        let entry_path = entry.path()?.to_path_buf();
        let stripped = entry_path.components()
            .skip(1)
            .collect::<std::path::PathBuf>();
        if stripped.as_os_str().is_empty() { continue; }
        let dest = local_dir.join(&stripped);
        if entry.header().entry_type().is_dir() {
            std::fs::create_dir_all(&dest)?;
        } else {
            if let Some(parent) = dest.parent() {
                std::fs::create_dir_all(parent)?;
            }
            entry.unpack(&dest)?;
        }
    }
    Ok(())
}

fn pack_dir_to_tar(dir: &Path) -> anyhow::Result<Vec<u8>> {
    let mut tar_buf = Vec::new();
    {
        let mut tar = tar::Builder::new(&mut tar_buf);
        tar.append_dir_all(".", dir)?;
        tar.finish()?;
    }
    Ok(tar_buf)
}

async fn wait_for_exit(docker: &Docker, id: &str) -> anyhow::Result<i64> {
    let mut stream = docker.wait_container(id, None::<WaitContainerOptions<&str>>);
    if let Some(result) = stream.next().await {
        let r = result?;
        if let Some(err) = r.error {
            if let Some(msg) = err.message {
                if !msg.is_empty() {
                    anyhow::bail!("container error: {}", msg);
                }
            }
        }
        return Ok(r.status_code);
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