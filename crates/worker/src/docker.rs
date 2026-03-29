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

    let env: Vec<String> = action.env.iter()
        .map(|(k, v)| format!("{}={}", k, v))
        .collect();

    // ── 1. Create container — no bind mounts ─────────────────────────────────
    // We copy files in/out via the Docker API instead of bind-mounting,
    // because the worker pod and the Docker daemon are on different filesystems.
    let container = docker.create_container(
        None::<CreateContainerOptions<&str>>,
        Config {
            image:            Some(image.as_str()),
            cmd:              Some(action.command.iter().map(|s| s.as_str()).collect()),
            working_dir:      Some("/workspace"),
            network_disabled: Some(true),
            env:              Some(env.iter().map(|s| s.as_str()).collect()),
            host_config: Some(HostConfig {
                // No binds — files are copied in/out via upload_to_container
                ..Default::default()
            }),
            ..Default::default()
        },
    ).await?;

    // ── 2. Copy input files into /workspace inside the container ─────────────
    upload_dir_to_container(&docker, &container.id, sandbox, "/workspace").await
        .map_err(|e| anyhow::anyhow!("failed to upload inputs to container: {}", e))?;

    // ── 3. Create /outputs directory inside the container ────────────────────
    // We do this by uploading an empty tar with just the directory entry.
    create_dir_in_container(&docker, &container.id, "/outputs").await
        .map_err(|e| anyhow::anyhow!("failed to create /outputs in container: {}", e))?;

    // ── 4. Start the container and wait for it to exit ───────────────────────
    docker.start_container(
        &container.id,
        None::<StartContainerOptions<&str>>,
    ).await?;

    let exit_code = wait_for_exit(&docker, &container.id).await?;
    let logs      = collect_logs(&docker, &container.id).await?;

    // ── 5. Copy outputs from /outputs back to output_dir on the worker ───────
    if exit_code == 0 {
        download_dir_from_container(&docker, &container.id, "/outputs", output_dir).await
            .map_err(|e| anyhow::anyhow!("failed to download outputs from container: {}", e))?;
    }

    // ── 6. Always remove the container ───────────────────────────────────────
    docker.remove_container(
        &container.id,
        Some(RemoveContainerOptions { force: true, ..Default::default() }),
    ).await?;

    Ok(RunResult { exit_code, logs })
}

/// Pack a local directory into a tar archive and upload it to a path inside
/// the container using the Docker API.
async fn upload_dir_to_container(
    docker:     &Docker,
    id:         &str,
    local_dir:  &Path,
    remote_path: &str,
) -> anyhow::Result<()> {
    let tar_bytes = pack_dir_to_tar(local_dir)?;

    docker.upload_to_container(
        id,
        Some(UploadToContainerOptions {
            path:        remote_path.to_string(),
            no_overwrite_dir_non_dir: "false".to_string(),
        }),
        tar_bytes.into(),
    ).await?;

    Ok(())
}

/// Create an empty directory inside the container by uploading a minimal tar
/// that contains only a directory entry.
async fn create_dir_in_container(
    docker: &Docker,
    id:     &str,
    path:   &str,
) -> anyhow::Result<()> {
    // Build a tar with a single directory entry
    let mut tar_buf = Vec::new();
    {
        let mut tar = tar::Builder::new(&mut tar_buf);
        let mut header = tar::Header::new_gnu();
        // Strip leading slash for tar entry name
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
            path:        "/".to_string(),
            no_overwrite_dir_non_dir: "false".to_string(),
        }),
        tar_buf.into(),
    ).await?;

    Ok(())
}

/// Download a directory from inside the container and extract it to a local path.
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

    // Extract the tar archive into local_dir
    let cursor = std::io::Cursor::new(tar_bytes);
    let mut archive = tar::Archive::new(cursor);

    tokio::fs::create_dir_all(local_dir).await?;

    // Extract each entry, stripping the top-level directory name
    for entry in archive.entries()? {
        let mut entry = entry?;
        let entry_path = entry.path()?.to_path_buf();

        // Strip the leading component (the "outputs" dir itself)
        let stripped = entry_path.components()
            .skip(1)
            .collect::<std::path::PathBuf>();

        if stripped.as_os_str().is_empty() { continue; }

        let dest = local_dir.join(&stripped);
        if entry.header().entry_type().is_dir() {
            tokio::fs::create_dir_all(&dest).await?;
        } else {
            if let Some(parent) = dest.parent() {
                tokio::fs::create_dir_all(parent).await?;
            }
            entry.unpack(&dest)?;
        }
    }

    Ok(())
}

/// Pack an entire local directory into an in-memory tar archive.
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