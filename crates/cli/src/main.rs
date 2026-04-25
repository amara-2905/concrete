use std::path::PathBuf;
use clap::{Parser, Subcommand};
use tokio_stream::StreamExt;
use base64::Engine;
use serde::Deserialize;

pub mod buildfarm {
    tonic::include_proto!("buildfarm");
}

use buildfarm::scheduler_service_client::SchedulerServiceClient;
use buildfarm::WatchRequest;

#[derive(Parser)]
#[command(name = "concrete", about = "Distributed build farm client")]
struct Cli {
    #[arg(long, default_value = "http://localhost:3000")]
    scheduler: String,

    #[command(subcommand)]
    cmd: Commands,
}

#[derive(Subcommand)]
enum Commands {
    Build {
        #[arg(short, long, default_value = ".")]
        dir: PathBuf,

        #[arg(short, long, default_value = "g++")]
        compiler: String,

        #[arg(short = 'f', long)]
        flag: Vec<String>,

        #[arg(long, default_value = "buildfarm-out/app")]
        out: PathBuf,
    },
    Stats,
}

#[derive(Debug, Deserialize)]
struct BuildStatus {
    status: String,
    stderr: Option<String>,
    final_output: Option<ArtifactRef>,
}

#[derive(Debug, Deserialize)]
struct ArtifactRef {
    path: String,
}

fn collect_files(dir: &PathBuf) -> anyhow::Result<Vec<(String, String)>> {
    let mut files = Vec::new();
    for entry in walkdir::WalkDir::new(dir).into_iter().filter_map(|e| e.ok()) {
        if !entry.file_type().is_file() { continue; }
        let ext = entry.path().extension()
            .and_then(|e| e.to_str()).unwrap_or("");
        if !matches!(ext, "cpp" | "cc" | "cxx" | "c" | "h" | "hpp" | "hxx") {
            continue;
        }
        let data = std::fs::read(entry.path())?;
        let rel  = entry.path()
            .strip_prefix(dir)
            .unwrap_or(entry.path())
            .to_string_lossy()
            .replace('\\', "/");
        let b64 = base64::engine::general_purpose::STANDARD.encode(&data);
        files.push((rel, b64));
    }
    Ok(files)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    match cli.cmd {
        Commands::Build { dir, compiler, flag, out } => {
            cmd_build(&cli.scheduler, dir, compiler, flag, out).await?;
        }
        Commands::Stats => {
            println!("stats: scheduler={}", cli.scheduler);
        }
    }

    Ok(())
}

async fn cmd_build(
    scheduler: &str,
    dir:       PathBuf,
    compiler:  String,
    flags:     Vec<String>,
    out_path:  PathBuf,
) -> anyhow::Result<()> {
    // ── Step 1: collect all source + header files ─────────────────────────────
    let files = collect_files(&dir)?;
    if files.is_empty() {
        anyhow::bail!("no C/C++ files found in {}", dir.display());
    }

    let src_count = files.iter().filter(|(p, _)| {
        let ext = std::path::Path::new(p).extension()
            .and_then(|e| e.to_str()).unwrap_or("");
        matches!(ext, "cpp" | "cc" | "cxx" | "c")
    }).count();

    println!("found {} source files, {} total inputs", src_count, files.len());

    // ── Step 2: submit to scheduler ───────────────────────────────────────────
    println!("submitting to scheduler at {} ...", scheduler);

    let file_jsons: Vec<serde_json::Value> = files.iter()
        .map(|(path, content)| serde_json::json!({
            "path":    path,
            "content": content,
        }))
        .collect();

    let resp: serde_json::Value = reqwest::Client::new()
        .post(format!("{}/builds", scheduler))
        .json(&serde_json::json!({
            "files":    file_jsons,
            "compiler": compiler,
            "flags":    flags,
        }))
        .send().await
        .map_err(|e| anyhow::anyhow!(
            "cannot reach scheduler at {}: {}", scheduler, e
        ))?
        .json().await?;

    let build_id = resp["build_id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("scheduler returned no build_id: {}", resp))?
        .to_string();
    println!("build submitted: {}", build_id);

    // ── Step 3: watch progress over gRPC ─────────────────────────────────────
    let grpc_addr = std::env::var("SCHEDULER_GRPC")
        .unwrap_or_else(|_| scheduler.replace(":3000", ":50052"));

    let mut client = SchedulerServiceClient::connect(grpc_addr.clone()).await
        .map_err(|e| anyhow::anyhow!(
            "cannot connect to scheduler gRPC at {}: {}", grpc_addr, e
        ))?;

    let mut stream = client
        .watch_build(WatchRequest { build_id: build_id.clone() })
        .await?.into_inner();

    let pb = indicatif::ProgressBar::new(100);
    pb.set_style(
        indicatif::ProgressStyle::default_bar()
            .template("{spinner} [{bar:40.cyan/blue}] {pos}/{len} ({msg})")?
    );

    let mut final_status = String::from("queued");
    let mut final_stderr = String::new();
    while let Some(event) = stream.next().await {
        let e = event?;
        pb.set_length(e.total as u64);
        pb.set_position(e.completed as u64);
        pb.set_message(format!("{} cached", e.cache_hits));
        if !e.stderr.is_empty() {
            final_stderr = e.stderr.clone();
        }
        match e.status.as_str() {
            "completed" => {
                final_status = "completed".to_string();
                pb.finish_with_message("build complete :)");
                break;
            }
            "failed"    => {
                final_status = "failed".to_string();
                pb.abandon_with_message("build failed :(");
                break;
            }
            _ => {}
        }
    }

    if final_status == "failed" {
        if final_stderr.is_empty() {
            let status: BuildStatus = reqwest::Client::new()
                .get(format!("{}/builds/{}", scheduler, build_id))
                .send().await?
                .json().await?;
            if let Some(stderr) = status.stderr {
                final_stderr = stderr;
            }
        }
        if !final_stderr.is_empty() {
            eprintln!("\nBuild stderr:\n{}", final_stderr);
        }
        anyhow::bail!("remote build failed");
    }

    let status: BuildStatus = reqwest::Client::new()
        .get(format!("{}/builds/{}", scheduler, build_id))
        .send().await?
        .json().await?;

    if status.status != "completed" {
        anyhow::bail!("build ended in unexpected status: {}", status.status);
    }

    let artifact = status
        .final_output
        .ok_or_else(|| anyhow::anyhow!("scheduler did not expose final artifact"))?;

    let artifact_bytes = reqwest::Client::new()
        .get(format!(
            "{}/builds/{}/artifacts/{}",
            scheduler,
            build_id,
            artifact.path
        ))
        .send()
        .await?
        .error_for_status()?
        .bytes()
        .await?;

    if let Some(parent) = out_path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    tokio::fs::write(&out_path, &artifact_bytes).await?;
    println!("downloaded artifact to {}", out_path.display());

    Ok(())
}