// crates/cli/src/main.rs
use std::path::PathBuf;
use clap::{Parser, Subcommand};
use tokio_stream::StreamExt;

pub mod buildfarm {
    tonic::include_proto!("buildfarm");
}

use buildfarm::scheduler_service_client::SchedulerServiceClient;
use buildfarm::WatchRequest;

#[derive(Parser)]
#[command(name = "bfarm", about = "Distributed build farm client")]
struct Cli {
    #[arg(long, default_value = "http://localhost:3000")]
    scheduler: String,

    #[command(subcommand)]
    cmd: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Build a C++ project remotely
    Build {
        #[arg(short, long, default_value = ".")]
        dir: PathBuf,

        #[arg(short, long, default_value = "clang++")]
        compiler: String,

        #[arg(short = 'f', long)]
        flag: Vec<String>,
    },
    /// Show cache hit rate and queue depth
    Stats,
}

fn glob_cpp_files(dir: &PathBuf) -> anyhow::Result<Vec<String>> {
    let files = walkdir::WalkDir::new(dir)
        .into_iter()
        .filter_map(|e| e.ok())
        .filter(|e| {
            e.path().extension()
                .and_then(|x| x.to_str())
                .map(|x| x == "cpp")
                .unwrap_or(false)
        })
        .map(|e| e.path().to_string_lossy().into_owned())
        .collect();
    Ok(files)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    match cli.cmd {
        Commands::Build { dir, compiler, flag } => {
            cmd_build(&cli.scheduler, dir, compiler, flag).await?;
        }
        Commands::Stats => {
            println!("stats: scheduler={}", cli.scheduler);
        }
    }

    Ok(())
}

async fn cmd_build(
    scheduler: &str,
    dir: PathBuf,
    compiler: String,
    flags: Vec<String>,
) -> anyhow::Result<()> {
    let sources = glob_cpp_files(&dir)?;
    if sources.is_empty() {
        anyhow::bail!("no .cpp files found in {}", dir.display());
    }
    println!("found {} source files", sources.len());

    // 1. Submit build over HTTP
    let resp: serde_json::Value = reqwest::Client::new()
        .post(format!("{}/builds", scheduler))
        .json(&serde_json::json!({
            "sources":  sources,
            "compiler": compiler,
            "flags":    flags,
        }))
        .send().await?
        .json().await?;

    let build_id = resp["build_id"].as_str().unwrap().to_string();
    println!("build submitted: {}", build_id);

    // 2. Open WatchBuild gRPC stream for live progress
    let grpc_addr = std::env::var("SCHEDULER_GRPC")
        .unwrap_or_else(|_| scheduler.replace(":3000", ":50052"));
    let mut client = SchedulerServiceClient::connect(grpc_addr).await?;
    let mut stream = client
        .watch_build(WatchRequest { build_id })
        .await?
        .into_inner();

    let pb = indicatif::ProgressBar::new(100);
    pb.set_style(
        indicatif::ProgressStyle::default_bar()
            .template("{spinner} [{bar:40.cyan/blue}] {pos}/{len} ({msg})")?
    );

    while let Some(event) = stream.next().await {
        let e = event?;
        pb.set_length(e.total as u64);
        pb.set_position(e.completed as u64);
        pb.set_message(format!("{} cached", e.cache_hits));
        match e.status.as_str() {
            "completed" => { pb.finish_with_message("done"); break; }
            "failed"    => { pb.abandon_with_message("build failed"); break; }
            _ => {}
        }
    }

    Ok(())
}