use std::path::PathBuf;
use std::collections::HashMap;
use clap::{Parser, Subcommand};
use tokio_stream::StreamExt;
use sha2::{Digest as _, Sha256};

pub mod buildfarm {
    tonic::include_proto!("buildfarm");
}

use buildfarm::cas_service_client::CasServiceClient;
use buildfarm::scheduler_service_client::SchedulerServiceClient;
use buildfarm::{Digest, UploadChunk, WatchRequest};
use common::action::{BuildAction, InputFile};
use common::digest::FileDigest;

#[derive(Parser)]
#[command(name = "concrete", about = "Distributed build farm client")]
struct Cli {
    #[arg(long, default_value = "http://localhost:3000")]
    scheduler: String,

    #[arg(long, default_value = "http://localhost:50051")]
    cas: String,

    #[command(subcommand)]
    cmd: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Build a C++ project remotely
    Build {
        #[arg(short, long, default_value = ".")]
        dir: PathBuf,

        #[arg(short, long, default_value = "g++")]
        compiler: String,

        #[arg(short = 'f', long)]
        flag: Vec<String>,
    },
    /// Show cache hit rate and queue depth
    Stats,
}

/// Walk a directory and collect every C/C++ source + header file into a map
/// of relative path → file contents.
fn collect_all_files(dir: &PathBuf) -> anyhow::Result<HashMap<String, Vec<u8>>> {
    let mut map = HashMap::new();
    for entry in walkdir::WalkDir::new(dir).into_iter().filter_map(|e| e.ok()) {
        if !entry.file_type().is_file() { continue; }
        let ext = entry.path().extension().and_then(|e| e.to_str()).unwrap_or("");
        if matches!(ext, "cpp" | "cc" | "cxx" | "c" | "h" | "hpp" | "hxx") {
            let data = std::fs::read(entry.path())?;
            let rel = entry.path()
                .strip_prefix(dir)
                .unwrap_or(entry.path())
                .to_string_lossy()
                .replace('\\', "/");
            map.insert(rel, data);
        }
    }
    Ok(map)
}

/// Upload a single blob to CAS if it doesn't already exist there.
async fn upload_blob(
    cas:  &mut CasServiceClient<tonic::transport::Channel>,
    data: &[u8],
    hash: &str,
) -> anyhow::Result<()> {
    let exists = cas.exists(Digest {
        hash: hash.to_string(),
        size: data.len() as u64,
    }).await?.into_inner().exists;

    if exists { return Ok(()); }

    let chunks: Vec<UploadChunk> = data
        .chunks(65536)
        .map(|c| UploadChunk { data: c.to_vec() })
        .collect();
    cas.upload(tokio_stream::iter(chunks)).await?;
    Ok(())
}

/// Compute a deterministic action cache key.
/// Hashes: sorted inputs (path + digest) + compiler + flags + source file.
/// The source file MUST be included — each action compiles a different
/// translation unit so without it every action gets the same key.
fn compute_action_key(
    inputs:   &[InputFile],
    compiler: &str,
    flags:    &[String],
    src:      &str,       // ← differentiates each per-file action
) -> String {
    let mut hasher = Sha256::new();
    for input in inputs {
        hasher.update(input.path.as_bytes());
        hasher.update(input.digest.hash.as_bytes());
    }
    hasher.update(compiler.as_bytes());
    for flag in flags {
        hasher.update(flag.as_bytes());
    }
    hasher.update(src.as_bytes());
    hex::encode(hasher.finalize())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    match cli.cmd {
        Commands::Build { dir, compiler, flag } => {
            cmd_build(&cli.scheduler, &cli.cas, dir, compiler, flag).await?;
        }
        Commands::Stats => {
            println!("stats: scheduler={}", cli.scheduler);
        }
    }

    Ok(())
}

async fn cmd_build(
    scheduler_http: &str,
    cas_addr:       &str,
    dir:            PathBuf,
    compiler:       String,
    flags:          Vec<String>,
) -> anyhow::Result<()> {
    // ── Step 1: collect all source + header files ─────────────────────────
    let all_files = collect_all_files(&dir)?;
    if all_files.is_empty() {
        anyhow::bail!("no C/C++ files found in {}", dir.display());
    }

    let cpp_count = all_files.keys().filter(|p| {
        let ext = std::path::Path::new(p.as_str())
            .extension().and_then(|e| e.to_str()).unwrap_or("");
        matches!(ext, "cpp" | "cc" | "cxx" | "c")
    }).count();

    println!("found {} source files, {} total inputs", cpp_count, all_files.len());

    // ── Step 2: connect to CAS and upload every file ──────────────────────
    println!("uploading inputs to CAS at {} ...", cas_addr);
    let mut cas = CasServiceClient::connect(cas_addr.to_string()).await
        .map_err(|e| anyhow::anyhow!("cannot connect to CAS at {}: {}", cas_addr, e))?;

    // Sort for determinism — same input set must always produce same action key
    let mut sorted_paths: Vec<String> = all_files.keys().cloned().collect();
    sorted_paths.sort();

    let mut inputs: Vec<InputFile> = Vec::new();
    let pb = indicatif::ProgressBar::new(sorted_paths.len() as u64);
    pb.set_style(
        indicatif::ProgressStyle::default_bar()
            .template("{spinner} uploading [{bar:40.cyan/blue}] {pos}/{len} {msg}")?
    );

    for rel_path in &sorted_paths {
        let data = &all_files[rel_path];
        let digest = FileDigest::of(data);
        upload_blob(&mut cas, data, &digest.hash).await
            .map_err(|e| anyhow::anyhow!("CAS upload failed for {}: {}", rel_path, e))?;
        inputs.push(InputFile { path: rel_path.clone(), digest });
        pb.inc(1);
        pb.set_message(rel_path.clone());
    }
    pb.finish_with_message("uploads done");

    // ── Step 3: build one BuildAction per .cpp file ───────────────────────
    let cpp_files: Vec<String> = sorted_paths.iter()
        .filter(|p| {
            let ext = std::path::Path::new(p.as_str())
                .extension().and_then(|e| e.to_str()).unwrap_or("");
            matches!(ext, "cpp" | "cc" | "cxx" | "c")
        })
        .cloned()
        .collect();

    let mut actions: Vec<BuildAction> = Vec::new();
    for src in &cpp_files {
        // Use Path::with_extension for correct output name — trim_end_matches
        // on individual chars is fragile and produces wrong names for some files
        let out = std::path::Path::new(src)
            .with_extension("o")
            .to_string_lossy()
            .into_owned();

        let mut command = vec![compiler.clone()];
        command.extend(flags.iter().cloned());
        command.extend(["-c".to_string(), src.clone(), "-o".to_string(), out]);

        // action_key must include src — each action compiles a different file
        let action_key = compute_action_key(&inputs, &compiler, &flags, src);

        actions.push(BuildAction {
            id:         uuid::Uuid::new_v4().to_string(),
            action_key,
            command,
            inputs:     inputs.clone(),
            env:        vec![("SOURCE_DATE_EPOCH".to_string(), "0".to_string())],
        });
    }

    println!("submitting {} compile actions...", actions.len());

    // ── Step 4: submit to scheduler over HTTP ─────────────────────────────
    let resp: serde_json::Value = reqwest::Client::new()
        .post(format!("{}/builds", scheduler_http))
        .json(&serde_json::json!({ "actions": actions }))
        .send().await
        .map_err(|e| anyhow::anyhow!("cannot reach scheduler at {}: {}", scheduler_http, e))?
        .json().await?;

    let build_id = resp["build_id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("scheduler returned no build_id: {}", resp))?
        .to_string();
    println!("build submitted: {}", build_id);

    // ── Step 5: watch progress over gRPC ──────────────────────────────────
    let grpc_addr = std::env::var("SCHEDULER_GRPC")
        .unwrap_or_else(|_| scheduler_http.replace(":3000", ":50052"));

    let mut client = SchedulerServiceClient::connect(grpc_addr.clone()).await
        .map_err(|e| anyhow::anyhow!("cannot connect to scheduler gRPC at {}: {}", grpc_addr, e))?;

    let mut stream = client
        .watch_build(WatchRequest { build_id })
        .await?.into_inner();

    let pb2 = indicatif::ProgressBar::new(100);
    pb2.set_style(
        indicatif::ProgressStyle::default_bar()
            .template("{spinner} [{bar:40.cyan/blue}] {pos}/{len} ({msg})")?
    );

    while let Some(event) = stream.next().await {
        let e = event?;
        pb2.set_length(e.total as u64);
        pb2.set_position(e.completed as u64);
        pb2.set_message(format!("{} cached", e.cache_hits));
        match e.status.as_str() {
            "completed" => { pb2.finish_with_message("build complete :)"); break; }
            "failed"    => { pb2.abandon_with_message("build failed :(");  break; }
            _ => {}
        }
    }

    Ok(())
}