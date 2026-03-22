mod scanner;
mod action_builder;
mod dag;

pub mod buildfarm {
    tonic::include_proto!("buildfarm");
}

use action_builder::ActionBuilder;
use dag::BuildGraph;
use scanner::scan_dependencies;
use std::path::PathBuf;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    // Read config from environment
    let cas_addr = std::env::var("CAS_ADDR")
        .unwrap_or_else(|_| "http://localhost:50051".to_string());
    let compiler = std::env::var("COMPILER")
        .unwrap_or_else(|_| "clang++".to_string());
    let sources_dir = std::env::var("SOURCES_DIR")
        .unwrap_or_else(|_| ".".to_string());

    tracing::info!("scheduler starting");
    tracing::info!("CAS address: {}", cas_addr);
    tracing::info!("compiler: {}", compiler);
    tracing::info!("sources dir: {}", sources_dir);

    // Find all .cpp files in the sources directory
    let sources: Vec<PathBuf> = walkdir::WalkDir::new(&sources_dir)
        .into_iter()
        .filter_map(|e| e.ok())
        .filter(|e| {
            e.path().extension()
                .and_then(|ext| ext.to_str())
                .map(|ext| ext == "cpp")
                .unwrap_or(false)
        })
        .map(|e| e.path().to_path_buf())
        .collect();

    if sources.is_empty() {
        tracing::warn!("no .cpp files found in {}", sources_dir);
        return Ok(());
    }

    tracing::info!("found {} source files", sources.len());

    let flags: Vec<String> = vec!["-O2".to_string(), "-std=c++17".to_string()];
    let builder = ActionBuilder::new(cas_addr);
    let mut graph = BuildGraph::new();

    // Scan each source file and build actions
    for source in &sources {
        tracing::info!("scanning {}", source.display());

        match scan_dependencies(source, &compiler, &flags).await {
            Ok(scan_result) => {
                tracing::info!(
                    "  found {} headers for {}",
                    scan_result.headers.len(),
                    source.display()
                );

                match builder.build(
                    &scan_result.source,
                    &scan_result.headers,
                    &compiler,
                    &flags,
                ).await {
                    Ok(action) => {
                        tracing::info!(
                            "  action key: {}",
                            &action.action_key[..16] // first 16 chars for readability
                        );
                        graph.add_action(action);
                    }
                    Err(e) => tracing::error!("failed to build action: {}", e),
                }
            }
            Err(e) => tracing::error!("scan failed for {}: {}", source.display(), e),
        }
    }

    // Print dispatch order
    tracing::info!("build graph has {} actions", graph.len());
    match graph.dispatch_order() {
        Ok(order) => {
            tracing::info!("dispatch order:");
            for (i, action) in order.iter().enumerate() {
                tracing::info!(
                    "  [{}] id={} key={}...",
                    i + 1,
                    &action.id[..8],
                    &action.action_key[..16]
                );
            }
        }
        Err(e) => tracing::error!("failed to compute dispatch order: {}", e),
    }

    Ok(())
}