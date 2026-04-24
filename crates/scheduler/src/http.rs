use std::path::PathBuf;
use std::sync::Arc;
use axum::{extract::State, response::IntoResponse, Json};
use base64::Engine;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio_stream::StreamExt;
use common::action::BuildAction;
use crate::dag::BuildGraph;
use crate::scanner::scan_dependencies;
use crate::action_builder::ActionBuilder;
use lazy_static::lazy_static;
use prometheus::{register_counter, register_gauge, register_histogram, Counter, Gauge, Histogram};

lazy_static! {
    pub static ref CACHE_HITS: Counter =
        register_counter!("build_cache_hits_total", "Cache hits").unwrap();
    pub static ref CACHE_MISSES: Counter =
        register_counter!("build_cache_misses_total", "Cache misses").unwrap();
    pub static ref BUILD_DURATION: Histogram =
        register_histogram!("build_duration_seconds", "End-to-end build time").unwrap();
    pub static ref QUEUE_DEPTH: Gauge =
        register_gauge!("work_queue_depth", "Current queue depth").unwrap();
}

#[derive(Clone)]
pub struct AppState {
    pub builds:    Arc<DashMap<String, BuildState>>,
    pub redis_url: String,
    pub cas_addr:  String,
}

impl AppState {
    pub fn new(redis_url: String, cas_addr: String) -> Self {
        Self { builds: Arc::new(DashMap::new()), redis_url, cas_addr }
    }

    pub fn record_hit(&self, build_id: &str, _action_id: &str) {
        if let Some(mut e) = self.builds.get_mut(build_id) {
            e.cache_hits += 1;
            e.completed  += 1;
        }
    }

    pub fn record_complete(&self, build_id: &str, _action_id: &str) {
        if let Some(mut e) = self.builds.get_mut(build_id) {
            e.completed += 1;
        }
    }

    pub fn mark_success(&self, build_id: &str) {
        if let Some(mut e) = self.builds.get_mut(build_id) {
            e.status = "completed".into();
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct SourceFile {
    pub path:    String,
    pub content: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct BuildRequest {
    pub files:    Vec<SourceFile>,
    pub compiler: String,
    pub flags:    Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct BuildState {
    pub status:     String,
    pub total:      i32,
    pub completed:  i32,
    pub cache_hits: i32,
}

impl BuildState {
    pub fn new() -> Self {
        Self { status: "queued".into(), total: 0, completed: 0, cache_hits: 0 }
    }
}

#[derive(Serialize)]
struct DispatchJob<'a> {
    action:     &'a BuildAction,
    action_key: &'a str,
}

pub async fn submit_build(State(state): State<AppState>,Json(req): Json<BuildRequest>,) -> impl IntoResponse {
    let build_id = uuid::Uuid::new_v4().to_string();
    state.builds.insert(build_id.clone(), BuildState::new());
    tokio::spawn(process_build(build_id.clone(), req, state));
    Json(json!({ "build_id": build_id }))
}

async fn process_build(build_id: String, req: BuildRequest, state: AppState) {
    if let Err(e) = run_build(build_id.clone(), req, state.clone()).await {
        tracing::error!("build {} failed: {}", build_id, e);
        if let Some(mut entry) = state.builds.get_mut(&build_id) {
            entry.status = "failed".into();
        }
    }
}

async fn pick_worker_queue(conn: &mut redis::aio::MultiplexedConnection) -> String {
    let keys: Vec<String> = redis::cmd("KEYS")
        .arg("worker:*")
        .query_async(conn)
        .await
        .unwrap_or_default();

    if keys.is_empty() {
        return "work_queue".to_string();
    }

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();

    let mut best_queue = "work_queue".to_string();
    let mut best_score: i64 = i64::MIN;

    for key in keys {
        let info: std::collections::HashMap<String, i64> = redis::cmd("HGETALL")
            .arg(&key)
            .query_async(conn)
            .await
            .unwrap_or_default();

        let last_seen = *info.get("last_seen").unwrap_or(&0) as u64;
        if now.saturating_sub(last_seen) > 15 {
            continue;
        }

        let max_slots = *info.get("max_slots").unwrap_or(&0);
        let active    = *info.get("active").unwrap_or(&0);

        let score = max_slots - active;
        if score > best_score {
            best_score = score;
            let worker_id = key.trim_start_matches("worker:");
            best_queue = format!("queue:{}", worker_id);
        }
    }

    best_queue
}

pub async fn run_build(build_id: String,req:      BuildRequest,state:    AppState,) -> anyhow::Result<()> {
    let build_start = std::time::Instant::now();

    let tmp = tempfile::tempdir()?;
    tracing::info!("temp dir created at {}", tmp.path().display());
    for file in &req.files {
        let dest = tmp.path().join(&file.path);
        tracing::info!("writing file to {}", dest.display());
        if let Some(parent) = dest.parent() {
            tokio::fs::create_dir_all(parent).await
                .map_err(|e| anyhow::anyhow!("mkdir failed for {}: {}", parent.display(), e))?;
        }
        let content = base64::engine::general_purpose::STANDARD
            .decode(&file.content)
            .map_err(|e| anyhow::anyhow!("base64 decode failed for {}: {}", file.path, e))?;
        tokio::fs::write(&dest, &content).await
            .map_err(|e| anyhow::anyhow!("write failed for {}: {}", dest.display(), e))?;
        tracing::info!("wrote {} bytes to {}", content.len(), dest.display());
    }

    let cpp_files: Vec<PathBuf> = req.files.iter()
        .filter(|f| {
            let ext = std::path::Path::new(&f.path)
                .extension()
                .and_then(|e| e.to_str())
                .unwrap_or("");
            matches!(ext, "cpp" | "cc" | "cxx" | "c")
        })
        .map(|f| tmp.path().join(&f.path))
        .collect();

    if cpp_files.is_empty() {
        anyhow::bail!("no .cpp files found in build request");
    }

    let builder = ActionBuilder::new(state.cas_addr.clone());
    let mut graph = BuildGraph::new();

    for source in &cpp_files {
        let scan = scan_dependencies(source, &req.compiler, &req.flags).await.map_err(|e| anyhow::anyhow!("scan failed for {}: {}", source.display(), e))?;
        let action = builder.build(&scan.source, &scan.headers, &req.compiler, &req.flags, tmp.path()).await
            .map_err(|e| anyhow::anyhow!("action build failed for {}: {}", source.display(), e))?;
        graph.add_action(action);
    }

    if let Some(mut entry) = state.builds.get_mut(&build_id) {
        entry.total = graph.len() as i32;
    }

    let redis = redis::Client::open(state.redis_url.clone())?;
    let mut conn = redis.get_multiplexed_async_connection().await?;

    for action in graph.dispatch_order()? {
        let key = &action.action_key;

        let cached: Option<String> = redis::cmd("GET")
            .arg(key)
            .query_async(&mut conn)
            .await?;

        if cached.is_some() {
            tracing::info!("cache hit for action {}", action.id);
            CACHE_HITS.inc();
            state.record_hit(&build_id, &action.id);
            continue;
        }

        CACHE_MISSES.inc();
        QUEUE_DEPTH.inc();

        let job   = serde_json::to_string(&DispatchJob { action, action_key: key })?;
        let queue = pick_worker_queue(&mut conn).await;
        tracing::info!("dispatching action {} to queue: {}", action.id, queue);

        redis::cmd("RPUSH")
            .arg(&queue)
            .arg(&job)
            .query_async::<_, ()>(&mut conn)
            .await?;

        wait_for_action(&action.id, &state.redis_url).await?;
        QUEUE_DEPTH.dec();
        state.record_complete(&build_id, &action.id);
    }

    state.mark_success(&build_id);
    BUILD_DURATION.observe(build_start.elapsed().as_secs_f64());
    tracing::info!("build {} completed", build_id);
    Ok(())
}

async fn wait_for_action(action_id: &str, redis_url: &str) -> anyhow::Result<()> {
    let client = redis::Client::open(redis_url)?;
    let mut pubsub = client.get_async_pubsub().await?;
    pubsub.subscribe(format!("done:{}", action_id)).await?;
    let mut stream = pubsub.on_message();

    let msg = tokio::time::timeout(
        std::time::Duration::from_secs(300),
        async { stream.next().await },
    )
    .await
    .map_err(|_| anyhow::anyhow!("timeout waiting for action {}", action_id))?;

    let payload = msg
        .ok_or_else(|| anyhow::anyhow!("worker completion stream ended for action {}", action_id))?
        .get_payload::<String>()?;

    if payload == "ok" {
        Ok(())
    } else {
        anyhow::bail!("action {} failed: {}", action_id, payload)
    }
}