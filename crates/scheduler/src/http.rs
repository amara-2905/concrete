// crates/scheduler/src/http.rs
use std::path::PathBuf;
use std::sync::Arc;
use axum::{extract::State, response::IntoResponse, Json};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio_stream::StreamExt;
use common::action::BuildAction;
use crate::action_builder::ActionBuilder;
use crate::dag::BuildGraph;
use crate::scanner::scan_dependencies;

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
pub struct BuildRequest {
    pub sources:  Vec<String>,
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

// Must match worker's QueueJob struct exactly
#[derive(Serialize)]
struct DispatchJob<'a> {
    action:     &'a BuildAction,
    action_key: &'a str,
}

pub async fn submit_build(
    State(state): State<AppState>,
    Json(req): Json<BuildRequest>,
) -> impl IntoResponse {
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

pub async fn run_build(build_id: String, req: BuildRequest, state: AppState) -> anyhow::Result<()> {
    // 1. Scan all source files and build actions
    let builder = ActionBuilder::new(state.cas_addr.clone());
    let mut graph = BuildGraph::new();
    for source in &req.sources {
        let scan = scan_dependencies(&PathBuf::from(source), &req.compiler, &req.flags).await?;
        let action = builder.build(&scan.source, &scan.headers, &req.compiler, &req.flags).await?;
        graph.add_action(action);
    }

    // 2. Update total count
    if let Some(mut entry) = state.builds.get_mut(&build_id) {
        entry.total = graph.len() as i32;
    }

    // 3. Redis connection for cache check and dispatch
    let redis = redis::Client::open(state.redis_url.clone())?;
    let mut conn = redis.get_multiplexed_async_connection().await?;

    // 4. For each action in topological order: cache-check or dispatch
    for action in graph.dispatch_order()? {
        let key = &action.action_key;

        let cached: Option<String> = redis::cmd("GET")
            .arg(key)
            .query_async(&mut conn)
            .await?;

        if cached.is_some() {
            tracing::info!("cache hit for action {}", action.id);
            state.record_hit(&build_id, &action.id);
            continue;
        }

        // Push job to Redis work queue
        let job = serde_json::to_string(&DispatchJob { action, action_key: key })?;
        redis::cmd("RPUSH")
            .arg("work_queue")
            .arg(&job)
            .query_async::<_, ()>(&mut conn)
            .await?;

        tracing::info!("dispatched action {} key={}...", action.id, &key[..16]);

        // Wait for worker to signal completion via pub/sub
        wait_for_action(&action.id, &state.redis_url).await?;
        state.record_complete(&build_id, &action.id);
    }

    state.mark_success(&build_id);
    tracing::info!("build {} completed", build_id);
    Ok(())
}

async fn wait_for_action(action_id: &str, redis_url: &str) -> anyhow::Result<()> {
    let client = redis::Client::open(redis_url)?;
    let mut pubsub = client.get_async_pubsub().await?;
    pubsub.subscribe(format!("done:{}", action_id)).await?;
    let mut stream = pubsub.on_message();
    tokio::time::timeout(
        std::time::Duration::from_secs(300),
        async { stream.next().await },
    ).await.ok();
    Ok(())
}