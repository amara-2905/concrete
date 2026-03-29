// crates/scheduler/src/http.rs
use std::sync::Arc;
use axum::{extract::State, response::IntoResponse, Json};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio_stream::StreamExt;
use common::action::BuildAction;
use crate::dag::BuildGraph;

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

// ── Request / response types ──────────────────────────────────────────────────

/// The CLI now sends fully-built actions with file contents already uploaded
/// to CAS. The scheduler never touches the filesystem — it only dispatches.
#[derive(Debug, Clone, Deserialize)]
pub struct BuildRequest {
    pub actions: Vec<BuildAction>,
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

// ── Handlers ─────────────────────────────────────────────────────────────────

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

// ── Load balancer ─────────────────────────────────────────────────────────────

/// Weighted least-connections load balancer (CO2).
/// Finds the active worker with the shortest personal queue.
/// Falls back to the global work_queue if no workers are heartbeating.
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
    let mut best_score = i64::MIN;

    for key in keys {
        let last_seen: Option<u64> = redis::cmd("HGET")
            .arg(&key)
            .arg("last_seen")
            .query_async(conn)
            .await
            .unwrap_or(None);

        if let Some(ts) = last_seen {
            if now.saturating_sub(ts) > 15 {
                continue;
            }
        } else {
            continue;
        }

        let worker_id  = key.trim_start_matches("worker:");
        let queue_name = format!("queue:{}", worker_id);
        let queue_len: i64 = redis::cmd("LLEN")
            .arg(&queue_name)
            .query_async(conn)
            .await
            .unwrap_or(0);

        let score = -queue_len;
        if score > best_score {
            best_score = score;
            best_queue = queue_name;
        }
    }

    best_queue
}

// ── Core build pipeline ───────────────────────────────────────────────────────

pub async fn run_build(
    build_id: String,
    req:      BuildRequest,
    state:    AppState,
) -> anyhow::Result<()> {
    // 1. Build the DAG from the pre-built actions the CLI already prepared.
    //    No file I/O here — the scheduler never touches the filesystem.
    let mut graph = BuildGraph::new();
    for action in req.actions {
        graph.add_action(action);
    }

    // 2. Record total action count for progress tracking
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
        let job   = serde_json::to_string(&DispatchJob { action, action_key: key })?;
        let queue = pick_worker_queue(&mut conn).await;
        tracing::info!("dispatching action {} to queue: {}", action.id, queue);

        redis::cmd("RPUSH")
            .arg(&queue)
            .arg(&job)
            .query_async::<_, ()>(&mut conn)
            .await?;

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
    )
    .await
    .map_err(|_| anyhow::anyhow!("timeout waiting for action {}", action_id))?;

    Ok(())
}