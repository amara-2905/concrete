use std::path::PathBuf;
use std::sync::Arc;
use axum::{
    extract::{Path, State},
    http::{header, HeaderValue, StatusCode},
    response::IntoResponse,
    Json,
};
use base64::Engine;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio_stream::StreamExt;
use common::action::{BuildAction, InputFile, OutputFile};
use common::digest::FileDigest;
use crate::dag::BuildGraph;
use crate::scanner::scan_dependencies;
use crate::action_builder::{compute_action_key, ActionBuilder};
use crate::buildfarm::cas_service_client::CasServiceClient;
use crate::buildfarm::Digest;
use lazy_static::lazy_static;
use prometheus::{register_counter, register_gauge, register_histogram, Counter, Gauge, Histogram};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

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
    pub stderr:     Option<String>,
    pub final_output: Option<OutputFile>,
}

impl BuildState {
    pub fn new() -> Self {
        Self {
            status: "queued".into(),
            total: 0,
            completed: 0,
            cache_hits: 0,
            stderr: None,
            final_output: None,
        }
    }
}

#[derive(Debug, Serialize)]
struct DispatchJob {
    action:     BuildAction,
    action_key: String,
}

#[derive(Debug, Serialize)]
pub struct BuildStatusResponse {
    pub status:      String,
    pub total:       i32,
    pub completed:   i32,
    pub cache_hits:  i32,
    pub stderr:      Option<String>,
    pub final_output: Option<OutputFile>,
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
            entry.stderr = Some(e.to_string());
        }
    }
}

pub async fn get_build(
    State(state): State<AppState>,
    Path(build_id): Path<String>,
) -> impl IntoResponse {
    if let Some(entry) = state.builds.get(&build_id) {
        let response = BuildStatusResponse {
            status: entry.status.clone(),
            total: entry.total,
            completed: entry.completed,
            cache_hits: entry.cache_hits,
            stderr: entry.stderr.clone(),
            final_output: entry.final_output.clone(),
        };
        (StatusCode::OK, Json(response)).into_response()
    } else {
        (StatusCode::NOT_FOUND, Json(json!({"error": "build not found"}))).into_response()
    }
}

pub async fn download_artifact(
    State(state): State<AppState>,
    Path((build_id, artifact_name)): Path<(String, String)>,
) -> impl IntoResponse {
    let artifact = if let Some(entry) = state.builds.get(&build_id) {
        if entry.status != "completed" {
            return (StatusCode::CONFLICT, Json(json!({"error": "build not completed"}))).into_response();
        }
        match &entry.final_output {
            Some(output) if output.path == artifact_name => output.clone(),
            Some(_) | None => {
                return (StatusCode::NOT_FOUND, Json(json!({"error": "artifact not found"}))).into_response();
            }
        }
    } else {
        return (StatusCode::NOT_FOUND, Json(json!({"error": "build not found"}))).into_response();
    };

    let mut cas: CasServiceClient<tonic::transport::Channel> = match CasServiceClient::connect(state.cas_addr.clone()).await {
        Ok(client) => client,
        Err(e) => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({"error": format!("failed to connect to CAS: {}", e)})),
            )
                .into_response();
        }
    };

    let mut stream = match cas
        .download(Digest {
            hash: artifact.digest.hash,
            size: artifact.digest.size,
        })
        .await
    {
        Ok(resp) => resp.into_inner(),
        Err(e) => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({"error": format!("failed to download artifact: {}", e)})),
            )
                .into_response();
        }
    };

    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(c) => bytes.extend_from_slice(&c.data),
            Err(e) => {
                return (
                    StatusCode::BAD_GATEWAY,
                    Json(json!({"error": format!("CAS stream failed: {}", e)})),
                )
                    .into_response();
            }
        }
    }

    let disposition = format!("attachment; filename=\"{}\"", artifact_name);
    let headers = [
        (header::CONTENT_TYPE, HeaderValue::from_static("application/octet-stream")),
        (
            header::CONTENT_DISPOSITION,
            HeaderValue::from_str(&disposition).unwrap_or_else(|_| HeaderValue::from_static("attachment")),
        ),
    ];

    (StatusCode::OK, headers, bytes).into_response()
}

async fn list_worker_keys(conn: &mut redis::aio::MultiplexedConnection) -> Vec<String> {
    let mut cursor: u64 = 0;
    let mut keys = Vec::new();

    loop {
        let reply: Result<(u64, Vec<String>), _> = redis::cmd("SCAN")
            .arg(cursor)
            .arg("MATCH")
            .arg("worker:*")
            .arg("COUNT")
            .arg(100)
            .query_async(conn)
            .await;

        match reply {
            Ok((next, mut batch)) => {
                keys.append(&mut batch);
                cursor = next;
                if cursor == 0 {
                    break;
                }
            }
            Err(e) => {
                tracing::warn!("SCAN worker:* failed: {}", e);
                break;
            }
        }
    }

    keys
}

async fn pick_worker_queue(conn: &mut redis::aio::MultiplexedConnection) -> String {
    let keys = list_worker_keys(conn).await;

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

#[derive(Debug)]
struct ActionExecutionResult {
    outputs: Vec<OutputFile>,
    cache_hit: bool,
}

async fn execute_action(
    action: BuildAction,
    redis_url: String,
) -> anyhow::Result<ActionExecutionResult> {
    let redis = redis::Client::open(redis_url.clone())?;
    let mut conn = redis.get_multiplexed_async_connection().await?;

    let cached: Option<String> = redis::cmd("GET")
        .arg(&action.action_key)
        .query_async(&mut conn)
        .await?;

    if let Some(cached) = cached {
        let outputs: Vec<OutputFile> = serde_json::from_str(&cached)?;
        return Ok(ActionExecutionResult {
            outputs,
            cache_hit: true,
        });
    }

    CACHE_MISSES.inc();
    QUEUE_DEPTH.inc();

    let queue = pick_worker_queue(&mut conn).await;
    let job = serde_json::to_string(&DispatchJob {
        action: action.clone(),
        action_key: action.action_key.clone(),
    })?;

    redis::cmd("RPUSH")
        .arg(&queue)
        .arg(job)
        .query_async::<_, ()>(&mut conn)
        .await?;

    wait_for_action(&action.id, &redis_url).await?;

    QUEUE_DEPTH.dec();

    let outputs_json: Option<String> = redis::cmd("GET")
        .arg(&action.action_key)
        .query_async(&mut conn)
        .await?;

    let outputs_json = outputs_json.ok_or_else(|| {
        anyhow::anyhow!(
            "worker completed action {} but cache entry {} was missing",
            action.id,
            action.action_key
        )
    })?;

    let outputs: Vec<OutputFile> = serde_json::from_str(&outputs_json)?;

    Ok(ActionExecutionResult {
        outputs,
        cache_hit: false,
    })
}

async fn execute_graph_actions(
    graph: BuildGraph,
    redis_url: String,
    max_parallelism: usize,
    state: &AppState,
    build_id: &str,
) -> anyhow::Result<Vec<OutputFile>> {
    let mut plan = graph.into_execution_plan()?;
    if plan.actions.is_empty() {
        return Ok(Vec::new());
    }

    let parallelism = std::cmp::max(1, max_parallelism);
    let semaphore = Arc::new(Semaphore::new(parallelism));
    let mut ready = Vec::new();
    for (node, degree) in &plan.indegree {
        if *degree == 0 {
            ready.push(*node);
        }
    }

    let total = plan.actions.len();
    let mut completed = 0usize;
    let mut in_flight = 0usize;
    let mut join_set = JoinSet::new();
    let mut outputs = Vec::new();

    loop {
        while in_flight < parallelism && !ready.is_empty() {
            let node = ready.pop().expect("ready queue is checked non-empty");
            let action = plan.actions.remove(&node)
                .ok_or_else(|| anyhow::anyhow!("missing action node during dispatch"))?;
            let permit = semaphore.clone().acquire_owned().await?;
            let redis_url = redis_url.clone();

            join_set.spawn(async move {
                let _permit = permit;
                let action_id = action.id.clone();
                let result = execute_action(action, redis_url).await;
                (node, action_id, result)
            });
            in_flight += 1;
        }

        if in_flight == 0 {
            if completed == total {
                break;
            }
            anyhow::bail!("build graph has unresolved dependencies; no runnable actions left");
        }

        let joined = join_set
            .join_next()
            .await
            .ok_or_else(|| anyhow::anyhow!("dispatcher lost in-flight action task"))?;
        in_flight -= 1;

        let (node, action_id, result) = joined
            .map_err(|e| anyhow::anyhow!("action task panicked: {e}"))?;
        let result = result?;

        if result.cache_hit {
            CACHE_HITS.inc();
            state.record_hit(build_id, &action_id);
        } else {
            state.record_complete(build_id, &action_id);
        }
        outputs.extend(result.outputs);
        completed += 1;

        if let Some(dependents) = plan.dependents.get(&node) {
            for dependent in dependents {
                let degree = plan.indegree
                    .get_mut(dependent)
                    .ok_or_else(|| anyhow::anyhow!("missing indegree for dependent action"))?;
                *degree = degree.saturating_sub(1);
                if *degree == 0 {
                    ready.push(*dependent);
                }
            }
        }
    }

    Ok(outputs)
}

fn make_link_action(compiler: &str, objects: Vec<OutputFile>) -> BuildAction {
    let mut inputs: Vec<InputFile> = objects
        .iter()
        .map(|o| InputFile {
            path: format!("objs/{}", o.path),
            digest: FileDigest {
                hash: o.digest.hash.clone(),
                size: o.digest.size,
            },
        })
        .collect();
    inputs.sort_by(|a, b| a.path.cmp(&b.path));

    let mut command = Vec::new();
    command.push(compiler.to_string());
    for input in &inputs {
        command.push(input.path.clone());
    }
    command.push("-o".to_string());
    command.push("/outputs/app".to_string());

    let action_key = compute_action_key(&inputs, compiler, &[], "link:app");

    BuildAction {
        id: uuid::Uuid::new_v4().to_string(),
        action_key,
        command,
        inputs,
        env: vec![("SOURCE_DATE_EPOCH".to_string(), "0".to_string())],
    }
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
        entry.total = (graph.len() + 1) as i32;
    }

    let compile_parallelism = std::cmp::max(1, std::cmp::min(16, graph.len()));
    let all_object_outputs = execute_graph_actions(
        graph,
        state.redis_url.clone(),
        compile_parallelism,
        &state,
        &build_id,
    ).await?;

    if all_object_outputs.is_empty() {
        anyhow::bail!("compile stage produced no object outputs");
    }

    let link_action = make_link_action(&req.compiler, all_object_outputs);
    let link_result = execute_action(link_action.clone(), state.redis_url.clone()).await?;
    if link_result.cache_hit {
        CACHE_HITS.inc();
        state.record_hit(&build_id, &link_action.id);
    } else {
        state.record_complete(&build_id, &link_action.id);
    }

    let final_output = link_result
        .outputs
        .iter()
        .find(|o| o.path == "app")
        .cloned()
        .or_else(|| link_result.outputs.first().cloned())
        .ok_or_else(|| anyhow::anyhow!("link action produced no output"))?;

    if let Some(mut entry) = state.builds.get_mut(&build_id) {
        entry.final_output = Some(final_output);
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