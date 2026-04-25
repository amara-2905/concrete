pub mod buildfarm {
    tonic::include_proto!("buildfarm");
}
use buildfarm::cas_service_client::CasServiceClient;

mod cas_client;
mod docker;
mod execute;
use execute::QueueJob;

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use prometheus::{register_counter, register_gauge, register_histogram, Counter, Gauge, Histogram};
use lazy_static::lazy_static;
use tokio::sync::Semaphore;

static ACTIVE_JOBS: AtomicU32 = AtomicU32::new(0);
const MAX_SLOTS: u32 = 4;

lazy_static! {
    static ref CACHE_HITS: Counter =
        register_counter!("build_cache_hits_total", "Cache hits").unwrap();
    static ref CACHE_MISSES: Counter =
        register_counter!("build_cache_misses_total", "Cache misses").unwrap();
    static ref BUILD_DURATION: Histogram =
        register_histogram!("build_duration_seconds", "End-to-end build time").unwrap();
    static ref QUEUE_DEPTH: Gauge =
        register_gauge!("work_queue_depth", "Current queue depth").unwrap();
}

async fn metrics_handler() -> impl axum::response::IntoResponse {
    let encoder = prometheus::TextEncoder::new();
    let metric_families = prometheus::gather();
    let body = encoder.encode_to_string(&metric_families).unwrap();
    (
        [(axum::http::header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        body,
    )
}

async fn connect_redis_with_retry(
    redis_url: &str,
    label: &str,
) -> anyhow::Result<redis::aio::MultiplexedConnection> {
    let client = redis::Client::open(redis_url.to_string())?;
    for i in 1..=10 {
        match client.get_multiplexed_async_connection().await {
            Ok(conn) => return Ok(conn),
            Err(e) => {
                tracing::warn!("{} redis connect attempt {}/10 failed: {}", label, i, e);
                tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            }
        }
    }
    anyhow::bail!("failed to connect redis ({}) after 10 attempts", label)
}

async fn connect_cas_with_retry(cas_addr: &str) -> anyhow::Result<CasServiceClient<tonic::transport::Channel>> {
    for i in 1..=10 {
        match CasServiceClient::connect(cas_addr.to_string()).await {
            Ok(client) => return Ok(client),
            Err(e) => {
                tracing::warn!("cas connect attempt {}/10 failed: {}", i, e);
                tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            }
        }
    }
    anyhow::bail!("failed to connect to CAS after 10 attempts")
}

async fn process_job(
    payload: String,
    redis_url: String,
    cas_addr: String,
) -> anyhow::Result<()> {
    let job: QueueJob = serde_json::from_str(&payload)?;
    tracing::info!("received job id={} key={}", job.action.id, job.action_key);

    let mut conn = connect_redis_with_retry(&redis_url, "job").await?;
    let mut cas = connect_cas_with_retry(&cas_addr).await?;

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    redis::cmd("HSET")
        .arg("job_timestamps")
        .arg(&job.action.id)
        .arg(now)
        .query_async::<_, ()>(&mut conn)
        .await?;

    ACTIVE_JOBS.fetch_add(1, Ordering::Relaxed);
    let timer = BUILD_DURATION.start_timer();

    match execute::execute(&job.action, &job.action_key, &mut cas, &mut conn).await {
        Ok(_) => {
            redis::cmd("LREM")
                .arg("processing_queue")
                .arg(1)
                .arg(&payload)
                .query_async::<_, ()>(&mut conn)
                .await?;
            redis::cmd("HDEL")
                .arg("job_timestamps")
                .arg(&job.action.id)
                .query_async::<_, ()>(&mut conn)
                .await?;
            tracing::info!("action {} completed successfully", job.action.id);
        }
        Err(e) => {
            tracing::error!("action {} failed: {}", job.action.id, e);

            if let Err(err) = redis::cmd("LREM")
                .arg("processing_queue")
                .arg(1)
                .arg(&payload)
                .query_async::<_, ()>(&mut conn)
                .await
            {
                tracing::warn!(
                    "failed to remove failed action {} from processing queue: {}",
                    job.action.id,
                    err
                );
            }

            if let Err(err) = redis::cmd("HDEL")
                .arg("job_timestamps")
                .arg(&job.action.id)
                .query_async::<_, ()>(&mut conn)
                .await
            {
                tracing::warn!(
                    "failed to clear timestamp for failed action {}: {}",
                    job.action.id,
                    err
                );
            }

            if let Err(err) = redis::cmd("PUBLISH")
                .arg(format!("done:{}", job.action.id))
                .arg(format!("error: {}", e))
                .query_async::<_, ()>(&mut conn)
                .await
            {
                tracing::warn!(
                    "failed to publish failure for action {}: {}",
                    job.action.id,
                    err
                );
            }
        }
    }

    ACTIVE_JOBS.fetch_sub(1, Ordering::Relaxed);
    timer.observe_duration();

    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();

    let redis_url = std::env::var("REDIS_URL")
        .unwrap_or_else(|_| "redis://localhost:6379".into());
    let cas_addr = std::env::var("CAS_ADDR")
        .unwrap_or_else(|_| "http://localhost:50051".into());

    let mut conn = connect_redis_with_retry(&redis_url, "main").await?;

    // ── Metrics server ────────────────────────────────────────────────────────
    let metrics_app = axum::Router::new()
        .route("/metrics", axum::routing::get(metrics_handler));
    let metrics_addr = "0.0.0.0:9090".parse::<std::net::SocketAddr>()?;
    tokio::spawn(async move {
        let listener = tokio::net::TcpListener::bind(metrics_addr).await.unwrap();
        axum::serve(listener, metrics_app).await.unwrap();
    });

    // ── Worker heartbeat ──────────────────────────────────────────────────────
    let worker_id = std::env::var("WORKER_ID")
        .unwrap_or_else(|_| uuid::Uuid::new_v4().to_string());
    let personal_queue = format!("queue:{}", worker_id);
    let heartbeat_key  = format!("worker:{}", worker_id);

    let mut heartbeat_conn = connect_redis_with_retry(&redis_url, "heartbeat").await?;
    let hb_key = heartbeat_key.clone();

    tokio::spawn(async move {
        loop {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs();

            let active = ACTIVE_JOBS.load(Ordering::Relaxed);

            redis::cmd("HSET")
                .arg(&hb_key)
                .arg("last_seen").arg(now)
                .arg("max_slots").arg(MAX_SLOTS)
                .arg("active").arg(active)
                .query_async::<_, ()>(&mut heartbeat_conn)
                .await.ok();

            redis::cmd("EXPIRE")
                .arg(&hb_key)
                .arg(15)
                .query_async::<_, ()>(&mut heartbeat_conn)
                .await.ok();

            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        }
    });

    tracing::info!("worker {} started, personal queue: {}", worker_id, personal_queue);

    let slot_limiter = Arc::new(Semaphore::new(MAX_SLOTS as usize));

    loop {
        let payload: Option<String> = redis::cmd("RPOPLPUSH")
            .arg(&personal_queue)
            .arg("processing_queue")
            .query_async(&mut conn)
            .await?;

        let payload = match payload {
            Some(p) => Some(p),
            None => redis::cmd("BRPOPLPUSH")
                .arg("work_queue")
                .arg("processing_queue")
                .arg(5)
                .query_async(&mut conn)
                .await?,
        };

        if let Some(payload) = payload {
            let permit = slot_limiter.clone().acquire_owned().await?;
            let redis_for_task = redis_url.clone();
            let cas_for_task = cas_addr.clone();

            tokio::spawn(async move {
                let _permit = permit;
                if let Err(e) = process_job(payload, redis_for_task, cas_for_task).await {
                    tracing::error!("job processing task failed: {}", e);
                }
            });
        }
    }
}