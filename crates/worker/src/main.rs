pub mod buildfarm {
    tonic::include_proto!("buildfarm");
}
use buildfarm::cas_service_client::CasServiceClient;

mod cas_client;
mod docker;
mod execute;
use execute::QueueJob;

use prometheus::{register_counter, register_gauge, register_histogram, Counter, Gauge, Histogram};
use lazy_static::lazy_static;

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

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();

    let redis = redis::Client::open(
        std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://localhost:6379".into()),
    )?;
    let mut conn = redis.get_multiplexed_async_connection().await?;

    let mut cas = CasServiceClient::connect(
        std::env::var("CAS_ADDR").unwrap_or_else(|_| "http://localhost:50051".into()),
    )
    .await?;

    // Spawn /metrics HTTP endpoint on port 9090
    let metrics_app = axum::Router::new()
        .route("/metrics", axum::routing::get(metrics_handler));
    let metrics_addr = "0.0.0.0:9090".parse::<std::net::SocketAddr>()?;
    tokio::spawn(async move {
        let listener = tokio::net::TcpListener::bind(metrics_addr).await.unwrap();
        axum::serve(listener, metrics_app).await.unwrap();
    });

    // ── Worker heartbeat ──────────────────────────────────────────────────
    // Reports this worker to Redis every 5s so the scheduler's
    // load balancer can find active workers (CO2)
    let worker_id = uuid::Uuid::new_v4().to_string();
    let heartbeat_redis = redis::Client::open(
        std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://localhost:6379".into())
    )?;
    let mut heartbeat_conn = heartbeat_redis
        .get_multiplexed_async_connection().await?;
    let heartbeat_key = format!("worker:{}", worker_id);

    tokio::spawn(async move {
        loop {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs();

            redis::cmd("HSET")
                .arg(&heartbeat_key)
                .arg("last_seen")
                .arg(now)
                .query_async::<_, ()>(&mut heartbeat_conn)
                .await.ok();

            redis::cmd("EXPIRE")
                .arg(&heartbeat_key)
                .arg(15)
                .query_async::<_, ()>(&mut heartbeat_conn)
                .await.ok();

            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        }
    });
    // ─────────────────────────────────────────────────────────────────────

    tracing::info!("worker started, waiting for jobs...");

    loop {
        let result: Option<String> = redis::cmd("BRPOPLPUSH")
            .arg("work_queue")
            .arg("processing_queue")
            .arg(5)
            .query_async(&mut conn)
            .await?;

        if let Some(payload) = result {
            let job: QueueJob = serde_json::from_str(&payload)?;
            tracing::info!("received job id={} key={}", job.action.id, job.action_key);

            let timer = BUILD_DURATION.start_timer();

            match execute::execute(&job.action, &job.action_key, &mut cas, &mut conn).await {
                Ok(_) => {
                    redis::cmd("LREM")
                        .arg("processing_queue")
                        .arg(1)
                        .arg(&payload)
                        .query_async::<_, ()>(&mut conn)
                        .await?;
                    tracing::info!("action {} completed successfully", job.action.id);
                }
                Err(e) => {
                    tracing::error!("action {} failed: {}", job.action.id, e);
                }
            }

            timer.observe_duration();
        }
    }
}