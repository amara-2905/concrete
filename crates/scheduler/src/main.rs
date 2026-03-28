mod scanner;
mod action_builder;
mod dag;
mod http;
mod grpc;

pub mod buildfarm {
    tonic::include_proto!("buildfarm");
}

use buildfarm::scheduler_service_server::SchedulerServiceServer;
use grpc::SchedulerServiceImpl;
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
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let redis_url = std::env::var("REDIS_URL")
        .unwrap_or_else(|_| "redis://localhost:6379".into());
    let cas_addr = std::env::var("CAS_ADDR")
        .unwrap_or_else(|_| "http://localhost:50051".into());

    let app_state = http::AppState::new(redis_url.clone(), cas_addr);

    // ── Watchdog task ─────────────────────────────────────────────────────────
    // Scans processing_queue every 60s and re-queues any stale jobs
    // whose worker died before completing them (CO3 — fault recovery)
    let watchdog_redis = redis::Client::open(redis_url.clone())?;
    let mut watchdog_conn = watchdog_redis
        .get_multiplexed_async_connection().await?;

    tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            tracing::info!("watchdog: scanning processing_queue for stale jobs");

            let jobs: Vec<String> = redis::cmd("LRANGE")
                .arg("processing_queue")
                .arg(0)
                .arg(-1)
                .query_async(&mut watchdog_conn)
                .await
                .unwrap_or_default();

            for payload in jobs {
                let removed: i64 = redis::cmd("LREM")
                    .arg("processing_queue")
                    .arg(1)
                    .arg(&payload)
                    .query_async(&mut watchdog_conn)
                    .await
                    .unwrap_or(0);

                if removed > 0 {
                    redis::cmd("RPUSH")
                        .arg("work_queue")
                        .arg(&payload)
                        .query_async::<_, ()>(&mut watchdog_conn)
                        .await.ok();
                    tracing::warn!("watchdog: re-queued stale job");
                }
            }
        }
    });
    // ─────────────────────────────────────────────────────────────────────────

    // HTTP server (axum) — CLI submits builds here
    let app = axum::Router::new()
        .route("/builds", axum::routing::post(http::submit_build))
        .route("/metrics", axum::routing::get(metrics_handler))
        .with_state(app_state.clone());
    let http_addr = "0.0.0.0:3000".parse::<std::net::SocketAddr>()?;
    tracing::info!("scheduler HTTP API listening on {}", http_addr);
    let listener = tokio::net::TcpListener::bind(http_addr).await?;

    // gRPC server (tonic) — CLI watches build progress here
    let grpc_addr = "0.0.0.0:50052".parse::<std::net::SocketAddr>()?;
    tracing::info!("scheduler gRPC listening on {}", grpc_addr);
    let scheduler_svc = SchedulerServiceServer::new(
        SchedulerServiceImpl { state: app_state.clone() }
    );

    tokio::select! {
        r = axum::serve(listener, app) => r?,
        r = tonic::transport::Server::builder()
                .add_service(scheduler_svc)
                .serve(grpc_addr) => r?,
    }

    Ok(())
}