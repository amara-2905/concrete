mod dag;
mod http;
mod grpc;
mod scanner;
mod action_builder;
mod watchdog;

pub mod buildfarm {
    tonic::include_proto!("buildfarm");
}

use buildfarm::scheduler_service_server::SchedulerServiceServer;
use grpc::SchedulerServiceImpl;
use crate::http::{CACHE_HITS, CACHE_MISSES, BUILD_DURATION, QUEUE_DEPTH};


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
    lazy_static::initialize(&CACHE_HITS);
    lazy_static::initialize(&CACHE_MISSES);
    lazy_static::initialize(&BUILD_DURATION);
    lazy_static::initialize(&QUEUE_DEPTH);

    let redis_url = std::env::var("REDIS_URL")
        .unwrap_or_else(|_| "redis://localhost:6379".into());
    let cas_addr = std::env::var("CAS_ADDR")
        .unwrap_or_else(|_| "http://localhost:50051".into());

    let app_state = http::AppState::new(redis_url.clone(), cas_addr);

    // ── Watchdog task ─────────────────────────────────────────────────────────
    let watchdog_redis = redis::Client::open(redis_url.clone())?;
    let watchdog_conn = {
        let mut conn = None;
        for i in 1..=10 {
            match watchdog_redis.get_multiplexed_async_connection().await {
                Ok(c) => { conn = Some(c); break; }
                Err(e) => {
                    tracing::warn!("redis connect attempt {}/10 failed: {}", i, e);
                    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                }
            }
        }
        conn.ok_or_else(|| anyhow::anyhow!("failed to connect to redis after 10 attempts"))?
    };
    tokio::spawn(watchdog::run_watchdog(watchdog_conn));

    // ── Metrics server on :9090 (scraped by Prometheus) ───────────────────────
    let metrics_app = axum::Router::new()
        .route("/metrics", axum::routing::get(metrics_handler));
    let metrics_listener = tokio::net::TcpListener::bind("0.0.0.0:9090").await?;
    tracing::info!("scheduler metrics listening on 0.0.0.0:9090");
    tokio::spawn(async move {
        axum::serve(metrics_listener, metrics_app).await.unwrap();
    });

    // ── HTTP server on :3000 (CLI-facing) ─────────────────────────────────────
    let app = axum::Router::new()
        .route("/builds", axum::routing::post(http::submit_build))
        .route("/builds/:build_id", axum::routing::get(http::get_build))
        .route(
            "/builds/:build_id/artifacts/:artifact_name",
            axum::routing::get(http::download_artifact),
        )
        .with_state(app_state.clone());
    let http_addr = "0.0.0.0:3000".parse::<std::net::SocketAddr>()?;
    tracing::info!("scheduler HTTP API listening on {}", http_addr);
    let listener = tokio::net::TcpListener::bind(http_addr).await?;

    // ── gRPC server on :50052 ─────────────────────────────────────────────────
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