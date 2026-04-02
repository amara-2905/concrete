mod store;
mod service;

pub mod buildfarm {
    tonic::include_proto!("buildfarm");
}

use buildfarm::cas_service_server::CasServiceServer;
use service::CasServiceImpl;
use store::BlobStore;
use tonic::transport::Server;
use tracing_subscriber::EnvFilter;
use lazy_static::lazy_static;
use prometheus::{register_counter, register_gauge, Counter, Gauge};

// ── CAS Metrics ───────────────────────────────────────────────────────────────

lazy_static! {
    pub static ref CAS_BLOBS_UPLOADED: Counter =
        register_counter!("cas_blobs_uploaded_total", "Total blobs uploaded to CAS").unwrap();
    pub static ref CAS_BLOBS_DOWNLOADED: Counter =
        register_counter!("cas_blobs_downloaded_total", "Total blobs downloaded from CAS").unwrap();
    pub static ref CAS_BYTES_STORED: Gauge =
        register_gauge!("cas_storage_bytes", "Approximate bytes currently stored in CAS").unwrap();
    pub static ref CAS_UPLOAD_ERRORS: Counter =
        register_counter!("cas_upload_errors_total", "Failed blob uploads").unwrap();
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
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    // Force metric registration before first scrape
    lazy_static::initialize(&CAS_BLOBS_UPLOADED);
    lazy_static::initialize(&CAS_BLOBS_DOWNLOADED);
    lazy_static::initialize(&CAS_BYTES_STORED);
    lazy_static::initialize(&CAS_UPLOAD_ERRORS);

    let store = match std::env::var("MINIO_URL") {
        Ok(url) => {
            let bucket = std::env::var("MINIO_BUCKET")
                .unwrap_or_else(|_| "cas-blobs".to_string());
            tracing::info!("using MinIO backend url={} bucket={}", url, bucket);
            BlobStore::minio(&url, &bucket)?
        }
        Err(_) => {
            let dir = std::env::var("CAS_DATA_DIR")
                .unwrap_or_else(|_| "./cas-data".to_string());
            std::fs::create_dir_all(&dir)?;
            tracing::info!("using local disk backend dir={}", dir);
            BlobStore::local(&dir)?
        }
    };

    let service = CasServiceImpl { store };

    // ── Metrics server on :9090 ───────────────────────────────────────────────
    let metrics_app = axum::Router::new()
        .route("/metrics", axum::routing::get(metrics_handler));
    let metrics_listener = tokio::net::TcpListener::bind("0.0.0.0:9090").await?;
    tracing::info!("CAS metrics listening on 0.0.0.0:9090");
    tokio::spawn(async move {
        axum::serve(metrics_listener, metrics_app).await.unwrap();
    });

    // ── gRPC server on :50051 ─────────────────────────────────────────────────
    let addr = std::env::var("CAS_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:50051".to_string())
        .parse()?;

    tracing::info!("CAS gRPC listening on {}", addr);

    Server::builder()
        .add_service(CasServiceServer::new(service))
        .serve(addr)
        .await?;

    Ok(())
}