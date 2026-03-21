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

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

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

    let addr = std::env::var("CAS_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:50051".to_string())
        .parse()?;

    tracing::info!("CAS server listening on {}", addr);

    Server::builder()
        .add_service(CasServiceServer::new(service))
        .serve(addr)
        .await?;

    Ok(())
}