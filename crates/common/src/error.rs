#[derive(thiserror::Error, Debug)]
pub enum BuildError {
    #[error("blob not found: {0}")]
    BlobNotFound(String),

    #[error("action cache miss: {0}")]
    CacheMiss(String),

    #[error("worker failed: {0}")]
    WorkerFailed(String),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("grpc error: {0}")]
    Grpc(#[from] tonic::Status),
}