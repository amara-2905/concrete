use bytes::BytesMut;
use tokio_stream::StreamExt;
use tonic::{Request, Response, Status, Streaming};
use tokio_stream::wrappers::ReceiverStream;

use crate::store::BlobStore;
use crate::buildfarm::{
    cas_service_server::CasService,
    Digest, DownloadChunk, ExistsResponse, UploadChunk,
};
use crate::{CAS_BLOBS_UPLOADED, CAS_BLOBS_DOWNLOADED, CAS_BYTES_STORED, CAS_UPLOAD_ERRORS};

pub struct CasServiceImpl {
    pub store: BlobStore,
}

#[tonic::async_trait]
impl CasService for CasServiceImpl {

    async fn upload(
        &self,
        request: Request<Streaming<UploadChunk>>,
    ) -> Result<Response<Digest>, Status> {
        let mut stream = request.into_inner();
        let mut buf = BytesMut::new();

        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|e| Status::internal(e.to_string()))?;
            buf.extend_from_slice(&chunk.data);
        }

        let data = buf.freeze();
        let size = data.len() as u64;

        let hash = self.store.put(data).await
            .map_err(|e| {
                CAS_UPLOAD_ERRORS.inc();                    // ← upload failed
                Status::internal(e.to_string())
            })?;

        CAS_BLOBS_UPLOADED.inc();                           // ← blob stored
        CAS_BYTES_STORED.add(size as f64);                  // ← track storage used

        tracing::info!("uploaded blob hash={} size={}", hash, size);

        Ok(Response::new(Digest { hash, size }))
    }

    type DownloadStream = ReceiverStream<Result<DownloadChunk, Status>>;

    async fn download(
        &self,
        request: Request<Digest>,
    ) -> Result<Response<Self::DownloadStream>, Status> {
        let hash = request.into_inner().hash;

        let data = self.store.get(&hash).await
            .map_err(|_| Status::not_found(format!("blob not found: {}", hash)))?;

        tracing::info!("downloading blob hash={} size={}", hash, data.len());

        CAS_BLOBS_DOWNLOADED.inc();                         // ← blob served

        let (tx, rx) = tokio::sync::mpsc::channel(32);

        tokio::spawn(async move {
            for chunk in data.chunks(65536) {
                if tx.send(Ok(DownloadChunk { data: chunk.to_vec() }))
                      .await
                      .is_err()
                {
                    break;
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn exists(
        &self,
        request: Request<Digest>,
    ) -> Result<Response<ExistsResponse>, Status> {
        let hash = request.into_inner().hash;
        let exists = self.store.exists(&hash).await;

        tracing::info!("exists check hash={} result={}", hash, exists);

        Ok(Response::new(ExistsResponse { exists }))
    }
}