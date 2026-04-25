use bytes::BytesMut;
use tokio_stream::StreamExt;
use tonic::{Request, Response, Status, Streaming};
use tokio_stream::wrappers::ReceiverStream;

use crate::store::BlobStore;
use crate::buildfarm::{
    cas_service_server::CasService,
    Compression, Digest, DownloadChunk, ExistsResponse, UploadChunk,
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
            let compression = Compression::try_from(chunk.compression)
                .unwrap_or(Compression::Identity);
            let bytes = match compression {
                Compression::Identity => chunk.data,
                Compression::Zstd => zstd::stream::decode_all(std::io::Cursor::new(chunk.data))
                    .map_err(|e| Status::invalid_argument(format!("invalid zstd upload chunk: {}", e)))?,
            };
            buf.extend_from_slice(&bytes);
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

        Ok(Response::new(Digest {
            hash,
            size,
            compression: Compression::Identity as i32,
        }))
    }

    type DownloadStream = ReceiverStream<Result<DownloadChunk, Status>>;

    async fn download(
        &self,
        request: Request<Digest>,
    ) -> Result<Response<Self::DownloadStream>, Status> {
        let request = request.into_inner();
        let hash = request.hash;
        let preferred = Compression::try_from(request.compression)
            .unwrap_or(Compression::Identity);

        let data = self.store.get(&hash).await
            .map_err(|_| Status::not_found(format!("blob not found: {}", hash)))?;

        tracing::info!("downloading blob hash={} size={}", hash, data.len());

        CAS_BLOBS_DOWNLOADED.inc();                         // ← blob served

        let (tx, rx) = tokio::sync::mpsc::channel(32);

        tokio::spawn(async move {
            for chunk in data.chunks(65536) {
                let (payload, compression, original_size) = match preferred {
                    Compression::Zstd => {
                        match zstd::stream::encode_all(std::io::Cursor::new(chunk), 1) {
                            Ok(encoded) => (encoded, Compression::Zstd as i32, chunk.len() as u64),
                            Err(_) => (chunk.to_vec(), Compression::Identity as i32, chunk.len() as u64),
                        }
                    }
                    Compression::Identity => (
                        chunk.to_vec(),
                        Compression::Identity as i32,
                        chunk.len() as u64,
                    ),
                };
                if tx.send(Ok(DownloadChunk {
                    data: payload,
                    compression,
                    original_size,
                }))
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