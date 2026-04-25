use sha2::{Digest as _, Sha256};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use common::action::{BuildAction, InputFile};
use common::digest::FileDigest;
use crate::buildfarm::cas_service_client::CasServiceClient;
use crate::buildfarm::{Compression, Digest, UploadChunk};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_stream::iter;

pub struct ActionBuilder {
    pub cas_addr: String,
}

impl ActionBuilder {
    pub fn new(cas_addr: String) -> Self {
        Self { cas_addr }
    }

    pub async fn build(
        &self,
        source: &PathBuf,
        headers: &std::collections::HashSet<PathBuf>,
        compiler: &str,
        flags: &[String],
        tmp_root: &Path,   // ← new: the temp dir root to strip from paths
    ) -> anyhow::Result<BuildAction> {
        let mut all_files: Vec<PathBuf> = std::iter::once(source.clone())
            .chain(headers.iter().cloned())
            .collect();
        all_files.sort();

        let mut inputs: Vec<InputFile> = Vec::new();
        let mut upload_jobs: Vec<(String, Vec<u8>)> = Vec::new();
        for path in &all_files {
            let data = tokio::fs::read(path).await?;
            let digest = FileDigest::of(&data);
            upload_jobs.push((digest.hash.clone(), data));

            let rel = path.strip_prefix(tmp_root)
                .unwrap_or(path)
                .to_string_lossy()
                .replace('\\', "/");

            inputs.push(InputFile { path: rel, digest });
        }

        // Upload all CAS blobs concurrently with a bounded in-flight limit.
        let max_parallel_uploads = 8usize;
        let semaphore = Arc::new(Semaphore::new(max_parallel_uploads));
        let mut tasks = JoinSet::new();
        for (hash, data) in upload_jobs {
            let cas_addr = self.cas_addr.clone();
            let semaphore = Arc::clone(&semaphore);
            tasks.spawn(async move {
                let _permit = semaphore.acquire_owned().await?;
                Self::upload_blob(cas_addr, data, hash).await
            });
        }

        while let Some(task_result) = tasks.join_next().await {
            let upload_result = task_result
                .map_err(|e| anyhow::anyhow!("CAS upload task failed: {e}"))?;
            upload_result?;
        }

        let source_rel = source
            .strip_prefix(tmp_root)
            .unwrap_or(source)
            .to_string_lossy()
            .replace('\\', "/");

        let mut out_rel_path = PathBuf::from(&source_rel);
        out_rel_path.set_extension("o");
        let out_rel = out_rel_path.to_string_lossy().replace('\\', "/");
        // Flatten nested paths so all outputs land under /outputs without mkdir -p.
        let out_flat = out_rel.replace('/', "__");

        let action_key = compute_action_key(&inputs, compiler, flags, &source_rel);

        Ok(BuildAction {
            id: uuid::Uuid::new_v4().to_string(),
            action_key,
            command: std::iter::once(compiler.to_string())
                .chain(flags.iter().cloned())
                .chain([
                    "-c".to_string(),
                    source_rel,
                    "-o".to_string(),
                    format!("/outputs/{}", out_flat),
                ])
                .collect(),
            inputs,
            env: vec![
                ("SOURCE_DATE_EPOCH".to_string(), "0".to_string()),
            ],
        })
    }

    async fn upload_blob(cas_addr: String, data: Vec<u8>, hash: String) -> anyhow::Result<()> {
        let mut client = CasServiceClient::connect(cas_addr).await?;
        Self::upload_to_cas(&mut client, &data, &hash).await
    }

    async fn upload_to_cas(
        client: &mut CasServiceClient<tonic::transport::Channel>,
        data: &[u8],
        hash: &str,
    ) -> anyhow::Result<()> {
        let exists = client.exists(Digest {
            hash: hash.to_string(),
            size: data.len() as u64,
            compression: Compression::Identity as i32,
        }).await?.into_inner().exists;

        if exists {
            tracing::debug!("blob already in CAS hash={}", hash);
            return Ok(());
        }

        let mut chunks: Vec<UploadChunk> = Vec::new();
        for c in data.chunks(65536) {
            let encoded = zstd::stream::encode_all(std::io::Cursor::new(c), 1)?;
            chunks.push(UploadChunk {
                data: encoded,
                compression: Compression::Zstd as i32,
                original_size: c.len() as u64,
            });
        }

        client.upload(iter(chunks)).await?;
        tracing::debug!("uploaded blob to CAS hash={}", hash);
        Ok(())
    }
}

pub fn compute_action_key(
    inputs: &[InputFile],
    compiler: &str,
    flags: &[String],
    src:      &str,
) -> String {
    let mut hasher = Sha256::new();
    for input in inputs {
        hasher.update(input.path.as_bytes());
        hasher.update(input.digest.hash.as_bytes());
    }
    hasher.update(compiler.as_bytes());
    for flag in flags {
        hasher.update(flag.as_bytes());
    }
    hasher.update(src.as_bytes());
    hex::encode(hasher.finalize())
}