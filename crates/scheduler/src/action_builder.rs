use sha2::{Digest as _, Sha256};
use std::path::{Path, PathBuf};
use common::action::{BuildAction, InputFile};
use common::digest::FileDigest;
use crate::buildfarm::cas_service_client::CasServiceClient;
use crate::buildfarm::{Digest, UploadChunk};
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

        let mut cas = CasServiceClient::connect(self.cas_addr.clone()).await?;

        let mut all_files: Vec<PathBuf> = std::iter::once(source.clone())
            .chain(headers.iter().cloned())
            .collect();
        all_files.sort();

        let mut inputs: Vec<InputFile> = Vec::new();
        for path in &all_files {
            let data = tokio::fs::read(path).await?;
            let digest = FileDigest::of(&data);
            self.upload_to_cas(&mut cas, &data, &digest.hash).await?;

            let rel = path.strip_prefix(tmp_root)
                .unwrap_or(path)
                .to_string_lossy()
                .replace('\\', "/");

            inputs.push(InputFile { path: rel, digest });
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

    async fn upload_to_cas(
        &self,
        client: &mut CasServiceClient<tonic::transport::Channel>,
        data: &[u8],
        hash: &str,
    ) -> anyhow::Result<()> {
        let exists = client.exists(Digest {
            hash: hash.to_string(),
            size: data.len() as u64,
        }).await?.into_inner().exists;

        if exists {
            tracing::debug!("blob already in CAS hash={}", hash);
            return Ok(());
        }

        let chunks: Vec<UploadChunk> = data
            .chunks(65536)
            .map(|c| UploadChunk { data: c.to_vec() })
            .collect();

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