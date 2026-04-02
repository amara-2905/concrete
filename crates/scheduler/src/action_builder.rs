use sha2::{Digest as _, Sha256};
use std::path::PathBuf;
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
    ) -> anyhow::Result<BuildAction> {
        // Connect once — reuse for all uploads
        let mut cas = CasServiceClient::connect(self.cas_addr.clone()).await?;

        // Collect all input files — source + headers, sorted for determinism
        let mut all_files: Vec<PathBuf> = std::iter::once(source.clone())
            .chain(headers.iter().cloned())
            .collect();
        all_files.sort();

        let mut inputs: Vec<InputFile> = Vec::new();
        for path in &all_files {
            let data = tokio::fs::read(path).await?;
            let digest = FileDigest::of(&data);

            self.upload_to_cas(&mut cas, &data, &digest.hash).await?;

            inputs.push(InputFile {
                path: path.to_string_lossy().into_owned(),
                digest,
            });
        }

        let action_key = compute_action_key(&inputs, compiler, flags);

        Ok(BuildAction {
            id: uuid::Uuid::new_v4().to_string(),
            action_key,
            command: std::iter::once(compiler.to_string())
                .chain(flags.iter().cloned())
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

    hex::encode(hasher.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::digest::FileDigest;

    fn make_input(path: &str, content: &str) -> InputFile {
        InputFile {
            path: path.to_string(),
            digest: FileDigest::of(content.as_bytes()),
        }
    }

    #[test]
    fn test_same_inputs_same_key() {
        let inputs = vec![
            make_input("foo.cpp", "int main() {}"),
            make_input("bar.h", "#pragma once"),
        ];
        let key1 = compute_action_key(&inputs, "clang++", &["-O2".to_string()]);
        let key2 = compute_action_key(&inputs, "clang++", &["-O2".to_string()]);
        assert_eq!(key1, key2);
    }

    #[test]
    fn test_different_content_different_key() {
        let inputs1 = vec![make_input("foo.cpp", "int main() {}")];
        let inputs2 = vec![make_input("foo.cpp", "int main() { return 1; }")];
        let key1 = compute_action_key(&inputs1, "clang++", &[]);
        let key2 = compute_action_key(&inputs2, "clang++", &[]);
        assert_ne!(key1, key2);
    }

    #[test]
    fn test_different_flags_different_key() {
        let inputs = vec![make_input("foo.cpp", "int main() {}")];
        let key1 = compute_action_key(&inputs, "clang++", &["-O0".to_string()]);
        let key2 = compute_action_key(&inputs, "clang++", &["-O2".to_string()]);
        assert_ne!(key1, key2);
    }

    #[test]
    fn test_different_compiler_different_key() {
        let inputs = vec![make_input("foo.cpp", "int main() {}")];
        let key1 = compute_action_key(&inputs, "clang++", &[]);
        let key2 = compute_action_key(&inputs, "g++", &[]);
        assert_ne!(key1, key2);
    }

    #[test]
    fn test_key_is_hex_string() {
        let inputs = vec![make_input("foo.cpp", "int main() {}")];
        let key = compute_action_key(&inputs, "clang++", &[]);
        assert_eq!(key.len(), 64);
        assert!(key.chars().all(|c| c.is_ascii_hexdigit()));
    }
}