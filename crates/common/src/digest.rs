use sha2::{Digest as _, Sha256};

#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct FileDigest {
    pub hash: String, // hex-encoded SHA-256
    pub size: u64,
}

impl FileDigest {
    pub fn of(data: &[u8]) -> Self {
        Self {
            hash: hex::encode(Sha256::digest(data)),
            size: data.len() as u64,
        }
    }

    pub async fn of_path(path: &std::path::Path) -> anyhow::Result<Self> {
        let data = tokio::fs::read(path).await?;
        Ok(Self::of(&data))
    }
}