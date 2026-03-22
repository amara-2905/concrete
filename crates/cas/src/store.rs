use bytes::Bytes;
use object_store::{ObjectStore, path::Path};
use sha2::{Digest as _, Sha256};
use std::sync::Arc;

pub struct BlobStore {
    inner: Arc<dyn ObjectStore>,
}

impl BlobStore {
    pub fn local(dir: &str) -> anyhow::Result<Self> {
        let store = object_store::local::LocalFileSystem::new_with_prefix(dir)?;
        Ok(Self { inner: Arc::new(store) })
    }

    pub fn minio(url: &str, bucket: &str) -> anyhow::Result<Self> {
        let access_key = std::env::var("MINIO_ACCESS_KEY")
            .unwrap_or_else(|_| "minioadmin".to_string());
        let secret_key = std::env::var("MINIO_SECRET_KEY")
            .unwrap_or_else(|_| "minioadmin".to_string());
        let store = object_store::aws::AmazonS3Builder::new()
            .with_endpoint(url)
            .with_bucket_name(bucket)
            .with_allow_http(true)
            .with_access_key_id(access_key)
            .with_secret_access_key(secret_key)
            .with_region("us-east-1")
            .build()?;
        Ok(Self { inner: Arc::new(store) })
    }

    pub async fn put(&self, data: Bytes) -> anyhow::Result<String> {
        let hash = hex::encode(Sha256::digest(&data));
        let path = Path::from(hash.clone());
        self.inner.put(&path, data.into()).await?;
        Ok(hash)
    }

    pub async fn get(&self, hash: &str) -> anyhow::Result<Bytes> {
        let path = Path::from(hash);
        let result = self.inner.get(&path).await?;
        Ok(result.bytes().await?)
    }

    pub async fn exists(&self, hash: &str) -> bool {
        let path = Path::from(hash);
        self.inner.head(&path).await.is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn test_put_and_get() {
        let dir = tempdir().unwrap();
        let store = BlobStore::local(dir.path().to_str().unwrap()).unwrap();

        let data = bytes::Bytes::from("hello build farm");
        let hash = store.put(data.clone()).await.unwrap();

        let retrieved = store.get(&hash).await.unwrap();
        assert_eq!(data, retrieved);
    }

    #[tokio::test]
    async fn test_exists() {
        let dir = tempdir().unwrap();
        let store = BlobStore::local(dir.path().to_str().unwrap()).unwrap();

        let data = bytes::Bytes::from("test blob");
        let hash = store.put(data).await.unwrap();

        assert!(store.exists(&hash).await);
        assert!(!store.exists("doesnotexist").await);
    }

    #[tokio::test]
    async fn test_deduplication() {
        let dir = tempdir().unwrap();
        let store = BlobStore::local(dir.path().to_str().unwrap()).unwrap();

        let data = bytes::Bytes::from("same content");
        let hash1 = store.put(data.clone()).await.unwrap();
        let hash2 = store.put(data.clone()).await.unwrap();

        // Same content must always produce the same hash
        assert_eq!(hash1, hash2);

        // Only one file should exist on disk
        let count = std::fs::read_dir(dir.path()).unwrap().count();
        assert_eq!(count, 1);
    }

    #[tokio::test]
    async fn test_empty_blob() {
        let dir = tempdir().unwrap();
        let store = BlobStore::local(dir.path().to_str().unwrap()).unwrap();

        let data = bytes::Bytes::new();
        let hash = store.put(data.clone()).await.unwrap();

        // SHA-256 of empty content is well known
        assert_eq!(
            hash,
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );

        let retrieved = store.get(&hash).await.unwrap();
        assert_eq!(data, retrieved);
    }

    #[tokio::test]
    async fn test_different_blobs_different_hashes() {
        let dir = tempdir().unwrap();
        let store = BlobStore::local(dir.path().to_str().unwrap()).unwrap();

        let hash1 = store.put(bytes::Bytes::from("blob one")).await.unwrap();
        let hash2 = store.put(bytes::Bytes::from("blob two")).await.unwrap();

        assert_ne!(hash1, hash2);

        let count = std::fs::read_dir(dir.path()).unwrap().count();
        assert_eq!(count, 2);
    }
}