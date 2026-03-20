use crate::digest::FileDigest;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct BuildAction {
    pub id:         String,
    pub action_key: String,         // SHA-256 of sorted inputs + command
    pub command:    Vec<String>,
    pub inputs:     Vec<InputFile>, // always sorted by path
    pub env:        Vec<(String, String)>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct InputFile {
    pub path:   String,
    pub digest: FileDigest,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct OutputFile {
    pub path:   String,
    pub digest: FileDigest,
}