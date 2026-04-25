// crates/worker/src/cas_client.rs
use std::path::Path;
use tokio::io::AsyncWriteExt;
use tokio_stream::StreamExt;
use tonic::transport::Channel;
use common::action::BuildAction;
use crate::buildfarm::cas_service_client::CasServiceClient;
use crate::buildfarm::{Compression, Digest};

pub async fn fetch_inputs(
    cas: &mut CasServiceClient<Channel>,
    action: &BuildAction,
    sandbox: &Path,
) -> anyhow::Result<()> {
    for input in &action.inputs {
        let dest = sandbox.join(&input.path);
        tokio::fs::create_dir_all(dest.parent().unwrap()).await?;

        let mut stream = cas.download(Digest {
            hash: input.digest.hash.clone(),
            size: input.digest.size,
            compression: Compression::Zstd as i32,
        }).await?.into_inner();

        let mut file = tokio::fs::File::create(&dest).await?;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            let compression = Compression::try_from(chunk.compression)
                .unwrap_or(Compression::Identity);
            match compression {
                Compression::Identity => file.write_all(&chunk.data).await?,
                Compression::Zstd => {
                    let decoded = zstd::stream::decode_all(std::io::Cursor::new(chunk.data))?;
                    file.write_all(&decoded).await?;
                }
            }
        }
    }
    Ok(())
}