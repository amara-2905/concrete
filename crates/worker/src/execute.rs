use serde::Deserialize;
use walkdir::WalkDir;
use tonic::transport::Channel;
use common::action::{BuildAction, OutputFile};
use common::digest::FileDigest;
use crate::buildfarm::cas_service_client::CasServiceClient;
use crate::buildfarm::{Compression, UploadChunk};
use crate::cas_client::fetch_inputs;
use crate::docker::run_action;

// The scheduler pushes this struct as JSON onto the work queue
#[derive(Deserialize)]
pub struct QueueJob {
    pub action:     BuildAction,
    pub action_key: String,
    pub queue:      String,
}

async fn upload_streaming(
    cas: &mut CasServiceClient<Channel>,
    data: Vec<u8>,
) -> anyhow::Result<FileDigest> {
    let mut chunks: Vec<UploadChunk> = Vec::new();
    for c in data.chunks(65536) {
        let encoded = zstd::stream::encode_all(std::io::Cursor::new(c), 1)?;
        chunks.push(UploadChunk {
            data: encoded,
            compression: Compression::Zstd as i32,
            original_size: c.len() as u64,
        });
    }
    let digest = cas.upload(tokio_stream::iter(chunks)).await?.into_inner();
    Ok(FileDigest { hash: digest.hash, size: digest.size })
}

pub async fn execute(
    action:     &BuildAction,
    action_key: &str,
    payload:    &str,
    cas:        &mut CasServiceClient<Channel>,
    redis_conn: &mut redis::aio::MultiplexedConnection,
) -> anyhow::Result<()> {
    let sandbox    = std::env::temp_dir().join(format!("sandbox-{}",  &action.id));
    let output_dir = std::env::temp_dir().join(format!("outputs-{}", &action.id));
    tokio::fs::create_dir_all(&sandbox).await?;
    tokio::fs::create_dir_all(&output_dir).await?;

    // 1. Fetch inputs from CAS into sandbox
    fetch_inputs(cas, action, &sandbox).await?;

    // 2. Run compiler inside Docker
    let result = run_action(action, &sandbox, &output_dir).await?;
    if result.exit_code != 0 {
        // Remove from processing_queue before notifying scheduler
        redis::cmd("LREM")
            .arg("processing_queue")
            .arg(1)
            .arg(payload)
            .query_async::<_, ()>(redis_conn).await?;
        redis::cmd("HDEL")
            .arg("job_timestamps")
            .arg(&action.id)
            .query_async::<_, ()>(redis_conn).await?;
        redis::cmd("PUBLISH")
            .arg(format!("done:{}", action.id))
            .arg(format!("error:{}", result.logs))
            .query_async::<_, ()>(redis_conn).await?;
        anyhow::bail!("compile failed (exit {}): {}", result.exit_code, result.logs);
    }

    // 3. Upload every output file to CAS
    let mut outputs: Vec<OutputFile> = Vec::new();
    for entry in WalkDir::new(&output_dir).into_iter().flatten() {
        if !entry.file_type().is_file() { continue; }
        let data   = tokio::fs::read(entry.path()).await?;
        let digest = upload_streaming(cas, data).await?;
        let rel_path = entry.path()
            .strip_prefix(&output_dir)
            .unwrap_or(entry.path())
            .to_string_lossy()
            .replace('\\', "/");
        outputs.push(OutputFile {
            path: rel_path,
            digest,
        });
    }

    // 4. Write action cache: action_key → JSON(outputs), 7-day TTL
    redis::cmd("SET")
        .arg(action_key)
        .arg(serde_json::to_string(&outputs)?)
        .arg("EX").arg(604800)
        .query_async::<_, ()>(redis_conn).await?;

    // 5. Remove from processing_queue BEFORE publishing
    //    Prevents watchdog from re-queuing while scheduler is being notified
    redis::cmd("LREM")
        .arg("processing_queue")
        .arg(1)
        .arg(payload)
        .query_async::<_, ()>(redis_conn).await?;
    redis::cmd("HDEL")
        .arg("job_timestamps")
        .arg(&action.id)
        .query_async::<_, ()>(redis_conn).await?;

    // 6. Notify scheduler this action is done
    redis::cmd("PUBLISH")
        .arg(format!("done:{}", action.id))
        .arg("ok")
        .query_async::<_, ()>(redis_conn).await?;

    // Cleanup temp dirs
    tokio::fs::remove_dir_all(&sandbox).await.ok();
    tokio::fs::remove_dir_all(&output_dir).await.ok();

    tracing::info!("action {} complete, {} outputs uploaded", action.id, outputs.len());
    Ok(())
}