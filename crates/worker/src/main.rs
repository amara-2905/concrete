pub mod buildfarm {
    tonic::include_proto!("buildfarm");
}
use buildfarm::cas_service_client::CasServiceClient;

mod cas_client;
mod docker;
mod execute;
use execute::QueueJob;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();

    let redis = redis::Client::open(
        std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://localhost:6379".into()),
    )?;
    let mut conn = redis.get_multiplexed_async_connection().await?;

    let mut cas = CasServiceClient::connect(
        std::env::var("CAS_ADDR").unwrap_or_else(|_| "http://localhost:50051".into()),
    )
    .await?;

    tracing::info!("worker started, waiting for jobs...");

    loop {
        let result: Option<(String, String)> = redis::cmd("BLPOP")
            .arg("work_queue")
            .arg(5)
            .query_async(&mut conn)
            .await?;

        if let Some((_, payload)) = result {
            let job: QueueJob = serde_json::from_str(&payload)?;
            tracing::info!("received job id={} key={}", job.action.id, job.action_key);
            if let Err(e) = execute::execute(&job.action, &job.action_key, &mut cas, &mut conn).await {
                tracing::error!("action {} failed: {}", job.action.id, e);
            }
        }
    }
}