use prometheus::{register_counter, Counter};
use lazy_static::lazy_static;

const JOB_TIMEOUT_SECS: u64 = 300;

lazy_static! {
    static ref JOBS_RECOVERED: Counter =
        register_counter!("watchdog_recoveries_total", "Stale jobs re-queued by watchdog")
            .unwrap();
}

pub async fn run_watchdog(mut conn: redis::aio::MultiplexedConnection) {
    lazy_static::initialize(&JOBS_RECOVERED);
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
        tracing::info!("watchdog: scanning processing_queue for stale jobs");

        let jobs: Vec<String> = redis::cmd("LRANGE")
            .arg("processing_queue")
            .arg(0)
            .arg(-1)
            .query_async(&mut conn)
            .await
            .unwrap_or_default();

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();

        for payload in jobs {
            let action = match serde_json::from_str::<serde_json::Value>(&payload) {
                Ok(v) => v,
                Err(_) => continue,
            };
            let action_id = match action["action"]["id"].as_str() {
                Some(id) => id.to_string(),
                None => continue,
            };
            let queue = action["queue"].as_str().unwrap_or("compile_queue").to_string();

            let started: Option<u64> = redis::cmd("HGET")
                .arg("job_timestamps")
                .arg(&action_id)
                .query_async(&mut conn)
                .await
                .unwrap_or(None);

            let is_stale = match started {
                Some(ts) => now.saturating_sub(ts) > JOB_TIMEOUT_SECS,
                None => true,
            };

            if is_stale {
                let removed: i64 = redis::cmd("LREM")
                    .arg("processing_queue")
                    .arg(1)
                    .arg(&payload)
                    .query_async(&mut conn)
                    .await
                    .unwrap_or(0);

                if removed > 0 {
                    redis::cmd("HDEL")
                        .arg("job_timestamps")
                        .arg(&action_id)
                        .query_async::<_, ()>(&mut conn)
                        .await.ok();

                    redis::cmd("RPUSH")
                        .arg(&queue)
                        .arg(&payload)
                        .query_async::<_, ()>(&mut conn)
                        .await.ok();

                    // Increment Prometheus counter — powers the Grafana recovery panel
                    JOBS_RECOVERED.inc();

                    tracing::warn!(
                        "watchdog: re-queued stale job action_id={} queue={} (>{}s)",
                        action_id,
                        queue,
                        JOB_TIMEOUT_SECS
                    );
                }
            }
        }
    }
}