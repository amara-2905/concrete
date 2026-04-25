// crates/scheduler/src/grpc.rs
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};
use crate::buildfarm::scheduler_service_server::SchedulerService;
use crate::buildfarm::{BuildEvent, BuildRequest, BuildResponse, WatchRequest};
use crate::http::AppState;

pub struct SchedulerServiceImpl {
    pub state: AppState,
}

#[tonic::async_trait]
impl SchedulerService for SchedulerServiceImpl {
    type WatchBuildStream = ReceiverStream<Result<BuildEvent, Status>>;

    /// gRPC submit path — not used by the CLI (which submits over HTTP),
    /// but kept so the proto service contract is fully implemented.
    async fn submit_build(
        &self,
        _req: Request<BuildRequest>,
    ) -> Result<Response<BuildResponse>, Status> {
        Err(Status::unimplemented(
            "use the HTTP endpoint POST /builds to submit a build"
        ))
    }

    async fn watch_build(
        &self,
        req: Request<WatchRequest>,
    ) -> Result<Response<Self::WatchBuildStream>, Status> {
        let build_id = req.into_inner().build_id;
        let (tx, rx) = tokio::sync::mpsc::channel(32);
        let builds = self.state.builds.clone();

        tokio::spawn(async move {
            loop {
                let snapshot = builds.get(&build_id).map(|s| (
                    s.status.clone(),
                    s.total,
                    s.completed,
                    s.cache_hits,
                    s.stderr.clone().unwrap_or_default(),
                ));

                if let Some((status, total, completed, cache_hits, stderr)) = snapshot {
                    let done = status == "completed" || status == "failed";
                    let _ = tx.send(Ok(BuildEvent {
                        build_id:   build_id.clone(),
                        status,
                        total,
                        completed,
                        cache_hits,
                        stderr,
                    })).await;
                    if done { break; }
                }
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}