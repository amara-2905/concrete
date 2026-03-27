// crates/scheduler/src/grpc.rs
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};
use crate::buildfarm::scheduler_service_server::SchedulerService;
use crate::buildfarm::{BuildEvent, BuildRequest, BuildResponse, WatchRequest};
use crate::http::{AppState, BuildState};

pub struct SchedulerServiceImpl {
    pub state: AppState,
}

#[tonic::async_trait]
impl SchedulerService for SchedulerServiceImpl {
    type WatchBuildStream = ReceiverStream<Result<BuildEvent, Status>>;

    async fn submit_build(
        &self,
        req: Request<BuildRequest>,
    ) -> Result<Response<BuildResponse>, Status> {
        let req = req.into_inner();
        let build_id = uuid::Uuid::new_v4().to_string();
        self.state.builds.insert(build_id.clone(), BuildState::new());

        let http_req = crate::http::BuildRequest {
            sources:  req.sources,
            compiler: req.compiler,
            flags:    req.flags,
        };
        tokio::spawn(crate::http::run_build(build_id.clone(), http_req, self.state.clone()));

        Ok(Response::new(BuildResponse { build_id }))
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
                ));

                if let Some((status, total, completed, cache_hits)) = snapshot {
                    let done = status == "completed" || status == "failed";
                    let _ = tx.send(Ok(BuildEvent {
                        build_id:   build_id.clone(),
                        status,
                        total,
                        completed,
                        cache_hits,
                        stderr:     String::new(),
                    })).await;
                    if done { break; }
                }
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}