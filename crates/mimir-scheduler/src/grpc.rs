//! Tonic gRPC service implementations for the query scheduler.
//!
//! Ported from the generated service bindings for
//! github.com/grafana/mimir/pkg/scheduler/schedulerpb/scheduler.proto

#[path = "grpc_inbound.rs"]
mod inbound;
pub use inbound::SchedulerServer;

use std::sync::Arc;

use async_trait::async_trait;
use mimir_config::ServerConfig;
use mimir_proto::schedulerpb::scheduler_for_frontend_server::{
    SchedulerForFrontend, SchedulerForFrontendServer,
};
use mimir_proto::schedulerpb::scheduler_for_querier_server::{
    SchedulerForQuerier, SchedulerForQuerierServer,
};
use mimir_proto::schedulerpb::{
    FrontendToScheduler, NotifyQuerierShutdownRequest, NotifyQuerierShutdownResponse,
    QuerierToScheduler, SchedulerToFrontend, SchedulerToQuerier,
};
use tokio::sync::mpsc;
use tonic::{Request, Response, Status};

use crate::scheduler::{
    frontend_response_stream, querier_response_stream, ChannelFrontendLoopIo, ChannelQuerierLoopIo,
    QuerierLoopIo, Scheduler,
};

#[async_trait]
impl SchedulerForFrontend for Scheduler {
    type FrontendLoopStream = std::pin::Pin<
        Box<dyn futures::Stream<Item = Result<SchedulerToFrontend, Status>> + Send + 'static>,
    >;

    async fn frontend_loop(
        &self,
        request: Request<tonic::Streaming<FrontendToScheduler>>,
    ) -> Result<Response<Self::FrontendLoopStream>, Status> {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut io = ChannelFrontendLoopIo::new(request.into_inner(), tx);
        let this = self.clone_for_callback();
        tokio::spawn(async move {
            if let Err(error) = this.frontend_loop_with_io(&mut io).await {
                // The response stream is already open, so surface handshake/loop failures as
                // gRPC errors instead of a clean EOF.
                let _ = io.send_error(error).await;
            }
        });
        Ok(Response::new(Box::pin(frontend_response_stream(rx))))
    }
}

#[async_trait]
impl SchedulerForQuerier for Scheduler {
    type QuerierLoopStream = std::pin::Pin<
        Box<dyn futures::Stream<Item = Result<SchedulerToQuerier, Status>> + Send + 'static>,
    >;

    async fn querier_loop(
        &self,
        request: Request<tonic::Streaming<QuerierToScheduler>>,
    ) -> Result<Response<Self::QuerierLoopStream>, Status> {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut io = ChannelQuerierLoopIo::new(request.into_inner(), tx);
        let this = self.clone_for_callback();
        let consumer_ctx = mimir_common::queue::consumer_connections::ConsumerContext::background();
        tokio::spawn(async move {
            if let Err(error) = this.querier_loop_with_io(&mut io, consumer_ctx).await {
                let _ = io.send_error(error).await;
            }
        });
        Ok(Response::new(Box::pin(querier_response_stream(rx))))
    }

    async fn notify_querier_shutdown(
        &self,
        request: Request<NotifyQuerierShutdownRequest>,
    ) -> Result<Response<NotifyQuerierShutdownResponse>, Status> {
        Ok(Response::new(
            self.notify_querier_shutdown(request.get_ref()).await,
        ))
    }
}

pub fn frontend_server(
    scheduler: Arc<Scheduler>,
) -> SchedulerServer<SchedulerForFrontendServer<Scheduler>> {
    frontend_server_with_config(scheduler, &ServerConfig::default())
}

pub fn frontend_server_with_config(
    scheduler: Arc<Scheduler>,
    cfg: &ServerConfig,
) -> SchedulerServer<SchedulerForFrontendServer<Scheduler>> {
    let max_recv = cfg.grpc_server_max_recv_msg_size.max(0) as usize;
    SchedulerServer::new(
        SchedulerForFrontendServer::from_arc(scheduler)
            .max_decoding_message_size(max_recv)
            .max_encoding_message_size(cfg.grpc_server_max_send_msg_size.max(0) as usize),
        max_recv,
    )
}

pub fn querier_server(
    scheduler: Arc<Scheduler>,
) -> SchedulerServer<SchedulerForQuerierServer<Scheduler>> {
    querier_server_with_config(scheduler, &ServerConfig::default())
}

pub fn querier_server_with_config(
    scheduler: Arc<Scheduler>,
    cfg: &ServerConfig,
) -> SchedulerServer<SchedulerForQuerierServer<Scheduler>> {
    let max_recv = cfg.grpc_server_max_recv_msg_size.max(0) as usize;
    SchedulerServer::new(
        SchedulerForQuerierServer::from_arc(scheduler)
            .max_decoding_message_size(max_recv)
            .max_encoding_message_size(cfg.grpc_server_max_send_msg_size.max(0) as usize),
        max_recv,
    )
}
