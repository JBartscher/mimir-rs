//! block-builder and block-builder-scheduler modules
//! (pkg/mimir/modules.go initBlockBuilder/initBlockBuilderScheduler,
//! pkg/api/api.go RegisterBlockBuilderScheduler).

#![allow(clippy::field_reassign_with_default)]

use std::sync::Arc;

use anyhow::{anyhow, Result};
use mimir_blockbuilder::blockbuilder::BlockBuilder;
use mimir_blockbuilder::config::{BlockBuilderConfig, BlockBuilderSchedulerConfig};
use mimir_blockbuilder::scheduler::{BlockBuilderScheduler, JobError};
use mimir_common::logging::Logger;
use mimir_common::services::{Service, ServiceContext, State};
use mimir_config::MimirConfig;
use prometheus::Registry;

use crate::modules::ModuleStates;
use crate::targets::{
    extra_bool, extra_duration, extra_i64, extra_str, module_failure_listener, start_service,
};

pub(crate) struct BlockBuilderModule {
    /// Strong reference to the builder. The service's lifecycle callbacks only hold a
    /// Weak (BlockBuilder is built with Arc::new_cyclic), so dropping this would make
    /// start() fail with "block builder dropped".
    pub builder: Arc<BlockBuilder>,
    pub service: Arc<dyn Service>,
}

pub(crate) struct BlockBuilderSchedulerModule {
    pub scheduler: Arc<BlockBuilderScheduler>,
    pub service: Arc<dyn Service>,
}

pub(crate) fn builder_config(
    cfg: &MimirConfig,
) -> Result<BlockBuilderConfig> {
    let mut c = BlockBuilderConfig::default();
    c.instance_id = extra_str(
        cfg,
        &["block_builder", "instance_id"],
        "block-builder.instance-id",
        &mimir_config::ingester::default_hostname(),
    );
    c.data_dir = extra_str(
        cfg,
        &["block_builder", "data_dir"],
        "block-builder.data-dir",
        "./data-block-builder/",
    );
    c.apply_max_global_series_per_user_below = extra_i64(
        cfg,
        &["block_builder", "apply_max_global_series_per_user_below"],
        "block-builder.apply-max-global-series-per-user-below",
        0,
    );
    c.generate_sparse_index_headers = extra_bool(
        cfg,
        &["block_builder", "generate_sparse_index_headers"],
        "block-builder.generate-sparse-index-headers",
        false,
    );
    c.verify_blocks_before_upload = extra_bool(
        cfg,
        &["block_builder", "verify_blocks_before_upload"],
        "block-builder.verify-blocks-before-upload",
        false,
    );
    c.scheduler_config.address = extra_str(
        cfg,
        &["block_builder", "scheduler_config", "address"],
        "block-builder.scheduler.address",
        "",
    );
    c.scheduler_config.update_interval = mimir_config::GoDuration::from_nanos(
        extra_duration(
            cfg,
            &["block_builder", "scheduler_config", "update_interval"],
            "block-builder.scheduler.update-interval",
            std::time::Duration::from_secs(20),
        )
        .as_nanos() as i64,
    );
    c.scheduler_config.max_update_age = mimir_config::GoDuration::from_nanos(
        extra_duration(
            cfg,
            &["block_builder", "scheduler_config", "max_update_age"],
            "block-builder.scheduler.max-update-age",
            std::time::Duration::from_secs(30 * 60),
        )
        .as_nanos() as i64,
    );
    c.kafka = cfg.ingest_storage.kafka.clone();
    c.blocks_storage = cfg.blocks_storage.clone();
    c.compartments = mimir_blockbuilder::config::CompartmentsConfig {
        enabled: cfg.compartments.enabled,
        read: mimir_blockbuilder::config::ReadCompartmentConfig {
            num_compartments: cfg.compartments.read.num_compartments,
        },
        write: mimir_blockbuilder::config::WriteCompartmentConfig {
            num_compartments: cfg.compartments.write.num_compartments,
        },
    };
    c.validate().map_err(|e| anyhow!("block-builder init: {e}"))?;
    Ok(c)
}

pub(crate) fn scheduler_config(
    cfg: &MimirConfig,
) -> Result<BlockBuilderSchedulerConfig> {
    let mut c = BlockBuilderSchedulerConfig::default();
    c.consumer_group = extra_str(
        cfg,
        &["block_builder_scheduler", "consumer_group"],
        "block-builder-scheduler.consumer-group",
        "block-builder",
    );
    c.scheduling_interval = mimir_config::GoDuration::from_nanos(
        extra_duration(
            cfg,
            &["block_builder_scheduler", "scheduling_interval"],
            "block-builder-scheduler.scheduling-interval",
            std::time::Duration::from_secs(60),
        )
        .as_nanos() as i64,
    );
    c.job_size = mimir_config::GoDuration::from_nanos(
        extra_duration(
            cfg,
            &["block_builder_scheduler", "job_size"],
            "block-builder-scheduler.job-size",
            std::time::Duration::from_secs(3600),
        )
        .as_nanos() as i64,
    );
    c.startup_observe_time = mimir_config::GoDuration::from_nanos(
        extra_duration(
            cfg,
            &["block_builder_scheduler", "startup_observe_time"],
            "block-builder-scheduler.startup-observe-time",
            std::time::Duration::from_secs(60),
        )
        .as_nanos() as i64,
    );
    c.job_lease_expiry = mimir_config::GoDuration::from_nanos(
        extra_duration(
            cfg,
            &["block_builder_scheduler", "job_lease_expiry"],
            "block-builder-scheduler.job-lease-expiry",
            std::time::Duration::from_secs(120),
        )
        .as_nanos() as i64,
    );
    c.lookback_on_no_commit = mimir_config::GoDuration::from_nanos(
        extra_duration(
            cfg,
            &["block_builder_scheduler", "lookback_on_no_commit"],
            "block-builder-scheduler.lookback-on-no-commit",
            std::time::Duration::from_secs(6 * 3600),
        )
        .as_nanos() as i64,
    );
    c.max_scan_age = mimir_config::GoDuration::from_nanos(
        extra_duration(
            cfg,
            &["block_builder_scheduler", "max_scan_age"],
            "block-builder-scheduler.max-scan-age",
            std::time::Duration::from_secs(12 * 3600),
        )
        .as_nanos() as i64,
    );
    c.max_jobs_per_partition = extra_i64(
        cfg,
        &["block_builder_scheduler", "max_jobs_per_partition"],
        "block-builder-scheduler.max-jobs-per-partition",
        1,
    );
    c.enqueue_interval = mimir_config::GoDuration::from_nanos(
        extra_duration(
            cfg,
            &["block_builder_scheduler", "enqueue_interval"],
            "block-builder-scheduler.enqueue-interval",
            std::time::Duration::from_secs(2),
        )
        .as_nanos() as i64,
    );
    c.job_failures_allowed = extra_i64(
        cfg,
        &["block_builder_scheduler", "job_failures_allowed"],
        "block-builder-scheduler.job-failures-allowed",
        2,
    );
    c.kafka = cfg.ingest_storage.kafka.clone();
    c.compartments = mimir_blockbuilder::config::CompartmentsConfig {
        enabled: cfg.compartments.enabled,
        read: mimir_blockbuilder::config::ReadCompartmentConfig {
            num_compartments: cfg.compartments.read.num_compartments,
        },
        write: mimir_blockbuilder::config::WriteCompartmentConfig {
            num_compartments: cfg.compartments.write.num_compartments,
        },
    };
    c.validate().map_err(|e| anyhow!("{e}"))?;
    Ok(c)
}

pub(crate) fn init_builder(
    cfg: &MimirConfig,
    overrides: mimir_config::Overrides,
    logger: Arc<dyn Logger>,
    registry: &Registry,
) -> Result<BlockBuilderModule> {
    let _ = logger;
    let bcfg = builder_config(cfg)?;
    let builder = BlockBuilder::new(bcfg, Arc::new(overrides), Some(registry))
        .map_err(|e| anyhow!("block-builder init: {e}"))?;
    let service = builder.service();
    Ok(BlockBuilderModule { builder, service })
}

pub(crate) fn init_scheduler(
    cfg: &MimirConfig,
    logger: Arc<dyn Logger>,
    registry: &Registry,
) -> Result<BlockBuilderSchedulerModule> {
    let scfg = scheduler_config(cfg)?;
    let scheduler = BlockBuilderScheduler::new(scfg, logger, Some(registry))
        .map_err(|e| anyhow!("block-builder-scheduler init: {e}"))?;
    let service = scheduler.service();
    Ok(BlockBuilderSchedulerModule {
        scheduler,
        service,
    })
}

pub(crate) async fn start_builder(
    module: &BlockBuilderModule,
    logger: &dyn Logger,
    modules: &Arc<ModuleStates>,
    module_failed_tx: tokio::sync::mpsc::UnboundedSender<(String, String)>,
) -> Result<()> {
    // Keep the strong Arc<BlockBuilder> alive for the whole service lifetime; the
    // builder's service callbacks only hold a Weak and would fail with
    // "block builder dropped" otherwise. The module (owned by WaveTargets) retains it.
    let _builder = Arc::clone(&module.builder);
    modules.add("block-builder", {
        let svc = Arc::clone(&module.service);
        Arc::new(move || svc.state())
    });
    start_service(logger, "block-builder", &module.service).await?;
    module_failure_listener(&module.service, "block-builder".to_string(), module_failed_tx);
    Ok(())
}

pub(crate) async fn start_scheduler(
    module: &BlockBuilderSchedulerModule,
    logger: &dyn Logger,
    modules: &Arc<ModuleStates>,
    module_failed_tx: tokio::sync::mpsc::UnboundedSender<(String, String)>,
) -> Result<()> {
    modules.add("block-builder-scheduler", {
        let svc = Arc::clone(&module.service);
        Arc::new(move || svc.state())
    });
    start_service(logger, "block-builder-scheduler", &module.service).await?;
    module_failure_listener(
        &module.service,
        "block-builder-scheduler".to_string(),
        module_failed_tx,
    );
    Ok(())
}

pub(crate) struct BlockBuilderSchedulerProtoAdapter {
    pub scheduler: Arc<BlockBuilderScheduler>,
}

#[async_trait::async_trait]
impl mimir_proto::blockbuilderschedulerpb::block_builder_scheduler_server::BlockBuilderScheduler
    for BlockBuilderSchedulerProtoAdapter
{
    async fn assign_job(
        &self,
        request: tonic::Request<mimir_proto::blockbuilderschedulerpb::AssignJobRequest>,
    ) -> Result<
        tonic::Response<mimir_proto::blockbuilderschedulerpb::AssignJobResponse>,
        tonic::Status,
    > {
        let req = request.into_inner();
        match self.scheduler.assign_job(&req.worker_id) {
            Ok((key, spec)) => Ok(tonic::Response::new(
                mimir_proto::blockbuilderschedulerpb::AssignJobResponse {
                    key: Some(mimir_proto::blockbuilderschedulerpb::JobKey {
                        id: key.id,
                        epoch: key.epoch,
                    }),
                    spec: Some(mimir_proto::blockbuilderschedulerpb::JobSpec {
                        topic: spec.topic,
                        partition: spec.partition,
                        start_offset: spec.start_offset,
                        end_offset: spec.end_offset,
                        offset_ranges: spec
                            .offset_ranges
                            .into_iter()
                            .map(|(k, v)| {
                                (
                                    k,
                                    mimir_proto::blockbuilderschedulerpb::OffsetRange {
                                        start_offset: v.start_offset,
                                        end_offset: v.end_offset,
                                    },
                                )
                            })
                            .collect(),
                    }),
                },
            )),
            Err(JobError::Message(msg)) if msg == "observation period not complete" => {
                Err(tonic::Status::failed_precondition(msg))
            }
            Err(JobError::NoJobAvailable) => Err(tonic::Status::not_found("no job available")),
            Err(err) => Err(tonic::Status::internal(err.to_string())),
        }
    }

    async fn update_job(
        &self,
        request: tonic::Request<mimir_proto::blockbuilderschedulerpb::UpdateJobRequest>,
    ) -> Result<
        tonic::Response<mimir_proto::blockbuilderschedulerpb::UpdateJobResponse>,
        tonic::Status,
    > {
        let req = request.into_inner();
        // Upstream dereferences req.Spec without a nil check, so a request with no spec
        // crashes the handler and gRPC reports codes.Unknown.
        let Some(spec) = req.spec else {
            return Err(tonic::Status::unknown(
                "runtime error: invalid memory address or nil pointer dereference",
            ));
        };
        let local_spec = mimir_blockbuilder::schedulerpb::JobSpec {
            topic: spec.topic,
            partition: spec.partition,
            start_offset: spec.start_offset,
            end_offset: spec.end_offset,
            offset_ranges: spec
                .offset_ranges
                .into_iter()
                .map(|(k, v)| {
                    (
                        k,
                        mimir_blockbuilder::schedulerpb::OffsetRange {
                            start_offset: v.start_offset,
                            end_offset: v.end_offset,
                        },
                    )
                })
                .collect(),
        };
        let key = req.key.unwrap_or_default();
        self.scheduler
            .update_job(
                mimir_blockbuilder::schedulerpb::JobKey {
                    id: key.id,
                    epoch: key.epoch,
                },
                &req.worker_id,
                req.complete,
                local_spec,
            )
            .map_err(tonic::Status::internal)?;
        Ok(tonic::Response::new(
            mimir_proto::blockbuilderschedulerpb::UpdateJobResponse {},
        ))
    }
}

pub(crate) fn grpc_scheduler_proto(
    module: &BlockBuilderSchedulerModule,
) -> mimir_proto::blockbuilderschedulerpb::block_builder_scheduler_server::BlockBuilderSchedulerServer<
    BlockBuilderSchedulerProtoAdapter,
> {
    mimir_proto::blockbuilderschedulerpb::block_builder_scheduler_server::BlockBuilderSchedulerServer::from_arc(
        Arc::new(BlockBuilderSchedulerProtoAdapter {
            scheduler: Arc::clone(&module.scheduler),
        }),
    )
}

#[allow(dead_code)]
fn _ctx(_: ServiceContext, _: State) {}