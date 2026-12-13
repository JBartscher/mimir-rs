//! continuous-test module (pkg/mimir/modules.go initContinuousTest).

use std::sync::Arc;

use anyhow::{anyhow, Result};
use mimir_common::logging::Logger;
use mimir_common::services::{
    basic_service, BoxFuture, ManagedBasicService, Service, ServiceContext, ServiceError,
};
use mimir_config::MimirConfig;
use mimir_continuoustest::config::Config;
use mimir_continuoustest::ingest_storage_record::IngestStorageRecordTest;
use mimir_continuoustest::manager::Manager;
use mimir_continuoustest::write_read_ooo::WriteReadOOOTest;
use mimir_continuoustest::write_read_series::WriteReadSeriesTest;

pub(crate) struct ContinuousTestModule {
    pub service: Arc<ManagedBasicService>,
}

pub(crate) fn build_config(cfg: &MimirConfig) -> Result<Config> {
    let mut out = Config::from_mimir_config(cfg).map_err(|e| anyhow!(e))?;
    out.ingest_storage_record_test.kafka = cfg.ingest_storage.kafka.clone();
    out.validate().map_err(|e| anyhow!(e))?;
    Ok(out)
}

pub(crate) async fn init(
    cfg: &MimirConfig,
    logger: Arc<dyn Logger>,
    registry: &prometheus::Registry,
) -> Result<ContinuousTestModule> {
    let config = build_config(cfg)?;
    let client = Arc::new(
        mimir_continuoustest::client::Client::new(
            config.client.clone(),
            Arc::clone(&logger),
            Some(registry),
        )
        .map_err(|e| anyhow!("Failed to initialize continuous-test client: {e}"))?,
    );
    let manager = Manager::new(config.manager.clone(), Arc::clone(&logger));
    manager
        .add_test(Box::new(WriteReadSeriesTest::new(
            config.write_read_series_test.clone(),
            client.clone(),
            config.client.write_protocol,
            Arc::clone(&logger),
            Some(registry),
        )))
        .await;
    manager
        .add_test(Box::new(IngestStorageRecordTest::new(
            config.ingest_storage_record_test.clone(),
            Arc::clone(&logger),
            Some(registry),
        )))
        .await;
    manager
        .add_test(Box::new(WriteReadOOOTest::new(
            config.write_read_ooo_test.clone(),
            client,
            Arc::clone(&logger),
            Some(registry),
        )))
        .await;

    // Go: services.NewBasicService(nil, func(ctx) error { return manager.Run(ctx) }, nil).
    // services.Manager treats modules.ErrStopProcess ("stop process") as a clean shutdown
    // request, not a failure (see crates/mimir-cmd/src/modules.rs).
    let running = {
        let manager = manager.clone();
        Box::new(move |ctx: ServiceContext| {
            let manager = manager.clone();
            Box::pin(async move {
                manager
                    .run(ctx)
                    .await
                    .map_err(ServiceError::failure)
            }) as BoxFuture<'static, Result<(), ServiceError>>
        })
    };
    let service = basic_service(None, Some(running), None).with_name("continuous-test");
    Ok(ContinuousTestModule {
        service,
    })
}

pub(crate) async fn start(
    module: &ContinuousTestModule,
    logger: &dyn Logger,
    modules: &Arc<crate::modules::ModuleStates>,
    module_failed_tx: tokio::sync::mpsc::UnboundedSender<(String, String)>,
) -> Result<ContinuousStart> {
    modules.add("continuous-test", {
        let svc = Arc::clone(&module.service);
        Arc::new(move || svc.state())
    });
    log_starting(logger, "continuous-test");
    let svc = Arc::clone(&module.service);
    let tx = module_failed_tx.clone();
    let handle = svc.add_listener(mimir_common::services::FnListener::new(
        None,
        None,
        None,
        None,
        Some(Box::new(move |_from, err| {
            if err.to_string() != "stop process" {
                let _ = tx.send(("continuous-test".to_string(), err.to_string()));
            }
        })),
    ));
    svc.start_async(ServiceContext::background())
        .await
        .map_err(|e| anyhow!("error starting module continuous-test: {e}"))?;
    svc.await_running()
        .await
        .map_err(|e| anyhow!("starting module continuous-test: {e}"))?;
    Ok(ContinuousStart { handle })
}

pub(crate) fn log_starting(logger: &dyn Logger, module: &str) {
    logger.log(mimir_common::logging::LogLevel::Info, &[("msg", "starting"), ("module", module)]);
}

pub(crate) struct ContinuousStart {
    pub handle: mimir_common::services::ListenerHandle,
}

