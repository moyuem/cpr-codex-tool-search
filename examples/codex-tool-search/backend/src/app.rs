//! 处理器注册与单次目录请求的编排

use std::{
    error::Error,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use gateway_plugin_sdk::{
    PluginFault,
    call::host::LogLevel,
    client::{ComposedPlugin, HostClient, PluginBuilder},
};
use time::OffsetDateTime;

use crate::{
    capability::{Evidence, candidate},
    config::Config,
    diagnostics::Event,
    document::Catalog,
    http::{CatalogCall, CatalogReply, CatalogRequest},
    sync::Synchronizer,
};

/// 墙上时间，只用于核对证据的观测时间
pub type Clock = Arc<dyn Fn() -> OffsetDateTime + Send + Sync>;

/// # Errors
///
/// 作者清单与处理器声明不一致时返回错误
pub fn plugin(config: Config) -> Result<ComposedPlugin, Box<dyn Error + Send + Sync>> {
    plugin_with_clock(config, Arc::new(OffsetDateTime::now_utc))
}

/// # Errors
///
/// 作者清单与处理器声明不一致时返回错误
pub fn plugin_with_clock(
    config: Config,
    clock: Clock,
) -> Result<ComposedPlugin, Box<dyn Error + Send + Sync>> {
    let service = Arc::new(Service::new(config, clock));
    Ok(
        PluginBuilder::from_json(include_bytes!("../../plugin.json"))?
            .middleware(move |call: CatalogCall| {
                let service = Arc::clone(&service);
                async move { service.handle(call).await }
            })?
            .build()?,
    )
}

struct Service {
    config: Arc<Config>,
    synchronizer: Synchronizer,
    inactive_reported: AtomicBool,
}

impl Service {
    fn new(config: Config, clock: Clock) -> Self {
        let config = Arc::new(config);
        Self {
            synchronizer: Synchronizer::new(Arc::clone(&config), clock),
            config,
            inactive_reported: AtomicBool::new(false),
        }
    }

    async fn handle(&self, call: CatalogCall) -> Result<CatalogReply, PluginFault> {
        let host = call.host.clone();
        let request = call.catalog_request();
        let mut reply = call.next().await?;
        let Some(request) = request else {
            return Ok(reply);
        };
        if !self.config.active() {
            if !self.inactive_reported.swap(true, Ordering::Relaxed) {
                Event::new("config.inactive", LogLevel::Warn)
                    .emit(&host)
                    .await;
            }
            return Ok(reply);
        }
        if !reply.is_successful_json() {
            return Ok(reply);
        }
        let Some(body) = reply.buffer(&host).await else {
            Event::new("catalog.passthrough", LogLevel::Warn)
                .emit(&host)
                .await;
            return Ok(reply);
        };
        Ok(match self.correct(&request, &body, &host).await {
            Some(corrected) => reply.with_corrected(corrected),
            None => reply.with_original(body),
        })
    }

    async fn correct(
        &self,
        request: &CatalogRequest,
        body: &[u8],
        host: &HostClient,
    ) -> Option<Vec<u8>> {
        let Ok(catalog) = Catalog::parse(body) else {
            Event::new("catalog.passthrough", LogLevel::Warn)
                .emit(host)
                .await;
            return None;
        };
        let candidates = catalog
            .entries()
            .iter()
            .filter(|entry| {
                candidate(
                    &entry.slug,
                    entry.declared,
                    entry.visibility,
                    &request.mappings,
                    &self.config.excluded,
                )
                .is_some()
            })
            .count();
        // 没有需要核实的条目时不访问来源
        if candidates == 0 {
            return None;
        }
        let evidence = if self.config.sources.is_empty() {
            Vec::new()
        } else {
            self.synchronizer
                .evidence(request.config_revision, host)
                .await
        };
        let evidence: Vec<&Evidence> = evidence.iter().map(AsRef::as_ref).collect();
        let corrected = catalog.enable(|entry| {
            candidate(
                &entry.slug,
                entry.declared,
                entry.visibility,
                &request.mappings,
                &self.config.excluded,
            )
            .is_some_and(|candidate| {
                candidate.supported(&evidence, &self.config.included, self.config.fallback_mode)
            })
        });
        let count = corrected.as_ref().map_or(0, |(_, count)| *count);
        Event::new("catalog.checked", LogLevel::Debug)
            .count("candidates", candidates)
            .count("corrected", count)
            .emit(host)
            .await;
        corrected.map(|(body, _)| body)
    }
}
