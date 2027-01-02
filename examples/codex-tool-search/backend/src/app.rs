//! 处理器注册与目录修正、用量补写编排

use std::{
    error::Error,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use gateway_plugin_sdk::{
    PluginFault, Stage,
    call::{host::LogLevel, middleware::MiddlewareBodyFraming, observation},
    client::{
        CallReply, ComposedPlugin, Empty, HostClient, MiddlewareInput, MiddlewareOutput,
        MiddlewareResponse, OutboundCall, OutboundRequest, PluginBuilder, PluginCall, RequestCall,
        TypedCall, TypedReply, methods,
    },
};
use time::OffsetDateTime;

use crate::{
    capability::{Evidence, candidate},
    config::Config,
    diagnostics::Event,
    document::Catalog,
    http::{CatalogCall, CatalogReply, CatalogRequest, invalid_contract},
    sync::Synchronizer,
    usage_recovery::UsageTracker,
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
    let observe_service = Arc::clone(&service);
    Ok(
        PluginBuilder::from_json(include_bytes!("../../plugin.json"))?
            .middleware(move |call: DispatchCall| {
                let service = Arc::clone(&service);
                async move { service.handle(call).await }
            })?
            .on(methods::OBSERVE, move |call| {
                let service = Arc::clone(&observe_service);
                async move { service.handle_observe(call).await }
            })?
            .build()?,
    )
}

enum DispatchCall {
    Http(Box<CatalogCall>),
    Request(Box<RequestCall>),
    Outbound(Box<OutboundCall>),
}

enum DispatchReply {
    Http(Box<CatalogReply>),
    Request(Box<MiddlewareResponse>),
    Outbound(Box<OutboundRequest>),
}

impl MiddlewareInput for DispatchCall {
    type Output = DispatchReply;

    fn accepts(stage: Stage) -> bool {
        matches!(stage, Stage::Http | Stage::Request | Stage::Outbound)
    }

    fn decode(call: PluginCall) -> Result<Self, PluginFault> {
        match call.context.stage {
            Stage::Http => CatalogCall::decode(call).map(Box::new).map(Self::Http),
            Stage::Request => RequestCall::decode(call).map(Box::new).map(Self::Request),
            Stage::Outbound => OutboundCall::decode(call).map(Box::new).map(Self::Outbound),
            _ => Err(invalid_contract()),
        }
    }
}

impl MiddlewareOutput for DispatchReply {
    fn encode(self) -> Result<CallReply, PluginFault> {
        match self {
            Self::Http(reply) => reply.encode(),
            Self::Request(reply) => reply.encode(),
            Self::Outbound(reply) => reply.encode(),
        }
    }
}

struct Service {
    config: Arc<Config>,
    synchronizer: Synchronizer,
    tracker: Arc<UsageTracker>,
    inactive_reported: AtomicBool,
}

impl Service {
    fn new(config: Config, clock: Clock) -> Self {
        let config = Arc::new(config);
        Self {
            synchronizer: Synchronizer::new(Arc::clone(&config), clock),
            tracker: Arc::new(UsageTracker::new(Arc::clone(&config))),
            config,
            inactive_reported: AtomicBool::new(false),
        }
    }

    async fn handle(&self, call: DispatchCall) -> Result<DispatchReply, PluginFault> {
        match call {
            DispatchCall::Http(call) => self
                .handle_catalog(*call)
                .await
                .map(Box::new)
                .map(DispatchReply::Http),
            DispatchCall::Request(call) => self
                .handle_request(*call)
                .await
                .map(Box::new)
                .map(DispatchReply::Request),
            DispatchCall::Outbound(call) => crate::sticky_cache::handle(&self.config, *call)
                .await
                .map(Box::new)
                .map(DispatchReply::Outbound),
        }
    }

    async fn handle_catalog(&self, call: CatalogCall) -> Result<CatalogReply, PluginFault> {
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

    async fn handle_request(&self, call: RequestCall) -> Result<MiddlewareResponse, PluginFault> {
        let RequestCall { request, next, .. } = call;
        if !self.config.usage_recovery_enabled || request.head.operation == "query" {
            return next.run(request).await;
        }
        let request_id = request.head.request_id.clone();
        let protocol = request.head.protocol.clone();
        let mut response = next.run(request).await?;
        if response.status != 200 {
            return Ok(response);
        }
        let Some(framing) = response.body.framing() else {
            return Ok(response);
        };
        if !matches!(
            framing,
            MiddlewareBodyFraming::SseEvent | MiddlewareBodyFraming::JsonDocument
        ) {
            return Ok(response);
        }
        let tracker = Arc::clone(&self.tracker);
        let guard = tracker.begin_stream(&request_id, &protocol);
        response.body = response.body.inspect_frames(move |frame| {
            let _guard = &guard;
            tracker.observe_frame(&request_id, framing, &frame.payload);
        })?;
        Ok(response)
    }

    async fn handle_observe(
        &self,
        call: TypedCall<observation::Event>,
    ) -> Result<TypedReply<Empty>, PluginFault> {
        match call.request {
            observation::Event::RequestCompleted(completed) => {
                self.tracker.recover_completed(&completed, &call.host).await;
            }
            observation::Event::WebSocketResponse(event) => {
                if self.config.usage_recovery_enabled
                    && event.payload_included
                    && (event.account_id.is_none()
                        || self
                            .config
                            .usage_recovery_allows_account(event.account_id.as_deref()))
                {
                    self.tracker.observe_websocket(
                        &event.request_id,
                        &event.protocol,
                        event.event_type.as_deref(),
                        &call.payload,
                    );
                }
            }
        }
        Ok(TypedReply::new(Empty {}))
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
        let resolved: Vec<_> = catalog
            .entries()
            .iter()
            .map(|entry| {
                candidate(
                    &entry.slug,
                    entry.declared,
                    entry.visibility,
                    &request.mappings,
                    &self.config.excluded,
                )
            })
            .collect();
        let candidates = resolved.iter().filter(|entry| entry.is_some()).count();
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
        let corrected = catalog.enable(|index, _| {
            resolved[index].is_some_and(|candidate| {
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
