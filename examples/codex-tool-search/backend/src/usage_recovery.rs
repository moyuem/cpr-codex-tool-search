//! 流式/非流式响应的旁路用量追踪与终态补写
//!
//! 仅在宿主最终落库的请求记录 Token 全部为空时介入，调用宿主公开服务
//! `pricing.evaluate` 与 `usage.records.write` 补写 Token 和计价，不修改响应流

use std::{
    collections::{HashMap, VecDeque, hash_map::Entry},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use gateway_plugin_sdk::{
    call::{
        host::LogLevel,
        middleware::MiddlewareBodyFraming,
        observation::{RequestCompleted, RequestOutcome, RequestUsage},
        services::usage::{
            EvaluatePricing, EvaluateUsagePricing, UsageCost, UsagePriceSelection,
            UsagePricingInput, UsagePricingResult, UsageRecordChange, WriteRecords,
            WriteUsageRecords,
        },
    },
    client::HostClient,
};
use tokio::{
    sync::Notify,
    time::{Instant, sleep, timeout},
};

use crate::{
    config::Config,
    diagnostics::Event,
    usage_parse::{CapturedUsage, UsageAccumulator, might_contain_usage},
};

const MAX_TRACKED_REQUESTS: usize = 4096;
const CAPTURE_TTL: Duration = Duration::from_secs(600);
const STREAM_SETTLE_WAIT: Duration = Duration::from_millis(200);
const WRITE_RETRY_DELAY: Duration = Duration::from_millis(150);
const SERVICE_CALL_TIMEOUT: Duration = Duration::from_secs(3);

/// 进程内有界用量暂存与终态补写器；不保存请求/响应原文或账号凭据
pub struct UsageTracker {
    config: Arc<Config>,
    state: Mutex<TrackerState>,
}

#[derive(Default)]
struct TrackerState {
    entries: HashMap<String, TrackedRequest>,
    order: VecDeque<(String, Instant)>,
}

struct TrackedRequest {
    accumulator: UsageAccumulator,
    created_at: Instant,
    in_flight: usize,
    done_notify: Arc<Notify>,
}

/// 绑定单次响应流生命周期；流结束、报错或取消丢弃时自动唤醒等待中的 observer
pub struct StreamGuard {
    tracker: Arc<UsageTracker>,
    request_id: String,
}

impl Drop for StreamGuard {
    fn drop(&mut self) {
        self.tracker.finish_stream(&self.request_id);
    }
}

impl UsageTracker {
    #[must_use]
    pub fn new(config: Arc<Config>) -> Self {
        Self {
            config,
            state: Mutex::new(TrackerState::default()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, TrackerState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// 登记一次在途模型响应流，返回 RAII 守卫
    pub fn begin_stream(self: &Arc<Self>, request_id: &str, protocol: &str) -> StreamGuard {
        let now = Instant::now();
        let mut state = self.lock();
        state.sweep(now);
        if let Some(entry) = state.entries.get_mut(request_id) {
            entry.in_flight = entry.in_flight.saturating_add(1);
        } else {
            state.entries.insert(
                request_id.to_owned(),
                TrackedRequest {
                    accumulator: UsageAccumulator::new(protocol),
                    created_at: now,
                    in_flight: 1,
                    done_notify: Arc::new(Notify::new()),
                },
            );
            state.order.push_back((request_id.to_owned(), now));
        }
        StreamGuard {
            tracker: Arc::clone(self),
            request_id: request_id.to_owned(),
        }
    }

    fn finish_stream(&self, request_id: &str) {
        let notify = {
            let mut state = self.lock();
            state.entries.get_mut(request_id).and_then(|entry| {
                entry.in_flight = entry.in_flight.saturating_sub(1);
                (entry.in_flight == 0).then(|| Arc::clone(&entry.done_notify))
            })
        };
        if let Some(notify) = notify {
            notify.notify_waiters();
        }
    }

    /// 旁路观察单帧正文；不含 `usage` 的帧不加锁直接返回
    pub fn observe_frame(&self, request_id: &str, framing: MiddlewareBodyFraming, raw: &[u8]) {
        if !might_contain_usage(raw) {
            return;
        }
        let mut state = self.lock();
        let Some(entry) = state.entries.get_mut(request_id) else {
            return;
        };
        match framing {
            MiddlewareBodyFraming::SseEvent => entry.accumulator.observe_sse_frame(raw),
            MiddlewareBodyFraming::JsonDocument => entry.accumulator.observe_json_document(raw),
            MiddlewareBodyFraming::RawBytes => {}
        }
    }

    /// 旁路观察 WebSocket 上游响应事件
    pub fn observe_websocket(
        &self,
        request_id: &str,
        protocol: &str,
        event_type: Option<&str>,
        raw: &[u8],
    ) {
        if !might_contain_usage(raw) {
            return;
        }
        let now = Instant::now();
        let mut guard = self.lock();
        guard.sweep(now);
        let TrackerState { entries, order } = &mut *guard;
        let entry = match entries.entry(request_id.to_owned()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                order.push_back((request_id.to_owned(), now));
                entry.insert(TrackedRequest {
                    accumulator: UsageAccumulator::new(protocol),
                    created_at: now,
                    in_flight: 0,
                    done_notify: Arc::new(Notify::new()),
                })
            }
        };
        entry.accumulator.observe_websocket_frame(event_type, raw);
    }

    /// 在请求完成事件触发时核对并按需补写 Token 与计价
    pub async fn recover_completed(&self, completed: &RequestCompleted, host: &HostClient) {
        if !self.config.usage_recovery_enabled
            || !host_usage_missing(&completed.usage)
            || completed.terminal.outcome == RequestOutcome::Rejected
            || !self
                .config
                .usage_recovery_allows_account(completed.account_id.as_deref())
        {
            self.discard(&completed.request_id);
            return;
        }
        let Some(captured) = self.take_for_completion(&completed.request_id, host).await else {
            return;
        };
        let Some(tokens) = captured.to_usage_tokens() else {
            return;
        };
        let started = Instant::now();
        let cost = self
            .evaluate_cost(completed, &captured, &tokens, host)
            .await;
        let written = self
            .write_record(&completed.request_id, tokens, cost, host)
            .await;
        let elapsed = started.elapsed();
        if written {
            Event::new("usage.recovered", LogLevel::Info)
                .count_u64("inputTokens", captured.input_tokens.unwrap_or(0))
                .count_u64("outputTokens", captured.output_tokens.unwrap_or(0))
                .count_u64("totalTokens", captured.total_tokens.unwrap_or(0))
                .elapsed(elapsed)
                .emit(host)
                .await;
        } else {
            Event::new("usage.recovery_failed", LogLevel::Warn)
                .elapsed(elapsed)
                .emit(host)
                .await;
        }
    }

    fn discard(&self, request_id: &str) {
        self.lock().entries.remove(request_id);
    }

    async fn take_for_completion(
        &self,
        request_id: &str,
        host: &HostClient,
    ) -> Option<CapturedUsage> {
        let wait = {
            let mut state = self.lock();
            let entry = state.entries.get(request_id)?;
            if entry.accumulator.has_terminal_usage() || entry.in_flight == 0 {
                return state
                    .entries
                    .remove(request_id)
                    .and_then(|entry| entry.accumulator.snapshot());
            }
            Arc::clone(&entry.done_notify)
        };
        let limit = host
            .remaining_budget()
            .map_or(STREAM_SETTLE_WAIT, |remaining| {
                STREAM_SETTLE_WAIT.min(remaining / 4)
            });
        if !limit.is_zero() {
            let _ = timeout(limit, wait.notified()).await;
        }
        self.lock()
            .entries
            .remove(request_id)
            .and_then(|entry| entry.accumulator.snapshot())
    }

    async fn evaluate_cost(
        &self,
        completed: &RequestCompleted,
        captured: &CapturedUsage,
        tokens: &gateway_plugin_sdk::call::services::usage::UsageTokens,
        host: &HostClient,
    ) -> Option<UsageCost> {
        if !self.config.usage_recovery_pricing || !captured.pricing_sane() {
            return None;
        }
        let provider = completed.provider.as_deref()?;
        let model = completed
            .upstream_model
            .as_deref()
            .or(completed.requested_model.as_deref())?;
        let input = EvaluateUsagePricing {
            items: vec![UsagePricingInput {
                id: completed.request_id.clone(),
                provider: provider.to_owned(),
                model: model.to_owned(),
                tokens: tokens.clone(),
                service_tier: completed
                    .service_tier
                    .clone()
                    .or_else(|| captured.service_tier.clone()),
                price: UsagePriceSelection::Current,
            }],
        };
        let budget = service_budget(host);
        if budget.is_zero() {
            return None;
        }
        let Ok(Ok(evaluation)) = timeout(budget, host.service::<EvaluatePricing>(input)).await
        else {
            return None;
        };
        evaluation.items.into_iter().find_map(|item| match item {
            UsagePricingResult::Estimated { cost, .. } => Some(cost),
            UsagePricingResult::NotEstimable { .. } => None,
        })
    }

    async fn write_record(
        &self,
        request_id: &str,
        tokens: gateway_plugin_sdk::call::services::usage::UsageTokens,
        cost: Option<UsageCost>,
        host: &HostClient,
    ) -> bool {
        let request = WriteUsageRecords {
            changes: vec![UsageRecordChange::Update {
                id: request_id.to_owned(),
                tokens: Some(tokens),
                cost,
            }],
        };
        for attempt in 0..2 {
            let budget = service_budget(host);
            if budget.is_zero() {
                return false;
            }
            match timeout(budget, host.service::<WriteRecords>(request.clone())).await {
                Ok(Ok(result)) => {
                    return result.changed_ids.iter().any(|id| id == request_id);
                }
                Ok(Err(error))
                    if attempt == 0 && matches!(error.kind.as_str(), "not_found" | "conflict") =>
                {
                    let remaining = host.remaining_budget().unwrap_or(SERVICE_CALL_TIMEOUT);
                    if remaining <= WRITE_RETRY_DELAY {
                        return false;
                    }
                    sleep(WRITE_RETRY_DELAY).await;
                }
                Ok(Err(_)) | Err(_) => return false,
            }
        }
        false
    }
}

impl TrackerState {
    fn sweep(&mut self, now: Instant) {
        while let Some((_, created_at)) = self.order.front() {
            let expired = now.saturating_duration_since(*created_at) >= CAPTURE_TTL;
            let overflow = self.entries.len() >= MAX_TRACKED_REQUESTS;
            if !expired && !overflow {
                break;
            }
            let Some((id, created_at)) = self.order.pop_front() else {
                break;
            };
            if self
                .entries
                .get(&id)
                .is_some_and(|entry| entry.created_at == created_at && entry.in_flight == 0)
            {
                self.entries.remove(&id);
            }
        }
    }
}

fn host_usage_missing(usage: &RequestUsage) -> bool {
    usage.input_tokens.is_none() && usage.output_tokens.is_none() && usage.total_tokens.is_none()
}

fn service_budget(host: &HostClient) -> Duration {
    host.remaining_budget()
        .map_or(SERVICE_CALL_TIMEOUT, |remaining| {
            SERVICE_CALL_TIMEOUT.min(remaining.saturating_sub(Duration::from_millis(200)))
        })
}
