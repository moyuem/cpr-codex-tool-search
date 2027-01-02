//! 缺失 Token 用量旁路捕获与终态补写测试：纯解析与完整 RPC 会话

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

use codex_proxy_plugin_tool_search::usage_parse::UsageAccumulator;
use gateway_plugin_sdk::{
    ErrorCode, Frame, Message, PluginFault, SendState, Stage,
    call::{
        middleware::{
            AccountRelation, HANDLE_METHOD, MiddlewareBodyFrame, MiddlewareBodyFraming,
            MiddlewareBodyHandle, MiddlewareBodyRead, MiddlewareBodyReadResult, MiddlewareMount,
            MiddlewareNextResponse, MiddlewareRequestHead, MiddlewareResponseBody,
            MiddlewareResponseHead, MiddlewareTransport,
        },
        observation::{
            Event as ObservationEvent, RequestCompleted, RequestCost, RequestCostSource,
            RequestCostStatus, RequestOutcome, RequestTerminal, RequestUsage, WebSocketResponse,
        },
        services::{
            self as services_wire, ServiceError,
            usage::{
                EvaluateUsagePricing, UsageCost, UsageCostSource, UsageCount,
                UsagePricingBreakdown, UsagePricingEvaluation, UsagePricingResult,
                UsageRecordChange, UsageWriteResult, WriteUsageRecords,
            },
        },
    },
};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite, DuplexStream, ReadHalf, WriteHalf};

use crate::support::rpc::RawSession;

#[test]
fn parses_responses_sse_and_ignores_non_terminal_overwrite() {
    let mut acc = UsageAccumulator::new("openai");
    acc.observe_sse_frame(b"event: response.created\ndata: {\"type\":\"response.created\"}\n\n");
    let delta = concat!(
        "event: response.output_text.delta\n",
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\n\n",
    );
    acc.observe_sse_frame(delta.as_bytes());
    assert!(acc.snapshot().is_none());

    let completed = concat!(
        "event: response.completed\n",
        "data: {\"type\":\"response.completed\",\"response\":{",
        "\"id\":\"resp_1\",\"service_tier\":\"priority\",\"usage\":{",
        "\"input_tokens\":1200,\"output_tokens\":300,\"total_tokens\":1500,",
        "\"input_tokens_details\":{\"cached_tokens\":400,\"cache_write_tokens\":100},",
        "\"output_tokens_details\":{\"reasoning_tokens\":150}",
        "}}}\n\n",
    );
    acc.observe_sse_frame(completed.as_bytes());
    let snap = acc.snapshot().unwrap();
    assert!(snap.terminal);
    assert!(snap.pricing_sane());
    assert_eq!(snap.input_tokens, Some(1200));
    assert_eq!(snap.output_tokens, Some(300));
    assert_eq!(snap.cached_input_tokens, Some(400));
    assert_eq!(snap.cache_write_input_tokens, Some(100));
    assert_eq!(snap.reasoning_output_tokens, Some(150));
    assert_eq!(snap.image_input_tokens, Some(0));
    assert_eq!(snap.image_output_tokens, Some(0));
    assert_eq!(snap.total_tokens, Some(1500));
    assert_eq!(snap.service_tier.as_deref(), Some("priority"));

    // 非终态帧不覆盖已捕获的 response.completed 用量
    acc.observe_sse_frame(b"data: {\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}\n\n");
    assert_eq!(acc.snapshot().unwrap().input_tokens, Some(1200));
}

#[test]
fn parses_chat_completions_anthropic_and_json_usage() {
    let mut chat = UsageAccumulator::new("chat_completions");
    let chat_chunk = concat!(
        "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":500,\"completion_tokens\":80,",
        "\"total_tokens\":580,\"prompt_tokens_details\":{\"cached_tokens\":200}}}\n\n",
    );
    chat.observe_sse_frame(chat_chunk.as_bytes());
    let snap = chat.snapshot().unwrap();
    assert_eq!(snap.input_tokens, Some(500));
    assert_eq!(snap.output_tokens, Some(80));
    assert_eq!(snap.cached_input_tokens, Some(200));
    assert_eq!(snap.total_tokens, Some(580));

    let mut anthropic = UsageAccumulator::new("anthropic");
    let start_frame = concat!(
        "event: message_start\n",
        "data: {\"type\":\"message_start\",\"message\":{\"usage\":{",
        "\"input_tokens\":100,\"cache_read_input_tokens\":400,",
        "\"cache_creation_input_tokens\":50,\"output_tokens\":5,\"service_tier\":\"standard\"}}}\n\n",
    );
    let delta_frame = concat!(
        "event: message_delta\n",
        "data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":120}}\n\n",
    );
    anthropic.observe_sse_frame(start_frame.as_bytes());
    anthropic.observe_sse_frame(delta_frame.as_bytes());
    // 终态 message_delta 之后到达的非终态事件不得覆盖已记录的终态用量
    anthropic.observe_sse_frame(
        b"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n",
    );
    let snap = anthropic.snapshot().unwrap();
    assert_eq!(snap.input_tokens, Some(550));
    assert_eq!(snap.cached_input_tokens, Some(400));
    assert_eq!(snap.cache_write_input_tokens, Some(50));
    assert_eq!(snap.output_tokens, Some(120));
    assert_eq!(snap.total_tokens, Some(670));
    assert_eq!(snap.service_tier.as_deref(), Some("standard"));

    let mut json_doc = UsageAccumulator::new("openai");
    json_doc.observe_json_document(
        br#"{"id":"resp_json","usage":{"input_tokens":40,"output_tokens":10}}"#,
    );
    let snap = json_doc.snapshot().unwrap();
    assert_eq!(snap.input_tokens, Some(40));
    assert_eq!(snap.output_tokens, Some(10));
    assert_eq!(snap.total_tokens, Some(50));
}

#[test]
fn ignores_null_and_empty_openai_usage_objects() {
    let mut acc = UsageAccumulator::new("chat_completions");
    for payload in [
        &b"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":null,\"completion_tokens\":null,\"total_tokens\":null}}\n\n"[..],
        &b"data: {\"choices\":[],\"usage\":{\"input_tokens_details\":{},\"output_tokens_details\":{}}}\n\n"[..],
        &b"data: {\"choices\":[],\"usage\":{}}\n\n"[..],
    ] {
        acc.observe_sse_frame(payload);
        assert!(acc.snapshot().is_none());
    }
}

#[derive(Default)]
struct MockHostState {
    pricing_calls: Vec<EvaluateUsagePricing>,
    write_calls: Vec<WriteUsageRecords>,
    pricing_result: Option<UsagePricingResult>,
    write_failures_remaining: usize,
    body_read_count: usize,
    logs: Vec<(String, Value)>,
}

struct SessionHarness<R, W> {
    rpc: RawSession<R, W>,
    state: Arc<Mutex<MockHostState>>,
}

type DuplexHarness = SessionHarness<ReadHalf<DuplexStream>, WriteHalf<DuplexStream>>;

async fn start_session(configuration: Value) -> (DuplexHarness, Arc<Mutex<MockHostState>>) {
    let rpc = RawSession::start(configuration).await;
    let state = Arc::new(Mutex::new(MockHostState::default()));
    (
        SessionHarness {
            rpc,
            state: Arc::clone(&state),
        },
        state,
    )
}

impl<R, W> SessionHarness<R, W>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    async fn run_request_sse(
        &mut self,
        request_id: &str,
        protocol: &str,
        sse_frames: Vec<Vec<u8>>,
    ) -> (MiddlewareResponseHead, Vec<Vec<u8>>) {
        self.run_request(
            request_id,
            protocol,
            "generate",
            MiddlewareBodyFraming::SseEvent,
            sse_frames,
        )
        .await
    }

    async fn run_request(
        &mut self,
        request_id: &str,
        protocol: &str,
        operation: &str,
        framing: MiddlewareBodyFraming,
        frames: Vec<Vec<u8>>,
    ) -> (MiddlewareResponseHead, Vec<Vec<u8>>) {
        let call_id = self.rpc.next_call_id();
        let head = MiddlewareRequestHead {
            body_omitted: true,
            settings_sources: json!({}),
            settings: json!({}),
            request_id: request_id.to_owned(),
            client_key_id: "key-1".to_owned(),
            account_group_ids: Vec::new(),
            mount: MiddlewareMount::Request,
            attempt_index: None,
            operation: operation.to_owned(),
            protocol: protocol.to_owned(),
            endpoint: "/v1/responses".to_owned(),
            transport: if framing == MiddlewareBodyFraming::SseEvent {
                MiddlewareTransport::HttpSse
            } else {
                MiddlewareTransport::HttpJson
            },
            provider: None,
            model: None,
            account_id: None,
            account_relation: AccountRelation::Unknown,
            headers: Vec::new(),
        };
        let context = RawSession::<R, W>::call_context(
            call_id,
            Stage::Request,
            30_000,
            true,
            request_id.to_owned(),
        );
        self.rpc
            .send(&Frame::control(Message::Call {
                id: call_id,
                method: HANDLE_METHOD.to_owned(),
                context,
                params: serde_json::to_value(head).unwrap(),
            }))
            .await;
        self.rpc
            .send(&Frame::control(Message::Credit {
                id: call_id,
                bytes: 1024 * 1024,
                frames: 64,
            }))
            .await;

        let mut remaining: VecDeque<Vec<u8>> = frames.into();
        let mut source_id = 0_u64;
        let mut response_head = None;
        let mut delivered = Vec::new();
        let mut pending_event = Vec::new();
        loop {
            let frame = self.rpc.recv().await;
            match frame.message {
                Message::Callback {
                    id, method, params, ..
                } => match method.as_str() {
                    "host.middleware.next" => {
                        let reply = MiddlewareNextResponse {
                            response: format!("resp-{call_id}"),
                            metadata: None,
                            protocol: protocol.to_owned(),
                            status: 200,
                            headers: Vec::new(),
                            body: Some(MiddlewareBodyHandle {
                                handle: format!("body-{call_id}"),
                                framing,
                            }),
                        };
                        self.rpc
                            .reply_ok(id, serde_json::to_value(reply).unwrap(), Vec::new())
                            .await;
                    }
                    "host.middleware.body_read" => {
                        let _read: MiddlewareBodyRead = serde_json::from_value(params).unwrap();
                        self.state.lock().unwrap().body_read_count += 1;
                        if let Some(payload) = remaining.pop_front() {
                            source_id += 1;
                            let terminal = remaining.is_empty();
                            let result = MiddlewareBodyReadResult {
                                framing,
                                source_id,
                                eof: false,
                                terminal,
                            };
                            self.rpc
                                .reply_ok(id, serde_json::to_value(result).unwrap(), payload)
                                .await;
                        } else {
                            let result = MiddlewareBodyReadResult {
                                framing,
                                source_id: 0,
                                eof: true,
                                terminal: false,
                            };
                            self.rpc
                                .reply_ok(id, serde_json::to_value(result).unwrap(), Vec::new())
                                .await;
                        }
                    }
                    "host.middleware.body_close" => {
                        self.rpc.reply_ok(id, json!({}), Vec::new()).await;
                    }
                    other => self.handle_service_or_log(id, other, params).await,
                },
                Message::Suspend { .. } | Message::CallbackConsumed { .. } => {}
                Message::Resume { id, epoch } => self.rpc.reply_resumed(id, epoch).await,
                Message::Result { id, result } if id == call_id => {
                    response_head = Some(serde_json::from_value(result).unwrap());
                }
                Message::Stream { id, more, .. } if id == call_id => {
                    pending_event.extend_from_slice(&frame.payload);
                    if !more {
                        let event = std::mem::take(&mut pending_event);
                        let decoded = MiddlewareBodyFrame::decode(&event).unwrap();
                        delivered.push(decoded.payload);
                    }
                }
                Message::End { id, error } if id == call_id => {
                    assert!(pending_event.is_empty());
                    assert!(error.is_none(), "{error:?}");
                    return (response_head.unwrap(), delivered);
                }
                Message::Error { id, error } if id == call_id => {
                    panic!("unexpected request middleware error: {error:?}");
                }
                other => panic!("unexpected frame during request call: {other:?}"),
            }
        }
    }

    async fn send_observe(&mut self, event: ObservationEvent, payload: Vec<u8>) {
        let call_id = self.rpc.next_call_id();
        let context = RawSession::<R, W>::call_context(
            call_id,
            Stage::Observation,
            2_000,
            false,
            event.request_id().to_owned(),
        );
        self.rpc
            .send(&Frame {
                message: Message::Call {
                    id: call_id,
                    method: "observer.observe".to_owned(),
                    context,
                    params: serde_json::to_value(event).unwrap(),
                },
                payload,
            })
            .await;

        loop {
            let frame = self.rpc.recv().await;
            match frame.message {
                Message::Callback {
                    id, method, params, ..
                } => self.handle_service_or_log(id, &method, params).await,
                Message::Suspend { .. } | Message::CallbackConsumed { .. } => {}
                Message::Resume { id, epoch } => self.rpc.reply_resumed(id, epoch).await,
                Message::Result { id, .. } if id == call_id => return,
                Message::Error { id, error } if id == call_id => {
                    panic!("unexpected observer error: {error:?}");
                }
                other => panic!("unexpected frame during observe call: {other:?}"),
            }
        }
    }

    async fn handle_service_or_log(&mut self, id: u64, method: &str, params: Value) {
        match method {
            "host.services.call" => {
                let request: services_wire::Request = serde_json::from_value(params).unwrap();
                let response: services_wire::Response = match request.operation.as_str() {
                    "pricing.evaluate" => {
                        let input: EvaluateUsagePricing =
                            serde_json::from_value(request.input).unwrap();
                        let mut state = self.state.lock().unwrap();
                        state.pricing_calls.push(input.clone());
                        let item_result = state.pricing_result.clone().unwrap_or_else(|| {
                            UsagePricingResult::Estimated {
                                id: input.items[0].id.clone(),
                                cost: UsageCost::Known {
                                    source: UsageCostSource::Calculated,
                                    amount: "0.012345".to_owned(),
                                    currency: "USD".to_owned(),
                                },
                                breakdown: UsagePricingBreakdown {
                                    input_amount: "0.005".to_owned(),
                                    output_amount: "0.007345".to_owned(),
                                    cache_read_amount: "0".to_owned(),
                                    cache_write_amount: "0".to_owned(),
                                    standard_amount: "0.012345".to_owned(),
                                    long_context_billing_applied: false,
                                    service_tier: input.items[0].service_tier.clone(),
                                    custom_multiplier_bps: 10_000,
                                },
                            }
                        });
                        Ok(serde_json::to_value(UsagePricingEvaluation {
                            items: vec![item_result],
                        })
                        .unwrap())
                    }
                    "usage.records.write" => {
                        let input: WriteUsageRecords =
                            serde_json::from_value(request.input).unwrap();
                        let mut state = self.state.lock().unwrap();
                        state.write_calls.push(input.clone());
                        if state.write_failures_remaining > 0 {
                            state.write_failures_remaining -= 1;
                            Err(ServiceError {
                                kind: "not_found".to_owned(),
                                message: "record not yet visible".to_owned(),
                                details: None,
                            })
                        } else {
                            let changed_ids = input
                                .changes
                                .iter()
                                .map(|change| match change {
                                    UsageRecordChange::Put { id, .. }
                                    | UsageRecordChange::Update { id, .. }
                                    | UsageRecordChange::Delete { id } => id.clone(),
                                })
                                .collect();
                            Ok(serde_json::to_value(UsageWriteResult { changed_ids }).unwrap())
                        }
                    }
                    other => Err(ServiceError {
                        kind: "unsupported".to_owned(),
                        message: format!("unexpected operation: {other}"),
                        details: None,
                    }),
                };
                self.rpc
                    .reply_ok(id, serde_json::to_value(response).unwrap(), Vec::new())
                    .await;
            }
            "host.log" => {
                self.state.lock().unwrap().logs.push((
                    params["event"].as_str().unwrap().to_owned(),
                    params["fields"].clone(),
                ));
                self.rpc.reply_log_recorded(id).await;
            }
            other => {
                self.rpc
                    .reply_error(
                        id,
                        PluginFault::new(ErrorCode::Unsupported, format!("unknown {other}")),
                    )
                    .await;
            }
        }
    }

    async fn shutdown(self) {
        self.rpc.shutdown().await;
    }
}

fn completed_event(request_id: &str, account_id: &str, usage: RequestUsage) -> ObservationEvent {
    ObservationEvent::RequestCompleted(Box::new(RequestCompleted {
        event_id: format!("{request_id}:terminal"),
        request_id: request_id.to_owned(),
        config_revision: 7,
        operation: "generate".to_owned(),
        client_key_id: Some("key-1".to_owned()),
        account_id: Some(account_id.to_owned()),
        upstream_model: Some("gpt-5.4".to_owned()),
        service_tier: None,
        requested_model: Some("gpt-5.4".to_owned()),
        provider: Some("openai".to_owned()),
        completed_at_ms: 1_800_000_000_000,
        terminal: RequestTerminal {
            outcome: RequestOutcome::Succeeded,
            send_state: SendState::Sent,
            attempt_count: 1,
            client_status_code: Some(200),
            error_code: None,
        },
        usage,
    }))
}

fn missing_host_usage() -> RequestUsage {
    RequestUsage {
        cost: Some(RequestCost {
            status: RequestCostStatus::Unknown,
            source: RequestCostSource::Unavailable,
            total: None,
        }),
        ..RequestUsage::default()
    }
}

fn sample_sse_frames() -> Vec<Vec<u8>> {
    let created = concat!(
        "event: response.created\n",
        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"r1\"}}\n\n",
    );
    let delta = concat!(
        "event: response.output_text.delta\n",
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"secret-reply-text\"}\n\n",
    );
    let completed = concat!(
        "event: response.completed\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"r1\",",
        "\"service_tier\":\"default\",\"usage\":{",
        "\"input_tokens\":1000,\"output_tokens\":250,\"total_tokens\":1250,",
        "\"input_tokens_details\":{\"cached_tokens\":300},",
        "\"output_tokens_details\":{\"reasoning_tokens\":50}",
        "}}}\n\n",
    );
    vec![
        created.as_bytes().to_vec(),
        delta.as_bytes().to_vec(),
        completed.as_bytes().to_vec(),
    ]
}

#[tokio::test(start_paused = true)]
async fn recovers_missing_tokens_and_cost_while_preserving_sse_bytes() {
    let (mut harness, state) = start_session(json!({})).await;
    let frames = sample_sse_frames();
    let (head, delivered) = harness
        .run_request_sse("req-secret-1", "openai", frames.clone())
        .await;
    assert!(matches!(
        head.body,
        MiddlewareResponseBody::Stream {
            framing: MiddlewareBodyFraming::SseEvent
        }
    ));
    // 1:1 保留每一帧 SSE 字节
    assert_eq!(delivered, frames);

    harness
        .send_observe(
            completed_event("req-secret-1", "acct-secret-1", missing_host_usage()),
            Vec::new(),
        )
        .await;

    harness.shutdown().await;
    let guard = state.lock().unwrap();
    assert_eq!(guard.pricing_calls.len(), 1);
    assert_eq!(guard.pricing_calls[0].items[0].model, "gpt-5.4");
    assert_eq!(guard.write_calls.len(), 1);
    let UsageRecordChange::Update { id, tokens, cost } = &guard.write_calls[0].changes[0] else {
        panic!("expected UsageRecordChange::Update");
    };
    assert_eq!(id, "req-secret-1");
    let tokens = tokens.as_ref().unwrap();
    assert_eq!(tokens.input_tokens, Some(UsageCount(1000)));
    assert_eq!(tokens.output_tokens, Some(UsageCount(250)));
    assert_eq!(tokens.cached_input_tokens, Some(UsageCount(300)));
    assert_eq!(tokens.cache_write_input_tokens, Some(UsageCount(0)));
    assert_eq!(tokens.reasoning_output_tokens, Some(UsageCount(50)));
    assert_eq!(tokens.image_input_tokens, Some(UsageCount(0)));
    assert_eq!(tokens.image_output_tokens, Some(UsageCount(0)));
    assert_eq!(tokens.total_tokens, Some(UsageCount(1250)));
    assert_eq!(
        cost,
        &Some(UsageCost::Known {
            source: UsageCostSource::Calculated,
            amount: "0.012345".to_owned(),
            currency: "USD".to_owned(),
        })
    );
    let logs = format!("{:?}", guard.logs);
    assert!(logs.contains("usage.recovered"));
    for secret in ["req-secret-1", "acct-secret-1", "secret-reply-text"] {
        assert!(!logs.contains(secret), "{secret}");
    }
}

#[tokio::test(start_paused = true)]
async fn skips_write_when_host_already_recorded_usage() {
    let (mut harness, state) = start_session(json!({})).await;
    let _ = harness
        .run_request_sse("req-known", "openai", sample_sse_frames())
        .await;
    let host_usage = RequestUsage {
        input_tokens: Some(1000),
        output_tokens: Some(250),
        total_tokens: Some(1250),
        ..RequestUsage::default()
    };
    harness
        .send_observe(
            completed_event("req-known", "acct-1", host_usage),
            Vec::new(),
        )
        .await;

    harness.shutdown().await;
    let guard = state.lock().unwrap();
    assert!(guard.pricing_calls.is_empty());
    assert!(guard.write_calls.is_empty());
}

#[tokio::test(start_paused = true)]
async fn still_writes_tokens_when_pricing_is_not_estimable_and_retries_not_found() {
    let (mut harness, state) = start_session(json!({})).await;
    {
        let mut guard = state.lock().unwrap();
        guard.pricing_result = Some(UsagePricingResult::NotEstimable {
            id: "req-retry".to_owned(),
            reason: "missing_price".to_owned(),
        });
        guard.write_failures_remaining = 1;
    }
    let _ = harness
        .run_request_sse("req-retry", "openai", sample_sse_frames())
        .await;
    harness
        .send_observe(
            completed_event("req-retry", "acct-1", missing_host_usage()),
            Vec::new(),
        )
        .await;

    harness.shutdown().await;
    let guard = state.lock().unwrap();
    assert_eq!(guard.write_calls.len(), 2);
    let UsageRecordChange::Update { tokens, cost, .. } = &guard.write_calls[1].changes[0] else {
        panic!("expected Update");
    };
    assert_eq!(
        tokens.as_ref().unwrap().total_tokens,
        Some(UsageCount(1250))
    );
    assert_eq!(cost, &None);
}

#[tokio::test(start_paused = true)]
async fn disabled_recovery_passes_through_without_reading_body() {
    let (mut harness, state) = start_session(json!({
        "usageRecoveryEnabled": false,
    }))
    .await;
    let (head, delivered) = harness
        .run_request_sse("req-off", "openai", sample_sse_frames())
        .await;
    assert!(matches!(
        head.body,
        MiddlewareResponseBody::PassThrough { .. }
    ));
    assert!(delivered.is_empty());
    assert_eq!(state.lock().unwrap().body_read_count, 0);

    harness
        .send_observe(
            completed_event("req-off", "acct-1", missing_host_usage()),
            Vec::new(),
        )
        .await;
    assert!(state.lock().unwrap().write_calls.is_empty());
    harness.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn account_filter_and_websocket_observation_work_end_to_end() {
    let (mut harness, state) = start_session(json!({
        "usageRecoveryAccountIds": "acct-target",
        "usageRecoveryPricing": false,
    }))
    .await;

    // 不在限定账号内时忽略
    let _ = harness
        .run_request_sse("req-other", "openai", sample_sse_frames())
        .await;
    harness
        .send_observe(
            completed_event("req-other", "acct-ignored", missing_host_usage()),
            Vec::new(),
        )
        .await;
    assert!(state.lock().unwrap().write_calls.is_empty());

    // WebSocket 上游响应帧通过 observer 捕获并在 RequestCompleted 时补写
    let ws_payload = concat!(
        "{\"type\":\"response.completed\",\"response\":{\"id\":\"r_ws\",",
        "\"usage\":{\"input_tokens\":600,\"output_tokens\":90,\"total_tokens\":690}}}",
    );
    harness
        .send_observe(
            ObservationEvent::WebSocketResponse(Box::new(WebSocketResponse {
                event_id: "req-ws:1".to_owned(),
                request_id: "req-ws".to_owned(),
                config_revision: 7,
                operation: "generate".to_owned(),
                protocol: "openai".to_owned(),
                provider: "openai".to_owned(),
                attempt_index: 1,
                sequence: 1,
                payload_included: true,
                requested_model: Some("gpt-5.4".to_owned()),
                account_id: Some("acct-target".to_owned()),
                event_type: Some("response.completed".to_owned()),
            })),
            ws_payload.as_bytes().to_vec(),
        )
        .await;
    harness
        .send_observe(
            completed_event("req-ws", "acct-target", missing_host_usage()),
            Vec::new(),
        )
        .await;

    harness.shutdown().await;
    let guard = state.lock().unwrap();
    assert!(guard.pricing_calls.is_empty());
    assert_eq!(guard.write_calls.len(), 1);
    let UsageRecordChange::Update { id, tokens, cost } = &guard.write_calls[0].changes[0] else {
        panic!("expected Update");
    };
    assert_eq!(id, "req-ws");
    assert_eq!(tokens.as_ref().unwrap().total_tokens, Some(UsageCount(690)));
    assert_eq!(cost, &None);
}

#[tokio::test(start_paused = true)]
async fn recovers_json_document_and_skips_query_operation_and_rejected_outcome() {
    let (mut harness, state) = start_session(json!({
        "usageRecoveryPricing": false,
    }))
    .await;

    // 1. JsonDocument 帧端到端恢复
    let json_payload = br#"{"id":"resp_json","usage":{"input_tokens":88,"output_tokens":12}}"#;
    let (head, delivered) = harness
        .run_request(
            "req-json-doc",
            "openai",
            "generate",
            MiddlewareBodyFraming::JsonDocument,
            vec![json_payload.to_vec()],
        )
        .await;
    assert!(matches!(
        head.body,
        MiddlewareResponseBody::Stream {
            framing: MiddlewareBodyFraming::JsonDocument
        }
    ));
    assert_eq!(delivered, vec![json_payload.to_vec()]);
    harness
        .send_observe(
            completed_event("req-json-doc", "acct-1", missing_host_usage()),
            Vec::new(),
        )
        .await;

    // 2. operation == "query" 直接透传，不读取正文
    let before_reads = state.lock().unwrap().body_read_count;
    let (query_head, _) = harness
        .run_request(
            "req-query",
            "openai",
            "query",
            MiddlewareBodyFraming::JsonDocument,
            vec![json_payload.to_vec()],
        )
        .await;
    assert!(matches!(
        query_head.body,
        MiddlewareResponseBody::PassThrough { .. }
    ));
    assert_eq!(state.lock().unwrap().body_read_count, before_reads);

    // 3. RequestOutcome::Rejected 丢弃缓存且不补写
    let _ = harness
        .run_request_sse("req-rejected", "openai", sample_sse_frames())
        .await;
    let mut rejected = completed_event("req-rejected", "acct-1", missing_host_usage());
    if let ObservationEvent::RequestCompleted(ref mut done) = rejected {
        done.terminal.outcome = RequestOutcome::Rejected;
    }
    harness.send_observe(rejected, Vec::new()).await;

    harness.shutdown().await;
    let guard = state.lock().unwrap();
    assert_eq!(guard.write_calls.len(), 1);
    let UsageRecordChange::Update { id, tokens, .. } = &guard.write_calls[0].changes[0] else {
        panic!("expected Update");
    };
    assert_eq!(id, "req-json-doc");
    assert_eq!(tokens.as_ref().unwrap().total_tokens, Some(UsageCount(100)));
}
