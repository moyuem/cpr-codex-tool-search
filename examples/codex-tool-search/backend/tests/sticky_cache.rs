//! 出站粘性缓存键自动补齐测试：纯函数稳定性/隔离性/保留镜像/保守透传/幂等性，以及完整 outbound RPC 会话

use std::sync::{Arc, Mutex};

use codex_proxy_plugin_tool_search::{
    sticky_cache::is_responses_uri,
    sticky_cache_key::{
        DerivationContext, KeySource, SkipReason, StickyOptions, is_safe_header_value,
        plan_for_json_body, plan_for_json_bytes,
    },
};
use gateway_plugin_sdk::{
    Frame, Message, Stage,
    call::middleware::{
        AccountRelation, HANDLE_METHOD, MiddlewareHeader, NEXT_METHOD, outbound as wire,
    },
};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite, DuplexStream, ReadHalf, WriteHalf};

use crate::support::rpc::RawSession;

fn header(name: &str, value: &str) -> MiddlewareHeader {
    MiddlewareHeader {
        name: name.to_owned(),
        value: value.as_bytes().to_vec(),
    }
}

fn header_value<'a>(headers: &'a [MiddlewareHeader], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|item| item.name.eq_ignore_ascii_case(name))
        .and_then(|item| std::str::from_utf8(&item.value).ok())
}

fn assert_uuid_v5(value: &str) {
    assert_eq!(value.len(), 36, "expected 36-char UUID, got {value}");
    let bytes = value.as_bytes();
    for index in [8, 13, 18, 23] {
        assert_eq!(bytes[index], b'-', "missing hyphen at {index} in {value}");
    }
    for (index, &byte) in bytes.iter().enumerate() {
        if ![8, 13, 18, 23].contains(&index) {
            assert!(
                byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte),
                "non-lowercase hex at {index} in {value}"
            );
        }
    }
    assert_eq!(bytes[14], b'5', "expected UUID version 5 nibble in {value}");
    assert!(
        matches!(bytes[19], b'8' | b'9' | b'a' | b'b'),
        "expected RFC 4122 variant nibble in {value}"
    );
}

fn default_options() -> StickyOptions<'static> {
    StickyOptions {
        inject_body_key: true,
        inject_session_header: true,
        mirror_thread_header: true,
        extra_headers: &[],
    }
}

fn default_context() -> DerivationContext<'static> {
    DerivationContext {
        client_key_id: "ck_tenant_a",
        account_id: "acct_nc_1",
        provider: "openai",
        model: Some("gpt-5.4"),
    }
}

#[test]
fn derived_key_is_stable_across_multi_turn_history_and_valid_uuid_v5() {
    let turn1 = json!({
        "model": "gpt-5.4",
        "instructions": "You are a helpful coding assistant.",
        "stream": false,
        "input": [
            {
                "role": "user",
                "content": [
                    {"type": "input_text", "text": "Refactor the billing module."}
                ]
            }
        ]
    });
    let turn2 = json!({
        "model": "gpt-5.4",
        "instructions": "You are a helpful coding assistant.",
        "stream": true,
        "service_tier": "priority",
        "reasoning": {"effort": "high"},
        "input": [
            {
                "role": "user",
                "content": [
                    {"type": "input_text", "text": "Refactor the billing module."}
                ]
            },
            {
                "role": "assistant",
                "content": [{"type": "output_text", "text": "Inspecting files..."}]
            },
            {
                "type": "function_call_output",
                "call_id": "call_1",
                "output": "ok"
            },
            {
                "role": "user",
                "content": [{"type": "input_text", "text": "Now add unit tests."}]
            }
        ]
    });
    let turn3 = json!({
        "model": "gpt-5.4",
        "instructions": "You are a helpful coding assistant.",
        "input": [
            {
                "role": "system",
                "content": "extra runtime timestamp 2026-12-28T07:00:00Z"
            },
            {
                "role": "user",
                "content": "Refactor the billing module."
            },
            {
                "role": "assistant",
                "content": "Done with tests."
            }
        ]
    });

    let p1 = plan_for_json_body(&[], turn1, default_context(), default_options()).unwrap();
    let p2 = plan_for_json_body(&[], turn2, default_context(), default_options()).unwrap();
    let p3 = plan_for_json_body(&[], turn3, default_context(), default_options()).unwrap();

    assert_eq!(p1.source, KeySource::Derived);
    assert_uuid_v5(&p1.key);
    assert_eq!(p1.key, p2.key);
    assert_eq!(p1.key, p3.key);
}

#[test]
fn derived_key_isolates_caller_account_model_instructions_and_first_user() {
    let base_body = json!({
        "model": "gpt-5.4",
        "instructions": "System A",
        "input": [{"role": "user", "content": "Hello A"}]
    });
    let base = plan_for_json_body(&[], base_body.clone(), default_context(), default_options())
        .unwrap()
        .key;

    let diff_client = plan_for_json_body(
        &[],
        base_body.clone(),
        DerivationContext {
            client_key_id: "ck_tenant_b",
            ..default_context()
        },
        default_options(),
    )
    .unwrap()
    .key;
    assert_ne!(base, diff_client);

    let diff_account = plan_for_json_body(
        &[],
        base_body.clone(),
        DerivationContext {
            account_id: "acct_nc_2",
            ..default_context()
        },
        default_options(),
    )
    .unwrap()
    .key;
    assert_ne!(base, diff_account);

    let diff_model = plan_for_json_body(
        &[],
        json!({
            "model": "gpt-5.4-mini",
            "instructions": "System A",
            "input": [{"role": "user", "content": "Hello A"}]
        }),
        default_context(),
        default_options(),
    )
    .unwrap()
    .key;
    assert_ne!(base, diff_model);

    let diff_instructions = plan_for_json_body(
        &[],
        json!({
            "model": "gpt-5.4",
            "instructions": "System B",
            "input": [{"role": "user", "content": "Hello A"}]
        }),
        default_context(),
        default_options(),
    )
    .unwrap()
    .key;
    assert_ne!(base, diff_instructions);

    let diff_user = plan_for_json_body(
        &[],
        json!({
            "model": "gpt-5.4",
            "instructions": "System A",
            "input": [{"role": "user", "content": "Hello B"}]
        }),
        default_context(),
        default_options(),
    )
    .unwrap()
    .key;
    assert_ne!(base, diff_user);

    // 缺少 client_key_id 时退化为 authorization 摘要，同样区分不同调用方
    let auth_a = plan_for_json_body(
        &[header("authorization", "Bearer secret-a")],
        base_body.clone(),
        DerivationContext {
            client_key_id: "",
            ..default_context()
        },
        default_options(),
    )
    .unwrap()
    .key;
    let auth_b = plan_for_json_body(
        &[header("authorization", "Bearer secret-b")],
        base_body,
        DerivationContext {
            client_key_id: "",
            ..default_context()
        },
        default_options(),
    )
    .unwrap()
    .key;
    assert_ne!(auth_a, auth_b);
    assert_ne!(auth_a, base);
}

#[test]
fn preserves_existing_keys_mirrors_missing_targets_and_sanitizes_unsafe_values() {
    // 1. 已有 prompt_cache_key：不改正文，仅补齐缺失 session-id / thread-id
    let body = json!({
        "model": "gpt-5.4",
        "prompt_cache_key": "existing-pck-123",
        "input": "hello"
    });
    let plan = plan_for_json_body(&[], body, default_context(), default_options()).unwrap();
    assert_eq!(plan.source, KeySource::Existing);
    assert_eq!(plan.key, "existing-pck-123");
    assert!(plan.rewritten_body.is_none());
    assert_eq!(
        plan.headers_to_set,
        vec![
            ("session-id".to_owned(), b"existing-pck-123".to_vec()),
            ("thread-id".to_owned(), b"existing-pck-123".to_vec()),
        ]
    );

    // 2. 已有别名头 conversation_id：不覆盖原头，补齐 prompt_cache_key、session-id 与 thread-id
    let plan = plan_for_json_body(
        &[header("conversation_id", "conv-xyz-789")],
        json!({"model": "gpt-5.4", "input": "hi"}),
        default_context(),
        default_options(),
    )
    .unwrap();
    assert_eq!(plan.source, KeySource::Existing);
    assert_eq!(plan.key, "conv-xyz-789");
    let rewritten: Value = serde_json::from_slice(plan.rewritten_body.as_ref().unwrap()).unwrap();
    assert_eq!(rewritten["prompt_cache_key"], "conv-xyz-789");
    assert_eq!(
        plan.headers_to_set,
        vec![
            ("session-id".to_owned(), b"conv-xyz-789".to_vec()),
            ("thread-id".to_owned(), b"conv-xyz-789".to_vec()),
        ]
    );

    // 3. 既有正文 prompt_cache_key 含换行/控制字符：绝不覆盖原正文，且镜像到头时改用安全 UUIDv5
    let unsafe_body = json!({
        "model": "gpt-5.4",
        "prompt_cache_key": "bad\r\nx-injected: evil",
        "input": "hi"
    });
    let plan = plan_for_json_body(&[], unsafe_body, default_context(), default_options()).unwrap();
    assert_eq!(plan.source, KeySource::Existing);
    assert!(plan.rewritten_body.is_none());
    assert!(is_safe_header_value(&plan.key));
    assert_uuid_v5(&plan.key);
    assert!(!plan.key.contains('\r') && !plan.key.contains('\n'));
}

#[test]
fn conservatively_skips_unsafe_or_unanchored_payloads() {
    // 非空 previous_response_id
    assert_eq!(
        plan_for_json_body(
            &[],
            json!({
                "model": "gpt-5.4",
                "previous_response_id": "resp_prev_1",
                "instructions": "sys",
                "input": "hi"
            }),
            default_context(),
            default_options(),
        )
        .unwrap_err(),
        SkipReason::PreviousResponseId
    );

    // 空 input 且无 instructions
    assert_eq!(
        plan_for_json_body(
            &[],
            json!({"model": "gpt-5.4", "input": []}),
            default_context(),
            default_options(),
        )
        .unwrap_err(),
        SkipReason::NoAnchor
    );

    // 纯图片首条 user 消息且无 instructions
    assert_eq!(
        plan_for_json_body(
            &[],
            json!({
                "model": "gpt-5.4",
                "input": [{
                    "role": "user",
                    "content": [{"type": "input_image", "image_url": "data:image/png;base64,AAAA"}]
                }]
            }),
            default_context(),
            default_options(),
        )
        .unwrap_err(),
        SkipReason::NoAnchor
    );

    // 非对象 JSON
    assert_eq!(
        plan_for_json_body(
            &[],
            json!(["not", "object"]),
            default_context(),
            default_options()
        )
        .unwrap_err(),
        SkipReason::NotJsonObject
    );

    // 既无 client_key_id 也无 authorization
    assert_eq!(
        plan_for_json_body(
            &[],
            json!({"model": "gpt-5.4", "instructions": "sys", "input": "hi"}),
            DerivationContext {
                client_key_id: "",
                ..default_context()
            },
            default_options(),
        )
        .unwrap_err(),
        SkipReason::NoCallerIdentity
    );
}

#[test]
fn planning_is_idempotent_on_already_rewritten_request() {
    let original = json!({
        "model": "gpt-5.4",
        "instructions": "Keep stable.",
        "input": [{"role": "user", "content": "Start"}]
    });
    let first = plan_for_json_body(&[], original, default_context(), default_options()).unwrap();
    assert!(first.has_changes());
    let rewritten_value: Value =
        serde_json::from_slice(first.rewritten_body.as_ref().unwrap()).unwrap();
    let new_headers: Vec<MiddlewareHeader> = first
        .headers_to_set
        .iter()
        .map(|(name, value)| MiddlewareHeader {
            name: name.clone(),
            value: value.clone(),
        })
        .collect();

    let second = plan_for_json_body(
        &new_headers,
        rewritten_value,
        default_context(),
        default_options(),
    )
    .unwrap();
    assert_eq!(second.key, first.key);
    assert!(!second.has_changes());
    assert!(second.rewritten_body.is_none());
    assert!(second.headers_to_set.is_empty());
}

#[test]
fn responses_uri_matching_normalizes_host_query_and_trailing_slash() {
    assert!(is_responses_uri("https://example.test/v1/responses"));
    assert!(is_responses_uri(
        "https://example.test/responses?stream=false"
    ));
    assert!(is_responses_uri("/v1/responses/"));
    assert!(is_responses_uri("/responses"));
    assert!(!is_responses_uri(
        "https://example.test/v1/chat/completions"
    ));
    assert!(!is_responses_uri("https://example.test/v1/models"));
    assert!(!is_responses_uri("https://example.test/v1/my_responses"));
}

#[test]
fn byte_preserving_injection_keeps_key_order_whitespace_and_handles_null_blank_and_empty_objects() {
    // 1. 缺失 prompt_cache_key：按字节保留外层与嵌套 tools/input 顺序、空白、数字格式与转义
    let raw = r#"{ "z_last": 1.500, "model": "gpt-5.4", "instructions": "Sys \u00e9", "tools": [{"name":"b","parameters":{"z":1,"a":2}}], "input": [{"role": "user", "content": "Hello"}] }"#;
    let plan =
        plan_for_json_bytes(&[], raw.as_bytes(), default_context(), default_options()).unwrap();
    assert_eq!(plan.source, KeySource::Derived);
    let rewritten = String::from_utf8(plan.rewritten_body.unwrap()).unwrap();
    let expected = raw.replace(
        r#"{"role": "user", "content": "Hello"}] }"#,
        &format!(
            r#"{{"role": "user", "content": "Hello"}}],"prompt_cache_key":"{}" }}"#,
            plan.key
        ),
    );
    assert_eq!(rewritten, expected);

    // 2. prompt_cache_key 为 null 或空白字符串：仅替换值本身
    for raw in [
        r#"{ "z": 1, "prompt_cache_key" :  null , "model": "gpt-5.4", "instructions": "Sys" }"#,
        r#"{ "z": 1, "prompt_cache_key" :  "   " , "model": "gpt-5.4", "instructions": "Sys" }"#,
    ] {
        let plan =
            plan_for_json_bytes(&[], raw.as_bytes(), default_context(), default_options()).unwrap();
        let rewritten = String::from_utf8(plan.rewritten_body.unwrap()).unwrap();
        let parsed: Value = serde_json::from_str(&rewritten).unwrap();
        assert_eq!(parsed["prompt_cache_key"], plan.key);
        assert!(rewritten.starts_with(r#"{ "z": 1, "prompt_cache_key" :  ""#));
        assert!(rewritten.ends_with(r#" , "model": "gpt-5.4", "instructions": "Sys" }"#));
    }

    // 3. 空对象 {} 配合既有头：无前导逗号插入
    let empty_plan = plan_for_json_bytes(
        &[header("session-id", "sess-empty-obj")],
        b"{  }",
        default_context(),
        default_options(),
    )
    .unwrap();
    assert_eq!(
        String::from_utf8(empty_plan.rewritten_body.unwrap()).unwrap(),
        r#"{  "prompt_cache_key":"sess-empty-obj"}"#
    );
}

#[test]
fn oversized_existing_keys_normalize_consistently_and_extra_headers_act_as_source() {
    // 1. >128B 正文 prompt_cache_key：绝不覆盖正文，且镜像头用其确定性 UUIDv5（而非无关派生键）
    let long_key = "k".repeat(200);
    let body = json!({
        "model": "gpt-5.4",
        "prompt_cache_key": long_key,
        "instructions": "sys",
        "input": "hello"
    });
    let plan_a =
        plan_for_json_body(&[], body.clone(), default_context(), default_options()).unwrap();
    let plan_b = plan_for_json_body(
        &[],
        body,
        DerivationContext {
            client_key_id: "other-tenant",
            account_id: "other-acct",
            ..default_context()
        },
        default_options(),
    )
    .unwrap();
    assert_eq!(plan_a.source, KeySource::Existing);
    assert!(plan_a.rewritten_body.is_none());
    assert_uuid_v5(&plan_a.key);
    // 来自同一既有长键的归一化结果与上下文无关，说明没有退化为无关派生键
    assert_eq!(plan_a.key, plan_b.key);

    // 2. 配置的 extra_headers（如 prompt-cache-key）作为既有键来源对称识别
    let extras = vec!["prompt-cache-key".to_owned()];
    let options = StickyOptions {
        extra_headers: &extras,
        ..default_options()
    };
    let plan = plan_for_json_body(
        &[header("prompt-cache-key", "pck-from-extra-hdr")],
        json!({"model": "gpt-5.4", "instructions": "sys", "input": "hi"}),
        default_context(),
        options,
    )
    .unwrap();
    assert_eq!(plan.source, KeySource::Existing);
    assert_eq!(plan.key, "pck-from-extra-hdr");
    let rewritten: Value = serde_json::from_slice(plan.rewritten_body.as_ref().unwrap()).unwrap();
    assert_eq!(rewritten["prompt_cache_key"], "pck-from-extra-hdr");
    assert_eq!(
        plan.headers_to_set,
        vec![
            ("session-id".to_owned(), b"pck-from-extra-hdr".to_vec()),
            ("thread-id".to_owned(), b"pck-from-extra-hdr".to_vec()),
        ]
    );

    // 3. client_metadata / metadata.session_id 与多段 input_text / UTF-8 截断
    let meta_plan = plan_for_json_body(
        &[],
        json!({
            "model": "gpt-5.4",
            "metadata": { "session_id": "meta-sess-42" }
        }),
        default_context(),
        default_options(),
    )
    .unwrap();
    assert_eq!(meta_plan.source, KeySource::Existing);
    assert_eq!(meta_plan.key, "meta-sess-42");

    let long_utf8 = "中".repeat(4000); // 12000 bytes > 8192B cap
    let p_long = plan_for_json_body(
        &[],
        json!({
            "model": "gpt-5.4",
            "input": [{
                "role": "user",
                "content": [
                    {"type": "input_text", "text": long_utf8},
                    {"type": "text", "text": "tail-ignored-past-cap"}
                ]
            }]
        }),
        default_context(),
        default_options(),
    )
    .unwrap();
    assert_eq!(p_long.source, KeySource::Derived);
    assert_uuid_v5(&p_long.key);
}

#[derive(Default)]
struct OutboundHostState {
    next_calls: usize,
    logs: Vec<(String, Value)>,
}

struct OutboundHarness<R, W> {
    rpc: RawSession<R, W>,
    state: Arc<Mutex<OutboundHostState>>,
}

type DuplexOutboundHarness = OutboundHarness<ReadHalf<DuplexStream>, WriteHalf<DuplexStream>>;

async fn start_outbound_session(
    configuration: Value,
) -> (DuplexOutboundHarness, Arc<Mutex<OutboundHostState>>) {
    let rpc = RawSession::start(configuration).await;
    let state = Arc::new(Mutex::new(OutboundHostState::default()));
    (
        OutboundHarness {
            rpc,
            state: Arc::clone(&state),
        },
        state,
    )
}

impl<R, W> OutboundHarness<R, W>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    async fn run_outbound(
        &mut self,
        call_head: wire::CallHead,
        body: Vec<u8>,
    ) -> (wire::RequestHead, Vec<u8>) {
        let call_id = self.rpc.next_call_id();
        let mut context = RawSession::<R, W>::call_context(
            call_id,
            Stage::Outbound,
            30_000,
            false,
            call_head.metadata.request_id.clone(),
        );
        context.attempt_id = Some(format!("attempt-{call_id}"));
        context.account_id = Some(call_head.metadata.account_id.clone());
        context.credential_revision = Some(1);
        self.rpc
            .send(&Frame {
                message: Message::Call {
                    id: call_id,
                    method: HANDLE_METHOD.to_owned(),
                    context,
                    params: serde_json::to_value(call_head).unwrap(),
                },
                payload: body,
            })
            .await;

        loop {
            let frame = self.rpc.recv().await;
            match frame.message {
                Message::Callback {
                    id, method, params, ..
                } => match method.as_str() {
                    NEXT_METHOD => {
                        self.state.lock().unwrap().next_calls += 1;
                        self.rpc.reply_ok(id, params, frame.payload).await;
                    }
                    "host.log" => {
                        let event = params["event"].as_str().unwrap_or_default().to_owned();
                        self.state.lock().unwrap().logs.push((event, params));
                        self.rpc.reply_log_recorded(id).await;
                    }
                    other => panic!("unexpected outbound callback: {other}"),
                },
                Message::Suspend { .. } | Message::CallbackConsumed { .. } => {}
                Message::Resume { id, epoch } => self.rpc.reply_resumed(id, epoch).await,
                Message::Result { id, result } if id == call_id => {
                    let head: wire::RequestHead = serde_json::from_value(result).unwrap();
                    return (head, frame.payload);
                }
                Message::Error { id, error } if id == call_id => {
                    panic!("unexpected outbound middleware error: {error:?}");
                }
                other => panic!("unexpected frame during outbound call: {other:?}"),
            }
        }
    }

    async fn shutdown(self) {
        self.rpc.shutdown().await;
    }
}

fn sample_call(
    target: wire::Target,
    headers: Vec<MiddlewareHeader>,
    account_id: &str,
) -> wire::CallHead {
    wire::CallHead {
        request: wire::RequestHead { target, headers },
        metadata: wire::Metadata {
            request_id: "req-outbound-1".to_owned(),
            client_key_id: "ck-outbound-1".to_owned(),
            account_group_ids: vec!["grp-1".to_owned()],
            provider: "openai".to_owned(),
            model: Some("gpt-5.4".to_owned()),
            account_id: account_id.to_owned(),
            account_relation: AccountRelation::Unknown,
            attempt_index: 1,
        },
    }
}

#[tokio::test]
async fn outbound_disabled_passes_through_without_modification() {
    let (mut harness, state) = start_outbound_session(json!({})).await;
    let body = serde_json::to_vec(&json!({
        "model": "gpt-5.4",
        "instructions": "sys",
        "input": "hello"
    }))
    .unwrap();
    let head = sample_call(
        wire::Target::Http {
            method: "POST".into(),
            uri: "https://upstream.test/v1/responses".into(),
        },
        vec![header("content-type", "application/json")],
        "acct-target",
    );
    let (out_head, out_body) = harness.run_outbound(head.clone(), body.clone()).await;
    harness.shutdown().await;

    assert_eq!(state.lock().unwrap().next_calls, 1);
    assert_eq!(out_head, head.request);
    assert_eq!(out_body, body);
}

#[tokio::test]
async fn outbound_injects_body_key_updates_content_length_mirrors_extra_headers_and_redacts_logs() {
    let (mut harness, state) = start_outbound_session(json!({
        "stickyCacheEnabled": true,
        "stickyCacheAccountIds": "acct-target",
        "stickyCacheExtraHeaders": "session_id,conversation_id,x-session-id"
    }))
    .await;
    let body = serde_json::to_vec(&json!({
        "model": "gpt-5.4",
        "instructions": "secret-prompt-instructions",
        "stream": false,
        "input": [{"role": "user", "content": "secret-user-content"}]
    }))
    .unwrap();
    let head = sample_call(
        wire::Target::Http {
            method: "POST".into(),
            uri: "https://upstream.test/v1/responses".into(),
        },
        vec![
            header("content-type", "application/json; charset=utf-8"),
            header("content-length", &body.len().to_string()),
            header("content-md5", "stale-md5"),
            header("digest", "sha-256=stale"),
            header("authorization", "Bearer super-secret-token"),
            // 预先存在的额外头不应被覆盖
            header("x-session-id", "keep-existing-x-session"),
        ],
        "acct-target",
    );

    let (out_head, out_body) = harness.run_outbound(head, body).await;
    harness.shutdown().await;

    assert_eq!(state.lock().unwrap().next_calls, 1);
    let parsed: Value = serde_json::from_slice(&out_body).unwrap();
    let injected_key = parsed["prompt_cache_key"].as_str().unwrap();
    assert_eq!(injected_key, "keep-existing-x-session");
    assert_eq!(
        header_value(&out_head.headers, "session-id"),
        Some("keep-existing-x-session")
    );
    assert_eq!(
        header_value(&out_head.headers, "thread-id"),
        Some("keep-existing-x-session")
    );
    assert_eq!(
        header_value(&out_head.headers, "session_id"),
        Some("keep-existing-x-session")
    );
    assert_eq!(
        header_value(&out_head.headers, "conversation_id"),
        Some("keep-existing-x-session")
    );
    assert_eq!(
        header_value(&out_head.headers, "x-session-id"),
        Some("keep-existing-x-session")
    );
    assert_eq!(
        header_value(&out_head.headers, "content-length"),
        Some(out_body.len().to_string().as_str())
    );
    assert!(header_value(&out_head.headers, "content-md5").is_none());
    assert!(header_value(&out_head.headers, "digest").is_none());

    // 确认诊断日志不含任何敏感原文
    let logs = &state.lock().unwrap().logs;
    assert!(
        logs.iter()
            .any(|(event, _)| event == "sticky_cache.applied")
    );
    let serialized_logs = serde_json::to_string(logs).unwrap();
    for secret in [
        "keep-existing-x-session",
        "super-secret-token",
        "secret-prompt-instructions",
        "secret-user-content",
        "acct-target",
    ] {
        assert!(
            !serialized_logs.contains(secret),
            "log leaked sensitive value {secret}: {serialized_logs}"
        );
    }
}

#[tokio::test]
async fn outbound_derives_key_when_missing_and_skips_non_target_websocket_get_and_other_paths() {
    let (mut harness, state) = start_outbound_session(json!({
        "stickyCacheEnabled": true,
        "stickyCacheAccountIds": "acct-target"
    }))
    .await;

    let body = serde_json::to_vec(&json!({
        "model": "gpt-5.4",
        "instructions": "System prompt",
        "stream": false,
        "input": [{"role": "user", "content": "Hello"}]
    }))
    .unwrap();

    // 1. 命中目标账号 + 无既有键 -> 派生 UUIDv5 并写入正文与头（无 Content-Length 时不强加）
    let (out_head, out_body) = harness
        .run_outbound(
            sample_call(
                wire::Target::Http {
                    method: "POST".into(),
                    uri: "https://upstream.test/v1/responses".into(),
                },
                vec![header("content-type", "application/json")],
                "acct-target",
            ),
            body.clone(),
        )
        .await;
    let parsed: Value = serde_json::from_slice(&out_body).unwrap();
    let derived_key = parsed["prompt_cache_key"].as_str().unwrap();
    assert_uuid_v5(derived_key);
    assert_eq!(
        header_value(&out_head.headers, "session-id"),
        Some(derived_key)
    );
    assert_eq!(
        header_value(&out_head.headers, "thread-id"),
        Some(derived_key)
    );
    assert!(header_value(&out_head.headers, "content-length").is_none());

    // 2. 非目标账号 -> 透传
    let other_acct = sample_call(
        wire::Target::Http {
            method: "POST".into(),
            uri: "https://upstream.test/v1/responses".into(),
        },
        vec![header("content-type", "application/json")],
        "acct-other",
    );
    let (res_head, res_body) = harness.run_outbound(other_acct.clone(), body.clone()).await;
    assert_eq!(res_head, other_acct.request);
    assert_eq!(res_body, body);

    // 3. WebSocket 目标 -> 透传
    let ws_call = sample_call(
        wire::Target::WebSocket {
            uri: "wss://upstream.test/v1/responses".into(),
        },
        vec![],
        "acct-target",
    );
    let (res_head, res_body) = harness.run_outbound(ws_call.clone(), body.clone()).await;
    assert_eq!(res_head, ws_call.request);
    assert_eq!(res_body, body);

    // 4. GET 请求 -> 透传
    let get_call = sample_call(
        wire::Target::Http {
            method: "GET".into(),
            uri: "https://upstream.test/v1/responses".into(),
        },
        vec![header("content-type", "application/json")],
        "acct-target",
    );
    let (res_head, res_body) = harness.run_outbound(get_call.clone(), body.clone()).await;
    assert_eq!(res_head, get_call.request);
    assert_eq!(res_body, body);

    // 5. 非 /responses 路径 -> 透传
    let chat_call = sample_call(
        wire::Target::Http {
            method: "POST".into(),
            uri: "https://upstream.test/v1/chat/completions".into(),
        },
        vec![header("content-type", "application/json")],
        "acct-target",
    );
    let (res_head, res_body) = harness.run_outbound(chat_call.clone(), body.clone()).await;
    assert_eq!(res_head, chat_call.request);
    assert_eq!(res_body, body);

    harness.shutdown().await;
    assert_eq!(state.lock().unwrap().next_calls, 5);
}

#[tokio::test]
async fn outbound_preserves_compressed_non_json_invalid_json_and_oversized_bodies() {
    let (mut harness, state) = start_outbound_session(json!({
        "stickyCacheEnabled": true,
        "stickyCacheExtraHeaders": "session_id"
    }))
    .await;

    // 1. gzip 压缩体 + 已有 session-id -> 不破坏压缩字节，仅镜像 thread-id 与 session_id
    let gzip_bytes = vec![0x1f, 0x8b, 0x08, 0x00, 0xde, 0xad, 0xbe, 0xef];
    let gzip_call = sample_call(
        wire::Target::Http {
            method: "POST".into(),
            uri: "https://upstream.test/v1/responses".into(),
        },
        vec![
            header("content-type", "application/json"),
            header("content-encoding", "gzip"),
            header("content-length", &gzip_bytes.len().to_string()),
            header("session-id", "sess-gzip-1"),
        ],
        "acct-target",
    );
    let (out_head, out_body) = harness.run_outbound(gzip_call, gzip_bytes.clone()).await;
    assert_eq!(out_body, gzip_bytes);
    assert_eq!(
        header_value(&out_head.headers, "session-id"),
        Some("sess-gzip-1")
    );
    assert_eq!(
        header_value(&out_head.headers, "thread-id"),
        Some("sess-gzip-1")
    );
    assert_eq!(
        header_value(&out_head.headers, "session_id"),
        Some("sess-gzip-1")
    );
    assert_eq!(
        header_value(&out_head.headers, "content-length"),
        Some(gzip_bytes.len().to_string().as_str())
    );

    // 2. zstd 压缩体 + 无既有头 -> 原样透传
    let zstd_bytes = vec![0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x11];
    let zstd_call = sample_call(
        wire::Target::Http {
            method: "POST".into(),
            uri: "https://upstream.test/v1/responses".into(),
        },
        vec![
            header("content-type", "application/json"),
            header("content-encoding", "zstd"),
        ],
        "acct-target",
    );
    let (out_head, out_body) = harness
        .run_outbound(zstd_call.clone(), zstd_bytes.clone())
        .await;
    assert_eq!(out_head, zstd_call.request);
    assert_eq!(out_body, zstd_bytes);

    // 3. 非 JSON Content-Type -> 原样透传
    let plain_body = b"plain-text".to_vec();
    let plain_call = sample_call(
        wire::Target::Http {
            method: "POST".into(),
            uri: "https://upstream.test/v1/responses".into(),
        },
        vec![header("content-type", "text/plain")],
        "acct-target",
    );
    let (out_head, out_body) = harness
        .run_outbound(plain_call.clone(), plain_body.clone())
        .await;
    assert_eq!(out_head, plain_call.request);
    assert_eq!(out_body, plain_body);

    // 4. 非法 JSON 正文 -> 原样透传不报错，记录 sticky_cache.passthrough
    let broken_body = b"{not-json".to_vec();
    let broken_call = sample_call(
        wire::Target::Http {
            method: "POST".into(),
            uri: "https://upstream.test/v1/responses".into(),
        },
        vec![header("content-type", "application/json")],
        "acct-target",
    );
    let (out_head, out_body) = harness
        .run_outbound(broken_call.clone(), broken_body.clone())
        .await;
    assert_eq!(out_head, broken_call.request);
    assert_eq!(out_body, broken_body);

    // 5. 超 8 MiB 正文 -> 原样透传不解析
    let huge_body = vec![b' '; 8 * 1024 * 1024 + 1];
    let huge_call = sample_call(
        wire::Target::Http {
            method: "POST".into(),
            uri: "https://upstream.test/v1/responses".into(),
        },
        vec![header("content-type", "application/json")],
        "acct-target",
    );
    let (out_head, out_body) = harness
        .run_outbound(huge_call.clone(), huge_body.clone())
        .await;
    assert_eq!(out_head, huge_call.request);
    assert_eq!(out_body.len(), huge_body.len());

    harness.shutdown().await;
    assert_eq!(state.lock().unwrap().next_calls, 5);
    assert!(
        state
            .lock()
            .unwrap()
            .logs
            .iter()
            .any(|(event, _)| event == "sticky_cache.passthrough")
    );
}

#[tokio::test]
async fn outbound_collapses_duplicate_blank_headers_and_respects_injection_toggles() {
    // 1. 两个空白 session-id 头在补齐时合并为单个非空头，不残留空白重复头
    let (mut harness, _state) = start_outbound_session(json!({
        "stickyCacheEnabled": true
    }))
    .await;
    let body = br#"{"model":"gpt-5.4","instructions":"sys","input":"hi"}"#.to_vec();
    let head = sample_call(
        wire::Target::Http {
            method: "POST".into(),
            uri: "https://upstream.test/v1/responses".into(),
        },
        vec![
            header("content-type", "application/json"),
            header("session-id", ""),
            header("Session-Id", "   "),
        ],
        "acct-any",
    );
    let (out_head, out_body) = harness.run_outbound(head, body).await;
    harness.shutdown().await;
    let parsed: Value = serde_json::from_slice(&out_body).unwrap();
    let key = parsed["prompt_cache_key"].as_str().unwrap();
    let session_headers: Vec<&[u8]> = out_head
        .headers
        .iter()
        .filter(|h| h.name.eq_ignore_ascii_case("session-id"))
        .map(|h| h.value.as_slice())
        .collect();
    assert_eq!(session_headers, vec![key.as_bytes()]);

    // 2. 关闭 body / thread 补写，仅补齐 session-id 头时原样保留正文
    let (mut harness, _state) = start_outbound_session(json!({
        "stickyCacheEnabled": true,
        "stickyCacheInjectBodyKey": false,
        "stickyCacheInjectSessionHeader": true,
        "stickyCacheMirrorThreadHeader": false
    }))
    .await;
    let body = br#"{"z":1,"model":"gpt-5.4","instructions":"sys","input":"hi"}"#.to_vec();
    let head = sample_call(
        wire::Target::Http {
            method: "POST".into(),
            uri: "https://upstream.test/v1/responses".into(),
        },
        vec![header("content-type", "application/json")],
        "acct-any",
    );
    let (out_head, out_body) = harness.run_outbound(head, body.clone()).await;
    harness.shutdown().await;
    assert_eq!(out_body, body);
    assert!(header_value(&out_head.headers, "session-id").is_some());
    assert!(header_value(&out_head.headers, "thread-id").is_none());
}
