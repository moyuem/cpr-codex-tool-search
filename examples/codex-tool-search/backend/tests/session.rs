//! SDK 会话：单次 next、路由隔离、错误透传、分帧、超限、缓存头、重复处理与停用

use std::time::Duration;

use gateway_plugin_sdk::{ErrorCode, PluginFault};
use serde_json::{Value, json};
use tokio::time::Instant;

use crate::support::{
    catalog::{catalog, declared, entry},
    configuration,
    host::{CODEX_URI, Host, Request, Visible},
    start,
    world::{BodyFrame, Reply, World, header, native},
};

const LIMIT: usize = 8 * 1024 * 1024;

async fn host_with(reply: Reply) -> Host {
    let world =
        World::new(Value::Null).trusted("official", native(catalog([entry("model", true)])));
    world.set_downstream(reply);
    start(configuration("official"), world).await
}

fn body() -> Vec<u8> {
    serde_json::to_vec(&catalog([entry("model", false)])).unwrap()
}

/// 响应必须与下游逐字节一致，且没有访问来源
fn assert_untouched(host: &Host, visible: &Visible, reply: &Reply) {
    assert_eq!(visible.status, reply.status);
    assert_eq!(visible.headers, reply.headers);
    assert_eq!(visible.fault, reply.fault);
    let data = |frame: &BodyFrame| match frame {
        BodyFrame::Data(data) => data.clone(),
        BodyFrame::Trailers(_) => Vec::new(),
    };
    let expected: Vec<u8> = reply.frames.iter().flat_map(data).collect();
    assert!(visible.body == expected, "正文不一致");
    assert_eq!(host.world.export_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn request_is_forwarded_once_and_unchanged() {
    let host = host_with(Reply::json(200, &body())).await;
    host.codex().await;
    let state = host.world.lock();
    assert_eq!(state.next_calls, 1);
    let forwarded = &state.next_requests[0];
    assert_eq!(forwarded["method"], "GET");
    assert_eq!(forwarded["uri"], CODEX_URI);
    assert_eq!(forwarded["timeout_ms"], 60_000);
    assert_eq!(forwarded["settings"], json!({ "model_mappings": {} }));
    let names: Vec<_> = forwarded["headers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|header| header["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["authorization", "cookie"]);
}

#[tokio::test(start_paused = true)]
async fn requests_outside_the_codex_catalog_are_isolated() {
    let reply = Reply::json(200, &body());
    let host = host_with(reply.clone()).await;
    let uri = |uri: &str| Request {
        uri: uri.to_owned(),
        ..Request::default()
    };
    let anthropic = Request {
        headers: vec![header("Anthropic-Version", "2023-06-01")],
        ..Request::default()
    };
    let post = Request {
        method: "POST",
        ..Request::default()
    };
    for request in [
        uri("/v1/models"),
        uri("/v1/models?client_version="),
        uri("/v1/models?client_version=%20%09"),
        uri("/v1/models?client_version=1&client_version=2"),
        uri("/v1/models?Client_Version=1"),
        uri("/v1/models/?client_version=1"),
        uri("/v1/models/model?client_version=1"),
        uri("/v1/responses?client_version=1"),
        anthropic,
        post,
    ] {
        let visible = host.request(request).await.unwrap();
        assert_untouched(&host, &visible, &reply);
    }
    for codex in [
        "/v1/models?x=1&client_version=%200.1%20",
        "http://proxy.test/v1/models?client%5Fversion=1",
    ] {
        let visible = host.request(uri(codex)).await.unwrap();
        assert_eq!(declared(&visible.json(), "model"), true, "{codex}");
    }
}

#[tokio::test(start_paused = true)]
async fn downstream_errors_pass_through() {
    let host = host_with(Reply::json(200, &body())).await;
    let fault = PluginFault::new(ErrorCode::Upstream, "下游失败");
    host.world.lock().downstream = Err(fault.clone());
    assert_eq!(host.request(Request::default()).await, Err(fault));
    assert_eq!(host.world.lock().next_calls, 1);
}

#[tokio::test(start_paused = true)]
async fn responses_outside_plain_json_200_are_untouched() {
    let mut html = Reply::json(200, &body());
    html.headers[0] = header("content-type", "text/html");
    let mut untyped = Reply::json(200, &body());
    untyped.headers.remove(0);
    for reply in [
        Reply::json(201, &body()),
        Reply::json(304, b""),
        Reply::json(401, &body()),
        Reply::json(503, &body()),
        Reply::json(200, &body()).with_header("Content-Encoding", "gzip"),
        Reply::json(200, &body()).with_header("content-type", "application/json"),
        html,
        untyped,
    ] {
        let host = host_with(reply.clone()).await;
        assert_untouched(&host, &host.codex().await, &reply);
    }
}

#[tokio::test(start_paused = true)]
async fn split_frames_are_reassembled() {
    let body = body();
    let mut reply = Reply::json(200, b"");
    // 单字节分帧会切断多字节字符与转义序列
    reply.frames = body
        .iter()
        .map(|byte| BodyFrame::Data(vec![*byte]))
        .collect();
    let host = host_with(reply).await;
    let mut expected = catalog([entry("model", false)]);
    expected["models"][0]["supports_search_tool"] = json!(true);
    assert_eq!(host.codex().await.json(), expected);
}

#[tokio::test(start_paused = true)]
async fn mid_body_errors_and_trailers_are_replayed_in_order() {
    let body = body();
    let (first, second) = body.split_at(body.len() / 2);
    let mut broken = Reply::json(200, first);
    broken.fault = Some(PluginFault::new(ErrorCode::Upstream, "读取中断"));
    let host = host_with(broken.clone()).await;
    assert_untouched(&host, &host.codex().await, &broken);

    let mut reply = Reply::json(200, first);
    reply.frames.push_back(BodyFrame::Data(second.to_vec()));
    let trailers = vec![header("x-checksum", "abc"), header("x-checksum", "def")];
    reply
        .frames
        .push_back(BodyFrame::Trailers(trailers.clone()));
    let host = host_with(reply.clone()).await;
    let visible = host.codex().await;
    assert_untouched(&host, &visible, &reply);
    assert_eq!(visible.trailers, trailers);
}

#[tokio::test(start_paused = true)]
async fn oversized_bodies_are_returned_losslessly() {
    let mut large = catalog([entry("model", false)]);
    large["padding"] = json!("x".repeat(LIMIT + 300_000));
    let large = serde_json::to_vec(&large).unwrap();
    let declared_length = large.len().to_string();
    let mut reply = Reply::json(200, b"");
    reply.frames = large
        .chunks(200_000)
        .map(|part| BodyFrame::Data(part.to_vec()))
        .collect();
    for reply in [
        reply
            .clone()
            .with_header("content-length", &declared_length),
        reply,
    ] {
        let host = host_with(reply.clone()).await;
        assert_untouched(&host, &host.codex().await, &reply);
        assert!(host.world.logged("catalog.passthrough"));
    }
}

#[tokio::test(start_paused = true)]
async fn slow_bodies_are_streamed_back_instead_of_failing() {
    let mut reply = Reply::json(200, b"");
    reply.frames = body()
        .chunks(500)
        .map(|part| BodyFrame::Data(part.to_vec()))
        .collect();
    reply.read_delay = Duration::from_secs(7);
    let host = host_with(reply.clone()).await;
    let started = Instant::now();
    assert_untouched(&host, &host.codex().await, &reply);
    assert!(started.elapsed() > Duration::from_secs(10));
}

#[tokio::test(start_paused = true)]
async fn corrected_responses_drop_stale_validators_and_keep_cache_policy() {
    let original = body();
    let reply = Reply::json(200, &original)
        .with_header("Content-Length", &original.len().to_string())
        .with_header("content-length", &original.len().to_string())
        .with_header("ETag", "\"v1\"")
        .with_header("Digest", "sha-256=x")
        .with_header("Content-Digest", "sha-256=:x:")
        .with_header("repr-digest", "sha-256=:x:")
        .with_header("Content-MD5", "x")
        .with_header("vary", "authorization")
        .with_header("x-request-id", "r-1");
    let host = host_with(reply.clone()).await;
    let visible = host.codex().await;
    assert_eq!(declared(&visible.json(), "model"), true);
    let length = visible.body.len().to_string();
    assert_eq!(visible.header("content-length"), [length.as_str()]);
    for stale in [
        "etag",
        "digest",
        "content-digest",
        "repr-digest",
        "content-md5",
    ] {
        assert!(visible.header(stale).is_empty(), "{stale}");
    }
    assert_eq!(visible.header("cache-control"), ["private, no-store"]);
    assert_eq!(visible.header("vary"), ["authorization"]);
    assert_eq!(visible.header("x-request-id"), ["r-1"]);

    // 未改动的响应保留全部校验值
    host.world
        .set_export("official", native(catalog([entry("other", true)])));
    host.world.lock().config_revision = json!(8);
    let visible = host.codex().await;
    assert_eq!(visible.headers, reply.headers);
    assert_eq!(visible.body, original);
}

#[tokio::test(start_paused = true)]
async fn repeated_processing_is_idempotent() {
    let host = host_with(Reply::json(200, &body())).await;
    let once = host.codex().await;
    host.world.set_downstream(Reply::json(200, &once.body));
    assert_eq!(host.codex().await.body, once.body);
}

#[tokio::test(start_paused = true)]
async fn incomplete_configuration_restores_host_behaviour() {
    for configuration in [
        json!({}),
        json!({ "trustedAccountIds": "official" }),
        json!({ "namespaceConfirmed": true, "trustedAccountIds": " , " }),
    ] {
        let reply = Reply::json(200, &body());
        let world =
            World::new(Value::Null).trusted("official", native(catalog([entry("model", true)])));
        world.set_downstream(reply.clone());
        let host = start(configuration, world).await;
        for _ in 0..3 {
            assert_untouched(&host, &host.codex().await, &reply);
        }
        // 只提示一次，避免每个请求都产生日志
        assert_eq!(host.world.lock().logs.len(), 1);
        assert!(host.world.logged("config.inactive"));
    }
}

#[tokio::test(start_paused = true)]
async fn cancellation_during_next_ends_the_call() {
    let host = host_with(Reply::json(200, &body()).delayed(Duration::from_secs(60))).await;
    let call = host.send(Request::default());
    tokio::time::sleep(Duration::from_secs(1)).await;
    host.cancel(&call);
    assert_eq!(call.wait().await.unwrap_err().code, ErrorCode::Cancelled);
    host.verify();
    assert_eq!(host.world.export_count(), 0);
}
