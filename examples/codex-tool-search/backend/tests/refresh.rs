//! 刷新失败：冷启动、超时、到期、无效文档、并发、取消与恢复

use std::time::Duration;

use gateway_plugin_sdk::ErrorCode;
use serde_json::json;
use tokio::time::Instant;

use crate::support::{
    advance,
    catalog::{catalog, declared, entry, with_value},
    configuration,
    host::{Host, Request},
    start,
    world::{Export, Reply, World, header, native},
};

const INTERVAL: u64 = 900;
const TTL: u64 = 3600;
const RETRY: u64 = 30;

fn supported() -> Export {
    native(catalog([entry("model", true)]))
}

fn slow(seconds: u64) -> Export {
    Export::Catalog {
        catalog: catalog([entry("model", true)]),
        observed_age: 0,
        delay: Duration::from_secs(seconds),
    }
}

async fn host_with(export: Export) -> Host {
    let world = World::new(catalog([entry("model", false)])).trusted("official", export);
    start(configuration("official"), world).await
}

async fn is_corrected(host: &Host) -> bool {
    declared(&host.codex().await.json(), "model") == true
}

#[tokio::test(start_paused = true)]
async fn cold_start_failures_keep_host_bytes_without_a_retry_storm() {
    let raw = |status, body: &[u8]| Export::Raw(Reply::json(status, body));
    for export in [
        Export::Hang,
        Export::HangingBody,
        Export::Fault(ErrorCode::Upstream),
        slow(10),
        raw(400, b"{}"),
        raw(429, b"{}"),
        raw(502, b"{}"),
        raw(200, b"not json"),
        raw(200, br#"{"code":500,"message":"x","data":null}"#),
    ] {
        let host = host_with(export).await;
        let original = serde_json::to_vec(&catalog([entry("model", false)])).unwrap();
        let started = Instant::now();
        assert_eq!(host.codex().await.body, original);
        assert!(started.elapsed() <= Duration::from_millis(3_500));
        assert!(host.world.logged("sync.failed"));

        // 退避期内不再访问来源，也不再等待
        let started = Instant::now();
        for _ in 0..20 {
            assert_eq!(host.codex().await.body, original);
        }
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(host.world.export_count(), 1);

        host.world.set_export("official", supported());
        advance(RETRY).await;
        assert!(is_corrected(&host).await);
    }
}

#[tokio::test(start_paused = true)]
async fn retries_back_off_up_to_the_refresh_interval() {
    let host = host_with(Export::Fault(ErrorCode::Upstream)).await;
    for _ in 0..3 * INTERVAL / 10 {
        assert!(!is_corrected(&host).await);
        advance(10).await;
    }
    // 0、30、90、210、450、930、1830 秒，此后每 900 秒一次
    assert_eq!(host.world.export_count(), 7);
}

#[tokio::test(start_paused = true)]
async fn transient_failure_reuses_evidence_only_until_expiry() {
    let host = host_with(supported()).await;
    assert!(is_corrected(&host).await);
    host.world
        .set_export("official", Export::Fault(ErrorCode::Upstream));
    advance(INTERVAL).await;
    assert!(is_corrected(&host).await);
    assert!(host.world.logged("sync.failed"));
    advance(TTL - INTERVAL - 10).await;
    assert!(is_corrected(&host).await);
    advance(20).await;
    assert!(!is_corrected(&host).await);

    host.world.set_export("official", supported());
    advance(INTERVAL).await;
    assert!(is_corrected(&host).await);
}

#[tokio::test(start_paused = true)]
async fn definitive_rejection_discards_evidence_immediately() {
    for revoke in [
        |world: &World| {
            world.set_export("official", Export::Raw(Reply::json(404, b"{}")));
        },
        |world: &World| world.lock().accounts[0].2 = false,
        |world: &World| world.lock().accounts.clear(),
    ] {
        let host = host_with(supported()).await;
        assert!(is_corrected(&host).await);
        revoke(&host.world);
        advance(INTERVAL).await;
        assert!(!is_corrected(&host).await);
    }
}

#[tokio::test(start_paused = true)]
async fn account_facts_failure_is_transient() {
    for hang in [false, true] {
        let host = host_with(supported()).await;
        assert!(is_corrected(&host).await);
        {
            let mut state = host.world.lock();
            state.accounts_hang = hang;
            state.accounts_fault = !hang;
        }
        advance(INTERVAL).await;
        assert!(is_corrected(&host).await);
        assert_eq!(host.world.export_count(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn invalid_documents_never_replace_evidence() {
    // 每份文档都含一条正常的否定声明；整份作废时它不得生效
    let denied = || entry("model", false);
    let duplicated = || catalog([denied(), entry("twin", true), entry("twin", false)]);
    let anonymous = || catalog([denied(), json!({ "supports_search_tool": true })]);
    let cases = [
        (catalog([denied()]), 0, "/data/modelCount", Some(json!(2))),
        (
            catalog([denied()]),
            0,
            "/data/observedAt",
            Some(json!("yesterday")),
        ),
        (
            catalog([denied()]),
            0,
            "/data/observedAt",
            Some(json!(null)),
        ),
        (
            catalog([denied()]),
            0,
            "/data/catalog",
            Some(json!([denied()])),
        ),
        (
            catalog([denied()]),
            0,
            "/data/catalog/models",
            Some(json!({})),
        ),
        (catalog([denied()]), 0, "/code", Some(json!(206))),
        (duplicated(), 0, "", None),
        (anonymous(), 0, "", None),
        // 数量恰好等于可识别条目数时，歧义本身仍使整份作废
        (duplicated(), 0, "/data/modelCount", Some(json!(1))),
        (anonymous(), 0, "/data/modelCount", Some(json!(1))),
        // 观测时间远在未来
        (catalog([denied()]), -7200, "", None),
    ];
    for (index, (document, observed_age, pointer, value)) in cases.into_iter().enumerate() {
        let host = host_with(supported()).await;
        assert!(is_corrected(&host).await);
        advance(INTERVAL).await;
        // 推进时间之后再生成，确保拒绝原因不是文档过期
        let mut envelope = host.world.envelope(&document, observed_age);
        if let Some(value) = value {
            *envelope.pointer_mut(pointer).unwrap() = value;
        }
        let body = serde_json::to_vec(&envelope).unwrap();
        host.world
            .set_export("official", Export::Raw(Reply::json(200, &body)));
        assert!(is_corrected(&host).await, "case {index}");
        assert_eq!(host.world.export_count(), 2, "case {index}");
        assert!(host.world.logged("source.invalid_document"), "case {index}");

        host.world.set_export("official", supported());
        advance(RETRY).await;
        assert!(is_corrected(&host).await);
        assert_eq!(host.world.export_count(), 3, "case {index}");
    }
}

#[tokio::test(start_paused = true)]
async fn oversized_or_undecodable_source_replies_are_not_evidence() {
    let host = host_with(supported()).await;
    let valid = serde_json::to_vec(&host.world.envelope(&catalog([entry("model", true)]), 0));
    let valid = valid.unwrap();
    // 合法文档加空白填充，仅因体积超限而作废
    let mut oversized = valid.clone();
    oversized.resize(8 * 1024 * 1024 + 1, b' ');
    let mut plain_text = Reply::json(200, &valid);
    plain_text.headers = vec![header("content-type", "text/plain")];
    for (reply, accepted) in [
        (Reply::json(200, &valid), true),
        (Reply::json(200, &oversized), false),
        (
            Reply::json(200, &valid).with_header("content-encoding", "gzip"),
            false,
        ),
        (plain_text, false),
    ] {
        let host = host_with(Export::Raw(reply)).await;
        assert_eq!(is_corrected(&host).await, accepted);
        assert_eq!(host.world.logged("source.invalid_document"), !accepted);
    }
}

/// 上一用例的对照：同样的否定声明在文档有效时会生效
#[tokio::test(start_paused = true)]
async fn valid_denial_replaces_previous_evidence() {
    let host = host_with(supported()).await;
    assert!(is_corrected(&host).await);
    host.world
        .set_export("official", native(catalog([entry("model", false)])));
    advance(INTERVAL).await;
    assert!(!is_corrected(&host).await);
}

#[tokio::test(start_paused = true)]
async fn unclear_source_declarations_are_not_evidence() {
    let slugs = ["null", "missing", "text", "number"];
    let original = catalog(slugs.map(|slug| entry(slug, false)));
    let world = World::new(original.clone()).trusted(
        "official",
        native(catalog([
            with_value("null", json!(null)),
            entry("missing", None),
            with_value("text", json!("true")),
            with_value("number", json!(1)),
        ])),
    );
    let host = start(configuration("official"), world).await;
    assert_eq!(host.codex().await.json(), original);
    assert!(host.world.logged("sync.completed"));
}

#[tokio::test(start_paused = true)]
async fn observation_age_counts_against_the_evidence_lifetime() {
    let aged = |observed_age| Export::Catalog {
        catalog: catalog([entry("model", true)]),
        observed_age,
        delay: Duration::ZERO,
    };
    let host = host_with(aged(3600)).await;
    assert!(!is_corrected(&host).await);
    assert!(host.world.logged("source.stale"));

    let host = host_with(aged(3000)).await;
    assert!(is_corrected(&host).await);
    host.world.set_export("official", Export::Hang);
    advance(599).await;
    assert!(is_corrected(&host).await);
    advance(2).await;
    assert!(!is_corrected(&host).await);
}

#[tokio::test(start_paused = true)]
async fn concurrent_cold_requests_share_one_synchronization() {
    let host = host_with(slow(1)).await;
    let pending: Vec<_> = (0..40).map(|_| host.send(Request::default())).collect();
    for call in pending {
        let visible = call.wait().await.unwrap().json();
        assert_eq!(declared(&visible, "model"), true);
    }
    host.verify();
    assert_eq!(host.world.export_count(), 1);
}

#[tokio::test(start_paused = true)]
async fn concurrent_cold_failures_do_not_queue_up() {
    let host = host_with(Export::Hang).await;
    let started = Instant::now();
    let pending: Vec<_> = (0..40).map(|_| host.send(Request::default())).collect();
    for call in pending {
        let visible = call.wait().await.unwrap().json();
        assert_eq!(declared(&visible, "model"), false);
    }
    host.verify();
    assert_eq!(host.world.export_count(), 1);
    assert!(started.elapsed() < Duration::from_secs(4));
}

#[tokio::test(start_paused = true)]
async fn refresh_does_not_block_other_requests_with_live_evidence() {
    let host = host_with(supported()).await;
    assert!(is_corrected(&host).await);
    advance(INTERVAL).await;
    host.world.set_export("official", slow(2));
    let leader = host.send(Request::default());
    advance(1).await;
    let started = Instant::now();
    assert!(is_corrected(&host).await);
    assert!(started.elapsed() < Duration::from_millis(500));
    assert!(leader.wait().await.is_ok());
    assert_eq!(host.world.export_count(), 2);
}

#[tokio::test(start_paused = true)]
async fn cancelled_leader_hands_over_to_a_waiting_request() {
    let host = host_with(slow(1)).await;
    let leader = host.send(Request::default());
    let follower = host.send(Request::default());
    advance(0).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    host.cancel(&leader);
    assert_eq!(leader.wait().await.unwrap_err().code, ErrorCode::Cancelled);
    let visible = follower.wait().await.unwrap().json();
    assert_eq!(declared(&visible, "model"), true);
    host.verify();
    assert_eq!(host.world.export_count(), 2);
    assert!(is_corrected(&host).await);
    assert_eq!(host.world.export_count(), 2);
}

#[tokio::test(start_paused = true)]
async fn partial_failure_keeps_each_source_independent() {
    let world = World::new(catalog([entry("a", false), entry("b", false)]))
        .trusted(
            "first",
            native(catalog([entry("a", true), entry("b", true)])),
        )
        .trusted(
            "second",
            native(catalog([entry("a", true), entry("b", false)])),
        );
    let host = start(configuration("first,second"), world).await;
    let result = host.codex().await.json();
    assert_eq!(declared(&result, "b"), false);
    // 第二来源暂时失败时，其未过期的否决仍然有效
    host.world.set_export("second", Export::Hang);
    advance(INTERVAL).await;
    let result = host.codex().await.json();
    assert_eq!(declared(&result, "a"), true);
    assert_eq!(declared(&result, "b"), false);
    assert!(host.world.logged("sync.incomplete"));
}

#[tokio::test(start_paused = true)]
async fn unresponsive_logging_does_not_hold_the_response() {
    let host = host_with(supported()).await;
    host.world.lock().log_hang = true;
    let started = Instant::now();
    assert!(is_corrected(&host).await);
    assert!(started.elapsed() < Duration::from_secs(1));
}
