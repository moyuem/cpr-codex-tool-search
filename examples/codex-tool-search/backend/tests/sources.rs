//! 来源和隔离：冲突否决、不同密钥的可见集合、配置变化后的重新取证

use serde_json::json;

use crate::support::{
    catalog::{catalog, declared, entry},
    configuration,
    host::Request,
    start,
    world::{Export, World, native},
};

#[tokio::test(start_paused = true)]
async fn explicit_disagreement_between_trusted_sources_vetoes() {
    let world = World::new(catalog([
        entry("agreed", false),
        entry("disputed", false),
        entry("single", false),
    ]))
    .trusted(
        "first",
        native(catalog([
            entry("agreed", true),
            entry("disputed", true),
            entry("single", true),
        ])),
    )
    .trusted(
        "second",
        native(catalog([
            entry("agreed", true),
            entry("disputed", false),
            entry("single", None),
        ])),
    );
    let host = start(configuration("first, second"), world).await;
    let result = host.codex().await.json();
    assert_eq!(declared(&result, "agreed"), true);
    assert_eq!(declared(&result, "disputed"), false);
    assert_eq!(declared(&result, "single"), true);
}

#[tokio::test(start_paused = true)]
async fn caller_catalogs_never_mix_and_never_become_evidence() {
    // 调用方甲的目录声明 unproven 为 true，不能据此影响调用方乙
    let first = catalog([entry("shared", false), entry("unproven", true)]);
    let second = catalog([entry("unproven", false), entry("shared", None)]);
    let world = World::new(first.clone()).trusted(
        "official",
        native(catalog([entry("shared", true), entry("hidden", true)])),
    );
    let host = start(configuration("official"), world).await;

    let mut expected = first;
    expected["models"][0]["supports_search_tool"] = json!(true);
    assert_eq!(host.codex().await.json(), expected);

    host.world.set_catalog(&second);
    let mut expected = second;
    expected["models"][1]["supports_search_tool"] = json!(true);
    assert_eq!(host.codex().await.json(), expected);
    assert_eq!(host.world.export_count(), 1);
}

#[tokio::test(start_paused = true)]
async fn configuration_change_discards_previous_evidence() {
    let original = catalog([entry("model", false)]);
    let world =
        World::new(original.clone()).trusted("official", native(catalog([entry("model", true)])));
    let host = start(configuration("official"), world).await;
    assert_eq!(declared(&host.codex().await.json(), "model"), true);

    // 凭据替换后来源暂不可用：旧身份取得的证据不得沿用
    host.world.lock().config_revision = json!(8);
    host.world.set_export(
        "official",
        Export::Raw(crate::support::world::Reply::json(503, b"{}")),
    );
    assert_eq!(host.codex().await.json(), original);

    // 再次变更后立即重新取证，不受此前退避影响
    host.world.lock().config_revision = json!(9);
    host.world
        .set_export("official", native(catalog([entry("model", true)])));
    assert_eq!(declared(&host.codex().await.json(), "model"), true);
    assert_eq!(host.world.export_count(), 3);
}

#[tokio::test(start_paused = true)]
async fn unavailable_settings_disable_correction() {
    let original = catalog([entry("model", false)]);
    let world =
        World::new(original.clone()).trusted("official", native(catalog([entry("model", true)])));
    let host = start(configuration("official"), world).await;
    host.world.lock().config_revision = json!(null);
    assert_eq!(host.codex().await.json(), original);
    host.world.lock().config_revision = json!(1);
    host.world.lock().mappings = json!(null);
    assert_eq!(host.codex().await.json(), original);
    assert_eq!(host.world.export_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn disabled_or_missing_accounts_are_not_read() {
    let original = catalog([entry("model", false)]);
    let world =
        World::new(original.clone()).trusted("disabled", native(catalog([entry("model", true)])));
    world.lock().accounts[0].2 = false;
    let host = start(configuration("disabled,missing"), world).await;
    assert_eq!(host.codex().await.json(), original);
    assert_eq!(host.world.export_count(), 0);
    assert!(host.world.logged("source.disabled"));
    assert!(host.world.logged("source.not_found"));
}

#[tokio::test(start_paused = true)]
async fn account_facts_are_paged_and_identifiers_are_encoded() {
    let account = "acct/1?x=2&y=空";
    let world = World::new(catalog([entry("model", false)]));
    for index in 0..5 {
        let filler = (format!("filler-{index}"), "openai".to_owned(), true);
        world.lock().accounts.push(filler);
    }
    let world = world.trusted(account, native(catalog([entry("model", true)])));
    world.lock().accounts_page = 2;
    let host = start(configuration(account), world).await;
    assert_eq!(declared(&host.codex().await.json(), "model"), true);
    assert_eq!(host.world.lock().export_calls, [account]);
}

#[tokio::test(start_paused = true)]
async fn diagnostics_and_source_requests_do_not_leak_context() {
    let world = World::new(catalog([entry("secret-model", false)])).trusted(
        "secret-account",
        native(catalog([entry("secret-model", true)])),
    );
    let host = start(configuration("secret-account"), world).await;
    // 来源请求的头、方法与路径由宿主对端逐次核对
    host.request(Request::default()).await.unwrap();
    let logs = format!("{:?}", host.world.lock().logs);
    assert!(logs.contains("sync.completed"));
    for secret in [
        "secret-model",
        "secret-account",
        "caller-secret",
        "caller-cookie",
    ] {
        assert!(!logs.contains(secret), "{secret}");
    }
}
