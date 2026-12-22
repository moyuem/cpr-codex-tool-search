//! API Key 接入场景：无 OAuth 来源时的兜底策略、显式允许列表与混合否决优先级

use serde_json::json;

use crate::support::{
    catalog::{catalog, declared, entry, entry_with_visibility},
    start, unseen_model,
    world::{World, native},
};

#[tokio::test(start_paused = true)]
async fn pure_api_key_listed_models_enables_visible_and_skips_hidden_without_exports() {
    let unseen = unseen_model();
    let original = catalog([
        entry_with_visibility(&unseen, "list", false),
        entry_with_visibility("api-null", "list", None),
        entry_with_visibility("specialized-media", "hide", false),
        entry_with_visibility("blocked-listed", "list", false),
        entry("missing-visibility", false),
    ]);
    let world = World::new(original);
    let config = json!({
        "namespaceConfirmed": true,
        "fallbackMode": "listed_models",
        "excludedModels": "blocked-*",
    });
    let host = start(config, world).await;
    let result = host.codex().await.json();

    assert_eq!(declared(&result, &unseen), true);
    assert_eq!(declared(&result, "api-null"), true);
    assert_eq!(declared(&result, "specialized-media"), false);
    assert_eq!(declared(&result, "blocked-listed"), false);
    assert_eq!(declared(&result, "missing-visibility"), false);
    // 未配置可信来源时不发起任何管理端目录导出调用
    assert_eq!(host.world.export_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn pure_api_key_all_models_enables_hidden_except_excluded() {
    let original = catalog([
        entry_with_visibility("regular", "list", false),
        entry_with_visibility("hidden", "hide", false),
        entry_with_visibility("excluded-hidden", "hide", false),
    ]);
    let world = World::new(original);
    let config = json!({
        "namespaceConfirmed": true,
        "fallbackMode": "all_models",
        "excludedModels": "excluded-hidden",
    });
    let host = start(config, world).await;
    let result = host.codex().await.json();

    assert_eq!(declared(&result, "regular"), true);
    assert_eq!(declared(&result, "hidden"), true);
    assert_eq!(declared(&result, "excluded-hidden"), false);
    assert_eq!(host.world.export_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn included_models_supports_exact_prefix_aliases_and_respects_exclusions() {
    let unseen = unseen_model();
    let dated = format!("{unseen}-2026-12-22");
    let original = catalog([
        entry_with_visibility(&dated, "list", false),
        entry_with_visibility("exact-only", "hide", false),
        entry_with_visibility("exact-only-other", "list", false),
        entry_with_visibility("aliased", "list", false),
        entry_with_visibility("excluded-dated", "list", false),
    ]);
    let world = World::new(original);
    world.lock().mappings = json!({ "aliased": "exact-only" });
    let config = json!({
        "namespaceConfirmed": true,
        "includedModels": format!("{unseen}-*, exact-only, excluded-*"),
        "excludedModels": "excluded-dated",
    });
    let host = start(config, world).await;
    let result = host.codex().await.json();

    assert_eq!(declared(&result, &dated), true);
    assert_eq!(declared(&result, "exact-only"), true);
    assert_eq!(declared(&result, "exact-only-other"), false);
    assert_eq!(declared(&result, "aliased"), true);
    assert_eq!(declared(&result, "excluded-dated"), false);
    assert_eq!(host.world.export_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn hybrid_oauth_veto_overrides_fallback_and_included_models() {
    let api_only = unseen_model();
    let original = catalog([
        entry_with_visibility("oauth-yes", "hide", false),
        entry_with_visibility("oauth-no", "list", false),
        entry_with_visibility(&api_only, "list", false),
        entry_with_visibility("hidden-api-only", "hide", false),
    ]);
    let world = World::new(original).trusted(
        "official",
        native(catalog([
            entry("oauth-yes", true),
            entry("oauth-no", false),
        ])),
    );
    let config = json!({
        "trustedAccountIds": "official",
        "namespaceConfirmed": true,
        "fallbackMode": "listed_models",
        "includedModels": "oauth-no",
    });
    let host = start(config, world).await;
    let result = host.codex().await.json();

    assert_eq!(declared(&result, "oauth-yes"), true);
    // 可信来源明确否定优先于兜底与显式允许列表
    assert_eq!(declared(&result, "oauth-no"), false);
    // OAuth 目录未收录的常规 API 型号走 listed_models 兜底开启
    assert_eq!(declared(&result, &api_only), true);
    // OAuth 目录未收录的 hide 专用型号保持原值
    assert_eq!(declared(&result, "hidden-api-only"), false);
    assert_eq!(host.world.export_count(), 1);
}

#[tokio::test(start_paused = true)]
async fn fallback_still_requires_namespace_confirmation() {
    let original = catalog([entry_with_visibility("api-model", "list", false)]);
    let world = World::new(original.clone());
    let config = json!({
        "namespaceConfirmed": false,
        "fallbackMode": "listed_models",
        "includedModels": "api-model",
    });
    let host = start(config, world).await;
    assert_eq!(host.codex().await.json(), original);
    assert!(host.world.logged("config.inactive"));
}
