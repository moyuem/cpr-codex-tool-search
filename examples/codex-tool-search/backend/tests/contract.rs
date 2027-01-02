//! 作者清单、默认配置与处理器声明保持一致

use codex_proxy_plugin_tool_search::{
    app::plugin,
    config::Config,
    manifest::{PLUGIN_ID, manifest},
};
use gateway_plugin_sdk::{Capability, MANIFEST_VERSION, Stage};
use serde_json::{Value, json};

#[test]
fn manifest_declares_catalog_middleware_and_usage_observer() {
    let manifest = manifest().unwrap();
    assert_eq!(manifest.plugin_id().unwrap(), PLUGIN_ID);
    assert_eq!(manifest.manifest_version, MANIFEST_VERSION);
    assert_eq!(manifest.version.to_string(), env!("CARGO_PKG_VERSION"));
    assert_eq!(manifest.version.to_string(), "0.3.1");
    assert_eq!(manifest.contributes.len(), 2);
    let middleware = &manifest.contributes[&Capability::Middleware];
    assert_eq!(middleware.version, 7);
    assert_eq!(
        middleware.stages,
        [Stage::Http, Stage::Request, Stage::Outbound]
    );
    assert!(middleware.http_paths.iter().eq(["/v1/models"]));
    assert!(middleware.omit_body_at.iter().copied().eq([Stage::Request]));
    let observer = &manifest.contributes[&Capability::Observer];
    assert_eq!(observer.version, 2);
    assert_eq!(observer.stages, [Stage::Observation]);
    plugin(Config::from_value(&json!({})).unwrap()).unwrap();
}

#[test]
fn schema_defaults_match_the_runtime_defaults() {
    let author: Value = serde_json::from_slice(include_bytes!("../../plugin.json")).unwrap();
    let properties = author["configurationSchema"]["properties"]
        .as_object()
        .unwrap();
    let defaults: Value = properties
        .iter()
        .map(|(name, schema)| (name.clone(), schema["default"].clone()))
        .collect::<serde_json::Map<_, _>>()
        .into();
    let config = Config::from_value(&defaults).unwrap();
    assert_eq!(config, Config::from_value(&json!({})).unwrap());
    assert!(!config.active());
    assert!(!config.sticky_cache_enabled);
    assert!(config.sticky_cache_inject_body_key);
    assert!(config.sticky_cache_inject_session_header);
    assert!(config.sticky_cache_mirror_thread_header);
    assert!(config.sticky_cache_accounts.is_empty());
    assert!(config.sticky_cache_extra_headers.is_empty());
}

#[test]
fn invalid_configuration_is_rejected_without_echoing_values() {
    let over_128 = format!("secret-{}", "a".repeat(128));
    let over_512 = format!("secret-{}", "a".repeat(512));
    let over_2048 = format!("secret-{}", "a".repeat(2048));
    let over_8192 = format!("secret-{}", "a".repeat(8192));
    for config in [
        json!({ "trustedAccountIds": ["secret"] }),
        json!({ "trustedAccountIds": over_2048 }),
        json!({ "unknown": "secret" }),
        json!({ "provider": "secret,other" }),
        json!({ "provider": "secret\tother" }),
        json!({ "provider": "secret\nother" }),
        json!({ "provider": over_128 }),
        json!({ "provider": " " }),
        json!({ "trustedAccountIds": "1,2,3,4,5,6,7,8,secret" }),
        json!({ "fallbackMode": "secret" }),
        json!({ "includedModels": "*" }),
        json!({ "includedModels": "secret*mid" }),
        json!({ "includedModels": "secret**" }),
        json!({ "includedModels": over_8192 }),
        json!({ "excludedModels": "secret*mid" }),
        json!({ "excludedModels": over_8192 }),
        json!({ "usageRecoveryEnabled": "secret" }),
        json!({ "usageRecoveryPricing": "secret" }),
        json!({ "usageRecoveryAccountIds": ["secret"] }),
        json!({ "usageRecoveryAccountIds": over_2048 }),
        json!({ "stickyCacheEnabled": "secret" }),
        json!({ "stickyCacheInjectBodyKey": "secret" }),
        json!({ "stickyCacheInjectSessionHeader": "secret" }),
        json!({ "stickyCacheMirrorThreadHeader": "secret" }),
        json!({ "stickyCacheAccountIds": ["secret"] }),
        json!({ "stickyCacheAccountIds": over_2048 }),
        json!({ "stickyCacheExtraHeaders": ["secret"] }),
        json!({ "stickyCacheExtraHeaders": over_512 }),
        json!({ "stickyCacheExtraHeaders": "authorization" }),
        json!({ "stickyCacheExtraHeaders": "cookie" }),
        json!({ "stickyCacheExtraHeaders": "content-length" }),
        json!({ "stickyCacheExtraHeaders": "X-Secret-Header" }),
        json!({ "stickyCacheExtraHeaders": "x-secret:bad" }),
        json!({ "stickyCacheExtraHeaders": "x-secret bad" }),
        json!({ "stickyCacheExtraHeaders": "h1,h2,h3,h4,h5,h6,h7,h8,secret" }),
        json!({ "refreshIntervalSeconds": 59 }),
        json!({ "evidenceTtlSeconds": 600 }),
        json!({ "syncTimeoutMilliseconds": 0 }),
    ] {
        let error = Config::from_value(&config).unwrap_err().to_string();
        assert!(!error.contains("secret"), "{error}");
        assert!(!error.contains("authorization"), "{error}");
        assert!(!error.contains("cookie"), "{error}");
        assert!(!error.contains("content-length"), "{error}");
        assert!(!error.contains("X-Secret-Header"), "{error}");
    }
}
