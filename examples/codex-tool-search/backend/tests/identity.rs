//! 未知型号与别名：身份不能确认时保持宿主原值

use serde_json::{Value, json};

use crate::support::{
    catalog::{catalog, declared, entry},
    configuration, start, unseen_model,
    world::{World, native},
};

async fn corrected(world: World, configuration: Value) -> Value {
    start(configuration, world).await.codex().await.json()
}

#[tokio::test(start_paused = true)]
async fn alias_follows_its_proven_target() {
    let target = unseen_model();
    let world = World::new(catalog([
        entry("team-alias", false),
        entry("chained", None),
        entry("unproven", false),
    ]))
    .trusted(
        "official",
        native(catalog([
            entry(&target, true),
            entry("unlisted-target", None),
        ])),
    );
    world.lock().mappings = json!({
        "team-alias": target, "chained": "team-alias", "unproven": "unlisted-target",
    });
    let result = corrected(world, configuration("official")).await;
    assert_eq!(declared(&result, "team-alias"), true);
    assert_eq!(declared(&result, "chained"), true);
    assert_eq!(declared(&result, "unproven"), false);
}

#[tokio::test(start_paused = true)]
async fn looping_overlong_and_shadowing_aliases_stay_unchanged() {
    let mut mappings = json!({
        "loop-a": "loop-b", "loop-b": "loop-a", "self": "self",
        // 别名与一个已知且明确不支持的模型同名
        "shadow": "supported",
        // 模型自身受支持，但实际会被映射到没有证据的目标
        "supported-origin": "unknown-target",
    });
    for hop in 0..25 {
        mappings[format!("hop-{hop}")] = json!(format!("hop-{}", hop + 1));
    }
    let slugs = [
        "loop-a",
        "loop-b",
        "self",
        "shadow",
        "supported-origin",
        "hop-0",
    ];
    let original = catalog(slugs.map(|slug| entry(slug, false)));
    let trusted = [
        "loop-a",
        "loop-b",
        "self",
        "supported",
        "supported-origin",
        "hop-25",
    ]
    .map(|slug| entry(slug, true));
    let world = World::new(original.clone()).trusted(
        "official",
        native(catalog(trusted.into_iter().chain([entry("shadow", false)]))),
    );
    world.lock().mappings = mappings;
    assert_eq!(corrected(world, configuration("official")).await, original);
}

#[tokio::test(start_paused = true)]
async fn models_without_evidence_or_explicitly_excluded_stay_unchanged() {
    let original = catalog([
        entry("image-generator", false),
        entry("near-supported-mini", false),
        entry("excluded", false),
        entry("excluded-alias", false),
        entry("supported", false),
    ]);
    let world = World::new(original.clone()).trusted(
        "official",
        native(catalog([
            entry("supported", true),
            entry("near-supported", true),
            entry("excluded", true),
        ])),
    );
    world.lock().mappings = json!({ "excluded-alias": "excluded" });
    let mut config = configuration("official");
    config["excludedModels"] = json!("other, excluded");
    let mut expected = original;
    expected["models"][4]["supports_search_tool"] = json!(true);
    assert_eq!(corrected(world, config).await, expected);
}

#[tokio::test(start_paused = true)]
async fn same_name_from_another_provider_is_not_evidence() {
    // 宿主是否执行提供方筛选都不影响结论
    for unfiltered in [false, true] {
        let original = catalog([entry("shared-name", false)]);
        let world = World::new(original.clone()).trusted(
            "other-provider",
            native(catalog([entry("shared-name", true)])),
        );
        world.lock().accounts[0].1 = "xai".to_owned();
        world.lock().accounts_unfiltered = unfiltered;
        let host = start(configuration("other-provider"), world).await;
        assert_eq!(host.codex().await.json(), original);
        // 归属不符时连目录都不读取
        assert_eq!(host.world.export_count(), 0);
        assert!(host.world.logged("source.not_found"));
    }
}
