//! 新增与撤回：插件从未见过的模型在同一进程内自动适配

use serde_json::json;

use crate::support::{
    advance,
    catalog::{catalog, declared, entry},
    configuration, start, unseen_model,
    world::{World, native},
};

const INTERVAL: u64 = 900;

#[tokio::test(start_paused = true)]
async fn unseen_model_follows_trusted_catalog_without_restart() {
    let model = unseen_model();
    let world = World::new(catalog([entry(&model, false), entry("steady", true)]))
        .trusted("official", native(catalog([entry("steady", true)])));
    let host = start(configuration("official"), world).await;

    // 可信目录尚未出现该模型
    assert_eq!(declared(&host.codex().await.json(), &model), false);

    // 可信目录首次声明支持：不改配置、不重启，下一次成功同步后即生效
    let supported = native(catalog([entry("steady", true), entry(&model, true)]));
    host.world.set_export("official", supported);
    advance(INTERVAL).await;
    let corrected = host.codex().await.json();
    assert_eq!(declared(&corrected, &model), true);
    let mut expected = catalog([entry(&model, false), entry("steady", true)]);
    expected["models"][0]["supports_search_tool"] = json!(true);
    assert_eq!(corrected, expected);

    // 撤回为明确不支持
    let withdrawn = native(catalog([entry("steady", true), entry(&model, false)]));
    host.world.set_export("official", withdrawn);
    advance(INTERVAL).await;
    assert_eq!(declared(&host.codex().await.json(), &model), false);
}

#[tokio::test(start_paused = true)]
async fn deleted_model_stops_being_corrected() {
    let model = unseen_model();
    let world = World::new(catalog([entry(&model, None)]))
        .trusted("official", native(catalog([entry(&model, true)])));
    let host = start(configuration("official"), world).await;
    assert_eq!(declared(&host.codex().await.json(), &model), true);

    host.world
        .set_export("official", native(catalog([entry("other", true)])));
    advance(INTERVAL).await;
    assert_eq!(host.codex().await.json(), catalog([entry(&model, None)]));
}
