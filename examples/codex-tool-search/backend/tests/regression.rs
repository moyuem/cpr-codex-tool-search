//! 历史线上样本；型号名称只用于回归，不出现在生产代码与默认值中

use serde_json::json;

use crate::support::{
    catalog::{catalog, entry},
    configuration, start,
    world::{World, native},
};

const FULL: [&str; 13] = [
    "gpt-6.3-astra",
    "gpt-6.2-astra",
    "gpt-6.2-sol",
    "gpt-6.1-terra",
    "gpt-6.1-sol",
    "gpt-6-astra",
    "gpt-6-sol",
    "gpt-6-luna",
    "gpt-5.6-sol",
    "gpt-5.6-terra",
    "gpt-5.6-luna",
    "gpt-reserve",
    "codex-auto-review",
];
const WRONG: [&str; 6] = [
    "gpt-6-astra",
    "gpt-6-sol",
    "gpt-6.1-sol",
    "gpt-6.2-astra",
    "gpt-6.2-sol",
    "gpt-6.3-astra",
];

#[tokio::test(start_paused = true)]
async fn historical_lines() {
    let full = catalog(FULL.map(|slug| entry(slug, true)));
    let world = World::new(full.clone()).trusted("official", native(full.clone()));
    let host = start(configuration("official"), world).await;
    let original = serde_json::to_vec(&full).unwrap();
    assert_eq!(host.codex().await.body, original);
    assert_eq!(host.world.export_count(), 0);

    let visible = || FULL.into_iter().filter(|slug| *slug != "gpt-reserve");
    let line = catalog(visible().map(|slug| entry(slug, !WRONG.contains(&slug))));
    host.world.set_catalog(&line);
    let mut expected = line.clone();
    for model in expected["models"].as_array_mut().unwrap() {
        if WRONG.contains(&model["slug"].as_str().unwrap()) {
            model["supports_search_tool"] = json!(true);
        }
    }
    let result = host.codex().await.json();
    assert_eq!(result["models"].as_array().unwrap().len(), 12);
    assert_eq!(result, expected);
}
