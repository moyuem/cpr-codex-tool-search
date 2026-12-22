//! 脱敏目录样本；字段结构对应 Codex 目录，取值均为虚构

use serde_json::{Value, json};

/// 目录条目；声明为 None 时不带该字段
pub fn entry(slug: &str, declared: impl Into<Option<bool>>) -> Value {
    let mut entry = json!({
        "slug": slug,
        "display_name": slug,
        "description": "示例 \u{1f600} \\ \"引号\"",
        "context_window": 272_000,
        "supported_in_api": true,
        "truncation_policy": { "mode": "tokens", "limit": 10_000 },
        // 嵌套同名键不属于条目自身的声明
        "nested": { "supports_search_tool": false, "models": [{ "supports_search_tool": false }] },
        "ratio": 1.50,
        "base_instructions": "placeholder",
    });
    if let Some(declared) = declared.into() {
        entry["supports_search_tool"] = json!(declared);
    }
    entry
}

pub fn with_value(slug: &str, value: Value) -> Value {
    let mut entry = entry(slug, None);
    entry["supports_search_tool"] = value;
    entry
}

/// 带 visibility 字段的目录条目，用于模拟 CPR 对 API Key 账号生成的常规/专用模型
pub fn entry_with_visibility(
    slug: &str,
    visibility: &str,
    declared: impl Into<Option<bool>>,
) -> Value {
    let mut entry = entry(slug, declared);
    entry["visibility"] = json!(visibility);
    entry
}

pub fn catalog(entries: impl IntoIterator<Item = Value>) -> Value {
    json!({ "models": entries.into_iter().collect::<Vec<_>>() })
}

/// 目录中每个条目自身的声明
pub fn declared<'a>(catalog: &'a Value, slug: &str) -> &'a Value {
    let entry = catalog["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["slug"] == slug)
        .unwrap();
    entry.get("supports_search_tool").unwrap_or(&Value::Null)
}
