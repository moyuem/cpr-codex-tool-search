//! 目录边界：只改条目自身的声明，其余字节逐一保留

use serde_json::json;

use crate::support::{
    catalog::{catalog, entry, with_value},
    configuration, start,
    world::{Reply, World, native},
};

async fn rewrite(raw: &str, trusted: &[&str]) -> (String, usize) {
    let world = World::new(json!(null)).trusted(
        "official",
        native(catalog(trusted.iter().map(|slug| entry(slug, true)))),
    );
    world.set_downstream(Reply::json(200, raw.as_bytes()));
    let host = start(configuration("official"), world).await;
    let body = host.codex().await.body;
    (String::from_utf8(body).unwrap(), host.world.export_count())
}

#[tokio::test(start_paused = true)]
async fn only_correctable_declarations_change_and_other_bytes_are_kept() {
    let raw = r#" { "etag" : "x", "supports_search_tool": false, "models" : [
  {"slug":"m-false","supports_search_tool" :  false , "n": 1.500, "t":"\u00e9\/"},
  {"supports_search_tool":null,"slug":"m-null"},
  { "slug" : "m-missing" , "big": 12345678901234567890123 },
  {"slug":"m-true","supports_search_tool":true},
  {"slug":"m-string","supports_search_tool":"false"},
  {"slug":"m-number","supports_search_tool":0},
  {"slug":"m-object","supports_search_tool":{"supports_search_tool":false}},
  {"slug":"m-array","supports_search_tool":[false]},
  {"slug":"m-nested","meta":{"supports_search_tool":false,"slug":"m-false"}},
  {"slug":"m-\u0065scaped","supports_se\u0061rch_tool":false}
], "tail": [ {"slug":"m-false","supports_search_tool":false} ] }
"#;
    let expected = raw
        .replacen(
            r#""supports_search_tool" :  false"#,
            r#""supports_search_tool" :  true"#,
            1,
        )
        .replacen(
            r#""supports_search_tool":null"#,
            r#""supports_search_tool":true"#,
            1,
        )
        .replacen(
            r#""big": 12345678901234567890123 "#,
            r#""big": 12345678901234567890123,"supports_search_tool":true "#,
            1,
        )
        .replacen(
            r#""slug":"m-false"}}"#,
            r#""slug":"m-false"},"supports_search_tool":true}"#,
            1,
        )
        .replacen(
            r#"rch_tool":false}
]"#,
            r#"rch_tool":true}
]"#,
            1,
        );
    let trusted = [
        "m-false",
        "m-null",
        "m-missing",
        "m-true",
        "m-string",
        "m-number",
        "m-object",
        "m-array",
        "m-nested",
        "m-escaped",
    ];
    assert_eq!(rewrite(raw, &trusted).await.0, expected);
}

#[tokio::test(start_paused = true)]
async fn ambiguous_entries_stay_unchanged_while_others_are_corrected() {
    let raw = r#"{"models":[null,1,"x",[],{},{"slug":""},{"slug":5,"supports_search_tool":false},
{"slug":"twin","supports_search_tool":false},{"slug":"twin","supports_search_tool":false},
{"slug":"a","slug":"b","supports_search_tool":false},
{"slug":"repeat","supports_search_tool":false,"supports_search_tool":false},
{"slug":"good","supports_search_tool":false}]}"#;
    let expected = raw.replace(
        r#""good","supports_search_tool":false"#,
        r#""good","supports_search_tool":true"#,
    );
    let trusted = ["twin", "a", "b", "repeat", "good"];
    assert_eq!(rewrite(raw, &trusted).await.0, expected);
}

#[tokio::test(start_paused = true)]
async fn nothing_to_correct_returns_original_bytes_without_reading_sources() {
    for raw in [
        r#"{"models":[]}"#,
        r#"{ "models" : [ {"slug":"m","supports_search_tool": true} ] }"#,
        r#"{"models":[{"slug":"m","supports_search_tool":"no"}]}"#,
        r#"{"models":{"slug":"m","supports_search_tool":false}}"#,
        r#"{"models":[],"models":[{"slug":"m","supports_search_tool":false}]}"#,
        r#"{"data":[{"id":"m"}],"object":"list"}"#,
        r#"[{"slug":"m","supports_search_tool":false}]"#,
        r#"{"models":[{"slug":"m","supports_search_tool":false}"#,
        "",
    ] {
        assert_eq!(rewrite(raw, &["m"]).await, (raw.to_owned(), 0));
    }
}

#[tokio::test(start_paused = true)]
async fn full_catalog_differs_only_in_the_declaration() {
    let original = catalog([
        entry("a", false),
        with_value("b", json!(null)),
        entry("c", None),
        entry("unknown", false),
        entry("d", true),
    ]);
    let world = World::new(original.clone()).trusted(
        "official",
        native(catalog(
            ["a", "b", "c", "d", "extra"].map(|slug| entry(slug, true)),
        )),
    );
    let host = start(configuration("official"), world).await;
    let mut expected = original;
    for index in 0..3 {
        expected["models"][index]["supports_search_tool"] = json!(true);
    }
    assert_eq!(host.codex().await.json(), expected);
}
