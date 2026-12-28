//! 依据可信来源或 API 线路策略修正 Codex 目录中的 supports_search_tool，补写缺失的 Token 用量，并按需补齐出站粘性缓存键

pub mod app;
pub mod capability;
pub mod config;
mod diagnostics;
pub mod document;
pub mod http;
pub mod manifest;
mod source;
pub mod sticky_cache;
pub mod sticky_cache_key;
mod sync;
pub mod usage_parse;
pub mod usage_recovery;
