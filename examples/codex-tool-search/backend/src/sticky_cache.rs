//! `outbound` 阶段粘性缓存键自动补齐：资格守卫、头镜像、正文长度同步与脱敏诊断

use std::time::Instant;

use gateway_plugin_sdk::{
    PluginFault,
    call::{
        host::LogLevel,
        middleware::{MiddlewareHeader, outbound as wire},
    },
    client::{OutboundCall, OutboundRequest},
};
use serde_json::Value;

use crate::{
    config::Config,
    diagnostics::Event,
    http::MAXIMUM_BODY_BYTES,
    sticky_cache_key::{
        DerivationContext, KeySource, StickyOptions, StickyPlan, plan_for_json_body,
        plan_headers_only,
    },
};

const STALE_BODY_HEADERS: [&str; 4] = ["content-md5", "digest", "content-digest", "repr-digest"];

/// 处理 `outbound` 阶段出站请求；始终最多调用一次 `next.run`，异常或不符合守卫时原样放行
///
/// # Errors
///
/// 仅透传下游 `next.run` 返回的宿主或链内错误，自身逻辑不中断业务请求
pub async fn handle(config: &Config, call: OutboundCall) -> Result<OutboundRequest, PluginFault> {
    if !config.sticky_cache_enabled {
        return call.next.run(call.request).await;
    }

    let started = Instant::now();
    let OutboundCall {
        metadata,
        request,
        next,
        host,
        ..
    } = call;
    let mut outbound = next.run(request).await?;

    let wire::Target::Http { method, uri } = &outbound.head.target else {
        return Ok(outbound);
    };
    if !method.eq_ignore_ascii_case("POST") || !is_responses_uri(uri) {
        return Ok(outbound);
    }
    if !config.sticky_cache_allows_account(Some(metadata.account_id.as_str())) {
        return Ok(outbound);
    }

    let options = StickyOptions {
        inject_body_key: config.sticky_cache_inject_body_key,
        inject_session_header: config.sticky_cache_inject_session_header,
        mirror_thread_header: config.sticky_cache_mirror_thread_header,
        extra_headers: &config.sticky_cache_extra_headers,
    };

    if !is_identity_encoding(&outbound.head.headers) {
        if let Some(plan) = plan_headers_only(&outbound.head.headers, options)
            && plan.has_changes()
        {
            let headers_added = plan.headers_to_set.len();
            apply_plan(&mut outbound, plan);
            Event::new("sticky_cache.applied", LogLevel::Debug)
                .flag("body_key_added", false)
                .count("headers_added", headers_added)
                .flag("derived", false)
                .tag("body_mode", "compressed_headers_only")
                .elapsed(started.elapsed())
                .emit(&host)
                .await;
        } else {
            Event::new("sticky_cache.skipped", LogLevel::Debug)
                .tag("reason", "compressed")
                .elapsed(started.elapsed())
                .emit(&host)
                .await;
        }
        return Ok(outbound);
    }

    if outbound.body.is_empty() {
        Event::new("sticky_cache.skipped", LogLevel::Debug)
            .tag("reason", "empty_body")
            .elapsed(started.elapsed())
            .emit(&host)
            .await;
        return Ok(outbound);
    }

    if outbound.body.len() > MAXIMUM_BODY_BYTES {
        Event::new("sticky_cache.skipped", LogLevel::Debug)
            .tag("reason", "oversize")
            .elapsed(started.elapsed())
            .emit(&host)
            .await;
        return Ok(outbound);
    }

    if !has_json_content_type(&outbound.head.headers) {
        Event::new("sticky_cache.skipped", LogLevel::Debug)
            .tag("reason", "non_json")
            .elapsed(started.elapsed())
            .emit(&host)
            .await;
        return Ok(outbound);
    }

    let Ok(body_value) = serde_json::from_slice::<Value>(&outbound.body) else {
        Event::new("sticky_cache.passthrough", LogLevel::Warn)
            .tag("reason", "parse_error")
            .elapsed(started.elapsed())
            .emit(&host)
            .await;
        return Ok(outbound);
    };

    let context = DerivationContext {
        client_key_id: &metadata.client_key_id,
        account_id: &metadata.account_id,
        provider: &metadata.provider,
        model: metadata.model.as_deref(),
    };

    match plan_for_json_body(&outbound.head.headers, body_value, context, options) {
        Ok(plan) if plan.has_changes() => {
            let body_key_added = plan.rewritten_body.is_some();
            let headers_added = plan.headers_to_set.len();
            let derived = plan.source == KeySource::Derived;
            apply_plan(&mut outbound, plan);
            Event::new("sticky_cache.applied", LogLevel::Debug)
                .flag("body_key_added", body_key_added)
                .count("headers_added", headers_added)
                .flag("derived", derived)
                .elapsed(started.elapsed())
                .emit(&host)
                .await;
        }
        Ok(_) => {
            Event::new("sticky_cache.skipped", LogLevel::Debug)
                .tag("reason", "already_present")
                .elapsed(started.elapsed())
                .emit(&host)
                .await;
        }
        Err(reason) => {
            Event::new("sticky_cache.skipped", LogLevel::Debug)
                .tag("reason", reason.as_str())
                .elapsed(started.elapsed())
                .emit(&host)
                .await;
        }
    }

    Ok(outbound)
}

/// 路径归一化后匹配 Responses 端点（如 `/responses`、`/v1/responses`，忽略查询参数与尾斜杠）
#[must_use]
pub fn is_responses_uri(uri: &str) -> bool {
    let without_fragment = uri.split_once('#').map_or(uri, |(before, _)| before);
    let path = without_fragment
        .split_once('?')
        .map_or(without_fragment, |(before, _)| before);
    let path = path
        .split_once("://")
        .and_then(|(_, rest)| rest.find('/').map(|start| &rest[start..]))
        .unwrap_or(path);
    let normalized = path.trim_end_matches('/');
    normalized == "/responses" || normalized.ends_with("/responses")
}

fn is_identity_encoding(headers: &[MiddlewareHeader]) -> bool {
    headers
        .iter()
        .filter(|header| header.name.eq_ignore_ascii_case("content-encoding"))
        .all(|header| {
            let value = header.value.trim_ascii();
            value.is_empty() || value.eq_ignore_ascii_case(b"identity")
        })
}

fn has_json_content_type(headers: &[MiddlewareHeader]) -> bool {
    let mut types = headers
        .iter()
        .filter(|header| header.name.eq_ignore_ascii_case("content-type"))
        .map(|header| header.value.as_slice());
    matches!(
        (types.next(), types.next()),
        (Some(value), None)
            if value
                .split(|byte| *byte == b';')
                .next()
                .is_some_and(|media| media.trim_ascii().eq_ignore_ascii_case(b"application/json"))
    )
}

fn apply_plan(outbound: &mut OutboundRequest, plan: StickyPlan) {
    for (name, value) in plan.headers_to_set {
        set_or_append_header(&mut outbound.head.headers, name, value);
    }

    if let Some(new_body) = plan.rewritten_body {
        let new_length = new_body.len().to_string().into_bytes();
        outbound.body = new_body;
        let mut updated_length = false;
        outbound.head.headers.retain_mut(|header| {
            if header.name.eq_ignore_ascii_case("content-length") {
                if !updated_length {
                    header.value = new_length.clone();
                    updated_length = true;
                    return true;
                }
                return false;
            }
            !STALE_BODY_HEADERS
                .iter()
                .any(|stale| header.name.eq_ignore_ascii_case(stale))
        });
    }
}

fn set_or_append_header(headers: &mut Vec<MiddlewareHeader>, name: String, value: Vec<u8>) {
    if let Some(existing) = headers
        .iter_mut()
        .find(|header| header.name.eq_ignore_ascii_case(&name))
    {
        if existing.value.trim_ascii().is_empty() {
            existing.value = value;
        }
        return;
    }
    headers.push(MiddlewareHeader { name, value });
}
