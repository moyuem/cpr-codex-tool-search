//! `outbound` 阶段粘性缓存键自动补齐：资格守卫、头镜像、正文长度同步与脱敏诊断

use gateway_plugin_sdk::{
    PluginFault,
    call::{
        host::LogLevel,
        middleware::{MiddlewareHeader, outbound as wire},
    },
    client::{HostClient, OutboundCall, OutboundRequest},
};
use tokio::time::Instant;

use crate::{
    config::Config,
    diagnostics::Event,
    http::{
        MAXIMUM_BODY_BYTES, has_json_content_type, is_identity_encoding,
        update_modified_body_headers, uri_path_and_query,
    },
    sticky_cache_key::{
        DerivationContext, JsonPlanError, KeySource, StickyOptions, StickyPlan,
        plan_for_json_bytes, plan_headers_only,
    },
};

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
        handle_compressed(&mut outbound, options, &host, started).await;
        return Ok(outbound);
    }

    let context = DerivationContext {
        client_key_id: &metadata.client_key_id,
        account_id: &metadata.account_id,
        provider: &metadata.provider,
        model: metadata.model.as_deref(),
    };
    handle_json_body(&mut outbound, context, options, &host, started).await;
    Ok(outbound)
}

async fn handle_compressed(
    outbound: &mut OutboundRequest,
    options: StickyOptions<'_>,
    host: &HostClient,
    started: Instant,
) {
    if let Some(plan) = plan_headers_only(&outbound.head.headers, options)
        && plan.has_changes()
    {
        let headers_added = plan.headers_to_set.len();
        apply_plan(outbound, plan);
        Event::new("sticky_cache.applied", LogLevel::Debug)
            .flag("body_key_added", false)
            .count("headers_added", headers_added)
            .flag("derived", false)
            .tag("body_mode", "compressed_headers_only")
            .elapsed(started.elapsed())
            .emit(host)
            .await;
    } else {
        emit_skipped(host, "compressed", started).await;
    }
}

async fn handle_json_body(
    outbound: &mut OutboundRequest,
    context: DerivationContext<'_>,
    options: StickyOptions<'_>,
    host: &HostClient,
    started: Instant,
) {
    if outbound.body.is_empty() {
        emit_skipped(host, "empty_body", started).await;
        return;
    }
    if outbound.body.len() > MAXIMUM_BODY_BYTES {
        emit_skipped(host, "oversize", started).await;
        return;
    }
    if !has_json_content_type(&outbound.head.headers) {
        emit_skipped(host, "non_json", started).await;
        return;
    }

    match plan_for_json_bytes(&outbound.head.headers, &outbound.body, context, options) {
        Ok(plan) if plan.has_changes() => {
            let body_key_added = plan.rewritten_body.is_some();
            let headers_added = plan.headers_to_set.len();
            let derived = plan.source == KeySource::Derived;
            apply_plan(outbound, plan);
            Event::new("sticky_cache.applied", LogLevel::Debug)
                .flag("body_key_added", body_key_added)
                .count("headers_added", headers_added)
                .flag("derived", derived)
                .elapsed(started.elapsed())
                .emit(host)
                .await;
        }
        Ok(_) => emit_skipped(host, "already_present", started).await,
        Err(JsonPlanError::Skipped(reason)) => emit_skipped(host, reason.as_str(), started).await,
        Err(JsonPlanError::InvalidJson) => {
            Event::new("sticky_cache.passthrough", LogLevel::Warn)
                .tag("reason", "parse_error")
                .elapsed(started.elapsed())
                .emit(host)
                .await;
        }
    }
}

async fn emit_skipped(host: &HostClient, reason: &'static str, started: Instant) {
    Event::new("sticky_cache.skipped", LogLevel::Debug)
        .tag("reason", reason)
        .elapsed(started.elapsed())
        .emit(host)
        .await;
}

/// 路径归一化后匹配 Responses 端点（如 `/responses`、`/v1/responses`，忽略查询参数与尾斜杠）
#[must_use]
pub fn is_responses_uri(uri: &str) -> bool {
    uri_path_and_query(uri)
        .0
        .trim_end_matches('/')
        .ends_with("/responses")
}

fn apply_plan(outbound: &mut OutboundRequest, plan: StickyPlan) {
    for (name, value) in plan.headers_to_set {
        set_or_append_header(&mut outbound.head.headers, name, value);
    }

    if let Some(new_body) = plan.rewritten_body {
        let new_length = new_body.len();
        outbound.body = new_body;
        update_modified_body_headers(&mut outbound.head.headers, new_length, false);
    }
}

fn set_or_append_header(headers: &mut Vec<MiddlewareHeader>, name: String, value: Vec<u8>) {
    let mut replacement = Some(value);
    let mut found_non_empty = false;
    headers.retain_mut(|header| {
        if !header.name.eq_ignore_ascii_case(&name) {
            return true;
        }
        if !header.value.trim_ascii().is_empty() {
            found_non_empty = true;
            return true;
        }
        if found_non_empty {
            return false;
        }
        if let Some(new_value) = replacement.take() {
            header.value = new_value;
            true
        } else {
            false
        }
    });
    if !found_non_empty && let Some(value) = replacement {
        headers.push(MiddlewareHeader { name, value });
    }
}
