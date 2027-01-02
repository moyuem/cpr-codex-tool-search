//! 从 SSE、JSON 或 WebSocket 响应帧中旁路提取标准化 Token 用量（纯函数）

use gateway_plugin_sdk::call::services::usage::{UsageCount, UsageTokens};
use serde_json::Value;

const MAXIMUM_SERVICE_TIER_BYTES: usize = 64;

/// 旁路捕获的标准化用量；遵循宿主口径（缓存含于输入、推理含于输出）
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CapturedUsage {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub cached_input_tokens: Option<u64>,
    pub cache_write_input_tokens: Option<u64>,
    pub reasoning_output_tokens: Option<u64>,
    pub image_input_tokens: Option<u64>,
    pub image_output_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
    pub service_tier: Option<String>,
    /// 来自权威终态事件（如 response.completed / response.incomplete）
    pub terminal: bool,
}

impl CapturedUsage {
    #[must_use]
    pub const fn has_tokens(&self) -> bool {
        self.input_tokens.is_some() || self.output_tokens.is_some() || self.total_tokens.is_some()
    }

    #[must_use]
    pub fn to_usage_tokens(&self) -> Option<UsageTokens> {
        if !self.has_tokens() {
            return None;
        }
        Some(UsageTokens {
            input_tokens: self.input_tokens.map(UsageCount::from),
            output_tokens: self.output_tokens.map(UsageCount::from),
            cached_input_tokens: self.cached_input_tokens.map(UsageCount::from),
            cache_write_input_tokens: self.cache_write_input_tokens.map(UsageCount::from),
            reasoning_output_tokens: self.reasoning_output_tokens.map(UsageCount::from),
            image_input_tokens: self.image_input_tokens.map(UsageCount::from),
            image_output_tokens: self.image_output_tokens.map(UsageCount::from),
            total_tokens: self.total_tokens.map(UsageCount::from),
        })
    }

    /// 核对文本计价所需的基本一致性，避免把矛盾数据提交给宿主计价
    #[must_use]
    pub fn pricing_sane(&self) -> bool {
        let Some(input) = self.input_tokens else {
            return false;
        };
        if self.output_tokens.is_none() {
            return false;
        }
        let cached = self.cached_input_tokens.unwrap_or(0);
        let cache_write = self.cache_write_input_tokens.unwrap_or(0);
        cached
            .checked_add(cache_write)
            .is_some_and(|sum| sum <= input)
    }
}

/// 单个请求的增量用量累加器（支持 OpenAI Responses、Chat Completions、Anthropic Messages）
#[derive(Debug, Clone, Default)]
pub struct UsageAccumulator {
    anthropic: bool,
    anthropic_input: Option<u64>,
    anthropic_cache_read: u64,
    anthropic_cache_write: u64,
    captured: Option<CapturedUsage>,
}

impl UsageAccumulator {
    #[must_use]
    pub fn new(protocol: &str) -> Self {
        Self {
            anthropic: protocol.eq_ignore_ascii_case("anthropic"),
            anthropic_input: None,
            anthropic_cache_read: 0,
            anthropic_cache_write: 0,
            captured: None,
        }
    }

    #[must_use]
    pub fn has_terminal_usage(&self) -> bool {
        self.captured
            .as_ref()
            .is_some_and(|usage| usage.terminal && usage.has_tokens())
    }

    #[must_use]
    pub fn snapshot(&self) -> Option<CapturedUsage> {
        self.captured
            .as_ref()
            .filter(|usage| usage.has_tokens())
            .cloned()
    }

    /// 解析单个完整 SSE 帧（可能含多行 data 与可选 event）
    pub fn observe_sse_frame(&mut self, raw: &[u8]) {
        if !might_contain_usage(raw) {
            return;
        }
        let Ok(text) = std::str::from_utf8(raw) else {
            return;
        };
        let Some((event_name, data)) = parse_sse_frame(text) else {
            return;
        };
        let trimmed = data.trim();
        if trimmed.is_empty() || trimmed == "[DONE]" {
            return;
        }
        let Ok(value) = serde_json::from_str::<Value>(trimmed) else {
            return;
        };
        self.observe_json(event_name.as_deref(), &value);
    }

    /// 解析单个完整 JSON 响应文档
    pub fn observe_json_document(&mut self, raw: &[u8]) {
        if !might_contain_usage(raw) {
            return;
        }
        let Ok(value) = serde_json::from_slice::<Value>(raw) else {
            return;
        };
        self.observe_json(None, &value);
    }

    /// 解析单条 WebSocket JSON 帧
    pub fn observe_websocket_frame(&mut self, event_type: Option<&str>, raw: &[u8]) {
        if !might_contain_usage(raw) {
            return;
        }
        let Ok(value) = serde_json::from_slice::<Value>(raw) else {
            return;
        };
        self.observe_json(event_type, &value);
    }

    fn observe_json(&mut self, event_name: Option<&str>, value: &Value) {
        let kind = event_name.or_else(|| value.get("type").and_then(Value::as_str));
        if self.anthropic
            || matches!(kind, Some("message_start" | "message_delta" | "message"))
            || value.get("usage").is_some_and(is_anthropic_usage_object)
            || value
                .pointer("/message/usage")
                .is_some_and(is_anthropic_usage_object)
        {
            self.observe_anthropic(kind, value);
            return;
        }
        self.observe_openai(kind, value);
    }

    fn observe_openai(&mut self, kind: Option<&str>, value: &Value) {
        let terminal = matches!(kind, Some("response.completed" | "response.incomplete"));
        let container = value
            .get("response")
            .filter(|response| response.is_object())
            .unwrap_or(value);
        let Some(mut parsed) = extract_openai_usage(container) else {
            return;
        };
        parsed.terminal = terminal;
        parsed.service_tier = extract_service_tier(container).or_else(|| {
            self.captured
                .as_ref()
                .and_then(|previous| previous.service_tier.clone())
        });
        // 已记录权威终态用量时，不被非终态增量覆盖
        if self.has_terminal_usage() && !terminal {
            return;
        }
        self.captured = Some(parsed);
    }

    fn observe_anthropic(&mut self, kind: Option<&str>, value: &Value) {
        let terminal = matches!(kind, Some("message_delta" | "message"));
        if self.has_terminal_usage() && !terminal {
            return;
        }
        let usage = match kind {
            Some("message_start") => value.pointer("/message/usage"),
            _ => value
                .get("usage")
                .or_else(|| value.pointer("/message/usage")),
        };
        let Some(usage) = usage.filter(|value| value.is_object()) else {
            return;
        };
        let base_input = number_field(usage, "input_tokens");
        let cache_read = number_field(usage, "cache_read_input_tokens");
        let cache_write = number_field(usage, "cache_creation_input_tokens");
        let output = number_field(usage, "output_tokens");
        if let Some(input) = base_input {
            self.anthropic_input = Some(input);
        }
        if let Some(read) = cache_read {
            self.anthropic_cache_read = read;
        }
        if let Some(write) = cache_write {
            self.anthropic_cache_write = write;
        }
        let prev_output = self.captured.as_ref().and_then(|item| item.output_tokens);
        let output_tokens = output.or(prev_output);
        let input_tokens = self.anthropic_input.map(|base| {
            base.saturating_add(self.anthropic_cache_read)
                .saturating_add(self.anthropic_cache_write)
        });
        if input_tokens.is_none() && output_tokens.is_none() {
            return;
        }
        let total_tokens = match (input_tokens, output_tokens) {
            (Some(input), Some(output)) => Some(input.saturating_add(output)),
            _ => number_field(usage, "total_tokens"),
        };
        let service_tier = extract_service_tier(usage)
            .or_else(|| value.get("message").and_then(extract_service_tier))
            .or_else(|| extract_service_tier(value))
            .or_else(|| {
                self.captured
                    .as_ref()
                    .and_then(|previous| previous.service_tier.clone())
            });
        self.captured = Some(CapturedUsage {
            input_tokens,
            output_tokens,
            cached_input_tokens: Some(self.anthropic_cache_read),
            cache_write_input_tokens: Some(self.anthropic_cache_write),
            reasoning_output_tokens: Some(0),
            image_input_tokens: Some(0),
            image_output_tokens: Some(0),
            total_tokens,
            service_tier,
            terminal,
        });
    }
}

/// 极速字节预筛：不含 `usage` 的普通流式增量帧直接跳过，不触发 UTF-8 校验或 JSON 解析
#[must_use]
pub fn might_contain_usage(raw: &[u8]) -> bool {
    raw.windows(5).any(|window| window == b"usage")
}

fn parse_sse_frame(text: &str) -> Option<(Option<String>, String)> {
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let mut event_name = None;
    let mut data = String::new();
    let mut has_data = false;
    for raw_line in text.split('\n') {
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        if line.is_empty() || line.starts_with(':') {
            continue;
        }
        let Some((field, rest)) = line.split_once(':') else {
            continue;
        };
        let value = rest.strip_prefix(' ').unwrap_or(rest);
        match field {
            "event" => {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    event_name = Some(trimmed.to_owned());
                }
            }
            "data" => {
                if has_data {
                    data.push('\n');
                }
                data.push_str(value);
                has_data = true;
            }
            _ => {}
        }
    }
    has_data.then_some((event_name, data))
}

fn is_anthropic_usage_object(usage: &Value) -> bool {
    usage.get("cache_read_input_tokens").is_some()
        || usage.get("cache_creation_input_tokens").is_some()
}

/// 与宿主 `gateway_protocol::openai::events::extract_usage` 保持一致的提取口径
fn extract_openai_usage(body: &Value) -> Option<CapturedUsage> {
    let usage = body.get("usage").filter(|value| value.is_object())?;
    let input_opt =
        number_field(usage, "input_tokens").or_else(|| number_field(usage, "prompt_tokens"));
    let output_opt =
        number_field(usage, "output_tokens").or_else(|| number_field(usage, "completion_tokens"));
    let cached_opt = nested_number_field(usage, &["input_tokens_details", "cached_tokens"])
        .or_else(|| nested_number_field(usage, &["prompt_tokens_details", "cached_tokens"]))
        .or_else(|| number_field(usage, "cached_tokens"));
    let cache_write_opt =
        nested_number_field(usage, &["input_tokens_details", "cache_write_tokens"])
            .or_else(|| {
                nested_number_field(usage, &["prompt_tokens_details", "cache_write_tokens"])
            })
            .or_else(|| number_field(usage, "cache_write_tokens"));
    let reasoning_opt = nested_number_field(usage, &["output_tokens_details", "reasoning_tokens"])
        .or_else(|| nested_number_field(usage, &["completion_tokens_details", "reasoning_tokens"]))
        .or_else(|| number_field(usage, "reasoning_tokens"));
    let image_input_opt = nested_number_field(usage, &["input_tokens_details", "image_tokens"])
        .or_else(|| nested_number_field(body, &["tool_usage", "image_gen", "input_tokens"]));
    let image_output_opt = nested_number_field(usage, &["output_tokens_details", "image_tokens"])
        .or_else(|| nested_number_field(body, &["tool_usage", "image_gen", "output_tokens"]));
    let total_opt = number_field(usage, "total_tokens");

    let has_usage = input_opt.is_some()
        || output_opt.is_some()
        || cached_opt.is_some()
        || cache_write_opt.is_some()
        || reasoning_opt.is_some()
        || image_input_opt.is_some()
        || image_output_opt.is_some()
        || total_opt.is_some();

    if !has_usage {
        return None;
    }

    let input_tokens = input_opt.unwrap_or_default();
    let output_tokens = output_opt.unwrap_or_default();
    let total_tokens = total_opt.unwrap_or_else(|| input_tokens.saturating_add(output_tokens));

    Some(CapturedUsage {
        input_tokens: Some(input_tokens),
        output_tokens: Some(output_tokens),
        cached_input_tokens: Some(cached_opt.unwrap_or_default()),
        cache_write_input_tokens: Some(cache_write_opt.unwrap_or_default()),
        reasoning_output_tokens: Some(reasoning_opt.unwrap_or_default()),
        image_input_tokens: Some(image_input_opt.unwrap_or_default()),
        image_output_tokens: Some(image_output_opt.unwrap_or_default()),
        total_tokens: Some(total_tokens),
        service_tier: None,
        terminal: false,
    })
}

fn extract_service_tier(container: &Value) -> Option<String> {
    container
        .get("service_tier")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|tier| !tier.is_empty() && tier.len() <= MAXIMUM_SERVICE_TIER_BYTES)
        .map(str::to_owned)
}

fn number_field(object: &Value, key: &str) -> Option<u64> {
    object.get(key).and_then(Value::as_u64)
}

fn nested_number_field(value: &Value, path: &[&str]) -> Option<u64> {
    let mut current = value;
    for segment in path {
        current = current.get(*segment)?;
    }
    current.as_u64()
}
