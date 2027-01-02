//! 粘性缓存键的纯函数实现：既有标识提取、确定性 UUIDv5 派生与 JSON 正文按字节最小化注入
//!
//! 本模块不依赖网络、异步运行时或宿主客户端，确保在单元测试中可完整验证稳定性、隔离性与幂等性。

use std::{collections::BTreeSet, ops::Range};

use gateway_plugin_sdk::call::middleware::MiddlewareHeader;
use serde_json::{Value, value::RawValue};
use sha2::{Digest, Sha256};

use crate::{
    document::{Fields, offset},
    http::{has_non_empty_header, headers as header_values},
};

const DOMAIN_DERIVED: &[u8] = b"cpr-sticky-cache-v1";
const DOMAIN_EXISTING_NORMALIZE: &[u8] = b"cpr-sticky-cache-existing-v1";
const MAXIMUM_EXISTING_KEY_BYTES: usize = 128;
const MAXIMUM_PREFIX_BYTES: usize = 8192;

const HEADER_ALIASES: [&str; 4] = ["session_id", "conversation_id", "x-session-id", "thread-id"];

/// 派生确定性粘性缓存键所需的隔离上下文
#[derive(Debug, Clone, Copy)]
pub struct DerivationContext<'a> {
    pub client_key_id: &'a str,
    pub account_id: &'a str,
    pub provider: &'a str,
    pub model: Option<&'a str>,
}

/// 正文与头补齐开关选项
#[derive(Debug, Clone, Copy)]
pub struct StickyOptions<'a> {
    pub inject_body_key: bool,
    pub inject_session_header: bool,
    pub mirror_thread_header: bool,
    pub extra_headers: &'a [String],
}

/// 最终采用键的来源
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeySource {
    Existing,
    Derived,
}

/// 保守跳过原因（固定枚举标签，不包含任何敏感数据）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkipReason {
    PreviousResponseId,
    NoCallerIdentity,
    NoAnchor,
    NotJsonObject,
}

impl SkipReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PreviousResponseId => "previous_response_id",
            Self::NoCallerIdentity => "no_caller_identity",
            Self::NoAnchor => "no_anchor",
            Self::NotJsonObject => "not_json_object",
        }
    }
}

/// 针对原始 JSON 字节计算补齐计划时的失败分类
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonPlanError {
    InvalidJson,
    Skipped(SkipReason),
}

/// 针对单次出站请求计算出的改写计划
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StickyPlan {
    pub key: String,
    pub source: KeySource,
    /// 非 `None` 表示需要替换出站 JSON 正文；`None` 表示保留原始字节不动
    pub rewritten_body: Option<Vec<u8>>,
    /// 需要写入（缺失或原值为空白）的目标请求头（名称均为小写，值保证安全 ASCII）
    pub headers_to_set: Vec<(String, Vec<u8>)>,
}

impl StickyPlan {
    #[must_use]
    pub fn has_changes(&self) -> bool {
        self.rewritten_body.is_some() || !self.headers_to_set.is_empty()
    }
}

enum PromptCacheKeyField {
    Missing,
    Replaceable(Range<usize>),
    Present(String),
    NonReplaceable(Option<String>),
}

/// 仅基于请求头提取既有粘性标识并计算需要镜像的缺失头（用于压缩正文等跳过正文改写的场景）
#[must_use]
pub(crate) fn plan_headers_only(
    headers: &[MiddlewareHeader],
    options: StickyOptions<'_>,
) -> Option<StickyPlan> {
    let existing = extract_existing_from_headers(headers, options.extra_headers)?;
    let key = normalize_for_header(&existing);
    let headers_to_set = collect_missing_headers(headers, &key, options);
    Some(StickyPlan {
        key,
        source: KeySource::Existing,
        rewritten_body: None,
        headers_to_set,
    })
}

/// 针对原始 JSON 字节与请求头，计算完整的粘性缓存补齐计划。
///
/// 仅解析需要检查的顶层字段，并在注入 `prompt_cache_key` 时按字节原样保留其余所有字段、
/// 键顺序、空白与数字格式，避免 `BTreeMap` 重排破坏上游提示词缓存前缀。
///
/// # Errors
///
/// 非法 UTF-8 / JSON 返回 [`JsonPlanError::InvalidJson`]；满足保守透传条件返回 [`JsonPlanError::Skipped`]
pub fn plan_for_json_bytes(
    headers: &[MiddlewareHeader],
    body: &[u8],
    context: DerivationContext<'_>,
    options: StickyOptions<'_>,
) -> Result<StickyPlan, JsonPlanError> {
    let text = std::str::from_utf8(body).map_err(|_| JsonPlanError::InvalidJson)?;
    let raw: &RawValue = serde_json::from_str(text).map_err(|_| JsonPlanError::InvalidJson)?;
    if !raw.get().starts_with('{') {
        return Err(JsonPlanError::Skipped(SkipReason::NotJsonObject));
    }
    let fields = Fields::parse(text).map_err(|_| JsonPlanError::InvalidJson)?;
    let pck_field = inspect_prompt_cache_key(text, &fields);

    let (key, source) =
        if let Some(existing) = extract_existing(headers, &fields, &pck_field, options) {
            (normalize_for_header(&existing), KeySource::Existing)
        } else {
            let derived = derive_deterministic_key(headers, &fields, context)
                .map_err(JsonPlanError::Skipped)?;
            (derived, KeySource::Derived)
        };

    let headers_to_set = collect_missing_headers(headers, &key, options);
    let rewritten_body = if options.inject_body_key {
        inject_prompt_cache_key(text, &fields, &pck_field, &key)
    } else {
        None
    };

    Ok(StickyPlan {
        key,
        source,
        rewritten_body,
        headers_to_set,
    })
}

/// 针对已解析的 JSON `Value` 与请求头，计算完整的粘性缓存补齐计划
///
/// # Errors
///
/// 满足保守透传条件（非 JSON 对象、含 `previous_response_id`、无调用方隔离标识或无稳定文本锚点）时返回 [`SkipReason`]
pub fn plan_for_json_body(
    headers: &[MiddlewareHeader],
    body: Value,
    context: DerivationContext<'_>,
    options: StickyOptions<'_>,
) -> Result<StickyPlan, SkipReason> {
    if !body.is_object() {
        return Err(SkipReason::NotJsonObject);
    }
    let bytes = serde_json::to_vec(&body).map_err(|_| SkipReason::NotJsonObject)?;
    match plan_for_json_bytes(headers, &bytes, context, options) {
        Ok(plan) => Ok(plan),
        Err(JsonPlanError::Skipped(reason)) => Err(reason),
        Err(JsonPlanError::InvalidJson) => Err(SkipReason::NotJsonObject),
    }
}

/// 判断字符串是否适合作为安全 HTTP 头值（无控制字符/换行，可打印 ASCII 且长度 <= 128）
#[must_use]
pub fn is_safe_header_value(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAXIMUM_EXISTING_KEY_BYTES
        && value.bytes().all(|byte| (0x20..=0x7e).contains(&byte))
}

fn inspect_prompt_cache_key(text: &str, fields: &Fields<'_>) -> PromptCacheKeyField {
    match fields.unique("prompt_cache_key") {
        Ok(None) => PromptCacheKeyField::Missing,
        Ok(Some(raw)) => {
            if raw.get() == "null" {
                return offset(text, raw.get()).map_or(
                    PromptCacheKeyField::NonReplaceable(None),
                    PromptCacheKeyField::Replaceable,
                );
            }
            if let Ok(value) = serde_json::from_str::<String>(raw.get()) {
                let trimmed = value.trim();
                if trimmed.is_empty() {
                    return offset(text, raw.get()).map_or(
                        PromptCacheKeyField::NonReplaceable(None),
                        PromptCacheKeyField::Replaceable,
                    );
                }
                return PromptCacheKeyField::Present(trimmed.to_owned());
            }
            PromptCacheKeyField::NonReplaceable(None)
        }
        Err(_) => {
            // 存在重复键时保守不改写正文，按 JSON 末键优先语义提取既有非空标识
            let existing = fields
                .last("prompt_cache_key")
                .and_then(|raw| serde_json::from_str::<String>(raw.get()).ok())
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty());
            PromptCacheKeyField::NonReplaceable(existing)
        }
    }
}

fn inject_prompt_cache_key(
    text: &str,
    fields: &Fields<'_>,
    pck_field: &PromptCacheKeyField,
    key: &str,
) -> Option<Vec<u8>> {
    let encoded_key = serde_json::to_string(key).ok()?;
    match pck_field {
        PromptCacheKeyField::Replaceable(span) => {
            let mut output = String::with_capacity(text.len() + encoded_key.len());
            output.push_str(&text[..span.start]);
            output.push_str(&encoded_key);
            output.push_str(&text[span.end..]);
            Some(output.into_bytes())
        }
        PromptCacheKeyField::Missing => {
            let (insert_at, needs_comma) = if let Some((_, last_value)) = fields.0.last() {
                (offset(text, last_value.get())?.end, true)
            } else {
                (text.rfind('}')?, false)
            };
            let mut output = String::with_capacity(text.len() + encoded_key.len() + 24);
            output.push_str(&text[..insert_at]);
            if needs_comma {
                output.push(',');
            }
            output.push_str("\"prompt_cache_key\":");
            output.push_str(&encoded_key);
            output.push_str(&text[insert_at..]);
            Some(output.into_bytes())
        }
        PromptCacheKeyField::Present(_) | PromptCacheKeyField::NonReplaceable(_) => None,
    }
}

/// 按既定优先级提取第一个去空白后非空的既有粘性标识
fn extract_existing(
    headers: &[MiddlewareHeader],
    fields: &Fields<'_>,
    pck_field: &PromptCacheKeyField,
    options: StickyOptions<'_>,
) -> Option<String> {
    match pck_field {
        PromptCacheKeyField::Present(value) | PromptCacheKeyField::NonReplaceable(Some(value)) => {
            return Some(value.clone());
        }
        PromptCacheKeyField::Missing
        | PromptCacheKeyField::Replaceable(_)
        | PromptCacheKeyField::NonReplaceable(None) => {}
    }
    if let Some(value) = extract_existing_from_headers(headers, options.extra_headers) {
        return Some(value);
    }
    if let Some(value) = nested_session_id(fields, "client_metadata") {
        return Some(value);
    }
    nested_session_id(fields, "metadata")
}

/// 仅从请求头按优先级提取既有标识：`session-id` → 别名头 → 配置的额外粘性头
fn extract_existing_from_headers(
    headers: &[MiddlewareHeader],
    extra_headers: &[String],
) -> Option<String> {
    if let Some(value) = first_non_empty_header(headers, "session-id") {
        return Some(value);
    }
    for alias in HEADER_ALIASES {
        if let Some(value) = first_non_empty_header(headers, alias) {
            return Some(value);
        }
    }
    for extra in extra_headers {
        if let Some(value) = first_non_empty_header(headers, extra) {
            return Some(value);
        }
    }
    None
}

/// 若既有标识符合安全 HTTP 头值要求则保留原值，否则改为其 SHA-256 派生的 RFC 4122 v5 UUID
fn normalize_for_header(value: &str) -> String {
    if is_safe_header_value(value) {
        return value.to_owned();
    }
    let mut hasher = Sha256::new();
    feed_field(&mut hasher, b"domain", DOMAIN_EXISTING_NORMALIZE);
    feed_field(&mut hasher, b"existing", value.as_bytes());
    format_uuid_v5(hasher.finalize().into())
}

fn derive_deterministic_key(
    headers: &[MiddlewareHeader],
    fields: &Fields<'_>,
    context: DerivationContext<'_>,
) -> Result<String, SkipReason> {
    if raw_string_field(fields, "previous_response_id")
        .is_some_and(|value| !value.trim().is_empty())
    {
        return Err(SkipReason::PreviousResponseId);
    }

    let caller_id = resolve_caller_identity(context.client_key_id, headers)
        .ok_or(SkipReason::NoCallerIdentity)?;

    let instructions_owned = raw_string_field(fields, "instructions");
    let instructions = instructions_owned
        .as_deref()
        .map(|text| truncate_utf8(text, MAXIMUM_PREFIX_BYTES))
        .unwrap_or("");
    let input_value = fields
        .last("input")
        .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
    let first_user = extract_first_user_text(input_value.as_ref());
    if instructions.trim().is_empty() && first_user.trim().is_empty() {
        return Err(SkipReason::NoAnchor);
    }

    let account_scope = {
        let account = context.account_id.trim();
        if !account.is_empty() {
            account
        } else {
            context.provider.trim()
        }
    };
    let body_model = raw_string_field(fields, "model");
    let model = body_model
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .or_else(|| {
            context
                .model
                .map(str::trim)
                .filter(|value| !value.is_empty())
        })
        .unwrap_or("");

    let mut hasher = Sha256::new();
    feed_field(&mut hasher, b"domain", DOMAIN_DERIVED);
    match caller_id {
        CallerIdentity::ClientKey(id) => feed_field(&mut hasher, b"client_key_id", id.as_bytes()),
        CallerIdentity::AuthorizationDigest(digest) => {
            feed_field(&mut hasher, b"authorization_sha256", &digest);
        }
    }
    feed_field(&mut hasher, b"account_scope", account_scope.as_bytes());
    feed_field(&mut hasher, b"model", model.as_bytes());
    feed_field(&mut hasher, b"instructions", instructions.as_bytes());
    feed_field(&mut hasher, b"first_user", first_user.as_bytes());

    Ok(format_uuid_v5(hasher.finalize().into()))
}

enum CallerIdentity<'a> {
    ClientKey(&'a str),
    AuthorizationDigest([u8; 32]),
}

fn resolve_caller_identity<'a>(
    client_key_id: &'a str,
    headers: &[MiddlewareHeader],
) -> Option<CallerIdentity<'a>> {
    let trimmed = client_key_id.trim();
    if !trimmed.is_empty() {
        return Some(CallerIdentity::ClientKey(trimmed));
    }
    let auth = header_values(headers, "authorization")
        .next()
        .map(<[u8]>::trim_ascii)
        .filter(|value| !value.is_empty())?;
    let digest: [u8; 32] = Sha256::digest(auth).into();
    Some(CallerIdentity::AuthorizationDigest(digest))
}

fn extract_first_user_text(input: Option<&Value>) -> String {
    match input {
        Some(Value::String(text)) => truncate_utf8(text, MAXIMUM_PREFIX_BYTES).to_owned(),
        Some(Value::Array(items)) => {
            for item in items {
                let Some(object) = item.as_object() else {
                    continue;
                };
                if object.get("role").and_then(Value::as_str) != Some("user") {
                    continue;
                }
                return extract_message_content(object.get("content"));
            }
            String::new()
        }
        _ => String::new(),
    }
}

fn extract_message_content(content: Option<&Value>) -> String {
    match content {
        Some(Value::String(text)) => truncate_utf8(text, MAXIMUM_PREFIX_BYTES).to_owned(),
        Some(Value::Array(parts)) => {
            let mut combined = String::new();
            for part in parts {
                let Some(object) = part.as_object() else {
                    continue;
                };
                let kind = object.get("type").and_then(Value::as_str);
                if !matches!(kind, Some("input_text" | "text")) {
                    continue;
                }
                let Some(text) = object.get("text").and_then(Value::as_str) else {
                    continue;
                };
                if text.is_empty() {
                    continue;
                }
                if !combined.is_empty() {
                    if combined.len() >= MAXIMUM_PREFIX_BYTES {
                        break;
                    }
                    combined.push('\n');
                }
                let remaining = MAXIMUM_PREFIX_BYTES.saturating_sub(combined.len());
                if remaining == 0 {
                    break;
                }
                combined.push_str(truncate_utf8(text, remaining));
            }
            combined
        }
        _ => String::new(),
    }
}

fn collect_missing_headers(
    existing_headers: &[MiddlewareHeader],
    key: &str,
    options: StickyOptions<'_>,
) -> Vec<(String, Vec<u8>)> {
    let mut planned = BTreeSet::new();
    let mut additions = Vec::new();
    let value_bytes = key.as_bytes();

    let mut maybe_add = |name: &str| {
        if !planned.insert(name.to_owned()) {
            return;
        }
        if !has_non_empty_header(existing_headers, name) {
            additions.push((name.to_owned(), value_bytes.to_vec()));
        }
    };

    if options.inject_session_header {
        maybe_add("session-id");
    }
    if options.mirror_thread_header {
        maybe_add("thread-id");
    }
    for name in options.extra_headers {
        maybe_add(name);
    }

    additions
}

fn first_non_empty_header(headers: &[MiddlewareHeader], name: &str) -> Option<String> {
    header_values(headers, name).find_map(|value| {
        let text = std::str::from_utf8(value).ok()?.trim();
        (!text.is_empty()).then(|| text.to_owned())
    })
}

fn raw_string_field(fields: &Fields<'_>, name: &str) -> Option<String> {
    let raw = fields.last(name)?;
    serde_json::from_str::<String>(raw.get()).ok()
}

fn nested_session_id(fields: &Fields<'_>, container: &str) -> Option<String> {
    let raw = fields.last(container)?;
    let nested = Fields::parse(raw.get()).ok()?;
    let value = raw_string_field(&nested, "session_id")?;
    let trimmed = value.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn truncate_utf8(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

fn feed_field(hasher: &mut Sha256, tag: &[u8], data: &[u8]) {
    hasher.update((tag.len() as u64).to_be_bytes());
    hasher.update(tag);
    hasher.update((data.len() as u64).to_be_bytes());
    hasher.update(data);
}

fn format_uuid_v5(digest: [u8; 32]) -> String {
    let mut b = [0u8; 16];
    b.copy_from_slice(&digest[..16]);
    b[6] = (b[6] & 0x0f) | 0x50;
    b[8] = (b[8] & 0x3f) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        b[0],
        b[1],
        b[2],
        b[3],
        b[4],
        b[5],
        b[6],
        b[7],
        b[8],
        b[9],
        b[10],
        b[11],
        b[12],
        b[13],
        b[14],
        b[15]
    )
}
