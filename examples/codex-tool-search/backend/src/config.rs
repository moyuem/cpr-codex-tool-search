//! 实例配置；宿主先按 configurationSchema 校验，这里再校验跨字段约束

use std::{collections::BTreeSet, fmt, time::Duration};

use serde::Deserialize;

use crate::capability::{FallbackMode, ModelPattern};

const MAXIMUM_SOURCES: usize = 8;
const MAXIMUM_EXTRA_HEADERS: usize = 8;
const MAXIMUM_HEADER_NAME_BYTES: usize = 64;
const MAXIMUM_PROVIDER_BYTES: usize = 128;
const MAXIMUM_ACCOUNT_IDS_BYTES: usize = 2048;
const MAXIMUM_MODELS_BYTES: usize = 8192;
const MAXIMUM_EXTRA_HEADERS_BYTES: usize = 512;

const FORBIDDEN_EXTRA_HEADERS: [&str; 14] = [
    "authorization",
    "proxy-authorization",
    "cookie",
    "set-cookie",
    "host",
    "content-length",
    "content-type",
    "content-encoding",
    "transfer-encoding",
    "connection",
    "upgrade",
    "origin",
    "referer",
    "user-agent",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    pub provider: String,
    pub sources: Vec<String>,
    pub namespace_confirmed: bool,
    pub fallback_mode: FallbackMode,
    pub included: Vec<ModelPattern>,
    pub excluded: Vec<ModelPattern>,
    pub refresh_interval: Duration,
    pub evidence_ttl: Duration,
    pub sync_timeout: Duration,
    pub usage_recovery_enabled: bool,
    pub usage_recovery_pricing: bool,
    pub usage_recovery_accounts: BTreeSet<String>,
    pub sticky_cache_enabled: bool,
    pub sticky_cache_accounts: BTreeSet<String>,
    pub sticky_cache_inject_body_key: bool,
    pub sticky_cache_inject_session_header: bool,
    pub sticky_cache_mirror_thread_header: bool,
    pub sticky_cache_extra_headers: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidConfig(&'static str);

impl fmt::Display for InvalidConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "插件配置无效：{}", self.0)
    }
}

impl std::error::Error for InvalidConfig {}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
struct Raw {
    trusted_account_ids: String,
    provider: String,
    namespace_confirmed: bool,
    fallback_mode: FallbackMode,
    included_models: String,
    excluded_models: String,
    refresh_interval_seconds: u64,
    evidence_ttl_seconds: u64,
    sync_timeout_milliseconds: u64,
    usage_recovery_enabled: bool,
    usage_recovery_pricing: bool,
    usage_recovery_account_ids: String,
    sticky_cache_enabled: bool,
    sticky_cache_account_ids: String,
    sticky_cache_inject_body_key: bool,
    sticky_cache_inject_session_header: bool,
    sticky_cache_mirror_thread_header: bool,
    sticky_cache_extra_headers: String,
}

// 依据：每次同步都会让可信账号向上游读取一次目录，宿主自身每小时刷新一次；
// 15 分钟间隔兼顾新模型生效速度与上游读取次数，1 小时有效期不长于宿主对自身目录的容忍度；
// 客户端读取目录的超时只有数秒，同步等待必须更短
impl Default for Raw {
    fn default() -> Self {
        Self {
            trusted_account_ids: String::new(),
            provider: "openai".to_owned(),
            namespace_confirmed: false,
            fallback_mode: FallbackMode::Off,
            included_models: String::new(),
            excluded_models: String::new(),
            refresh_interval_seconds: 900,
            evidence_ttl_seconds: 3600,
            sync_timeout_milliseconds: 3000,
            usage_recovery_enabled: true,
            usage_recovery_pricing: true,
            usage_recovery_account_ids: String::new(),
            sticky_cache_enabled: false,
            sticky_cache_account_ids: String::new(),
            sticky_cache_inject_body_key: true,
            sticky_cache_inject_session_header: true,
            sticky_cache_mirror_thread_header: true,
            sticky_cache_extra_headers: String::new(),
        }
    }
}

impl Config {
    /// # Errors
    ///
    /// 字段类型、范围或跨字段约束不满足时返回错误；错误文本不包含配置值
    pub fn from_value(value: &serde_json::Value) -> Result<Self, InvalidConfig> {
        let raw = Raw::deserialize(value).map_err(|_| InvalidConfig("字段或类型不符合清单"))?;
        if raw.provider.len() > MAXIMUM_PROVIDER_BYTES {
            return Err(InvalidConfig("provider 超出长度上限"));
        }
        let provider = raw.provider.trim();
        if provider.is_empty() || provider.chars().any(|ch| ch.is_whitespace() || ch == ',') {
            return Err(InvalidConfig("provider 必须是单个提供方标识"));
        }
        if raw.trusted_account_ids.len() > MAXIMUM_ACCOUNT_IDS_BYTES {
            return Err(InvalidConfig("可信来源账号列表超出长度上限"));
        }
        let sources: BTreeSet<_> = items(&raw.trusted_account_ids).collect();
        if sources.len() > MAXIMUM_SOURCES {
            return Err(InvalidConfig("可信来源账号超过上限"));
        }
        if raw.included_models.len() > MAXIMUM_MODELS_BYTES
            || raw.excluded_models.len() > MAXIMUM_MODELS_BYTES
        {
            return Err(InvalidConfig("模型匹配规则超出长度上限"));
        }
        let included = patterns(&raw.included_models)?;
        let excluded = patterns(&raw.excluded_models)?;
        if !(60..=86_400).contains(&raw.refresh_interval_seconds) {
            return Err(InvalidConfig("刷新间隔超出范围"));
        }
        if !(60..=604_800).contains(&raw.evidence_ttl_seconds)
            || raw.evidence_ttl_seconds < raw.refresh_interval_seconds
        {
            return Err(InvalidConfig("证据有效期超出范围或小于刷新间隔"));
        }
        if !(200..=20_000).contains(&raw.sync_timeout_milliseconds) {
            return Err(InvalidConfig("同步超时超出范围"));
        }
        if raw.usage_recovery_account_ids.len() > MAXIMUM_ACCOUNT_IDS_BYTES {
            return Err(InvalidConfig("用量补写账号列表超出长度上限"));
        }
        if raw.sticky_cache_account_ids.len() > MAXIMUM_ACCOUNT_IDS_BYTES {
            return Err(InvalidConfig("粘性缓存账号列表超出长度上限"));
        }
        if raw.sticky_cache_extra_headers.len() > MAXIMUM_EXTRA_HEADERS_BYTES {
            return Err(InvalidConfig("额外粘性请求头配置超出长度上限"));
        }
        let sticky_cache_extra_headers = extra_headers(&raw.sticky_cache_extra_headers)?;
        Ok(Self {
            provider: provider.to_owned(),
            sources: sources.into_iter().collect(),
            namespace_confirmed: raw.namespace_confirmed,
            fallback_mode: raw.fallback_mode,
            included,
            excluded,
            refresh_interval: Duration::from_secs(raw.refresh_interval_seconds),
            evidence_ttl: Duration::from_secs(raw.evidence_ttl_seconds),
            sync_timeout: Duration::from_millis(raw.sync_timeout_milliseconds),
            usage_recovery_enabled: raw.usage_recovery_enabled,
            usage_recovery_pricing: raw.usage_recovery_pricing,
            usage_recovery_accounts: items(&raw.usage_recovery_account_ids).collect(),
            sticky_cache_enabled: raw.sticky_cache_enabled,
            sticky_cache_accounts: items(&raw.sticky_cache_account_ids).collect(),
            sticky_cache_inject_body_key: raw.sticky_cache_inject_body_key,
            sticky_cache_inject_session_header: raw.sticky_cache_inject_session_header,
            sticky_cache_mirror_thread_header: raw.sticky_cache_mirror_thread_header,
            sticky_cache_extra_headers,
        })
    }

    /// 未确认命名空间，或既无可信来源也未启用任何 API 线路策略时只透传目录
    #[must_use]
    pub fn active(&self) -> bool {
        self.namespace_confirmed
            && (!self.sources.is_empty()
                || !self.included.is_empty()
                || self.fallback_mode != FallbackMode::Off)
    }

    /// 账号范围留空时对全部账号生效，否则仅匹配配置中的账号标识
    #[must_use]
    pub fn usage_recovery_allows_account(&self, account_id: Option<&str>) -> bool {
        self.usage_recovery_accounts.is_empty()
            || account_id.is_some_and(|id| self.usage_recovery_accounts.contains(id))
    }

    /// 粘性缓存补齐账号范围：留空时对全部 HTTP 上游账号生效，否则仅匹配白名单账号
    #[must_use]
    pub fn sticky_cache_allows_account(&self, account_id: Option<&str>) -> bool {
        self.sticky_cache_accounts.is_empty()
            || account_id.is_some_and(|id| self.sticky_cache_accounts.contains(id))
    }
}

fn items(text: &str) -> impl Iterator<Item = String> + '_ {
    text.split([',', '\n'])
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .map(str::to_owned)
}

fn patterns(text: &str) -> Result<Vec<ModelPattern>, InvalidConfig> {
    let mut rules = BTreeSet::new();
    for item in items(text) {
        let rule = ModelPattern::parse(&item)
            .ok_or(InvalidConfig("模型匹配规则仅支持精确标识或末尾通配符"))?;
        rules.insert(rule);
    }
    Ok(rules.into_iter().collect())
}

fn extra_headers(text: &str) -> Result<Vec<String>, InvalidConfig> {
    let mut seen = BTreeSet::new();
    let mut headers = Vec::new();
    for item in items(text) {
        if item.len() > MAXIMUM_HEADER_NAME_BYTES
            || !item.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_')
            })
        {
            return Err(InvalidConfig(
                "额外粘性请求头名称仅支持小写字母、数字、连字符和下划线且不超过 64 字节",
            ));
        }
        if FORBIDDEN_EXTRA_HEADERS.contains(&item.as_str()) {
            return Err(InvalidConfig("额外粘性请求头包含禁止修改的受保护请求头"));
        }
        if seen.insert(item.clone()) {
            if headers.len() >= MAXIMUM_EXTRA_HEADERS {
                return Err(InvalidConfig("额外粘性请求头数量超过上限"));
            }
            headers.push(item);
        }
    }
    Ok(headers)
}
