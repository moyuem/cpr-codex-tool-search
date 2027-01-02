//! 工具搜索能力判定；纯函数，不接触网络、时钟和 JSON 文本

use std::collections::{BTreeMap, BTreeSet};

use serde::Deserialize;

/// 可信来源对单个模型的声明
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Support {
    Supported,
    Unsupported,
    Unknown,
}

/// 单个可信来源的最小能力快照：规范标识到声明
pub type Evidence = BTreeMap<String, Support>;

/// 宿主对本次请求生效的别名映射
pub type Mappings = BTreeMap<String, String>;

/// 待判定目录条目的当前值；Invalid 表示类型错误或重复声明
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Declared {
    Enabled,
    Disabled,
    Null,
    Missing,
    Invalid,
}

impl Declared {
    #[must_use]
    pub const fn correctable(self) -> bool {
        matches!(self, Self::Disabled | Self::Null | Self::Missing)
    }
}

/// 目录条目声明的展示可见性；CPR 为普通 API 目录中的生图/语音等专用模型标记为 hide
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Visibility {
    List,
    Hide,
    Other,
}

/// 无可信原生目录证据时的兜底策略
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FallbackMode {
    /// 仅依赖可信来源或显式允许列表
    #[default]
    Off,
    /// 对 visibility 为 list 的常规条目开启，自动跳过 hide 专用模型
    ListedModels,
    /// 对所有可修正条目开启，不区分 visibility
    AllModels,
}

/// 模型匹配规则：精确标识或非空前缀通配（末尾单个 `*`）
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum ModelPattern {
    Exact(String),
    Prefix(String),
}

impl ModelPattern {
    /// 规则为空、仅含 `*` 或在非末尾位置包含 `*` 时返回 None
    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        let token = raw.trim();
        if token.is_empty() {
            return None;
        }
        if let Some(prefix) = token.strip_suffix('*') {
            if prefix.is_empty() || prefix.contains('*') {
                return None;
            }
            Some(Self::Prefix(prefix.to_owned()))
        } else if token.contains('*') {
            None
        } else {
            Some(Self::Exact(token.to_owned()))
        }
    }

    #[must_use]
    pub fn matches(&self, model: &str) -> bool {
        match self {
            Self::Exact(exact) => model == exact,
            Self::Prefix(prefix) => model.starts_with(prefix),
        }
    }
}

#[must_use]
fn matches_any(patterns: &[ModelPattern], model: &str) -> bool {
    patterns.iter().any(|pattern| pattern.matches(model))
}

const MAXIMUM_ALIAS_HOPS: usize = 20;

/// 沿宿主的明确映射解析目标，与宿主的步数上限和循环规则一致
///
/// 宿主遇到循环或超长链会退回原名，此时无法确认身份，返回 None
#[must_use]
fn resolve<'a>(mappings: &'a Mappings, slug: &'a str) -> Option<&'a str> {
    let mut current = slug;
    let mut seen = BTreeSet::new();
    for _ in 0..MAXIMUM_ALIAS_HOPS {
        let Some(target) = mappings.get(current) else {
            return Some(current);
        };
        if !seen.insert(current) || seen.contains(target.as_str()) {
            return None;
        }
        current = target;
    }
    None
}

/// 合并同级可信来源：任一明确否定即否决，至少一个明确肯定才支持
fn merge<'a>(evidence: impl IntoIterator<Item = &'a Evidence>, model: &str) -> Support {
    let mut merged = Support::Unknown;
    for source in evidence {
        match source.get(model) {
            Some(Support::Unsupported) => return Support::Unsupported,
            Some(Support::Supported) => merged = Support::Supported,
            Some(Support::Unknown) | None => {}
        }
    }
    merged
}

/// 可以尝试修正的条目身份；不满足前置条件时返回 None，调用方据此避免无谓同步
#[must_use]
pub fn candidate<'a>(
    slug: &'a str,
    declared: Declared,
    visibility: Visibility,
    mappings: &'a Mappings,
    excluded: &[ModelPattern],
) -> Option<Candidate<'a>> {
    if !declared.correctable() || matches_any(excluded, slug) {
        return None;
    }
    let target = resolve(mappings, slug)?;
    (!matches_any(excluded, target)).then_some(Candidate {
        slug,
        target,
        visibility,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Candidate<'a> {
    slug: &'a str,
    target: &'a str,
    visibility: Visibility,
}

impl Candidate<'_> {
    /// 先以可信来源为准（含否决），无结论时再按显式允许列表与兜底策略判定
    #[must_use]
    pub fn supported(
        self,
        evidence: &[&Evidence],
        included: &[ModelPattern],
        fallback: FallbackMode,
    ) -> bool {
        let target_support = merge(evidence.iter().copied(), self.target);
        let slug_vetoed = self.slug != self.target
            && merge(evidence.iter().copied(), self.slug) == Support::Unsupported;
        if target_support == Support::Unsupported || slug_vetoed {
            return false;
        }
        if target_support == Support::Supported {
            return true;
        }
        if matches_any(included, self.slug) || matches_any(included, self.target) {
            return true;
        }
        match fallback {
            FallbackMode::Off => false,
            FallbackMode::ListedModels => self.visibility == Visibility::List,
            FallbackMode::AllModels => true,
        }
    }
}
