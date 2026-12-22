//! 工具搜索能力判定；纯函数，不接触网络、时钟和 JSON 文本

use std::collections::{BTreeMap, BTreeSet};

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

const MAXIMUM_ALIAS_HOPS: usize = 20;

/// 沿宿主的明确映射解析目标，与宿主的步数上限和循环规则一致
///
/// 宿主遇到循环或超长链会退回原名，此时无法确认身份，返回 None
#[must_use]
pub fn resolve<'a>(mappings: &'a Mappings, slug: &'a str) -> Option<&'a str> {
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
pub fn merge<'a>(evidence: impl IntoIterator<Item = &'a Evidence>, model: &str) -> Support {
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
    mappings: &'a Mappings,
    excluded: &BTreeSet<String>,
) -> Option<Candidate<'a>> {
    if !declared.correctable() || excluded.contains(slug) {
        return None;
    }
    let target = resolve(mappings, slug)?;
    (!excluded.contains(target)).then_some(Candidate { slug, target })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Candidate<'a> {
    slug: &'a str,
    target: &'a str,
}

impl Candidate<'_> {
    /// 目标须有正向证据；别名本身若也是已知模型且被明确否定，则身份存在歧义
    #[must_use]
    pub fn supported(self, evidence: &[&Evidence]) -> bool {
        merge(evidence.iter().copied(), self.target) == Support::Supported
            && (self.slug == self.target
                || merge(evidence.iter().copied(), self.slug) != Support::Unsupported)
    }
}
