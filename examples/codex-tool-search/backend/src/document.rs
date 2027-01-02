//! 保留原始字节的 Codex 目录视图；只定位顶层 models 元素自身的字段

use std::{collections::BTreeSet, fmt, ops::Range};

use serde::{
    Deserialize, Deserializer,
    de::{MapAccess, Visitor},
};
use serde_json::value::RawValue;

use crate::capability::{Declared, Visibility};

const FIELD: &str = "supports_search_tool";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidDocument;

/// 按文本顺序保存键值，重复键不会被静默合并
pub(crate) struct Fields<'a>(pub(crate) Vec<(String, &'a RawValue)>);

impl<'de: 'a, 'a> Deserialize<'de> for Fields<'a> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct FieldsVisitor;
        impl<'de> Visitor<'de> for FieldsVisitor {
            type Value = Fields<'de>;
            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a JSON object")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut fields = Vec::new();
                while let Some(entry) = map.next_entry()? {
                    fields.push(entry);
                }
                Ok(Fields(fields))
            }
        }
        deserializer.deserialize_map(FieldsVisitor)
    }
}

impl<'a> Fields<'a> {
    pub(crate) fn parse(text: &'a str) -> Result<Self, InvalidDocument> {
        serde_json::from_str(text).map_err(|_| InvalidDocument)
    }

    /// 键不存在返回 Ok(None)，重复出现返回错误
    pub(crate) fn unique(&self, name: &str) -> Result<Option<&'a RawValue>, InvalidDocument> {
        let mut found = self.0.iter().filter(|(key, _)| key == name);
        match (found.next(), found.next()) {
            (value, None) => Ok(value.map(|(_, value)| *value)),
            _ => Err(InvalidDocument),
        }
    }

    /// 返回按文本顺序最后一个匹配该键的值
    pub(crate) fn last(&self, name: &str) -> Option<&'a RawValue> {
        self.0
            .iter()
            .rev()
            .find(|(key, _)| key == name)
            .map(|(_, value)| *value)
    }
}

pub struct Entry {
    pub slug: String,
    pub declared: Declared,
    pub visibility: Visibility,
    /// 待替换的原值范围；字段缺失时为插入点处的空范围
    span: Range<usize>,
}

pub struct Catalog<'a> {
    text: &'a str,
    entries: Vec<Entry>,
    /// 无法确认标识的元素数，以及标识重复的元素数
    pub ambiguous: usize,
}

impl<'a> Catalog<'a> {
    /// # Errors
    ///
    /// 正文不是 UTF-8 JSON 对象，或没有唯一的顶层 models 数组时返回错误
    pub fn parse(body: &'a [u8]) -> Result<Self, InvalidDocument> {
        let text = std::str::from_utf8(body).map_err(|_| InvalidDocument)?;
        let models = Fields::parse(text)?
            .unique("models")?
            .ok_or(InvalidDocument)?;
        let models: Vec<&RawValue> =
            serde_json::from_str(models.get()).map_err(|_| InvalidDocument)?;
        let total = models.len();
        let mut entries: Vec<_> = models
            .into_iter()
            .filter_map(|model| Entry::parse(text, model.get()))
            .collect();
        let mut seen = BTreeSet::new();
        let repeated: BTreeSet<_> = entries
            .iter()
            .filter(|entry| !seen.insert(entry.slug.as_str()))
            .map(|entry| entry.slug.clone())
            .collect();
        entries.retain(|entry| !repeated.contains(&entry.slug));
        Ok(Self {
            text,
            ambiguous: total - entries.len(),
            entries,
        })
    }

    /// 标识唯一且可确认的条目，保持目录顺序
    #[must_use]
    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }

    /// 将选中条目的声明改为 true，其余字节逐一保留；没有选中项时返回 None
    #[must_use]
    pub fn enable(
        &self,
        mut selected: impl FnMut(usize, &Entry) -> bool,
    ) -> Option<(Vec<u8>, usize)> {
        let mut output: Option<String> = None;
        let mut copied = 0;
        let mut count = 0;
        for (index, entry) in self.entries.iter().enumerate() {
            if !entry.declared.correctable() || !selected(index, entry) {
                continue;
            }
            let buf = output.get_or_insert_with(|| String::with_capacity(self.text.len() + 64));
            buf.push_str(&self.text[copied..entry.span.start]);
            if entry.span.is_empty() {
                buf.push_str(",\"");
                buf.push_str(FIELD);
                buf.push_str("\":");
            }
            buf.push_str("true");
            copied = entry.span.end;
            count += 1;
        }
        let mut output = output?;
        output.push_str(&self.text[copied..]);
        Some((output.into_bytes(), count))
    }
}

impl Entry {
    fn parse(document: &str, element: &str) -> Option<Self> {
        let fields = Fields::parse(element).ok()?;
        let slug: String = serde_json::from_str(fields.unique("slug").ok()??.get()).ok()?;
        if slug.is_empty() {
            return None;
        }
        let visibility = match fields.unique("visibility") {
            Ok(Some(value)) => match serde_json::from_str::<String>(value.get()).as_deref() {
                Ok("list") => Visibility::List,
                Ok("hide") => Visibility::Hide,
                _ => Visibility::Other,
            },
            _ => Visibility::Other,
        };
        let end = offset(document, fields.0.last()?.1.get())?.end;
        let (declared, span) = match fields.unique(FIELD) {
            Ok(None) => (Declared::Missing, end..end),
            Ok(Some(value)) => (
                match value.get() {
                    "true" => Declared::Enabled,
                    "false" => Declared::Disabled,
                    "null" => Declared::Null,
                    _ => Declared::Invalid,
                },
                offset(document, value.get())?,
            ),
            Err(InvalidDocument) => (Declared::Invalid, end..end),
        };
        Some(Self {
            slug,
            declared,
            visibility,
            span,
        })
    }
}

/// `RawValue` 借用自同一份文本，由地址差得到其字节范围
pub(crate) fn offset(document: &str, part: &str) -> Option<Range<usize>> {
    let start = (part.as_ptr() as usize).checked_sub(document.as_ptr() as usize)?;
    let range = start..start.checked_add(part.len())?;
    (document.get(range.clone())? == part).then_some(range)
}
