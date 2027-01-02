//! 可信来源读取：核对账号归属，经宿主只读导出接口取得原生目录，压缩为能力证据

use std::{collections::BTreeMap, time::Duration};

use gateway_plugin_sdk::{
    call::{
        data::{AccountFactsPage, AccountFactsQuery},
        middleware::{MiddlewareHeader, http::Version},
    },
    client::{HostClient, HttpBody, HttpFrame, HttpRequest, HttpResponse},
};
use serde::Deserialize;
use serde_json::value::RawValue;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::time::{Instant, timeout, timeout_at};

use crate::{
    capability::{Declared, Evidence, Support},
    document::Catalog,
    http::{MAXIMUM_BODY_BYTES, has_oversized_content_length, is_plain_json},
};

const EXPORT_PATH: &str = "/api/admin/accounts/models/catalog";
const ACCOUNTS_PAGE: u16 = 200;
const MAXIMUM_ACCOUNT_PAGES: usize = 50;
/// 容忍主机时钟回拨；更远的未来时间说明观测时间不可信
const CLOCK_TOLERANCE: time::Duration = time::Duration::minutes(5);
const CLOSE_TIMEOUT: Duration = Duration::from_millis(200);

/// 一次成功读取的能力证据及其年龄
#[derive(Debug)]
pub struct Observation {
    pub evidence: Evidence,
    pub age: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Failure {
    pub code: &'static str,
    pub http_status: Option<u16>,
    /// 来源已明确失去资格，旧证据必须立即作废；否则可沿用未过期的旧证据
    pub disqualified: bool,
}

impl Failure {
    pub const TIMEOUT: Self = Self::transient("source.timeout");
    pub const STALE: Self = Self::transient("source.stale");
    const UNAVAILABLE: Self = Self::transient("source.unavailable");
    const INVALID_DOCUMENT: Self = Self::transient("source.invalid_document");
    const NOT_FOUND: Self = Self::disqualified("source.not_found");
    const DISABLED: Self = Self::disqualified("source.disabled");
    const REJECTED: Self = Self::disqualified("source.rejected");

    const fn transient(code: &'static str) -> Self {
        Self {
            code,
            http_status: None,
            disqualified: false,
        }
    }

    const fn disqualified(code: &'static str) -> Self {
        Self {
            code,
            http_status: None,
            disqualified: true,
        }
    }

    const fn from_status(status: u16) -> Self {
        // 未知账号、无权限、非原生目录等是确定性拒绝；冲突、限流与上游错误是暂时性的
        let failure = match status {
            400 | 401 | 403 | 404 | 405 | 410 | 422 => Self::REJECTED,
            _ => Self::UNAVAILABLE,
        };
        Self {
            http_status: Some(status),
            ..failure
        }
    }
}

/// 逐个核对配置账号存在、启用且属于指定提供方；宿主事实不可用时整体按暂时失败处理
pub async fn eligibility(
    host: &HostClient,
    provider: &str,
    accounts: &[String],
    deadline: Instant,
) -> Vec<Result<(), Failure>> {
    let facts = timeout_at(deadline, account_states(host, provider, accounts))
        .await
        .unwrap_or(Err(Failure::TIMEOUT));
    accounts
        .iter()
        .map(|account| match &facts {
            Ok(facts) => match facts.get(account) {
                Some(true) => Ok(()),
                Some(false) => Err(Failure::DISABLED),
                None => Err(Failure::NOT_FOUND),
            },
            Err(failure) => Err(*failure),
        })
        .collect()
}

async fn account_states(
    host: &HostClient,
    provider: &str,
    accounts: &[String],
) -> Result<BTreeMap<String, bool>, Failure> {
    let mut states = BTreeMap::new();
    let mut cursor = None;
    for _ in 0..MAXIMUM_ACCOUNT_PAGES {
        let page: AccountFactsPage = host
            .accounts()
            .facts(AccountFactsQuery {
                provider_id: Some(provider.to_owned()),
                cursor,
                limit: ACCOUNTS_PAGE,
            })
            .await
            .map_err(|_| Failure::UNAVAILABLE)?;
        for account in page.accounts {
            // 不依赖宿主筛选，避免把其他提供方的同名模型当作证据
            if account.provider_id == provider && accounts.contains(&account.account_id) {
                states.insert(account.account_id, account.enabled);
            }
        }
        cursor = page.next_cursor;
        if cursor.is_none() || states.len() == accounts.len() {
            return Ok(states);
        }
    }
    Err(Failure::UNAVAILABLE)
}

/// 读取单个可信账号的原生目录
///
/// # Errors
///
/// 超时、宿主拒绝、上游失败或文档不可信时返回失败分类，不返回部分证据
pub async fn observe(
    host: &HostClient,
    account: &str,
    now: impl Fn() -> OffsetDateTime,
    deadline: Instant,
) -> Result<Observation, Failure> {
    let account: String = url::form_urlencoded::byte_serialize(account.as_bytes()).collect();
    let remaining = deadline.saturating_duration_since(Instant::now());
    // 只发送固定的内容协商头，不携带调用方的请求头、Cookie 或正文
    let request = HttpRequest {
        settings: serde_json::Value::Null,
        method: "GET".to_owned(),
        uri: format!("{EXPORT_PATH}?accountId={account}"),
        version: Version::Http11,
        headers: vec![MiddlewareHeader {
            name: "accept".to_owned(),
            value: b"application/json".to_vec(),
        }],
        timeout_ms: Some(
            u64::try_from(remaining.as_millis())
                .unwrap_or(u64::MAX)
                .max(1),
        ),
        body: HttpBody::empty(),
    };
    let mut response = timeout_at(deadline, host.admin().dispatch(request))
        .await
        .map_err(|_| Failure::TIMEOUT)?
        .map_err(|_| Failure::UNAVAILABLE)?;
    let body = timeout_at(deadline, read(&mut response))
        .await
        .unwrap_or(Err(Failure::TIMEOUT));
    if body.is_err() {
        let _ = timeout(CLOSE_TIMEOUT, response.body.close()).await;
    }
    parse(&body?, now())
}

async fn read(response: &mut HttpResponse) -> Result<Vec<u8>, Failure> {
    if response.status != 200 {
        return Err(Failure::from_status(response.status));
    }
    if !is_plain_json(&response.headers)
        || has_oversized_content_length(&response.headers, MAXIMUM_BODY_BYTES)
    {
        return Err(Failure::INVALID_DOCUMENT);
    }
    let mut body = Vec::new();
    while let Some(frame) = response
        .body
        .read()
        .await
        .map_err(|_| Failure::UNAVAILABLE)?
    {
        if let HttpFrame::Data(data) = frame {
            if body.len().saturating_add(data.len()) > MAXIMUM_BODY_BYTES {
                return Err(Failure::INVALID_DOCUMENT);
            }
            body.extend(data);
        }
    }
    Ok(body)
}

#[derive(Deserialize)]
struct Envelope<'a> {
    code: u16,
    #[serde(borrow)]
    data: Option<Export<'a>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Export<'a> {
    model_count: usize,
    observed_at: Option<String>,
    #[serde(borrow)]
    catalog: &'a RawValue,
}

fn parse(body: &[u8], now: OffsetDateTime) -> Result<Observation, Failure> {
    let envelope: Envelope<'_> =
        serde_json::from_slice(body).map_err(|_| Failure::INVALID_DOCUMENT)?;
    let export = envelope
        .data
        .filter(|_| envelope.code == 200)
        .ok_or(Failure::INVALID_DOCUMENT)?;
    let observed = export
        .observed_at
        .and_then(|text| OffsetDateTime::parse(&text, &Rfc3339).ok())
        .filter(|observed| *observed - now <= CLOCK_TOLERANCE)
        .ok_or(Failure::INVALID_DOCUMENT)?;
    let catalog =
        Catalog::parse(export.catalog.get().as_bytes()).map_err(|_| Failure::INVALID_DOCUMENT)?;
    // 含无法识别或重复条目的文档不能说明完整可见集合，整份不采用
    if catalog.ambiguous > 0 || catalog.entries().len() != export.model_count {
        return Err(Failure::INVALID_DOCUMENT);
    }
    Ok(Observation {
        evidence: catalog
            .entries()
            .iter()
            .map(|entry| {
                let support = match entry.declared {
                    Declared::Enabled => Support::Supported,
                    Declared::Disabled => Support::Unsupported,
                    Declared::Null | Declared::Missing | Declared::Invalid => Support::Unknown,
                };
                (entry.slug.clone(), support)
            })
            .collect(),
        age: Duration::try_from(now - observed).unwrap_or_default(),
    })
}
