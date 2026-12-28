//! 固定事件码的宿主诊断；不携带账号标识、目录内容或请求内容

use std::{collections::BTreeMap, time::Duration};

use gateway_plugin_sdk::{
    call::host::{LOG, LogLevel, LogRequest},
    client::HostClient,
};
use serde_json::{Value, json};

/// 诊断不得拖慢目录响应
const TIMEOUT: Duration = Duration::from_millis(200);

pub struct Event {
    code: &'static str,
    level: LogLevel,
    fields: BTreeMap<String, Value>,
}

impl Event {
    #[must_use]
    pub fn new(code: &'static str, level: LogLevel) -> Self {
        // 宿主仅保留约定的 status 取值，其他字段只留下指纹
        let status = if level == LogLevel::Warn {
            "failed"
        } else {
            "completed"
        };
        Self {
            code,
            level,
            fields: BTreeMap::from([("status".to_owned(), json!(status))]),
        }
    }

    #[must_use]
    pub fn http_status(mut self, status: Option<u16>) -> Self {
        if let Some(status) = status {
            self.fields
                .insert("response".to_owned(), json!({ "status": status }));
        }
        self
    }

    #[must_use]
    pub fn count(mut self, name: &str, value: usize) -> Self {
        self.fields.insert(name.to_owned(), json!(value));
        self
    }

    #[must_use]
    pub fn count_u64(mut self, name: &str, value: u64) -> Self {
        self.fields.insert(name.to_owned(), json!(value));
        self
    }

    #[must_use]
    pub fn flag(mut self, name: &str, value: bool) -> Self {
        self.fields.insert(name.to_owned(), json!(value));
        self
    }

    #[must_use]
    pub fn tag(mut self, name: &str, value: &'static str) -> Self {
        self.fields.insert(name.to_owned(), json!(value));
        self
    }

    #[must_use]
    pub fn elapsed(mut self, elapsed: Duration) -> Self {
        let milliseconds = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
        self.fields
            .insert("durationMs".to_owned(), json!(milliseconds));
        self
    }

    /// 日志失败、超出预算或超时一律忽略，也不重试
    pub async fn emit(self, host: &HostClient) {
        let request = LogRequest {
            event: self.code.to_owned(),
            level: self.level,
            fields: self.fields,
        };
        if let Ok(params) = serde_json::to_value(request) {
            let _ = tokio::time::timeout(TIMEOUT, host.call(LOG, params, Vec::new())).await;
        }
    }
}
