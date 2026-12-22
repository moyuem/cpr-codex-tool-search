//! 可编排的宿主资源：下游目录、账号事实、账号目录导出与诊断日志

use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use codex_proxy_plugin_tool_search::app::Clock;
use gateway_plugin_sdk::{ErrorCode, PluginFault};
use serde_json::{Value, json};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

#[derive(Clone, Debug, PartialEq)]
pub enum BodyFrame {
    Data(Vec<u8>),
    Trailers(Vec<(String, Vec<u8>)>),
}

#[derive(Clone)]
pub struct Reply {
    pub status: u16,
    pub headers: Vec<(String, Vec<u8>)>,
    pub frames: VecDeque<BodyFrame>,
    /// 帧发完后的读取错误；None 表示正常结束
    pub fault: Option<PluginFault>,
    pub delay: Duration,
    /// 每次读取正文前的等待
    pub read_delay: Duration,
}

impl Reply {
    pub fn json(status: u16, body: &[u8]) -> Self {
        Self {
            status,
            headers: vec![
                header("content-type", "application/json"),
                header("cache-control", "private, no-store"),
            ],
            frames: [BodyFrame::Data(body.to_vec())].into(),
            fault: None,
            delay: Duration::ZERO,
            read_delay: Duration::ZERO,
        }
    }

    pub fn delayed(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }

    pub fn with_header(mut self, name: &str, value: &str) -> Self {
        self.headers.push(header(name, value));
        self
    }
}

pub fn header(name: &str, value: &str) -> (String, Vec<u8>) {
    (name.to_owned(), value.as_bytes().to_vec())
}

#[derive(Clone)]
pub enum Export {
    /// 原生目录；observed_age 为负时表示来自未来
    Catalog {
        catalog: Value,
        observed_age: i64,
        delay: Duration,
    },
    Raw(Reply),
    /// 首个正文读取永不返回
    HangingBody,
    Hang,
    Fault(ErrorCode),
}

pub fn native(catalog: Value) -> Export {
    Export::Catalog {
        catalog,
        observed_age: 0,
        delay: Duration::ZERO,
    }
}

pub struct State {
    pub downstream: Result<Reply, PluginFault>,
    pub accounts: Vec<(String, String, bool)>,
    pub accounts_fault: bool,
    pub accounts_hang: bool,
    /// 模拟忽略提供方筛选条件的宿主
    pub accounts_unfiltered: bool,
    /// 每页返回的账号数
    pub accounts_page: usize,
    pub exports: BTreeMap<String, Export>,
    pub mappings: Value,
    pub config_revision: Value,
    pub log_hang: bool,
    pub next_calls: usize,
    pub next_requests: Vec<Value>,
    pub export_calls: Vec<String>,
    pub exports_in_flight: usize,
    pub exports_peak: usize,
    pub logs: Vec<(String, BTreeMap<String, Value>)>,
    pub closed: Vec<String>,
    /// 宿主合同的违反记录，会话结束时必须为空
    pub violations: Vec<String>,
}

#[derive(Clone)]
pub struct World {
    state: Arc<Mutex<State>>,
    clock: Clock,
}

impl World {
    pub fn new(downstream: Value) -> Self {
        Self {
            state: Arc::new(Mutex::new(State {
                downstream: Ok(Reply::json(200, &serde_json::to_vec(&downstream).unwrap())),
                accounts: Vec::new(),
                accounts_fault: false,
                accounts_hang: false,
                accounts_unfiltered: false,
                accounts_page: 200,
                exports: BTreeMap::new(),
                mappings: json!({}),
                config_revision: json!(7),
                log_hang: false,
                next_calls: 0,
                next_requests: Vec::new(),
                export_calls: Vec::new(),
                exports_in_flight: 0,
                exports_peak: 0,
                logs: Vec::new(),
                closed: Vec::new(),
                violations: Vec::new(),
            })),
            clock: Arc::new(OffsetDateTime::now_utc),
        }
    }

    pub fn with_clock(mut self, clock: Clock) -> Self {
        self.clock = clock;
        self
    }

    pub fn clock(&self) -> Clock {
        Arc::clone(&self.clock)
    }

    /// 登记启用的可信账号及其目录
    pub fn trusted(self, account: &str, export: Export) -> Self {
        {
            let mut state = self.lock();
            state
                .accounts
                .push((account.to_owned(), "openai".to_owned(), true));
            state.exports.insert(account.to_owned(), export);
        }
        self
    }

    pub fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub fn set_export(&self, account: &str, export: Export) {
        self.lock().exports.insert(account.to_owned(), export);
    }

    pub fn set_downstream(&self, reply: Reply) {
        self.lock().downstream = Ok(reply);
    }

    pub fn set_catalog(&self, catalog: &Value) {
        self.set_downstream(Reply::json(200, &serde_json::to_vec(catalog).unwrap()));
    }

    pub fn export_count(&self) -> usize {
        self.lock().export_calls.len()
    }

    pub fn logged(&self, event: &str) -> bool {
        self.lock().logs.iter().any(|(name, _)| name == event)
    }

    /// 宿主账号目录导出接口的成功响应
    pub fn envelope(&self, catalog: &Value, observed_age: i64) -> Value {
        let observed = (self.clock)() - time::Duration::seconds(observed_age);
        json!({
            "code": 200,
            "message": "success",
            "data": {
                "modelCount": catalog["models"].as_array().map_or(0, Vec::len),
                "observedAt": observed.format(&Rfc3339).unwrap(),
                "catalog": catalog,
            },
        })
    }
}
