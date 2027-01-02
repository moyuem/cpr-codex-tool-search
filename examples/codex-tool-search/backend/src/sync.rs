//! 能力证据的惰性同步：并发合并、整体替换、有界陈旧与失败退避

use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use gateway_plugin_sdk::{call::host::LogLevel, client::HostClient};
use tokio::{
    task::JoinSet,
    time::{Instant, timeout},
};

use crate::{
    app::Clock,
    capability::Evidence,
    config::Config,
    diagnostics::Event,
    source::{self, Failure, Observation},
};

/// 失败后的首次重试间隔，之后逐次加倍，上限为正常刷新间隔
const RETRY_BASE: Duration = Duration::from_secs(30);
/// 同步结束后仍须留给响应交付的调用预算
const BUDGET_RESERVE: Duration = Duration::from_secs(1);

pub struct Synchronizer {
    config: Arc<Config>,
    clock: Clock,
    /// 同一时刻至多一次同步；持有者取消时自动释放，由等待者接手
    gate: tokio::sync::Mutex<()>,
    state: Mutex<State>,
}

/// 只保存模型标识与能力声明，不保存完整目录或任何用户响应
struct State {
    /// 证据所属的宿主配置版本；账号、代理、密钥或映射变化都会使其改变
    revision: Option<u64>,
    held: Vec<Option<Held>>,
    next_due: Option<Instant>,
    failures: u32,
}

struct Held {
    evidence: Arc<Evidence>,
    valid_until: Instant,
}

struct View {
    live: Vec<Arc<Evidence>>,
    due: bool,
}

impl Synchronizer {
    #[must_use]
    pub fn new(config: Arc<Config>, clock: Clock) -> Self {
        Self {
            state: Mutex::new(State {
                revision: None,
                held: config.sources.iter().map(|_| None).collect(),
                next_due: None,
                failures: 0,
            }),
            config,
            clock,
            gate: tokio::sync::Mutex::new(()),
        }
    }

    /// 返回当前有效的各来源证据，必要时先同步；任何失败都只会减少证据
    pub async fn evidence(&self, revision: u64, host: &HostClient) -> Vec<Arc<Evidence>> {
        let view = self.view(revision);
        if !view.due {
            return view.live;
        }
        let gate = if view.live.is_empty() {
            // 没有可用证据时等待进行中的同步，避免首批并发请求各自访问上游
            match timeout(self.budget(host), self.gate.lock()).await {
                Ok(gate) => gate,
                Err(_) => return Vec::new(),
            }
        } else {
            match self.gate.try_lock() {
                Ok(gate) => gate,
                Err(_) => return view.live,
            }
        };
        let events = if self.view(revision).due {
            self.synchronize(revision, host).await
        } else {
            Vec::new()
        };
        drop(gate);
        for event in events {
            event.emit(host).await;
        }
        self.view(revision).live
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// 配置版本变化时立即作废旧来源的证据与退避状态
    fn view(&self, revision: u64) -> View {
        let now = Instant::now();
        let mut state = self.state();
        if state.revision != Some(revision) {
            state.revision = Some(revision);
            state.held.iter_mut().for_each(|held| *held = None);
            state.next_due = None;
            state.failures = 0;
        }
        View {
            live: state
                .held
                .iter()
                .flatten()
                .filter(|held| held.valid_until > now)
                .map(|held| Arc::clone(&held.evidence))
                .collect(),
            due: state.next_due.is_none_or(|due| due <= now),
        }
    }

    fn budget(&self, host: &HostClient) -> Duration {
        host.remaining_budget()
            .map_or(self.config.sync_timeout, |remaining| {
                self.config
                    .sync_timeout
                    .min(remaining.saturating_sub(BUDGET_RESERVE))
            })
    }

    async fn synchronize(&self, revision: u64, host: &HostClient) -> Vec<Event> {
        let started = Instant::now();
        let budget = self.budget(host);
        if budget.is_zero() {
            return Vec::new();
        }
        let results = self.collect(host, started + budget).await;
        self.commit(revision, results, started)
    }

    /// 在同一截止时间内并发读取全部来源；被取消时任务随 JoinSet 一并终止
    async fn collect(
        &self,
        host: &HostClient,
        deadline: Instant,
    ) -> Vec<Result<Observation, Failure>> {
        let sources = &self.config.sources;
        let eligible = source::eligibility(host, &self.config.provider, sources, deadline).await;
        let mut tasks = JoinSet::new();
        let mut results = Vec::with_capacity(sources.len());
        for (index, (account, eligible)) in sources.iter().zip(eligible).enumerate() {
            // 未按时完成的来源保持超时结论
            results.push(eligible.and(Err(Failure::TIMEOUT)));
            if eligible.is_ok() {
                let (host, account, clock) =
                    (host.clone(), account.clone(), Arc::clone(&self.clock));
                tasks.spawn(async move {
                    let result = source::observe(&host, &account, || clock(), deadline).await;
                    (index, result)
                });
            }
        }
        while let Some(finished) = tasks.join_next().await {
            if let Ok((index, result)) = finished {
                results[index] = result;
            }
        }
        results
    }

    /// 一次性提交全部来源的结果，读者不会看到部分更新
    fn commit(
        &self,
        revision: u64,
        results: Vec<Result<Observation, Failure>>,
        started: Instant,
    ) -> Vec<Event> {
        let now = Instant::now();
        let mut events = Vec::new();
        let mut state = self.state();
        if state.revision != Some(revision) {
            return events;
        }
        let total = results.len();
        let mut succeeded = 0;
        let mut models = 0;
        for (held, result) in state.held.iter_mut().zip(results) {
            let result = result.and_then(|observation| {
                self.config
                    .evidence_ttl
                    .checked_sub(observation.age)
                    .filter(|remaining| !remaining.is_zero())
                    .map(|remaining| (observation.evidence, now + remaining))
                    .ok_or(Failure::STALE)
            });
            match result {
                Ok((evidence, valid_until)) => {
                    succeeded += 1;
                    models += evidence.len();
                    *held = Some(Held {
                        evidence: Arc::new(evidence),
                        valid_until,
                    });
                }
                Err(failure) => {
                    if failure.disqualified {
                        *held = None;
                    }
                    events.push(
                        Event::new(failure.code, LogLevel::Warn).http_status(failure.http_status),
                    );
                }
            }
        }
        let wait = if succeeded == total {
            state.failures = 0;
            self.config.refresh_interval
        } else {
            let wait = RETRY_BASE
                .saturating_mul(2_u32.saturating_pow(state.failures))
                .min(self.config.refresh_interval);
            state.failures = state.failures.saturating_add(1);
            wait
        };
        state.next_due = Some(now + wait);
        let summary = match succeeded {
            0 => Event::new("sync.failed", LogLevel::Warn),
            count if count < total => Event::new("sync.incomplete", LogLevel::Warn),
            _ => Event::new("sync.completed", LogLevel::Info),
        };
        events.push(
            summary
                .count("sources", total)
                .count("succeeded", succeeded)
                .count("models", models)
                .elapsed(now.saturating_duration_since(started)),
        );
        events
    }
}
