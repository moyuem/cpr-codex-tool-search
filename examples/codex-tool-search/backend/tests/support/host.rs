//! 最小宿主对端：并发调用、协作挂起、信用、取消、一次性正文句柄与响应关联

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use codex_proxy_plugin_tool_search::manifest::{PLUGIN_ID, manifest};
use gateway_plugin_sdk::{
    CallContext, ErrorCode, Frame, Handshake, Message, PROTOCOL_VERSION, PluginFault, Stage,
    call::middleware::{MiddlewareBodyRead, MiddlewareHeader, http as wire},
    client::{read_frame, write_frame},
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{mpsc, oneshot},
};

use super::world::{BodyFrame, Export, Reply, World};

pub const CODEX_URI: &str = "/v1/models?client_version=0.150.0";
const CREDIT_BYTES: u32 = 1024 * 1024;

/// 客户端最终看到的响应
#[derive(Debug, PartialEq)]
pub struct Visible {
    pub status: u16,
    pub headers: Vec<(String, Vec<u8>)>,
    pub body: Vec<u8>,
    pub trailers: Vec<(String, Vec<u8>)>,
    /// 正文中途的读取错误
    pub fault: Option<PluginFault>,
}

impl Visible {
    pub fn json(&self) -> Value {
        assert_eq!(self.status, 200);
        assert!(self.fault.is_none(), "{:?}", self.fault);
        serde_json::from_slice(&self.body).unwrap()
    }

    pub fn header(&self, name: &str) -> Vec<&str> {
        self.headers
            .iter()
            .filter(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| std::str::from_utf8(value).unwrap())
            .collect()
    }
}

pub type Outcome = Result<Visible, PluginFault>;

pub struct Request {
    pub method: &'static str,
    pub uri: String,
    pub headers: Vec<(String, Vec<u8>)>,
    pub timeout_ms: u64,
}

impl Default for Request {
    fn default() -> Self {
        Self {
            method: "GET",
            uri: CODEX_URI.to_owned(),
            headers: vec![
                super::world::header("authorization", "Bearer caller-secret"),
                super::world::header("cookie", "session=caller-cookie"),
            ],
            timeout_ms: 120_000,
        }
    }
}

enum Command {
    Call(u64, Request, oneshot::Sender<Outcome>),
    Cancel(u64),
    Shutdown,
}

pub struct Host {
    commands: mpsc::UnboundedSender<Command>,
    next_id: AtomicU64,
    pub world: World,
}

pub struct Pending {
    pub id: u64,
    outcome: oneshot::Receiver<Outcome>,
}

impl Pending {
    pub async fn wait(self) -> Outcome {
        self.outcome.await.expect("宿主对端提前退出")
    }
}

/// 宿主发起的会话握手
pub fn hello(configuration: Value) -> Frame {
    Frame::control(Message::Hello {
        handshake: Handshake {
            protocol_version: PROTOCOL_VERSION,
            artifact_sha256: "a".repeat(64),
            plugin_id: PLUGIN_ID.to_owned(),
            instance_id: "test-instance".to_owned(),
            generation: 1,
            incarnation: "test-session".to_owned(),
            configuration,
            contributes: manifest().unwrap().contributes,
        },
    })
}

impl Host {
    pub async fn connect<R, W>(
        mut reader: R,
        mut writer: W,
        configuration: Value,
        world: World,
    ) -> Self
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        write_frame(&mut writer, &hello(configuration))
            .await
            .unwrap();
        let ready = read_frame(&mut reader).await.unwrap();
        assert!(matches!(ready.message, Message::Ready { .. }));
        let (frames, received) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Ok(frame) = read_frame(&mut reader).await {
                if frames.send(frame).is_err() {
                    return;
                }
            }
        });
        let (commands, queued) = mpsc::unbounded_channel();
        let (replies, outgoing) = mpsc::unbounded_channel();
        tokio::spawn(
            Peer {
                writer,
                replies,
                world: world.clone(),
                calls: BTreeMap::new(),
                callbacks: BTreeMap::new(),
                handles: std::sync::Arc::default(),
                suspended: BTreeMap::new(),
            }
            .run(queued, received, outgoing),
        );
        Self {
            commands,
            next_id: AtomicU64::new(0),
            world,
        }
    }

    pub fn send(&self, request: Request) -> Pending {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed) * 2 + 1;
        let (sender, outcome) = oneshot::channel();
        self.commands
            .send(Command::Call(id, request, sender))
            .unwrap_or_else(|_| panic!("宿主对端已退出"));
        Pending { id, outcome }
    }

    pub fn cancel(&self, call: &Pending) {
        let _ = self.commands.send(Command::Cancel(call.id));
    }

    pub fn shutdown(&self) {
        let _ = self.commands.send(Command::Shutdown);
    }

    pub async fn request(&self, request: Request) -> Outcome {
        let outcome = self.send(request).wait().await;
        self.verify();
        outcome
    }

    /// Codex 客户端的一次目录请求
    pub async fn codex(&self) -> Visible {
        self.request(Request::default()).await.unwrap()
    }

    pub fn verify(&self) {
        let violations = std::mem::take(&mut self.world.lock().violations);
        assert!(violations.is_empty(), "{violations:?}");
    }
}

struct ActiveCall {
    sender: oneshot::Sender<Outcome>,
    next_handle: Option<String>,
    response: Option<wire::Response>,
    payload: Vec<u8>,
    pending_event: Vec<u8>,
    frames: Vec<BodyFrame>,
    sequence: u64,
    next_calls: usize,
}

struct Handle {
    reply: Reply,
}

type Handles = std::sync::Arc<std::sync::Mutex<BTreeMap<String, Handle>>>;

struct Peer<W> {
    writer: W,
    replies: mpsc::UnboundedSender<Frame>,
    world: World,
    calls: BTreeMap<u64, ActiveCall>,
    callbacks: BTreeMap<u64, u64>,
    handles: Handles,
    suspended: BTreeMap<u64, u64>,
}

impl<W: AsyncWrite + Unpin> Peer<W> {
    async fn run(
        mut self,
        mut commands: mpsc::UnboundedReceiver<Command>,
        mut frames: mpsc::UnboundedReceiver<Frame>,
        mut replies: mpsc::UnboundedReceiver<Frame>,
    ) {
        loop {
            tokio::select! {
                biased;
                frame = frames.recv() => match frame {
                    Some(frame) => self.receive(frame).await,
                    None => return,
                },
                Some(frame) = replies.recv() => self.write(frame).await,
                command = commands.recv() => match command {
                    Some(Command::Call(id, request, sender)) => self.call(id, request, sender).await,
                    Some(Command::Cancel(id)) => {
                        self.write(Frame::control(Message::Cancel { id })).await;
                    }
                    Some(Command::Shutdown) => {
                        self.write(Frame::control(Message::Shutdown)).await;
                    }
                    None => return,
                },
            }
        }
    }

    async fn write(&mut self, frame: Frame) {
        // 插件退出后的写入失败由等待方以通道关闭感知
        let _ = write_frame(&mut self.writer, &frame).await;
    }

    async fn call(&mut self, id: u64, request: Request, sender: oneshot::Sender<Outcome>) {
        let (mappings, revision) = {
            let state = self.world.lock();
            (state.mappings.clone(), state.config_revision.clone())
        };
        let settings = if mappings.is_null() {
            Value::Null
        } else {
            json!({ "model_mappings": mappings })
        };
        let sources = if revision.is_null() {
            Value::Null
        } else {
            json!({ "config_revision": revision, "host": {}, "overrides": {}, "execution": {}, "http_timeout": null })
        };
        let params = serde_json::to_value(wire::Call {
            settings_sources: sources,
            request_id: format!("request-{id}"),
            call_id: format!("call-{id}"),
            parent_call_id: None,
            request: wire::Request {
                settings,
                method: request.method.to_owned(),
                uri: request.uri,
                version: wire::Version::Http11,
                headers: encode(&request.headers),
                timeout_ms: Some(60_000),
                body: wire::Body::Empty,
            },
        })
        .unwrap();
        self.calls.insert(
            id,
            ActiveCall {
                sender,
                next_handle: None,
                response: None,
                payload: Vec::new(),
                pending_event: Vec::new(),
                frames: Vec::new(),
                sequence: 0,
                next_calls: 0,
            },
        );
        self.write(Frame::control(Message::Call {
            id,
            method: "middleware.handle".to_owned(),
            context: CallContext {
                request: None,
                call_id: id,
                instance_id: "test-instance".to_owned(),
                generation: 1,
                incarnation: "test-session".to_owned(),
                stage: Stage::Http,
                timeout_ms: request.timeout_ms,
                resource_stream: true,
                resource_scope_id: format!("scope-{id}"),
                request_id: Some(format!("request-{id}")),
                attempt_id: None,
                account_id: None,
                credential_revision: None,
            },
            params,
        }))
        .await;
        self.write(Frame::control(Message::Credit {
            id,
            bytes: CREDIT_BYTES,
            frames: 128,
        }))
        .await;
    }

    async fn receive(&mut self, frame: Frame) {
        match frame.message {
            Message::Suspend { id, epoch } => {
                self.suspended.insert(id, epoch);
            }
            Message::Resume { id, epoch } => {
                if self.suspended.remove(&id) != Some(epoch) {
                    self.violation("恢复请求与挂起序号不一致");
                }
                self.write(Frame::control(Message::Resumed { id, epoch }))
                    .await;
            }
            Message::CallbackConsumed { id, parent_id } => {
                if self.callbacks.remove(&id) != Some(parent_id) {
                    self.violation("回调消费通知无法关联");
                }
            }
            Message::Callback {
                id,
                parent_id,
                method,
                params,
            } => {
                self.callbacks.insert(id, parent_id);
                self.callback(id, parent_id, &method, params, frame.payload);
            }
            Message::Result { id, result } => {
                let response: wire::Response = serde_json::from_value(result).unwrap();
                if let Some(call) = self.calls.get_mut(&id) {
                    call.response = Some(response);
                    call.payload = frame.payload;
                }
            }
            Message::Stream { id, sequence, more } => {
                let length = u32::try_from(frame.payload.len()).unwrap();
                let Some(call) = self.calls.get_mut(&id) else {
                    return;
                };
                let expected = call.sequence;
                call.sequence = sequence + 1;
                call.pending_event.extend_from_slice(&frame.payload);
                if !more {
                    let event = std::mem::take(&mut call.pending_event);
                    match event.split_first() {
                        Some((0, data)) if !data.is_empty() => {
                            call.frames.push(BodyFrame::Data(data.to_vec()));
                        }
                        Some((1, data)) => {
                            let headers: Vec<MiddlewareHeader> =
                                serde_json::from_slice(data).unwrap();
                            call.frames.push(BodyFrame::Trailers(decode(&headers)));
                        }
                        _ => self.violation("正文流帧编码无效"),
                    }
                }
                if sequence != expected && sequence != expected + 1 {
                    self.violation("正文流序号不连续");
                }
                self.write(Frame::control(Message::Credit {
                    id,
                    bytes: length,
                    frames: 1,
                }))
                .await;
            }
            Message::End { id, error } => self.finish(id, error),
            Message::Error { id, error } => self.complete(id, Err(error)),
            Message::Cancelled { id } => self.complete(
                id,
                Err(PluginFault::new(ErrorCode::Cancelled, "调用已取消")),
            ),
            _ => self.violation("出现未预期的插件消息"),
        }
    }

    fn complete(&mut self, id: u64, outcome: Outcome) {
        self.suspended.remove(&id);
        if let Some(call) = self.calls.remove(&id) {
            let _ = call.sender.send(outcome);
        }
    }

    /// 与宿主一致：Handle 只交付剩余内容，Bytes 与 Stream 以插件提供的正文为准
    fn finish(&mut self, id: u64, error: Option<PluginFault>) {
        let Some(call) = self.calls.get_mut(&id) else {
            return;
        };
        let Some(response) = call.response.take() else {
            return self.violation("流结束早于响应");
        };
        let payload = std::mem::take(&mut call.payload);
        let mut frames = std::mem::take(&mut call.frames);
        let (next_calls, next_handle) = (call.next_calls, call.next_handle.clone());
        if next_calls != 1 {
            self.violation("每次调用必须恰好执行一次 next");
        }
        if next_handle.is_some() && response.response != Some(format!("response-{id}")) {
            self.violation("响应关联丢失");
        }
        let mut fault = error;
        match &response.body {
            wire::Body::Empty => {}
            wire::Body::Bytes => {
                if payload.is_empty() {
                    self.violation("空正文必须使用 Empty");
                }
                frames = vec![BodyFrame::Data(payload)];
            }
            wire::Body::Stream => {}
            wire::Body::Handle { handle } => {
                if Some(handle) != next_handle.as_ref() {
                    self.violation("返回了不属于本次响应的句柄");
                }
                match self.handles.lock().unwrap().remove(handle) {
                    Some(source) => {
                        frames = source.reply.frames.into();
                        fault = fault.or(source.reply.fault);
                    }
                    None => fault = Some(PluginFault::new(ErrorCode::InvalidInput, "句柄已消费")),
                }
            }
        }
        // 插件已经接管的来源目录必须读完或关闭，不能等宿主兜底回收
        let leaked: Vec<_> = self
            .handles
            .lock()
            .unwrap()
            .keys()
            .filter(|handle| handle.starts_with(&format!("export-{id}-")))
            .cloned()
            .collect();
        if !leaked.is_empty() {
            self.violation(&format!("来源正文未释放：{leaked:?}"));
        }
        let mut body = Vec::new();
        let mut trailers = Vec::new();
        for frame in frames {
            match frame {
                BodyFrame::Data(data) => body.extend(data),
                BodyFrame::Trailers(headers) => trailers.extend(headers),
            }
        }
        self.complete(
            id,
            Ok(Visible {
                status: response.status,
                headers: decode(&response.headers),
                body,
                trailers,
                fault,
            }),
        );
    }

    fn violation(&self, message: &str) {
        self.world.lock().violations.push(message.to_owned());
    }

    fn callback(&mut self, id: u64, parent: u64, method: &str, params: Value, payload: Vec<u8>) {
        let replies = self.replies.clone();
        let reply = move |result: Result<(Value, Vec<u8>), PluginFault>| {
            let _ = replies.send(match result {
                Ok((result, payload)) => Frame {
                    message: Message::Result { id, result },
                    payload,
                },
                Err(error) => Frame::control(Message::Error { id, error }),
            });
        };
        let world = self.world.clone();
        let handles = self.handles.clone();
        match method {
            "host.middleware.next" => {
                let downstream = {
                    let mut state = world.lock();
                    state.next_calls += 1;
                    state.next_requests.push(params);
                    state.downstream.clone()
                };
                let handle = format!("next-{parent}");
                if let Some(call) = self.calls.get_mut(&parent) {
                    call.next_calls += 1;
                    if downstream.is_ok() {
                        call.next_handle = Some(handle.clone());
                    }
                }
                tokio::spawn(async move {
                    reply(match downstream {
                        Ok(downstream) => {
                            tokio::time::sleep(downstream.delay).await;
                            Ok(respond(
                                downstream,
                                handle,
                                Some(format!("response-{parent}")),
                                &handles,
                            ))
                        }
                        Err(fault) => Err(fault),
                    });
                });
            }
            "host.http.dispatch" => {
                let request: wire::Request = serde_json::from_value(params).unwrap();
                let account = self.check_dispatch(&request);
                let export = {
                    let mut state = world.lock();
                    state.export_calls.push(account.clone());
                    state.exports_in_flight += 1;
                    state.exports_peak = state.exports_peak.max(state.exports_in_flight);
                    state.exports.get(&account).cloned()
                };
                tokio::spawn(async move {
                    let handle = format!("export-{parent}-{id}");
                    let result = match export {
                        Some(Export::Catalog {
                            catalog,
                            observed_age,
                            delay,
                        }) => {
                            tokio::time::sleep(delay).await;
                            let body = world.envelope(&catalog, observed_age);
                            let body = serde_json::to_vec(&body).unwrap();
                            Ok(respond(Reply::json(200, &body), handle, None, &handles))
                        }
                        Some(Export::Raw(raw)) => {
                            tokio::time::sleep(raw.delay).await;
                            Ok(respond(raw, handle, None, &handles))
                        }
                        Some(Export::HangingBody) => {
                            let mut hanging = Reply::json(200, b"{");
                            hanging.read_delay = Duration::MAX;
                            Ok(respond(hanging, handle, None, &handles))
                        }
                        Some(Export::Hang) => {
                            world.lock().exports_in_flight -= 1;
                            return;
                        }
                        Some(Export::Fault(code)) => Err(PluginFault::new(code, "宿主拒绝")),
                        None => {
                            let body = br#"{"code":404,"message":"not found","data":null}"#;
                            Ok(respond(Reply::json(404, body), handle, None, &handles))
                        }
                    };
                    world.lock().exports_in_flight -= 1;
                    reply(result);
                });
            }
            "host.http.body_read" => {
                let read: MiddlewareBodyRead = serde_json::from_value(params).unwrap();
                let delay = handles
                    .lock()
                    .unwrap()
                    .get(&read.handle)
                    .map_or(Duration::ZERO, |handle| handle.reply.read_delay);
                if delay == Duration::MAX {
                    return;
                }
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    reply(read_body(&read, &handles, &world));
                });
            }
            "host.http.body_close" => {
                let handle = params["handle"].as_str().unwrap().to_owned();
                handles.lock().unwrap().remove(&handle);
                world.lock().closed.push(handle);
                reply(Ok((json!({}), Vec::new())));
            }
            "host.data.accounts.list" => reply_accounts(&world, &payload, reply),
            "host.log" => {
                let mut state = world.lock();
                state.logs.push((
                    params["event"].as_str().unwrap().to_owned(),
                    serde_json::from_value(params["fields"].clone()).unwrap(),
                ));
                if !state.log_hang {
                    drop(state);
                    reply(Ok((json!({ "recorded": true }), Vec::new())));
                }
            }
            other => {
                self.violation(&format!("出现未预期的宿主回调：{other}"));
                reply(Err(PluginFault::new(ErrorCode::Unsupported, "未知方法")));
            }
        }
    }

    /// 来源读取只能是带插件身份的只读目录导出，不得夹带调用方内容
    fn check_dispatch(&self, request: &wire::Request) -> String {
        let (path, query) = request.uri.split_once('?').unwrap_or((&request.uri, ""));
        let query: Vec<(String, String)> = url::form_urlencoded::parse(query.as_bytes())
            .into_owned()
            .collect();
        let names: BTreeSet<_> = request
            .headers
            .iter()
            .map(|header| header.name.to_ascii_lowercase())
            .collect();
        if request.method != "GET"
            || path != "/api/admin/accounts/models/catalog"
            || !matches!(query.as_slice(), [(name, _)] if name == "accountId")
            || !matches!(request.body, wire::Body::Empty)
            || !request.settings.is_null()
            || request.timeout_ms.is_none()
            || names != BTreeSet::from(["accept".to_owned()])
        {
            self.violation("来源读取请求超出只读导出范围");
        }
        query
            .into_iter()
            .next()
            .map_or_else(String::new, |(_, id)| id)
    }
}

fn respond(
    reply: Reply,
    handle: String,
    response: Option<String>,
    handles: &Handles,
) -> (Value, Vec<u8>) {
    let result = wire::Response {
        status: reply.status,
        version: wire::Version::Http11,
        headers: encode(&reply.headers),
        body: wire::Body::Handle {
            handle: handle.clone(),
        },
        response,
        session: false,
    };
    handles.lock().unwrap().insert(handle, Handle { reply });
    (serde_json::to_value(result).unwrap(), Vec::new())
}

fn read_body(
    read: &MiddlewareBodyRead,
    handles: &Handles,
    world: &World,
) -> Result<(Value, Vec<u8>), PluginFault> {
    let mut handles = handles.lock().unwrap();
    let Some(handle) = handles.get_mut(&read.handle) else {
        world
            .lock()
            .violations
            .push("读取了已消费的正文句柄".to_owned());
        return Err(PluginFault::new(ErrorCode::InvalidInput, "句柄不存在"));
    };
    let maximum = usize::try_from(read.maximum_bytes).unwrap();
    match handle.reply.frames.pop_front() {
        Some(BodyFrame::Data(mut data)) => {
            if data.len() > maximum {
                let rest = data.split_off(maximum);
                handle.reply.frames.push_front(BodyFrame::Data(rest));
            }
            Ok((json!({ "eof": false, "trailers": null }), data))
        }
        Some(BodyFrame::Trailers(headers)) => Ok((
            json!({ "eof": false, "trailers": encode(&headers) }),
            Vec::new(),
        )),
        None => {
            let fault = handle.reply.fault.take();
            handles.remove(&read.handle);
            fault.map_or_else(
                || Ok((json!({ "eof": true, "trailers": null }), Vec::new())),
                Err,
            )
        }
    }
}

fn reply_accounts(
    world: &World,
    payload: &[u8],
    reply: impl FnOnce(Result<(Value, Vec<u8>), PluginFault>),
) {
    let query: Value = serde_json::from_slice(payload).unwrap();
    let state = world.lock();
    if state.accounts_hang {
        return;
    }
    if state.accounts_fault {
        drop(state);
        return reply(Err(PluginFault::new(ErrorCode::Fault, "账号事实不可用")));
    }
    let start: usize = query["cursor"]
        .as_str()
        .map_or(0, |cursor| cursor.parse().unwrap());
    let matching: Vec<_> = state
        .accounts
        .iter()
        .filter(|(_, provider, _)| {
            state.accounts_unfiltered
                || query["provider_id"]
                    .as_str()
                    .is_none_or(|wanted| wanted == provider)
        })
        .collect();
    let end = (start + state.accounts_page).min(matching.len());
    let page = json!({
        "schema_version": 1,
        "accounts": matching[start..end].iter().map(|(id, provider, enabled)| json!({
            "account_id": id, "provider_id": provider, "name": "示例", "email": null,
            "group_ids": [], "enabled": enabled, "updated_at_ms": 0,
        })).collect::<Vec<_>>(),
        "next_cursor": (end < matching.len()).then(|| end.to_string()),
    });
    drop(state);
    reply(Ok((json!({}), serde_json::to_vec(&page).unwrap())));
}

fn encode(headers: &[(String, Vec<u8>)]) -> Vec<MiddlewareHeader> {
    headers
        .iter()
        .map(|(name, value)| MiddlewareHeader {
            name: name.clone(),
            value: value.clone(),
        })
        .collect()
}

fn decode(headers: &[MiddlewareHeader]) -> Vec<(String, Vec<u8>)> {
    headers
        .iter()
        .map(|header| (header.name.clone(), header.value.clone()))
        .collect()
}
