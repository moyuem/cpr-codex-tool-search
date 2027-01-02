//! /v1/models 的 HTTP 适配：资格判断、有界缓冲与无损交回
//!
//! SDK 的 HttpCall 收走正文后，无法把已读前缀与剩余正文一起交回并保留原响应关联，
//! 因此这里直接使用同一公开合同的线协议类型，解码校验与 HttpCall::try_from 保持一致

use std::{
    collections::{BTreeMap, VecDeque},
    future::Future,
    pin::Pin,
    time::Duration,
};

use gateway_plugin_sdk::{
    ErrorCode, PluginFault, Stage,
    call::middleware::{
        HANDLE_METHOD, MiddlewareBodyRead, MiddlewareHeader, NEXT_METHOD, http as wire,
    },
    client::{
        CallReply, HostClient, MiddlewareInput, MiddlewareOutput, PluginCall, PullResponseFuture,
        PullResponseStream, ResponseStream, SessionError,
    },
};
use serde_json::Value;
use tokio::time::{Instant, timeout_at};

use crate::capability::Mappings;

/// 单个目录响应的缓冲上限；原生条目自带提示词，单条可达数十 KiB
pub const MAXIMUM_BODY_BYTES: usize = 8 * 1024 * 1024;
/// 单次正文读取量；为流帧标记留一字节，并低于宿主默认分块上限
const READ_BYTES: usize = 64 * 1024 - 1;

/// 缓冲目录正文的等待上限，同时不超过剩余处理预算的一半
const BUFFER_TIMEOUT: Duration = Duration::from_secs(10);

const DATA_FRAME: u8 = 0;
const TRAILERS_FRAME: u8 = 1;

pub(crate) fn invalid_contract() -> PluginFault {
    PluginFault::new(ErrorCode::InvalidInput, "宿主返回了不符合合同的 HTTP 数据")
}

pub struct CatalogCall {
    call: wire::Call,
    pub host: HostClient,
}

impl MiddlewareInput for CatalogCall {
    type Output = CatalogReply;

    fn accepts(stage: Stage) -> bool {
        stage == Stage::Http
    }

    fn decode(call: PluginCall) -> Result<Self, PluginFault> {
        if call.method != HANDLE_METHOD
            || call.context.stage != Stage::Http
            || !call.payload.is_empty()
        {
            return Err(invalid_contract());
        }
        let input: wire::Call =
            serde_json::from_value(call.params).map_err(|_| invalid_contract())?;
        if call.context.request_id.as_ref() != Some(&input.request_id) {
            return Err(invalid_contract());
        }
        Ok(Self {
            call: input,
            host: call.host,
        })
    }
}

/// 从 Codex 目录请求中取出的最小上下文，不含请求头、查询原文或正文
#[derive(Debug, PartialEq, Eq)]
pub struct CatalogRequest {
    pub mappings: Mappings,
    pub config_revision: u64,
}

impl CatalogCall {
    /// 仅识别 Codex 目录请求；设置不可用时无法确认别名与配置版本，同样视为不处理
    #[must_use]
    pub fn catalog_request(&self) -> Option<CatalogRequest> {
        let request = &self.call.request;
        if request.method != "GET"
            || !is_codex_catalog_uri(&request.uri)
            || headers(&request.headers, "anthropic-version")
                .next()
                .is_some()
        {
            return None;
        }
        Some(CatalogRequest {
            mappings: mappings(&request.settings)?,
            config_revision: self
                .call
                .settings_sources
                .get("config_revision")?
                .as_u64()?,
        })
    }

    /// 消费自身以保证每次进入处理器只执行一次后续链路，请求原样转交
    ///
    /// # Errors
    ///
    /// 下游失败时返回原错误，不重放
    pub async fn next(self) -> Result<CatalogReply, PluginFault> {
        let params = serde_json::to_value(self.call.request).map_err(|_| invalid_contract())?;
        let reply = self
            .host
            .call(NEXT_METHOD, params, Vec::new())
            .await
            .map_err(SessionError::into_plugin_fault)?;
        if !reply.payload.is_empty() {
            return Err(invalid_contract());
        }
        let response: wire::Response =
            serde_json::from_value(reply.result).map_err(|_| invalid_contract())?;
        if matches!(response.body, wire::Body::Bytes | wire::Body::Stream) {
            return Err(invalid_contract());
        }
        Ok(CatalogReply {
            response,
            payload: Vec::new(),
            stream: None,
        })
    }
}

fn is_codex_catalog_uri(uri: &str) -> bool {
    let (path, query) = uri_path_and_query(uri);
    let mut versions = url::form_urlencoded::parse(query.as_bytes())
        .filter_map(|(name, value)| (name == "client_version").then_some(value));
    // 重复参数由宿主拒绝，插件不猜测取值
    path == "/v1/models"
        && matches!((versions.next(), versions.next()), (Some(value), None) if !value.trim().is_empty())
}

/// 剥离片段、查询与绝对 URI 的主机部分，返回 `(path, query)`
pub(crate) fn uri_path_and_query(uri: &str) -> (&str, &str) {
    let without_fragment = uri.split_once('#').map_or(uri, |(before, _)| before);
    let (raw_path, query) = without_fragment
        .split_once('?')
        .unwrap_or((without_fragment, ""));
    let path = match raw_path.split_once("://") {
        Some((_, rest)) => rest.find('/').map_or("", |start| &rest[start..]),
        None => raw_path,
    };
    (path, query)
}

fn mappings(settings: &Value) -> Option<Mappings> {
    settings
        .get("model_mappings")?
        .as_object()?
        .iter()
        .map(|(alias, target)| Some((alias.clone(), target.as_str()?.to_owned())))
        .collect::<Option<BTreeMap<_, _>>>()
}

pub(crate) fn headers<'a>(
    headers: &'a [MiddlewareHeader],
    name: &'a str,
) -> impl Iterator<Item = &'a [u8]> {
    headers
        .iter()
        .filter(move |header| header.name.eq_ignore_ascii_case(name))
        .map(|header| header.value.as_slice())
}

pub(crate) fn has_non_empty_header(headers: &[MiddlewareHeader], name: &str) -> bool {
    self::headers(headers, name).any(|value| !value.trim_ascii().is_empty())
}

pub(crate) fn is_identity_encoding(list: &[MiddlewareHeader]) -> bool {
    headers(list, "content-encoding").all(|value| {
        let value = value.trim_ascii();
        value.is_empty() || value.eq_ignore_ascii_case(b"identity")
    })
}

pub(crate) fn has_json_content_type(list: &[MiddlewareHeader]) -> bool {
    let mut types = headers(list, "content-type");
    matches!((types.next(), types.next()), (Some(value), None)
        if value
            .split(|byte| *byte == b';')
            .next()
            .is_some_and(|media| media.trim_ascii().eq_ignore_ascii_case(b"application/json")))
}

/// 单值 application/json，且没有内容编码
pub(crate) fn is_plain_json(list: &[MiddlewareHeader]) -> bool {
    has_json_content_type(list) && is_identity_encoding(list)
}

pub(crate) fn has_oversized_content_length(
    list: &[MiddlewareHeader],
    maximum_bytes: usize,
) -> bool {
    headers(list, "content-length").any(|value| {
        std::str::from_utf8(value)
            .ok()
            .and_then(|value| value.trim().parse::<u64>().ok())
            .is_some_and(|length| length > maximum_bytes as u64)
    })
}

/// 正文已改动时：就地更新首个 `Content-Length`、去重多余长度头，并移除已失效的摘要/校验头
pub(crate) fn update_modified_body_headers(
    list: &mut Vec<MiddlewareHeader>,
    body_len: usize,
    strip_etag: bool,
) {
    const STALE_DIGESTS: [&str; 4] = ["digest", "content-digest", "repr-digest", "content-md5"];
    let mut updated_length = Some(body_len.to_string().into_bytes());
    list.retain_mut(|header| {
        if header.name.eq_ignore_ascii_case("content-length") {
            if let Some(new_length) = updated_length.take() {
                header.value = new_length;
                return true;
            }
            return false;
        }
        if strip_etag && header.name.eq_ignore_ascii_case("etag") {
            return false;
        }
        !STALE_DIGESTS
            .iter()
            .any(|stale| header.name.eq_ignore_ascii_case(stale))
    });
}

/// 交还宿主的响应；默认保留下游响应关联，正文可为原句柄、完整字节或续接流
pub struct CatalogReply {
    response: wire::Response,
    payload: Vec<u8>,
    stream: Option<ResponseStream>,
}

impl MiddlewareOutput for CatalogReply {
    fn encode(self) -> Result<CallReply, PluginFault> {
        Ok(CallReply::stream(
            serde_json::to_value(self.response).map_err(|_| invalid_contract())?,
            self.payload,
            self.stream
                .unwrap_or_else(|| ResponseStream::from_chunks(Vec::new())),
        ))
    }
}

impl CatalogReply {
    #[must_use]
    pub fn is_successful_json(&self) -> bool {
        self.response.status == 200
            && !self.response.session
            && is_plain_json(&self.response.headers)
    }

    /// 读取完整正文；声明长度已超限时不读取，读取中途无法继续时改为续接流交回
    pub async fn buffer(&mut self, host: &HostClient) -> Option<Vec<u8>> {
        let wire::Body::Handle { handle } = &self.response.body else {
            return None;
        };
        if has_oversized_content_length(&self.response.headers, MAXIMUM_BODY_BYTES) {
            return None;
        }
        let deadline = Instant::now()
            + host.remaining_budget().map_or(BUFFER_TIMEOUT, |remaining| {
                BUFFER_TIMEOUT.min(remaining / 2)
            });
        let mut reader = BodyReader::new(host.clone(), handle.clone());
        let mut frames = VecDeque::new();
        let mut length = 0;
        let tail = loop {
            // 下游正文过慢时改为续接流，避免耗尽处理预算而丢失本来可用的响应
            let Ok(read) = timeout_at(deadline, reader.read()).await else {
                break Tail::Continue(reader);
            };
            match read {
                Ok(Some(BodyFrame::Data(data))) => {
                    if data.is_empty() {
                        continue;
                    }
                    length += data.len();
                    if data.len() <= READ_BYTES {
                        frames.push_back(BodyFrame::Data(data));
                    } else {
                        for part in data.chunks(READ_BYTES) {
                            frames.push_back(BodyFrame::Data(part.to_vec()));
                        }
                    }
                    if length > MAXIMUM_BODY_BYTES {
                        break Tail::Continue(reader);
                    }
                }
                // 修改正文会使尾部头中的摘要失效，带尾部头的响应整体按原样交回
                Ok(Some(trailers)) => {
                    frames.push_back(trailers);
                    break Tail::Continue(reader);
                }
                Ok(None) => {
                    let mut body = Vec::with_capacity(length);
                    for frame in frames {
                        if let BodyFrame::Data(data) = frame {
                            body.extend(data);
                        }
                    }
                    return Some(body);
                }
                Err(fault) => break Tail::Fault(fault),
            }
        };
        self.response.body = wire::Body::Stream;
        self.stream = Some(ResponseStream::pull(Box::new(Replay { frames, tail })));
        None
    }

    /// 正文已完整读出但未改动，按原字节交回，响应头保持不变
    #[must_use]
    pub fn with_original(self, body: Vec<u8>) -> Self {
        self.with_body(body)
    }

    /// 正文已改动，修正长度并移除不再成立的校验值；缓存隔离策略保持不变
    #[must_use]
    pub fn with_corrected(mut self, body: Vec<u8>) -> Self {
        update_modified_body_headers(&mut self.response.headers, body.len(), true);
        self.with_body(body)
    }

    fn with_body(mut self, body: Vec<u8>) -> Self {
        self.response.body = if body.is_empty() {
            wire::Body::Empty
        } else {
            wire::Body::Bytes
        };
        self.payload = body;
        self
    }
}

enum BodyFrame {
    Data(Vec<u8>),
    Trailers(Vec<MiddlewareHeader>),
}

impl BodyFrame {
    fn encode(self) -> Result<Vec<u8>, PluginFault> {
        match self {
            Self::Data(data) => {
                let mut bytes = Vec::with_capacity(1 + data.len());
                bytes.push(DATA_FRAME);
                bytes.extend(data);
                Ok(bytes)
            }
            Self::Trailers(headers) => {
                let mut bytes = vec![TRAILERS_FRAME];
                serde_json::to_writer(&mut bytes, &headers).map_err(|_| invalid_contract())?;
                Ok(bytes)
            }
        }
    }
}

type Pending = Pin<Box<dyn Future<Output = Result<Option<BodyFrame>, PluginFault>> + Send>>;

/// 宿主正文句柄的逐帧读取；读取中途被放弃时保留未完成的回调，不丢失已出队的字节
struct BodyReader {
    host: HostClient,
    handle: String,
    pending: Option<Pending>,
}

impl BodyReader {
    fn new(host: HostClient, handle: String) -> Self {
        Self {
            host,
            handle,
            pending: None,
        }
    }

    async fn read(&mut self) -> Result<Option<BodyFrame>, PluginFault> {
        let pending = self
            .pending
            .get_or_insert_with(|| Box::pin(read_frame(self.host.clone(), self.handle.clone())));
        let result = pending.await;
        self.pending = None;
        result
    }
}

async fn read_frame(host: HostClient, handle: String) -> Result<Option<BodyFrame>, PluginFault> {
    let params = serde_json::to_value(MiddlewareBodyRead {
        handle,
        maximum_bytes: u32::try_from(READ_BYTES).map_err(|_| invalid_contract())?,
    })
    .map_err(|_| invalid_contract())?;
    let reply = host
        .call(wire::BODY_READ_METHOD, params, Vec::new())
        .await
        .map_err(SessionError::into_plugin_fault)?;
    let read: wire::BodyRead =
        serde_json::from_value(reply.result).map_err(|_| invalid_contract())?;
    match (read.eof, read.trailers) {
        (true, None) if reply.payload.is_empty() => Ok(None),
        (false, Some(headers)) if reply.payload.is_empty() => {
            Ok(Some(BodyFrame::Trailers(headers)))
        }
        (false, None) => Ok(Some(BodyFrame::Data(reply.payload))),
        _ => Err(invalid_contract()),
    }
}

enum Tail {
    Continue(BodyReader),
    Fault(PluginFault),
    End,
}

/// 先重放已读帧，再续读剩余正文；读取错误在前缀之后原样传播
struct Replay {
    frames: VecDeque<BodyFrame>,
    tail: Tail,
}

impl PullResponseStream for Replay {
    fn next(&mut self) -> PullResponseFuture<'_> {
        Box::pin(async move {
            if let Some(frame) = self.frames.pop_front() {
                return Some(frame.encode());
            }
            let frame = match &mut self.tail {
                Tail::Continue(reader) => reader.read().await.transpose()?,
                Tail::Fault(_) => {
                    let Tail::Fault(fault) = std::mem::replace(&mut self.tail, Tail::End) else {
                        return None;
                    };
                    Err(fault)
                }
                Tail::End => return None,
            };
            if frame.is_err() {
                self.tail = Tail::End;
            }
            Some(frame.and_then(BodyFrame::encode))
        })
    }
}
