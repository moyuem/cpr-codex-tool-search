//! 共享的原始 RPC 会话驱动器，供 Request / Outbound / Observer 集成测试复用

use codex_proxy_plugin_tool_search::{app::plugin_with_clock, config::Config};
use gateway_plugin_sdk::{
    CallContext, Frame, Message, PluginFault, Stage,
    client::{PluginSession, SessionConfig, read_frame, write_frame},
};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite, DuplexStream, ReadHalf, WriteHalf};

use super::{host::hello, virtual_clock};

pub struct RawSession<R, W> {
    reader: R,
    writer: W,
    next_id: u64,
}

impl RawSession<ReadHalf<DuplexStream>, WriteHalf<DuplexStream>> {
    pub async fn start(configuration: Value) -> Self {
        let (host, plugin) = tokio::io::duplex(2 * 1024 * 1024);
        let (p_reader, p_writer) = tokio::io::split(plugin);
        let clock = virtual_clock();
        tokio::spawn(async move {
            let session = PluginSession::accept(p_reader, p_writer, SessionConfig::default())
                .await
                .unwrap();
            let config = Config::from_value(&session.handshake().configuration).unwrap();
            session
                .run(plugin_with_clock(config, clock).unwrap())
                .await
                .unwrap();
        });
        let (mut h_reader, mut h_writer) = tokio::io::split(host);
        write_frame(&mut h_writer, &hello(configuration))
            .await
            .unwrap();
        let ready = read_frame(&mut h_reader).await.unwrap();
        assert!(matches!(ready.message, Message::Ready { .. }));
        Self {
            reader: h_reader,
            writer: h_writer,
            next_id: 1,
        }
    }
}

impl<R, W> RawSession<R, W>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    pub fn next_call_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id += 2;
        id
    }

    pub fn call_context(
        call_id: u64,
        stage: Stage,
        timeout_ms: u64,
        resource_stream: bool,
        request_id: String,
    ) -> CallContext {
        CallContext {
            request: None,
            call_id,
            instance_id: "test-instance".to_owned(),
            generation: 1,
            incarnation: "test-session".to_owned(),
            stage,
            timeout_ms,
            resource_stream,
            resource_scope_id: format!("scope-{call_id}"),
            request_id: Some(request_id),
            attempt_id: None,
            account_id: None,
            credential_revision: None,
        }
    }

    pub async fn send(&mut self, frame: &Frame) {
        write_frame(&mut self.writer, frame).await.unwrap();
    }

    pub async fn recv(&mut self) -> Frame {
        read_frame(&mut self.reader).await.unwrap()
    }

    pub async fn reply_resumed(&mut self, id: u64, epoch: u64) {
        self.send(&Frame::control(Message::Resumed { id, epoch }))
            .await;
    }

    pub async fn reply_ok(&mut self, id: u64, result: Value, payload: Vec<u8>) {
        self.send(&Frame {
            message: Message::Result { id, result },
            payload,
        })
        .await;
    }

    pub async fn reply_log_recorded(&mut self, id: u64) {
        self.reply_ok(id, json!({ "recorded": true }), Vec::new())
            .await;
    }

    pub async fn reply_error(&mut self, id: u64, error: PluginFault) {
        self.send(&Frame::control(Message::Error { id, error }))
            .await;
    }

    pub async fn shutdown(mut self) {
        let _ = write_frame(&mut self.writer, &Frame::control(Message::Shutdown)).await;
    }
}
