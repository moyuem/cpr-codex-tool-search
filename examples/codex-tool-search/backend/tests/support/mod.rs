//! 通过公开 RPC 会话驱动真实处理器；只模拟宿主资源，不复制生产判定

pub mod catalog;
pub mod host;
pub mod rpc;
pub mod world;

use std::{sync::Arc, time::Duration};

use codex_proxy_plugin_tool_search::{
    app::{Clock, plugin_with_clock},
    config::Config,
};
use gateway_plugin_sdk::client::{PluginSession, SessionConfig};
use serde_json::{Value, json};
use time::OffsetDateTime;

use host::Host;
use world::World;

/// 与 tokio 虚拟时钟同步推进的墙上时间
pub fn virtual_clock() -> Clock {
    let base = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
    let start = tokio::time::Instant::now();
    Arc::new(move || base + start.elapsed())
}

pub fn configuration(sources: &str) -> Value {
    json!({ "trustedAccountIds": sources, "namespaceConfirmed": true })
}

/// 在内存管道上启动插件会话
pub async fn start(configuration: Value, world: World) -> Host {
    let world = world.with_clock(virtual_clock());
    let clock = world.clock();
    let (host, plugin) = tokio::io::duplex(4 * 1024 * 1024);
    let (reader, writer) = tokio::io::split(plugin);
    tokio::spawn(async move {
        let session = PluginSession::accept(reader, writer, SessionConfig::default())
            .await
            .unwrap();
        let config = Config::from_value(&session.handshake().configuration).unwrap();
        session
            .run(plugin_with_clock(config, clock).unwrap())
            .await
            .unwrap();
    });
    let (reader, writer) = tokio::io::split(host);
    Host::connect(reader, writer, configuration, world).await
}

pub async fn advance(seconds: u64) {
    tokio::time::sleep(Duration::from_secs(seconds)).await;
}

/// 运行期生成、源码中不存在的模型标识
pub fn unseen_model() -> String {
    format!("model-{}", uuid::Uuid::new_v4())
}
