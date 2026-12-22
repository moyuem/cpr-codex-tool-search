//! 真实插件子进程：协议输出、自动适配与无效配置退出

use std::{
    process::{ExitStatus, Stdio},
    time::Duration,
};

use gateway_plugin_sdk::client::write_frame;
use serde_json::{Value, json};
use tokio::{
    io::AsyncReadExt,
    process::{Child, Command},
    time::timeout,
};

use crate::support::{
    catalog::{catalog, declared, entry},
    configuration,
    host::{Host, hello},
    unseen_model,
    world::{World, native},
};

const LIMIT: Duration = Duration::from_secs(20);

/// 可指定归档内的 release 二进制，默认使用 Cargo 为集成测试构建的真实插件
fn spawn() -> Child {
    let binary = std::env::var_os("CPR_TOOL_SEARCH_TEST_BINARY")
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_codex-proxy-plugin-tool-search").into());
    Command::new(binary)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

async fn exit(child: &mut Child) -> ExitStatus {
    timeout(LIMIT, child.wait()).await.unwrap().unwrap()
}

async fn connect(child: &mut Child, configuration: Value, world: World) -> Host {
    let (reader, writer) = (child.stdout.take().unwrap(), child.stdin.take().unwrap());
    Host::connect(reader, writer, configuration, world).await
}

#[tokio::test]
async fn one_process_adapts_to_an_unseen_model_and_its_withdrawal() {
    let model = unseen_model();
    let mut child = spawn();
    let world = World::new(catalog([entry(&model, false)]))
        .trusted("official", native(catalog([entry("steady", true)])));
    let host = connect(&mut child, configuration("official"), world).await;
    for (export, expected) in [
        (catalog([entry("steady", true)]), false),
        (catalog([entry("steady", true), entry(&model, true)]), true),
        (catalog([entry("steady", true)]), false),
    ] {
        host.world.set_export("official", native(export));
        // 真实时钟下以配置版本变化触发重新取证，周期刷新由虚拟时钟测试覆盖
        {
            let mut state = host.world.lock();
            state.config_revision = json!(state.config_revision.as_u64().unwrap() + 1);
        }
        let visible = timeout(LIMIT, host.codex()).await.unwrap().json();
        assert_eq!(declared(&visible, &model), expected);
    }
    host.shutdown();
    assert!(exit(&mut child).await.success());
}

#[tokio::test]
async fn invalid_configuration_stops_the_process() {
    let mut child = spawn();
    let (mut reader, mut writer) = (child.stdout.take().unwrap(), child.stdin.take().unwrap());
    let configuration = json!({ "evidenceTtlSeconds": 60, "refreshIntervalSeconds": 900 });
    write_frame(&mut writer, &hello(configuration))
        .await
        .unwrap();
    // 握手未完成即退出，标准输出不夹带任何内容
    let mut output = Vec::new();
    timeout(LIMIT, reader.read_to_end(&mut output))
        .await
        .unwrap()
        .unwrap();
    assert!(output.is_empty());
    assert!(!exit(&mut child).await.success());
}
