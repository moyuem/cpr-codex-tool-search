# Codex 工具搜索能力修正

CPR 插件 `local.codex-tool-search`。它修正 `GET /v1/models` 返回的 Codex 目录中错误的 `supports_search_tool` 声明，让 Codex 客户端能对受影响的模型按需加载 MCP 和 Apps 工具。工具搜索与网页搜索无关，插件不处理后者。

能力依据来自你指定的官方订阅账号的原生目录。上游新增或撤回某个模型的支持后，下一次成功同步会自动生效，不需要维护模型名单、重新打包或重启。

## 问题从哪来

中转或 API Key 线路通常只提供普通模型列表（`{"data":[{"id":…}]}`）。CPR 读取时只保留 ID 和显示名，再合成一份 Codex 画像，其中 `supports_search_tool` 固定为 `false`，即使中转自己写了 `true` 也会被丢弃。这个 `false` 表示“不知道”，客户端却按“不支持”处理。

官方订阅账号的目录原样透传，不受影响。

## 要求

| 项目 | 值 |
| --- | --- |
| 宿主 | `codex-proxy-rs` `=3.68.0-rc.4`，仅声明实际验证过的版本 |
| 平台 | Linux x86_64，glibc 2.34 或更高（官方镜像满足） |
| 协议 | 清单 v2，进程协议 v7，中间件 v6，只挂载 `/v1/models` |
| SDK 与 CLI | 均固定到 `bba94881d03dd4c0559a30f7bcbe3b5e1573175e` |

插件以 `trustedProcess` 运行，与网关同权限，没有沙箱。安装前请核对来源和 SHA-256。

## 安装与启用

1. 在“插件管理”上传 `local.codex-tool-search-0.1.0-x86_64-unknown-linux-gnu.tar.gz`，核对摘要后安装。
2. 安装后插件会以默认配置启用，此时**只透传，不修正**。
3. 填写“可信来源账号 ID”，确认“模型命名空间无歧义”，保存。
4. 用受影响线路的 Client Key 请求 `/v1/models?client_version=<客户端版本>`，与修改前比较。
5. Codex 客户端会缓存目录，刷新目录并新建会话后再观察工具加载。

### 选择可信来源

- 选能导出原生 Codex 目录的**官方订阅账号**，并确认套餐与要修正的线路可用的模型范围相当。
- 不要填中转账号，也不要填上游是另一套 CPR 的账号。它们的目录可能已被改写，插件无法识别。
- 一个来源即可工作。多个来源明确给出相反结论时，该模型不修正。

### 确认命名空间

HTTP 层看不到每个条目实际由哪个提供方承接，插件只能按完整的模型 ID 对应。只有同时满足以下条件时才打开 `namespaceConfirmed`：

- 对外提供的同名模型都来自 `provider` 指定的提供方，没有其他提供方的同名模型；
- 没有其他插件发布与全局映射同名、但指向不同目标的别名；
- 受影响线路确实能承接工具搜索。个别模型不行时，填入 `excludedModels`。

## 配置

| 键 | 默认值 | 说明 |
| --- | --- | --- |
| `trustedAccountIds` | 空 | 可信账号 ID，英文逗号分隔，最多 8 个。为空时只透传 |
| `provider` | `openai` | 可信账号必须属于该提供方 |
| `namespaceConfirmed` | `false` | 见上节。关闭时只透传 |
| `excludedModels` | 空 | 明确不兼容的模型 ID，命中原名或映射目标时保持原值。通常留空 |
| `refreshIntervalSeconds` | `900` | 刷新间隔，60 至 86400 |
| `evidenceTtlSeconds` | `3600` | 证据有效期，60 至 604800，不得小于刷新间隔 |
| `syncTimeoutMilliseconds` | `3000` | 单次同步超时，200 至 20000 |

默认值的依据：宿主自身约每小时刷新一次目录，15 分钟的间隔能较快跟上新模型，1 小时的有效期不长于宿主对自身目录的容忍度。客户端读取目录只等几秒，同步必须更短。

## 判定规则

只处理本次响应中已有的条目，按顺序判断：

1. 已经是 `true`：不动。
2. 条目异常、ID 重复、字段是字符串或数字，或在 `excludedModels` 中：不动。
3. 至少一个有效来源为 `true`，且没有来源为 `false`：把 `false`、`null` 或缺失改为 `true`。
4. 其他情况（冲突、无证据、已撤回、已过期）：保留宿主原值。

模型 ID 按宿主的全局映射解析别名，遇到循环不处理。插件从不增删模型，也不改其他字段。未修改时返回原始字节；修改后会更新 `Content-Length` 并移除失效的 `ETag` 和摘要头。

## 刷新与过期

- **按需刷新**：没有后台任务。距上次成功同步超过刷新间隔后，下一次 Codex 目录请求触发同步，并发请求共用一次。
- **费用**：每次同步会让每个可信账号向上游读取一次模型目录，不产生推理请求。
- **暂时失败**（超时、限流、5xx、文档无效）：未过期的旧证据继续可用。从 30 秒起加倍退避，上限为刷新间隔。
- **明确拒绝**（账号不存在、已停用、无法导出原生目录等）：立即作废该来源的证据。
- **配置变化**：宿主配置版本改变后，所有旧证据立即作废并重新读取。
- 任何失败都不会让目录请求失败，最多增加一次同步超时的等待。

## 排障

宿主不展示插件的标准错误，并且只记录事件名的 SHA-256。在宿主日志中按 `gateway_plugin` 目标查找下表的值。`catalog.checked` 为 debug 级别。

| 事件 | 含义与处理 | `event` 的值 |
| --- | --- | --- |
| `config.inactive` | 未填来源或未确认命名空间，当前只透传 | `c25109992ce3afbe710019151ec9d1f24b89367ca4c29a63b117ac85444340a2` |
| `sync.completed` | 全部来源同步成功 | `a6f749b8c89c0da8ff7f390a5667506a5a3846fdd1e77a8cd6805a62c7394d3b` |
| `sync.incomplete` | 部分来源失败，查看同时出现的 `source.*` | `35161b4cb0a76dcea5f286c98d1f2edda0d7ef77743a706b0d9ac870b1ed98f9` |
| `sync.failed` | 全部来源失败 | `c85b6ee4e1326b36cfa7ae5ba798ee22b52a49f267cb674377f10e58e2ad320e` |
| `source.not_found` | 账号不存在，或不属于 `provider` | `c21682f6bd358086416139f69bc5709a6442f8427709d28b833e3c7af4ecec47` |
| `source.disabled` | 账号已停用 | `37be4d1b78461f53d7781a3f5275e663c8a7e2e954732c9f8e858e767f21c913` |
| `source.rejected` | 宿主拒绝导出，通常是该账号没有原生 Codex 目录 | `47b2aae002458e2df8c6305a9f975fa49c6db361ce25f003dd985b2f35950ce3` |
| `source.timeout` | 上游较慢。持续出现时调大 `syncTimeoutMilliseconds` | `4c56a00dfab974576129e0d0a69d0be679b938cb6b58e611d65172f003b9c959` |
| `source.unavailable` | 限流、上游或宿主暂时故障，会自动重试 | `57a0140cbc757d925deeeab6fa4e7c7d9f835538f81c7f40ce960e4aa9c8e74f` |
| `source.invalid_document` | 导出内容不完整或结构异常，整份不采用 | `ec12723dc76d62ab75107397019bf05007429ce9ccfe26a5cdafca66cb0a4f99` |
| `source.stale` | 观测时间超过有效期，检查主机时钟 | `84099c8deffa96e13d293213a41fe5ab6e729308d81a335362ec56bb512a56b9` |
| `catalog.checked` | 已核对一次目录 | `a89bdf4aeae9ba95b89938ef0c096e13bc58031ae9e3cca4066af4db6782e12f` |
| `catalog.passthrough` | 响应超过 8 MiB、带尾部头、读取中断或无法解析，已原样交回 | `c13b5ea4711c2fb2a50bffbaf74727aaa76b42bb06995e19484e85d33696e2a1` |

同步正常但某个模型仍为 `false` 时，在管理端导出可信账号的目录，确认其中有该模型且 `supports_search_tool` 为 `true`。

## 停用与回退

在“插件管理”停用即可，新请求立即恢复宿主原始目录。插件没有持久化数据，也不改账号、路由或宿主设置。临时停止修正也可以清空 `trustedAccountIds`。客户端需刷新目录并新建会话。

## 已知限制

- HTTP 层看不到条目的实际提供方和其他插件发布的别名，因此需要人工确认命名空间。
- 排在本插件之后的中间件仍可能改写目录。
- 经 Sub2API 访问时，它可能自行合成目录，须与 CPR 直连分开验证。
- 目录字段变为 `true` 只说明客户端可以使用工具搜索，不等于已经节省 Token。

## 开发

在仓库根目录执行，需要 Rust 1.99.1：

```bash
set -euo pipefail
manifest=examples/codex-tool-search/backend/Cargo.toml
export RUST_MIN_STACK=16777216
cargo fmt --manifest-path "$manifest" --check
cargo clippy --manifest-path "$manifest" --all-targets --all-features --locked -- -D warnings
cargo test --manifest-path "$manifest" --locked
bash -n scripts/package-codex-tool-search
cargo install --locked --git https://github.com/zyycn/codex-proxy-rs.git \
  --rev bba94881d03dd4c0559a30f7bcbe3b5e1573175e codex-proxy-plugin-cli --root .tools
PLUGIN_CLI="$PWD/.tools/bin/cpr-plugin" bash scripts/package-codex-tool-search x86_64-unknown-linux-gnu
```

安装包和校验文件输出到 `dist/`。网络较慢、卡在更新 crates.io 索引时，可设置 `CARGO_HTTP_MULTIPLEXING=false`。

要对归档内的二进制重跑进程测试，解包后设置 `CPR_TOOL_SEARCH_TEST_BINARY=<解包目录>/bin/plugin`，再执行 `cargo test … process::`。

| 模块 | 职责 |
| --- | --- |
| `capability.rs` | 能力判定，纯函数 |
| `document.rs` | 目录解析与按字节改写 |
| `source.rs` | 核对可信账号并读取原生目录 |
| `sync.rs` | 刷新、过期、退避与并发合并 |
| `http.rs` | HTTP 会话适配、有界缓冲与原样回放 |
| `app.rs` | 处理器注册与编排 |

升级宿主版本时，同时更新 SDK、CLI 的固定提交和 `engines`，并重跑全部检查。
