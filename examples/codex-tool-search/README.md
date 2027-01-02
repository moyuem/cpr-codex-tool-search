# Codex 工具搜索修正、用量补写与粘性缓存键补齐

CPR 插件 `local.codex-tool-search`，包含三项相互独立的能力：

1. **Codex 工具搜索能力修正**：修正 `GET /v1/models` 返回的 Codex 目录中错误的 `supports_search_tool` 声明，让 Codex 客户端能对受影响的模型按需加载 MCP 和 Apps 工具（工具搜索与网页搜索无关，插件不处理后者）。
2. **缺失 Token 用量自动补写**：当部分上游渠道在发送 `response.completed` 后立即关闭 SSE 流（触发 `upstream.eof`）导致宿主丢失已解析的用量、请求记录 Token 全为空且费用为 `unavailable` 时，插件在 `request` 阶段以零请求体开销（`omitBodyAt: ["request"]`）旁路观察响应帧中的 `usage`，并在 `observer` 收到 `request_completed` 终态事件且确认宿主 Token 为空时，通过宿主公开服务 `pricing.evaluate` 与 `usage.records.write` 自动补写 Token 与计算费用。
3. **出站粘性缓存键自动补齐（默认关闭）**：在 `outbound` 阶段为缺失 `prompt_cache_key` / `session-id` / `thread-id` 的 Responses API HTTP `POST` 请求提取既有标识并镜像补齐，或基于调用方隔离域与稳定会话前缀派生确定性 UUIDv5 键，减少无会话标识客户端访问多号池上游中转站时的缓存未命中。

能力依据优先来自你指定的官方订阅（OAuth）账号原生目录；对于**纯 API Key 接入**（无 OAuth 账号）或 API 线路包含 OAuth 目录未收录的型号（如带日期后缀的快照型号、API 专属型号），可通过 `fallbackMode` 或 `includedModels` 自动适配，无需维护硬编码模型名单、重新打包或重启。

## 问题从哪来

中转或 API Key 线路通常只提供普通模型列表（`{"data":[{"id":…}]}`）。CPR 读取时只保留 ID 和显示名，再合成一份 Codex 画像，其中 `supports_search_tool` 固定为 `false`，即使中转自己写了 `true` 也会被丢弃。这个 `false` 表示“不知道”，客户端却按“不支持”处理。

官方订阅账号的目录原样透传，不受影响。

## 要求

| 项目 | 值 |
| --- | --- |
| 宿主 | `codex-proxy-rs` `>=3.72.0-rc.2, <4.0.0` |
| 平台 | Linux x86_64，glibc 2.34 或更高（官方镜像满足） |
| 协议 | 清单 v2，进程协议 v9，中间件 v7（`http` 仅挂载 `/v1/models`、`request` 启用 `omitBodyAt`、`outbound` 仅在开启粘性缓存补齐时处理），观察器 v2 |
| SDK 与 CLI | 均固定到 `3ba32a0be4d941e073207a4a6a8064304f83c9de` |

插件以 `trustedProcess` 运行，与网关同权限，没有沙箱。安装前请核对来源和 SHA-256。

## 安装与启用

1. 在“插件管理”上传 `local.codex-tool-search-0.3.1-x86_64-unknown-linux-gnu.tar.gz`（或从 GitHub Release 安装），核对摘要后安装。
2. 安装后插件会以默认配置启用：
   - **缺失 Token 用量补写**默认开启（`usageRecoveryEnabled: true`），对宿主已正常记录 Token 的请求不做任何写入；
   - **出站粘性缓存键自动补齐**默认关闭（`stickyCacheEnabled: false`），升级零意外；需开启时建议先在 `stickyCacheAccountIds` 限定单个测试账号验证；
   - **目录修正**默认只透传，直到确认 `namespaceConfirmed` 并选择以下任一配置方案后保存：
   - **纯 API Key 接入（无 OAuth 账号）**：留空 `trustedAccountIds`，打开 `namespaceConfirmed`，将 `fallbackMode` 设为 `listed_models`（自动为所有常规 `visibility: "list"` 模型开启，并跳过 CPR 标记为 `hide` 的生图/实时语音/TTS 专用模型）；若只想针对部分模型开启，保持 `fallbackMode` 为 `off` 并填写 `includedModels`（支持精确 ID 与末尾 `*` 前缀通配，如 `gpt-5.4*`）。
   - **OAuth + API Key 混合接入**：填写官方 OAuth 账号 ID 到 `trustedAccountIds`，打开 `namespaceConfirmed`，按需将 `fallbackMode` 设为 `listed_models`（OAuth 目录中明确为 `false` 的模型仍会被否决，OAuth 未收录的常规 API 型号自动走兜底开启）。
   - **仅严格依据 OAuth 目录**：填写官方 OAuth 账号 ID 到 `trustedAccountIds`，打开 `namespaceConfirmed`，保持 `fallbackMode` 为 `off`。
3. 用受影响线路的 Client Key 请求 `/v1/models?client_version=<客户端版本>`，与修改前比较。
4. Codex 客户端会缓存目录，刷新目录并新建会话后再观察工具加载。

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
| `trustedAccountIds` | 空 | 可信 OAuth 账号 ID，英文逗号分隔，最多 8 个。纯 API Key 场景可留空，配合 `fallbackMode` 或 `includedModels` 使用 |
| `provider` | `openai` | 可信账号必须属于该提供方 |
| `namespaceConfirmed` | `false` | 见上节。关闭时插件始终只透传 |
| `fallbackMode` | `off` | 无原生目录证据时的兜底策略：`off`（不兜底）、`listed_models`（对 `visibility: "list"` 常规条目开启，自动跳过 `hide` 专用模型）、`all_models`（不区分 `visibility` 开启） |
| `includedModels` | 空 | 无原生目录证据时显式允许开启的模型 ID，英文逗号或换行分隔，支持精确 ID 或末尾 `*` 前缀通配（如 `gpt-5.4*`） |
| `excludedModels` | 空 | 明确不兼容的模型 ID，英文逗号或换行分隔，支持精确 ID 或末尾 `*` 前缀通配；命中原名或映射目标时始终保持原值 |
| `refreshIntervalSeconds` | `900` | 刷新间隔，60 至 86400 |
| `evidenceTtlSeconds` | `3600` | 证据有效期，60 至 604800，不得小于刷新间隔 |
| `syncTimeoutMilliseconds` | `3000` | 单次同步超时，200 至 20000 |
| `usageRecoveryEnabled` | `true` | 是否启用缺失 Token 用量旁路补写；关闭后 `request` 阶段直接透传，不读取响应帧 |
| `usageRecoveryPricing` | `true` | 补写 Token 时是否调用宿主 `pricing.evaluate` 同步试算并写回费用 |
| `usageRecoveryAccountIds` | 空 | 可选，仅对指定上游账号 ID 触发缺失 Token 补写（逗号或换行分隔）；留空表示全部账号 |
| `stickyCacheEnabled` | `false` | 出站粘性缓存键自动补齐总开关；关闭时 `outbound` 阶段直接透传，不解析或修改正文 |
| `stickyCacheAccountIds` | 空 | 可选，逗号或换行分隔的上游账号 ID 白名单；留空时对全部 HTTP 上游账号生效 |
| `stickyCacheInjectBodyKey` | `true` | Responses API JSON 请求体缺失、为 `null` 或为空白的 `prompt_cache_key` 时自动写入；已有非空值绝不覆盖 |
| `stickyCacheInjectSessionHeader` | `true` | 出站请求头缺失非空 `session-id` 时自动写入；已有非空值绝不覆盖 |
| `stickyCacheMirrorThreadHeader` | `true` | 出站请求头缺失非空 `thread-id` 且已有或已派生会话键时同步写入 |
| `stickyCacheExtraHeaders` | 空 | 可选，逗号或换行分隔的小写额外镜像头名（`[a-z0-9_-]`，最多 8 个，禁止受保护请求头，如 `session_id,conversation_id,x-session-id`）；仅目标头缺失时补齐 |

默认值的依据：宿主自身约每小时刷新一次目录，15 分钟的间隔能较快跟上新模型，1 小时的有效期不长于宿主对自身目录的容忍度。客户端读取目录只等几秒，同步必须更短。

## 粘性缓存键补齐与能力边界

开启 `stickyCacheEnabled` 后，插件在 `outbound` 阶段仅处理命中账号白名单、目标为 HTTP `POST` 且路径归一化后匹配 `/responses`（兼容带或不带 `/v1` 前缀）的出站请求：

1. **优先保留并镜像既有标识**：依次查找正文顶层 `prompt_cache_key` → 请求头 `session-id` → 别名头（`session_id`、`conversation_id`、`x-session-id`、`thread-id`）→ `client_metadata.session_id` / `metadata.session_id`。命中时不覆盖原有非空字段或请求头，仅镜像补齐缺失的目标字段/头；若既有标识含换行或控制字符，镜像进头时改用其 SHA-256 派生的安全 UUIDv5。
2. **缺失时派生确定性 UUIDv5**：当上述来源全部缺失时，以固定域标签 + 调用方隔离域（`client_key_id`，缺失时退化为 `authorization` 头 SHA-256 摘要）+ `account_id` + `model` + 稳定前缀（`instructions` 与首条 `role == "user"` 文本，各上限 8192 字节）计算确定性 36 位小写 UUIDv5，不引入易变字段，多轮对话保持不变。
3. **保守透传**：遇到 WebSocket、`GET`、非 `/responses` 路径、非 JSON、`> 8 MiB`、解析失败、非空 `previous_response_id`、无调用方隔离标识或无稳定文本锚点时原样透传；遇到 `gzip` / `br` / `zstd` 等压缩正文时绝不破坏压缩字节，仅当请求头已携带可镜像标识时补齐缺失头；改写正文后同步更新既有 `Content-Length` 并移除失效的 `Content-MD5` / `Digest` 头。

**能力边界与验收提示**：
- 本功能仅解决「客户端未传会话/缓存粘性标识」导致的缓存未命中，并支持按上游中转站习惯镜像额外粘性头；
- **无法突破**中转站自身对 `cached_input_tokens` 的比例封顶；
- **无法阻止**忽略粘性标识、强行在内部轮询切号的中转站掉缓存；
- 对于同时缺失 `prompt_cache_key` 与 `stream: false` 的客户端，启用后应先在单个测试账号上通过多轮请求（≥3 轮、长输入）核对上游请求头与缓存命中率，并以 `stream: true` 对照排除中转站非流式通道本身不保缓存的情况。

## 判定规则

只处理本次响应中已有的条目，按顺序判断：

1. 已经是 `true`：不动。
2. 条目异常、ID 重复、字段是字符串或数字，或在 `excludedModels` 中：不动。
3. 可信来源对映射目标（或原名）明确返回 `false`：保持宿主原值（优先于 `includedModels` 与 `fallbackMode`）。
4. 至少一个有效可信来源为 `true`，且没有来源为 `false`：把 `false`、`null` 或缺失改为 `true`。
5. 可信来源无结论（未配置可信来源、可信目录未收录该模型或同步暂不可用）时：
   - 命中 `includedModels`（原名或映射目标）：改为 `true`；
   - 或 `fallbackMode` 为 `all_models`：改为 `true`；
   - 或 `fallbackMode` 为 `listed_models` 且条目 `visibility` 为 `"list"`：改为 `true`；
   - 其余情况保持宿主原值。

模型 ID 按宿主的全局映射解析别名，遇到循环不处理。插件从不增删模型，也不改其他字段。未修改时返回原始字节；修改后会更新 `Content-Length` 并移除失效的 `ETag` 和摘要头。

## 刷新与过期

- **按需刷新**：没有后台任务。距上次成功同步超过刷新间隔后，下一次 Codex 目录请求触发同步，并发请求共用一次。
- **费用**：每次同步会让每个可信账号向上游读取一次模型目录，不产生推理请求。
- **暂时失败**（超时、限流、5xx、文档无效）：未过期的旧证据继续可用。从 30 秒起加倍退避，上限为刷新间隔。
- **明确拒绝**（账号不存在、已停用、无法导出原生目录等）：立即作废该来源的证据。
- **配置变化**：宿主配置版本改变后，所有旧证据立即作废并重新读取。
- 任何失败都不会让目录请求失败，最多增加一次同步超时的等待。

## 排障

宿主不展示插件的标准错误，并且只记录事件名的 SHA-256。在宿主日志中按 `gateway_plugin` 目标查找下表的值。`catalog.checked`、`sticky_cache.applied` 与 `sticky_cache.skipped` 为 debug 级别。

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
| `usage.recovered` | 已为缺失 Token 的完成请求补写用量（及可选计价） | `199dd43d440f1192d85ca371c12e130bc96e5ce9c32c3043d2b135a03b3887b5` |
| `usage.recovery_failed` | 调用宿主 `usage.records.write` 补写失败（已自动重试一次） | `65288963fe0d47d0202b8ff7d07164dfc996dda006e72dcd37fcacef2f8e5580` |
| `sticky_cache.applied` | 已为出站 Responses 请求补齐粘性缓存键或会话请求头（仅记录脱敏布尔/计数与耗时） | `ac68459db2266a2778687ed2bd12bfce016e934647484b755aec4170cfbce5a9` |
| `sticky_cache.skipped` | 出站请求按保守规则跳过（如 `already_present`、`compressed`、`oversize`、`previous_response_id`、`no_anchor`） | `e4e2d890094f7e2f66afa69d4e7752a4696f95cc7743e121098df9464364efa6` |
| `sticky_cache.passthrough` | 出站 JSON 正文解析失败，已原样保留正文放行 | `99f0b136c140f58caf5bfe3dceb6f14e169eac85ffa8ed858478df5229a28e51` |

同步正常但某个模型仍为 `false` 时，在管理端导出可信账号的目录，确认其中有该模型且 `supports_search_tool` 为 `true`。

## 停用与回退

在“插件管理”停用即可，新请求立即恢复宿主原始目录。插件没有持久化数据，也不改账号、路由或宿主设置。临时停止目录修正可清空 `trustedAccountIds`，临时停止粘性缓存键补齐只需关闭 `stickyCacheEnabled`。客户端需刷新目录并新建会话。

## 已知限制

- HTTP 层看不到条目的实际提供方和其他插件发布的别名，因此需要人工确认命名空间。
- 排在本插件之后的中间件仍可能改写目录。
- 经 Sub2API 访问时，它可能自行合成目录，须与 CPR 直连分开验证。
- 目录字段变为 `true` 只说明客户端可以使用工具搜索，不等于已经节省 Token。
- 粘性缓存键补齐执行在选号后的 `outbound` 阶段，仅作用于发往上游中转站的请求，不改变 CPR 自身 `scheduler` 的选号结果。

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
  --rev 3ba32a0be4d941e073207a4a6a8064304f83c9de codex-proxy-plugin-cli --root .tools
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
| `usage_parse.rs` | SSE / JSON / WebSocket 响应帧用量解析，纯函数 |
| `usage_recovery.rs` | 有界内存用量追踪、`pricing.evaluate` 与 `usage.records.write` 补写编排 |
| `sticky_cache_key.rs` | 粘性缓存键既有标识提取、确定性 UUIDv5 派生与正文最小化注入，纯函数 |
| `sticky_cache.rs` | `outbound` 阶段资格守卫、头镜像、长度更新与脱敏诊断 |
| `app.rs` | 多阶段中间件（`http` / `request` / `outbound`）与 `observer` 处理器注册与编排 |

升级宿主版本时，同时更新 SDK、CLI 的固定提交和 `engines`，并重跑全部检查。
