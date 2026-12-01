# quant-harness v2 详细工程设计

本文档列出 **quant-harness v2** 的运行目录、配置、Unix Socket 接口、数据归属与回测输入。

---

## 1. 仓库与运行态布局

```text
quant-harness/
├── AGENTS.md                        # T3 Code 人机共创与自动线程只读规范
├── .agents/mcp_config.json          # 通过 stdio 启动 quant-mcp
├── package.json                     # scripts: quant, typecheck, quant-core, quant-storage, quant-watchdog, quant-mcp
├── config/
│   ├── harness.example.json         # v2 主配置模板
│   ├── secrets.exchange.example.json
│   ├── secrets.im.example.json      # 单向飞书/Telegram 推送凭据模板
│   └── secrets.t3.example.json      # T3 Code Webhook URL + HMAC 签名密钥模板
├── deploy/systemd/
│   ├── quant-core.service
│   ├── quant-storage.service
│   └── quant-watchdog.service
├── packages/tools/                  # @quant/tools SDK
│   ├── index.ts                     # 托管/本地入口（含启动 handover 检查与 harness.complete）
│   ├── runtime-registry.ts          # 进程内回测隔离运行时绑定
│   ├── types.ts                     # 行情、账户、订单、运行生命周期与模型路由类型
│   ├── paths.ts
│   ├── transport-uds.ts             # 支持有序事件与 coalesced 事件流
│   └── transport-local.ts           # 本地只读行情/历史传输
├── src/
│   ├── shared/
│   │   ├── auth.ts                  # cli / mcp / core / storage / watchdog
│   │   ├── bars.ts                  # 容忍缺失 1m 的多周期 K 线聚合器
│   │   ├── capabilities.ts          # 解析 accountRead、notify、agentTask
│   │   ├── config.ts                # v2 配置解析与 3 Socket 路径
│   │   ├── control-client.ts        # CLI/MCP 控制面客户端（自动注入 actor 与 readonly 头）
│   │   ├── db.ts                    # SQLite WAL 打开器（schema user_version=2）
│   │   ├── events.ts                # 有序主题 + COALESCED_TOPICS + 仅 storage 消费者
│   │   ├── fs.ts / http.ts / mailbox.ts / notify.ts / uds.ts
│   │   ├── im.ts                    # 单向 Telegram + 飞书（App / Webhook 双兼容）原生 fetch 发送
│   │   ├── log-store.ts             # 本地滚动日志写入与查询（core 零外呼 storage）
│   │   ├── script-validator.ts      # 在独立 Bun 子进程运行 TypeScript 与 AST 预检
│   │   ├── script-builder.ts        # 校验源码路径、启动预检（超时 60 秒）、打包与哈希校验
│   │   └── t3-model.ts              # T3 modelSelection / options / effort 规范化与合并
│   ├── core/
│   │   ├── main.ts / kernel.ts / core.sql
│   │   ├── event-bus.ts             # 有序总线 + 内存 coalescing 通道 + 定期 TTL 清理
│   │   ├── notify.ts                # 优先级队列、运行状态通知、条件单与分笔成交汇总
│   │   ├── t3-webhook.ts            # 内置 T3 Code HMAC Webhook 模型路由派发 + 冷却/日上限 + 表列平滑迁移
│   │   ├── gateway.ts / risk.ts / orders.ts / checkpoint.ts / supervisor.ts
│   │   ├── admin-server.ts          # 零摩擦控制面 + actor=auto 硬拦截
│   │   ├── runtime-server.ts        # 脚本运行时（本地 recent_fills，零外呼 storage）
│   │   └── binance/
│   │       ├── signer.ts            # 独立 WeightBucket + 交易所时钟 serverNow()
│   │       ├── ws-channel.ts        # 真 ping/pong + 空闲超时重连
│   │       ├── market-rest.ts       # 15 个核心 REST 代理（主/测试网独立限频）
│   │       ├── public-ws.ts         # 按标的订阅、快照合并与主网分钟指标发布
│   │       ├── account-client.ts    # 单向/双向持仓、Algo 条件单、保证金与强平价估算、对账
│   │       └── pool.ts
│   ├── storage/
│   │   ├── main.ts / db.ts / ledger.sql / timeseries.sql
│   │   ├── ingestor.ts              # 归档 runs / fills / 归因 income / market_metrics
│   │   ├── history-backfill.ts
│   │   ├── queries.ts               # 从已有 1m 补算高周期，按账户、策略或运行查询 PnL
│   │   ├── strategy-registry.ts     # 0444 源码 + .meta.json 封存
│   │   ├── replay-book.ts           # 维持保证金/强平 + 限价占保证金 + 过滤器 + closePosition
│   │   ├── backtest.ts              # 进程内同码回测与分钟级 book_ticker
│   │   └── server.ts
│   ├── watchdog/
│   │   ├── main.ts                  # 无 Socket，写 state/watchdog-status.json
│   │   ├── probes.ts                # 监控 core / storage / WS / 磁盘
│   │   ├── fallback-alert.ts        # 直连 IM 兜底告警
│   │   └── emergency-cancel.ts      # 防脑裂验证后再可选应急撤单
│   ├── cli/main.ts
│   └── mcp/server.ts                # 11 个 v2 精简强契约工具
├── tests/                           # 配置、核心服务、存储、通知与 Watchdog 测试
└── scripts/
    ├── watchers/account-watch.ts
    └── research/funding-summary.ts
```

三个服务、CLI、MCP 和本地研究脚本应指向同一数据目录。默认配置路径为工作目录下的 `config/harness.json`，可用 `QUANT_CONFIG_PATH` 指定。数据目录优先使用 `QUANT_DATA_DIR`，其次使用相对于配置文件目录解析的 `dataDir`，缺省为 `/var/lib/quant-harness`。例如 `config/harness.json` 中的 `"dataDir": "../.quant"` 对应仓库内的 `.quant/`。

- `run/`：`admin.sock`、`runtime.sock`、`storage.sock`（严格 3 Socket）
- `db/`：`ledger.db`、`timeseries.db`（WAL 只读直查）
- `state/`：`core.db`、`watchdog.db`、`core.pid`、`watchdog-status.json`、`checkpoints/`
- `strategies/_drafts/` 存可编辑草稿，`strategies/<family>/v<N>.ts` 与同名 `.meta.json` 以 `0444` 封存
- `plans/`、`scripts/watchers/`、`scripts/research/`、`artifacts/<codeHash>/entry.mjs`、`logs/`、`secrets/control.key`

托管脚本须直接位于相应目录，是大小至多 1 MiB 的普通 `.ts` 文件。Storage 在数据目录的 `node_modules/@quant/tools` 建立 SDK 链接以支持本地研究脚本。[路径解析](../packages/tools/paths.ts) · [源码与产物校验](../src/shared/script-builder.ts)

---

<a id="config"></a>

## 2. 主配置与凭据

模板中的空字符串是占位符。使用默认值时可省略相应字段。[主配置模板](../config/harness.example.json) · [配置解析器](../src/shared/config.ts)

| 配置项 | 取值及生效范围 |
| :--- | :--- |
| `defaultSymbol`、`symbols` | 默认标的是 `BTCUSDT`。省略 `symbols` 或设为 `[]` 时，从默认标的和全部实盘账户的 `allowedSymbols` 推导。显式列表必须含默认标的。实时逐标的全量订阅与主网行情流归档使用该观测集合 |
| `accounts`、`shadow.accounts` | 账户 ID 分别对应实盘和 Demo，两组 ID 须唯一，`global` 为保留名。每个账户必须提供 `allowedSymbols` 数组。默认 `marginType: "CROSSED"`、`positionMode: "auto"`、`initialLeverage: 1`。可选保证金模式还有 `ISOLATED`，持仓模式还有 `oneway`、`hedge` |
| 账户的 `risk`、`shadow.risk` | 默认 `maxLeverage: 20`、`maxOrdersPerMin: 30`（开仓计数）。初始杠杆须在账户上限内。Shadow 账户未提供整个 `risk` 对象时沿用 `shadow.risk` |
| `shadow.marketSource` | 默认 `testnet`。Shadow 策略和计划可按次指定 `testnet` 或 `mainnet` 作为实时行情源，历史行情来自主网，订单发往 Demo |
| `im`、`t3` | 飞书、Telegram 与 T3 分别启用，默认关闭。`t3.profiles` 的每项须有 `model`，可指定 `provider`、`instanceId` 及 `options`（模型名无法按前缀推断 provider 时须显式指定 `provider` 或 `instanceId`）。`t3.defaultProfile` 须引用已定义的 profile。显式模型取代 profile 的模型与选项，仅传 `--effort` 时覆盖所选 profile 的推理强度。沿用 T3 项目默认时，投递载荷中的 `modelSelection` 为 `null` |
| `watchdog` | 默认每 10 秒探测，核心响应超时 2000 ms，公共流陈旧阈值 30 秒，私有流阈值 `maxPrivateWsStaleSec` 为 120 秒。应急撤单默认关闭 |

凭据文件位于主配置旁，权限设为 `0600`。账户、IM 通道和 T3 均可用各自的 `credentialFile` 指定同目录下的 JSON 文件。服务间的凭据来自数据目录下单独的 `secrets/control.key`。

- 实盘凭据在 `secrets.exchange.json` 的 `accounts[id]`，Demo 凭据在 `shadow[id]`，值均含 `apiKey`、`apiSecret`。账户指定 `credentialFile` 时，该文件直接存这一对字段。[交易凭据模板](../config/secrets.exchange.example.json)
- Telegram 使用 `telegram.botToken` 和 `chatId`，可选 `messageThreadId`。飞书应用模式使用 `feishu.appId`、`appSecret` 以及主配置中的 `im.feishu.alertChatId`。自定义机器人使用 HTTPS `webhook` 与可选的 `signingSecret`。[IM 凭据模板](../config/secrets.im.example.json)
- T3 使用 `webhookUrl` 与 `signingSecret`。省略 `signatureHeader`、`signaturePrefix` 时分别使用 `x-quant-signature` 与 `sha256=`。默认去重冷却 300 秒、每天最多 50 次投递、每个运行每小时最多 10 次。[T3 凭据模板](../config/secrets.t3.example.json)

`quant reload` 作用于 Core，可更新观测标的、账户交易白名单与风险限制、Shadow 默认行情源、IM 和 T3 设置。数据目录、配置目录、默认标的、Binance 配置、账户增删或交易凭据变更需重启 Core。现有账户的保证金模式、持仓模式、初始杠杆及 Core 读取的 `watchdog.maxPublicWsStaleSec` 也在启动时应用。[Core 重载](../src/core/kernel.ts) · [账户池重载](../src/core/binance/pool.ts)

---

## 3. UDS 接口契约

### 3.1 `admin.sock`（`quant-core`）

- 只读查询：`GET /v1/health`、`GET /v1/market/snapshot`、`GET /v1/market/rest/*`（15 核心接口）、`GET /v1/accounts`、`GET /v1/accounts/:id/state`、`GET /v1/state/:ns`、`GET /v1/runs`、`GET /v1/t3/tasks/:taskId`
- 只读身份也可调用 `POST /v1/notify`、`POST /v1/t3/trigger`。后者将去重结果或新任务 ID 返回给调用方，异步投递带 HMAC-SHA256 签名的 JSON。`GET /v1/t3/tasks/:taskId` 返回本地投递状态，`dispatched` 表示 Webhook 返回成功响应。线程启动与执行结果由外部 Router 管理。
- 下列控制操作对自动身份和只读请求返回 `403 READONLY_ACTOR` 并记录审计。CLI/MCP 将只读环境变量转成请求头，Core 同时识别 `auto`、`auto:` 前缀及自身进程的只读标记。
  - `POST /v1/live/start`（启动/替换已封存长期策略）
  - `POST /v1/plans/start`（启动/替换单文件战术计划，`live` 或 `shadow`）
  - `POST /v1/runs/start`（启动 `watcher` 或 `shadow` 策略）
  - `POST /v1/runs/:runId/stop`
  - `POST/DELETE /v1/accounts/:id/manual-order`、`DELETE /v1/accounts/:id/manual-orders`、`POST /v1/accounts/:id/manual-leverage`
  - `POST/DELETE /v1/risk/kill-switch`
  - `POST /v1/reload`
- 存储同步流：`GET /v1/stream`、`POST /v1/stream/ack`（仅 `storage` 服务凭据）

### 3.2 `runtime.sock`（`quant-core`）

- 本地无 run token 时可读取主网 `GET /v1/market/snapshot` 和 `GET /v1/market/rest/*`。以下接口使用托管运行的 token。
- 托管会话使用 `POST /v1/session/ready` 获取 `{ ready, watermark }`。交接走 `GET /v1/handover` 和 `POST /v1/handover/complete`，主动完工走 `POST /v1/run/complete`。
- `GET/PUT /v1/state` 操作本运行的 Checkpoint。实盘策略共享同一账户的 `account:<accountId>` 命名空间。实盘计划使用 `plan:<accountId>:<runId>`，Shadow 使用 `shadow:<runId>`，观察者使用 `watcher:<stateName 或 runId>`。
- 事件流：`GET /v1/stream`（合并交付有序事件与 `book_ticker`/`mark_price` coalesced 快照；`shadow` 按 `marketSource` 路由）
- 策略和计划的 `/v1/trade/*` 面向自身绑定账户，近期成交读取 Core 本地记录。观察者使用 `GET /v1/accounts` 和 `GET /v1/accounts/:id/state`、`GET /v1/accounts/:id/fills` 读取 `accountRead` 授权的实盘账户，默认授权列表为空。
- 通知与 T3 唤起：`POST /v1/notify`、`POST /v1/agents/tasks`、`GET /v1/agents/tasks/:taskId`

### 3.3 `storage.sock`（`quant-storage`）

- 健康与进度可查 `GET /v1/health`、`GET /v1/meta/cursor`。行情接口为 `GET /v1/market/klines`、`GET /v1/market/funding-rates`、`GET /v1/market/liquidations`。
- 账本和运行记录可查 `GET /v1/ledger/query`、`GET /v1/ledger/pnl`、`GET /v1/checkpoints`、`GET /v1/logs/:runId`。
- 策略查询使用 `GET /v1/strategies/search`、`GET /v1/strategies/:id`。预检、封存、派生与标签分别使用 `POST /v1/scripts/validate`、`POST /v1/strategies/seal`、`POST /v1/strategies/fork`、`PATCH /v1/strategies/:id/tags`。回测入口是 `POST /v1/backtest/run`。

---

## 4. SQLite、行情归档与回测

| 数据库 | 数据与查询口径 |
| :--- | :--- |
| `state/core.db` | 保存账户租约、运行、订单意图、近期成交、最新 Checkpoint、通知队列及 T3 投递状态。订单意图主键含 `mode`、`account_id`、`symbol`、`owner_scope` 和 `client_order_id`。托管交易的 `owner_scope` 是发单运行 ID，手动订单使用 `manual`。[Core DDL](../src/core/core.sql) |
| `db/ledger.db` | `runs` 保存运行状态、计划源码与完工摘要。`orders`、`algo_orders`、`fills` 分别保存普通单、条件单、成交，按 `run_id` 追溯。`account_income` 保存账户收支，归因缺失时可按账户、模式和运行时间窗推断。`strategy_tags` 有四个维度，`lifecycle` 单独保存在 `strategies`。[账本 DDL](../src/storage/ledger.sql) |
| `db/timeseries.db` | 主网行情流按 `symbols` 过滤，写入已收盘 `klines`、分钟 `market_metrics` 与 `liquidations`。历史查询可按标的回补 K 线与资金费率，回测还会按标的回补标记价 K 线。`market_gaps` 记录待回补缺口，`history_coverage` 记录已查询区间。[时序 DDL](../src/storage/timeseries.sql) |

Core 从 1m K 线实时聚合 `5m`、`15m`、`1h`、`4h` 和 `1d`。Storage 查询这五个周期时优先使用已存的同周期 K 线，缺少的时间桶用现有的 1m 数据补算。一个桶即使缺少部分分钟也可能返回聚合值。REST K 线按代理维护的时钟（本机时间配合响应头 `Date` 粗纠偏）判断收盘。[行情代理路由表](../src/core/binance/market-rest.ts) · [K 线聚合](../src/shared/bars.ts)

账户私有流收到 `ACCOUNT_UPDATE` 时先重算可用余额，对缺少交易所强平价的持仓给出估算，随后通过 REST 同步交易所数值。连接或重连对账按标的（白名单、现有挂单与未决意图）拉取订单和成交历史；120 秒周期对账仅对当前存在未决意图的标的补拉历史，其余标的只刷新账户状态与收支。`allAlgoOrders` 每页最多 100 条。[账户实现](../src/core/binance/account-client.ts)

`quant ledger pnl` 默认回看 7 天，实盘和 Shadow 分开统计。`netUsdt` 为成交已实现盈亏减 USDT 手续费再加 USDT 资金费，其他资产的费用与资金费分币种列出。账户、策略、运行和标的都可以作为查询条件。[PnL 查询实现](../src/storage/queries.ts)

`backtest_run` 接受一个 `strategyId` 或一个策略草稿路径，以及毫秒时间戳 `start`、`end`。最多两个回测并发，按标的数乘以区间分钟数计算，单次上限为 100,000。默认尝试通过 Core 回补主网历史，每个标的至少须有一根已收盘 1m K 线。可用 `params.backfill: false` 跳过开始前的历史回补，用 `params.symbolRules` 提供过滤规则，否则尝试向 Core 读取当前规则。回放中的通知与 T3 调用返回模拟结果，成功的指标写入 `backtest_runs`。[回测入口](../src/storage/backtest.ts) · [撮合与保证金模型](../src/storage/replay-book.ts)
