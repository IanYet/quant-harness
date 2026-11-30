# quant-harness v2 详细工程设计

本文档定义 **quant-harness v2** 的仓库布局、配置格式、UDS 契约、核心网关、数据库 DDL、进程内回测与运维验收标准。

---

## 1. 仓库与运行态布局

```text
quant-harness/
├── AGENTS.md                        # T3 Code 人机共创与自动线程只读规范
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
│   ├── types.ts                     # 精简核心类型（含 closePosition，移除 data/watchFast）
│   ├── paths.ts
│   ├── transport-uds.ts             # 支持有序事件与 coalesced 事件流
│   └── transport-local.ts           # 本地只读行情/历史传输
├── src/
│   ├── shared/
│   │   ├── auth.ts                  # cli / mcp / core / storage / watchdog
│   │   ├── bars.ts                  # 容忍缺失 1m 的多周期 K 线聚合器
│   │   ├── capabilities.ts          # WatcherCapabilities（无 publishDatasets）
│   │   ├── config.ts                # v2 配置解析与 3 Socket 路径
│   │   ├── control-client.ts        # CLI/MCP 控制面客户端（自动注入 actor 与 readonly 头）
│   │   ├── db.ts                    # SQLite WAL 打开器（schema user_version=2）
│   │   ├── events.ts                # 有序主题 + COALESCED_TOPICS + 仅 storage 消费者
│   │   ├── fs.ts / http.ts / mailbox.ts / notify.ts / uds.ts
│   │   ├── im.ts                    # 单向 Telegram + 飞书（App / Webhook 双兼容）原生 fetch 发送
│   │   ├── log-store.ts             # 本地滚动日志写入与查询（core 零外呼 storage）
│   │   ├── script-validator.ts      # TypeScript + AST 预检（strategy / plan / watcher）
│   │   ├── script-builder.ts        # 单文件打包与 0444 不可变产物/元数据校验
│   │   └── t3-model.ts              # T3 modelSelection / options / effort 规范化与合并
│   ├── core/
│   │   ├── main.ts / kernel.ts / core.sql
│   │   ├── event-bus.ts             # 有序总线 + 内存 coalescing 通道 + 定期 TTL 清理
│   │   ├── notify.ts                # 内置单向优先级队列（critical > warn > info）+ 去重
│   │   ├── t3-webhook.ts            # 内置 T3 Code HMAC Webhook 模型路由派发 + 冷却/日上限 + 表列平滑迁移
│   │   ├── gateway.ts / risk.ts / orders.ts / checkpoint.ts / supervisor.ts
│   │   ├── admin-server.ts          # 零摩擦控制面 + actor=auto 硬拦截
│   │   ├── runtime-server.ts        # 脚本运行时（本地 recent_fills，零外呼 storage）
│   │   └── binance/
│   │       ├── signer.ts            # 独立 WeightBucket + 交易所时钟 serverNow()
│   │       ├── ws-channel.ts        # 真 ping/pong + 空闲超时重连
│   │       ├── market-rest.ts       # 15 个核心 REST 代理（主/测试网独立限频）
│   │       ├── public-ws.ts         # 基础流 + coalescing + 1m 指标归档
│   │       ├── account-client.ts    # Hedge + Algo + closePosition + 实时保证金/强平重算 + 非阻塞维护
│   │       └── pool.ts
│   ├── storage/
│   │   ├── main.ts / db.ts / ledger.sql / timeseries.sql
│   │   ├── ingestor.ts              # 归档 runs / fills / 归因 income / market_metrics
│   │   ├── history-backfill.ts
│   │   ├── queries.ts               # 1m 自动聚合补齐高周期 + run_id/strategy_id 精准 PnL 归因
│   │   ├── strategy-registry.ts     # 0444 源码 + .meta.json 封存
│   │   ├── replay-book.ts           # 维持保证金/强平 + 限价占保证金 + 过滤器 + closePosition
│   │   ├── backtest.ts              # 进程内同码无死锁回测引擎 + book_ticker
│   │   └── server.ts
│   ├── watchdog/
│   │   ├── main.ts                  # 无 Socket，写 state/watchdog-status.json
│   │   ├── probes.ts                # 监控 core / storage / WS / 磁盘
│   │   ├── fallback-alert.ts        # 直连 IM 兜底告警
│   │   └── emergency-cancel.ts      # 防脑裂验证后再可选应急撤单
│   ├── cli/main.ts
│   └── mcp/server.ts                # 11 个 v2 精简强契约工具
└── scripts/
    ├── watchers/account-watch.ts
    └── research/funding-summary.ts
```

运行目录（`.quant/` 或 `QUANT_DATA_DIR`）：
- `run/`：`admin.sock`、`runtime.sock`、`storage.sock`（严格 3 Socket）
- `db/`：`ledger.db`、`timeseries.db`（WAL 只读直查）
- `state/`：`core.db`、`watchdog.db`、`core.pid`、`watchdog-status.json`、`checkpoints/`
- `strategies/_drafts/`、`strategies/<family>/v<N>.{ts,meta.json}`（`0444`）
- `plans/`、`scripts/watchers/`、`scripts/research/`、`artifacts/<codeHash>/entry.mjs`、`logs/`、`secrets/control.key`

---

## 2. v2 配置结构（`config/harness.json`）

空值模板见 [config/harness.example.json](../config/harness.example.json)。

- 在 `accounts` 或 `shadow.accounts` 下以账户 ID 为键，配置 `allowedSymbols`、`marginType`、`positionMode`、`initialLeverage`、`risk`、`labels` 和可选的 `credentialFile`。`risk` 支持 `maxLeverage` 和 `maxOrdersPerMin`。
- `shadow.marketSource` 支持 `testnet` 和 `mainnet`。
- 在 `t3.profiles` 下以 profile 名为键，配置 `provider`、`instanceId`、`model` 和 `options`。`options` 中的每项包含 `id` 和 `value`。省略 `t3.defaultProfile` 时，未指定模型的任务继承 T3 项目默认值。

凭据文件（全部 `0600`，与 `harness.json` 同目录）：
- `secrets.exchange.json`：`{ accounts: { [id]: { apiKey, apiSecret } }, shadow: { [id]: { apiKey, apiSecret } } }`
- `secrets.im.json`：`{ telegram: { botToken, chatId, messageThreadId? }, feishu: { appId, appSecret, webhook?, signingSecret? } }`
- `secrets.t3.json`：`{ webhookUrl, signingSecret, signatureHeader?, signaturePrefix? }`

---

## 3. UDS 接口契约

### 3.1 `admin.sock`（`quant-core`）
- 只读查询：`GET /v1/health`、`GET /v1/market/snapshot`、`GET /v1/market/rest/*`（15 核心接口）、`GET /v1/accounts`、`GET /v1/accounts/:id/state`、`GET /v1/state/:ns`、`GET /v1/runs`、`GET /v1/t3/tasks/:taskId`
- 只读亦允许的汇报动作：`POST /v1/notify`、`POST /v1/t3/trigger`（支持 `profile`、`modelSelection`、`effort` 按次路由；解析后写入 `t3_dispatches.profile` / `model_selection_json` 并随 HMAC 签名载荷发往 T3 Webhook Router 线程，由 Router 附加只读边界后调用 `t3_thread_launch` 拉起目标模型独立可见顶层线程）
- 写操作（`actor === "auto"` 或 `QUANT_READONLY=1` 一律 `403 READONLY_ACTOR` 并审计）：
  - `POST /v1/live/start`（启动/替换已封存长期策略）
  - `POST /v1/plans/start`（启动/替换单文件战术计划，`live` 或 `shadow`）
  - `POST /v1/runs/start`（启动 `watcher` 或 `shadow` 策略）
  - `POST /v1/runs/:runId/stop`
  - `POST/DELETE /v1/accounts/:id/manual-order`、`DELETE /v1/accounts/:id/manual-orders`、`POST /v1/accounts/:id/manual-leverage`
  - `POST/DELETE /v1/risk/kill-switch`
  - `POST /v1/reload`
- 存储同步流：`GET /v1/stream`、`POST /v1/stream/ack`（仅 `storage` 服务凭据）

### 3.2 `runtime.sock`（`quant-core`）
- 本地只读公共行情：`GET /v1/market/snapshot`、`GET /v1/market/rest/*`
- 托管会话：`POST /v1/session/ready`（返回 `{ ready, watermark }`）、`GET /v1/handover`、`POST /v1/handover/complete`、`POST /v1/run/complete`（`harness.complete()`）、`GET/PUT /v1/state`
- 事件流：`GET /v1/stream`（合并交付有序事件与 `book_ticker`/`mark_price` coalesced 快照；`shadow` 按 `marketSource` 路由）
- 交易与账户：`/v1/trade/*`（含本地 `recent_fills`）、`/v1/accounts*`（受 `accountRead` 约束）
- 通知与 T3 唤起：`POST /v1/notify`、`POST /v1/agents/tasks`、`GET /v1/agents/tasks/:taskId`

### 3.3 `storage.sock`（`quant-storage`）
- 行情与账本：`GET /v1/health`、`GET /v1/meta/cursor`、`GET /v1/market/klines|funding-rates|liquidations`、`GET /v1/ledger/query|pnl`、`GET /v1/checkpoints`、`GET /v1/logs/:runId`
- 策略与回测：`GET /v1/strategies/search`、`GET /v1/strategies/:id`、`POST /v1/scripts/validate`、`POST /v1/strategies/seal|fork`、`PATCH /v1/strategies/:id/tags`、`POST /v1/backtest/run`

---

## 4. 关键缺陷根治清单（P0 / P1 / P2）

1. **主/测试网独立限频**：`buckets = { mainnet, testnet }` 分别注入 `MarketRest` 与 `AccountPool`。
2. **真连接级 WS 心跳**：`WsChannel` 与 `BinanceAccount` 仅凭真实 `onmessage` / `pong` 刷新活性并超时重连，严禁 REST `PUT listenKey` 刷新 `privateWsAt`。
3. **实时保证金与强平价**：`ACCOUNT_UPDATE` 更新多资产余额、即时重算 `availableBalance` 与估算 `liquidationPrice`，并触发去抖动非阻塞 REST 同步精确值。
4. **总线与状态库治本**：`bookTicker`/`markPrice` 仅走 coalescing 通道不写 SQLite；`consumer_ack` 仅追踪 `storage`；`bus.prune()` 定期 TTL 清理所有运行表；脚本从 `watermark` 订阅 `sys.handover`；`quant-core` 零同步外呼 `storage.sock`。
5. **订单意图与对账锁**：`order_intents` 主键含 `owner_scope`（`run_id` / `'manual'`）；周期维护移出 `orders.serial` 锁；`unknown` 超 7 天不再死锁；`settle` 仅阻塞本 `run_id` 未决单；`allAlgoOrders` 限 `limit=100`；全条件单透传 `priceProtect` 并新增 `closePosition: true`。
6. **监督与防脑裂**：崩溃重启指数退避 + 熔断 + 立即 `critical` 告警；停机创建 handover 保存终态 Checkpoint；`quant-watchdog` 应急撤单前核实 `quant-core` 已无活进程。
7. **进程内回测与数据精度**：彻底移除子进程 IPC 锁步；补齐维持保证金强平、限价开仓占保证金、交易所过滤校验、`book_ticker`、`shadow` 可选行情源、容错 1m 聚合与交易所时钟闭合判定、账本 PnL 按 `run_id`/`strategy_id` 精准归因资金费率与手续费。
