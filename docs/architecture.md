# quant-harness v2 架构设计

---

## 1. 系统边界与核心前提

- **运行环境**：单机部署，全栈纯 **Bun + TypeScript**，由 `systemd` 托管 **3 个常驻进程、3 个 Unix Socket**，无 Redis、消息队列、公网反代 Nginx、Webhook 审批服务器或容器编排。
- **Agent Harness**：100% 固定为 **T3 Code**（经 T3 Connect 多端访问）。主动对话零摩擦；脚本/系统自动唤起走 **T3 Code 原生 Webhook 定时任务**（`schedule_task` `type: 'webhook'`, `bindToCurrentThread: false`），直接在多端侧边栏创建可见顶层线程；定期复盘直接使用 T3 Code 原生 `schedule_task`（`fixed_time` / `interval`）。
- **交易所能力**：直连 **Binance USDⓈ-M 永续合约**，标的完全可配置（不局限于 BTCUSDT），统一 **Hedge Mode**，支持普通单与原生 **Algo 条件单**（含 `closePosition: true` 与全类型 `priceProtect`），主网与 Demo/Testnet 限频桶完全隔离。
- **账户隔离**：`1 子账户 = 同时最多 1 个活跃交易脚本`（Epoch 独占锁），长期策略（`strategy`）与战术计划（`plan`）共用同一套账户独占锁；非交易观察者（`watcher`）支持多实例并行。
- **授权与风控边界**：
  - 彻底移除提案审批流（`proposals`、`requireApproval*`、`proposals_decide`）；
  - 系统自动唤起的 T3 线程默认只读降权，`quant-core` 对 `actor === "auto"` 或 `QUANT_READONLY=1` **硬拒绝**所有写实盘操作（`403 READONLY_ACTOR`）；
  - 极简硬风控以子账户划转本金作为终极亏损上限，内核死守 `allowedSymbols` + `maxLeverage` + `maxOrdersPerMin` + Kill Switch（减仓绿灯）+ 交易所过滤校验（`LOT_SIZE`、`MARKET_LOT_SIZE`、`PRICE_FILTER`、`MIN_NOTIONAL`、`PERCENT_PRICE`），**无 `maxOrderNotionalUsd` 和日回撤熔断**。

---

## 2. 进程与 Socket 拓扑（3 进程 · 3 Socket）

| 进程 | Socket / 状态文件 | 核心职责 | 故障隔离边界 |
| :--- | :--- | :--- | :--- |
| **`quant-core`** | `admin.sock`<br>`runtime.sock`<br>`state/core.pid` | 核心行情流（`/public` + `/market`）+ 15 个核心 REST 缓存代理；多子账户池与非阻塞对账；极简硬风控与订单意图状态机；`Bun.spawn` 子进程监督；内置单向飞书/TG 优先级通知（`notify.ts`）；内置 HMAC T3 Webhook 派发器（`t3-webhook.ts`） | 实盘交易唯一主核；**零同步外呼 `storage.sock`**，外围进程故障不影响实盘交易与告警 |
| **`quant-storage`** | `storage.sock` | 订阅 `quant-core` 有序关键事件流异步落盘 `ledger.db` 与 `timeseries.db`（WAL 只读直查）；历史 K 线与资金费率回补；不可变策略资产库（`0444` 封存）；进程内同码回测引擎 | 独立进程；重启后按 `sync_cursor` 追平补写，不阻塞 `quant-core` |
| **`quant-watchdog`** | 无 Socket<br>`state/watchdog-status.json` | 外部探活 `quant-core`、`quant-storage`、Event Loop 延迟、WS 新鲜度与磁盘空间；直连飞书/TG 兜底报警；确认 `quant-core` 彻底无活进程后才执行可选应急撤单 | 独立于 `quant-core`，持独立 IM 兜底通道与防脑裂护栏 |

---

## 3. 事件总线双通道模型

为彻底根治高频行情刷盘与事件表膨胀，事件系统严格分层：

1. **内存最新快照合并通道（Coalescing Channel，无 `seq`、零落盘）**
   - 承载 `market.book_ticker` 与 `market.mark_price`；
   - `bus.publishLatest()` 仅更新内存最新槽位并按 `(topic, source, symbol)` 原地覆盖推送给订阅者，绝不分配 `seq`、绝不写 `core.db`、绝不占用有序环形缓冲；
   - 主网每分钟对每个观测标的聚合发布 1 条 `market.metrics` 供 `quant-storage` 归档分钟级指标。
2. **有序关键事件总线（Ordered Bus，单调 `seq`）**
   - 承载 `market.kline`、`market.liquidation`、`market.contract_info`、`market.metrics`、`trade.*`、`shadow.*`、`state.checkpoint`、`sys.operation`、`sys.run_lifecycle`、`sys.handover`、`sys.kill_switch`、`sys.notify`、`sys.alert`；
   - `consumer_ack` 仅追踪 `storage`；定期 TTL 清理 `critical_events`、`private_event_keys`、`order_intents`、`active_runs`、`recent_fills`、`notify_*` 与 `t3_*` 表；
   - 托管脚本启动时先通过 `/v1/session/ready` 获取当前 `watermark`，查一次 `/v1/handover` 后再以 `after_seq = watermark` 订阅 `sys.handover`，杜绝启动全表扫描。

---

## 4. 双轨交易脚本与观察者模型

| 模型 | 角色 (`mode` / `runKind`) | 代码与封存 | 生命周期与退场 |
| :--- | :--- | :--- | :--- |
| **长期策略** | `live` / `strategy` 或 `shadow` / `strategy` | 单文件仅导入 `@quant/tools`；AST 预检；`live` 需封存 `0444` `<family>@v<N>` + `.meta.json`（回测可选）；五维标签与谱系 | 常驻重启保活（指数退避 + 熔断）；换版/停机经 `onHandover` / `onStop` |
| **战术计划** | `live` / `plan` 或 `shadow` / `plan` | 单文件仅导入 `@quant/tools`；同套 AST 预检；打包为运行期不可变快照直接运行；**不进策略资产库、免回测**；源码快照与归因留档 `ledger.db` `runs` 表 | 支持一次性执行完调用 `harness.complete(summary?, opts?)` 优雅退场（自动释放子账户锁、保留保护单、可选推送），也支持常驻盯盘 + Checkpoint 崩溃恢复 |
| **观察者** | `watcher` / `watcher` | 单文件仅导入 `@quant/tools`；AST 禁止 `trade.*` 写操作 | 无账户锁，多实例并行；按需组合 `accountRead`、`notify`、`agentTask` 能力 |
| **本地研究** | `local` | 纯 Bun + TS 自由脚本（`scripts/research/`） | 终端直跑，只读查 SQLite WAL 与只读行情接口 |

彻底移除自定义 `dataset` 发布/订阅/回测对齐管道（`data.publish` / `data.watch` / `data.query` / `data_samples`）及高频无序旁路（`watchFast` / `fast-stream`）。

---

## 5. 进程内同码回测与影子联调

- **进程内同码回测（`quant-storage`）**：
  - 彻底删除子进程回测与 UDS 锁步 IPC（`transport-backtest.ts`）；
  - 使用 `Bun.build` 虚拟模块将 `@quant/tools` 绑定至当前 `runId` 隔离的 `InProcessReplay` 后端，实现同进程高并发零开销回放与无死锁多流消费；
  - 内置维持保证金与强平模拟、限价开仓占保证金、交易所过滤校验（`LOT_SIZE`/`MARKET_LOT_SIZE`/`PRICE_FILTER`/`MIN_NOTIONAL`/`PERCENT_PRICE`）、`book_ticker` 快照与事件流、`closePosition: true` 与 `harness.complete()`。
- **Shadow 可选行情源**：
  - `shadow` 运行支持配置 `marketSource: "testnet" | "mainnet"`（默认 `"testnet"`），防止 Demo 盘口与主网价格倒挂造成联调失真；同时保证 `timeseries.db` 严格只归档 `binance.mainnet` 行情。

---

## 6. 故障恢复与防脑裂矩阵

| 场景 | 系统行为 |
| :--- | :--- |
| **托管脚本崩溃** | 指数退避重启（2s → 5s → 15s → 30s → 60s）+ 每次崩溃立即推 `critical` 告警；连续超 `maxRestarts`（默认 5）触发熔断标记 `failed` 并释放租约 |
| **`quant-core` 重启 / 停机** | 为所有运行中脚本创建停机 handover 记录并广播 `sys.handover` + `SIGTERM`，留足 3 秒保存终态 Checkpoint；重启后清理孤儿 PID 并恢复持久化运行 |
| **公共 / 私有 WS 假死** | 真正连接级 WS `ping/pong` + 真实消息帧活性检测（严禁 REST `PUT listenKey` 刷新 `privateWsAt`），超时自动断开重连并补账 |
| **周期对账** | 在 `orders.serial` 锁外执行，不阻塞实盘下单与撤单；`unknown` 意图超时 >7 天或游标越过 60s 后自动收敛，不死锁；unrelated manual `unknown` 单不阻塞策略停机 |
| **`quant-core` 失联** | `quant-watchdog` 直连飞书/TG 兜底报警；仅在通过 PID、`state/core.pid`、`/proc` 扫描与 `admin.sock` 探测确认**无存活 `quant-core` 进程**后，才允许执行可选应急撤单，彻底杜绝脑裂 |
