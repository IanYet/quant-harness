# quant-harness v2 架构设计

---

## 1. 系统边界与核心前提

- **运行环境**为单机 Bun + TypeScript，仓库提供三个常驻服务的用户级 systemd 模板。Core 和 Storage 合计监听三个 Unix Socket。CLI 按次执行，MCP 客户端通过标准输入输出连接 `quant-mcp`，托管脚本与预检各有独立子进程。
- **Agent Harness** 使用 T3 Code，经 T3 Connect 多端访问。交易员在对话中确认后，Agent 通过 CLI/MCP 执行。自动唤起时，Core 将只读标记与模型选择签名投递给 Webhook，T3 侧的 Router 负责附加只读边界并创建可见线程。定期复盘由 T3 侧配置定时任务。
- **交易所能力** 覆盖 Binance USDⓈ-M 的 `PERPETUAL` 与 `TRADIFI_PERPETUAL`。账户默认沿用交易所的单向或双向持仓模式。显式指定 `hedge` / `oneway` 时，只有账户无持仓且无挂单才可切换。普通单和原生 Algo 条件单均由账户所属环境执行，主网与 Demo/Testnet 使用独立限频桶。
- **账户隔离**：`1 子账户 = 同时最多 1 个活跃交易脚本`（Epoch 独占锁），长期策略（`strategy`）与战术计划（`plan`）共用同一套账户独占锁；非交易观察者（`watcher`）支持多实例并行。
- **控制面**对自动身份或只读请求拦截运行启停、交易、Kill Switch 和热重载操作，返回 `403 READONLY_ACTOR`。开仓受白名单、杠杆上限、每分钟开单数、账户就绪状态、标记价格新鲜度与 Kill Switch 约束。减仓按现有持仓校验，Kill Switch 允许平仓。按订单类型检查交易所数量、价格与最小开仓名义金额等过滤条件。系统未设置单笔名义金额上限或日回撤熔断。

---

## 2. 进程与 Socket 拓扑（3 进程 · 3 Socket）

| 进程 | Socket / 状态文件 | 核心职责 | 故障隔离边界 |
| :--- | :--- | :--- | :--- |
| **`quant-core`** | `admin.sock`<br>`runtime.sock`<br>`state/core.pid` | 行情流、15 个 REST 代理、账户对账、风控、订单意图、子进程监督、IM 通知和 HMAC Webhook 派发 | 下单、近期成交查询与已封存策略的本地校验直接使用 Core 的状态和文件 |
| **`quant-storage`** | `storage.sock` | 异步写入 `ledger.db`、`timeseries.db`，回补主网历史数据，维护不可变策略库并在进程内运行回测 | 两库各写 `sync_cursor`，重连从较小游标续读。托管脚本的历史查询直接访问此进程 |
| **`quant-watchdog`** | 无 Socket<br>`state/watchdog-status.json` | 外部探活 `quant-core`、`quant-storage`、Event Loop 延迟、WS 新鲜度与磁盘空间；直连飞书/TG 兜底报警；确认 `quant-core` 彻底无活进程后才执行可选应急撤单 | 独立于 `quant-core`，持独立 IM 兜底通道与防脑裂护栏 |

---

## 3. 事件总线双通道模型

完整的逐标的行情订阅由 `symbols` 决定。省略或留空数组时，取 `defaultSymbol` 与实盘账户 `allowedSymbols` 的并集。显式配置时须包含 `defaultSymbol`。仅列在对应环境交易白名单中的额外标的只订阅 `markPrice@1s` 供风控，`!contractInfo` 是全市场流。

1. **内存最新快照合并通道（Coalescing Channel，无 `seq`、零落盘）**
   - 承载 `market.book_ticker` 与 `market.mark_price`；
   - `bus.publishLatest()` 仅更新内存最新槽位并按 `(topic, source, symbol)` 原地覆盖推送给订阅者，绝不分配 `seq`、绝不写 `core.db`、绝不占用有序环形缓冲；
   - 每个主网观测标的在新一分钟收到第一帧标记价格时发布一条 `market.metrics`，附带当时已知的买一卖一价，供 Storage 归档。
2. **有序关键事件总线（Ordered Bus，单调 `seq`）**
   - `market.kline`、`market.liquidation`、`market.contract_info`、`market.metrics` 等有序行情进入内存环形缓冲。`trade.*`、`shadow.*`、`state.checkpoint` 与 `sys.*` 事件同时写入 `core.db` 的 `critical_events`。
   - `consumer_ack` 仅追踪 `storage`。超出缓冲的行情会产生缺口，Storage 为观测标的回补 1m K 线与资金费率。逐笔强平及分钟盘口指标仅保留实际收到的样本。已确认或超过保留期的关键事件、终态意图、近期成交和已发送通知等按各自条件清理。
   - 托管脚本启动时先通过 `/v1/session/ready` 获取当前 `watermark`，查一次 `/v1/handover` 后再以 `after_seq = watermark` 订阅 `sys.handover`，杜绝启动全表扫描。

---

## 4. 双轨交易脚本与观察者模型

| 模型 | 角色 (`mode` / `runKind`) | 代码与封存 | 生命周期与退场 |
| :--- | :--- | :--- | :--- |
| **长期策略** | `live` / `strategy` 或 `shadow` / `strategy` | 实盘使用封存的 `<family>@v<N>`。资产库保存 `0444` 源码、元数据、SDK 与产物哈希、四维标签及谱系。Shadow 也可使用草稿 | 实盘策略持久运行，换版默认接管旧运行的挂单。Shadow 策略默认选用空闲已就绪测试账户（亦可显式指定），按非持久运行处理 |
| **战术计划** | `live` / `plan` 或 `shadow` / `plan` | 预检后生成运行快照，源码与完工摘要写入 `ledger.db` 的 `runs`，成交写入 `fills` | 默认持久运行，可设 `persistent: false`。调用 `harness.complete()` 后释放账户锁，保留全部现有挂单，默认推送完工通知 |
| **观察者** | `watcher` / `watcher` | AST 限制交易写调用，运行时拒绝访问 `trade` 接口。通过 `accountRead` 授权读取指定实盘账户 | 无账户锁，默认持久运行。相同 `stateName` 的活跃实例互斥，`notify` 与 `agentTask` 默认开启 |
| **本地研究** | `local` | 纯 Bun + TS 自由脚本（`scripts/research/`） | 终端直跑，可只读查 SQLite WAL。本地 SDK 提供公共行情快照、REST 和历史查询，流订阅需要托管会话 |

监督器收到 SDK 的就绪握手后才发送上线或恢复通知。换版先报告旧运行下线，新运行就绪后再报告上线。启用的飞书/Telegram 通道也会报告人工停止、完工、中断和失败。成交按关联订单在短时间内合并，条件单推送触发中及完成摘要，拒单单独提示。触发后仍挂在盘口的限价单，后续成交另行推送。

---

## 5. 进程内同码回测与影子联调

- **回测**在 Storage 进程内执行。Storage 将策略源码重新打包，把 `@quant/tools` 绑定到对应 `runId` 的 `InProcessReplay`。同一进程最多同时运行两个回测。撮合使用主网分钟 K 线，按历史费率结算资金费，模拟限价开仓占用保证金与维持保证金强平，有标的规则时校验交易所过滤条件。每根 1m K 线生成一次 `book_ticker`，优先用当分钟归档的买卖价，缺失时根据收盘价和 `spreadBps` 估算。
- **Shadow 实时行情**默认使用 `shadow.marketSource`（缺省为 `testnet`），每次运行可以覆盖。该选项控制 SDK 实时快照的默认源、行情订阅和公共 REST 请求。完整测试网流只在配置了 Shadow 可交易标的且全局行情源为 `testnet` 时订阅，按次选择不会额外建立订阅。下单、账户对账和风控标记价始终在 Demo/Testnet。Storage 的历史行情查询始终返回主网数据。

---

## 6. 故障恢复与防脑裂矩阵

| 场景 | 系统行为 |
| :--- | :--- |
| **持久脚本意外退出** | 按 2、5、15、30、60 秒退避，每次发出 `critical` 告警。连续第 6 次退出时标记 `failed` 并释放租约。一次运行持续满 5 分钟后再退出，按首次重试计数 |
| **`quant-core` 停机 / 重启** | 有序停机时向子进程广播 `sys.handover` 并发送 `SIGTERM`，回调有约 3 秒调用 `state.save()`。重启后清理本数据目录的遗留子进程，续办交接，待账户就绪后恢复持久运行 |
| **公共 / 私有 WS 假死** | 真正连接级 WS `ping/pong` + 真实消息帧活性检测（严禁 REST `PUT listenKey` 刷新 `privateWsAt`），超时自动断开重连并补账 |
| **周期对账** | 周期性 REST 对账在 `orders.serial` 锁外运行。未决意图在直接查询无记录，且创建已满 7 天或历史游标超过最后更新至少 60 秒时，才标记为拒绝。交接只等待本 `run_id` 的未决意图 |
| **`quant-core` 失联** | Watchdog 直连 IM 报警。应急撤单默认关闭。启用后，默认连续 6 次探测失败，且经已知 PID、`state/core.pid`、`/proc` 与 `admin.sock` 检查均未发现存活 Core 才执行。按实盘账户及其白名单标的撤普通挂单，`includeConditional: true` 时才包含条件单 |
