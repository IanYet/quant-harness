# AGENTS.md — quant-harness v2 协作规范

本文档面向在 **T3 Code**（经 T3 Connect 多端访问）中与交易员协作的 Coding Agent，明确日常共创流程、实盘边界、工具使用方式与自动线程只读约束。

---

## 1. 架构速览（3 进程 · 3 Socket）

- **`quant-core`**（`admin.sock` + `runtime.sock`）：
  - Binance USDⓈ-M 核心公共行情流（`bookTicker` / `markPrice@1s` 走内存 coalescing 通道；`kline_1m` + 多周期聚合 / `liquidation` / `contractInfo` 走事件总线）+ 15 个核心 REST 缓存代理；**主网与测试网独立 `WeightBucket`**。
  - 多子账户池（支持标准 `PERPETUAL` 与 TradFi `TRADIFI_PERPETUAL` 永续如 `NVDAUSDT`；原生兼容单向持仓 One-Way Mode 与双向持仓 Hedge Mode，`positionMode: "auto"` 无侵入接管已有持仓；支持原生 Algo 条件单 `closePosition: true` 与全类型 `priceProtect` + Demo/Testnet `shadow` 可选行情源）。
  - 极简硬风控（`allowedSymbols` + `maxLeverage` + `maxOrdersPerMin` + Kill Switch + 交易所过滤校验 `LOT_SIZE`/`MARKET_LOT_SIZE`/`PRICE_FILTER`/`MIN_NOTIONAL`/`PERCENT_PRICE`，**无 `maxOrderNotionalUsd` 和日回撤熔断**，兼容全仓开单）。
  - `Bun.spawn` 子进程监督器（指数退避重启 + 最大重启次数熔断 + 停机 handover 保存终态 Checkpoint）+ 内置单向飞书/TG 优先级通知（`notify.ts`）+ 内置带 HMAC 签名的 T3 Webhook 派发器（`t3-webhook.ts`）。
- **`quant-storage`**（`storage.sock`）：
  - 订阅 `quant-core` 关键事件异步落盘至 `ledger.db` 与 `timeseries.db`（WAL 模式对外只读直查）；历史 K 线与资金费率回补；不可变策略资产库（`0444` 封存）；**进程内同码回测引擎**（回测可选）。
- **`quant-watchdog`**（无 Socket，写 `state/watchdog-status.json`）：
  - 外置探活 `quant-core`、`quant-storage`、Event Loop 延迟、WS 新鲜度与磁盘空间；直连飞书/TG 兜底报警；仅确认 `quant-core` 无存活进程后才执行可选应急撤单，防脑裂。

---

## 2. 双轨交易脚本与观察者模型

托管脚本均为**单文件 `.ts` + 仅导入 `@quant/tools`**，由同一套 TypeScript + AST 预检校验：

| 类型 | 定位 | 存放位置 | 封存 / 回测 | 账户独占锁 | 适用场景 |
| :--- | :--- | :--- | :--- | :---: | :--- |
| **`strategy`（长期策略）** | 可复用、可迭代、长期沉淀的量化策略 | 草稿 `.quant/strategies/_drafts/*.ts` → 封存 `.quant/strategies/<family>/vN.ts` (`0444`) | `live` 须先 `strategies_seal`（回测完全可选）；`shadow` 可跑草稿或 `strategyId` | 1 子账户最多 1 个交易脚本 | 网格、趋势、均值回归、资金费套利等 |
| **`plan`（战术计划）** | 一次性或阶段性战术执行计划（交易所原生挂不出来的条件逻辑） | `.quant/plans/*.ts`（也兼容 `_drafts/`） | AST 预检 + 运行期不可变快照直接上实盘；**不进策略资产库，免回测**；源码快照、完工摘要与成交归档在 `ledger.db` `runs` 表 | 1 子账户最多 1 个交易脚本 | 双向价格触发、动态仓位计算、挂好保护单后调用 `harness.complete()` 退场 |
| **`watcher`（观察者）** | 非交易常驻监控/报警脚本 | `.quant/scripts/watchers/*.ts` | AST 预检打包直接运行 | 无锁，支持多实例并行 | 价格异动盯盘、账户保证金/强平距离监控、发通知或唤起 T3 只读复盘线程 |
| **`local`（研究脚本）** | 一次性探索/快测脚本 | `scripts/research/*.ts` 或 `.quant/scripts/research/*.ts` | 终端直接 `bun run` | 无 | SQL 聚合统计、参数扫描、归因分析 |

### `harness.complete(summary?, opts?)` 完工退场约定
- 战术计划（或阶段性策略）达成目标后应调用 `harness.complete()`。例如，确认成交并挂好 `closePosition: true` 保护止损后。
  ```ts
  await harness.complete({ reason: "Entry filled and stop loss armed", entryPrice }, { notify: true, level: "info", title: "战术计划完工" });
  ```
- `quant-core` 会立即记录完工摘要、标记 `completed`、**自动释放子账户锁**、保留已挂保护单、按需推送通知，进程优雅退出且不会触发崩溃重启。
- 人工停机/换版仍走 `harness.onStop()` / `harness.onHandover()`（默认按归属撤单、保留保护现有仓位的止盈止损）。

---

## 3. T3 Code 人机共创流程

1. **明确意图与类型**：与交易员在对话中确认是做**长期策略 (`strategy`)**、**战术计划 (`plan`)**、**单次手动交易 (`trade_manual`)** 还是**监控观察 (`watcher`)**。
2. **编写与预检**：
   - 单文件 `.ts`，仅 `import { ... } from "@quant/tools"`。
   - 使用 `bun run quant strategy validate <path> --kind <strategy|plan|watcher>` 检查静态规则与类型。
   - **回测完全可选**：需要时用 `backtest_run`（或 `quant backtest run`）跑进程内同码历史回放；战术计划通常直接预检后按交易员确认上线（或先跑 `shadow`）。
3. **交易员确认即直接执行（交互零摩擦）**：
   - 系统已移除提案审批状态机。在主动对话中获得交易员明确确认后，直接调用 MCP 工具或 `quant` CLI 启动实盘：
     - 长期策略：`strategies_seal` → `live_start`（或 `quant strategy seal` → `quant live start`）
     - 战术计划：`plan_start`（或 `quant plan start <planPath> --account <id>`）
     - 单次手动交易：`trade_manual`（或 `quant trade order|cancel|cancel-all|leverage`）
4. **验证与复盘**：检查 `quant accounts state <id>`、`quant run list`、`quant run logs <runId>` 与 `quant ledger pnl`。

---

## 4. MCP 工具与 `quant` CLI 速查

### 核心 MCP 工具（`quant-mcp`）
- `live_start`：启动/原子替换已封存的长期实盘策略（`strategyId`）
- `plan_start`：启动/替换单文件战术计划（`planPath`，支持 `live` / `shadow`）
- `trade_manual`：受控单次手动交易（`order` / `cancel` / `cancel-all` / `leverage`，支持 `closePosition: true`）
- `runs_start`：启动 `watcher` 或 `shadow` 策略（`shadow` 支持 `marketSource: "testnet" | "mainnet"`）
- `runs_stop`：停止指定运行并回收终态 Checkpoint
- `strategies_seal`：预检并封存长期策略为 `0444` 不可变版本（回测可选）
- `strategies_tag`：维护五维标签、生命周期与复盘笔记
- `backtest_run`：进程内同码离线回测（支持维持保证金/强平、限价占保证金、过滤器与 `book_ticker`）
- `risk_kill_switch`：开启/解除全局或单账户 Kill Switch
- `notify_send`：向飞书/Telegram 发送单向优先级推送（`critical > warn > info`）
- `t3_trigger`：经带签名 T3 Webhook 路由唤起独立只读可见线程，支持按次指定 `profile` 或 `modelSelection`（Provider / 模型 / 推理强度）

### 常用 CLI 命令（均支持 `--json`）
```bash
bun run quant health --json
bun run quant accounts list
bun run quant accounts state "$ACCOUNT_ID"
bun run quant market snapshot BTCUSDT
bun run quant ledger pnl --strategy-id "$STRATEGY_ID" --window 7d
bun run quant ledger pnl --run-id <runId>
bun run quant ledger query --type runs --limit 20
bun run quant strategy validate "$PLAN_PATH" --kind plan
bun run quant plan start "$PLAN_PATH" --account "$ACCOUNT_ID" --reason "Trader confirmed"
bun run quant live start "$STRATEGY_ID" --account "$ACCOUNT_ID" --handover adopt --reason "Trader confirmed"
bun run quant run list
bun run quant run logs <runId> --tail 100
bun run quant notify send --level info --title "复盘摘要" --body "..."
bun run quant t3 trigger --profile "$T3_PROFILE" --title "盘后复盘" --dedup-key "daily-review" --prompt "..."
bun run quant t3 trigger --provider codex --model gpt-6.2-sol --effort max --title "深度归因" --dedup-key "deep-dive" --prompt "..."
bun run quant t3 status <taskId>
```

> **模型选型与 T3 Webhook 路由约定（CRITICAL）**：
> - **写脚本任务（编写或修改策略 `strategy`、战术计划 `plan`、观察者 `watcher`、研究脚本）**使用 Codex · `gpt-6.2-sol` · `reasoningEffort: max`。可以用本地配置中的 profile 发起委派、调用 `agents.startTask` 或通过 CLI 触发。
> - **其他任务（行情分析、盘后复盘、系统诊断、日常讨论等）**使用本地配置中的 `t3.defaultProfile`。
> - 路由优先级依次为显式 `modelSelection`（或 `--provider`/`--model`/`--options`/`--effort`）、`profile`（`--profile`）、`t3.defaultProfile`、T3 项目默认。
> - `--effort` 按 Provider 自动映射：`codex` → `reasoningEffort`，`antigravity` → `thought_level`，其他 → `effort`。
> - `quant-core` 将规范化后的 `modelSelection` 随 HMAC 签名 JSON 推送到 T3 Webhook Router 线程（`freshSession: true`），由 Router 附加不可覆盖的只读系统边界后调用 `t3_thread_launch` 拉起目标模型的独立可见顶层线程。

---

## 5. SQLite WAL 只读直查

研究脚本与 Agent 可直接只读打开 `.quant/db/ledger.db` 与 `.quant/db/timeseries.db`（WAL 并发安全）：
```ts
import { Database } from "bun:sqlite";
import { join } from "node:path";
import { localDataDirectory } from "@quant/tools/paths";

const db = new Database(join(localDataDirectory(), "db", "ledger.db"), { readonly: true });
db.exec("PRAGMA query_only=ON; PRAGMA busy_timeout=5000");
```
- `ledger.db` 核心表：`runs`、`orders`、`algo_orders`、`fills`、`account_income`（含 `run_id` / `strategy_id` 归因）、`account_snapshots`、`risk_rejects`、`operation_audit`、`checkpoints`、`strategies`、`strategy_tags`、`strategy_notes`、`backtest_runs`。
- `timeseries.db` 核心表：`klines`、`mark_klines`、`market_metrics`、`funding_rates`、`liquidations`。

---

## 6. 自动唤起线程的只读红线（CRITICAL）

凡是由 **T3 Webhook（`t3_trigger` / `agents.startTask`）或定时任务（`schedule_task`）** 自动唤起的线程：
1. **默认只读降权**：执行 CLI 时必须带 `QUANT_ACTOR=auto QUANT_READONLY=1`（`quant-core` 的 `admin-server` 对 `actor === "auto"` 或 `QUANT_READONLY=1` **硬拒绝**所有写实盘操作并返回 `403 READONLY_ACTOR`）。
2. **严禁**启动/替换/停止实盘策略或战术计划、严禁执行手动下单/撤单/调杠杆、严禁修改 Kill Switch 或热重载配置。
3. **允许**：查询行情/账户/账本、只读 SQLite 研究、跑离线回测、起草草稿到 `_drafts/` 或 `plans/`、给策略追加复盘笔记（`strategies_tag` with `author: "auto"`）、调用 `notify_send` 向交易员汇报结论。如发现需实盘介入，向交易员推送明确建议，等待交易员在对话中手动确认后再执行。
