# AGENTS.md — quant-harness v2 协作规范

本文档面向在 **T3 Code**（经 T3 Connect 多端访问）中与交易员协作的 Coding Agent，明确日常共创流程、实盘边界、工具使用方式与自动线程只读约束。

---

## 1. 架构速览（3 进程 · 3 Socket）

- **`quant-core`**（`admin.sock` + `runtime.sock`）：
  - Binance USDⓈ-M 核心公共行情流（`bookTicker` / `markPrice@1s` 走内存 coalescing 通道；`kline_1m` + 多周期聚合 / `liquidation` / `contractInfo` 走事件总线）+ 15 个核心 REST 缓存代理；**主网与测试网独立 `WeightBucket`**。
  - 多子账户池支持标准 `PERPETUAL` 与 TradFi `TRADIFI_PERPETUAL` 永续（如 `NVDAUSDT`）。`positionMode: "auto"` 沿用交易所的单向或双向模式。`priceProtect` 用于条件单，`closePosition: true` 仅用于平仓方向的 `STOP_MARKET` 或 `TAKE_PROFIT_MARKET`，须省略 `qty`。Shadow 可选择实时行情源，下单与账户风控使用 Demo/Testnet。
  - 极简硬风控（`allowedSymbols` + `maxLeverage` + `maxOrdersPerMin` + Kill Switch + 交易所过滤校验 `LOT_SIZE`/`MARKET_LOT_SIZE`/`PRICE_FILTER`/`MIN_NOTIONAL`/`PERCENT_PRICE`，**无 `maxOrderNotionalUsd` 和日回撤熔断**，兼容全仓开单）。
  - `Bun.spawn` 监督器负责持久运行的退避重启、熔断与停机交接。飞书/Telegram 按优先级推送运行状态和成交摘要，T3 Webhook 派发器负责签名投递。
- **`quant-storage`**（`storage.sock`）：
  - 订阅 `quant-core` 关键事件异步落盘至 `ledger.db` 与 `timeseries.db`（WAL 模式对外只读直查）；历史 K 线与资金费率回补；不可变策略资产库（`0444` 封存）；**进程内同码回测引擎**（回测可选）。
- **`quant-watchdog`**（无 Socket，写 `state/watchdog-status.json`）：
  - 外置探活 `quant-core`、`quant-storage`、Event Loop 延迟、WS 新鲜度与磁盘空间；直连飞书/TG 兜底报警；仅确认 `quant-core` 无存活进程后才执行可选应急撤单，防脑裂。

---

## 2. 双轨交易脚本与观察者模型

托管脚本均为**单文件 `.ts`，仅导入 `@quant/tools`**。类型检查与 AST 预检在独立 Bun 子进程执行。下表中的托管路径相对于运行数据目录，由 `QUANT_DATA_DIR` 或主配置的 `dataDir` 指定，默认是 `/var/lib/quant-harness`。源码路径可写为本类型默认目录内的文件名、相对于数据目录的路径或同一位置的绝对路径。

| 类型 | 定位 | 存放位置 | 封存 / 回测 | 账户独占锁 | 适用场景 |
| :--- | :--- | :--- | :--- | :---: | :--- |
| **`strategy`（长期策略）** | 可复用、可迭代的量化策略 | 草稿 `strategies/_drafts/*.ts`，封存于 `strategies/<family>/vN.ts`（`0444`） | `live` 须先 `strategies_seal`，回测可选。`shadow` 可跑草稿或 `strategyId` | 每个子账户最多一个交易脚本 | 网格、趋势、均值回归、资金费套利等 |
| **`plan`（战术计划）** | 一次性或阶段性交易逻辑 | `plans/*.ts`，亦接受 `strategies/_drafts/*.ts` | 预检后使用运行快照，免封存和回测。`ledger.db` 的 `runs` 保存源码与完工摘要，`fills` 按 `run_id` 关联成交 | 与策略共用账户锁 | 双向触发、动态仓位计算、挂好保护单后完工 |
| **`watcher`（观察者）** | 非交易监控/报警脚本 | `scripts/watchers/*.ts` | 预检后打包运行 | 无账户锁，活跃实例的状态命名空间须唯一 | 账户保证金/强平距离监控、通知或唤起只读复盘线程 |
| **`local`（研究脚本）** | 一次性探索/快测脚本 | 仓库或数据目录下的 `scripts/research/*.ts` | 终端直接 `bun run` | 无 | 只读 SQL 聚合、参数扫描、归因分析 |

仓库自带的账户风险观察者应先放入数据目录的 `scripts/watchers/`，启动时用 `--account-read "$ACCOUNT_ID"` 授予它需要的实盘账户读取权限。[观察者示例](./scripts/watchers/account-watch.ts)

### `harness.complete(summary?, opts?)` 完工退场约定

- 战术计划（或阶段性策略）达成目标后应调用 `harness.complete()`。例如，确认成交并挂好 `closePosition: true` 保护止损后。
  ```ts
  await harness.complete({ reason: "Entry filled and stop loss armed", entryPrice }, { notify: true, level: "info", title: "战术计划完工" });
  ```
- `quant-core` 记录摘要、标记 `completed` 并释放子账户锁。**交易所的全部现有挂单都会保留**。如计划需要撤销剩余入场单，应在调用 `harness.complete()` 前完成。完工默认推送 `info` 通知，可用 `{ notify: false }` 静默退场。
- 人工停止优先调用 `harness.onStop()`，未注册时回落到 `onHandover()`。回调可保存 Checkpoint，`onStop()` 可返回本运行挂单的 `retain` / `cancel` 引用。默认清理本运行管理的挂单，保留保护已有持仓的平仓条件单与标记为保护单的平仓限价单。
- 换版走 `onHandover()`。新实盘策略默认 `adopt`，新计划默认 `cancel_open`。后者撤销旧运行管理的普通挂单，指定 `includeConditional: true` 才一并撤销条件单。剩余归属挂单由新运行接管。

---

## 3. T3 Code 人机共创流程

1. **明确意图与类型**：与交易员在对话中确认是做**长期策略 (`strategy`)**、**战术计划 (`plan`)**、**单次手动交易 (`trade_manual`)** 还是**监控观察 (`watcher`)**。
2. **编写与预检**：
   - 单文件 `.ts`，仅 `import { ... } from "@quant/tools"`。
   - 使用 `bun run quant strategy validate <path> --kind <strategy|plan|watcher>`，检查返回的 `valid` 与 `diagnostics`。策略必须注册 `harness.onHandover()`，计划必须注册 `onHandover()` 或调用 `harness.complete()`。
   - **策略回测可选**。`backtest_run`（或 `quant backtest run`）接受策略草稿或已封存的 `strategyId`。战术计划使用 `plan_start`，可在交易员确认后上线或先跑 `shadow`。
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
- `runs_stop` 停止指定运行，给脚本回调保存终态 Checkpoint 的机会
- `strategies_seal`：预检并封存长期策略为 `0444` 不可变版本（回测可选）
- `strategies_tag` 维护 `regime`、`style`、`account_fit`、`factor` 四个标签维度，以及独立的 `lifecycle` 和复盘笔记
- `backtest_run` 使用主网历史在 Storage 内回放策略，默认尝试回补数据。回放支持维持保证金与强平、限价开仓占用保证金、交易所过滤器与分钟级 `book_ticker`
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
bun run quant ledger pnl --run-id "$RUN_ID"
bun run quant ledger query --type runs --limit 20
bun run quant run list
bun run quant run logs "$RUN_ID" --tail 100
bun run quant t3 status "$TASK_ID"
```

计划按 `plan` 类型预检。长期策略草稿可按需回测，封存时必须提供策略族名和版本摘要。

```bash
bun run quant strategy validate "$PLAN_PATH" --kind plan
bun run quant backtest run "$DRAFT_PATH" --start "$START" --end "$END"
bun run quant strategy seal "$DRAFT_PATH" --family "$FAMILY" --summary "$SUMMARY"
```

交易员确认执行战术计划后，按计划路径启动。

```bash
bun run quant plan start "$PLAN_PATH" --account "$ACCOUNT_ID" --reason "Trader confirmed"
```

交易员确认上线长期策略后，使用封存返回的 `strategyId`。同一账户已有交易脚本时，这两种启动操作均会进入换版流程。

```bash
bun run quant live start "$STRATEGY_ID" --account "$ACCOUNT_ID" --handover adopt --reason "Trader confirmed"
```

汇报可使用单向通知。触发 T3 复盘时，可选择已配置的 profile 或按次指定模型。

```bash
bun run quant notify send --level info --title "复盘摘要" --body "..."
bun run quant t3 trigger --profile "$T3_PROFILE" --title "盘后复盘" --dedup-key "daily-review" --prompt "..."
bun run quant t3 trigger --provider codex --model gpt-6.2-sol --effort max --title "深度归因" --dedup-key "deep-dive" --prompt "..."
```

> **模型选型与 T3 Webhook 路由约定（CRITICAL）**：
> - **写脚本任务（编写或修改策略 `strategy`、战术计划 `plan`、观察者 `watcher`、研究脚本）**使用 Codex · `gpt-6.2-sol` · `reasoningEffort: max`。可以用本地配置中的 profile 发起委派、调用 `agents.startTask` 或通过 CLI 触发。
> - **其他任务（行情分析、盘后复盘、系统诊断、日常讨论等）**使用本地配置中的 `t3.defaultProfile`。
> - 显式指定 `model` 时使用本次模型与选项。其余情况以显式 `profile` 或 `t3.defaultProfile` 为基础，CLI 可用 `--options` / `--effort` 覆盖单项。未选模型或 profile 且无覆盖参数时，使用 T3 项目默认。
> - `--effort` 按 Provider 自动映射：`codex` → `reasoningEffort`，`antigravity` → `thought_level`，其他 → `effort`。
> - `quant-core` 将规范化后的模型选择、`actor: "auto"` 与 `readonly: true` 随 HMAC 签名 JSON 投递到配置的 Webhook。本项目约定在 T3 侧配置 Router 的独立会话（`freshSession: true`）、附加不可覆盖的只读边界，并由 Router 调用 `t3_thread_launch` 创建独立可见顶层线程。`quant t3 status` 查询的是 Webhook 投递状态。

---

## 5. SQLite WAL 只读直查

研究脚本与 Agent 可用 `localDataDirectory()` 找到当前数据目录，只读打开其下的 `db/ledger.db` 与 `db/timeseries.db`。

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

凡是由 **T3 Webhook（`t3_trigger` / `agents.startTask`）或定时任务（`schedule_task`）** 自动唤起的线程，须遵守以下约束。

1. **默认只读降权**。执行 CLI 时必须带 `QUANT_ACTOR=auto QUANT_READONLY=1`。CLI/MCP 将身份传给 Core。对于受保护的控制操作，`admin.sock` 识别 `auto`、`auto:` 前缀或只读标记，拒绝时返回 `403 READONLY_ACTOR` 并记录审计。
2. **严禁**启动、替换或停止托管运行（含实盘、Shadow、观察者），严禁手动下单、撤单、调杠杆、修改 Kill Switch 或热重载配置。
3. **允许的工作**包括查询行情、账户和账本，只读 SQLite 研究，运行离线回测，在 `strategies/_drafts/` 或 `plans/` 起草脚本，以 `author: "auto"` 调用 `strategies_tag` 追加复盘笔记，以及通过 `notify_send` 汇报结论。如需实盘介入，向交易员推送建议，待交易员在主动对话中确认后由该对话执行。
