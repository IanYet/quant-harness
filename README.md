# quant-harness v2

面向 **Binance USDⓈ-M 永续合约**（多标的、可配置、兼容标准 `PERPETUAL` 与 TradFi `TRADIFI_PERPETUAL`、单向/双向持仓 + 原生 Algo 条件单）的单机极简 Agent 量化交易底座，全栈纯 **Bun + TypeScript**，与 **T3 Code**（经 T3 Connect 多端访问）原生协同。

---

## 核心理念

1. **策略 = 人机共创的单文件可交易 TS 脚本（`@quant/tools`）**
   - 统一运行时同时支持「一次性执行完退出」与「常驻事件循环」。
   - **长期策略（`strategy`）** 经 TypeScript 和 AST 预检后封存为 `0444` 不可变版本，记录父版本、四个标签维度与独立的生命周期字段。策略草稿和封存版本都可以回测。
   - **战术计划（`plan`）** 适合双向价格触发、动态仓位计算等一次性任务。预检通过后以不可变快照在实盘或 Shadow 执行。达成目标后调用 `harness.complete()`，会释放子账户锁并保留交易所现有挂单。
   - **观察者（`watcher`）** 支持多实例并行，可读取行情、保存状态。读取实盘账户须授予 `accountRead`，通知和 T3 唤起分别由 `notify`、`agentTask` 控制。
2. **T3 Code 原生 Agent Harness + 按次模型路由 + 自动线程只读降权**
   - 交易员在 T3 Code 主动对话中确认后，Agent 可通过 CLI/MCP 直接执行。
   - CLI 的 `quant t3 trigger`、MCP 的 `t3_trigger` 与托管脚本的 `agents.startTask` 均可按次指定 profile 或模型。Core 解析模型选项并向配置的 Webhook 投递签名请求。独立可见线程由 T3 侧配置的 Router 创建。
   - 自动线程执行 CLI 时使用 `QUANT_ACTOR=auto QUANT_READONLY=1`。Core 对这类请求拦截运行启停、交易、Kill Switch 和热重载，返回 `403 READONLY_ACTOR`。
3. **3 进程 · 3 Socket · 极简防呆风控**
   - `quant-core`（`admin.sock` + `runtime.sock`）负责实时行情与 K 线聚合、15 个公共 REST 代理、账户、风控和子进程监督。Shadow 在 Demo/Testnet 下单，实时行情可选主网。内置飞书/Telegram 推送覆盖上线、下线、换版、恢复、完工与成交，条件单的关联成交可合并为一条完成摘要。
   - `quant-storage`（`storage.sock`）异步写入 `ledger.db` 与 `timeseries.db`，负责主网历史回补、查询时聚合、策略资产库与进程内同码回测。
   - `quant-watchdog`（无 Socket，写 `state/watchdog-status.json`）：外置探活、直连 IM 兜底报警、确认 `quant-core` 无存活进程后才执行可选应急撤单（防脑裂）。

---

## 架构总览

```mermaid
flowchart TB
  Trader["交易员 (T3 Code 多端 / 飞书 / Telegram 单向推送)"]
  Agent["T3 Code Agent (quant CLI / quant-mcp / SQLite 只读)"]
  T3Hook["T3 侧 Webhook Router (接收签名请求 · 创建只读线程)"]

  subgraph Core["quant-core (admin.sock + runtime.sock)"]
    Market["Binance USDⓈ-M 核心行情流 + 15 REST 代理<br/>(主/测试网独立 WeightBucket · bookTicker/markPrice Coalescing)"]
    Pool["多子账户池 (One-Way / Hedge · Algo 条件单 · 独立对账)"]
    Risk["硬风控 + 订单意图 (owner_scope 为 run_id 或 manual)"]
    Sup["Bun.spawn 监督器 (退避熔断 + 停机 handover + harness.complete)"]
    Notify["内置单向通知 (notify.ts: critical > warn > info + 去重)"]
    Hook["内置 T3 派发器 (t3-webhook.ts: HMAC + 冷却/日上限)"]
  end

  subgraph Scripts["隔离单文件 TS 脚本 (@quant/tools)"]
    S1["strategy (live/shadow · 1账户1锁)"]
    S2["plan (live/shadow · 1账户1锁 · complete退场)"]
    S3["watcher (多实例并行 · 只读/通知/T3)"]
  end

  subgraph Storage["quant-storage (storage.sock)"]
    DB["ledger.db & timeseries.db (WAL 只读直查)"]
    Reg["策略资产库 (0444 封存 · 四维标签 · 生命周期)"]
    BT["进程内同码回测 (含强平/限价保证金/过滤器/book_ticker)"]
  end

  WD["quant-watchdog (外置探活 · 直连 IM 兜底 · 防脑裂应急撤单)"]

  Trader <--> Agent
  Agent --> Core
  Agent --> Storage
  Core --> Scripts
  Scripts -- "历史行情查询" --> Storage
  Core -- "有序关键事件流" --> Storage
  Notify -- "单向 fetch" --> Trader
  Hook -- "HMAC POST" --> T3Hook
  T3Hook --> Agent
  WD -. "探活 & 防脑裂" .-> Core
  WD -. "探活" .-> Storage
  WD -. "直连兜底" .-> Trader
```

---

## 文档导航

| 文件 | 说明 |
| :--- | :--- |
| [AGENTS.md](./AGENTS.md) | T3 Code 人机共创流程、CLI/MCP 速查、SQLite 只读查询与自动线程只读红线 |
| [docs/architecture.md](./docs/architecture.md) | v2 架构设计（3 进程拓扑、事件总线分层、双轨脚本、授权边界与故障恢复） |
| [docs/design.md](./docs/design.md) | 仓库布局、配置与凭据、三个 Socket 的接口、SQLite 表与回测输入 |

---

## 快速初始化与运行

```bash
bun install --frozen-lockfile
test -e config/harness.json || cp config/harness.example.json config/harness.json
test -e config/secrets.exchange.json || install -m 0600 config/secrets.exchange.example.json config/secrets.exchange.json
test -e config/secrets.im.json || install -m 0600 config/secrets.im.example.json config/secrets.im.json
test -e config/secrets.t3.json || install -m 0600 config/secrets.t3.example.json config/secrets.t3.json
```

模板中的空字符串是填写占位符。数值和布尔字段须填写 JSON 数字和布尔值，或删除字段以使用默认值。例如，新环境仅采集 BTCUSDT 主网公共行情时，完整的 `config/harness.json` 可以写成

```json
{
  "dataDir": "../.quant",
  "symbols": ["BTCUSDT"]
}
```

`dataDir` 相对于配置文件所在目录解析，所以上例写入仓库下的 `.quant/`。省略该字段时使用 `/var/lib/quant-harness`，环境变量 `QUANT_DATA_DIR` 优先。交易账户、IM 与 T3 均按需配置凭据。详见[配置说明](./docs/design.md#config)。

三个常驻服务分别通过 `bun run quant-core`、`bun run quant-storage`、`bun run quant-watchdog` 启动。用户级 systemd 模板使用 `%h/projects/quant-harness` 和 `%h/.local/bin/bun`。[部署模板](./deploy/systemd/)

常用检查与开发命令：

```bash
bun run typecheck
bun test
bun run quant health --json
bun run quant market snapshot BTCUSDT
bun run scripts/research/funding-summary.ts BTCUSDT 7
```
