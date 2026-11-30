# quant-harness v2

面向 **Binance USDⓈ-M 永续合约**（多标的、可配置、兼容标准 `PERPETUAL` 与 TradFi `TRADIFI_PERPETUAL`、单向/双向持仓 + 原生 Algo 条件单）的单机极简 Agent 量化交易底座，全栈纯 **Bun + TypeScript**，与 **T3 Code**（经 T3 Connect 多端访问）原生协同。

---

## 核心理念

1. **策略 = 人机共创的单文件可交易 TS 脚本（`@quant/tools`）**
   - 统一运行时同时支持「一次性执行完退出」与「常驻事件循环」。
   - **长期策略（`strategy`）**：AST 预检 → 打包封存 `0444` 不可变版本（衍生谱系 + 五维标签），回测完全可选。
   - **战术计划（`plan`）**：支持交易所原生挂单难以表达的条件逻辑，例如双向价格触发、动态仓位计算和 Checkpoint 恢复。通过同一套 AST 预检生成运行期不可变快照，回测可选。达成目标后调用 `harness.complete(summary?)` 自动释放子账户锁。
   - **观察者（`watcher`）**：非交易常驻脚本，支持多实例并行，自由组合 `market`、`account_read`、`notify`、`agent_task`、`state` 能力。
2. **T3 Code 原生 Agent Harness + 按次模型路由 + 自动线程只读降权**
   - 主动对话零摩擦：已移除提案审批状态机，交易员在 T3 Code 确认后 Agent 直接执行。
   - 按次模型路由（2 跳官方路由）：CLI（`quant t3 trigger --profile/--provider/--model/--effort/--options`）、MCP（`t3_trigger`）与托管脚本（`agents.startTask`）均可按次指定目标 Provider、模型与推理强度（如 `codex` `gpt-6.2-sol` `reasoningEffort=max` 或 `antigravity` `gemini-4-neon` `thought_level=xhigh`），经签名 T3 Webhook Router 线程调用 `t3_thread_launch` 拉起对应模型的独立可见顶层线程。
   - 自动线程硬降权：Router 为所有自动拉起线程拼接不可覆盖的只读边界提示词，同时 `quant-core` 对 `actor === "auto"` / `QUANT_READONLY=1` 硬拒绝一切写实盘操作（`403 READONLY_ACTOR`），仅允许查询、研究、回测、记复盘笔记、起草草稿和发通知。
3. **3 进程 · 3 Socket · 极简防呆风控**
   - `quant-core`（`admin.sock` + `runtime.sock`）：行情流 + 15 个核心 REST 代理 + 多子账户池 + 极简硬风控（`allowedSymbols` / `maxLeverage` / `maxOrdersPerMin` / Kill Switch / 交易所过滤器，无 `maxOrderNotionalUsd` 与日回撤熔断）+ 子进程监督 + 内置单向飞书/TG 优先级推送 + 内置 T3 Webhook 派发器。
   - `quant-storage`（`storage.sock`）：异步落盘 `ledger.db` 与 `timeseries.db`（WAL 只读直查）、历史回补、多周期 K 线聚合、策略资产库、**进程内同码回测引擎**。
   - `quant-watchdog`（无 Socket，写 `state/watchdog-status.json`）：外置探活、直连 IM 兜底报警、确认 `quant-core` 无存活进程后才执行可选应急撤单（防脑裂）。

---

## 架构总览

```mermaid
flowchart TB
  Trader["交易员 (T3 Code 多端 / 飞书 / Telegram 单向推送)"]
  Agent["T3 Code Agent (quant CLI / quant-mcp / SQLite 只读)"]
  T3Hook["T3 Code Webhook (HMAC 签名 · actor=auto 只读线程)"]

  subgraph Core["quant-core (admin.sock + runtime.sock)"]
    Market["Binance USDⓈ-M 核心行情流 + 15 REST 代理\n(主/测试网独立 WeightBucket · bookTicker/markPrice Coalescing)"]
    Pool["多子账户池 (Hedge + Algo 条件单 + closePosition + 独立非阻塞对账)"]
    Risk["极简硬风控 + 订单意图状态机 (PK 含 run_id)"]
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
    Reg["策略资产库 (0444 封存 + 五维标签)"]
    BT["进程内同码回测 (含强平/限价保证金/过滤器/book_ticker)"]
  end

  WD["quant-watchdog (外置探活 · 直连 IM 兜底 · 防脑裂应急撤单)"]

  Trader <--> Agent
  Agent --> Core
  Agent --> Storage
  Core --> Scripts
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
| [docs/design.md](./docs/design.md) | 详细工程规格（配置、UDS 契约、Binance 网关、SQLite DDL、进程内回测与验收） |

---

## 快速初始化与运行

```bash
bun install --frozen-lockfile
test -e config/harness.json || cp config/harness.example.json config/harness.json
test -e config/secrets.exchange.json || install -m 0600 config/secrets.exchange.example.json config/secrets.exchange.json
test -e config/secrets.im.json || install -m 0600 config/secrets.im.example.json config/secrets.im.json
test -e config/secrets.t3.json || install -m 0600 config/secrets.t3.example.json config/secrets.t3.json
```

配置模板中的值均留空。启动服务前，在本地副本中按配置字段的类型填写所需值。省略带默认值的字段即可使用程序默认值。

3 个常驻服务入口：`bun run quant-core`、`bun run quant-storage`、`bun run quant-watchdog`（systemd 模板见 [deploy/systemd/](./deploy/systemd/)）。

常用检查与开发命令：

```bash
bun run typecheck
bun test
bun run quant health --json
bun run quant market snapshot BTCUSDT
bun run scripts/research/funding-summary.ts BTCUSDT 7
```
