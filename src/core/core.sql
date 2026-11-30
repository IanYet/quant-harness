CREATE TABLE sequence_state (id INTEGER PRIMARY KEY CHECK(id=1), reserved_until INTEGER NOT NULL);
INSERT INTO sequence_state VALUES (1,0);

CREATE TABLE critical_events (
  seq INTEGER PRIMARY KEY,
  topic TEXT NOT NULL,
  ts INTEGER NOT NULL,
  envelope TEXT NOT NULL
);
CREATE INDEX critical_topic_seq ON critical_events(topic, seq);
CREATE INDEX critical_ts ON critical_events(ts);

CREATE TABLE consumer_ack (consumer TEXT PRIMARY KEY, through_seq INTEGER NOT NULL);
INSERT INTO consumer_ack VALUES ('storage', 0);

CREATE TABLE leases (
  mode TEXT NOT NULL,
  account_id TEXT NOT NULL,
  run_id TEXT NOT NULL,
  epoch INTEGER NOT NULL,
  status TEXT NOT NULL,
  handover_json TEXT,
  PRIMARY KEY(mode, account_id)
);

CREATE TABLE active_runs (
  run_id TEXT PRIMARY KEY,
  pid INTEGER,
  mode TEXT NOT NULL,
  run_kind TEXT NOT NULL,
  account_id TEXT,
  epoch INTEGER NOT NULL,
  target_json TEXT NOT NULL,
  code_hash TEXT NOT NULL,
  source_hash TEXT,
  artifact_path TEXT NOT NULL,
  capabilities_json TEXT NOT NULL,
  namespace TEXT NOT NULL,
  state_name TEXT,
  market_source TEXT NOT NULL DEFAULT 'mainnet',
  persistent INTEGER NOT NULL,
  status TEXT NOT NULL,
  log_path TEXT,
  completion_summary_json TEXT,
  restart_count INTEGER NOT NULL DEFAULT 0,
  started_at INTEGER NOT NULL,
  ended_at INTEGER
);
CREATE INDEX runs_account ON active_runs(mode, account_id, epoch);
CREATE INDEX runs_status_ended ON active_runs(status, ended_at);

CREATE TABLE order_intents (
  mode TEXT NOT NULL,
  account_id TEXT NOT NULL,
  symbol TEXT NOT NULL,
  owner_scope TEXT NOT NULL,
  client_order_id TEXT NOT NULL,
  order_kind TEXT NOT NULL,
  source TEXT NOT NULL,
  exchange_client_id TEXT NOT NULL UNIQUE,
  request_json TEXT NOT NULL,
  run_id TEXT,
  strategy_id TEXT,
  epoch INTEGER,
  managing_run_id TEXT,
  exchange_order_id TEXT,
  algo_id TEXT,
  actual_order_id TEXT,
  status TEXT NOT NULL,
  result_json TEXT,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  PRIMARY KEY(mode, account_id, symbol, owner_scope, client_order_id)
);
CREATE INDEX order_owner ON order_intents(mode, account_id, managing_run_id, status);
CREATE INDEX intent_exchange_order ON order_intents(mode, account_id, symbol, exchange_order_id);
CREATE INDEX intent_algo ON order_intents(mode, account_id, symbol, algo_id);
CREATE INDEX intent_actual_order ON order_intents(mode, account_id, symbol, actual_order_id);
CREATE INDEX intent_updated ON order_intents(status, updated_at);

CREATE TABLE recent_fills (
  mode TEXT NOT NULL,
  account_id TEXT NOT NULL,
  symbol TEXT NOT NULL,
  trade_id TEXT NOT NULL,
  event_seq INTEGER NOT NULL,
  payload_json TEXT NOT NULL,
  ts INTEGER NOT NULL,
  PRIMARY KEY(mode, account_id, symbol, trade_id)
);
CREATE INDEX recent_fills_seq ON recent_fills(mode, account_id, event_seq);
CREATE INDEX recent_fills_ts ON recent_fills(ts);

CREATE TABLE reconciliation_cursors (
  mode TEXT NOT NULL,
  account_id TEXT NOT NULL,
  symbol TEXT NOT NULL,
  endpoint TEXT NOT NULL,
  cursor_json TEXT NOT NULL,
  PRIMARY KEY(mode, account_id, symbol, endpoint)
);

CREATE TABLE private_event_keys (key TEXT PRIMARY KEY, ts INTEGER NOT NULL);
CREATE INDEX private_event_ts ON private_event_keys(ts);

CREATE TABLE kill_switches (scope TEXT PRIMARY KEY, enabled INTEGER NOT NULL, updated_at INTEGER NOT NULL);
CREATE TABLE checkpoint_latest (namespace TEXT PRIMARY KEY, version INTEGER NOT NULL, handover_id TEXT, checkpoint_json TEXT NOT NULL);
CREATE TABLE watcher_handovers (run_id TEXT PRIMARY KEY, document TEXT NOT NULL);

CREATE TABLE notify_outbox (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  channel TEXT NOT NULL,
  priority INTEGER NOT NULL,
  note_json TEXT NOT NULL,
  count INTEGER NOT NULL DEFAULT 1,
  attempts INTEGER NOT NULL DEFAULT 0,
  due INTEGER NOT NULL,
  sent INTEGER,
  failure TEXT
);
CREATE INDEX notify_due ON notify_outbox(channel, priority, due) WHERE sent IS NULL;

CREATE TABLE notify_cooldown (
  key TEXT PRIMARY KEY,
  expires INTEGER NOT NULL,
  note_id INTEGER NOT NULL,
  suppressed INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE t3_dispatches (
  task_id TEXT PRIMARY KEY,
  run_id TEXT,
  source_scope TEXT NOT NULL,
  dedup_key TEXT NOT NULL,
  prompt TEXT NOT NULL,
  title TEXT,
  profile TEXT,
  model_selection_json TEXT,
  status TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  dispatched_at INTEGER,
  error TEXT
);
CREATE INDEX t3_dispatches_created ON t3_dispatches(created_at);
CREATE INDEX t3_dispatches_run ON t3_dispatches(run_id, created_at);

CREATE TABLE t3_cooldown (
  key TEXT PRIMARY KEY,
  expires INTEGER NOT NULL,
  task_id TEXT NOT NULL
);
