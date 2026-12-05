CREATE TABLE IF NOT EXISTS sources (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    peer_type        TEXT NOT NULL DEFAULT 'channel', -- channel | chat
    peer_id          INTEGER NOT NULL DEFAULT 0,
    access_hash      INTEGER NOT NULL DEFAULT 0,
    username         TEXT NOT NULL DEFAULT '',
    title            TEXT NOT NULL DEFAULT '',
    invite_hash      TEXT NOT NULL DEFAULT '',
    has_avatar       INTEGER NOT NULL DEFAULT 0,
    enabled          INTEGER NOT NULL DEFAULT 1,
    auto_download    INTEGER NOT NULL DEFAULT 1,
    target_pan_id    INTEGER NOT NULL DEFAULT 0,      -- 0 = 全局池自动分配，>0 = 指定 pan_accounts.id
    last_seen_msg_id INTEGER NOT NULL DEFAULT 0,
    baseline_msg_id  INTEGER NOT NULL DEFAULT 0,
    activated_at     INTEGER NOT NULL DEFAULT 0,
    scan_status      TEXT NOT NULL DEFAULT 'idle',    -- idle | running | paused | done
    scan_cursor      INTEGER NOT NULL DEFAULT 0,
    scan_top         INTEGER NOT NULL DEFAULT 0,
    scan_oldest      INTEGER NOT NULL DEFAULT 0,
    scan_scanned     INTEGER NOT NULL DEFAULT 0,
    scan_found       INTEGER NOT NULL DEFAULT 0,
    scan_note        TEXT NOT NULL DEFAULT '',
    scan_started_at  INTEGER NOT NULL DEFAULT 0,
    scan_finished_at INTEGER NOT NULL DEFAULT 0,
    created_at       INTEGER NOT NULL DEFAULT 0,
    updated_at       INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_sources_peer ON sources(peer_type, peer_id) WHERE peer_id > 0;

CREATE TABLE IF NOT EXISTS pan_accounts (
    id                   INTEGER PRIMARY KEY AUTOINCREMENT,
    uid                  INTEGER NOT NULL DEFAULT 0,
    nickname             TEXT NOT NULL DEFAULT '',
    avatar               TEXT NOT NULL DEFAULT '',
    vip                  INTEGER NOT NULL DEFAULT 0,
    passport             TEXT NOT NULL DEFAULT '',
    password             TEXT NOT NULL DEFAULT '',
    save_password        INTEGER NOT NULL DEFAULT 0,
    token                TEXT NOT NULL DEFAULT '',
    token_exp            INTEGER NOT NULL DEFAULT 0,
    space_total          INTEGER NOT NULL DEFAULT 0,
    space_used           INTEGER NOT NULL DEFAULT 0,
    free_bytes           INTEGER NOT NULL DEFAULT 0,
    max_run              INTEGER NOT NULL DEFAULT 10,
    enabled              INTEGER NOT NULL DEFAULT 1,
    status               TEXT NOT NULL DEFAULT 'idle', -- idle | running | unauthorized | breaker | space_low | error
    last_error           TEXT NOT NULL DEFAULT '',
    breaker_until        INTEGER NOT NULL DEFAULT 0,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    last_checked_at      INTEGER NOT NULL DEFAULT 0,
    created_at           INTEGER NOT NULL DEFAULT 0,
    updated_at           INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS messages (
    source_id      INTEGER NOT NULL,
    msg_id         INTEGER NOT NULL,
    kind           TEXT NOT NULL,              -- magnet | non_magnet | deleted
    magnet_count   INTEGER NOT NULL DEFAULT 0,
    magnets_new    INTEGER NOT NULL DEFAULT 0,
    msg_date       INTEGER NOT NULL DEFAULT 0,
    snippet        TEXT NOT NULL DEFAULT '',
    discovered_via TEXT NOT NULL,              -- live | reconcile | scan
    created_at     INTEGER NOT NULL,
    updated_at     INTEGER NOT NULL,
    PRIMARY KEY (source_id, msg_id)
);

CREATE TABLE IF NOT EXISTS magnets (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    info_hash        TEXT NOT NULL UNIQUE,
    source_id        INTEGER NOT NULL DEFAULT 0,
    msg_id           INTEGER NOT NULL DEFAULT 0,
    msg_date         INTEGER NOT NULL DEFAULT 0,
    title            TEXT NOT NULL DEFAULT '',
    bangumi          TEXT NOT NULL DEFAULT '',
    subgroup         TEXT NOT NULL DEFAULT '',
    release_time     TEXT NOT NULL DEFAULT '',
    size_bytes       INTEGER NOT NULL DEFAULT 0,
    magnet           TEXT NOT NULL,
    torrent_url      TEXT NOT NULL DEFAULT '',
    mikan_url        TEXT NOT NULL DEFAULT '',
    raw_text         TEXT NOT NULL DEFAULT '',
    origin           TEXT NOT NULL,            -- realtime | scan
    state            TEXT NOT NULL DEFAULT 'new',
    priority         INTEGER NOT NULL DEFAULT 1, -- 0 实时, 1 历史
    pinned           INTEGER NOT NULL DEFAULT 0,
    slow_lane        INTEGER NOT NULL DEFAULT 0, -- 1 表示已进入低速等待区
    pan_account_id   INTEGER NOT NULL DEFAULT 0,
    attempts         INTEGER NOT NULL DEFAULT 0,
    retry_at         INTEGER NOT NULL DEFAULT 0,
    next_verify_page INTEGER NOT NULL DEFAULT 1,
    verify_since     INTEGER NOT NULL DEFAULT 0,
    task_id          INTEGER NOT NULL DEFAULT 0,
    task_name        TEXT NOT NULL DEFAULT '',
    task_size        INTEGER NOT NULL DEFAULT 0,
    progress         REAL NOT NULL DEFAULT 0,
    downloaded       INTEGER NOT NULL DEFAULT 0,
    speed            INTEGER NOT NULL DEFAULT 0,
    task_status      INTEGER NOT NULL DEFAULT 0,
    fail_reason      TEXT NOT NULL DEFAULT '',
    last_error       TEXT NOT NULL DEFAULT '',
    last_progress_at INTEGER NOT NULL DEFAULT 0,
    enqueued_at      INTEGER NOT NULL DEFAULT 0,
    submitted_at     INTEGER NOT NULL DEFAULT 0,
    finished_at      INTEGER NOT NULL DEFAULT 0,
    created_at       INTEGER NOT NULL,
    updated_at       INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_magnets_queue ON magnets(state, priority, pinned, enqueued_at);
CREATE INDEX IF NOT EXISTS idx_magnets_source ON magnets(source_id, msg_id);
CREATE INDEX IF NOT EXISTS idx_magnets_bangumi ON magnets(bangumi);
CREATE INDEX IF NOT EXISTS idx_magnets_task ON magnets(pan_account_id, task_id);

CREATE TABLE IF NOT EXISTS events (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    ts             INTEGER NOT NULL,
    level          TEXT NOT NULL,              -- info | warn | error
    kind           TEXT NOT NULL,
    source_id      INTEGER NOT NULL DEFAULT 0,
    pan_account_id INTEGER NOT NULL DEFAULT 0,
    magnet_id      INTEGER NOT NULL DEFAULT 0,
    message        TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_events_ts ON events(ts);

CREATE TABLE IF NOT EXISTS settings (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
