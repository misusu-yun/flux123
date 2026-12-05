package db

import (
	"context"
	"database/sql"
	_ "embed"
	"log"
	"os"
	"path/filepath"
	"sync"

	_ "modernc.org/sqlite"

	"flux123/internal/util"
)

//go:embed schema.sql
var schemaSQL string

type Database struct {
	Path string
	SQL  *sql.DB
	mu   sync.Mutex // 串行化写事务，避免 SQLITE_BUSY
}

func Open(path string) (*Database, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	conn, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	// 单连接配合 WAL：最稳妥的并发读取 + 串行写入模式
	conn.SetMaxOpenConns(1)
	pragmas := []string{
		"PRAGMA journal_mode=WAL",
		"PRAGMA synchronous=NORMAL",
		"PRAGMA busy_timeout=5000",
	}
	for _, p := range pragmas {
		if _, err := conn.Exec(p); err != nil {
			_ = conn.Close()
			return nil, err
		}
	}
	if _, err := conn.Exec(schemaSQL); err != nil {
		_ = conn.Close()
		return nil, err
	}
	// 兼容旧库平滑迁移
	_, _ = conn.Exec(`ALTER TABLE magnets ADD COLUMN slow_lane INTEGER NOT NULL DEFAULT 0`)
	return &Database{Path: path, SQL: conn}, nil
}

func (d *Database) Close() error {
	if d.SQL != nil {
		return d.SQL.Close()
	}
	return nil
}

func (d *Database) WithTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	tx, err := d.SQL.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func (d *Database) Exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.SQL.ExecContext(ctx, query, args...)
}

func (d *Database) LogEvent(ctx context.Context, level, kind string, sourceID, panID, magnetID int64, msg string) {
	log.Printf("[%s/%s] %s", level, kind, msg)
	_, _ = d.Exec(ctx,
		`INSERT INTO events (ts, level, kind, source_id, pan_account_id, magnet_id, message) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		util.Now(), level, kind, sourceID, panID, magnetID, msg,
	)
}
