package config

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"sync"

	"flux123/internal/db"
	"flux123/internal/util"
)

type Settings struct {
	db    *db.Database
	mu    sync.RWMutex
	cache map[string]any
}

var Defaults = map[string]any{
	"tg_api_id":               0,
	"tg_api_hash":             "",
	"tg_proxy":                "",
	"tg_phone":                "",
	"realtime_auto_download":  true,
	"queue_paused":            false,
	"max_in_flight":           10,
	"submit_batch_size":       5,
	"submit_interval_sec":     0.5,
	"active_poll_sec":         2,
	"max_retries":             3,
	"stall_hours":             72,
	"min_free_gb":             20,
	"breaker_failures":        10,
	"breaker_cooldown_min":    30,
	"scan_batch_interval_sec": 1.5,
	"reconcile_interval_sec":  600,
	"fast_probe_enabled":      true,
	"fast_probe_sec":          12,
	"slow_concurrency":        1,
	"slow_stall_min":          60,
}

var SecretKeys = map[string]bool{
	"tg_api_hash": true,
}

var intKeys = map[string]bool{
	"tg_api_id": true, "max_in_flight": true, "submit_batch_size": true, "active_poll_sec": true,
	"max_retries": true, "stall_hours": true, "min_free_gb": true,
	"breaker_failures": true, "breaker_cooldown_min": true, "reconcile_interval_sec": true,
	"fast_probe_sec": true, "slow_concurrency": true, "slow_stall_min": true,
}

var floatKeys = map[string]bool{
	"scan_batch_interval_sec": true, "submit_interval_sec": true,
}

var boolKeys = map[string]bool{
	"realtime_auto_download": true, "queue_paused": true, "fast_probe_enabled": true,
}

func NewSettings(d *db.Database) *Settings {
	c := make(map[string]any, len(Defaults))
	for k, v := range Defaults {
		c[k] = v
	}
	return &Settings{db: d, cache: c}
}

func (s *Settings) Load(ctx context.Context) error {
	rows, err := s.db.SQL.QueryContext(ctx, `SELECT key, value FROM settings`)
	if err != nil {
		return err
	}
	defer rows.Close()

	s.mu.Lock()
	defer s.mu.Unlock()
	for rows.Next() {
		var k, raw string
		if err := rows.Scan(&k, &raw); err != nil {
			return err
		}
		if _, ok := Defaults[k]; !ok {
			continue
		}
		var v any
		if err := json.Unmarshal([]byte(raw), &v); err == nil {
			s.cache[k] = coerce(k, v)
		}
	}
	return rows.Err()
}

func coerce(k string, v any) any {
	if intKeys[k] {
		switch x := v.(type) {
		case float64:
			return int(x)
		case int:
			return x
		case string:
			if n, err := strconv.Atoi(strings.TrimSpace(x)); err == nil {
				return n
			}
		}
	}
	if floatKeys[k] {
		switch x := v.(type) {
		case float64:
			return x
		case int:
			return float64(x)
		case string:
			if f, err := strconv.ParseFloat(strings.TrimSpace(x), 64); err == nil {
				return f
			}
		}
	}
	if boolKeys[k] {
		switch x := v.(type) {
		case bool:
			return x
		case string:
			l := strings.ToLower(strings.TrimSpace(x))
			return l == "1" || l == "true" || l == "on" || l == "yes"
		}
	}
	return v
}

func (s *Settings) GetInt(k string) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	switch x := s.cache[k].(type) {
	case int:
		return x
	case float64:
		return int(x)
	default:
		return 0
	}
}

func (s *Settings) GetFloat(k string) float64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	switch x := s.cache[k].(type) {
	case float64:
		return x
	case int:
		return float64(x)
	default:
		return 0
	}
}

func (s *Settings) GetBool(k string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, _ := s.cache[k].(bool)
	return b
}

func (s *Settings) GetString(k string) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	str, _ := s.cache[k].(string)
	return str
}

func (s *Settings) Set(ctx context.Context, k string, v any) error {
	if _, ok := Defaults[k]; !ok {
		return nil
	}
	coerced := coerce(k, v)
	raw, err := json.Marshal(coerced)
	if err != nil {
		return err
	}
	if _, err := s.db.Exec(ctx,
		`INSERT INTO settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
		k, string(raw),
	); err != nil {
		return err
	}
	s.mu.Lock()
	s.cache[k] = coerced
	s.mu.Unlock()
	return nil
}

func (s *Settings) Public() map[string]any {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string]any, len(s.cache))
	for k, v := range s.cache {
		if SecretKeys[k] {
			str, _ := v.(string)
			out[k] = map[string]any{
				"set":     str != "",
				"preview": util.MaskSecret(str),
			}
		} else {
			out[k] = v
		}
	}
	return out
}
