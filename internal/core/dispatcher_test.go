package core

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"flux123/internal/config"
	"flux123/internal/db"
	"flux123/internal/pan123"
	"flux123/internal/util"
)

type rtFunc func(*http.Request) (*http.Response, error)

func (f rtFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func jsonResp(v any) *http.Response {
	b, _ := json.Marshal(v)
	return &http.Response{
		StatusCode: 200,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(string(b))),
	}
}

func setupTestDispatcher(t *testing.T, fn func(path string) any) (*Dispatcher, *db.Database, *config.Settings) {
	t.Helper()
	d, err := db.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })

	ctx := context.Background()
	cfg := config.NewSettings(d)
	if err := cfg.Load(ctx); err != nil {
		t.Fatal(err)
	}

	ts := util.Now()
	_, err = d.Exec(ctx,
		`INSERT INTO pan_accounts (id, uid, nickname, token, token_exp, space_total, space_used, free_bytes, max_run, enabled, status, last_checked_at, created_at, updated_at)
		 VALUES (1, 1001, 'test-pan', 'tok', ?, 100000000000, 0, 100000000000, 10, 1, 'idle', ?, ?, ?)`,
		ts+3600, ts, ts, ts,
	)
	if err != nil {
		t.Fatal(err)
	}

	hc := &http.Client{
		Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
			return jsonResp(fn(r.URL.Path)), nil
		}),
	}
	pan := pan123.NewClientWithBaseURL("http://mock.local", hc)
	auth := pan123.NewAuthClient()
	return NewDispatcher(d, cfg, pan, auth), d, cfg
}

func TestDispatcherFastProbeEvictsToSlowWait(t *testing.T) {
	var aborted, deleted atomic.Int32
	dp, d, cfg := setupTestDispatcher(t, func(path string) any {
		switch path {
		case "/offline_download/task/list":
			return map[string]any{
				"code": 0,
				"data": map[string]any{
					"speed": 1024,
					"list": []map[string]any{
						{"task_id": 777, "name": "slow-torrent", "size": 1000, "downloaded": 100, "progress": 10.0, "speed": 1024, "status": pan123.TaskDownloading},
					},
				},
			}
		case "/offline_download/task/abort":
			aborted.Add(1)
		case "/offline_download/task/delete":
			deleted.Add(1)
		case "/config/get":
			return map[string]any{"code": 0, "data": map[string]any{"OfflineDownload": map[string]any{"max_run_task_num": 10}}}
		}
		return map[string]any{"code": 0, "data": map[string]any{}}
	})

	ctx := context.Background()
	_ = cfg.Set(ctx, "fast_probe_enabled", true)
	_ = cfg.Set(ctx, "fast_probe_sec", 15)

	ts := util.Now()
	_, err := d.Exec(ctx,
		`INSERT INTO magnets (info_hash, title, magnet, origin, state, slow_lane, pan_account_id, task_id, submitted_at, created_at, updated_at)
		 VALUES ('2b7039b5afd15d4b8d88af1a2ccbca1e5c9bef18', 'Slow Ep', 'magnet:?xt=urn:btih:2b7039b5afd15d4b8d88af1a2ccbca1e5c9bef18', 'realtime', 'downloading', 0, 1, 777, ?, ?, ?)`,
		ts-20, ts-20, ts-20,
	)
	if err != nil {
		t.Fatal(err)
	}

	dp.Tick(ctx, false)

	if aborted.Load() != 1 || deleted.Load() != 1 {
		t.Fatalf("expected abort=1 delete=1, got abort=%d delete=%d", aborted.Load(), deleted.Load())
	}
	var state string
	var slowLane int
	var taskID int64
	if err := d.SQL.QueryRowContext(ctx, `SELECT state, slow_lane, task_id FROM magnets WHERE info_hash = '2b7039b5afd15d4b8d88af1a2ccbca1e5c9bef18'`).Scan(&state, &slowLane, &taskID); err != nil {
		t.Fatal(err)
	}
	if state != StateSlowWait || slowLane != 1 || taskID != 0 {
		t.Fatalf("expected slow_wait state with slow_lane=1 task_id=0, got state=%s slow_lane=%d task_id=%d", state, slowLane, taskID)
	}
}

func TestDispatcherRateLimitAndRuntimeConcurrency(t *testing.T) {
	dp, d, _ := setupTestDispatcher(t, func(path string) any {
		if path == "/v2/offline_download/task/resolve" {
			return map[string]any{"code": -5, "message": "请勿频繁操作"}
		}
		return map[string]any{"code": 0, "data": map[string]any{}}
	})

	ctx := context.Background()
	ts := util.Now()
	_, err := d.Exec(ctx,
		`INSERT INTO magnets (id, info_hash, title, magnet, origin, state, enqueued_at, created_at, updated_at)
		 VALUES (1, '32c79d82ab620d0fd26af5b768c7f3fb216066ab', 'Ep 01', 'magnet:?xt=urn:btih:32c79d82ab620d0fd26af5b768c7f3fb216066ab', 'realtime', 'queued', ?, ?, ?)`,
		ts, ts, ts,
	)
	if err != nil {
		t.Fatal(err)
	}

	rt := dp.getRT(1)
	acc := panAcc{id: 1, nickname: "test-pan", token: "tok", maxRun: 10}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			_ = dp.StatusSummary()
		}
	}()
	go func() {
		defer wg.Done()
		dp.submitOne(ctx, &acc, rt, 1, "Ep 01", "magnet:?xt=urn:btih:32c79d82ab620d0fd26af5b768c7f3fb216066ab", 0, StateQueued, 0)
	}()
	wg.Wait()

	sum := dp.StatusSummary()
	perAcc := sum["accounts_runtime"].(map[int64]AccountRuntime)
	if perAcc[1].CooldownUntil <= ts || perAcc[1].DynamicInterval < 1.0 {
		t.Fatalf("expected cooldown and backoff, got %+v", perAcc[1])
	}
	var state string
	var attempts int
	if err := d.SQL.QueryRowContext(ctx, `SELECT state, attempts FROM magnets WHERE id = 1`).Scan(&state, &attempts); err != nil {
		t.Fatal(err)
	}
	if state != StateQueued || attempts != 0 {
		t.Fatalf("rate-limited item should return to queued with attempts=0, got state=%s attempts=%d", state, attempts)
	}
}
