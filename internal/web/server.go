package web

import (
	"context"
	"database/sql"
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"flux123/internal/config"
	"flux123/internal/core"
	"flux123/internal/db"
	"flux123/internal/logs"
	"flux123/internal/pan123"
	"flux123/internal/tg"
	"flux123/internal/util"
)

//go:embed static/*
var staticFS embed.FS

type Server struct {
	db         *db.Database
	cfg        *config.Settings
	tg         *tg.Service
	pan        *pan123.Client
	auth       *pan123.AuthClient
	dispatcher *core.Dispatcher
	dataDir    string
	ring       *logs.RingBuffer
	startedAt  int64

	qrMu     sync.Mutex
	qrUniID  string
	qrBornAt int64
}

func NewServer(d *db.Database, cfg *config.Settings, tgSvc *tg.Service, pan *pan123.Client, auth *pan123.AuthClient, dp *core.Dispatcher, dataDir string, ring *logs.RingBuffer) *Server {
	return &Server{
		db:         d,
		cfg:        cfg,
		tg:         tgSvc,
		pan:        pan,
		auth:       auth,
		dispatcher: dp,
		dataDir:    dataDir,
		ring:       ring,
		startedAt:  util.Now(),
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	sub, _ := fs.Sub(staticFS, "static")
	fileServer := http.FileServer(http.FS(sub))

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"ok": true})
	})

	// 静态与首页
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		data, _ := staticFS.ReadFile("static/index.html")
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(data)
	})
	mux.Handle("GET /static/", http.StripPrefix("/static/", fileServer))

	// 头像
	mux.HandleFunc("GET /api/avatars/{name}", s.handleAvatar)

	// 总览与动态
	mux.HandleFunc("GET /api/state", s.handleState)
	mux.HandleFunc("GET /api/events", s.handleEvents)
	mux.HandleFunc("GET /api/logs", s.handleLogs)

	// Telegram 账号与群组/频道
	mux.HandleFunc("POST /api/tg/config", s.handleTGConfig)
	mux.HandleFunc("POST /api/tg/test", s.handleTGTest)
	mux.HandleFunc("POST /api/tg/send-code", s.handleTGSendCode)
	mux.HandleFunc("POST /api/tg/submit-code", s.handleTGSubmitCode)
	mux.HandleFunc("POST /api/tg/submit-password", s.handleTGSubmitPassword)
	mux.HandleFunc("GET /api/tg/dialogs", s.handleTGDialogs)

	// 频道/群组卡片管理
	mux.HandleFunc("POST /api/sources/add-dialog", s.handleSourceAddDialog)
	mux.HandleFunc("POST /api/sources/join", s.handleSourceJoin)
	mux.HandleFunc("PATCH /api/sources/{id}", s.handleSourcePatch)
	mux.HandleFunc("DELETE /api/sources/{id}", s.handleSourceDelete)
	mux.HandleFunc("POST /api/sources/{id}/scan/start", s.handleSourceScanStart)
	mux.HandleFunc("POST /api/sources/{id}/scan/pause", s.handleSourceScanPause)

	// 123 云盘多账号管理
	mux.HandleFunc("POST /api/pan/qr/start", s.handlePanQRStart)
	mux.HandleFunc("GET /api/pan/qr/poll", s.handlePanQRPoll)
	mux.HandleFunc("POST /api/pan/password", s.handlePanPassword)
	mux.HandleFunc("POST /api/pan/token", s.handlePanToken)
	mux.HandleFunc("POST /api/pan/{id}/test", s.handlePanTest)
	mux.HandleFunc("POST /api/pan/{id}/reset-breaker", s.handlePanResetBreaker)
	mux.HandleFunc("PATCH /api/pan/{id}", s.handlePanPatch)
	mux.HandleFunc("DELETE /api/pan/{id}", s.handlePanDelete)

	// 磁力库与批量操作
	mux.HandleFunc("GET /api/magnets", s.handleMagnetsList)
	mux.HandleFunc("GET /api/facets", s.handleFacets)
	mux.HandleFunc("POST /api/magnets/enqueue", s.handleMagnetsEnqueue)
	mux.HandleFunc("POST /api/magnets/dequeue", s.handleMagnetsDequeue)
	mux.HandleFunc("POST /api/magnets/ignore", s.handleMagnetsIgnore)
	mux.HandleFunc("POST /api/magnets/{id}/pin", s.handleMagnetPin)
	mux.HandleFunc("POST /api/magnets/{id}/cancel", s.handleMagnetCancel)
	mux.HandleFunc("POST /api/magnets/{id}/delete-task", s.handleMagnetDeleteTask)

	// 队列与设置
	mux.HandleFunc("POST /api/queue/pause", s.handleQueuePause)
	mux.HandleFunc("POST /api/queue/resume", s.handleQueueResume)
	mux.HandleFunc("POST /api/dispatcher/tick", s.handleDispatcherTick)
	mux.HandleFunc("GET /api/settings", s.handleSettingsGet)
	mux.HandleFunc("PUT /api/settings", s.handleSettingsPut)

	return noCacheMiddleware(mux)
}

func noCacheMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-cache")
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]any{"detail": msg})
}

func decodeBody(r *http.Request, dst any) error {
	defer r.Body.Close()
	return json.NewDecoder(r.Body).Decode(dst)
}

func (s *Server) handleAvatar(w http.ResponseWriter, r *http.Request) {
	name := filepath.Base(r.PathValue("name"))
	if !strings.HasSuffix(name, ".jpg") || strings.Contains(name, "..") {
		http.NotFound(w, r)
		return
	}
	p := s.tg.AvatarPath(name)
	if _, err := os.Stat(p); err != nil {
		http.NotFound(w, r)
		return
	}
	http.ServeFile(w, r, p)
}

func (s *Server) handleState(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	counts := map[string]int{}
	if rows, err := s.db.SQL.QueryContext(ctx, `SELECT state, COUNT(*) FROM magnets GROUP BY state`); err == nil {
		for rows.Next() {
			var st string
			var n int
			if rows.Scan(&st, &n) == nil {
				counts[st] = n
			}
		}
		rows.Close()
	}

	sources := s.querySources(ctx)
	panAccounts := s.queryPanAccounts(ctx)
	active := s.queryMagnetsSimple(ctx, `SELECT m.id, m.title, m.info_hash, m.state, m.progress, m.downloaded, m.task_size, m.size_bytes, m.speed, m.task_status, m.slow_lane, m.pan_account_id, COALESCE(p.nickname,'') FROM magnets m LEFT JOIN pan_accounts p ON p.id=m.pan_account_id WHERE m.state IN ('submitting','downloading') ORDER BY m.pinned DESC, m.priority, m.submitted_at`)
	upcoming := s.queryUpcoming(ctx, "queued")
	slowWait := s.queryUpcoming(ctx, "slow_wait")
	recent := s.queryRecent(ctx)
	events := s.queryEvents(ctx, 40)

	tgStatus := s.tg.Status()
	dispSummary := s.dispatcher.StatusSummary()

	var alerts []map[string]string
	if !s.tg.Configured() {
		alerts = append(alerts, map[string]string{"level": "error", "text": "还没有配置 Telegram，请到「账号与频道」添加 TG 账号"})
	} else if authed, _ := tgStatus["authorized"].(bool); !authed {
		alerts = append(alerts, map[string]string{"level": "error", "text": "Telegram 账号未登录，请到「账号与频道」完成登录"})
	} else if len(sources) == 0 {
		alerts = append(alerts, map[string]string{"level": "info", "text": "还没有添加监听频道/群组，请到「账号与频道」选择添加"})
	}
	if len(panAccounts) == 0 {
		alerts = append(alerts, map[string]string{"level": "error", "text": "还没有添加 123 云盘账号，请到「账号与频道」扫码或密码登录"})
	}
	if f := counts["failed"]; f > 0 {
		alerts = append(alerts, map[string]string{"level": "warn", "text": fmt.Sprintf("有 %d 条任务失败，请到「失败」页处理", f)})
	}

	writeJSON(w, 200, map[string]any{
		"counts":                 counts,
		"tg":                     tgStatus,
		"sources":                sources,
		"pan_accounts":           panAccounts,
		"dispatcher":             dispSummary,
		"active":                 active,
		"upcoming":               upcoming,
		"slow_wait":              slowWait,
		"recent_done":            recent,
		"events":                 events,
		"alerts":                 alerts,
		"queue_paused":           s.cfg.GetBool("queue_paused"),
		"realtime_auto_download": s.cfg.GetBool("realtime_auto_download"),
		"started_at":             s.startedAt,
	})
}

func (s *Server) querySources(ctx context.Context) []map[string]any {
	rows, err := s.db.SQL.QueryContext(ctx,
		`SELECT id, peer_type, peer_id, username, title, has_avatar, enabled, auto_download, target_pan_id,
		        last_seen_msg_id, baseline_msg_id, activated_at, scan_status, scan_cursor, scan_top, scan_oldest, scan_scanned, scan_found, scan_note
		 FROM sources ORDER BY id ASC`,
	)
	if err != nil {
		return []map[string]any{}
	}
	defer rows.Close()
	out := []map[string]any{}
	for rows.Next() {
		var id, peerID, targetPanID, lastSeen, baseline, activatedAt, scanCursor, scanTop, scanOldest, scanScanned, scanFound int64
		var peerType, username, title, scanStatus, scanNote string
		var hasAvatar, enabled, autoDownload int
		if rows.Scan(&id, &peerType, &peerID, &username, &title, &hasAvatar, &enabled, &autoDownload, &targetPanID,
			&lastSeen, &baseline, &activatedAt, &scanStatus, &scanCursor, &scanTop, &scanOldest, &scanScanned, &scanFound, &scanNote) == nil {
			var progress float64
			if scanStatus == "done" {
				progress = 100
			} else if scanTop > 0 {
				done := scanTop + 1 - scanCursor
				if done < 0 {
					done = 0
				}
				progress = float64(done) / float64(scanTop) * 100
				if progress > 100 {
					progress = 100
				}
			}
			avatarURL := ""
			if hasAvatar == 1 {
				avatarURL = fmt.Sprintf("/api/avatars/tg_peer_%s_%d.jpg", peerType, peerID)
			}
			out = append(out, map[string]any{
				"id":               id,
				"peer_type":        peerType,
				"peer_id":          peerID,
				"username":         username,
				"title":            title,
				"avatar_url":       avatarURL,
				"enabled":          enabled == 1,
				"auto_download":    autoDownload == 1,
				"target_pan_id":    targetPanID,
				"last_seen_msg_id": lastSeen,
				"baseline_msg_id":  baseline,
				"activated_at":     activatedAt,
				"scan_status":      scanStatus,
				"scan_cursor":      scanCursor,
				"scan_top":         scanTop,
				"scan_oldest":      scanOldest,
				"scan_scanned":     scanScanned,
				"scan_found":       scanFound,
				"scan_progress":    progress,
				"scan_note":        scanNote,
			})
		}
	}
	return out
}

func (s *Server) queryPanAccounts(ctx context.Context) []map[string]any {
	rows, err := s.db.SQL.QueryContext(ctx,
		`SELECT id, uid, nickname, avatar, vip, save_password, token_exp, space_total, space_used, free_bytes, max_run, enabled, status, last_error, breaker_until
		 FROM pan_accounts ORDER BY id ASC`,
	)
	if err != nil {
		return []map[string]any{}
	}
	defer rows.Close()
	dispRT, _ := s.dispatcher.StatusSummary()["accounts_runtime"].(map[int64]core.AccountRuntime)
	out := []map[string]any{}
	for rows.Next() {
		var id, uid, tokenExp, spaceTotal, spaceUsed, freeBytes, breakerUntil int64
		var nickname, avatar, status, lastError string
		var vip, savePw, maxRun, enabled int
		if rows.Scan(&id, &uid, &nickname, &avatar, &vip, &savePw, &tokenExp, &spaceTotal, &spaceUsed, &freeBytes, &maxRun, &enabled, &status, &lastError, &breakerUntil) == nil {
			rt := dispRT[id]
			out = append(out, map[string]any{
				"id":              id,
				"uid":             uid,
				"nickname":        nickname,
				"avatar":          avatar,
				"vip":             vip == 1,
				"save_password":   savePw == 1,
				"token_exp":       tokenExp,
				"space_total":     spaceTotal,
				"space_used":      spaceUsed,
				"free_bytes":      freeBytes,
				"max_run":         maxRun,
				"enabled":         enabled == 1,
				"status":          status,
				"last_error":      lastError,
				"breaker_until":   breakerUntil,
				"in_flight":       rt.InFlight,
				"foreign_running": rt.Foreign,
				"cap":             rt.Cap,
				"speed":           rt.Speed,
			})
		}
	}
	return out
}

func (s *Server) queryMagnetsSimple(ctx context.Context, q string) []map[string]any {
	rows, err := s.db.SQL.QueryContext(ctx, q)
	if err != nil {
		return []map[string]any{}
	}
	defer rows.Close()
	out := []map[string]any{}
	for rows.Next() {
		var id, downloaded, taskSize, sizeBytes, speed, panID int64
		var title, infoHash, state, panNick string
		var progress float64
		var taskStatus, slowLane int
		if rows.Scan(&id, &title, &infoHash, &state, &progress, &downloaded, &taskSize, &sizeBytes, &speed, &taskStatus, &slowLane, &panID, &panNick) == nil {
			out = append(out, map[string]any{
				"id": id, "title": title, "info_hash": infoHash, "state": state, "progress": progress,
				"downloaded": downloaded, "task_size": taskSize, "size_bytes": sizeBytes, "speed": speed,
				"task_status": taskStatus, "slow_lane": slowLane == 1, "pan_account_id": panID, "pan_nickname": panNick,
			})
		}
	}
	return out
}

func (s *Server) queryUpcoming(ctx context.Context, state string) []map[string]any {
	rows, err := s.db.SQL.QueryContext(ctx,
		`SELECT m.id, m.title, m.priority, m.pinned, m.retry_at, m.size_bytes, COALESCE(s.title,'')
		 FROM magnets m LEFT JOIN sources s ON s.id = m.source_id
		 WHERE m.state = ?
		 ORDER BY m.pinned DESC, m.priority ASC, COALESCE(NULLIF(m.enqueued_at,0), m.created_at) ASC, m.id ASC LIMIT 20`,
		state,
	)
	if err != nil {
		return []map[string]any{}
	}
	defer rows.Close()
	out := []map[string]any{}
	for rows.Next() {
		var id, retryAt, sizeBytes int64
		var title, srcTitle string
		var prio, pinned int
		if rows.Scan(&id, &title, &prio, &pinned, &retryAt, &sizeBytes, &srcTitle) == nil {
			out = append(out, map[string]any{
				"id": id, "title": title, "priority": prio, "pinned": pinned == 1,
				"retry_at": retryAt, "size_bytes": sizeBytes, "source_title": srcTitle,
			})
		}
	}
	return out
}

func (s *Server) queryRecent(ctx context.Context) []map[string]any {
	rows, err := s.db.SQL.QueryContext(ctx,
		`SELECT id, title, finished_at, bangumi FROM magnets WHERE state = 'done' ORDER BY finished_at DESC LIMIT 8`,
	)
	if err != nil {
		return []map[string]any{}
	}
	defer rows.Close()
	out := []map[string]any{}
	for rows.Next() {
		var id, finishedAt int64
		var title, bangumi string
		if rows.Scan(&id, &title, &finishedAt, &bangumi) == nil {
			out = append(out, map[string]any{"id": id, "title": title, "finished_at": finishedAt, "bangumi": bangumi})
		}
	}
	return out
}

func (s *Server) queryEvents(ctx context.Context, limit int) []map[string]any {
	rows, err := s.db.SQL.QueryContext(ctx, `SELECT id, ts, level, kind, message FROM events ORDER BY id DESC LIMIT ?`, limit)
	if err != nil {
		return []map[string]any{}
	}
	defer rows.Close()
	out := []map[string]any{}
	for rows.Next() {
		var id, ts int64
		var level, kind, message string
		if rows.Scan(&id, &ts, &level, &kind, &message) == nil {
			out = append(out, map[string]any{"id": id, "ts": ts, "level": level, "kind": kind, "message": message})
		}
	}
	return out
}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	limit := 100
	if v, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil && v > 0 && v <= 500 {
		limit = v
	}
	writeJSON(w, 200, s.queryEvents(r.Context(), limit))
}

func (s *Server) handleLogs(w http.ResponseWriter, r *http.Request) {
	level := strings.TrimSpace(r.URL.Query().Get("level"))
	limit := 200
	if v, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil && v > 0 && v <= 500 {
		limit = v
	}
	var events []map[string]any
	if level == "warn" || level == "error" || level == "info" {
		rows, err := s.db.SQL.QueryContext(r.Context(), `SELECT id, ts, level, kind, message FROM events WHERE level = ? ORDER BY id DESC LIMIT ?`, level, limit)
		if err == nil {
			defer rows.Close()
			for rows.Next() {
				var id, ts int64
				var lv, kind, msg string
				if rows.Scan(&id, &ts, &lv, &kind, &msg) == nil {
					events = append(events, map[string]any{"id": id, "ts": ts, "level": lv, "kind": kind, "message": msg})
				}
			}
		}
	} else {
		events = s.queryEvents(r.Context(), limit)
	}
	var runtimeLines []string
	if s.ring != nil {
		runtimeLines = s.ring.Lines()
	}
	writeJSON(w, 200, map[string]any{
		"events":  events,
		"runtime": runtimeLines,
	})
}

// ---------- Telegram ----------
func (s *Server) handleTGConfig(w http.ResponseWriter, r *http.Request) {
	var body struct {
		APIID   int    `json:"tg_api_id"`
		APIHash string `json:"tg_api_hash"`
		Proxy   string `json:"tg_proxy"`
		Phone   string `json:"tg_phone"`
	}
	if err := decodeBody(r, &body); err != nil {
		writeErr(w, 400, "请求体格式错误")
		return
	}
	ctx := r.Context()
	if body.APIID > 0 {
		_ = s.cfg.Set(ctx, "tg_api_id", body.APIID)
	}
	if strings.TrimSpace(body.APIHash) != "" {
		_ = s.cfg.Set(ctx, "tg_api_hash", strings.TrimSpace(body.APIHash))
	}
	_ = s.cfg.Set(ctx, "tg_proxy", strings.TrimSpace(body.Proxy))
	if strings.TrimSpace(body.Phone) != "" {
		_ = s.cfg.Set(ctx, "tg_phone", strings.TrimSpace(body.Phone))
	}
	s.tg.EnsureRunning(context.Background())
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (s *Server) handleTGTest(w http.ResponseWriter, r *http.Request) {
	authed, user, err := s.tg.TestConnection(r.Context())
	if err != nil {
		writeErr(w, 400, err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "authorized": authed, "user": user})
}

func (s *Server) handleTGSendCode(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Phone string `json:"phone"`
	}
	_ = decodeBody(r, &body)
	phone := body.Phone
	if phone == "" {
		phone = s.cfg.GetString("tg_phone")
	}
	res, err := s.tg.SendCode(r.Context(), phone)
	if err != nil {
		writeErr(w, 400, err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"result": res})
}

func (s *Server) handleTGSubmitCode(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Code string `json:"code"`
	}
	if err := decodeBody(r, &body); err != nil {
		writeErr(w, 400, "请求体格式错误")
		return
	}
	res, err := s.tg.SubmitCode(r.Context(), body.Code)
	if err != nil {
		writeErr(w, 400, err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"result": res})
}

func (s *Server) handleTGSubmitPassword(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Password string `json:"password"`
	}
	if err := decodeBody(r, &body); err != nil {
		writeErr(w, 400, "请求体格式错误")
		return
	}
	res, err := s.tg.SubmitPassword(r.Context(), body.Password)
	if err != nil {
		writeErr(w, 400, err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"result": res})
}

func (s *Server) handleTGDialogs(w http.ResponseWriter, r *http.Request) {
	items, err := s.tg.ListDialogs(r.Context())
	if err != nil {
		writeErr(w, 400, err.Error())
		return
	}
	writeJSON(w, 200, items)
}

// ---------- 频道/群组 ----------
func (s *Server) handleSourceAddDialog(w http.ResponseWriter, r *http.Request) {
	var body struct {
		PeerType   string `json:"peer_type"`
		PeerID     int64  `json:"peer_id"`
		AccessHash int64  `json:"access_hash,string"`
		Username   string `json:"username"`
		Title      string `json:"title"`
	}
	if err := decodeBody(r, &body); err != nil || body.PeerID == 0 {
		writeErr(w, 400, "无效的频道参数")
		return
	}
	id, err := s.tg.AddSourceFromDialog(r.Context(), body.PeerType, body.PeerID, body.AccessHash, body.Username, body.Title)
	if err != nil {
		writeErr(w, 400, err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"id": id})
}

func (s *Server) handleSourceJoin(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Input string `json:"input"`
	}
	if err := decodeBody(r, &body); err != nil {
		writeErr(w, 400, "请求体格式错误")
		return
	}
	id, err := s.tg.JoinAndAddSource(r.Context(), body.Input)
	if err != nil {
		writeErr(w, 400, err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"id": id})
}

func (s *Server) handleSourcePatch(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeErr(w, 400, "无效 ID")
		return
	}
	var body struct {
		Enabled      *bool  `json:"enabled"`
		AutoDownload *bool  `json:"auto_download"`
		TargetPanID  *int64 `json:"target_pan_id"`
	}
	if err := decodeBody(r, &body); err != nil {
		writeErr(w, 400, "请求体格式错误")
		return
	}
	ts := util.Now()
	if body.Enabled != nil {
		v := 0
		if *body.Enabled {
			v = 1
		}
		_, _ = s.db.Exec(r.Context(), `UPDATE sources SET enabled = ?, updated_at = ? WHERE id = ?`, v, ts, id)
	}
	if body.AutoDownload != nil {
		v := 0
		if *body.AutoDownload {
			v = 1
		}
		_, _ = s.db.Exec(r.Context(), `UPDATE sources SET auto_download = ?, updated_at = ? WHERE id = ?`, v, ts, id)
	}
	if body.TargetPanID != nil {
		_, _ = s.db.Exec(r.Context(), `UPDATE sources SET target_pan_id = ?, updated_at = ? WHERE id = ?`, *body.TargetPanID, ts, id)
	}
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (s *Server) handleSourceDelete(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeErr(w, 400, "无效 ID")
		return
	}
	_ = s.tg.PauseScan(r.Context(), id)
	_, _ = s.db.Exec(r.Context(), `DELETE FROM sources WHERE id = ?`, id)
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (s *Server) handleSourceScanStart(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeErr(w, 400, "无效 ID")
		return
	}
	if err := s.tg.StartScan(r.Context(), id); err != nil {
		writeErr(w, 400, err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (s *Server) handleSourceScanPause(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeErr(w, 400, "无效 ID")
		return
	}
	_ = s.tg.PauseScan(r.Context(), id)
	writeJSON(w, 200, map[string]any{"ok": true})
}

// ---------- 123 云盘多账号 ----------
func (s *Server) upsertPanAccount(ctx context.Context, token, passport, password string, savePw bool) (int64, error) {
	info, err := s.pan.UserInfo(ctx, token)
	if err != nil {
		return 0, err
	}
	free := info.SpacePermanent - info.SpaceUsed
	if free < 0 {
		free = 0
	}
	exp := util.JwtExp(token)
	ts := util.Now()
	saveInt := 0
	if savePw {
		saveInt = 1
	}
	vipInt := 0
	if info.VIP {
		vipInt = 1
	}
	var existingID int64
	if info.UID > 0 {
		_ = s.db.SQL.QueryRowContext(ctx, `SELECT id FROM pan_accounts WHERE uid = ?`, info.UID).Scan(&existingID)
	}
	if existingID > 0 {
		_, err = s.db.Exec(ctx,
			`UPDATE pan_accounts SET nickname=?, avatar=?, vip=?, passport=?, password=?, save_password=?, token=?, token_exp=?, space_total=?, space_used=?, free_bytes=?, enabled=1, status='idle', last_error='', last_checked_at=?, updated_at=? WHERE id=?`,
			info.Nickname, info.Avatar, vipInt, passport, password, saveInt, token, exp, info.SpacePermanent, info.SpaceUsed, free, ts, ts, existingID,
		)
		return existingID, err
	}
	res, err := s.db.Exec(ctx,
		`INSERT INTO pan_accounts (uid, nickname, avatar, vip, passport, password, save_password, token, token_exp, space_total, space_used, free_bytes, enabled, status, last_checked_at, created_at, updated_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 'idle', ?, ?, ?)`,
		info.UID, info.Nickname, info.Avatar, vipInt, passport, password, saveInt, token, exp, info.SpacePermanent, info.SpaceUsed, free, ts, ts, ts,
	)
	if err != nil {
		return 0, err
	}
	id, _ := res.LastInsertId()
	return id, nil
}

func (s *Server) handlePanQRStart(w http.ResponseWriter, r *http.Request) {
	sess, err := s.auth.QRGenerate(r.Context())
	if err != nil {
		writeErr(w, 400, err.Error())
		return
	}
	s.qrMu.Lock()
	s.qrUniID = sess.UniID
	s.qrBornAt = util.Now()
	s.qrMu.Unlock()
	writeJSON(w, 200, map[string]any{"svg": sess.DataURI})
}

func (s *Server) handlePanQRPoll(w http.ResponseWriter, r *http.Request) {
	s.qrMu.Lock()
	uniID := s.qrUniID
	born := s.qrBornAt
	s.qrMu.Unlock()
	if uniID == "" {
		writeJSON(w, 200, map[string]any{"status": "error", "message": "还没有生成二维码"})
		return
	}
	res, err := s.auth.QRResult(r.Context(), uniID, true)
	if err != nil {
		s.qrMu.Lock()
		s.qrUniID = ""
		s.qrMu.Unlock()
		writeJSON(w, 200, map[string]any{"status": "error", "message": err.Error()})
		return
	}
	if res.Code == 200 && res.Token != "" {
		s.qrMu.Lock()
		s.qrUniID = ""
		s.qrMu.Unlock()
		if _, err := s.upsertPanAccount(r.Context(), res.Token, "", "", false); err != nil {
			writeJSON(w, 200, map[string]any{"status": "error", "message": err.Error()})
			return
		}
		s.db.LogEvent(r.Context(), "info", "pan123", 0, 0, 0, "123 云盘扫码登录成功")
		writeJSON(w, 200, map[string]any{"status": "success", "message": "登录成功"})
		return
	}
	switch res.LoginStatus {
	case 1:
		writeJSON(w, 200, map[string]any{"status": "scanned", "message": "已扫码，请在手机上确认"})
	case 2:
		writeJSON(w, 200, map[string]any{"status": "rejected", "message": "已在手机上拒绝"})
	case 4:
		writeJSON(w, 200, map[string]any{"status": "expired", "message": "二维码已过期"})
	default:
		if util.Now()-born > 180 {
			writeJSON(w, 200, map[string]any{"status": "expired", "message": "二维码已过期"})
			return
		}
		writeJSON(w, 200, map[string]any{"status": "waiting", "message": "等待 123 云盘 App 扫码"})
	}
}

func (s *Server) handlePanPassword(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Account      string `json:"account"`
		Password     string `json:"password"`
		Remember     bool   `json:"remember"`
		SavePassword bool   `json:"save_password"`
	}
	if err := decodeBody(r, &body); err != nil {
		writeErr(w, 400, "请求体格式错误")
		return
	}
	tok, err := s.auth.SignInPassword(r.Context(), body.Account, body.Password, body.Remember)
	if err != nil {
		writeErr(w, 400, err.Error())
		return
	}
	pw := ""
	if body.SavePassword {
		pw = body.Password
	}
	id, err := s.upsertPanAccount(r.Context(), tok, strings.TrimSpace(body.Account), pw, body.SavePassword)
	if err != nil {
		writeErr(w, 400, err.Error())
		return
	}
	s.db.LogEvent(r.Context(), "info", "pan123", 0, id, 0, "123 云盘账号密码登录成功")
	writeJSON(w, 200, map[string]any{"ok": true, "id": id})
}

func (s *Server) handlePanToken(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Token string `json:"token"`
	}
	if err := decodeBody(r, &body); err != nil {
		writeErr(w, 400, "请求体格式错误")
		return
	}
	tok := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(body.Token), "Bearer "))
	if strings.Count(tok, ".") != 2 {
		writeErr(w, 400, "token 格式不对")
		return
	}
	id, err := s.upsertPanAccount(r.Context(), tok, "", "", false)
	if err != nil {
		writeErr(w, 400, err.Error())
		return
	}
	s.db.LogEvent(r.Context(), "info", "pan123", 0, id, 0, "已添加 123 云盘 token")
	writeJSON(w, 200, map[string]any{"ok": true, "id": id})
}

func (s *Server) handlePanTest(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeErr(w, 400, "无效 ID")
		return
	}
	var token string
	if err := s.db.SQL.QueryRowContext(r.Context(), `SELECT token FROM pan_accounts WHERE id = ?`, id).Scan(&token); err != nil {
		writeErr(w, 404, "账号不存在")
		return
	}
	info, err := s.pan.UserInfo(r.Context(), token)
	if err != nil {
		writeErr(w, 400, err.Error())
		return
	}
	free := info.SpacePermanent - info.SpaceUsed
	if free < 0 {
		free = 0
	}
	vipInt := 0
	if info.VIP {
		vipInt = 1
	}
	_, _ = s.db.Exec(r.Context(),
		`UPDATE pan_accounts SET nickname=?, avatar=?, vip=?, space_total=?, space_used=?, free_bytes=?, last_checked_at=?, last_error='', updated_at=? WHERE id=?`,
		info.Nickname, info.Avatar, vipInt, info.SpacePermanent, info.SpaceUsed, free, util.Now(), util.Now(), id,
	)
	writeJSON(w, 200, info)
}

func (s *Server) handlePanResetBreaker(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeErr(w, 400, "无效 ID")
		return
	}
	_, _ = s.db.Exec(r.Context(), `UPDATE pan_accounts SET breaker_until = 0, consecutive_failures = 0, status = 'idle', last_error = '', updated_at = ? WHERE id = ?`, util.Now(), id)
	s.dispatcher.ResetAccountBackoff(id)
	s.db.LogEvent(r.Context(), "info", "pan123", 0, id, 0, "已手动解除熔断")
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (s *Server) handlePanPatch(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeErr(w, 400, "无效 ID")
		return
	}
	var body struct {
		Enabled *bool `json:"enabled"`
	}
	if err := decodeBody(r, &body); err != nil {
		writeErr(w, 400, "请求体格式错误")
		return
	}
	if body.Enabled != nil {
		v := 0
		if *body.Enabled {
			v = 1
		}
		if *body.Enabled {
			_, _ = s.db.Exec(r.Context(), `UPDATE pan_accounts SET enabled = ?, updated_at = ? WHERE id = ?`, v, util.Now(), id)
		} else {
			_, _ = s.db.Exec(r.Context(), `UPDATE pan_accounts SET enabled = 0, status = 'idle', updated_at = ? WHERE id = ?`, util.Now(), id)
		}
	}
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (s *Server) handlePanDelete(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeErr(w, 400, "无效 ID")
		return
	}
	ts := util.Now()
	_, _ = s.db.Exec(r.Context(), `UPDATE sources SET target_pan_id = 0 WHERE target_pan_id = ?`, id)
	_, _ = s.db.Exec(r.Context(),
		`UPDATE magnets SET state = CASE WHEN slow_lane = 1 THEN 'slow_wait' ELSE 'queued' END, pan_account_id = 0, task_id = 0, speed = 0, updated_at = ? WHERE pan_account_id = ? AND state IN ('submitting', 'downloading')`,
		ts, id,
	)
	_, _ = s.db.Exec(r.Context(), `DELETE FROM pan_accounts WHERE id = ?`, id)
	writeJSON(w, 200, map[string]any{"ok": true})
}

// ---------- 磁力库 ----------
func buildMagnetFilter(q map[string]string) (string, []any, error) {
	var conds []string
	var args []any
	if st := q["state"]; st != "" {
		parts := strings.Split(st, ",")
		var ph []string
		for _, p := range parts {
			p = strings.TrimSpace(p)
			if p != "" {
				ph = append(ph, "?")
				args = append(args, p)
			}
		}
		if len(ph) > 0 {
			conds = append(conds, "m.state IN ("+strings.Join(ph, ",")+")")
		}
	}
	if o := q["origin"]; o == "realtime" || o == "scan" {
		conds = append(conds, "m.origin = ?")
		args = append(args, o)
	}
	if sid := q["source_id"]; sid != "" {
		if n, err := strconv.ParseInt(sid, 10, 64); err == nil && n > 0 {
			conds = append(conds, "m.source_id = ?")
			args = append(args, n)
		}
	}
	if b := q["bangumi"]; b != "" {
		conds = append(conds, "m.bangumi = ?")
		args = append(args, b)
	}
	if g := q["subgroup"]; g != "" {
		conds = append(conds, "m.subgroup = ?")
		args = append(args, g)
	}
	if kw := strings.TrimSpace(q["q"]); kw != "" {
		like := "%" + kw + "%"
		conds = append(conds, "(m.title LIKE ? OR m.bangumi LIKE ? OR m.subgroup LIKE ? OR m.info_hash LIKE ?)")
		args = append(args, like, like, like, like)
	}
	if minGB := q["min_gb"]; minGB != "" {
		v, err := strconv.ParseFloat(minGB, 64)
		if err != nil {
			return "", nil, fmt.Errorf("min_gb 必须是数字")
		}
		conds = append(conds, "m.size_bytes >= ?")
		args = append(args, int64(v*1e9))
	}
	if maxGB := q["max_gb"]; maxGB != "" {
		v, err := strconv.ParseFloat(maxGB, 64)
		if err != nil {
			return "", nil, fmt.Errorf("max_gb 必须是数字")
		}
		conds = append(conds, "m.size_bytes <= ?")
		args = append(args, int64(v*1e9))
	}
	if len(conds) == 0 {
		return "", nil, nil
	}
	return " WHERE " + strings.Join(conds, " AND "), args, nil
}

func (s *Server) handleMagnetsList(w http.ResponseWriter, r *http.Request) {
	qMap := map[string]string{}
	for k, vals := range r.URL.Query() {
		if len(vals) > 0 {
			qMap[k] = vals[0]
		}
	}
	where, args, err := buildMagnetFilter(qMap)
	if err != nil {
		writeErr(w, 400, err.Error())
		return
	}
	page := 1
	if p, err := strconv.Atoi(qMap["page"]); err == nil && p > 0 {
		page = p
	}
	pageSize := 50
	if ps, err := strconv.Atoi(qMap["page_size"]); err == nil && ps > 0 && ps <= 200 {
		pageSize = ps
	}
	sorts := map[string]string{
		"msg_desc":  "m.msg_id DESC, m.id DESC",
		"msg_asc":   "m.msg_id ASC, m.id ASC",
		"size_desc": "m.size_bytes DESC",
		"size_asc":  "m.size_bytes ASC",
		"queue":     "m.pinned DESC, m.priority ASC, COALESCE(NULLIF(m.enqueued_at,0), m.created_at) ASC, m.id ASC",
	}
	order := sorts[qMap["sort"]]
	if order == "" {
		order = sorts["msg_desc"]
	}

	var total int
	if err := s.db.SQL.QueryRowContext(r.Context(), "SELECT COUNT(*) FROM magnets m"+where, args...).Scan(&total); err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	qArgs := append(append([]any{}, args...), pageSize, (page-1)*pageSize)
	rows, err := s.db.SQL.QueryContext(r.Context(),
		`SELECT m.id, m.info_hash, m.source_id, COALESCE(s.title,''), m.msg_id, m.title, m.bangumi, m.subgroup,
		        m.size_bytes, m.mikan_url, m.origin, m.state, m.priority, m.pinned, m.progress, m.speed,
		        m.attempts, m.fail_reason, m.last_error, m.task_id
		 FROM magnets m LEFT JOIN sources s ON s.id = m.source_id`+where+" ORDER BY "+order+" LIMIT ? OFFSET ?",
		qArgs...,
	)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	defer rows.Close()
	items := []map[string]any{}
	for rows.Next() {
		var id, srcID, msgID, sizeBytes, speed, taskID int64
		var infoHash, srcTitle, title, bangumi, subgroup, mikanURL, origin, state, failReason, lastError string
		var prio, pinned, attempts int
		var progress float64
		if rows.Scan(&id, &infoHash, &srcID, &srcTitle, &msgID, &title, &bangumi, &subgroup, &sizeBytes, &mikanURL,
			&origin, &state, &prio, &pinned, &progress, &speed, &attempts, &failReason, &lastError, &taskID) == nil {
			items = append(items, map[string]any{
				"id": id, "info_hash": infoHash, "source_id": srcID, "source_title": srcTitle,
				"msg_id": msgID, "title": title, "bangumi": bangumi, "subgroup": subgroup,
				"size_bytes": sizeBytes, "mikan_url": mikanURL, "origin": origin, "state": state,
				"priority": prio, "pinned": pinned == 1, "progress": progress, "speed": speed,
				"attempts": attempts, "fail_reason": failReason, "last_error": lastError, "task_id": taskID,
			})
		}
	}
	writeJSON(w, 200, map[string]any{"total": total, "page": page, "page_size": pageSize, "items": items})
}

func (s *Server) handleFacets(w http.ResponseWriter, r *http.Request) {
	field := r.URL.Query().Get("field")
	if field != "bangumi" && field != "subgroup" {
		writeErr(w, 400, "field 只能是 bangumi 或 subgroup")
		return
	}
	rows, err := s.db.SQL.QueryContext(r.Context(),
		fmt.Sprintf(`SELECT %s AS v, COUNT(*) AS n FROM magnets WHERE %s != '' GROUP BY %s ORDER BY n DESC LIMIT 40`, field, field, field),
	)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	defer rows.Close()
	out := []map[string]any{}
	for rows.Next() {
		var v string
		var n int
		if rows.Scan(&v, &n) == nil {
			out = append(out, map[string]any{"value": v, "n": n})
		}
	}
	writeJSON(w, 200, out)
}

type scopeReq struct {
	All    bool              `json:"all"`
	IDs    []int64           `json:"ids"`
	Filter map[string]string `json:"filter"`
}

func (s *Server) resolveScope(body scopeReq) (string, []any, error) {
	if body.All || len(body.Filter) > 0 {
		where, args, err := buildMagnetFilter(body.Filter)
		if err != nil {
			return "", nil, err
		}
		if where == "" {
			where = " WHERE 1=1"
		}
		// 统一去掉别名 m. 以便 UPDATE magnets 使用
		where = strings.ReplaceAll(where, "m.", "")
		return where, args, nil
	}
	if len(body.IDs) == 0 {
		return "", nil, fmt.Errorf("没有选择任何条目")
	}
	ph := make([]string, len(body.IDs))
	args := make([]any, len(body.IDs))
	for i, id := range body.IDs {
		ph[i] = "?"
		args[i] = id
	}
	return " WHERE id IN (" + strings.Join(ph, ",") + ")", args, nil
}

func (s *Server) handleMagnetsEnqueue(w http.ResponseWriter, r *http.Request) {
	var body scopeReq
	if err := decodeBody(r, &body); err != nil {
		writeErr(w, 400, "请求体格式错误")
		return
	}
	where, args, err := s.resolveScope(body)
	if err != nil {
		writeErr(w, 400, err.Error())
		return
	}
	allowed := `'new','failed','cancelled','removed'`
	if !body.All && len(body.Filter) == 0 {
		allowed += `,'ignored','slow_wait'`
	}
	ts := util.Now()
	allArgs := append([]any{ts, ts}, args...)
	res, err := s.db.Exec(r.Context(),
		fmt.Sprintf(`UPDATE magnets SET state='queued', slow_lane=0, enqueued_at=?, retry_at=0, attempts=0, fail_reason='', last_error='', task_id=0, updated_at=?%s AND state IN (%s)`, where, allowed),
		allArgs...,
	)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		s.db.LogEvent(r.Context(), "info", "ui", 0, 0, 0, fmt.Sprintf("加入队列 %d 条", n))
	}
	writeJSON(w, 200, map[string]any{"updated": n})
}

func (s *Server) handleMagnetsDequeue(w http.ResponseWriter, r *http.Request) {
	var body scopeReq
	if err := decodeBody(r, &body); err != nil {
		writeErr(w, 400, "请求体格式错误")
		return
	}
	where, args, err := s.resolveScope(body)
	if err != nil {
		writeErr(w, 400, err.Error())
		return
	}
	res, _ := s.db.Exec(r.Context(), fmt.Sprintf(`UPDATE magnets SET state='new', retry_at=0, updated_at=?%s AND state='queued'`, where), append([]any{util.Now()}, args...)...)
	n, _ := res.RowsAffected()
	writeJSON(w, 200, map[string]any{"updated": n})
}

func (s *Server) handleMagnetsIgnore(w http.ResponseWriter, r *http.Request) {
	var body scopeReq
	if err := decodeBody(r, &body); err != nil {
		writeErr(w, 400, "请求体格式错误")
		return
	}
	where, args, err := s.resolveScope(body)
	if err != nil {
		writeErr(w, 400, err.Error())
		return
	}
	res, _ := s.db.Exec(r.Context(), fmt.Sprintf(`UPDATE magnets SET state='ignored', updated_at=?%s AND state IN ('new','queued','slow_wait','failed','cancelled','removed')`, where), append([]any{util.Now()}, args...)...)
	n, _ := res.RowsAffected()
	writeJSON(w, 200, map[string]any{"updated": n})
}

func (s *Server) handleMagnetPin(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeErr(w, 400, "无效 ID")
		return
	}
	var body struct {
		Pinned bool `json:"pinned"`
	}
	_ = decodeBody(r, &body)
	v := 0
	if body.Pinned {
		v = 1
	}
	res, _ := s.db.Exec(r.Context(), `UPDATE magnets SET pinned = ?, updated_at = ? WHERE id = ? AND state IN ('new','queued','slow_wait')`, v, util.Now(), id)
	if n, _ := res.RowsAffected(); n == 0 {
		writeErr(w, 400, "只有未入队或排队中的条目可以置顶")
		return
	}
	writeJSON(w, 200, map[string]any{"pinned": body.Pinned})
}

func (s *Server) handleMagnetCancel(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeErr(w, 400, "无效 ID")
		return
	}
	var state string
	var taskID, panID int64
	if err := s.db.SQL.QueryRowContext(r.Context(), `SELECT state, task_id, pan_account_id FROM magnets WHERE id = ?`, id).Scan(&state, &taskID, &panID); err != nil {
		writeErr(w, 404, "没有这条记录")
		return
	}
	if state == core.StateDownloading && taskID > 0 && panID > 0 {
		var tok string
		if s.db.SQL.QueryRowContext(r.Context(), `SELECT token FROM pan_accounts WHERE id = ?`, panID).Scan(&tok) == nil && tok != "" {
			if err := s.pan.TaskAbort(r.Context(), tok, []int64{taskID}, true); err != nil {
				writeErr(w, 400, err.Error())
				return
			}
		}
	}
	_, _ = s.db.Exec(r.Context(), `UPDATE magnets SET state='cancelled', speed=0, updated_at=? WHERE id=? AND state!='done'`, util.Now(), id)
	s.db.LogEvent(r.Context(), "info", "magnet", 0, panID, id, "已取消")
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (s *Server) handleMagnetDeleteTask(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeErr(w, 400, "无效 ID")
		return
	}
	var taskID, panID int64
	if err := s.db.SQL.QueryRowContext(r.Context(), `SELECT task_id, pan_account_id FROM magnets WHERE id = ?`, id).Scan(&taskID, &panID); err != nil {
		writeErr(w, 404, "没有这条记录")
		return
	}
	if taskID == 0 || panID == 0 {
		writeErr(w, 400, "没有关联的 123 任务")
		return
	}
	var tok string
	if err := s.db.SQL.QueryRowContext(r.Context(), `SELECT token FROM pan_accounts WHERE id = ?`, panID).Scan(&tok); err != nil || tok == "" {
		writeErr(w, 400, "关联的 123 账号未登录")
		return
	}
	if err := s.pan.TaskDelete(r.Context(), tok, []int64{taskID}); err != nil {
		writeErr(w, 400, err.Error())
		return
	}
	_, _ = s.db.Exec(r.Context(), `UPDATE magnets SET task_id=0, updated_at=? WHERE id=?`, util.Now(), id)
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (s *Server) handleQueuePause(w http.ResponseWriter, r *http.Request) {
	_ = s.cfg.Set(r.Context(), "queue_paused", true)
	s.db.LogEvent(r.Context(), "info", "ui", 0, 0, 0, "队列已暂停")
	writeJSON(w, 200, map[string]any{"paused": true})
}

func (s *Server) handleQueueResume(w http.ResponseWriter, r *http.Request) {
	_ = s.cfg.Set(r.Context(), "queue_paused", false)
	s.db.LogEvent(r.Context(), "info", "ui", 0, 0, 0, "队列已恢复")
	writeJSON(w, 200, map[string]any{"paused": false})
}

func (s *Server) handleDispatcherTick(w http.ResponseWriter, r *http.Request) {
	s.dispatcher.Tick(r.Context(), false)
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (s *Server) handleSettingsGet(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, s.cfg.Public())
}

func (s *Server) handleSettingsPut(w http.ResponseWriter, r *http.Request) {
	var body map[string]any
	if err := decodeBody(r, &body); err != nil {
		writeErr(w, 400, "请求体格式错误")
		return
	}
	for k, v := range body {
		if config.SecretKeys[k] && (v == nil || v == "") {
			continue
		}
		_ = s.cfg.Set(r.Context(), k, v)
	}
	s.dispatcher.ResetAllBackoff()
	writeJSON(w, 200, s.cfg.Public())
}

var _ = sql.ErrNoRows
