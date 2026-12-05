package core

import (
	"context"
	"fmt"
	"regexp"
	"sync"
	"time"

	"flux123/internal/config"
	"flux123/internal/db"
	"flux123/internal/pan123"
	"flux123/internal/util"
)

const (
	TickActiveSec    = 5
	TickIdleSec      = 20
	IdleRefreshSec   = 120
	SpaceRefreshSec  = 600
	ConfigRefreshSec = 3600
	HousekeepSec     = 3600
	VerifyGraceSec   = 120
	VerifyPagesTick  = 3
	CompletedPage    = 50
	RecentPage       = 50
	SubmitRecoverAge = 600
	EventsKeep       = 5000
	ReloginEverySec  = 600
)

var permanentReasonRe = regexp.MustCompile(`违规|风控|版权|侵权|禁止|不允许|屏蔽|非法|涉黄|违法|封禁|资源不存在|链接失效`)

func retryDelay(attempts int) int64 {
	if attempts < 1 {
		attempts = 1
	}
	d := int64(300) << uint(attempts-1)
	if d > 3600 {
		return 3600
	}
	return d
}

type AccountRuntime struct {
	ID              int64                     `json:"id"`
	InFlight        int                       `json:"in_flight"`
	Foreign         int                       `json:"foreign_running"`
	Cap             int                       `json:"cap"`
	Speed           int64                     `json:"speed"`
	RunningSize     int64                     `json:"running_total_size"`
	RunningDone     int64                     `json:"running_download_size"`
	LastTick        int64                     `json:"last_tick"`
	LastSubmitAt    int64                     `json:"last_submit_at"`
	LastSubmitMs    int64                     `json:"-"`
	DynamicInterval float64                   `json:"dynamic_interval"`
	CooldownUntil   int64                     `json:"cooldown_until"`
	ConsecOK        int                       `json:"-"`
	LastViewAt      int64                     `json:"-"`
	LastConfigAt    int64                     `json:"-"`
	LastRelogin     int64                     `json:"-"`
	LastErrEvent    string                    `json:"-"`
	Submitting      bool                      `json:"-"`
	RunningMap      map[int64]pan123.TaskItem `json:"-"`
	FailedMap       map[int64]pan123.TaskItem `json:"-"`
}

type Dispatcher struct {
	db   *db.Database
	cfg  *config.Settings
	pan  *pan123.Client
	auth *pan123.AuthClient

	mu        sync.Mutex
	tickMu    sync.Mutex
	cancel    context.CancelFunc
	accounts  map[int64]*AccountRuntime
	lastHK    int64
	lastTick  int64
	submitted int64
}

func NewDispatcher(d *db.Database, cfg *config.Settings, pan *pan123.Client, auth *pan123.AuthClient) *Dispatcher {
	return &Dispatcher{
		db:       d,
		cfg:      cfg,
		pan:      pan,
		auth:     auth,
		accounts: make(map[int64]*AccountRuntime),
	}
}

func (dp *Dispatcher) Start(parent context.Context) {
	dp.mu.Lock()
	if dp.cancel != nil {
		dp.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(parent)
	dp.cancel = cancel
	dp.mu.Unlock()
	go dp.run(ctx)
}

func (dp *Dispatcher) Stop() {
	dp.mu.Lock()
	if dp.cancel != nil {
		dp.cancel()
		dp.cancel = nil
	}
	dp.mu.Unlock()
}

func (dp *Dispatcher) run(ctx context.Context) {
	startup := true
	for ctx.Err() == nil {
		dp.Tick(ctx, startup)
		startup = false

		sleepSec := TickIdleSec
		if dp.hasActiveOrDue(ctx) {
			p := dp.cfg.GetInt("active_poll_sec")
			if p < 1 {
				p = 1
			} else if p > 30 {
				p = 30
			}
			sleepSec = p
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Duration(sleepSec) * time.Second):
		}
	}
}

func (dp *Dispatcher) hasActiveOrDue(ctx context.Context) bool {
	var n int
	_ = dp.db.SQL.QueryRowContext(ctx, `SELECT COUNT(*) FROM magnets WHERE state IN ('submitting', 'downloading')`).Scan(&n)
	if n > 0 {
		return true
	}
	if dp.cfg.GetBool("queue_paused") {
		return false
	}
	var q int
	_ = dp.db.SQL.QueryRowContext(ctx, `SELECT COUNT(*) FROM magnets WHERE state IN ('queued', 'slow_wait') AND (retry_at = 0 OR retry_at <= ?)`, util.Now()).Scan(&q)
	return q > 0
}

type panAcc struct {
	id           int64
	uid          int64
	nickname     string
	passport     string
	password     string
	savePassword bool
	token        string
	tokenExp     int64
	spaceTotal   int64
	spaceUsed    int64
	freeBytes    int64
	maxRun       int
	breakerUntil int64
	consecFail   int
	lastChecked  int64
}

func (dp *Dispatcher) loadAccounts(ctx context.Context) ([]panAcc, error) {
	rows, err := dp.db.SQL.QueryContext(ctx,
		`SELECT id, uid, nickname, passport, password, save_password, token, token_exp,
		        space_total, space_used, free_bytes, max_run, breaker_until, consecutive_failures, last_checked_at
		 FROM pan_accounts WHERE enabled = 1 ORDER BY id ASC`,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var list []panAcc
	for rows.Next() {
		var a panAcc
		var savePw int
		if err := rows.Scan(&a.id, &a.uid, &a.nickname, &a.passport, &a.password, &savePw, &a.token, &a.tokenExp,
			&a.spaceTotal, &a.spaceUsed, &a.freeBytes, &a.maxRun, &a.breakerUntil, &a.consecFail, &a.lastChecked); err == nil {
			a.savePassword = savePw == 1
			if a.maxRun <= 0 {
				a.maxRun = 10
			}
			list = append(list, a)
		}
	}
	return list, nil
}

func (dp *Dispatcher) getRT(id int64) *AccountRuntime {
	dp.mu.Lock()
	defer dp.mu.Unlock()
	rt, ok := dp.accounts[id]
	if !ok {
		rt = &AccountRuntime{
			ID:         id,
			Cap:        10,
			RunningMap: make(map[int64]pan123.TaskItem),
			FailedMap:  make(map[int64]pan123.TaskItem),
		}
		dp.accounts[id] = rt
	}
	return rt
}

func (dp *Dispatcher) StatusSummary() map[string]any {
	dp.mu.Lock()
	defer dp.mu.Unlock()
	var totalSpeed, totalSize, totalDone int64
	var totalInFlight, totalCap, totalForeign int
	perAcc := make(map[int64]AccountRuntime, len(dp.accounts))
	for id, rt := range dp.accounts {
		totalSpeed += rt.Speed
		totalSize += rt.RunningSize
		totalDone += rt.RunningDone
		totalInFlight += rt.InFlight
		totalCap += rt.Cap
		totalForeign += rt.Foreign
		perAcc[id] = *rt
	}
	return map[string]any{
		"last_tick":        dp.lastTick,
		"in_flight":        totalInFlight,
		"cap":              totalCap,
		"foreign_running":  totalForeign,
		"submitted_total":  dp.submitted,
		"batch_size":       dp.cfg.GetInt("submit_batch_size"),
		"submit_interval":  dp.cfg.GetFloat("submit_interval_sec"),
		"active_poll_sec":  dp.cfg.GetInt("active_poll_sec"),
		"fast_probe_sec":   dp.cfg.GetInt("fast_probe_sec"),
		"accounts_runtime": perAcc,
		"overall": map[string]any{
			"speed":               totalSpeed,
			"runningTotalSize":    totalSize,
			"runningDownloadSize": totalDone,
		},
	}
}

func (dp *Dispatcher) Tick(ctx context.Context, startup bool) {
	dp.tickMu.Lock()
	defer dp.tickMu.Unlock()

	ts := util.Now()
	dp.mu.Lock()
	dp.lastTick = ts
	dp.mu.Unlock()

	accounts, err := dp.loadAccounts(ctx)
	if err != nil {
		return
	}

	var wg sync.WaitGroup
	for _, acc := range accounts {
		acc := acc
		wg.Add(1)
		go func() {
			defer wg.Done()
			dp.tickAccount(ctx, acc, ts, startup)
		}()
	}
	wg.Wait()

	dp.housekeeping(ctx, ts)
}

func (dp *Dispatcher) tickAccount(ctx context.Context, acc panAcc, ts int64, startup bool) {
	rt := dp.getRT(acc.id)
	rt.LastTick = ts

	if acc.token == "" || (acc.tokenExp > 0 && acc.tokenExp < ts) {
		if !dp.reloginIfPossible(ctx, &acc, rt, ts) {
			_, _ = dp.db.Exec(ctx, `UPDATE pan_accounts SET status = 'unauthorized', updated_at = ? WHERE id = ?`, ts, acc.id)
			return
		}
	}

	if ts-acc.lastChecked >= SpaceRefreshSec || acc.spaceTotal == 0 {
		info, err := dp.pan.UserInfo(ctx, acc.token)
		if err != nil {
			if pan123.IsKind(err, pan123.ErrUnauthorized) {
				if !dp.reloginIfPossible(ctx, &acc, rt, ts) {
					_, _ = dp.db.Exec(ctx, `UPDATE pan_accounts SET status = 'unauthorized', last_error = ?, updated_at = ? WHERE id = ?`, err.Error(), ts, acc.id)
					return
				}
			} else {
				_, _ = dp.db.Exec(ctx, `UPDATE pan_accounts SET last_error = ?, last_checked_at = ?, updated_at = ? WHERE id = ?`, err.Error(), ts, ts, acc.id)
			}
		} else {
			free := info.SpacePermanent - info.SpaceUsed
			if free < 0 {
				free = 0
			}
			acc.spaceTotal = info.SpacePermanent
			acc.spaceUsed = info.SpaceUsed
			acc.freeBytes = free
			acc.lastChecked = ts
			_, _ = dp.db.Exec(ctx,
				`UPDATE pan_accounts SET uid = ?, nickname = ?, avatar = ?, vip = ?, space_total = ?, space_used = ?, free_bytes = ?, last_checked_at = ?, last_error = '', updated_at = ? WHERE id = ?`,
				info.UID, info.Nickname, info.Avatar, boolToInt(info.VIP), info.SpacePermanent, info.SpaceUsed, free, ts, ts, acc.id,
			)
		}
	}

	if ts-rt.LastConfigAt >= ConfigRefreshSec {
		rt.LastConfigAt = ts
		if maxRun, err := dp.pan.OfflineConfig(ctx, acc.token); err == nil {
			acc.maxRun = maxRun
			_, _ = dp.db.Exec(ctx, `UPDATE pan_accounts SET max_run = ?, updated_at = ? WHERE id = ?`, maxRun, ts, acc.id)
		}
	}

	// 计算本账号正在跑的任务
	activeRows := dp.loadActiveForAccount(ctx, acc.id)
	rt.InFlight = len(activeRows)
	capVal := dp.cfg.GetInt("max_in_flight")
	if acc.maxRun < capVal {
		capVal = acc.maxRun
	}
	if capVal < 1 {
		capVal = 1
	}
	rt.Cap = capVal

	blocked := dp.blockedReason(&acc, ts)
	hasDue := blocked == "" && dp.hasDueForAccount(ctx, acc.id, ts)

	if len(activeRows) == 0 && !hasDue && ts-rt.LastViewAt < IdleRefreshSec {
		st := blocked
		if st == "" {
			st = "idle"
		}
		_, _ = dp.db.Exec(ctx, `UPDATE pan_accounts SET status = ?, updated_at = ? WHERE id = ?`, st, ts, acc.id)
		return
	}

	if err := dp.refreshView(ctx, &acc, rt, ts); err != nil {
		if pan123.IsKind(err, pan123.ErrUnauthorized) {
			if !dp.reloginIfPossible(ctx, &acc, rt, ts) {
				_, _ = dp.db.Exec(ctx, `UPDATE pan_accounts SET status = 'unauthorized', last_error = ?, updated_at = ? WHERE id = ?`, err.Error(), ts, acc.id)
				return
			}
			_ = dp.refreshView(ctx, &acc, rt, ts)
		} else {
			_, _ = dp.db.Exec(ctx, `UPDATE pan_accounts SET status = 'error', last_error = ?, updated_at = ? WHERE id = ?`, err.Error(), ts, acc.id)
			return
		}
	}

	oursRunning := 0
	for _, r := range activeRows {
		if _, ok := rt.RunningMap[r.taskID]; ok {
			oursRunning++
		}
	}
	rt.Foreign = len(rt.RunningMap) - oursRunning
	if rt.Foreign < 0 {
		rt.Foreign = 0
	}

	dp.reconcileAccount(ctx, &acc, rt, activeRows, ts)
	recoverAge := int64(SubmitRecoverAge)
	if startup {
		recoverAge = 0
	}
	dp.recoverSubmitting(ctx, &acc, rt, ts, recoverAge)

	if blocked != "" {
		_, _ = dp.db.Exec(ctx, `UPDATE pan_accounts SET status = ?, updated_at = ? WHERE id = ?`, blocked, ts, acc.id)
		return
	}

	// 异步启动独立的「提交补位」协程，不阻塞下一轮 refreshView + reconcileAccount 对账！
	dp.mu.Lock()
	alreadySubmitting := rt.Submitting
	if !alreadySubmitting {
		rt.Submitting = true
	}
	dp.mu.Unlock()
	if !alreadySubmitting {
		go func(a panAcc, r *AccountRuntime) {
			defer func() {
				dp.mu.Lock()
				r.Submitting = false
				dp.mu.Unlock()
			}()
			dp.dispatchForAccount(ctx, &a, r)
		}(acc, rt)
	}
}

func (dp *Dispatcher) reloginIfPossible(ctx context.Context, acc *panAcc, rt *AccountRuntime, ts int64) bool {
	if !acc.savePassword || acc.passport == "" || acc.password == "" || ts-rt.LastRelogin < ReloginEverySec {
		return false
	}
	rt.LastRelogin = ts
	tok, err := dp.auth.SignInPassword(ctx, acc.passport, acc.password, true)
	if err != nil {
		dp.db.LogEvent(ctx, "warn", "pan123", 0, acc.id, 0, fmt.Sprintf("123 账号 %s 自动重登失败：%v", acc.nickname, err))
		return false
	}
	exp := util.JwtExp(tok)
	acc.token = tok
	acc.tokenExp = exp
	_, _ = dp.db.Exec(ctx, `UPDATE pan_accounts SET token = ?, token_exp = ?, status = 'idle', last_error = '', updated_at = ? WHERE id = ?`, tok, exp, ts, acc.id)
	dp.db.LogEvent(ctx, "info", "pan123", 0, acc.id, 0, fmt.Sprintf("123 账号 %s 已自动重新登录", acc.nickname))
	return true
}

func (dp *Dispatcher) blockedReason(acc *panAcc, ts int64) string {
	if dp.cfg.GetBool("queue_paused") {
		return "paused"
	}
	if acc.breakerUntil > ts {
		return "breaker"
	}
	minFreeGB := int64(dp.cfg.GetInt("min_free_gb"))
	if acc.spaceTotal > 0 && acc.freeBytes < minFreeGB*1e9 {
		return "space_low"
	}
	return ""
}

func (dp *Dispatcher) hasDueForAccount(ctx context.Context, panID int64, ts int64) bool {
	var x int
	err := dp.db.SQL.QueryRowContext(ctx,
		`SELECT 1 FROM magnets m
		 LEFT JOIN sources s ON s.id = m.source_id
		 WHERE m.state IN ('queued', 'slow_wait') AND (m.retry_at = 0 OR m.retry_at <= ?)
		   AND (COALESCE(s.target_pan_id, 0) = 0 OR s.target_pan_id = ?)
		 LIMIT 1`, ts, panID,
	).Scan(&x)
	return err == nil
}

type activeMagnet struct {
	id             int64
	state          string
	title          string
	magnet         string
	taskID         int64
	downloaded     int64
	attempts       int
	slowLane       int
	submittedAt    int64
	lastProgressAt int64
	verifySince    int64
	nextVerifyPage int
	updatedAt      int64
}

func (dp *Dispatcher) loadActiveForAccount(ctx context.Context, panID int64) []activeMagnet {
	rows, err := dp.db.SQL.QueryContext(ctx,
		`SELECT id, state, title, magnet, task_id, downloaded, attempts, slow_lane, submitted_at, last_progress_at, verify_since, next_verify_page, updated_at
		 FROM magnets WHERE state IN ('submitting', 'downloading') AND pan_account_id = ?`, panID,
	)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []activeMagnet
	for rows.Next() {
		var m activeMagnet
		if rows.Scan(&m.id, &m.state, &m.title, &m.magnet, &m.taskID, &m.downloaded, &m.attempts,
			&m.slowLane, &m.submittedAt, &m.lastProgressAt, &m.verifySince, &m.nextVerifyPage, &m.updatedAt) == nil {
			out = append(out, m)
		}
	}
	return out
}

func (dp *Dispatcher) refreshView(ctx context.Context, acc *panAcc, rt *AccountRuntime, ts int64) error {
	resp, err := dp.pan.TaskList(ctx, acc.token, pan123.StatusActive, 1, 50)
	if err != nil {
		return err
	}
	running := make(map[int64]pan123.TaskItem)
	failed := make(map[int64]pan123.TaskItem)
	var totalSize, totalDone int64
	for _, t := range resp.List {
		if t.TaskID == 0 {
			continue
		}
		if t.Status == pan123.TaskError {
			failed[t.TaskID] = t
		} else {
			running[t.TaskID] = t
			totalSize += t.Size
			totalDone += t.Downloaded
		}
	}
	rt.RunningMap = running
	rt.FailedMap = failed
	rt.Speed = resp.Speed
	rt.RunningSize = totalSize
	rt.RunningDone = totalDone
	rt.LastViewAt = ts
	return nil
}

func (dp *Dispatcher) reconcileAccount(ctx context.Context, acc *panAcc, rt *AccountRuntime, activeRows []activeMagnet, ts int64) {
	var missing []activeMagnet
	var evict []activeMagnet
	probeEnabled := dp.cfg.GetBool("fast_probe_enabled")
	probeSec := int64(dp.cfg.GetInt("fast_probe_sec"))

	for _, m := range activeRows {
		if m.state == StateSubmitting || m.taskID == 0 {
			continue
		}
		if t, ok := rt.RunningMap[m.taskID]; ok {
			if m.verifySince > 0 {
				_, _ = dp.db.Exec(ctx, `UPDATE magnets SET verify_since = 0, next_verify_page = 1, updated_at = ? WHERE id = ?`, ts, m.id)
			}
			if probeEnabled && m.slowLane == 0 && m.submittedAt > 0 && probeSec > 0 && ts-m.submittedAt >= probeSec && t.Progress < 80 {
				evict = append(evict, m)
				continue
			}
			dp.applyTask(ctx, acc, m, t, ts)
			continue
		}
		if t, ok := rt.FailedMap[m.taskID]; ok {
			dp.applyTask(ctx, acc, m, t, ts)
			continue
		}
		missing = append(missing, m)
	}
	if len(evict) > 0 {
		taskIDs := make([]int64, 0, len(evict))
		for _, m := range evict {
			taskIDs = append(taskIDs, m.taskID)
		}
		_ = dp.pan.TaskAbort(ctx, acc.token, taskIDs, true)
		_ = dp.pan.TaskDelete(ctx, acc.token, taskIDs)
		for _, m := range evict {
			_, _ = dp.db.Exec(ctx,
				`UPDATE magnets SET state = ?, slow_lane = 1, task_id = 0, task_status = 0, progress = 0, downloaded = 0, speed = 0, last_progress_at = 0, verify_since = 0, next_verify_page = 1, updated_at = ? WHERE id = ?`,
				StateSlowWait, ts, m.id,
			)
		}
		dp.db.LogEvent(ctx, "info", "magnet", 0, acc.id, 0, fmt.Sprintf("[%s] 批量移出 %d 条超过 %d 秒未秒存的任务到低速等待区", acc.nickname, len(evict), probeSec))
	}
	if len(missing) == 0 {
		return
	}

	var recentMap map[int64]pan123.TaskItem
	var still []activeMagnet
	for _, m := range missing {
		if m.verifySince == 0 {
			if recentMap == nil {
				recentMap = make(map[int64]pan123.TaskItem)
				if resp, err := dp.pan.TaskList(ctx, acc.token, pan123.StatusAll, 1, RecentPage); err == nil {
					for _, t := range resp.List {
						recentMap[t.TaskID] = t
					}
				}
			}
			if t, ok := recentMap[m.taskID]; ok {
				dp.applyTask(ctx, acc, m, t, ts)
				continue
			}
		}
		still = append(still, m)
	}

	for _, m := range still {
		since := m.verifySince
		page := m.nextVerifyPage
		if since == 0 {
			since = ts
			page = 1
			_, _ = dp.db.Exec(ctx, `UPDATE magnets SET verify_since = ?, next_verify_page = 1, updated_at = ? WHERE id = ?`, ts, ts, m.id)
		}
		if page > 0 {
			var found *pan123.TaskItem
			lastCount := 0
			for i := 0; i < VerifyPagesTick; i++ {
				resp, err := dp.pan.TaskList(ctx, acc.token, pan123.StatusDone, page, CompletedPage)
				if err != nil {
					break
				}
				lastCount = len(resp.List)
				for j := range resp.List {
					if resp.List[j].TaskID == m.taskID {
						found = &resp.List[j]
						break
					}
				}
				if found != nil || lastCount < CompletedPage {
					break
				}
				page++
			}
			if found != nil {
				dp.applyTask(ctx, acc, m, *found, ts)
				continue
			}
			if lastCount < CompletedPage {
				page = 0
			}
			_, _ = dp.db.Exec(ctx, `UPDATE magnets SET next_verify_page = ?, updated_at = ? WHERE id = ?`, page, ts, m.id)
		}
		if page > 0 || ts-since < VerifyGraceSec {
			continue
		}
		resp, err := dp.pan.TaskList(ctx, acc.token, pan123.StatusDone, 1, CompletedPage)
		if err == nil {
			var hit *pan123.TaskItem
			for j := range resp.List {
				if resp.List[j].TaskID == m.taskID {
					hit = &resp.List[j]
					break
				}
			}
			if hit != nil {
				dp.applyTask(ctx, acc, m, *hit, ts)
				continue
			}
		}
		_, _ = dp.db.Exec(ctx,
			`UPDATE magnets SET state = ?, speed = 0, finished_at = ?, updated_at = ? WHERE id = ?`,
			StateRemoved, ts, ts, m.id,
		)
		dp.db.LogEvent(ctx, "warn", "magnet", 0, acc.id, m.id, "任务在 123 里找不到了（可能已被手动删除）")
	}
}

func (dp *Dispatcher) applyTask(ctx context.Context, acc *panAcc, m activeMagnet, t pan123.TaskItem, ts int64) {
	switch t.Status {
	case pan123.TaskSuccess:
		dl := t.Downloaded
		if dl == 0 {
			dl = t.Size
		}
		_, _ = dp.db.Exec(ctx,
			`UPDATE magnets SET state = ?, downloaded = ?, progress = 100, speed = 0, task_status = ?, task_size = ?, fail_reason = '', finished_at = ?, updated_at = ? WHERE id = ?`,
			StateDone, dl, pan123.TaskSuccess, t.Size, ts, ts, m.id,
		)
		dp.db.LogEvent(ctx, "info", "magnet", 0, acc.id, m.id, "下载完成："+util.TruncateRunes(m.title, 60))
	case pan123.TaskError:
		reason := t.FailReason
		if reason == "" {
			reason = "下载失败"
		}
		maxRetries := dp.cfg.GetInt("max_retries")
		if permanentReasonRe.MatchString(reason) || m.attempts > maxRetries {
			_, _ = dp.db.Exec(ctx,
				`UPDATE magnets SET state = ?, fail_reason = ?, last_error = ?, task_status = ?, speed = 0, finished_at = ?, updated_at = ? WHERE id = ?`,
				StateFailed, reason, reason, pan123.TaskError, ts, ts, m.id,
			)
			dp.db.LogEvent(ctx, "warn", "magnet", 0, acc.id, m.id, "123 任务失败："+reason)
			return
		}
		delay := retryDelay(m.attempts)
		retryState := StateQueued
		if m.slowLane == 1 {
			retryState = StateSlowWait
		}
		_, _ = dp.db.Exec(ctx,
			`UPDATE magnets SET state = ?, retry_at = ?, task_id = 0, task_status = 0, progress = 0, downloaded = 0, speed = 0, fail_reason = ?, last_progress_at = 0, verify_since = 0, next_verify_page = 1, updated_at = ? WHERE id = ?`,
			retryState, ts+delay, reason, ts, m.id,
		)
		dp.db.LogEvent(ctx, "info", "magnet", 0, acc.id, m.id, fmt.Sprintf("123 任务失败：%s，%d 分钟后重试", reason, delay/60))
	default:
		if dp.cfg.GetBool("fast_probe_enabled") && m.slowLane == 0 && m.submittedAt > 0 {
			probeSec := int64(dp.cfg.GetInt("fast_probe_sec"))
			if probeSec > 0 && ts-m.submittedAt >= probeSec && t.Progress < 80 {
				_ = dp.pan.TaskAbort(ctx, acc.token, []int64{m.taskID}, true)
				_ = dp.pan.TaskDelete(ctx, acc.token, []int64{m.taskID})
				_, _ = dp.db.Exec(ctx,
					`UPDATE magnets SET state = ?, slow_lane = 1, task_id = 0, task_status = 0, progress = 0, downloaded = 0, speed = 0, last_progress_at = 0, verify_since = 0, next_verify_page = 1, updated_at = ? WHERE id = ?`,
					StateSlowWait, ts, m.id,
				)
				dp.db.LogEvent(ctx, "info", "magnet", 0, acc.id, m.id, fmt.Sprintf("[%s] 超过 %d 秒未秒存，移入低速等待区：%s", acc.nickname, probeSec, util.TruncateRunes(m.title, 50)))
				return
			}
		}

		lastProg := m.lastProgressAt
		if lastProg == 0 {
			lastProg = m.submittedAt
		}
		if lastProg == 0 {
			lastProg = ts
		}
		if t.Downloaded > m.downloaded {
			lastProg = ts
		}
		_, _ = dp.db.Exec(ctx,
			`UPDATE magnets SET task_size = ?, downloaded = ?, progress = ?, speed = ?, task_status = ?, last_progress_at = ?, updated_at = ? WHERE id = ?`,
			t.Size, t.Downloaded, t.Progress, t.Speed, t.Status, lastProg, ts, m.id,
		)
		stallSec := int64(dp.cfg.GetInt("stall_hours")) * 3600
		stallMsg := fmt.Sprintf("超过 %d 小时无进度，已取消", stallSec/3600)
		stallReason := "长期无进度"
		if m.slowLane == 1 {
			if sm := int64(dp.cfg.GetInt("slow_stall_min")); sm > 0 {
				stallSec = sm * 60
				stallMsg = fmt.Sprintf("低速区超过 %d 分钟无进度，已取消", sm)
				stallReason = "低速区长期无进度"
			}
		}
		if stallSec > 0 && ts-lastProg > stallSec && t.Progress < 100 {
			_ = dp.pan.TaskAbort(ctx, acc.token, []int64{m.taskID}, true)
			_ = dp.pan.TaskDelete(ctx, acc.token, []int64{m.taskID})
			_, _ = dp.db.Exec(ctx,
				`UPDATE magnets SET state = ?, task_status = ?, fail_reason = ?, speed = 0, finished_at = ?, updated_at = ? WHERE id = ?`,
				StateFailed, pan123.TaskError, stallReason, ts, ts, m.id,
			)
			dp.db.LogEvent(ctx, "warn", "magnet", 0, acc.id, m.id, stallMsg)
		}
	}
}

func (dp *Dispatcher) recoverSubmitting(ctx context.Context, acc *panAcc, rt *AccountRuntime, ts, minAge int64) {
	rows := dp.loadActiveForAccount(ctx, acc.id)
	for _, m := range rows {
		if m.state != StateSubmitting || ts-m.updatedAt < minAge {
			continue
		}
		resources, err := dp.pan.Resolve(ctx, acc.token, m.magnet)
		if err != nil {
			dp.submitFailed(ctx, acc, m.id, m.attempts, err, ts, pan123.IsKind(err, pan123.ErrPermanent), StateQueued)
			continue
		}
		var res *pan123.ResolveResource
		for i := range resources {
			if resources[i].Result == 0 {
				res = &resources[i]
				break
			}
		}
		if res == nil || res.Name == "" {
			_, _ = dp.db.Exec(ctx, `UPDATE magnets SET state = ?, retry_at = ?, updated_at = ? WHERE id = ?`, StateQueued, ts+30, ts, m.id)
			continue
		}
		var match *pan123.TaskItem
		for _, t := range rt.RunningMap {
			if t.Name == res.Name {
				cp := t
				match = &cp
				break
			}
		}
		if match != nil {
			_, _ = dp.db.Exec(ctx,
				`UPDATE magnets SET state = ?, task_id = ?, task_name = ?, task_size = ?, submitted_at = ?, last_progress_at = ?, verify_since = 0, next_verify_page = 1, updated_at = ? WHERE id = ?`,
				StateDownloading, match.TaskID, res.Name, res.Size, ts, ts, ts, m.id,
			)
			dp.db.LogEvent(ctx, "info", "magnet", 0, acc.id, m.id, fmt.Sprintf("重启后找回已提交任务（task_id=%d）", match.TaskID))
		} else {
			_, _ = dp.db.Exec(ctx, `UPDATE magnets SET state = ?, retry_at = ?, updated_at = ? WHERE id = ?`, StateQueued, ts+30, ts, m.id)
		}
	}
}

func (dp *Dispatcher) ResetAccountBackoff(id int64) {
	dp.mu.Lock()
	defer dp.mu.Unlock()
	if rt, ok := dp.accounts[id]; ok {
		rt.DynamicInterval = 0
		rt.CooldownUntil = 0
		rt.ConsecOK = 0
	}
}

func (dp *Dispatcher) ResetAllBackoff() {
	dp.mu.Lock()
	defer dp.mu.Unlock()
	for _, rt := range dp.accounts {
		rt.DynamicInterval = 0
		rt.CooldownUntil = 0
		rt.ConsecOK = 0
	}
}

func (dp *Dispatcher) onRateLimited(ctx context.Context, acc *panAcc, rt *AccountRuntime, ts int64) {
	base := dp.cfg.GetFloat("submit_interval_sec")
	cur := rt.DynamicInterval
	if cur < base {
		cur = base
	}
	if cur < 1.0 {
		cur = 1.0
	} else {
		cur = cur * 2
	}
	if cur > 30 {
		cur = 30
	}
	rt.DynamicInterval = cur
	rt.ConsecOK = 0
	rt.CooldownUntil = ts + 45
	_, _ = dp.db.Exec(ctx, `UPDATE pan_accounts SET status = 'breaker', last_error = ?, updated_at = ? WHERE id = ?`,
		fmt.Sprintf("触发 123 速率限制，冷却 45s 后自动降速至 %.1fs", cur), ts, acc.id)
	dp.db.LogEvent(ctx, "warn", "pan123", 0, acc.id, 0,
		fmt.Sprintf("[%s] 触发 123 速率限制，冷却 45 秒后自动降速至 %.1f 秒/批", acc.nickname, cur))
}

func (dp *Dispatcher) onBatchSuccess(rt *AccountRuntime) {
	rt.ConsecOK++
	if rt.DynamicInterval > 0 && rt.ConsecOK >= 5 {
		rt.ConsecOK = 0
		base := dp.cfg.GetFloat("submit_interval_sec")
		next := rt.DynamicInterval * 0.75
		if next <= base+0.05 {
			next = 0
		}
		rt.DynamicInterval = next
	}
}

type queuedCandidate struct {
	id       int64
	title    string
	magnet   string
	attempts int
}

func (dp *Dispatcher) dispatchForAccount(ctx context.Context, acc *panAcc, rt *AccountRuntime) {
	ts := util.Now()
	if rt.CooldownUntil > ts {
		_, _ = dp.db.Exec(ctx, `UPDATE pan_accounts SET status = 'breaker', updated_at = ? WHERE id = ?`, ts, acc.id)
		return
	}
	var inFlight int
	_ = dp.db.SQL.QueryRowContext(ctx, `SELECT COUNT(*) FROM magnets WHERE state IN ('submitting', 'downloading') AND pan_account_id = ?`, acc.id).Scan(&inFlight)
	rt.InFlight = inFlight
	freeSlots := rt.Cap - rt.Foreign - inFlight
	if freeSlots <= 0 {
		st := "idle"
		if inFlight > 0 {
			st = "running"
		}
		_, _ = dp.db.Exec(ctx, `UPDATE pan_accounts SET status = ?, updated_at = ? WHERE id = ?`, st, ts, acc.id)
		return
	}

	batchSize := dp.cfg.GetInt("submit_batch_size")
	if batchSize < 1 {
		batchSize = 1
	} else if batchSize > 10 {
		batchSize = 10
	}
	if batchSize > freeSlots {
		batchSize = freeSlots
	}

	// 1. 快车道：每轮最多取 batchSize 条，提交完即返回，保证下一轮立刻执行 refreshView + reconcileAccount
	var batch []queuedCandidate
	rows, err := dp.db.SQL.QueryContext(ctx,
		`SELECT m.id, m.title, m.magnet, m.attempts
		 FROM magnets m
		 LEFT JOIN sources s ON s.id = m.source_id
		 WHERE m.state = 'queued' AND (m.retry_at = 0 OR m.retry_at <= ?)
		   AND (COALESCE(s.target_pan_id, 0) = 0 OR s.target_pan_id = ?)
		 ORDER BY (CASE WHEN COALESCE(s.target_pan_id, 0) = ? THEN 0 ELSE 1 END) ASC,
		          m.pinned DESC, m.priority ASC, COALESCE(NULLIF(m.enqueued_at,0), m.created_at) ASC, m.id ASC
		 LIMIT ?`,
		ts, acc.id, acc.id, batchSize,
	)
	if err == nil {
		for rows.Next() {
			var c queuedCandidate
			if rows.Scan(&c.id, &c.title, &c.magnet, &c.attempts) == nil {
				batch = append(batch, c)
			}
		}
		rows.Close()
	}

	fromState := StateQueued
	slowLane := 0
	if len(batch) == 0 {
		// 2. 快车道为空时，单线集中下载低速等待区（slow_wait）
		slowCap := dp.cfg.GetInt("slow_concurrency")
		if slowCap < 1 {
			slowCap = 1
		}
		var slowActive int
		_ = dp.db.SQL.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM magnets WHERE state IN ('submitting', 'downloading') AND pan_account_id = ? AND slow_lane = 1`,
			acc.id,
		).Scan(&slowActive)
		if slowActive < slowCap {
			var c queuedCandidate
			err = dp.db.SQL.QueryRowContext(ctx,
				`SELECT m.id, m.title, m.magnet, m.attempts
				 FROM magnets m
				 LEFT JOIN sources s ON s.id = m.source_id
				 WHERE m.state = 'slow_wait' AND (m.retry_at = 0 OR m.retry_at <= ?)
				   AND (COALESCE(s.target_pan_id, 0) = 0 OR s.target_pan_id = ?)
				 ORDER BY (CASE WHEN COALESCE(s.target_pan_id, 0) = ? THEN 0 ELSE 1 END) ASC,
				          m.pinned DESC, m.priority ASC, COALESCE(NULLIF(m.enqueued_at,0), m.created_at) ASC, m.id ASC
				 LIMIT 1`,
				ts, acc.id, acc.id,
			).Scan(&c.id, &c.title, &c.magnet, &c.attempts)
			if err == nil {
				fromState = StateSlowWait
				slowLane = 1
				batch = append(batch, c)
			}
		}
	}

	if len(batch) == 0 {
		st := "idle"
		if inFlight > 0 {
			st = "running"
		}
		_, _ = dp.db.Exec(ctx, `UPDATE pan_accounts SET status = ?, updated_at = ? WHERE id = ?`, st, ts, acc.id)
		return
	}

	effInterval := dp.cfg.GetFloat("submit_interval_sec")
	if rt.DynamicInterval > effInterval {
		effInterval = rt.DynamicInterval
	}
	if effInterval > 0 && rt.LastSubmitMs > 0 {
		elapsedMs := time.Now().UnixMilli() - rt.LastSubmitMs
		needMs := int64(effInterval * 1000)
		if waitMs := needMs - elapsedMs; waitMs > 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Duration(waitMs) * time.Millisecond):
			}
		}
	}

	for idx, item := range batch {
		if dp.blockedReason(acc, util.Now()) != "" {
			return
		}
		if idx > 0 {
			eff := dp.cfg.GetFloat("submit_interval_sec")
			if rt.DynamicInterval > eff {
				eff = rt.DynamicInterval
			}
			if eff < 0.8 {
				eff = 0.8
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Duration(eff * float64(time.Second))):
			}
		}
		if !dp.submitOne(ctx, acc, rt, item.id, item.title, item.magnet, item.attempts, fromState, slowLane) {
			return
		}
	}
}

func (dp *Dispatcher) submitBatch(ctx context.Context, acc *panAcc, rt *AccountRuntime, batch []queuedCandidate) bool {
	ts := util.Now()
	var claimed []queuedCandidate
	for _, c := range batch {
		res, err := dp.db.Exec(ctx,
			`UPDATE magnets SET state = ?, slow_lane = 0, pan_account_id = ?, attempts = attempts + 1, retry_at = 0, last_error = '', updated_at = ? WHERE id = ? AND state = 'queued'`,
			StateSubmitting, acc.id, ts, c.id,
		)
		if err == nil {
			if n, _ := res.RowsAffected(); n > 0 {
				claimed = append(claimed, c)
			}
		}
	}
	if len(claimed) == 0 {
		return true
	}

	type resolvedItem struct {
		cand queuedCandidate
		res  *pan123.ResolveResource
		fids []int64
		err  error
	}
	var results []resolvedItem
	// 123 的 resolve 接口不允许同账号同秒并发请求，串行解析并间隔 400ms 再统一 SubmitBatch
	for idx, c := range claimed {
		if idx > 0 {
			select {
			case <-ctx.Done():
				for _, rem := range claimed[idx:] {
					_, _ = dp.db.Exec(ctx, `UPDATE magnets SET state = 'queued', pan_account_id = 0, attempts = MAX(attempts - 1, 0), updated_at = ? WHERE id = ?`, ts, rem.id)
				}
				return false
			case <-time.After(400 * time.Millisecond):
			}
		}
		resources, err := dp.pan.Resolve(ctx, acc.token, c.magnet)
		if err != nil {
			if pan123.IsKind(err, pan123.ErrRateLimited) || pan123.IsKind(err, pan123.ErrUnauthorized) {
				for _, rem := range claimed[idx:] {
					_, _ = dp.db.Exec(ctx, `UPDATE magnets SET state = 'queued', pan_account_id = 0, attempts = MAX(attempts - 1, 0), updated_at = ? WHERE id = ?`, ts, rem.id)
				}
				results = append(results, resolvedItem{cand: c, err: err})
				break
			}
			results = append(results, resolvedItem{cand: c, err: err})
			continue
		}
		var chosen *pan123.ResolveResource
		for j := range resources {
			if resources[j].Result == 0 {
				chosen = &resources[j]
				break
			}
		}
		if chosen == nil {
			msg := "123 无法解析这个链接"
			if len(resources) > 0 && resources[0].ErrMsg != "" {
				msg = resources[0].ErrMsg
			}
			results = append(results, resolvedItem{cand: c, err: &pan123.PanError{Kind: pan123.ErrPermanent, Message: msg, Counts: true}})
			continue
		}
		fids, err := dp.pan.SelectAllFiles(ctx, acc.token, *chosen)
		if err != nil {
			results = append(results, resolvedItem{cand: c, err: err})
			continue
		}
		if len(fids) == 0 {
			results = append(results, resolvedItem{cand: c, err: &pan123.PanError{Kind: pan123.ErrPermanent, Message: "种子里没有可下载的文件", Counts: true}})
			continue
		}
		results = append(results, resolvedItem{cand: c, res: chosen, fids: fids})
	}

	var toSubmit []pan123.SubmitItem
	var readyList []queuedCandidate
	var readyRes []pan123.ResolveResource
	rateLimited := false
	unauthorized := false

	for _, item := range results {
		if item.err != nil {
			if pan123.IsKind(item.err, pan123.ErrRateLimited) {
				rateLimited = true
				_, _ = dp.db.Exec(ctx, `UPDATE magnets SET state = 'queued', pan_account_id = 0, attempts = MAX(attempts - 1, 0), updated_at = ? WHERE id = ?`, ts, item.cand.id)
				continue
			}
			if pan123.IsKind(item.err, pan123.ErrUnauthorized) {
				unauthorized = true
				_, _ = dp.db.Exec(ctx, `UPDATE magnets SET state = 'queued', pan_account_id = 0, attempts = MAX(attempts - 1, 0), retry_at = ?, updated_at = ? WHERE id = ?`, ts+60, ts, item.cand.id)
				continue
			}
			dp.submitFailed(ctx, acc, item.cand.id, item.cand.attempts+1, item.err, ts, pan123.IsKind(item.err, pan123.ErrPermanent), StateQueued)
			continue
		}
		toSubmit = append(toSubmit, pan123.SubmitItem{ResourceID: item.res.ID, FileIDs: item.fids})
		readyList = append(readyList, item.cand)
		readyRes = append(readyRes, *item.res)
	}

	if len(toSubmit) == 0 {
		if rateLimited {
			dp.onRateLimited(ctx, acc, rt, ts)
			return false
		}
		return !unauthorized
	}

	tasks, err := dp.pan.SubmitBatch(ctx, acc.token, toSubmit, 0)
	if err != nil {
		if pan123.IsKind(err, pan123.ErrRateLimited) {
			for _, c := range readyList {
				_, _ = dp.db.Exec(ctx, `UPDATE magnets SET state = 'queued', pan_account_id = 0, attempts = MAX(attempts - 1, 0), updated_at = ? WHERE id = ?`, ts, c.id)
			}
			dp.onRateLimited(ctx, acc, rt, ts)
			return false
		}
		// 整批提交失败只算 1 次连续失败，避免瞬间把 10 次熔断打满
		dp.submitFailed(ctx, acc, readyList[0].id, readyList[0].attempts+1, err, ts, false, StateQueued)
		for _, c := range readyList[1:] {
			_, _ = dp.db.Exec(ctx, `UPDATE magnets SET state = 'queued', pan_account_id = 0, attempts = MAX(attempts - 1, 0), retry_at = ?, updated_at = ? WHERE id = ?`, ts+30, ts, c.id)
		}
		return false
	}

	doneTS := util.Now()
	submittedCount := 0
	for i, c := range readyList {
		if i >= len(tasks) || tasks[i].TaskID == 0 || (tasks[i].Result != nil && *tasks[i].Result != 0) {
			msg := "123 没有返回任务"
			if i < len(tasks) && tasks[i].Message != "" {
				msg = tasks[i].Message
			}
			dp.submitFailed(ctx, acc, c.id, c.attempts+1, &pan123.PanError{Kind: pan123.ErrTransient, Message: msg, Counts: true}, doneTS, false, StateQueued)
			continue
		}
		landed, _ := dp.db.Exec(ctx,
			`UPDATE magnets SET state = ?, task_id = ?, task_name = ?, task_size = ?, progress = 0, downloaded = 0, speed = 0, task_status = 0,
			 fail_reason = '', last_error = '', submitted_at = ?, last_progress_at = ?, verify_since = 0, next_verify_page = 1, updated_at = ?
			 WHERE id = ? AND state = 'submitting'`,
			StateDownloading, tasks[i].TaskID, readyRes[i].Name, readyRes[i].Size, doneTS, doneTS, doneTS, c.id,
		)
		if n, _ := landed.RowsAffected(); n == 0 {
			_ = dp.pan.TaskAbort(ctx, acc.token, []int64{tasks[i].TaskID}, true)
			continue
		}
		submittedCount++
	}

	rt.LastSubmitAt = doneTS
	rt.LastSubmitMs = time.Now().UnixMilli()
	if submittedCount > 0 {
		acc.consecFail = 0
		dp.onBatchSuccess(rt)
		_, _ = dp.db.Exec(ctx, `UPDATE pan_accounts SET consecutive_failures = 0, status = 'running', last_error = '', updated_at = ? WHERE id = ?`, doneTS, acc.id)
		dp.mu.Lock()
		dp.submitted += int64(submittedCount)
		dp.mu.Unlock()
		dp.db.LogEvent(ctx, "info", "magnet", 0, acc.id, 0, fmt.Sprintf("[%s] 批量提交 %d 条到 123（探测秒存）", acc.nickname, submittedCount))
	}
	if rateLimited {
		dp.onRateLimited(ctx, acc, rt, ts)
		return false
	}
	return !unauthorized
}

func (dp *Dispatcher) submitOne(ctx context.Context, acc *panAcc, rt *AccountRuntime, id int64, title, magnet string, prevAttempts int, fromState string, slowLane int) bool {
	ts := util.Now()
	res, err := dp.db.Exec(ctx,
		`UPDATE magnets SET state = ?, slow_lane = ?, pan_account_id = ?, attempts = attempts + 1, retry_at = 0, last_error = '', updated_at = ? WHERE id = ? AND state = ?`,
		StateSubmitting, slowLane, acc.id, ts, id, fromState,
	)
	if err != nil {
		return false
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return true
	}
	attempts := prevAttempts + 1

	resources, err := dp.pan.Resolve(ctx, acc.token, magnet)
	if err != nil {
		if pan123.IsKind(err, pan123.ErrRateLimited) {
			_, _ = dp.db.Exec(ctx, `UPDATE magnets SET state = ?, pan_account_id = 0, attempts = MAX(attempts - 1, 0), updated_at = ? WHERE id = ?`, fromState, ts, id)
			dp.onRateLimited(ctx, acc, rt, ts)
			return false
		}
		if pan123.IsKind(err, pan123.ErrUnauthorized) {
			_, _ = dp.db.Exec(ctx, `UPDATE magnets SET state = ?, pan_account_id = 0, attempts = MAX(attempts - 1, 0), retry_at = ?, updated_at = ? WHERE id = ?`, fromState, ts+60, ts, id)
			return false
		}
		if dp.cfg.GetBool("fast_probe_enabled") && slowLane == 0 && pan123.IsKind(err, pan123.ErrTransient) {
			_, _ = dp.db.Exec(ctx,
				`UPDATE magnets SET state = ?, slow_lane = 1, pan_account_id = 0, attempts = MAX(attempts - 1, 0), retry_at = 0, last_error = '快车道解析超时', updated_at = ? WHERE id = ?`,
				StateSlowWait, ts, id,
			)
			dp.db.LogEvent(ctx, "info", "magnet", 0, acc.id, id, fmt.Sprintf("[%s] 解析超时非秒存，移入低速等待区：%s", acc.nickname, util.TruncateRunes(title, 50)))
			return true
		}
		dp.submitFailed(ctx, acc, id, attempts, err, ts, false, fromState)
		return true
	}
	var chosen *pan123.ResolveResource
	for i := range resources {
		if resources[i].Result == 0 {
			chosen = &resources[i]
			break
		}
	}
	if chosen == nil {
		msg := "123 无法解析这个链接"
		if len(resources) > 0 && resources[0].ErrMsg != "" {
			msg = resources[0].ErrMsg
		}
		dp.submitFailed(ctx, acc, id, attempts, &pan123.PanError{Kind: pan123.ErrPermanent, Message: msg, Counts: true}, ts, true, fromState)
		return true
	}
	fileIDs, err := dp.pan.SelectAllFiles(ctx, acc.token, *chosen)
	if err != nil {
		dp.submitFailed(ctx, acc, id, attempts, err, ts, false, fromState)
		return false
	}
	if len(fileIDs) == 0 {
		dp.submitFailed(ctx, acc, id, attempts, &pan123.PanError{Kind: pan123.ErrPermanent, Message: "种子里没有可下载的文件", Counts: true}, ts, true, fromState)
		return true
	}
	tasks, err := dp.pan.Submit(ctx, acc.token, chosen.ID, fileIDs, 0)
	if err != nil {
		dp.submitFailed(ctx, acc, id, attempts, err, ts, false, fromState)
		return false
	}
	if len(tasks) == 0 || tasks[0].TaskID == 0 || (tasks[0].Result != nil && *tasks[0].Result != 0) {
		msg := "123 没有返回任务"
		if len(tasks) > 0 && tasks[0].Message != "" {
			msg = tasks[0].Message
		}
		dp.submitFailed(ctx, acc, id, attempts, &pan123.PanError{Kind: pan123.ErrTransient, Message: msg, Counts: true}, ts, false, fromState)
		return false
	}

	doneTS := util.Now()
	landed, _ := dp.db.Exec(ctx,
		`UPDATE magnets SET state = ?, task_id = ?, task_name = ?, task_size = ?, progress = 0, downloaded = 0, speed = 0, task_status = 0,
		 fail_reason = '', last_error = '', submitted_at = ?, last_progress_at = ?, verify_since = 0, next_verify_page = 1, updated_at = ?
		 WHERE id = ? AND state = 'submitting'`,
		StateDownloading, tasks[0].TaskID, chosen.Name, chosen.Size, doneTS, doneTS, doneTS, id,
	)
	if n, _ := landed.RowsAffected(); n == 0 {
		_ = dp.pan.TaskAbort(ctx, acc.token, []int64{tasks[0].TaskID}, true)
		return true
	}

	rt.LastSubmitAt = doneTS
	rt.LastSubmitMs = time.Now().UnixMilli()
	acc.consecFail = 0
	dp.onBatchSuccess(rt)
	_, _ = dp.db.Exec(ctx, `UPDATE pan_accounts SET consecutive_failures = 0, status = 'running', last_error = '', updated_at = ? WHERE id = ?`, doneTS, acc.id)
	dp.mu.Lock()
	dp.submitted++
	dp.mu.Unlock()
	dp.db.LogEvent(ctx, "info", "magnet", 0, acc.id, id, fmt.Sprintf("[%s] 已提交到 123（task_id=%d）：%s", acc.nickname, tasks[0].TaskID, util.TruncateRunes(title, 60)))
	return true
}

func (dp *Dispatcher) submitFailed(ctx context.Context, acc *panAcc, id int64, attempts int, err error, ts int64, terminal bool, retryState string) {
	if retryState == "" {
		retryState = StateQueued
	}
	counts := true
	if pe, ok := err.(*pan123.PanError); ok {
		counts = pe.Counts
	}
	if !counts {
		attempts--
		if attempts < 0 {
			attempts = 0
		}
		_, _ = dp.db.Exec(ctx, `UPDATE magnets SET attempts = MAX(attempts - 1, 0) WHERE id = ?`, id)
	}
	maxRetries := dp.cfg.GetInt("max_retries")
	if terminal || attempts > maxRetries {
		_, _ = dp.db.Exec(ctx,
			`UPDATE magnets SET state = ?, last_error = ?, fail_reason = ?, finished_at = ?, updated_at = ? WHERE id = ?`,
			StateFailed, err.Error(), err.Error(), ts, ts, id,
		)
		dp.db.LogEvent(ctx, "warn", "magnet", 0, acc.id, id, "提交失败："+err.Error())
		return
	}
	delay := retryDelay(attempts)
	if pan123.IsKind(err, pan123.ErrRateLimited) {
		delay = 900
	}
	acc.consecFail++
	breakerLimit := dp.cfg.GetInt("breaker_failures")
	if acc.consecFail >= breakerLimit {
		cool := int64(dp.cfg.GetInt("breaker_cooldown_min")) * 60
		acc.breakerUntil = ts + cool
		acc.consecFail = 0
		_, _ = dp.db.Exec(ctx, `UPDATE pan_accounts SET breaker_until = ?, consecutive_failures = 0, status = 'breaker', last_error = ?, updated_at = ? WHERE id = ?`, acc.breakerUntil, err.Error(), ts, acc.id)
		dp.db.LogEvent(ctx, "warn", "pan123", 0, acc.id, 0, fmt.Sprintf("[%s] 连续失败已熔断 %d 分钟", acc.nickname, cool/60))
	} else {
		_, _ = dp.db.Exec(ctx, `UPDATE pan_accounts SET consecutive_failures = ?, last_error = ?, updated_at = ? WHERE id = ?`, acc.consecFail, err.Error(), ts, acc.id)
	}
	_, _ = dp.db.Exec(ctx,
		`UPDATE magnets SET state = ?, retry_at = ?, last_error = ?, updated_at = ? WHERE id = ?`,
		retryState, ts+delay, err.Error(), ts, id,
	)
	dp.db.LogEvent(ctx, "warn", "magnet", 0, acc.id, id, fmt.Sprintf("提交失败将重试（%d 分钟后）：%s", delay/60, err.Error()))
}

func (dp *Dispatcher) housekeeping(ctx context.Context, ts int64) {
	if ts-dp.lastHK < HousekeepSec {
		return
	}
	dp.lastHK = ts
	_, _ = dp.db.Exec(ctx, `DELETE FROM events WHERE id <= (SELECT MAX(id) - ? FROM events)`, EventsKeep)
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
