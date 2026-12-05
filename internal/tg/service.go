package tg

import (
	"bufio"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/auth"
	"github.com/gotd/td/telegram/dcs"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"golang.org/x/net/proxy"

	"flux123/internal/config"
	"flux123/internal/db"
	"flux123/internal/util"
)

const (
	ReconcileWindow = 500
	ScanBatch       = 100
	FloodPadSec     = 5
)

type Post struct {
	MsgID  int
	Text   string
	Links  []string
	DateTS int64
}

type IngestSummary struct {
	Messages int
	New      int
	Enqueued int
}

type IngestFunc func(ctx context.Context, sourceID int64, posts []Post, via string, realtime bool) (IngestSummary, error)
type WatermarkFunc func(ctx context.Context, sourceID int64, msgID int) error

type UserProfile struct {
	ID        int64  `json:"id"`
	Name      string `json:"name"`
	Username  string `json:"username"`
	HasAvatar bool   `json:"has_avatar"`
}

type DialogItem struct {
	PeerType   string `json:"peer_type"` // channel | chat
	PeerID     int64  `json:"peer_id"`
	AccessHash int64  `json:"access_hash,string"`
	Title      string `json:"title"`
	Username   string `json:"username"`
	Kind       string `json:"kind"` // channel | supergroup | group
	Added      bool   `json:"added"`
}

type Service struct {
	db          *db.Database
	cfg         *config.Settings
	dataDir     string
	ingestFn    IngestFunc
	watermarkFn WatermarkFunc

	mu            sync.RWMutex
	client        *telegram.Client
	runCancel     context.CancelFunc
	runSig        string
	ready         bool
	authorized    bool
	state         string // not_configured | starting | unauthorized | running | error | stopped
	lastError     string
	user          *UserProfile
	loginPhone    string
	phoneCodeHash string
	lastReconcile int64

	scanMu      sync.Mutex
	scanCancels map[int64]context.CancelFunc
	scanRates   map[int64]float64
	scanNotes   map[int64]string
}

func NewService(d *db.Database, cfg *config.Settings, dataDir string, ingestFn IngestFunc, watermarkFn WatermarkFunc) *Service {
	return &Service{
		db:          d,
		cfg:         cfg,
		dataDir:     dataDir,
		ingestFn:    ingestFn,
		watermarkFn: watermarkFn,
		state:       "stopped",
		scanCancels: make(map[int64]context.CancelFunc),
		scanRates:   make(map[int64]float64),
		scanNotes:   make(map[int64]string),
	}
}

func (s *Service) AvatarPath(name string) string {
	return filepath.Join(s.dataDir, "avatars", name)
}

func (s *Service) signature() (int, string, string, string) {
	apiID := s.cfg.GetInt("tg_api_id")
	apiHash := s.cfg.GetString("tg_api_hash")
	proxyURL := strings.TrimSpace(s.cfg.GetString("tg_proxy"))
	sig := fmt.Sprintf("%d|%s|%s", apiID, apiHash, proxyURL)
	return apiID, apiHash, proxyURL, sig
}

func (s *Service) Configured() bool {
	id, hash, _, _ := s.signature()
	return id > 0 && hash != ""
}

func (s *Service) Start(ctx context.Context) {
	s.EnsureRunning(ctx)
}

func (s *Service) Stop() {
	s.scanMu.Lock()
	for id, cancel := range s.scanCancels {
		cancel()
		delete(s.scanCancels, id)
	}
	s.scanMu.Unlock()

	s.mu.Lock()
	if s.runCancel != nil {
		s.runCancel()
		s.runCancel = nil
	}
	s.ready = false
	s.state = "stopped"
	s.mu.Unlock()
}

func (s *Service) EnsureRunning(parent context.Context) {
	apiID, apiHash, proxyURL, sig := s.signature()
	if apiID <= 0 || apiHash == "" {
		s.mu.Lock()
		if s.runCancel != nil {
			s.runCancel()
			s.runCancel = nil
		}
		s.runSig = ""
		s.ready = false
		s.authorized = false
		s.state = "not_configured"
		s.lastError = ""
		s.mu.Unlock()
		return
	}

	s.mu.Lock()
	if s.runCancel != nil && s.runSig == sig {
		s.mu.Unlock()
		return
	}
	if s.runCancel != nil {
		s.runCancel()
		s.runCancel = nil
	}
	runCtx, cancel := context.WithCancel(parent)
	s.runCancel = cancel
	s.runSig = sig
	s.state = "starting"
	s.lastError = ""
	s.mu.Unlock()

	go s.runLoop(runCtx, apiID, apiHash, proxyURL)
}

func buildResolver(proxyURL string) (dcs.Resolver, error) {
	proxyURL = strings.TrimSpace(proxyURL)
	if proxyURL == "" {
		return dcs.Plain(dcs.PlainOptions{}), nil
	}
	u, err := url.Parse(proxyURL)
	if err != nil || u.Hostname() == "" || u.Port() == "" {
		return nil, errors.New("代理地址格式错误，例如 socks5://192.168.1.2:7890")
	}
	scheme := strings.ToLower(u.Scheme)
	addr := net.JoinHostPort(u.Hostname(), u.Port())

	switch scheme {
	case "socks5", "socks5h":
		var authOpt *proxy.Auth
		if u.User != nil {
			pw, _ := u.User.Password()
			authOpt = &proxy.Auth{User: u.User.Username(), Password: pw}
		}
		dialer, err := proxy.SOCKS5("tcp", addr, authOpt, proxy.Direct)
		if err != nil {
			return nil, err
		}
		cd, ok := dialer.(proxy.ContextDialer)
		return dcs.Plain(dcs.PlainOptions{
			Dial: func(ctx context.Context, network, target string) (net.Conn, error) {
				if ok {
					return cd.DialContext(ctx, network, target)
				}
				return dialer.Dial(network, target)
			},
		}), nil
	case "http", "https":
		var authHeader string
		if u.User != nil {
			pw, _ := u.User.Password()
			cred := base64.StdEncoding.EncodeToString([]byte(u.User.Username() + ":" + pw))
			authHeader = "Basic " + cred
		}
		return dcs.Plain(dcs.PlainOptions{
			Dial: func(ctx context.Context, network, target string) (net.Conn, error) {
				d := &net.Dialer{Timeout: 15 * time.Second}
				conn, err := d.DialContext(ctx, "tcp", addr)
				if err != nil {
					return nil, err
				}
				req := fmt.Sprintf("CONNECT %s HTTP/1.1\r\nHost: %s\r\n", target, target)
				if authHeader != "" {
					req += "Proxy-Authorization: " + authHeader + "\r\n"
				}
				req += "\r\n"
				if _, err := conn.Write([]byte(req)); err != nil {
					_ = conn.Close()
					return nil, err
				}
				resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodConnect})
				if err != nil {
					_ = conn.Close()
					return nil, err
				}
				_ = resp.Body.Close()
				if resp.StatusCode != 200 {
					_ = conn.Close()
					return nil, fmt.Errorf("HTTP proxy CONNECT %s", resp.Status)
				}
				return conn, nil
			},
		}), nil
	case "mtproxy":
		sec := strings.Trim(u.Path, "/")
		secBytes, err := hex.DecodeString(sec)
		if err != nil || len(secBytes) == 0 {
			return nil, errors.New("MTProxy secret 必须是 hex 格式")
		}
		return dcs.MTProxy(addr, secBytes, dcs.MTProxyOptions{})
	default:
		return nil, fmt.Errorf("不支持的代理协议：%s", scheme)
	}
}

func (s *Service) runLoop(ctx context.Context, apiID int, apiHash, proxyURL string) {
	sessDir := filepath.Join(s.dataDir, "tg")
	_ = os.MkdirAll(sessDir, 0o755)
	_ = os.MkdirAll(filepath.Join(s.dataDir, "avatars"), 0o755)

	for ctx.Err() == nil {
		resolver, err := buildResolver(proxyURL)
		if err != nil {
			s.setState("error", false, false, err.Error())
			return
		}

		disp := tg.NewUpdateDispatcher()
		disp.OnNewChannelMessage(func(c context.Context, e tg.Entities, u *tg.UpdateNewChannelMessage) error {
			s.handleMessage(c, u.Message, "live")
			return nil
		})
		disp.OnEditChannelMessage(func(c context.Context, e tg.Entities, u *tg.UpdateEditChannelMessage) error {
			s.handleMessage(c, u.Message, "live")
			return nil
		})
		disp.OnNewMessage(func(c context.Context, e tg.Entities, u *tg.UpdateNewMessage) error {
			s.handleMessage(c, u.Message, "live")
			return nil
		})
		disp.OnEditMessage(func(c context.Context, e tg.Entities, u *tg.UpdateEditMessage) error {
			s.handleMessage(c, u.Message, "live")
			return nil
		})

		client := telegram.NewClient(apiID, apiHash, telegram.Options{
			Resolver:       resolver,
			SessionStorage: &session.FileStorage{Path: filepath.Join(sessDir, "session.json")},
			UpdateHandler:  disp,
			Random:         rand.Reader,
			OnSelfSuccess: func(self *tg.User) {
				s.mu.Lock()
				s.ready = true
				s.authorized = true
				s.state = "running"
				s.lastError = ""
				s.mu.Unlock()
			},
			OnAuthLost: func(_ context.Context, _ error) error {
				s.setState("unauthorized", true, false, "Telegram 登录已失效，请重新登录")
				return nil
			},
		})

		s.mu.Lock()
		s.client = client
		s.mu.Unlock()

		err = client.Run(ctx, func(runCtx context.Context) error {
			s.mu.Lock()
			s.ready = true
			s.mu.Unlock()

			st, err := client.Auth().Status(runCtx)
			if err != nil {
				return err
			}
			if st.Authorized {
				s.setState("running", true, true, "")
				s.refreshSelf(runCtx, client)
				s.resumeScans(runCtx)
			} else {
				s.setState("unauthorized", true, false, "")
			}

			ticker := time.NewTicker(15 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-runCtx.Done():
					return runCtx.Err()
				case <-ticker.C:
					s.mu.RLock()
					authed := s.authorized
					lastRec := s.lastReconcile
					s.mu.RUnlock()
					if !authed {
						if st2, err := client.Auth().Status(runCtx); err == nil && st2.Authorized {
							s.setState("running", true, true, "")
							s.refreshSelf(runCtx, client)
							s.resumeScans(runCtx)
						}
						continue
					}
					if util.Now()-lastRec >= int64(s.cfg.GetInt("reconcile_interval_sec")) {
						s.reconcileAll(runCtx, client)
					}
				}
			}
		})

		if ctx.Err() != nil {
			return
		}
		if err != nil {
			s.setState("error", false, false, err.Error())
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(8 * time.Second):
		}
	}
}

func (s *Service) setState(state string, ready, authed bool, errMsg string) {
	s.mu.Lock()
	s.state = state
	s.ready = ready
	s.authorized = authed
	s.lastError = errMsg
	s.mu.Unlock()
}

func (s *Service) Status() map[string]any {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return map[string]any{
		"configured":     s.Configured(),
		"state":          s.state,
		"ready":          s.ready,
		"authorized":     s.authorized,
		"error":          s.lastError,
		"user":           s.user,
		"last_reconcile": s.lastReconcile,
	}
}

func (s *Service) getReadyClient() (*telegram.Client, error) {
	if !s.Configured() {
		return nil, errors.New("还没有配置 Telegram 的 API ID / API Hash")
	}
	s.mu.RLock()
	c := s.client
	ready := s.ready
	lastErr := s.lastError
	s.mu.RUnlock()
	if c == nil || !ready {
		if lastErr != "" {
			return nil, errors.New("Telegram 尚未连接：" + lastErr)
		}
		return nil, errors.New("Telegram 正在连接中，请稍候重试")
	}
	return c, nil
}

func (s *Service) TestConnection(ctx context.Context) (bool, *UserProfile, error) {
	c, err := s.getReadyClient()
	if err != nil {
		return false, nil, err
	}
	st, err := c.Auth().Status(ctx)
	if err != nil {
		return false, nil, err
	}
	if st.Authorized {
		s.setState("running", true, true, "")
		s.refreshSelf(ctx, c)
	} else {
		s.setState("unauthorized", true, false, "")
	}
	s.mu.RLock()
	u := s.user
	s.mu.RUnlock()
	return st.Authorized, u, nil
}

func (s *Service) SendCode(ctx context.Context, phone string) (string, error) {
	c, err := s.getReadyClient()
	if err != nil {
		return "", err
	}
	phone = strings.ReplaceAll(strings.TrimSpace(phone), " ", "")
	if phone != "" && !strings.HasPrefix(phone, "+") {
		phone = "+" + phone
	}
	if phone == "" {
		return "", errors.New("请输入带国际区号的手机号，例如 +8613800138000")
	}
	st, err := c.Auth().Status(ctx)
	if err == nil && st.Authorized {
		s.setState("running", true, true, "")
		s.refreshSelf(ctx, c)
		return "already", nil
	}
	sent, err := c.Auth().SendCode(ctx, phone, auth.SendCodeOptions{})
	if err != nil {
		return "", fmt.Errorf("发送验证码失败：%v", err)
	}
	sc, ok := sent.(*tg.AuthSentCode)
	if !ok {
		return "", errors.New("发送验证码返回异常")
	}
	s.mu.Lock()
	s.loginPhone = phone
	s.phoneCodeHash = sc.PhoneCodeHash
	s.mu.Unlock()
	_ = s.cfg.Set(ctx, "tg_phone", phone)
	return "code_sent", nil
}

func (s *Service) SubmitCode(ctx context.Context, code string) (string, error) {
	c, err := s.getReadyClient()
	if err != nil {
		return "", err
	}
	s.mu.RLock()
	phone := s.loginPhone
	hash := s.phoneCodeHash
	s.mu.RUnlock()
	if phone == "" || hash == "" {
		return "", errors.New("请先发送验证码")
	}
	_, err = c.Auth().SignIn(ctx, phone, strings.TrimSpace(code), hash)
	if errors.Is(err, auth.ErrPasswordAuthNeeded) {
		return "password_required", nil
	}
	if err != nil {
		return "", fmt.Errorf("登录失败：%v", err)
	}
	s.setState("running", true, true, "")
	s.refreshSelf(ctx, c)
	return "ok", nil
}

func (s *Service) SubmitPassword(ctx context.Context, password string) (string, error) {
	c, err := s.getReadyClient()
	if err != nil {
		return "", err
	}
	if _, err := c.Auth().Password(ctx, password); err != nil {
		return "", fmt.Errorf("两步验证失败：%v", err)
	}
	s.setState("running", true, true, "")
	s.refreshSelf(ctx, c)
	return "ok", nil
}

func (s *Service) refreshSelf(ctx context.Context, c *telegram.Client) {
	self, err := c.Self(ctx)
	if err != nil || self == nil {
		return
	}
	name := strings.TrimSpace(self.FirstName + " " + self.LastName)
	if name == "" {
		name = self.Username
	}
	if name == "" {
		name = fmt.Sprintf("User %d", self.ID)
	}
	hasAvatar := false
	if photo, ok := self.Photo.AsNotEmpty(); ok {
		loc := &tg.InputPeerPhotoFileLocation{
			Peer:    &tg.InputPeerSelf{},
			PhotoID: photo.PhotoID,
		}
		hasAvatar = s.downloadPhoto(ctx, c, loc, "tg_user.jpg")
	}
	s.mu.Lock()
	s.user = &UserProfile{
		ID:        self.ID,
		Name:      name,
		Username:  self.Username,
		HasAvatar: hasAvatar,
	}
	s.mu.Unlock()
}

func (s *Service) downloadPhoto(ctx context.Context, c *telegram.Client, loc tg.InputFileLocationClass, filename string) bool {
	if loc == nil {
		return false
	}
	path := s.AvatarPath(filename)
	_ = os.MkdirAll(filepath.Dir(path), 0o755)
	var buf []byte
	var offset int64
	for {
		res, err := c.API().UploadGetFile(ctx, &tg.UploadGetFileRequest{
			Location: loc,
			Offset:   offset,
			Limit:    64 * 1024,
		})
		if err != nil {
			break
		}
		f, ok := res.(*tg.UploadFile)
		if !ok || len(f.Bytes) == 0 {
			break
		}
		buf = append(buf, f.Bytes...)
		if len(f.Bytes) < 64*1024 || len(buf) > 2*1024*1024 {
			break
		}
		offset += int64(len(f.Bytes))
	}
	if len(buf) == 0 {
		return false
	}
	if err := os.WriteFile(path, buf, 0o644); err != nil {
		return false
	}
	return true
}

func (s *Service) ListDialogs(ctx context.Context) ([]DialogItem, error) {
	c, err := s.getReadyClient()
	if err != nil {
		return nil, err
	}
	res, err := c.API().MessagesGetDialogs(ctx, &tg.MessagesGetDialogsRequest{
		OffsetPeer: &tg.InputPeerEmpty{},
		Limit:      100,
	})
	if err != nil {
		return nil, fmt.Errorf("获取群组列表失败：%v", err)
	}
	added := make(map[string]bool)
	rows, err := s.db.SQL.QueryContext(ctx, `SELECT peer_type, peer_id FROM sources`)
	if err == nil {
		defer rows.Close()
		for rows.Next() {
			var pt string
			var pid int64
			if rows.Scan(&pt, &pid) == nil {
				added[fmt.Sprintf("%s:%d", pt, pid)] = true
			}
		}
	}

	var chats []tg.ChatClass
	switch d := res.(type) {
	case *tg.MessagesDialogs:
		chats = d.Chats
	case *tg.MessagesDialogsSlice:
		chats = d.Chats
	}
	var out []DialogItem
	seen := make(map[string]bool)
	for _, ch := range chats {
		switch v := ch.(type) {
		case *tg.Channel:
			key := fmt.Sprintf("channel:%d", v.ID)
			if seen[key] {
				continue
			}
			seen[key] = true
			kind := "channel"
			if v.Megagroup {
				kind = "supergroup"
			}
			out = append(out, DialogItem{
				PeerType:   "channel",
				PeerID:     v.ID,
				AccessHash: v.AccessHash,
				Title:      v.Title,
				Username:   v.Username,
				Kind:       kind,
				Added:      added[key],
			})
		case *tg.Chat:
			if v.Deactivated {
				continue
			}
			key := fmt.Sprintf("chat:%d", v.ID)
			if seen[key] {
				continue
			}
			seen[key] = true
			out = append(out, DialogItem{
				PeerType: "chat",
				PeerID:   v.ID,
				Title:    v.Title,
				Kind:     "group",
				Added:    added[key],
			})
		}
	}
	return out, nil
}

var inviteRe = regexp.MustCompile(`(?i)(?:https?://)?t\.me/(?:\+|joinchat/)([a-zA-Z0-9_-]+)`)
var userLinkRe = regexp.MustCompile(`(?i)(?:https?://)?t\.me/([a-zA-Z0-9_]+)`)

func (s *Service) AddSourceFromDialog(ctx context.Context, peerType string, peerID, accessHash int64, username, title string) (int64, error) {
	c, err := s.getReadyClient()
	if err != nil {
		return 0, err
	}
	hasAvatar := s.fetchPeerAvatar(ctx, c, peerType, peerID, accessHash)
	ts := util.Now()
	var id int64
	err = s.db.WithTx(ctx, func(tx *sql.Tx) error {
		var existing int64
		qErr := tx.QueryRowContext(ctx, `SELECT id FROM sources WHERE peer_type = ? AND peer_id = ?`, peerType, peerID).Scan(&existing)
		if qErr == nil {
			id = existing
			_, err := tx.ExecContext(ctx,
				`UPDATE sources SET access_hash = ?, username = ?, title = ?, has_avatar = ?, updated_at = ? WHERE id = ?`,
				accessHash, username, title, boolToInt(hasAvatar), ts, id,
			)
			return err
		}
		r, err := tx.ExecContext(ctx,
			`INSERT INTO sources (peer_type, peer_id, access_hash, username, title, has_avatar, enabled, auto_download, created_at, updated_at)
			 VALUES (?, ?, ?, ?, ?, ?, 1, 1, ?, ?)`,
			peerType, peerID, accessHash, username, title, boolToInt(hasAvatar), ts, ts,
		)
		if err != nil {
			return err
		}
		id, _ = r.LastInsertId()
		return nil
	})
	if err != nil {
		return 0, err
	}
	_, _ = s.ActivateSource(ctx, id)
	return id, nil
}

func (s *Service) JoinAndAddSource(ctx context.Context, input string) (int64, error) {
	c, err := s.getReadyClient()
	if err != nil {
		return 0, err
	}
	input = strings.TrimSpace(input)
	if input == "" {
		return 0, errors.New("请输入频道 @username 或邀请链接")
	}

	var peerType, username, title string
	var peerID, accessHash int64

	if m := inviteRe.FindStringSubmatch(input); len(m) == 2 {
		hash := m[1]
		upd, err := c.API().MessagesImportChatInvite(ctx, hash)
		if err != nil {
			if tgerr.Is(err, "USER_ALREADY_PARTICIPANT") {
				chk, err2 := c.API().MessagesCheckChatInvite(ctx, hash)
				if err2 != nil {
					return 0, fmt.Errorf("检查邀请链接失败：%v", err2)
				}
				if al, ok := chk.(*tg.ChatInviteAlready); ok {
					peerType, peerID, accessHash, username, title = extractChatInfo(al.Chat)
				}
			} else {
				return 0, fmt.Errorf("加入邀请链接失败：%v", err)
			}
		} else {
			peerType, peerID, accessHash, username, title = extractChatsFromUpdates(upd)
		}
	} else {
		uname := strings.TrimPrefix(input, "@")
		if m := userLinkRe.FindStringSubmatch(input); len(m) == 2 {
			uname = m[1]
		}
		resolved, err := c.API().ContactsResolveUsername(ctx, &tg.ContactsResolveUsernameRequest{Username: uname})
		if err != nil {
			return 0, fmt.Errorf("找不到频道 @%s：%v", uname, err)
		}
		for _, ch := range resolved.Chats {
			peerType, peerID, accessHash, username, title = extractChatInfo(ch)
			if peerID > 0 {
				break
			}
		}
		if peerType == "channel" && peerID > 0 {
			_, _ = c.API().ChannelsJoinChannel(ctx, &tg.InputChannel{ChannelID: peerID, AccessHash: accessHash})
		}
	}
	if peerID == 0 {
		return 0, errors.New("未能解析出有效的频道或群组")
	}
	return s.AddSourceFromDialog(ctx, peerType, peerID, accessHash, username, title)
}

func extractChatInfo(ch tg.ChatClass) (string, int64, int64, string, string) {
	switch v := ch.(type) {
	case *tg.Channel:
		return "channel", v.ID, v.AccessHash, v.Username, v.Title
	case *tg.Chat:
		return "chat", v.ID, 0, "", v.Title
	}
	return "", 0, 0, "", ""
}

func extractChatsFromUpdates(u any) (string, int64, int64, string, string) {
	switch v := u.(type) {
	case *tg.Updates:
		for _, ch := range v.Chats {
			if pt, pid, ah, un, tt := extractChatInfo(ch); pid > 0 {
				return pt, pid, ah, un, tt
			}
		}
	case *tg.UpdatesCombined:
		for _, ch := range v.Chats {
			if pt, pid, ah, un, tt := extractChatInfo(ch); pid > 0 {
				return pt, pid, ah, un, tt
			}
		}
	}
	return "", 0, 0, "", ""
}

func (s *Service) fetchPeerAvatar(ctx context.Context, c *telegram.Client, peerType string, peerID, accessHash int64) bool {
	filename := fmt.Sprintf("tg_peer_%s_%d.jpg", peerType, peerID)
	var inputPeer tg.InputPeerClass
	var photoID int64
	if peerType == "channel" {
		inputPeer = &tg.InputPeerChannel{ChannelID: peerID, AccessHash: accessHash}
		full, err := c.API().ChannelsGetChannels(ctx, []tg.InputChannelClass{&tg.InputChannel{ChannelID: peerID, AccessHash: accessHash}})
		if err == nil {
			for _, ch := range full.GetChats() {
				if c0, ok := ch.(*tg.Channel); ok {
					if ph, ok := c0.Photo.AsNotEmpty(); ok {
						photoID = ph.PhotoID
					}
				}
			}
		}
	} else {
		inputPeer = &tg.InputPeerChat{ChatID: peerID}
		full, err := c.API().MessagesGetChats(ctx, []int64{peerID})
		if err == nil {
			for _, ch := range full.GetChats() {
				if c0, ok := ch.(*tg.Chat); ok {
					if ph, ok := c0.Photo.AsNotEmpty(); ok {
						photoID = ph.PhotoID
					}
				}
			}
		}
	}
	if photoID == 0 {
		return false
	}
	return s.downloadPhoto(ctx, c, &tg.InputPeerPhotoFileLocation{Peer: inputPeer, PhotoID: photoID}, filename)
}

func inputPeerFor(peerType string, peerID, accessHash int64) tg.InputPeerClass {
	if peerType == "channel" {
		return &tg.InputPeerChannel{ChannelID: peerID, AccessHash: accessHash}
	}
	return &tg.InputPeerChat{ChatID: peerID}
}

func (s *Service) refreshChannelAccessHash(ctx context.Context, c *telegram.Client, sourceID, peerID int64, username string) (int64, bool) {
	if username != "" {
		if resolved, err := c.API().ContactsResolveUsername(ctx, &tg.ContactsResolveUsernameRequest{Username: username}); err == nil {
			for _, ch := range resolved.Chats {
				if v, ok := ch.(*tg.Channel); ok && v.ID == peerID && v.AccessHash != 0 {
					hasAv := s.fetchPeerAvatar(ctx, c, "channel", peerID, v.AccessHash)
					_, _ = s.db.Exec(ctx, `UPDATE sources SET access_hash = ?, has_avatar = MAX(has_avatar, ?), updated_at = ? WHERE id = ?`, v.AccessHash, boolToInt(hasAv), util.Now(), sourceID)
					return v.AccessHash, true
				}
			}
		}
	}
	if dialogs, err := s.ListDialogs(ctx); err == nil {
		for _, d := range dialogs {
			if d.PeerType == "channel" && d.PeerID == peerID && d.AccessHash != 0 {
				hasAv := s.fetchPeerAvatar(ctx, c, "channel", peerID, d.AccessHash)
				_, _ = s.db.Exec(ctx, `UPDATE sources SET access_hash = ?, has_avatar = MAX(has_avatar, ?), updated_at = ? WHERE id = ?`, d.AccessHash, boolToInt(hasAv), util.Now(), sourceID)
				return d.AccessHash, true
			}
		}
	}
	return 0, false
}

func (s *Service) ActivateSource(ctx context.Context, sourceID int64) (int, error) {
	var peerType, username string
	var peerID, accessHash int64
	var activatedAt int64
	var baseline int
	err := s.db.SQL.QueryRowContext(ctx,
		`SELECT peer_type, peer_id, access_hash, username, activated_at, baseline_msg_id FROM sources WHERE id = ?`, sourceID,
	).Scan(&peerType, &peerID, &accessHash, &username, &activatedAt, &baseline)
	if err != nil {
		return 0, errors.New("找不到该频道")
	}
	if activatedAt > 0 {
		return baseline, nil
	}
	c, err := s.getReadyClient()
	if err != nil {
		return 0, err
	}
	hist, err := c.API().MessagesGetHistory(ctx, &tg.MessagesGetHistoryRequest{
		Peer:  inputPeerFor(peerType, peerID, accessHash),
		Limit: 1,
	})
	if err != nil && peerType == "channel" && tgerr.Is(err, "CHANNEL_INVALID") {
		if newAH, ok := s.refreshChannelAccessHash(ctx, c, sourceID, peerID, username); ok {
			accessHash = newAH
			hist, err = c.API().MessagesGetHistory(ctx, &tg.MessagesGetHistoryRequest{
				Peer:  inputPeerFor(peerType, peerID, accessHash),
				Limit: 1,
			})
		}
	}
	if err != nil {
		return 0, fmt.Errorf("读取频道最新消息失败：%v", err)
	}
	latestID := 0
	for _, m := range extractMessages(hist) {
		if m.MsgID > latestID {
			latestID = m.MsgID
		}
	}
	ts := util.Now()
	_, err = s.db.Exec(ctx,
		`UPDATE sources SET baseline_msg_id = ?, last_seen_msg_id = ?, activated_at = ?, scan_cursor = ?, scan_top = ?, updated_at = ? WHERE id = ?`,
		latestID, latestID, ts, latestID+1, latestID, ts, sourceID,
	)
	if err != nil {
		return 0, err
	}
	s.db.LogEvent(ctx, "info", "tg", sourceID, 0, 0, fmt.Sprintf("启用实时监控，分界消息 #%d", latestID))
	return latestID, nil
}

func (s *Service) handleMessage(ctx context.Context, msgClass tg.MessageClass, via string) {
	msg, ok := msgClass.(*tg.Message)
	if !ok {
		return
	}
	var peerType string
	var peerID int64
	switch p := msg.PeerID.(type) {
	case *tg.PeerChannel:
		peerType = "channel"
		peerID = p.ChannelID
	case *tg.PeerChat:
		peerType = "chat"
		peerID = p.ChatID
	default:
		return
	}
	var sourceID int64
	var enabled, activatedAt int64
	err := s.db.SQL.QueryRowContext(ctx,
		`SELECT id, enabled, activated_at FROM sources WHERE peer_type = ? AND peer_id = ?`, peerType, peerID,
	).Scan(&sourceID, &enabled, &activatedAt)
	if err != nil || enabled == 0 || activatedAt == 0 {
		return
	}
	post := toPost(msg)
	if s.ingestFn != nil {
		_, _ = s.ingestFn(ctx, sourceID, []Post{post}, via, true)
	}
}

func toPost(m *tg.Message) Post {
	var links []string
	for _, ent := range m.Entities {
		if u, ok := ent.(*tg.MessageEntityTextURL); ok && strings.HasPrefix(u.URL, "http") {
			links = append(links, u.URL)
		}
	}
	return Post{
		MsgID:  m.ID,
		Text:   m.Message,
		Links:  links,
		DateTS: int64(m.Date),
	}
}

func extractMessages(res tg.MessagesMessagesClass) []Post {
	var raw []tg.MessageClass
	switch v := res.(type) {
	case *tg.MessagesMessages:
		raw = v.Messages
	case *tg.MessagesMessagesSlice:
		raw = v.Messages
	case *tg.MessagesChannelMessages:
		raw = v.Messages
	}
	var out []Post
	for _, item := range raw {
		if m, ok := item.(*tg.Message); ok {
			out = append(out, toPost(m))
		}
	}
	return out
}

func (s *Service) reconcileAll(ctx context.Context, c *telegram.Client) {
	s.mu.Lock()
	s.lastReconcile = util.Now()
	s.mu.Unlock()

	rows, err := s.db.SQL.QueryContext(ctx,
		`SELECT id, peer_type, peer_id, access_hash, last_seen_msg_id FROM sources WHERE enabled = 1 AND activated_at > 0`,
	)
	if err != nil {
		return
	}
	type srcRow struct {
		id         int64
		peerType   string
		peerID     int64
		accessHash int64
		watermark  int
	}
	var list []srcRow
	for rows.Next() {
		var r srcRow
		if rows.Scan(&r.id, &r.peerType, &r.peerID, &r.accessHash, &r.watermark) == nil {
			list = append(list, r)
		}
	}
	rows.Close()

	for _, r := range list {
		if ctx.Err() != nil {
			return
		}
		if r.watermark <= 0 {
			continue
		}
		peer := inputPeerFor(r.peerType, r.peerID, r.accessHash)
		hist, err := c.API().MessagesGetHistory(ctx, &tg.MessagesGetHistoryRequest{Peer: peer, Limit: 1})
		if err != nil {
			continue
		}
		newest := r.watermark
		for _, p := range extractMessages(hist) {
			if p.MsgID > newest {
				newest = p.MsgID
			}
		}
		wm := r.watermark
		for wm < newest && ctx.Err() == nil {
			upper := wm + ReconcileWindow
			if upper > newest {
				upper = newest
			}
			batch, err := c.API().MessagesGetHistory(ctx, &tg.MessagesGetHistoryRequest{
				Peer:  peer,
				MinID: wm,
				MaxID: upper + 1,
				Limit: ReconcileWindow,
			})
			if err != nil {
				break
			}
			posts := extractMessages(batch)
			if len(posts) > 0 && s.ingestFn != nil {
				_, _ = s.ingestFn(ctx, r.id, posts, "reconcile", true)
			}
			if s.watermarkFn != nil {
				_ = s.watermarkFn(ctx, r.id, upper)
			}
			wm = upper
		}
	}
}

func (s *Service) resumeScans(ctx context.Context) {
	rows, err := s.db.SQL.QueryContext(ctx, `SELECT id FROM sources WHERE scan_status = 'running'`)
	if err != nil {
		return
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if rows.Scan(&id) == nil {
			ids = append(ids, id)
		}
	}
	rows.Close()
	for _, id := range ids {
		_ = s.StartScan(ctx, id)
	}
}

func (s *Service) StartScan(parent context.Context, sourceID int64) error {
	if _, err := s.ActivateSource(parent, sourceID); err != nil {
		return err
	}
	var status string
	err := s.db.SQL.QueryRowContext(parent, `SELECT scan_status FROM sources WHERE id = ?`, sourceID).Scan(&status)
	if err != nil {
		return err
	}
	if status == "done" {
		return nil
	}
	ts := util.Now()
	_, err = s.db.Exec(parent,
		`UPDATE sources SET scan_status = 'running', scan_started_at = CASE WHEN scan_started_at = 0 THEN ? ELSE scan_started_at END, scan_note = '', updated_at = ? WHERE id = ?`,
		ts, ts, sourceID,
	)
	if err != nil {
		return err
	}
	s.scanMu.Lock()
	if _, exists := s.scanCancels[sourceID]; !exists {
		scanCtx, cancel := context.WithCancel(context.Background())
		s.scanCancels[sourceID] = cancel
		go s.scanLoop(scanCtx, sourceID)
	}
	s.scanMu.Unlock()
	s.db.LogEvent(parent, "info", "scan", sourceID, 0, 0, "开始历史全量扫描")
	return nil
}

func (s *Service) PauseScan(ctx context.Context, sourceID int64) error {
	s.scanMu.Lock()
	if cancel, ok := s.scanCancels[sourceID]; ok {
		cancel()
		delete(s.scanCancels, sourceID)
	}
	s.scanMu.Unlock()
	_, err := s.db.Exec(ctx, `UPDATE sources SET scan_status = 'paused', updated_at = ? WHERE id = ? AND scan_status = 'running'`, util.Now(), sourceID)
	return err
}

func (s *Service) scanLoop(ctx context.Context, sourceID int64) {
	defer func() {
		s.scanMu.Lock()
		delete(s.scanCancels, sourceID)
		s.scanMu.Unlock()
	}()

	for ctx.Err() == nil {
		var status, peerType, username string
		var peerID, accessHash int64
		var cursor, hasAvatar int
		err := s.db.SQL.QueryRowContext(ctx,
			`SELECT scan_status, peer_type, peer_id, access_hash, username, scan_cursor, has_avatar FROM sources WHERE id = ?`, sourceID,
		).Scan(&status, &peerType, &peerID, &accessHash, &username, &cursor, &hasAvatar)
		if err != nil || status != "running" {
			return
		}
		c, err := s.getReadyClient()
		if err != nil {
			_, _ = s.db.Exec(ctx, `UPDATE sources SET scan_status = 'paused', scan_note = ?, updated_at = ? WHERE id = ?`, err.Error(), util.Now(), sourceID)
			return
		}
		if hasAvatar == 0 && accessHash != 0 {
			if s.fetchPeerAvatar(ctx, c, peerType, peerID, accessHash) {
				_, _ = s.db.Exec(ctx, `UPDATE sources SET has_avatar = 1, updated_at = ? WHERE id = ?`, util.Now(), sourceID)
			}
		}

		res, err := c.API().MessagesGetHistory(ctx, &tg.MessagesGetHistoryRequest{
			Peer:     inputPeerFor(peerType, peerID, accessHash),
			OffsetID: cursor,
			Limit:    ScanBatch,
		})
		if err != nil && peerType == "channel" && tgerr.Is(err, "CHANNEL_INVALID") {
			if newAH, ok := s.refreshChannelAccessHash(ctx, c, sourceID, peerID, username); ok {
				res, err = c.API().MessagesGetHistory(ctx, &tg.MessagesGetHistoryRequest{
					Peer:     inputPeerFor(peerType, peerID, newAH),
					OffsetID: cursor,
					Limit:    ScanBatch,
				})
			}
		}
		if err != nil {
			if d, ok := tgerr.AsFloodWait(err); ok {
				wait := d + time.Duration(FloodPadSec)*time.Second
				_, _ = s.db.Exec(ctx, `UPDATE sources SET scan_note = ?, updated_at = ? WHERE id = ?`, fmt.Sprintf("Telegram 限流，等待 %d 秒", int(d.Seconds())), util.Now(), sourceID)
				select {
				case <-ctx.Done():
					return
				case <-time.After(wait):
					continue
				}
			}
			_, _ = s.db.Exec(ctx, `UPDATE sources SET scan_status = 'paused', scan_note = ?, updated_at = ? WHERE id = ?`, err.Error(), util.Now(), sourceID)
			return
		}

		posts := extractMessages(res)
		if len(posts) == 0 {
			ts := util.Now()
			_, _ = s.db.Exec(ctx,
				`UPDATE sources SET scan_status = 'done', scan_finished_at = ?, scan_note = '', updated_at = ? WHERE id = ?`,
				ts, ts, sourceID,
			)
			s.db.LogEvent(ctx, "info", "scan", sourceID, 0, 0, "历史扫描完成")
			return
		}

		minID := posts[0].MsgID
		for _, p := range posts {
			if p.MsgID < minID {
				minID = p.MsgID
			}
		}
		summary, err := s.ingestFn(ctx, sourceID, posts, "scan", false)
		if err != nil {
			_, _ = s.db.Exec(ctx, `UPDATE sources SET scan_status = 'paused', scan_note = ?, updated_at = ? WHERE id = ?`, err.Error(), util.Now(), sourceID)
			return
		}
		ts := util.Now()
		_, _ = s.db.Exec(ctx,
			`UPDATE sources SET scan_cursor = ?, scan_oldest = ?, scan_scanned = scan_scanned + ?, scan_found = scan_found + ?, scan_note = '', updated_at = ? WHERE id = ?`,
			minID, minID, len(posts), summary.New, ts, sourceID,
		)

		interval := s.cfg.GetFloat("scan_batch_interval_sec")
		if interval < 0.2 {
			interval = 0.2
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Duration(interval * float64(time.Second))):
		}
	}
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
