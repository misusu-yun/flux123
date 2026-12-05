package pan123

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const DriveBase = "https://api.123278.com/b/api"

type ErrorKind int

const (
	ErrUnknown ErrorKind = iota
	ErrUnauthorized
	ErrRateLimited
	ErrTransient
	ErrPermanent
)

type PanError struct {
	Kind    ErrorKind
	Code    any
	Message string
	Counts  bool // 是否计入单条磁力的失败次数
}

func (e *PanError) Error() string {
	return fmt.Sprintf("[%v] %s", e.Code, e.Message)
}

func IsKind(err error, k ErrorKind) bool {
	var pe *PanError
	return errors.As(err, &pe) && pe.Kind == k
}

// 123 任务状态
const (
	TaskDownloading = 0
	TaskError       = 1
	TaskSuccess     = 2
	TaskRetrying    = 3
	TaskWaiting     = 4
)

var (
	StatusActive = []int{TaskDownloading, TaskRetrying, TaskWaiting, TaskError}
	StatusDone   = []int{TaskSuccess}
	StatusAll    = []int{TaskDownloading, TaskError, TaskSuccess, TaskRetrying, TaskWaiting}
)

type Client struct {
	baseURL string
	http    *http.Client
}

func NewClient() *Client {
	return NewClientWithBaseURL(DriveBase, &http.Client{Timeout: 20 * time.Second})
}

func NewClientWithBaseURL(baseURL string, hc *http.Client) *Client {
	if hc == nil {
		hc = &http.Client{Timeout: 20 * time.Second}
	}
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		http:    hc,
	}
}

func (c *Client) request(ctx context.Context, token, method, path string, body any, query url.Values) (any, error) {
	fullURL := c.baseURL + "/" + strings.TrimLeft(path, "/")
	if len(query) > 0 {
		fullURL += "?" + query.Encode()
	}
	var rdr io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, fullURL, rdr)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json, text/plain, */*")
	req.Header.Set("Content-Type", "application/json;charset=UTF-8")
	req.Header.Set("platform", "web")
	req.Header.Set("App-Version", "3")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, &PanError{Kind: ErrTransient, Code: "network", Message: fmt.Sprintf("请求 123 接口失败：%v", err), Counts: false}
	}
	defer resp.Body.Close()

	if resp.StatusCode == 401 {
		return nil, &PanError{Kind: ErrUnauthorized, Code: 401, Message: "登录已失效，请重新登录", Counts: false}
	}
	if resp.StatusCode == 429 {
		return nil, &PanError{Kind: ErrRateLimited, Code: 429, Message: "操作频繁，请稍后重试", Counts: false}
	}
	if resp.StatusCode >= 500 || resp.StatusCode == 403 {
		return nil, &PanError{Kind: ErrTransient, Code: resp.StatusCode, Message: fmt.Sprintf("123 接口异常（HTTP %d）", resp.StatusCode), Counts: false}
	}

	var parsed struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Data    any    `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return nil, &PanError{Kind: ErrTransient, Code: "parse", Message: fmt.Sprintf("123 返回无法解析（HTTP %d）", resp.StatusCode), Counts: false}
	}
	if parsed.Code != 0 {
		msg := parsed.Message
		if msg == "" {
			msg = "接口返回错误"
		}
		switch parsed.Code {
		case 401:
			return nil, &PanError{Kind: ErrUnauthorized, Code: 401, Message: "登录已失效，请重新登录", Counts: false}
		case 429, -5:
			return nil, &PanError{Kind: ErrRateLimited, Code: parsed.Code, Message: msg, Counts: false}
		default:
			if strings.Contains(msg, "频繁") {
				return nil, &PanError{Kind: ErrRateLimited, Code: parsed.Code, Message: msg, Counts: false}
			}
			return nil, &PanError{Kind: ErrUnknown, Code: parsed.Code, Message: msg, Counts: true}
		}
	}
	return parsed.Data, nil
}

type ResolveFile struct {
	ID       int64  `json:"id"`
	FileType int    `json:"file_type"`
	Name     string `json:"name"`
	Size     int64  `json:"size"`
}

type ResolveResource struct {
	ID     int64         `json:"id"`
	Result int           `json:"result"`
	ErrMsg string        `json:"err_msg"`
	Name   string        `json:"name"`
	Size   int64         `json:"size"`
	Files  []ResolveFile `json:"files"`
}

func (c *Client) Resolve(ctx context.Context, token, rawURL string) ([]ResolveResource, error) {
	rCtx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	data, err := c.request(rCtx, token, http.MethodPost, "v2/offline_download/task/resolve", map[string]any{"urls": rawURL}, nil)
	if err != nil {
		return nil, err
	}
	m, _ := data.(map[string]any)
	rawList, _ := json.Marshal(m["list"])
	var out []ResolveResource
	_ = json.Unmarshal(rawList, &out)
	return out, nil
}

func (c *Client) ResourcesList(ctx context.Context, token string, resourceID, parentID int64) ([]ResolveFile, error) {
	q := url.Values{}
	q.Set("resourceId", fmt.Sprintf("%d", resourceID))
	q.Set("parentId", fmt.Sprintf("%d", parentID))
	data, err := c.request(ctx, token, http.MethodGet, "v2/offline_download/task/resources/list", nil, q)
	if err != nil {
		return nil, err
	}
	m, _ := data.(map[string]any)
	rawFiles, _ := json.Marshal(m["files"])
	var out []ResolveFile
	_ = json.Unmarshal(rawFiles, &out)
	return out, nil
}

func (c *Client) SelectAllFiles(ctx context.Context, token string, res ResolveResource) ([]int64, error) {
	var ids, folders []int64
	seen := make(map[int64]bool)
	for _, f := range res.Files {
		if f.ID == 0 {
			continue
		}
		if f.FileType == 1 {
			folders = append(folders, f.ID)
		} else if !seen[f.ID] {
			seen[f.ID] = true
			ids = append(ids, f.ID)
		}
	}
	for i, fid := range folders {
		if i >= 50 {
			break
		}
		files, err := c.ResourcesList(ctx, token, res.ID, fid)
		if err != nil {
			return nil, err
		}
		for _, f := range files {
			if f.ID != 0 && f.FileType != 1 && !seen[f.ID] {
				seen[f.ID] = true
				ids = append(ids, f.ID)
			}
		}
	}
	return ids, nil
}

type SubmitTask struct {
	TaskID  int64  `json:"task_id"`
	Result  *int   `json:"result"`
	Message string `json:"message"`
}

type SubmitItem struct {
	ResourceID int64   `json:"resource_id"`
	FileIDs    []int64 `json:"select_file_id"`
}

func (c *Client) SubmitBatch(ctx context.Context, token string, items []SubmitItem, uploadDir int64) ([]SubmitTask, error) {
	body := map[string]any{
		"resource_list": items,
	}
	if uploadDir > 0 {
		body["upload_dir"] = uploadDir
	}
	data, err := c.request(ctx, token, http.MethodPost, "v2/offline_download/task/submit", body, nil)
	if err != nil {
		return nil, err
	}
	m, _ := data.(map[string]any)
	rawList, _ := json.Marshal(m["task_list"])
	var out []SubmitTask
	_ = json.Unmarshal(rawList, &out)
	return out, nil
}

func (c *Client) Submit(ctx context.Context, token string, resourceID int64, fileIDs []int64, uploadDir int64) ([]SubmitTask, error) {
	return c.SubmitBatch(ctx, token, []SubmitItem{{ResourceID: resourceID, FileIDs: fileIDs}}, uploadDir)
}

type TaskItem struct {
	TaskID     int64   `json:"task_id"`
	Name       string  `json:"name"`
	Size       int64   `json:"size"`
	Downloaded int64   `json:"downloaded"`
	Progress   float64 `json:"progress"`
	Speed      int64   `json:"speed"`
	Status     int     `json:"status"`
	FailReason string  `json:"fail_reason"`
}

type TaskListResp struct {
	List   []TaskItem `json:"list"`
	Speed  int64      `json:"speed"`
	Status int        `json:"status"`
}

func (c *Client) TaskList(ctx context.Context, token string, statusArr []int, page, pageSize int) (*TaskListResp, error) {
	data, err := c.request(ctx, token, http.MethodPost, "offline_download/task/list", map[string]any{
		"current_page": page,
		"page_size":    pageSize,
		"status_arr":   statusArr,
	}, nil)
	if err != nil {
		return nil, err
	}
	raw, _ := json.Marshal(data)
	var out TaskListResp
	_ = json.Unmarshal(raw, &out)
	return &out, nil
}

func (c *Client) TaskAbort(ctx context.Context, token string, taskIDs []int64, isAbort bool) error {
	_, err := c.request(ctx, token, http.MethodPost, "offline_download/task/abort", map[string]any{
		"all":      false,
		"is_abort": isAbort,
		"task_ids": taskIDs,
	}, nil)
	return err
}

func (c *Client) TaskDelete(ctx context.Context, token string, taskIDs []int64) error {
	_, err := c.request(ctx, token, http.MethodPost, "offline_download/task/delete", map[string]any{
		"task_ids": taskIDs,
	}, nil)
	return err
}

type UserInfo struct {
	UID            int64  `json:"uid"`
	Nickname       string `json:"nickname"`
	Avatar         string `json:"avatar"`
	VIP            bool   `json:"vip"`
	SpacePermanent int64  `json:"space_total"`
	SpaceUsed      int64  `json:"space_used"`
}

func (c *Client) UserInfo(ctx context.Context, token string) (*UserInfo, error) {
	data, err := c.request(ctx, token, http.MethodGet, "user/info", nil, nil)
	if err != nil {
		return nil, err
	}
	m, _ := data.(map[string]any)
	uid := int64FromAny(m["UID"])
	nick := strFromAny(m["Nickname"], strFromAny(m["NickName"], strFromAny(m["UserName"], "")))
	if nick == "" && uid > 0 {
		nick = fmt.Sprintf("UID %d", uid)
	}
	avatar := strFromAny(m["HeadImage"], strFromAny(m["Avatar"], strFromAny(m["headImage"], "")))
	return &UserInfo{
		UID:            uid,
		Nickname:       nick,
		Avatar:         avatar,
		VIP:            boolFromAny(m["Vip"]),
		SpacePermanent: int64FromAny(m["SpacePermanent"]),
		SpaceUsed:      int64FromAny(m["SpaceUsed"]),
	}, nil
}

func (c *Client) OfflineConfig(ctx context.Context, token string) (int, error) {
	data, err := c.request(ctx, token, http.MethodPost, "config/get", map[string]any{"business_key": "OfflineDownload"}, nil)
	if err != nil {
		return 10, err
	}
	m, _ := data.(map[string]any)
	od, _ := m["OfflineDownload"].(map[string]any)
	maxRun := intFromAny(od["max_run_task_num"])
	if maxRun <= 0 {
		maxRun = 10
	}
	return maxRun, nil
}
