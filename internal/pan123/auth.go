package pan123

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	qrcode "github.com/skip2/go-qrcode"

	"flux123/internal/util"
)

const (
	LoginBase = "https://user.123pan.cn/api"
	QRPageURL = "https://yun.123pan.cn/wx-app-login.html"
)

type LoginError struct {
	Code    any
	Message string
	Verify  bool
}

func (e *LoginError) Error() string {
	return fmt.Sprintf("[%v] %s", e.Code, e.Message)
}

type AuthClient struct {
	baseURL string
	http    *http.Client
}

func NewAuthClient() *AuthClient {
	return &AuthClient{
		baseURL: LoginBase,
		http:    &http.Client{Timeout: 20 * time.Second},
	}
}

func (a *AuthClient) doJSON(ctx context.Context, method, path string, body any) (int, map[string]any, error) {
	var rdr io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, a.baseURL+"/"+strings.TrimLeft(path, "/"), rdr)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Accept", "application/json, text/plain, */*")
	if body != nil {
		req.Header.Set("Content-Type", "application/json;charset=UTF-8")
	}
	resp, err := a.http.Do(req)
	if err != nil {
		return 0, nil, &LoginError{Code: "network", Message: fmt.Sprintf("连接登录服务失败：%v", err)}
	}
	defer resp.Body.Close()

	var parsed map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return resp.StatusCode, nil, &LoginError{Code: resp.StatusCode, Message: fmt.Sprintf("登录服务返回异常（HTTP %d）", resp.StatusCode)}
	}
	return resp.StatusCode, parsed, nil
}

type QRSession struct {
	UniID   string
	URL     string
	DataURI string
}

func (a *AuthClient) QRGenerate(ctx context.Context) (*QRSession, error) {
	status, body, err := a.doJSON(ctx, http.MethodGet, "user/qr-code/generate", nil)
	if err != nil {
		return nil, err
	}
	code := intFromAny(body["code"])
	if status != 200 || code != 0 {
		return nil, &LoginError{Code: body["code"], Message: strFromAny(body["message"], "生成二维码失败")}
	}
	data, _ := body["data"].(map[string]any)
	uniID := strFromAny(data["uniID"], "")
	if uniID == "" {
		return nil, &LoginError{Code: "qr", Message: "生成二维码失败：没有返回 uniID"}
	}
	pageURL := strFromAny(data["url"], QRPageURL)
	content := fmt.Sprintf("%s?env=production&uniID=%s&source=123pan&type=login", pageURL, url.QueryEscape(uniID))
	png, err := qrcode.Encode(content, qrcode.Medium, 256)
	if err != nil {
		return nil, err
	}
	return &QRSession{
		UniID:   uniID,
		URL:     pageURL,
		DataURI: "data:image/png;base64," + base64.StdEncoding.EncodeToString(png),
	}, nil
}

type QRPollResult struct {
	Code        int
	LoginStatus int
	Token       string
}

func (a *AuthClient) QRResult(ctx context.Context, uniID string, remember bool) (*QRPollResult, error) {
	rem := "false"
	if remember {
		rem = "true"
	}
	path := fmt.Sprintf("user/qr-code/result?uniID=%s&remember=%s&gray=true", url.QueryEscape(uniID), rem)
	status, body, err := a.doJSON(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	code := intFromAny(body["code"])
	if status != 200 || (code != 0 && code != 200) {
		return nil, &LoginError{Code: body["code"], Message: strFromAny(body["message"], "查询扫码结果失败")}
	}
	data, _ := body["data"].(map[string]any)
	return &QRPollResult{
		Code:        code,
		LoginStatus: intFromAny(data["loginStatus"]),
		Token:       strFromAny(data["token"], ""),
	}, nil
}

func (a *AuthClient) SignInPassword(ctx context.Context, account, password string, remember bool) (string, error) {
	kind := util.AccountKind(account)
	if kind == "" {
		return "", &LoginError{Code: "account", Message: "账号格式不对：手机号需为 1 开头的 11 位数字，或有效的邮箱"}
	}
	encPass, err := util.RSAEncrypt(password)
	if err != nil {
		return "", err
	}
	payload := map[string]any{
		"password": encPass,
		"remember": remember,
		"gray":     true,
	}
	if kind == "phone" {
		compact := strings.ReplaceAll(strings.ReplaceAll(account, " ", ""), "\t", "")
		encAcc, err := util.RSAEncrypt(compact)
		if err != nil {
			return "", err
		}
		payload["passport"] = encAcc
		payload["type"] = 1
	} else {
		encAcc, err := util.RSAEncrypt(strings.TrimSpace(account))
		if err != nil {
			return "", err
		}
		payload["mail"] = encAcc
		payload["type"] = 2
		payload["operateType"] = 2
	}
	_, body, err := a.doJSON(ctx, http.MethodPost, "user/sign_in", payload)
	if err != nil {
		return "", err
	}
	code := intFromAny(body["code"])
	data, _ := body["data"].(map[string]any)
	if code == 200 {
		if tok := strFromAny(data["token"], ""); tok != "" {
			return tok, nil
		}
	}
	if code == 11000 {
		return "", &LoginError{Code: 11000, Verify: true, Message: "该账号被要求安全验证（需要滑块），请改用扫码登录或粘贴 token"}
	}
	return "", &LoginError{Code: body["code"], Message: strFromAny(body["message"], "登录失败")}
}

func intFromAny(v any) int {
	switch x := v.(type) {
	case float64:
		return int(x)
	case int:
		return x
	case int64:
		return int(x)
	default:
		return 0
	}
}

func int64FromAny(v any) int64 {
	switch x := v.(type) {
	case float64:
		return int64(x)
	case int:
		return int64(x)
	case int64:
		return x
	default:
		return 0
	}
}

func floatFromAny(v any) float64 {
	switch x := v.(type) {
	case float64:
		return x
	case int:
		return float64(x)
	case int64:
		return float64(x)
	default:
		return 0
	}
}

func boolFromAny(v any) bool {
	b, _ := v.(bool)
	return b
}

func strFromAny(v any, fallback string) string {
	if s, ok := v.(string); ok && s != "" {
		return s
	}
	return fallback
}
