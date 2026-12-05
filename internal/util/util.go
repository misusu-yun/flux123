package util

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base32"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const Pan123LoginPublicKey = `-----BEGIN PUBLIC KEY-----
MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAsnhu3abShvzh4gRWdHEK
BDzpZ1riNxyVxWbeNAWQQXPgSJ+Y6FXhj4zUcbzKrvvz1pUArEi3MFZHcHl7GO2E
YY2YecNOUkIuK5I6VsLR3Giz+tgevRMyTGssTZ54FU/HFP7I8pFpOMyuhRvi3aX4
Os+bZxzYhgExI+ZIA68BBw30Z4latsXxDi7DZktd9l8RSJkwWLnBJpsniSoc3nrd
6D6tmFKdfwMGFbcBdeAkw1P4XIe9eIkqyF+2HMAAKwnHREMIKAp1YhrtH8MKXhbf
wje0QTHsqoyWpQ+RBiHZNd1HYQ6ETTA/2tTRARTq+u0ol2H5uy/Tu/dH6+hEbSx+
gQIDAQAB
-----END PUBLIC KEY-----`

var (
	phoneRe = regexp.MustCompile(`^1\d{10}$`)
	emailRe = regexp.MustCompile(`(?i)^[a-z0-9][\w.-]*@[a-z0-9][a-z0-9.-]*\.[a-z]{2,}$`)
	sizeRe  = regexp.MustCompile(`(?i)([\d.]+)\s*(KIB|MIB|GIB|TIB|KB|MB|GB|TB|K|M|G|T)`)
	hex40Re = regexp.MustCompile(`^[0-9a-f]{40}$`)
	b32Re   = regexp.MustCompile(`^[a-z2-7]{32}$`)
)

func Now() int64 {
	return time.Now().Unix()
}

func JwtExp(token string) int64 {
	parts := strings.Split(strings.TrimSpace(token), ".")
	if len(parts) != 3 {
		return 0
	}
	payload := parts[1]
	if m := len(payload) % 4; m != 0 {
		payload += strings.Repeat("=", 4-m)
	}
	raw, err := base64.URLEncoding.DecodeString(payload)
	if err != nil {
		return 0
	}
	var obj struct {
		Exp int64 `json:"exp"`
	}
	if err := json.Unmarshal(raw, &obj); err != nil {
		return 0
	}
	return obj.Exp
}

func ParseSize(text string) int64 {
	if text == "" {
		return 0
	}
	cleaned := strings.ReplaceAll(text, " ", "")
	m := sizeRe.FindStringSubmatch(cleaned)
	if len(m) < 3 {
		return 0
	}
	val, err := strconv.ParseFloat(m[1], 64)
	if err != nil {
		return 0
	}
	unit := strings.ToUpper(m[2])
	var mult float64
	if strings.HasSuffix(unit, "IB") {
		switch unit[0] {
		case 'K':
			mult = 1024
		case 'M':
			mult = 1024 * 1024
		case 'G':
			mult = 1024 * 1024 * 1024
		case 'T':
			mult = 1024 * 1024 * 1024 * 1024
		}
	} else {
		switch unit[0] {
		case 'K':
			mult = 1e3
		case 'M':
			mult = 1e6
		case 'G':
			mult = 1e9
		case 'T':
			mult = 1e12
		}
	}
	return int64(val * mult)
}

func NormalizeInfoHash(value string) string {
	v := strings.ToLower(strings.TrimSpace(value))
	if hex40Re.MatchString(v) {
		return v
	}
	if b32Re.MatchString(v) {
		raw, err := base32.StdEncoding.DecodeString(strings.ToUpper(v))
		if err != nil {
			return ""
		}
		return hex.EncodeToString(raw)
	}
	return ""
}

func MaskSecret(value string) string {
	if value == "" {
		return ""
	}
	r := []rune(value)
	if len(r) <= 8 {
		return strings.Repeat("*", len(r))
	}
	return string(r[:4]) + "…" + string(r[len(r)-4:])
}

func RSAEncrypt(plaintext string) (string, error) {
	block, _ := pem.Decode([]byte(Pan123LoginPublicKey))
	if block == nil {
		return "", errors.New("invalid rsa public key pem")
	}
	pubAny, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return "", err
	}
	pub, ok := pubAny.(*rsa.PublicKey)
	if !ok {
		return "", errors.New("not an rsa public key")
	}
	cipher, err := rsa.EncryptPKCS1v15(rand.Reader, pub, []byte(plaintext))
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(cipher), nil
}

func AccountKind(account string) string {
	compact := strings.ReplaceAll(strings.ReplaceAll(account, " ", ""), "\t", "")
	if phoneRe.MatchString(compact) {
		return "phone"
	}
	if emailRe.MatchString(strings.TrimSpace(account)) {
		return "email"
	}
	return ""
}

func TruncateRunes(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	return string(r[:max])
}
