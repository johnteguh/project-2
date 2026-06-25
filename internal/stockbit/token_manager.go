package stockbit

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

const refreshURL = "https://exodus.stockbit.com/login/refresh"

type TokenStore struct {
	AccessToken      string `json:"access_token"`
	RefreshToken     string `json:"refresh_token"`
	AccessExpiredAt  string `json:"access_expired_at,omitempty"`
	RefreshExpiredAt string `json:"refresh_expired_at,omitempty"`
	UserAgent        string `json:"user_agent,omitempty"`
}

type TokenManager struct {
	mu       sync.Mutex
	path     string
	fallback TokenStore
	current  TokenStore
	client   *http.Client
}

func NewTokenManager(path string, fallbackAccess string, fallbackRefresh string, fallbackUA string) *TokenManager {
	return &TokenManager{
		path: path,
		fallback: TokenStore{
			AccessToken:  fallbackAccess,
			RefreshToken: fallbackRefresh,
			UserAgent:    fallbackUA,
		},
		client: &http.Client{Timeout: 20 * time.Second},
	}
}

func (tm *TokenManager) Load() error {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	var st TokenStore

	if tm.path != "" {
		b, err := os.ReadFile(tm.path)
		if err == nil && len(bytes.TrimSpace(b)) > 0 {
			if err := json.Unmarshal(b, &st); err != nil {
				return fmt.Errorf("parse token file: %w", err)
			}
		}
	}

	if st.AccessToken == "" {
		st.AccessToken = tm.fallback.AccessToken
	}
	if st.RefreshToken == "" {
		st.RefreshToken = tm.fallback.RefreshToken
	}
	if st.UserAgent == "" {
		st.UserAgent = tm.fallback.UserAgent
	}

	if st.AccessToken == "" {
		return fmt.Errorf("access token kosong")
	}

	tm.normalizeExpiryLocked(&st)
	tm.current = st
	return nil
}

func (tm *TokenManager) AccessToken() string {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	return tm.current.AccessToken
}

func (tm *TokenManager) RefreshToken() string {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	return tm.current.RefreshToken
}

func (tm *TokenManager) UserAgent() string {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if tm.current.UserAgent != "" {
		return tm.current.UserAgent
	}
	return "Mozilla/5.0"
}

func (tm *TokenManager) UID() (string, bool) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	uid, _, ok := ParseJWT(tm.current.AccessToken)
	return uid, ok
}

func (tm *TokenManager) EnsureValid(ctx context.Context) error {
	tm.mu.Lock()
	needRefresh := tm.accessExpiringSoonLocked(5 * time.Minute)
	hasRefresh := tm.current.RefreshToken != ""
	tm.mu.Unlock()

	if needRefresh && hasRefresh {
		return tm.Refresh(ctx)
	}
	return nil
}

func (tm *TokenManager) Refresh(ctx context.Context) error {
	tm.mu.Lock()
	refreshToken := tm.current.RefreshToken
	ua := tm.current.UserAgent
	tm.mu.Unlock()

	if refreshToken == "" {
		return fmt.Errorf("refresh token kosong")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, refreshURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+refreshToken)
	if ua != "" {
		req.Header.Set("User-Agent", ua)
	}

	res, err := tm.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()

	body, _ := io.ReadAll(res.Body)
	if res.StatusCode != 200 {
		return fmt.Errorf("refresh http %d: %s", res.StatusCode, string(body))
	}

	var out struct {
		Data struct {
			Access  any `json:"access"`
			Refresh any `json:"refresh"`
		} `json:"data"`
		Message string `json:"message"`
	}

	if err := json.Unmarshal(body, &out); err != nil {
		return err
	}

	accessToken, accessExp := extractTokenAndExpiry(out.Data.Access)
	refreshTokenNew, refreshExp := extractTokenAndExpiry(out.Data.Refresh)

	if accessToken == "" {
		return fmt.Errorf("refresh response missing access token")
	}
	if refreshTokenNew == "" {
		refreshTokenNew = refreshToken
	}

	tm.mu.Lock()
	tm.current.AccessToken = accessToken
	tm.current.RefreshToken = refreshTokenNew
	if accessExp != "" {
		tm.current.AccessExpiredAt = accessExp
	}
	if refreshExp != "" {
		tm.current.RefreshExpiredAt = refreshExp
	}
	tm.normalizeExpiryLocked(&tm.current)
	st := tm.current
	tm.mu.Unlock()

	return tm.SaveStore(st)
}

func (tm *TokenManager) SaveStore(st TokenStore) error {
	if tm.path == "" {
		return nil
	}
	b, _ := json.MarshalIndent(st, "", "  ")
	return os.WriteFile(tm.path, b, 0600)
}

func (tm *TokenManager) accessExpiringSoonLocked(buffer time.Duration) bool {
	if tm.current.AccessExpiredAt == "" {
		_, exp, ok := ParseJWT(tm.current.AccessToken)
		if !ok || exp.IsZero() {
			return false
		}
		return time.Until(exp) < buffer
	}

	t, err := parseTime(tm.current.AccessExpiredAt)
	if err != nil {
		return false
	}
	return time.Until(t) < buffer
}

func (tm *TokenManager) normalizeExpiryLocked(st *TokenStore) {
	if st.AccessExpiredAt == "" && st.AccessToken != "" {
		_, exp, ok := ParseJWT(st.AccessToken)
		if ok && !exp.IsZero() {
			st.AccessExpiredAt = exp.UTC().Format(time.RFC3339)
		}
	}
	if st.RefreshExpiredAt == "" && st.RefreshToken != "" {
		_, exp, ok := ParseJWT(st.RefreshToken)
		if ok && !exp.IsZero() {
			st.RefreshExpiredAt = exp.UTC().Format(time.RFC3339)
		}
	}
}

func parseTime(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, fmt.Errorf("empty time")
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t, nil
	}
	if t, err := time.Parse("2006-01-02T15:04:05Z07:00", s); err == nil {
		return t, nil
	}
	return time.Parse("2006-01-02 15:04:05", s)
}

func extractTokenAndExpiry(v any) (token string, expiredAt string) {
	switch x := v.(type) {
	case string:
		x = strings.TrimSpace(x)
		if x == "" {
			return "", ""
		}

		// Kadang formatnya JSON string:
		// "{\"token\":\"...\",\"expired_at\":\"...\"}"
		if strings.HasPrefix(x, "{") {
			var m map[string]any
			if err := json.Unmarshal([]byte(x), &m); err == nil {
				return extractTokenAndExpiry(m)
			}
		}
		return x, ""

	case map[string]any:
		for _, k := range []string{"token", "access_token", "refresh_token"} {
			if val, ok := x[k].(string); ok && val != "" {
				token = val
				break
			}
		}
		for _, k := range []string{"expired_at", "expires_at", "expiredAt", "expiresAt"} {
			if val, ok := x[k].(string); ok && val != "" {
				expiredAt = val
				break
			}
		}
		return token, expiredAt

	default:
		b, _ := json.Marshal(x)
		var m map[string]any
		if err := json.Unmarshal(b, &m); err == nil {
			return extractTokenAndExpiry(m)
		}
	}

	return "", ""
}

type jwtPayload struct {
	Exp  int64 `json:"exp"`
	Data struct {
		UID any `json:"uid"`
	} `json:"data"`
	UID any `json:"uid"`
}

func ParseJWT(token string) (uid string, exp time.Time, ok bool) {
	parts := strings.Split(token, ".")
	if len(parts) < 2 {
		return "", time.Time{}, false
	}

	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return "", time.Time{}, false
	}

	var p jwtPayload
	if err := json.Unmarshal(raw, &p); err != nil {
		return "", time.Time{}, false
	}

	uid = anyToString(p.Data.UID)
	if uid == "" {
		uid = anyToString(p.UID)
	}

	if p.Exp > 0 {
		exp = time.Unix(p.Exp, 0)
	}

	return uid, exp, uid != ""
}

func anyToString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case float64:
		return strings.TrimSuffix(strings.TrimSuffix(jsonNumber(x), ".0"), ".")
	default:
		return ""
	}
}

func jsonNumber(f float64) string {
	b, _ := json.Marshal(f)
	return string(b)
}
