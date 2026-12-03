package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"testing"
	"time"
)

func signPortalToken(t *testing.T, secret string, payload map[string]any) string {
	t.Helper()
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	body := base64.RawURLEncoding.EncodeToString(raw)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(header + "." + body))
	signature := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return header + "." + body + "." + signature
}

func TestVerifyPortalToken(t *testing.T) {
	t.Setenv("PORTAL_JWT_SECRET", "test-secret")
	t.Setenv("PORTAL_JWT_SECRET_FILE", "")
	resetForTest()

	token := signPortalToken(t, "test-secret", map[string]any{
		"uid": 1000000359,
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	entity, err := VerifyPortalToken(token)
	if err != nil {
		t.Fatalf("verify token: %v", err)
	}
	if entity != "1000000359" {
		t.Fatalf("unexpected entity: %q", entity)
	}
}

func TestVerifyPortalTokenRejects(t *testing.T) {
	t.Setenv("PORTAL_JWT_SECRET", "test-secret")
	t.Setenv("PORTAL_JWT_SECRET_FILE", "")
	resetForTest()

	future := time.Now().Add(time.Hour).Unix()
	cases := []struct {
		name    string
		secret  string
		payload map[string]any
	}{
		{"wrong secret", "other-secret", map[string]any{"uid": 1, "exp": future}},
		{"expired", "test-secret", map[string]any{"uid": 1, "exp": time.Now().Add(-time.Minute).Unix()}},
		{"missing uid", "test-secret", map[string]any{"exp": future}},
		{"blocked type", "test-secret", map[string]any{"uid": 1, "exp": future, "type": "password_reset"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			token := signPortalToken(t, tc.secret, tc.payload)
			if _, err := VerifyPortalToken(token); err == nil {
				t.Fatal("expected verification to fail")
			}
		})
	}
}
