package auth

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	PortalCookieName = "auth_token"
	// defaultSecretsDir is the directory mounted from the Kubernetes secret.
	defaultSecretsDir = "/etc/secrets"
	// portalSecretFile holds the portal web_secret_key next to db_passwd.
	portalSecretFile = "web_secret_key"
)

var blockedPortalTokenTypes = map[string]bool{
	"password_reset":   true,
	"email_activation": true,
	"message_view":     true,
	"sdk_token":        true,
}

var (
	portalSecretsOnce sync.Once
	portalSecrets     []string
	portalSecretsErr  error
)

// loadPortalJWTSecrets reads the portal web_secret_key from dir.
// The file is mounted alongside db_passwd and must contain exactly the same
// single value the portal uses to sign auth_token. Do not split on commas:
// the portal signs with the whole stripped file content.
// A missing file means portal JWT is not configured; an unreadable or empty
// file is a startup error.
func loadPortalJWTSecrets(dir string) ([]string, error) {
	path := filepath.Join(dir, portalSecretFile)
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	value := strings.TrimSpace(string(data))
	if value == "" {
		return nil, fmt.Errorf("%s is empty", path)
	}
	return []string{value}, nil
}

// Init loads the portal JWT secrets once. Call it at startup; later calls are
// no-ops. This prevents a transient secret-file read error from silently
// disabling authentication at request time.
func Init() error {
	return InitDir(defaultSecretsDir)
}

// InitDir is Init with an explicit secrets directory, used by tests.
func InitDir(dir string) error {
	portalSecretsOnce.Do(func() {
		portalSecrets, portalSecretsErr = loadPortalJWTSecrets(dir)
	})
	return portalSecretsErr
}

func portalJWTSecrets() []string {
	_ = Init()
	return portalSecrets
}

func resetForTest() {
	portalSecretsOnce = sync.Once{}
	portalSecrets = nil
	portalSecretsErr = nil
}

// Enforced reports whether portal JWT verification is enabled.
// When no secret is configured, worb keeps the legacy permissive behavior
// (useful for local single-user development).
func Enforced() bool {
	return len(portalJWTSecrets()) > 0
}

type portalClaims struct {
	UID    json.Number     `json:"uid"`
	UserID json.Number     `json:"user_id"`
	Exp    json.Number     `json:"exp"`
	Type   string          `json:"type"`
	Iss    string          `json:"iss"`
	Aud    json.RawMessage `json:"aud"`
	Env    string          `json:"env"`
}

// acceptedTokenEnvs returns the environments whose tokens worb accepts.
// It is an optional restriction: when WORB_TOKEN_ENVS is unset, tokens from
// any environment are accepted (the common case where one worb serves several
// portals). Set it to a comma-separated list to enforce isolation.
func acceptedTokenEnvs() map[string]bool {
	raw := strings.TrimSpace(os.Getenv("WORB_TOKEN_ENVS"))
	if raw == "" {
		return nil
	}
	accepted := map[string]bool{}
	for _, item := range strings.Split(raw, ",") {
		if env := strings.ToLower(strings.TrimSpace(item)); env != "" {
			accepted[env] = true
		}
	}
	return accepted
}

// VerifyPortalToken validates the portal auth_token (HS256) and returns its uid.
// It intentionally rejects non-login token types so password-reset / activation /
// message-view / SDK tokens cannot be replayed against worb.
func VerifyPortalToken(token string) (string, error) {
	secrets := portalJWTSecrets()
	if len(secrets) == 0 {
		return "", errors.New("portal jwt secret is not configured")
	}

	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return "", errors.New("invalid token format")
	}

	headerRaw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return "", errors.New("invalid token header")
	}
	var header struct {
		Alg string `json:"alg"`
	}
	if err := json.Unmarshal(headerRaw, &header); err != nil || header.Alg != "HS256" {
		return "", errors.New("unsupported token algorithm")
	}

	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return "", errors.New("invalid token signature")
	}
	signatureValid := false
	for _, secret := range secrets {
		mac := hmac.New(sha256.New, []byte(secret))
		_, _ = mac.Write([]byte(parts[0] + "." + parts[1]))
		if hmac.Equal(signature, mac.Sum(nil)) {
			signatureValid = true
			break
		}
	}
	if !signatureValid {
		return "", errors.New("invalid token signature")
	}

	payloadRaw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return "", errors.New("invalid token payload")
	}
	decoder := json.NewDecoder(bytes.NewReader(payloadRaw))
	decoder.UseNumber()
	var claims portalClaims
	if err := decoder.Decode(&claims); err != nil {
		return "", errors.New("invalid token claims")
	}

	exp, err := claims.Exp.Int64()
	if err != nil || exp <= 0 || time.Now().Unix() >= exp {
		return "", errors.New("token expired or missing exp")
	}
	if blockedPortalTokenTypes[strings.ToLower(strings.TrimSpace(claims.Type))] {
		return "", fmt.Errorf("token type %q is not allowed", claims.Type)
	}
	// 新 token 带 env；旧 token 没有该字段时保持兼容。两侧都做去空白和大小写归一化。
	claimEnv := strings.ToLower(strings.TrimSpace(claims.Env))
	if accepted := acceptedTokenEnvs(); len(accepted) > 0 && claimEnv != "" && !accepted[claimEnv] {
		return "", errors.New("token environment mismatch")
	}

	if issuer := strings.TrimSpace(os.Getenv("PORTAL_JWT_ISSUER")); issuer != "" && claims.Iss != issuer {
		return "", errors.New("token issuer mismatch")
	}
	if audience := strings.TrimSpace(os.Getenv("PORTAL_JWT_AUDIENCE")); audience != "" {
		if !audienceMatches(claims.Aud, audience) {
			return "", errors.New("token audience mismatch")
		}
	}

	uid, err := claims.UID.Int64()
	if err != nil || uid <= 0 {
		return "", errors.New("token uid is missing")
	}
	return strconv.FormatInt(uid, 10), nil
}

func audienceMatches(raw json.RawMessage, expected string) bool {
	if len(raw) == 0 {
		return false
	}
	var single string
	if err := json.Unmarshal(raw, &single); err == nil {
		return single == expected
	}
	var list []string
	if err := json.Unmarshal(raw, &list); err == nil {
		for _, item := range list {
			if item == expected {
				return true
			}
		}
	}
	return false
}
