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
	"strconv"
	"strings"
	"sync"
	"time"
)

const PortalCookieName = "auth_token"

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

func loadPortalJWTSecrets() ([]string, error) {
	values := make([]string, 0, 2)
	add := func(raw string) {
		for _, item := range strings.Split(raw, ",") {
			item = strings.TrimSpace(item)
			if item != "" {
				values = append(values, item)
			}
		}
	}
	add(os.Getenv("PORTAL_JWT_SECRET"))

	var fileErr error
	if path := strings.TrimSpace(os.Getenv("PORTAL_JWT_SECRET_FILE")); path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			fileErr = err
		} else {
			add(string(data))
		}
	}
	if len(values) == 0 && fileErr != nil {
		return nil, fmt.Errorf("read PORTAL_JWT_SECRET_FILE: %w", fileErr)
	}
	return values, nil
}

// Init loads the portal JWT secrets once. Call it at startup; later calls are
// no-ops. This prevents a transient secret-file read error from silently
// disabling authentication at request time.
func Init() error {
	portalSecretsOnce.Do(func() {
		portalSecrets, portalSecretsErr = loadPortalJWTSecrets()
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
