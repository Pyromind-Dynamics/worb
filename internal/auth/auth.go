package auth

import (
	"context"
	"crypto/subtle"
	"encoding/base64"
	"net/http"
	"os"
	"strings"
)

type contextKey string

const (
	entityKey contextKey = "entity"
	sourceKey contextKey = "source"
)

const (
	SourceCookie = "cookie"
	SourceBearer = "bearer"
	SourceLegacy = "legacy"
)

// GatewayTokenHeader is set by the trusted ingress/gateway after it has
// validated a training client's worb API key.
const GatewayTokenHeader = "X-Worb-Gateway-Token"

// AllowLegacyAuth allows running without a portal JWT secret. It exists only
// for local single-user development; production must leave it unset so a
// missing secret fails closed at startup.
func AllowLegacyAuth() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("WORB_ALLOW_LEGACY_AUTH"))) {
	case "1", "true", "yes":
		return true
	default:
		return false
	}
}

// StrictWriteAuth optionally makes training/write paths require a
// gateway-validated Bearer key. It is off by default to preserve the existing
// wandb/training behavior; Console read paths are always portal-session only.
func StrictWriteAuth() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("WORB_STRICT_WRITE_AUTH"))) {
	case "1", "true", "yes":
		return true
	default:
		return false
	}
}

// bearerTrusted reports whether a client-supplied Authorization key may be
// used as an identity. In enforced mode it is rejected by default unless:
//   - WORB_TRUST_BEARER=true (gateway/network validates every key), or
//   - the request carries the gateway secret header.
func bearerTrusted(r *http.Request) bool {
	if !Enforced() {
		return true
	}
	switch strings.ToLower(strings.TrimSpace(os.Getenv("WORB_TRUST_BEARER"))) {
	case "1", "true", "yes":
		return true
	}
	secret := strings.TrimSpace(os.Getenv("WORB_GATEWAY_SECRET"))
	if secret == "" {
		return false
	}
	token := r.Header.Get(GatewayTokenHeader)
	return token != "" && subtle.ConstantTimeCompare([]byte(token), []byte(secret)) == 1
}

func entityFromAPIKey(apiKey string) string {
	if _, after, ok := strings.Cut(apiKey, "-"); ok {
		apiKey = after
	}
	if len(apiKey) <= 40 {
		return "local"
	}
	name := strings.TrimLeft(apiKey[40:], "_")
	if len(name) > 128 {
		name = name[:128]
	}
	if name == "" {
		return "local"
	}
	return name
}

func extractAPIKey(header string) string {
	header = strings.TrimPrefix(header, "Bearer ")
	if strings.HasPrefix(header, "Basic ") {
		encoded := strings.TrimPrefix(header, "Basic ")
		decoded, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return encoded
		}
		if _, after, ok := strings.Cut(string(decoded), ":"); ok {
			return after
		}
		return string(decoded)
	}
	return header
}

// isTrainingWritePath keeps the pre-existing wandb/training behavior for
// write-oriented routes. These routes continue to accept Bearer keys; the
// Console read routes are gated separately by RequirePortalSession.
func isTrainingWritePath(path string) bool {
	return path == "/graphql" ||
		path == "/playground" ||
		strings.HasPrefix(path, "/files/") ||
		strings.HasPrefix(path, "/api/v1/")
}

func Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entity := ""
		source := ""
		// Training clients / wandb use a worb API key in Authorization.
		// Write-oriented paths keep the original behavior unless strict write
		// auth is enabled. Read paths only accept Bearer when a gateway
		// explicitly vouches for it (and the read gate still requires cookie).
		trusted := bearerTrusted(r)
		if isTrainingWritePath(r.URL.Path) && !StrictWriteAuth() {
			trusted = true
		}
		if header := r.Header.Get("Authorization"); header != "" && trusted {
			apiKey := extractAPIKey(header)
			candidate := entityFromAPIKey(apiKey)
			// In enforced mode, a short/unknown key resolves to "local".
			// Do not let a bogus Bearer bypass the portal JWT check.
			if !Enforced() || candidate != "local" {
				entity = candidate
				source = SourceBearer
			}
		}
		// Console goes through the portal proxy, which forwards the portal
		// auth_token cookie. A valid cookie takes precedence over Bearer so a
		// stray Authorization header cannot turn a Console read into a 401.
		if cookie, err := r.Cookie(PortalCookieName); err == nil {
			if uid, err := VerifyPortalToken(cookie.Value); err == nil {
				entity = uid
				source = SourceCookie
			}
		}
		// No auth configured: keep the legacy local single-user behavior.
		if entity == "" && !Enforced() {
			entity = "local"
			source = SourceLegacy
		}
		ctx := context.WithValue(r.Context(), entityKey, entity)
		ctx = context.WithValue(ctx, sourceKey, source)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// RequirePortalSession gates Console read paths. In enforced mode only a
// verified portal auth_token cookie is accepted; a Bearer key cannot read
// another user's projects through these routes.
func RequirePortalSession(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if Enforced() && SourceFromContext(r.Context()) != SourceCookie {
			w.Header().Set("WWW-Authenticate", `Cookie realm="portal"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// RequireIdentity gates training/write paths. It accepts the same identities
// as before (Bearer key or portal cookie) and only rejects anonymous requests
// in enforced mode.
func RequireIdentity(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if Enforced() && EntityFromContext(r.Context()) == "" {
			w.Header().Set("WWW-Authenticate", `Bearer realm="worb"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func SourceFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(sourceKey).(string); ok {
		return v
	}
	return ""
}

func EntityFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(entityKey).(string); ok {
		return v
	}
	return "local"
}
