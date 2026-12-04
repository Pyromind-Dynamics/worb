package auth

import (
	"context"
	"encoding/base64"
	"net/http"
	"os"
	"strings"
	"sync"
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

const (
	bodyInvalidKey    = "invalid key"
	bodyInternalError = "internal error"
)

// AllowLegacyAuth allows running without any auth configuration. It exists
// only for local single-user development; production must leave it unset.
func AllowLegacyAuth() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("WORB_ALLOW_LEGACY_AUTH"))) {
	case "1", "true", "yes":
		return true
	default:
		return false
	}
}

// tokenLookup 用 wandb key 换内部 user_id。status 为 0 表示成功，否则是要回给客户端的 HTTP 状态。
// tokenLookup exchanges a wandb key for the internal user_id. status 0 means success; any other value is the HTTP status for the client.
type tokenLookup interface {
	Lookup(ctx context.Context, token string) (userID string, status int)
}

var (
	lookupMu      sync.RWMutex
	currentLookup tokenLookup
)

// SetLookup 注入按 token 换 user_id 的实现。启动时放真实客户端，测试时放假实现。
// SetLookup installs the token-to-user_id lookup. Startup installs the real client; tests install a fake.
func SetLookup(l tokenLookup) {
	lookupMu.Lock()
	// Agent: 全进程共用一个查找器。
	currentLookup = l
	lookupMu.Unlock()
}

// activeLookup 读取当前进程的查找器。
// activeLookup returns the process-wide lookup.
func activeLookup() tokenLookup {
	lookupMu.RLock()
	defer lookupMu.RUnlock()
	return currentLookup
}

// HasLookup reports whether a key lookup is configured. It lets startup fail
// closed when neither portal JWT nor gRPC lookup nor legacy mode is available.
func HasLookup() bool {
	return activeLookup() != nil
}

// extractAPIKey 从 Authorization 头取出 wandb key。
// extractAPIKey reads the wandb API key from an Authorization header.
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

// Middleware resolves the request identity as follows:
//   - a valid portal auth_token cookie -> uid (SourceCookie)
//   - otherwise a Bearer key -> gRPC user_id lookup (SourceBearer)
//   - otherwise legacy local (SourceLegacy)
//
// The cookie is checked first so Console reads do not call gRPC and a stray
// Authorization header cannot override a valid portal session.
func Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Agent: /health 只给启动探针用，不解析 Authorization，也不调用 gRPC。
		if r.URL.Path == "/health" {
			next.ServeHTTP(w, r)
			return
		}
		entity := "local"
		source := SourceLegacy

		if cookie, err := r.Cookie(PortalCookieName); err == nil {
			if uid, err := VerifyPortalToken(cookie.Value); err == nil {
				entity = uid
				source = SourceCookie
			}
		}

		if source != SourceCookie {
			header := r.Header.Get("Authorization")
			// Agent: 没有 Authorization 时不发起认证，归属保持 local。
			if header != "" {
				apiKey := extractAPIKey(header)
				// Agent: 解析出的 key 为空时同样不调用，归属保持 local。
				if apiKey != "" {
					lookup := activeLookup()
					// 显式 legacy 模式没有校验器：忽略 Authorization，保持 local，
					// 否则真实 wandb 客户端（会带 Basic/Bearer）全部 500。
					// 非 legacy 时缺少校验器仍是配置错误，失败关闭。
					if lookup == nil {
						if !AllowLegacyAuth() {
							writeAuthFailure(w, http.StatusInternalServerError)
							return
						}
					} else {
						// Agent: 一次请求只在这里换 user_id，后续 handler 只读 context。
						userID, status := lookup.Lookup(r.Context(), apiKey)
						if status != 0 {
							writeAuthFailure(w, status)
							return
						}
						// Agent: 成功结果必须是非空 user_id，空串不能写成 entity。
						if userID == "" {
							writeAuthFailure(w, http.StatusInternalServerError)
							return
						}
						entity = userID
						source = SourceBearer
					}
				}
			}
		}

		ctx := context.WithValue(r.Context(), entityKey, entity)
		ctx = context.WithValue(ctx, sourceKey, source)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// RequestScoped reports whether entity isolation must be applied to this
// request. Verified identities are always scoped, even when the portal secret
// is absent; legacy anonymous mode is only unscoped when explicitly enabled.
func RequestScoped(ctx context.Context) bool {
	if Enforced() {
		return true
	}
	switch SourceFromContext(ctx) {
	case SourceCookie, SourceBearer:
		return true
	default:
		return false
	}
}

// RequirePortalSession gates cookie-only Console paths (HTML UI and the global
// perf/admin routes). It never accepts a Bearer key.
func RequirePortalSession(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if Enforced() && SourceFromContext(r.Context()) != SourceCookie {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		// Bearer-only deployments can verify API keys, but they cannot verify
		// the portal cookie. Do not silently downgrade Console reads to an
		// anonymous/local identity.
		if !Enforced() && HasLookup() && !AllowLegacyAuth() {
			http.Error(w, "portal authentication is not configured", http.StatusServiceUnavailable)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// RequireScopedIdentity gates entity-scoped Console routes (projects, runs and
// their histories). It accepts a verified portal cookie or a gRPC-validated
// Bearer key; every handler scopes its lookups to the identity Middleware
// resolved, so a key cannot reach another entity's data.
func RequireScopedIdentity(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch SourceFromContext(r.Context()) {
		case SourceCookie, SourceBearer:
			next.ServeHTTP(w, r)
			return
		}
		if !Enforced() && HasLookup() && !AllowLegacyAuth() {
			http.Error(w, "portal authentication is not configured", http.StatusServiceUnavailable)
			return
		}
		if Enforced() || (HasLookup() && !AllowLegacyAuth()) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// RequireIdentity gates training/write paths. It accepts a gRPC-validated
// Bearer key or a portal cookie. When any identity verifier is configured,
// anonymous legacy requests are rejected unless legacy mode was explicitly
// enabled.
func RequireIdentity(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if Enforced() || (HasLookup() && !AllowLegacyAuth()) {
			switch SourceFromContext(r.Context()) {
			case SourceBearer, SourceCookie:
			default:
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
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

// writeAuthFailure 用英文纯文本结束本次请求，不调用后续 handler。
// writeAuthFailure ends the request with English plain text and does not call the next handler.
func writeAuthFailure(w http.ResponseWriter, status int) {
	body := bodyInternalError
	// Agent: 只有 401 使用 invalid key，其它失败都按内部错误返回，且正文不带换行。
	if status == http.StatusUnauthorized {
		body = bodyInvalidKey
	} else {
		status = http.StatusInternalServerError
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(body))
}

// EntityFromContext 读取当前请求的 entity，即 user_id 的十进制字符串。
// EntityFromContext returns the entity for this request, the decimal user_id string.
func EntityFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(entityKey).(string); ok {
		return v
	}
	return "local"
}
