package auth

import (
	"context"
	"encoding/base64"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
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

var (
	cookieWarnMu   sync.Mutex
	cookieWarnLast time.Time
)

// warnCookieRejected 限流记录门户 cookie 被拒的原因，便于区分密钥不一致、
// 过期、环境不匹配和 uid 缺失。日志不含 token。
func warnCookieRejected(err error) {
	now := time.Now()
	cookieWarnMu.Lock()
	if now.Sub(cookieWarnLast) < time.Minute {
		cookieWarnMu.Unlock()
		return
	}
	cookieWarnLast = now
	cookieWarnMu.Unlock()
	log.Printf("[auth] portal cookie rejected: %v", err)
}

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

// Middleware resolves the request identity exactly like master: only the
// Authorization header is used. No header (or an empty key) stays "local";
// a present key is resolved through the gRPC lookup. Writes therefore never
// depend on a portal login or cookie.
func Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Agent: /health 只给启动探针用，不解析 Authorization，也不调用 gRPC。
		if r.URL.Path == "/health" {
			next.ServeHTTP(w, r)
			return
		}
		entity := "local"
		source := SourceLegacy

		header := r.Header.Get("Authorization")
		// Agent: 没有 Authorization 时不发起认证，归属保持 local。
		if header != "" {
			apiKey := extractAPIKey(header)
			// Agent: 解析出的 key 为空时同样不调用，归属保持 local。
			if apiKey != "" {
				lookup := activeLookup()
				// Agent: 有 key 但没有客户端时不能退回 key 本身，按内部错误结束。
				if lookup == nil {
					writeAuthFailure(w, http.StatusInternalServerError)
					return
				}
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

		ctx := context.WithValue(r.Context(), entityKey, entity)
		ctx = context.WithValue(ctx, sourceKey, source)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// RequestScoped reports whether entity isolation must be applied to this
// request. Only a verified identity is scoped: the portal cookie (Console
// reads) or an API key resolved by Middleware. Requests without either stay
// unscoped, which is how master's token-based file routes behaved.
func RequestScoped(ctx context.Context) bool {
	switch SourceFromContext(ctx) {
	case SourceCookie, SourceBearer:
		return true
	default:
		return false
	}
}

// RequirePortalSession gates cookie-only Console paths (HTML UI and the
// global perf/admin routes). The cookie is verified here, not in the global
// Middleware, so write requests never touch the portal login at all.
func RequirePortalSession(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if uid, ok := portalUIDFromCookie(r); ok {
			ctx := context.WithValue(r.Context(), entityKey, uid)
			ctx = context.WithValue(ctx, sourceKey, SourceCookie)
			next.ServeHTTP(w, r.WithContext(ctx))
			return
		}
		// Bearer-only deployments can verify API keys, but they cannot verify
		// the portal cookie. Do not silently downgrade Console reads to an
		// anonymous/local identity.
		if !Enforced() && HasLookup() && !AllowLegacyAuth() {
			http.Error(w, "portal authentication is not configured", http.StatusServiceUnavailable)
			return
		}
		// Legacy no-auth mode keeps the local single-user behavior.
		if !Enforced() {
			next.ServeHTTP(w, r)
			return
		}
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	})
}

// OptionalPortalSession resolves a valid portal cookie when one is present but
// never rejects the request. Token-based file routes use it so a logged-in
// browser keeps its uid while API-key clients and anonymous token holders keep
// working as they do on master.
func OptionalPortalSession(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if uid, ok := portalUIDFromCookie(r); ok {
			ctx := context.WithValue(r.Context(), entityKey, uid)
			ctx = context.WithValue(ctx, sourceKey, SourceCookie)
			r = r.WithContext(ctx)
		}
		next.ServeHTTP(w, r)
	})
}

func portalUIDFromCookie(r *http.Request) (string, bool) {
	cookie, err := r.Cookie(PortalCookieName)
	if err != nil {
		return "", false
	}
	uid, err := VerifyPortalToken(cookie.Value)
	if err != nil {
		warnCookieRejected(err)
		return "", false
	}
	return uid, true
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
