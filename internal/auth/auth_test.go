package auth

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func captureIdentity(req *http.Request) (string, string) {
	var entity, source string
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entity = EntityFromContext(r.Context())
		source = SourceFromContext(r.Context())
	})
	Middleware(handler).ServeHTTP(httptest.NewRecorder(), req)
	return entity, source
}

func TestMiddlewareCookiePreferredOverBearer(t *testing.T) {
	t.Setenv("PORTAL_JWT_SECRET", "portal-secret")
	t.Setenv("PORTAL_JWT_SECRET_FILE", "")
	t.Setenv("WORB_STRICT_WRITE_AUTH", "")
	t.Setenv("WORB_TRUST_BEARER", "false")
	t.Setenv("WORB_GATEWAY_SECRET", "")
	resetForTest()

	token := signPortalToken(t, "portal-secret", map[string]any{
		"uid": 42,
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	req := httptest.NewRequest("GET", "/api/projects", nil)
	req.Header.Set("Authorization", "Bearer "+strings.Repeat("x", 40)+"_99")
	req.AddCookie(&http.Cookie{Name: PortalCookieName, Value: token})

	entity, source := captureIdentity(req)
	if entity != "42" || source != SourceCookie {
		t.Fatalf("expected cookie identity 42/cookie, got %q/%q", entity, source)
	}
}

func TestMiddlewareWritePathKeepsBearer(t *testing.T) {
	t.Setenv("PORTAL_JWT_SECRET", "portal-secret")
	t.Setenv("PORTAL_JWT_SECRET_FILE", "")
	t.Setenv("WORB_STRICT_WRITE_AUTH", "")
	t.Setenv("WORB_TRUST_BEARER", "false")
	t.Setenv("WORB_GATEWAY_SECRET", "")
	resetForTest()

	req := httptest.NewRequest("POST", "/graphql", nil)
	req.Header.Set("Authorization", "Bearer "+strings.Repeat("x", 40)+"_99")
	entity, source := captureIdentity(req)
	if entity != "99" || source != SourceBearer {
		t.Fatalf("expected bearer identity 99/bearer, got %q/%q", entity, source)
	}
}

func TestMiddlewareReadPathIgnoresBearer(t *testing.T) {
	t.Setenv("PORTAL_JWT_SECRET", "portal-secret")
	t.Setenv("PORTAL_JWT_SECRET_FILE", "")
	t.Setenv("WORB_STRICT_WRITE_AUTH", "")
	t.Setenv("WORB_TRUST_BEARER", "false")
	t.Setenv("WORB_GATEWAY_SECRET", "")
	resetForTest()

	req := httptest.NewRequest("GET", "/api/projects", nil)
	req.Header.Set("Authorization", "Bearer "+strings.Repeat("x", 40)+"_99")
	entity, source := captureIdentity(req)
	if entity != "" || source != "" {
		t.Fatalf("expected bearer to be ignored on read path, got %q/%q", entity, source)
	}
}

func TestAllowLegacyAuth(t *testing.T) {
	t.Setenv("WORB_ALLOW_LEGACY_AUTH", "true")
	if !AllowLegacyAuth() {
		t.Fatal("expected legacy auth to be allowed")
	}
	t.Setenv("WORB_ALLOW_LEGACY_AUTH", "")
	if AllowLegacyAuth() {
		t.Fatal("expected legacy auth to be disabled by default")
	}
}

func TestBearerTrusted(t *testing.T) {
	t.Setenv("PORTAL_JWT_SECRET", "portal-secret")
	t.Setenv("WORB_TRUST_BEARER", "")
	t.Setenv("WORB_GATEWAY_SECRET", "")
	resetForTest()

	req := httptest.NewRequest("GET", "/api/projects", nil)
	if bearerTrusted(req) {
		t.Fatal("enforced mode must reject direct Bearer by default")
	}

	t.Setenv("WORB_TRUST_BEARER", "true")
	if !bearerTrusted(req) {
		t.Fatal("explicit WORB_TRUST_BEARER should trust Bearer")
	}

	t.Setenv("WORB_TRUST_BEARER", "false")
	t.Setenv("WORB_GATEWAY_SECRET", "gateway-secret")
	if bearerTrusted(req) {
		t.Fatal("missing gateway header must be rejected")
	}
	req.Header.Set(GatewayTokenHeader, "gateway-secret")
	if !bearerTrusted(req) {
		t.Fatal("valid gateway header should be trusted")
	}
	req.Header.Set(GatewayTokenHeader, "wrong")
	if bearerTrusted(req) {
		t.Fatal("wrong gateway header must be rejected")
	}
}

func TestBearerTrustedLegacy(t *testing.T) {
	t.Setenv("PORTAL_JWT_SECRET", "")
	t.Setenv("PORTAL_JWT_SECRET_FILE", "")
	resetForTest()
	req := httptest.NewRequest("GET", "/api/projects", nil)
	if !bearerTrusted(req) {
		t.Fatal("legacy mode should preserve Bearer behavior")
	}
}
