package auth

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/sarna/worb/internal/userpb"
	"google.golang.org/grpc"
)

// fakeLookup 在测试里代替 gRPC，记录被查询的 token。
// fakeLookup stands in for gRPC in tests and records the token it was given.
type fakeLookup struct {
	userID string
	status int
	calls  int
	token  string
}

// Lookup 返回预先写好的 user_id 或状态码。
// Lookup returns the prepared user_id or status code.
func (f *fakeLookup) Lookup(ctx context.Context, token string) (string, int) {
	f.calls++
	f.token = token
	return f.userID, f.status
}

// useLookup 在本测试期间换上查找器，结束时还原。
// useLookup installs a lookup for this test and restores the previous one.
func useLookup(t *testing.T, l tokenLookup) {
	t.Helper()
	prev := activeLookup()
	SetLookup(l)
	t.Cleanup(func() { SetLookup(prev) })
}

// fakeQuery 代替生成的 gRPC 客户端，不拨号。
// fakeQuery replaces the generated gRPC client and does not dial.
type fakeQuery struct {
	calls int
	token string
	kind  string
	resp  *userpb.UserInfoResponse
	err   error
}

// QueryUserByToken 返回准备好的回包，并记下请求里的 token 与 token_type。
// QueryUserByToken returns the prepared response and records the request token and token_type.
func (f *fakeQuery) QueryUserByToken(ctx context.Context, in *userpb.QueryUserByTokenRequest, opts ...grpc.CallOption) (*userpb.UserInfoResponse, error) {
	f.calls++
	f.token = in.GetToken()
	f.kind = in.GetTokenType()
	return f.resp, f.err
}

// okResponse 构造 success 为 true、error_code 仍为 500 的成功回包。参数写入 uid；id 固定为另一个值，用来确认 entity 不取 id。
// okResponse builds a success response whose error_code remains 500. The argument is stored as uid; id is a different fixed value to prove entity does not use it.
func okResponse(uid int64) *userpb.UserInfoResponse {
	return &userpb.UserInfoResponse{
		Base:            &userpb.GrpcResponse{Success: true, ErrorCode: 500, Message: "ignored"},
		UserClusterInfo: &userpb.UserClusterInfo{Id: 77777777, Uid: uid, Status: "normal"},
		TokenType:       "worb_sk",
	}
}

// TestMiddlewareUsesUserID 确认有 key 时 context 里是 user_id，没有 Authorization 时是 local。
// TestMiddlewareUsesUserID checks that a key becomes the user_id and a missing Authorization stays local.
func TestMiddlewareUsesUserID(t *testing.T) {
	key := "JDJiJDEyJHpHaGNGUlEzUWJsS2ZmOEtzbmo4Q2U="
	fake := &fakeLookup{userID: "1000000359"}
	useLookup(t, fake)
	var got string
	handler := Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = EntityFromContext(r.Context())
	}))
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "Bearer "+key)
	handler.ServeHTTP(httptest.NewRecorder(), req)
	if got != "1000000359" || fake.calls != 1 || fake.token != key {
		t.Fatal("lookup did not produce the user id")
	}

	fake.calls = 0
	got = ""
	req = httptest.NewRequest(http.MethodGet, "/", nil)
	handler.ServeHTTP(httptest.NewRecorder(), req)
	if got != "local" || fake.calls != 0 {
		t.Fatalf("missing authorization entity = %q calls = %d", got, fake.calls)
	}
}

// TestMiddlewareEmptyKeyStaysLocal 确认空 key 不调用查找，Basic 密码会作为 token。
// TestMiddlewareEmptyKeyStaysLocal checks that an empty key skips lookup and a Basic password is the token.
func TestMiddlewareEmptyKeyStaysLocal(t *testing.T) {
	fake := &fakeLookup{userID: "1000000359"}
	useLookup(t, fake)
	var got string
	handler := Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = EntityFromContext(r.Context())
	}))
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "Bearer ")
	handler.ServeHTTP(httptest.NewRecorder(), req)
	if got != "local" || fake.calls != 0 {
		t.Fatalf("empty bearer entity = %q calls = %d", got, fake.calls)
	}

	encoded := base64.StdEncoding.EncodeToString([]byte("api:" + "JDJiJDEyJHpHaGNGUlEzUWJsS2ZmOEtzbmo4Q2U="))
	req = httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "Basic "+encoded)
	handler.ServeHTTP(httptest.NewRecorder(), req)
	if got != "1000000359" || fake.calls != 1 {
		t.Fatalf("basic entity = %q calls = %d", got, fake.calls)
	}
}

// TestMiddlewareStopsOnAuthFailure 确认 401 与 500 都停止后续 handler，正文是英文纯文本。
// TestMiddlewareStopsOnAuthFailure checks that 401 and 500 stop the next handler with English plain text.
func TestMiddlewareStopsOnAuthFailure(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		code   int
	}{
		{name: "invalid", status: 401, body: "invalid key", code: http.StatusUnauthorized},
		{name: "internal", status: 500, body: "internal error", code: http.StatusInternalServerError},
		{name: "other", status: 403, body: "internal error", code: http.StatusInternalServerError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			useLookup(t, &fakeLookup{status: tc.status})
			called := false
			handler := Middleware(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				called = true
			}))
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.Header.Set("Authorization", "Bearer key")
			handler.ServeHTTP(rec, req)
			if called {
				t.Fatal("next handler ran")
			}
			if rec.Code != tc.code || rec.Body.String() != tc.body {
				t.Fatalf("status %d body %q", rec.Code, rec.Body.String())
			}
			if rec.Header().Get("Content-Type") != "text/plain; charset=utf-8" {
				t.Fatalf("content type %q", rec.Header().Get("Content-Type"))
			}
		})
	}
}

// TestMiddlewareWithoutLookup 确认非 legacy 模式下有 key 但没有客户端时回 500，不把 key 写成 entity。
// TestMiddlewareWithoutLookup checks that a key without a client returns 500 outside legacy mode and is not stored as the entity.
func TestMiddlewareWithoutLookup(t *testing.T) {
	t.Setenv("WORB_ALLOW_LEGACY_AUTH", "")
	useLookup(t, nil)
	called := false
	handler := Middleware(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		called = true
	}))
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "Bearer key")
	handler.ServeHTTP(rec, req)
	if called || rec.Code != http.StatusInternalServerError || rec.Body.String() != "internal error" {
		t.Fatalf("status %d body %q called %v", rec.Code, rec.Body.String(), called)
	}
}

// TestMiddlewareLegacyModeIgnoresAuthorization 确认显式 legacy 模式下真实 wandb 客户端带的
// Authorization 不会让请求 500，归属保持 local。
func TestMiddlewareLegacyModeIgnoresAuthorization(t *testing.T) {
	t.Setenv("WORB_ALLOW_LEGACY_AUTH", "true")
	useLookup(t, nil)
	entity := ""
	source := ""
	handler := Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entity = EntityFromContext(r.Context())
		source = SourceFromContext(r.Context())
		w.WriteHeader(http.StatusNoContent)
	}))
	req := httptest.NewRequest(http.MethodPost, "/graphql", nil)
	req.Header.Set("Authorization", "Basic YXBpOmtleQ==")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent || entity != "local" || source != SourceLegacy {
		t.Fatalf("status=%d entity=%q source=%q", rec.Code, entity, source)
	}
}

// TestHealthSkipsLookup 确认 /health 即使带了 key 也不调用 gRPC。
// TestHealthSkipsLookup checks that /health does not call gRPC even when a key is present.
func TestHealthSkipsLookup(t *testing.T) {
	fake := &fakeLookup{status: http.StatusInternalServerError}
	useLookup(t, fake)
	called := false
	handler := Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusNoContent)
	}))
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	req.Header.Set("Authorization", "Bearer key")
	handler.ServeHTTP(rec, req)
	if !called || fake.calls != 0 || rec.Code != http.StatusNoContent {
		t.Fatalf("status %d calls %d called %v", rec.Code, fake.calls, called)
	}
}

// TestLoadUserGRPCConfig 确认地址缺失、证书开关和读不到 CA 时的启动规则。
// TestLoadUserGRPCConfig checks startup rules for a missing address, the cert switch, and an unreadable CA.
func TestLoadUserGRPCConfig(t *testing.T) {
	if _, err := loadUserGRPCConfig(func(string) string { return "" }); err == nil {
		t.Fatal("missing address started")
	}
	if _, err := loadUserGRPCConfig(func(k string) string {
		if k == envAddr {
			return "   "
		}
		return ""
	}); err == nil {
		t.Fatal("blank address started")
	}

	cfg, err := loadUserGRPCConfig(func(k string) string {
		switch k {
		case envAddr:
			return " user.internal:443 "
		case envCacheTTL:
			return "nope"
		default:
			return ""
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.addr != "user.internal:443" || cfg.ttl != defaultCacheTTL {
		t.Fatalf("addr %q ttl %s", cfg.addr, cfg.ttl)
	}
	if cfg.creds.Info().SecurityProtocol != "insecure" {
		t.Fatalf("protocol %q", cfg.creds.Info().SecurityProtocol)
	}

	for _, raw := range []string{"TRUE", "1", "yes", "false", "off"} {
		_, err := loadUserGRPCConfig(func(k string) string {
			if k == envAddr {
				return "h:1"
			}
			if k == envCertEnabled {
				return raw
			}
			return ""
		})
		// Agent: 非空且不是 true/on 必须启动失败，不能落到 insecure。
		if err == nil || !strings.Contains(err.Error(), "USER_GRPC_CERT_ENABLED") || !strings.Contains(err.Error(), raw) {
			t.Fatalf("unrecognized %q err %v", raw, err)
		}
	}

	if _, err := loadUserGRPCConfig(func(k string) string {
		if k == envAddr {
			return "h:1"
		}
		if k == envCertEnabled {
			return "true"
		}
		return "   "
	}); err == nil {
		t.Fatal("empty cert path started")
	}
	if _, err := loadUserGRPCConfig(func(k string) string {
		if k == envAddr {
			return "h:1"
		}
		if k == envCertEnabled {
			return "on"
		}
		if k == envCertPath {
			return "/no/such/ca.pem"
		}
		return ""
	}); err == nil {
		t.Fatal("missing cert file started")
	}
}

// TestParseCertEnabled 确认空值关 TLS，true/on 开 TLS，其它非空值报错。
// TestParseCertEnabled checks that empty disables TLS, true/on enables it, and other values fail.
func TestParseCertEnabled(t *testing.T) {
	for _, raw := range []string{"", "  "} {
		on, err := parseCertEnabled(raw)
		if err != nil || on {
			t.Fatalf("empty %q on=%v err=%v", raw, on, err)
		}
	}
	for _, raw := range []string{"true", "on", " true "} {
		on, err := parseCertEnabled(raw)
		if err != nil || !on {
			t.Fatalf("enable %q on=%v err=%v", raw, on, err)
		}
	}
	on, err := parseCertEnabled("TRUE")
	if err == nil || on || !strings.Contains(err.Error(), "TRUE") {
		t.Fatalf("TRUE on=%v err=%v", on, err)
	}
}

// TestParseCacheTTL 确认非法缓存时间用 30 分钟，整数秒按原值使用。
// TestParseCacheTTL checks that a non-integer cache TTL uses 30 minutes and an integer is used as seconds.
func TestParseCacheTTL(t *testing.T) {
	if parseCacheTTL("") != defaultCacheTTL || parseCacheTTL("  ") != defaultCacheTTL || parseCacheTTL("abc") != defaultCacheTTL {
		t.Fatal("bad ttl did not use 30 minutes")
	}
	if parseCacheTTL("1800") != 1800*time.Second || parseCacheTTL("1800\n") != 1800*time.Second {
		t.Fatal("1800 seconds")
	}
	if parseCacheTTL("0") != 0 || parseCacheTTL("-5") != -5*time.Second {
		t.Fatal("integer seconds were replaced")
	}
}

// TestUserIDFromResponse 确认 success、空对象、token_type、status 和 id 的判定。
// TestUserIDFromResponse checks the success, empty object, token_type, status, and id decisions.
func TestUserIDFromResponse(t *testing.T) {
	id, status := userIDFromResponse(okResponse(1000000359), "secret")
	if id != "1000000359" || status != 0 {
		t.Fatalf("id %q status %d", id, status)
	}
	id, status = userIDFromResponse(okResponse(8), "secret")
	if id != "8" || status != 0 {
		t.Fatalf("id %q status %d", id, status)
	}

	var buf bytes.Buffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	// Agent: 缺 base 是回包异常，必须 500，日志 http=500。
	_, status = userIDFromResponse(&userpb.UserInfoResponse{}, "secret")
	if status != 500 || !strings.Contains(buf.String(), "reason=missing base") || !strings.Contains(buf.String(), "http=500") || strings.Contains(buf.String(), "secret") {
		t.Fatalf("missing base status %d log %q", status, buf.String())
	}
	buf.Reset()
	// Agent: success=false 是无效 token 的正常回包，必须 401 而不是 500。
	_, status = userIDFromResponse(&userpb.UserInfoResponse{
		Base:      &userpb.GrpcResponse{Success: false, ErrorCode: 500, Message: "worb_sk"},
		TokenType: "other",
	}, "secret")
	if status != 401 || !strings.Contains(buf.String(), "reason=base.success=false") || !strings.Contains(buf.String(), "request_token_type=worb_sk") || !strings.Contains(buf.String(), `message="worb_sk"`) || !strings.Contains(buf.String(), `response_token_type="other"`) || !strings.Contains(buf.String(), "user_cluster_info=missing") || !strings.Contains(buf.String(), "http=401") || strings.Contains(buf.String(), "http=500") || strings.Contains(buf.String(), "secret") {
		t.Fatalf("success false status %d log %q", status, buf.String())
	}
	buf.Reset()
	// Agent: 启动探针同款 ErrorCode:7 也是鉴权失败，回 401。
	_, status = userIDFromResponse(&userpb.UserInfoResponse{
		Base: &userpb.GrpcResponse{Success: false, ErrorCode: 7, Message: "invalid token"},
	}, "secret")
	if status != 401 || !strings.Contains(buf.String(), "error_code=7") || !strings.Contains(buf.String(), "http=401") {
		t.Fatalf("error_code 7 status %d log %q", status, buf.String())
	}
	buf.Reset()
	bad := okResponse(1000000359)
	bad.UserClusterInfo = nil
	_, status = userIDFromResponse(bad, "secret")
	if status != 401 || !strings.Contains(buf.String(), "missing user_cluster_info") || strings.Contains(buf.String(), "secret") {
		t.Fatalf("empty info status %d log %q", status, buf.String())
	}
	buf.Reset()
	bad = okResponse(1000000359)
	bad.TokenType = "other"
	_, status = userIDFromResponse(bad, "secret")
	if status != 401 || !strings.Contains(buf.String(), `token_type="other"`) {
		t.Fatalf("token type status %d log %q", status, buf.String())
	}
	buf.Reset()
	bad = okResponse(1000000359)
	bad.TokenType = "worb"
	_, status = userIDFromResponse(bad, "secret")
	if status != 401 || !strings.Contains(buf.String(), `token_type="worb"`) {
		t.Fatalf("legacy token type status %d log %q", status, buf.String())
	}
	buf.Reset()
	bad = okResponse(1000000359)
	bad.UserClusterInfo.Status = "disabled"
	_, status = userIDFromResponse(bad, "secret")
	if status != 401 || !strings.Contains(buf.String(), `status="disabled"`) {
		t.Fatalf("status field %d log %q", status, buf.String())
	}
	buf.Reset()
	// Agent: uid 为 0 或负数回 401，即使 id 是正数。日志写 uid。
	bad = okResponse(0)
	_, status = userIDFromResponse(bad, "secret")
	if status != 401 || !strings.Contains(buf.String(), "uid=0") {
		t.Fatalf("zero uid status %d log %q", status, buf.String())
	}
	buf.Reset()
	bad = okResponse(-1)
	_, status = userIDFromResponse(bad, "secret")
	if status != 401 || !strings.Contains(buf.String(), "uid=-1") {
		t.Fatalf("negative uid status %d log %q", status, buf.String())
	}
}

// TestUserIDFromResponseUsesUID 确认 entity 取 uid，id 不同也不影响结果。
// TestUserIDFromResponseUsesUID checks that the entity is the uid and a different id does not matter.
func TestUserIDFromResponseUsesUID(t *testing.T) {
	resp := okResponse(1000000359)
	// Agent: id 与 uid 故意不同，返回值必须是 uid。
	resp.UserClusterInfo.Id = 10000003
	got, status := userIDFromResponse(resp, "secret")
	if got != "1000000359" || status != 0 {
		t.Fatalf("entity %q status %d", got, status)
	}
	resp.UserClusterInfo.Id = 0
	got, status = userIDFromResponse(resp, "secret")
	if got != "1000000359" || status != 0 {
		t.Fatalf("zero id entity %q status %d", got, status)
	}
}

// TestRedactToken 确认错误文本里的 wandb key 会被替换。
// TestRedactToken checks that a wandb key inside an error string is replaced.
func TestRedactToken(t *testing.T) {
	if got := redactToken("token secret leaked", "secret"); got != "token [redacted] leaked" {
		t.Fatalf("redacted %q", got)
	}
	if got := redactToken("plain", "secret"); got != "plain" {
		t.Fatalf("kept %q", got)
	}
}

// TestProbeUserService 确认启动检查不带 key，有回包即通过，传输错误则失败。
// TestProbeUserService checks that the startup probe sends no key, passes on any response, and fails on a transport error.
func TestProbeUserService(t *testing.T) {
	ok := &fakeQuery{resp: &userpb.UserInfoResponse{Base: &userpb.GrpcResponse{Success: false, ErrorCode: 7, Message: "no token"}}}
	if err := probeUserService(context.Background(), ok); err != nil {
		t.Fatal(err)
	}
	// Agent: 连通检查不携带 wandb key。
	if ok.token != "" || ok.kind != "worb_sk" {
		t.Fatal("startup probe carried a key or the wrong token type")
	}
	if err := probeUserService(context.Background(), &fakeQuery{err: errors.New("dial")}); err == nil {
		t.Fatal("transport error passed the startup check")
	}
	if err := probeUserService(context.Background(), &fakeQuery{}); err == nil {
		t.Fatal("empty response passed the startup check")
	}
}

// TestGRPCStartupCheckLogs 确认通过、没有校验和校验失败都会写日志。
// TestGRPCStartupCheckLogs checks that pass, skip, and failure each write a log line.
func TestGRPCStartupCheckLogs(t *testing.T) {
	var buf bytes.Buffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	if err := probeUserService(context.Background(), &fakeQuery{resp: &userpb.UserInfoResponse{}}); err != nil || !strings.Contains(buf.String(), "startup check passed") {
		t.Fatalf("passed log %v %q", err, buf.String())
	}
	buf.Reset()
	// Agent: 地址为空时不会发起调用，仍要留下没有校验的日志，并且启动失败。
	t.Setenv(envAddr, "")
	if err := OpenFromEnv(); err == nil || !strings.Contains(buf.String(), "startup check skipped") {
		t.Fatalf("skipped log %v %q", err, buf.String())
	}
	buf.Reset()
	if err := probeUserService(context.Background(), &fakeQuery{err: errors.New("dial")}); err == nil || !strings.Contains(buf.String(), "startup check failed") {
		t.Fatalf("failed log %v %q", err, buf.String())
	}
}

func TestOpenFromEnvSkipsLookupInLegacyMode(t *testing.T) {
	t.Setenv(envAddr, "")
	t.Setenv("WORB_ALLOW_LEGACY_AUTH", "true")
	SetLookup(nil)
	t.Cleanup(func() { SetLookup(nil) })
	if err := OpenFromEnv(); err != nil {
		t.Fatalf("legacy mode must start without gRPC: %v", err)
	}
	if HasLookup() {
		t.Fatal("legacy mode must not install a lookup")
	}
}

// TestLookupCache 确认命中缓存直接返回，失败和过期都会重新调用。
// TestLookupCache checks that a hit returns directly, while a failure or expiry calls again.
func TestLookupCache(t *testing.T) {
	q := &fakeQuery{resp: okResponse(1000000359)}
	now := time.Unix(1_700_000_000, 0)
	client := &userClient{
		rpc:   q,
		cache: newIDCache(time.Second),
		now:   func() time.Time { return now },
	}
	id, status := client.Lookup(context.Background(), "secret")
	if id != "1000000359" || status != 0 || q.calls != 1 || q.kind != "worb_sk" || q.token != "secret" {
		t.Fatalf("id %q status %d calls %d kind %q", id, status, q.calls, q.kind)
	}
	id, status = client.Lookup(context.Background(), "secret")
	if id != "1000000359" || status != 0 || q.calls != 1 {
		t.Fatalf("cache miss id %q calls %d", id, q.calls)
	}
	now = now.Add(time.Second)
	_, _ = client.Lookup(context.Background(), "secret")
	if q.calls != 2 {
		t.Fatalf("expired cache calls %d", q.calls)
	}

	q.err = errors.New("dial failed")
	q.resp = nil
	_, status = client.Lookup(context.Background(), "other")
	if status != 500 {
		t.Fatalf("transport status %d", status)
	}
	calls := q.calls
	_, status = client.Lookup(context.Background(), "other")
	if status != 500 || q.calls != calls+1 {
		t.Fatalf("failure was cached calls %d status %d", q.calls, status)
	}

	q.err = nil
	// Agent: 用户服务对无效 token 的正常回包是 success=false，Lookup 必须回 401 且不得写入缓存。
	q.resp = &userpb.UserInfoResponse{Base: &userpb.GrpcResponse{Success: false, ErrorCode: 7}}
	_, status = client.Lookup(context.Background(), "bad-key")
	if status != 401 {
		t.Fatalf("success false status %d", status)
	}
	calls = q.calls
	_, _ = client.Lookup(context.Background(), "bad-key")
	if q.calls != calls+1 {
		t.Fatal("401 success=false was cached")
	}

	q.resp = okResponse(1000000359)
	q.resp.TokenType = ""
	_, status = client.Lookup(context.Background(), "third")
	if status != 401 {
		t.Fatalf("bad token type status %d", status)
	}
	calls = q.calls
	_, _ = client.Lookup(context.Background(), "third")
	if q.calls != calls+1 {
		t.Fatal("401 was cached")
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

func TestMiddlewareCookiePreferredOverBearer(t *testing.T) {
	usePortalSecret(t, "portal-secret")

	fake := &fakeLookup{userID: "99"}
	useLookup(t, fake)
	token := signPortalToken(t, "portal-secret", map[string]any{
		"uid": 42,
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	var entity, source string
	handler := Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entity = EntityFromContext(r.Context())
		source = SourceFromContext(r.Context())
	}))
	req := httptest.NewRequest("GET", "/api/projects", nil)
	req.Header.Set("Authorization", "Bearer key")
	req.AddCookie(&http.Cookie{Name: PortalCookieName, Value: token})
	handler.ServeHTTP(httptest.NewRecorder(), req)
	if entity != "42" || source != SourceCookie {
		t.Fatalf("entity=%q source=%q", entity, source)
	}
	if fake.calls != 0 {
		t.Fatalf("cookie request called lookup %d times", fake.calls)
	}
}

func TestRequirePortalSessionRejectsBearer(t *testing.T) {
	usePortalSecret(t, "portal-secret")
	useLookup(t, &fakeLookup{userID: "99"})

	called := false
	handler := Middleware(RequirePortalSession(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		called = true
	})))
	req := httptest.NewRequest("GET", "/api/projects", nil)
	req.Header.Set("Authorization", "Bearer key")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if called || rec.Code != http.StatusUnauthorized {
		t.Fatalf("bearer read status=%d called=%v", rec.Code, called)
	}
}

func TestRequireScopedIdentityAcceptsVerifiedBearer(t *testing.T) {
	usePortalSecret(t, "portal-secret")
	useLookup(t, &fakeLookup{userID: "99"})

	called := false
	entity := ""
	handler := Middleware(RequireScopedIdentity(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		entity = EntityFromContext(r.Context())
		w.WriteHeader(http.StatusNoContent)
	})))
	req := httptest.NewRequest("GET", "/api/projects", nil)
	req.Header.Set("Authorization", "Bearer key")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if !called || rec.Code != http.StatusNoContent || entity != "99" {
		t.Fatalf("bearer read status=%d called=%v entity=%q", rec.Code, called, entity)
	}
}

func TestRequireScopedIdentityFailsClosedWithoutIdentity(t *testing.T) {
	resetForTest()
	t.Cleanup(resetForTest)
	t.Setenv("WORB_ALLOW_LEGACY_AUTH", "")
	useLookup(t, &fakeLookup{userID: "99"})

	called := false
	handler := Middleware(RequireScopedIdentity(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		called = true
	})))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest("GET", "/api/projects", nil))
	if called || rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("anonymous scoped read status=%d called=%v", rec.Code, called)
	}
}

func TestRequireIdentityRejectsLegacyInEnforcedMode(t *testing.T) {
	usePortalSecret(t, "portal-secret")
	useLookup(t, &fakeLookup{userID: "99"})

	called := false
	handler := Middleware(RequireIdentity(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusNoContent)
	})))

	rec := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/graphql", nil)
	handler.ServeHTTP(rec, req)
	if called || rec.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous write status=%d called=%v", rec.Code, called)
	}

	called = false
	rec = httptest.NewRecorder()
	req = httptest.NewRequest("POST", "/graphql", nil)
	req.Header.Set("Authorization", "Bearer key")
	handler.ServeHTTP(rec, req)
	if !called || rec.Code != http.StatusNoContent {
		t.Fatalf("bearer write status=%d called=%v", rec.Code, called)
	}
}

func TestRequireIdentityRejectsAnonymousWhenLookupConfigured(t *testing.T) {
	resetForTest()
	t.Cleanup(resetForTest)
	t.Setenv("WORB_ALLOW_LEGACY_AUTH", "")
	useLookup(t, &fakeLookup{userID: "99"})

	called := false
	handler := Middleware(RequireIdentity(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		called = true
	})))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest("GET", "/graphql", nil))
	if called || rec.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous write status=%d called=%v", rec.Code, called)
	}
}

func TestRequirePortalSessionFailsClosedWithoutSecret(t *testing.T) {
	resetForTest()
	t.Cleanup(resetForTest)
	t.Setenv("WORB_ALLOW_LEGACY_AUTH", "")
	useLookup(t, &fakeLookup{userID: "99"})

	called := false
	handler := Middleware(RequirePortalSession(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		called = true
	})))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest("GET", "/api/projects", nil))
	if called || rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("read status=%d called=%v", rec.Code, called)
	}
}

func TestRequestScopedForBearerIdentityWithoutPortalSecret(t *testing.T) {
	resetForTest()
	t.Cleanup(resetForTest)
	t.Setenv("WORB_ALLOW_LEGACY_AUTH", "")
	useLookup(t, &fakeLookup{userID: "99"})

	scoped := false
	handler := Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		scoped = RequestScoped(r.Context())
		w.WriteHeader(http.StatusNoContent)
	}))
	req := httptest.NewRequest("GET", "/api/v1/viewer", nil)
	req.Header.Set("Authorization", "Bearer key")
	handler.ServeHTTP(httptest.NewRecorder(), req)
	if !scoped {
		t.Fatal("bearer identity must be entity-scoped")
	}
}
