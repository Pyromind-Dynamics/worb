package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/sarna/worb/internal/auth"
	"github.com/sarna/worb/internal/store"
)

type fixedLookup struct {
	userID string
}

func (f fixedLookup) Lookup(_ context.Context, token string) (string, int) {
	if token == "good-key" {
		return f.userID, 0
	}
	return "", http.StatusUnauthorized
}

func newWriteAuthServer(t *testing.T) *Server {
	t.Helper()
	t.Setenv("WORB_ALLOW_LEGACY_AUTH", "")
	auth.SetLookup(fixedLookup{userID: "1000000001"})
	t.Cleanup(func() { auth.SetLookup(nil) })

	dir := t.TempDir()
	db, err := store.New(dir, "sqlite")
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	s := &Server{config: Config{Host: "127.0.0.1", Port: 18083, DataDir: dir, DBEngine: "sqlite"}, store: db}
	s.setupRoutes()
	return s
}

func viewerEntity(t *testing.T, s *Server, authorization string) (int, string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/viewer", nil)
	if authorization != "" {
		req.Header.Set("Authorization", authorization)
	}
	rec := httptest.NewRecorder()
	s.router.ServeHTTP(rec, req)
	var body struct {
		Entity string `json:"entity"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	return rec.Code, body.Entity
}

// 写入路径不再要求身份：没有凭证的训练请求以 local 继续，带合法 key 的请求
// 仍然通过 gRPC 换成 uid，与 master 分支的行为一致。
func TestWritePathsDoNotRequireIdentity(t *testing.T) {
	s := newWriteAuthServer(t)

	if code, entity := viewerEntity(t, s, ""); code != http.StatusOK || entity != "local" {
		t.Fatalf("anonymous write status=%d entity=%q, want 200 local", code, entity)
	}

	if code, entity := viewerEntity(t, s, "Bearer good-key"); code != http.StatusOK || entity != "1000000001" {
		t.Fatalf("bearer write status=%d entity=%q, want 200 1000000001", code, entity)
	}

	// 带错误 key 仍然按 master 的规则拒绝，避免把无效凭证静默当成 local。
	if code, _ := viewerEntity(t, s, "Bearer bad-key"); code != http.StatusUnauthorized {
		t.Fatalf("invalid key status=%d, want 401", code)
	}
}

// 控制台读路径仍然只认门户 cookie：匿名和 Bearer 都不能读项目列表。
func TestConsoleReadPathsRequirePortalSession(t *testing.T) {
	s := newWriteAuthServer(t)

	for _, authorization := range []string{"", "Bearer good-key"} {
		req := httptest.NewRequest(http.MethodGet, "/api/projects", nil)
		if authorization != "" {
			req.Header.Set("Authorization", authorization)
		}
		rec := httptest.NewRecorder()
		s.router.ServeHTTP(rec, req)
		// 已挂载密钥时 401；只有 lookup 没有密钥时 503。两者都表示读被拒绝。
		if rec.Code != http.StatusUnauthorized && rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("read authorization=%q status=%d body=%s", authorization, rec.Code, strings.TrimSpace(rec.Body.String()))
		}
	}
}
