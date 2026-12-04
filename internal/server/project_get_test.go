package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sarna/worb/internal/auth"
	"github.com/sarna/worb/internal/store"
)

type projectGetLookup struct{ uid string }

func (l projectGetLookup) Lookup(ctx context.Context, token string) (string, int) {
	if token == "valid" {
		return l.uid, 0
	}
	return "", http.StatusUnauthorized
}

func newProjectGetServer(t *testing.T) (*Server, *store.DB) {
	t.Helper()
	t.Setenv("WORB_ALLOW_LEGACY_AUTH", "true")
	auth.SetLookup(nil)
	t.Cleanup(func() { auth.SetLookup(nil) })

	dir := t.TempDir()
	db, err := store.New(dir, "sqlite")
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	s := &Server{config: Config{Host: "127.0.0.1", Port: 18082, DataDir: dir, DBEngine: "sqlite"}, store: db}
	s.setupRoutes()
	return s, db
}

func TestGetProjectReturnsProject(t *testing.T) {
	s, db := newProjectGetServer(t)
	proj, err := db.EnsureProject("1000000001", "demo")
	if err != nil {
		t.Fatalf("EnsureProject: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/projects/"+proj.ID, nil)
	rec := httptest.NewRecorder()
	s.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status %d body %s", rec.Code, rec.Body.String())
	}
	var got store.Project
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.ID != proj.ID || got.Entity != "1000000001" || got.Name != "demo" {
		t.Fatalf("project = %+v, want %+v", got, proj)
	}
}

func TestGetProjectMissingReturnsNotFound(t *testing.T) {
	s, _ := newProjectGetServer(t)

	req := httptest.NewRequest(http.MethodGet, "/api/projects/does-not-exist", nil)
	rec := httptest.NewRecorder()
	s.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status %d body %s", rec.Code, rec.Body.String())
	}
}

func TestGetProjectIsScopedToBearerEntity(t *testing.T) {
	s, db := newProjectGetServer(t)
	foreign, err := db.EnsureProject("1000000001", "demo")
	if err != nil {
		t.Fatalf("EnsureProject: %v", err)
	}
	own, err := db.EnsureProject("1000000002", "demo")
	if err != nil {
		t.Fatalf("EnsureProject: %v", err)
	}
	auth.SetLookup(projectGetLookup{uid: "1000000002"})

	get := func(id string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/api/projects/"+id, nil)
		req.Header.Set("Authorization", "Bearer valid")
		rec := httptest.NewRecorder()
		s.router.ServeHTTP(rec, req)
		return rec
	}

	if rec := get(foreign.ID); rec.Code != http.StatusNotFound {
		t.Fatalf("foreign project status %d body %s", rec.Code, rec.Body.String())
	}
	if rec := get(own.ID); rec.Code != http.StatusOK {
		t.Fatalf("own project status %d body %s", rec.Code, rec.Body.String())
	}
}
