package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/sarna/worb/internal/auth"
	"github.com/sarna/worb/internal/store"
)

func newWandbRedirectServer(t *testing.T) (*Server, *store.Run) {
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

	run, err := db.UpsertRun(store.UpsertRunParams{
		Entity:  "1000003429",
		Project: "studio_training",
		Name:    "j8k008jt",
	})
	if err != nil {
		t.Fatalf("UpsertRun: %v", err)
	}

	s := &Server{config: Config{Host: "127.0.0.1", Port: 18082, DataDir: dir, DBEngine: "sqlite"}, store: db}
	s.setupRoutes()
	return s, run
}

func TestWandbRunRedirectToConsoleWithoutCookie(t *testing.T) {
	s, run := newWandbRedirectServer(t)
	t.Setenv("APP_ENV", "pre")
	t.Setenv("WORB_CONSOLE_BASE_URL", "")
	t.Setenv("CONSOLE_WEB_BASE_URL", "")

	req := httptest.NewRequest(http.MethodGet, "/1000003429/studio_training/runs/j8k008jt", nil)
	rec := httptest.NewRecorder()
	s.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusFound {
		t.Fatalf("status %d body %s", rec.Code, rec.Body.String())
	}
	want := "https://pre-console.pyromind.ai/training-board/runs/" + run.ID
	if got := rec.Header().Get("Location"); got != want {
		t.Fatalf("Location = %q, want %q", got, want)
	}
	if got := rec.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}
}

func TestWandbRunRedirectPrefersExplicitConsoleBaseURL(t *testing.T) {
	s, run := newWandbRedirectServer(t)
	t.Setenv("APP_ENV", "pre")
	t.Setenv("WORB_CONSOLE_BASE_URL", "https://console.example.test/")
	t.Setenv("CONSOLE_WEB_BASE_URL", "https://ignored.example.test")

	req := httptest.NewRequest(http.MethodGet, "/1000003429/studio_training/runs/j8k008jt", nil)
	rec := httptest.NewRecorder()
	s.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusFound {
		t.Fatalf("status %d body %s", rec.Code, rec.Body.String())
	}
	want := "https://console.example.test/training-board/runs/" + run.ID
	if got := rec.Header().Get("Location"); got != want {
		t.Fatalf("Location = %q, want %q", got, want)
	}
}

func TestWandbRunRedirectFallsBackToBuiltInUIWhenConsoleUnconfigured(t *testing.T) {
	s, run := newWandbRedirectServer(t)
	t.Setenv("APP_ENV", "")
	t.Setenv("WORB_CONSOLE_BASE_URL", "")
	t.Setenv("CONSOLE_WEB_BASE_URL", "")

	req := httptest.NewRequest(http.MethodGet, "/1000003429/studio_training/runs/j8k008jt", nil)
	rec := httptest.NewRecorder()
	s.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusFound {
		t.Fatalf("status %d body %s", rec.Code, rec.Body.String())
	}
	want := "/runs/" + run.ID
	if got := rec.Header().Get("Location"); got != want {
		t.Fatalf("Location = %q, want %q", got, want)
	}
}

func TestWandbRunRedirectIgnoresInvalidConsoleBaseURL(t *testing.T) {
	s, run := newWandbRedirectServer(t)
	t.Setenv("APP_ENV", "pre")
	t.Setenv("WORB_CONSOLE_BASE_URL", "javascript:alert(1)")

	req := httptest.NewRequest(http.MethodGet, "/1000003429/studio_training/runs/j8k008jt", nil)
	rec := httptest.NewRecorder()
	s.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusFound {
		t.Fatalf("status %d body %s", rec.Code, rec.Body.String())
	}
	want := "/runs/" + run.ID
	if got := rec.Header().Get("Location"); got != want {
		t.Fatalf("Location = %q, want %q", got, want)
	}
}

func TestWandbRunRedirectMissingRunReturns404(t *testing.T) {
	s, _ := newWandbRedirectServer(t)
	t.Setenv("APP_ENV", "pre")
	t.Setenv("WORB_CONSOLE_BASE_URL", "")

	req := httptest.NewRequest(http.MethodGet, "/1000003429/studio_training/runs/missing-run", nil)
	rec := httptest.NewRecorder()
	s.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status %d body %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "run not found") {
		t.Fatalf("body = %q, want run not found", rec.Body.String())
	}
}

func TestWandbRunRedirectMissingProjectReturns404(t *testing.T) {
	s, _ := newWandbRedirectServer(t)
	t.Setenv("APP_ENV", "pre")
	t.Setenv("WORB_CONSOLE_BASE_URL", "")

	req := httptest.NewRequest(http.MethodGet, "/1000003429/missing-project/runs/j8k008jt", nil)
	rec := httptest.NewRecorder()
	s.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status %d body %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "project not found") {
		t.Fatalf("body = %q, want project not found", rec.Body.String())
	}
}
