package server

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/sarna/worb/internal/auth"
	"github.com/sarna/worb/internal/store"
)

func TestProjectRunsReturnsEmptyArray(t *testing.T) {
	t.Setenv("WORB_ALLOW_LEGACY_AUTH", "true")
	auth.SetLookup(nil)
	t.Cleanup(func() { auth.SetLookup(nil) })

	dir := t.TempDir()
	db, err := store.New(dir, "sqlite")
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	proj, err := db.EnsureProject("local", "empty-project")
	if err != nil {
		t.Fatalf("EnsureProject: %v", err)
	}

	s := &Server{config: Config{Host: "127.0.0.1", Port: 18081, DataDir: dir, DBEngine: "sqlite"}, store: db}
	s.setupRoutes()
	ts := httptest.NewServer(s.router)
	t.Cleanup(ts.Close)

	for _, path := range []string{
		"/api/projects/" + proj.ID + "/runs",
		"/api/projects/" + proj.ID + "/runs?view=charts",
	} {
		resp, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatalf("get %s: %v", path, err)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s status %d body %s", path, resp.StatusCode, body)
		}
		if strings.TrimSpace(string(body)) != "[]" {
			t.Fatalf("%s body %q, want []", path, body)
		}
	}
}
