package filestream

import (
	"bytes"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/sarna/worb/internal/auth"
	"github.com/sarna/worb/internal/store"
)

func TestServeHTTPLogsReceivedParams(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.UpsertRun(store.UpsertRunParams{Entity: "local", Project: "demo", Name: "run1"}); err != nil {
		t.Fatalf("UpsertRun: %v", err)
	}

	target := "/files/url%2Dentity/demo/run1/file_stream?foo=1&bar=a%20b"
	body := []byte(`{"complete":false, "files" : {"wandb-history.jsonl":{"content":["{\"loss\":0.5,\"_step\":1}"],"offset":0}}}`)
	var logs bytes.Buffer
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, target, bytes.NewReader(body))
	newTestRouter(db).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status %d body %s", rec.Code, rec.Body.String())
	}
	got := logs.String()
	if !strings.Contains(got, req.Host+target) || !strings.Contains(got, string(body)) {
		t.Fatalf("log missing raw url or json:\n%s", got)
	}
	if strings.Contains(got, "user_id=") || strings.Contains(got, "url_entity=") {
		t.Fatalf("log reformatted the request:\n%s", got)
	}
}

func TestServeHTTPLogsParamsWhenBodyIsInvalid(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.UpsertRun(store.UpsertRunParams{Entity: "local", Project: "demo", Name: "run1"}); err != nil {
		t.Fatalf("UpsertRun: %v", err)
	}

	target := "/files/url-entity/demo/run1/file_stream?x=1&y=2"
	body := []byte(`{"files":`)
	var logs bytes.Buffer
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, target, bytes.NewReader(body))
	newTestRouter(db).ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status %d", rec.Code)
	}
	got := logs.String()
	if !strings.Contains(got, req.Host+target) || !strings.Contains(got, string(body)) {
		t.Fatalf("log missing raw url or invalid json:\n%s", got)
	}
}

// 与 master 一致：file_stream 先 EnsureProject，再查 run。run 不存在时返回 404，
// 但 project 已经按当前 entity 创建。
func TestServeHTTPCreatesProjectForUnknownRun(t *testing.T) {
	db := openTestDB(t)
	body := []byte(`{"files":{}}`)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/files/local/missing/run/file_stream", bytes.NewReader(body))
	newTestRouter(db).ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status %d body %s", rec.Code, rec.Body.String())
	}
	projects, err := db.ListProjects("local")
	if err != nil {
		t.Fatalf("ListProjects: %v", err)
	}
	if len(projects) != 1 || projects[0].Name != "missing" {
		t.Fatalf("project = %+v, want one local/missing project", projects)
	}
}

func openTestDB(t *testing.T) *store.DB {
	t.Helper()
	db, err := store.New(t.TempDir(), "sqlite")
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func newTestRouter(db *store.DB) http.Handler {
	r := chi.NewRouter()
	r.Use(auth.Middleware)
	r.Post("/files/{entity}/{project}/{run}/file_stream", (&Handler{Store: db}).ServeHTTP)
	return r
}
