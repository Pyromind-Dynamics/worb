package filestream

import (
	"bytes"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/sarna/worb/internal/auth"
	"github.com/sarna/worb/internal/store"
)

func captureLogs(f func()) string {
	var logs bytes.Buffer
	func() {
		defer log.SetOutput(log.Writer())
		log.SetOutput(&logs)
		f()
	}()
	return logs.String()
}

func TestServeHTTPLogsReceivedParams(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.UpsertRun(store.UpsertRunParams{Entity: "local", Project: "demo", Name: "run1"}); err != nil {
		t.Fatalf("UpsertRun: %v", err)
	}

	target := "/files/url%2Dentity/demo/run1/file_stream?foo=1&bar=a%20b"
	body := []byte(`{"complete":false, "files" : {"wandb-history.jsonl":{"content":["{\"loss\":0.5,\"_step\":1}"],"offset":0}}}`)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, target, bytes.NewReader(body))
	req.Header.Set("X-Task-Id", "123")
	req.Header.Set("X-Node-Code", "Train/Stage_1")
	req.Header.Set("Example-Label", "demo")
	req.Header.Add("X-Trace", "first")
	req.Header.Add("X-Trace", "second")
	req.Header.Set("X-Api-Key", "private-key")
	got := captureLogs(func() { newTestRouter(db).ServeHTTP(rec, req) })

	if rec.Code != http.StatusOK {
		t.Fatalf("status %d body %s", rec.Code, rec.Body.String())
	}
	want := `[filestream] Example-Label="demo" X-Node-Code="Train/Stage_1" X-Task-Id="123" X-Trace="first" X-Trace="second"`
	if !strings.Contains(got, want+"\n") || strings.Contains(got, "private-key") {
		t.Fatalf("unexpected request headers:\n%s", got)
	}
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
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, target, bytes.NewReader(body))
	req.Header.Set("Experiment", "sft")
	req.Header.Set("Cookie", "session=private-cookie")
	got := captureLogs(func() { newTestRouter(db).ServeHTTP(rec, req) })

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status %d", rec.Code)
	}
	if !strings.Contains(got, `[filestream] Experiment="sft"`+"\n") || strings.Contains(got, "private-cookie") {
		t.Fatalf("unexpected headers for invalid JSON:\n%s", got)
	}
	if !strings.Contains(got, req.Host+target) || !strings.Contains(got, string(body)) {
		t.Fatalf("log missing raw url or invalid json:\n%s", got)
	}
}

func TestLogReceivedParamsSkipsCredentials(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/file_stream", nil)
	for _, name := range []string{
		"Authorization", "Proxy-Authorization", "Cookie", "Set-Cookie", "X-Auth-Token",
		"X-API-Key", "WANDB_API_KEY", "X-AccessKey", "X-Client-Secret", "X-Password",
		"X-Credential", "X-Signature", "X-Session-Id", "X-Forwarded-Access-Token",
		"X-Client-Key", "X-Security-Key", "X-Wandb-Key",
	} {
		req.Header.Set(name, "private-value")
	}
	req.Header.Set("X-Other", "Bearer private-token")
	req.Header.Add("X-Other", "Basic private-auth")
	req.Header.Add("X-Other", "eyJhbGci.private-payload.signature")
	req.Header.Set("X-Original-Url", "/upload?a=1&access_token=private-query")
	writeLog := func() { logReceivedParams(req, []byte("{}")) }
	got := captureLogs(writeLog)
	if !strings.HasSuffix(got, "[filestream]\n"+req.Host+"/file_stream\n{}\n") || strings.Contains(got, "private-") {
		t.Fatalf("unexpected log when all headers are credentials:\n%s", got)
	}

	req.Header.Add("X-Other", "123\nforged")
	got = captureLogs(writeLog)
	if !strings.Contains(got, `[filestream] X-Other="123\nforged"`+"\n") || strings.Contains(got, "private-") {
		t.Fatalf("unexpected log with mixed header values:\n%s", got)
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
