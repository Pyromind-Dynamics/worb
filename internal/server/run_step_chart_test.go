package server

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/sarna/worb/internal/auth"
	"github.com/sarna/worb/internal/store"
)

type stepChartLookup struct{}

func (stepChartLookup) Lookup(ctx context.Context, token string) (string, int) {
	return "1", 0
}

func mustJSON(t *testing.T, v map[string]any) json.RawMessage {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	return data
}

func TestRunChartHistoryStartsAtLoggedStep(t *testing.T) {
	t.Setenv("WORB_ALLOW_LEGACY_AUTH", "true")
	auth.SetLookup(stepChartLookup{})
	dir := t.TempDir()
	db, err := store.New(dir, "sqlite")
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	run, err := db.UpsertRun(store.UpsertRunParams{
		Entity:      "local",
		Project:     "step-from-31",
		Name:        "run-step31",
		DisplayName: "step-from-31",
	})
	if err != nil {
		t.Fatalf("UpsertRun: %v", err)
	}

	batch := make([]struct {
		Step int
		Data json.RawMessage
	}, 10)
	for i := 0; i < 10; i++ {
		// Agent: 用奇数起点 31，才能覆盖 Chart.js 把轴 floor 成 30 的情况。
		step := 31 + i
		batch[i] = struct {
			Step int
			Data json.RawMessage
		}{
			Step: i,
			Data: mustJSON(t, map[string]any{
				"_step":        float64(step),
				"train/loss":   1.0 - float64(i)*0.05,
				"val/accuracy": 0.5 + float64(i)*0.04,
			}),
		}
	}
	if err := db.InsertHistoryBatch(run.ID, batch); err != nil {
		t.Fatalf("InsertHistoryBatch: %v", err)
	}
	db.Flush()

	s := &Server{
		config: Config{Host: "127.0.0.1", Port: 18080, DataDir: dir, DBEngine: "sqlite"},
		store:  db,
	}
	s.setupRoutes()
	ts := httptest.NewServer(s.router)
	t.Cleanup(ts.Close)

	resp, err := http.Get(ts.URL + "/api/runs/" + run.ID + "/history?keys=train%2Floss")
	if err != nil {
		t.Fatalf("history: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("history status %d", resp.StatusCode)
	}

	var steps []float64
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var p store.ScalarPoint
		if err := json.Unmarshal([]byte(line), &p); err != nil {
			t.Fatalf("ndjson: %v", err)
		}
		steps = append(steps, p.Step)
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if len(steps) != 10 || steps[0] != 31 || steps[len(steps)-1] != 40 {
		t.Fatalf("history steps = %v, want 31..40", steps)
	}

	page, err := http.Get(ts.URL + "/projects/" + run.ProjectID)
	if err != nil {
		t.Fatalf("project page: %v", err)
	}
	defer page.Body.Close()
	body, err := io.ReadAll(page.Body)
	if err != nil {
		t.Fatalf("project body: %v", err)
	}
	html := string(body)
	if !strings.Contains(html, ">Step Count<") || strings.Contains(html, ">Steps<") || !strings.Contains(html, ">Max Step<") || !strings.Contains(html, ">40<") {
		t.Fatalf("project page missing Step Count or Max Step column: %s", html)
	}

	if os.Getenv("WORB_KEEP_UI") == "1" {
		url := ts.URL + "/runs/" + run.ID
		t.Logf("WORB_UI_URL=%s", url)
		if err := os.WriteFile("/tmp/worb-ui-url.txt", []byte(url+"\n"), 0644); err != nil {
			t.Fatalf("write url: %v", err)
		}
		time.Sleep(90 * time.Second)
	}
}
