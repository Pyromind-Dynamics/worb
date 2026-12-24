package server

import (
	"bufio"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/sarna/worb/internal/auth"
	"github.com/sarna/worb/internal/store"
)

func TestHistoryKeyMaxStepsEndpointAndPerKeySampling(t *testing.T) {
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
		Project:     "history-key-max",
		Name:        "run-key-max",
		DisplayName: "run-key-max",
	})
	if err != nil {
		t.Fatalf("UpsertRun: %v", err)
	}
	batch := make([]struct {
		Step int
		Data json.RawMessage
	}, 1657)
	for i := range batch {
		batch[i] = struct {
			Step int
			Data json.RawMessage
		}{
			Step: i,
			Data: mustJSON(t, map[string]any{
				"_step":      float64(i),
				"train/loss": float64(i),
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

	resp, err := http.Get(ts.URL + "/api/runs/" + run.ID + "/history/key-max-steps?keys=train%2Floss")
	if err != nil {
		t.Fatalf("key-max-steps: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("key-max-steps status %d", resp.StatusCode)
	}
	var maxSteps map[string]float64
	if err := json.NewDecoder(resp.Body).Decode(&maxSteps); err != nil {
		t.Fatalf("decode key-max-steps: %v", err)
	}
	if maxSteps["train/loss"] != 1656 {
		t.Fatalf("maxSteps=%v want train/loss=1656", maxSteps)
	}

	keyMaxJSON, err := json.Marshal(map[string]float64{"train/loss": 4000})
	if err != nil {
		t.Fatalf("marshal key max: %v", err)
	}
	historyURL := ts.URL + "/api/runs/" + run.ID + "/history?keys=train%2Floss&maxPoints=1000" +
		"&sampleMaxStep=1500&sampleKeyMaxSteps=" + url.QueryEscape(string(keyMaxJSON))
	historyResp, err := http.Get(historyURL)
	if err != nil {
		t.Fatalf("history: %v", err)
	}
	defer historyResp.Body.Close()
	if historyResp.StatusCode != http.StatusOK {
		t.Fatalf("history status %d", historyResp.StatusCode)
	}
	var steps []float64
	sc := bufio.NewScanner(historyResp.Body)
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
		if len(steps) == 3 {
			break
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if len(steps) != 3 || steps[0] != 0 || steps[1] != 8 || steps[2] != 16 {
		t.Fatalf("steps=%v want [0 8 16] (per-key max 4000 -> stride 8, not fallback 1500 -> stride 4)", steps)
	}
}
