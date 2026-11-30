package store

import (
	"encoding/json"
	"testing"
)

func TestParseMetricRulesPrecedenceAndHidden(t *testing.T) {
	rules := parseMetricRules(metricConfig(t, []any{
		map[string]any{"1": "train/global_step", "6": []int{3}},
		map[string]any{"1": "train/loss", "4": "train/custom_step", "6": []int{3}},
		map[string]any{"1": "train/hidden_probe", "6": []int{2, 3}},
		map[string]any{"2": "train/*", "4": "train/prefix_step", "6": []int{1}},
		map[string]any{"2": "*", "5": 1, "6": []int{1, 3}},
	}))

	if axis, ok := rules.stepMetric("train/loss"); !ok || axis != "train/custom_step" {
		t.Fatalf("exact train/loss axis=%q ok=%v", axis, ok)
	}
	if axis, ok := rules.stepMetric("train/acc"); !ok || axis != "train/prefix_step" {
		t.Fatalf("train/* axis=%q ok=%v", axis, ok)
	}
	if axis, ok := rules.stepMetric("val/loss"); !ok || axis != "train/global_step" {
		t.Fatalf("* axis=%q ok=%v, index should point at the first record", axis, ok)
	}
	if axis, ok := rules.stepMetric("train/global_step"); ok || axis != "" {
		t.Fatalf("exact name without step_metric inherited axis %q", axis)
	}
	if !rules.hidden("train/hidden_probe") {
		t.Fatal("hidden_probe should be hidden")
	}
	if rules.hidden("train/loss") || rules.hidden("val/loss") {
		t.Fatal("unmarked metrics should stay visible")
	}
}

func TestParseMetricRulesIgnoresMissingConfig(t *testing.T) {
	if !parseMetricRules(nil).empty() {
		t.Fatal("nil config should have no rules")
	}
	if !parseMetricRules(json.RawMessage(`{"lr":{"value":0.1}}`)).empty() {
		t.Fatal("config without _wandb.m should have no rules")
	}
}

func TestDefineMetricAxisReplacesChartStep(t *testing.T) {
	db := setupTestDB(t)
	run := insertAxisRun(t, db, "axis-replace", hfMetricConfig(t), []map[string]any{
		{"_step": 0.0, "train/loss": 1.2, "train/global_step": 5.0, "train/hidden_probe": 9.0},
		{"_step": 1.0, "train/loss": 0.9, "train/global_step": 10.0, "train/hidden_probe": 8.0},
		{"_step": 2.0, "train/loss": 0.7},
	})

	keys, err := db.GetHistoryKeys(run.ID)
	if err != nil {
		t.Fatalf("GetHistoryKeys: %v", err)
	}
	if containsKey(keys, "train/hidden_probe") {
		t.Fatalf("hidden key returned: %v", keys)
	}
	if !containsKey(keys, "train/loss") || !containsKey(keys, "train/global_step") {
		t.Fatalf("visible keys missing: %v", keys)
	}

	points := collectScalars(t, db, run.ID, 0, []string{"train/loss", "train/global_step", "train/hidden_probe"}, nil, nil)
	loss, global := points["train/loss"], points["train/global_step"]
	if len(loss) != 2 || loss[0].Step != 5 || loss[1].Step != 10 || loss[0].Value != 1.2 {
		t.Fatalf("loss points=%v", loss)
	}
	if len(global) != 2 || global[0].Step != 0 || global[1].Step != 1 || global[0].Value != 5 || global[1].Value != 10 {
		t.Fatalf("global_step chart=%v", global)
	}
	if len(points["train/hidden_probe"]) != 0 {
		t.Fatalf("hidden series returned: %v", points["train/hidden_probe"])
	}

	var storedX float64
	if err := db.QueryRow("SELECT x_step FROM history_scalars WHERE run_id = ? AND `key` = ? AND step = 0", run.ID, "train/loss").Scan(&storedX); err != nil {
		t.Fatalf("x_step: %v", err)
	}
	if storedX != 0 {
		t.Fatalf("x_step rewritten to %v", storedX)
	}
}

func TestDefineMetricAxisZoomUsesDisplayRange(t *testing.T) {
	db := setupTestDB(t)
	run := insertAxisRun(t, db, "axis-zoom", hfMetricConfig(t), []map[string]any{
		{"_step": 0.0, "train/loss": 1.2, "train/global_step": 5.0},
		{"_step": 1.0, "train/loss": 0.9, "train/global_step": 10.0},
		{"_step": 2.0, "train/loss": 0.7, "train/global_step": 15.0},
		{"_step": 3.0, "train/loss": 0.5, "train/global_step": 20.0},
	})
	xMin, xMax := 6.0, 14.0
	loss := collectScalars(t, db, run.ID, 0, []string{"train/loss"}, &xMin, &xMax)["train/loss"]
	if len(loss) != 1 || loss[0].Step != 10 || loss[0].Value != 0.9 {
		t.Fatalf("zoomed loss=%v", loss)
	}
	global := collectScalars(t, db, run.ID, 0, []string{"train/global_step"}, &xMin, &xMax)["train/global_step"]
	if len(global) != 0 {
		t.Fatalf("global_step chart should filter internal step 6..14, got %v", global)
	}
}

func TestDefineMetricAxisBucketsByInternalStep(t *testing.T) {
	db := setupTestDB(t)
	rows := make([]map[string]any, 0, 6)
	for step := 0; step < 6; step++ {
		rows = append(rows, map[string]any{
			"_step":             float64(step),
			"train/loss":        float64(step + 1),
			"train/global_step": float64((step + 1) * 5),
		})
	}
	run := insertAxisRun(t, db, "axis-bucket", hfMetricConfig(t), rows)
	loss := collectScalars(t, db, run.ID, 2, []string{"train/loss"}, nil, nil)["train/loss"]
	if len(loss) != 2 {
		t.Fatalf("bucket count=%d points=%v", len(loss), loss)
	}
	if loss[0].Step != 10 || loss[1].Step != 25 {
		t.Fatalf("bucket s=%v want 10 and 25", []float64{loss[0].Step, loss[1].Step})
	}
	if loss[0].Value != 2 || loss[1].Value != 5 {
		t.Fatalf("bucket v=%v want 2 and 5", []float64{loss[0].Value, loss[1].Value})
	}
}

func TestDefineMetricHistogramUsesAxis(t *testing.T) {
	db := setupTestDB(t)
	run := insertAxisRun(t, db, "axis-hist", hfMetricConfig(t), []map[string]any{
		{"_step": 0.0, "train/global_step": 5.0, "grad": map[string]any{"_type": "histogram", "bins": []float64{0, 1, 2}, "values": []float64{3, 4}}},
		{"_step": 1.0, "grad": map[string]any{"_type": "histogram", "bins": []float64{0, 1, 2}, "values": []float64{1, 1}}},
	})
	var points []HistogramPoint
	err := db.StreamHistoryHistograms(run.ID, func(p HistogramPoint) error {
		points = append(points, p)
		return nil
	})
	if err != nil {
		t.Fatalf("StreamHistoryHistograms: %v", err)
	}
	if len(points) != 1 || points[0].Key != "grad" || points[0].Step != 5 {
		t.Fatalf("histograms=%v", points)
	}
}

func TestProjectHistoryUsesEachRunAxis(t *testing.T) {
	db := setupTestDB(t)
	withAxis := insertAxisRun(t, db, "axis-project", hfMetricConfig(t), []map[string]any{
		{"_step": 0.0, "train/loss": 1.2, "train/global_step": 5.0},
	})
	plain, err := db.UpsertRun(UpsertRunParams{Entity: "local", Project: "axis-project", Name: "plain"})
	if err != nil {
		t.Fatalf("UpsertRun plain: %v", err)
	}
	if err := db.InsertHistoryBatch(plain.ID, []struct {
		Step int
		Data json.RawMessage
	}{{Step: 0, Data: mustJSON(t, map[string]any{"_step": 7.0, "train/loss": 0.4})}}); err != nil {
		t.Fatalf("InsertHistoryBatch: %v", err)
	}
	db.Flush()

	got := map[string]float64{}
	err = db.StreamProjectHistoryScalars(withAxis.ProjectID, 0, func(p ProjectScalarPoint) error {
		if p.Key == "train/loss" {
			got[p.RunID] = p.Step
		}
		return nil
	})
	if err != nil {
		t.Fatalf("StreamProjectHistoryScalars: %v", err)
	}
	if got[withAxis.ID] != 5 || got[plain.ID] != 7 {
		t.Fatalf("project steps=%v", got)
	}
}

func TestAxisStepBoundsBinarySearch(t *testing.T) {
	db := setupTestDB(t)
	rows := make([]map[string]any, 0, 8)
	for step := 0; step < 8; step++ {
		rows = append(rows, map[string]any{
			"_step":             float64(step * 3),
			"train/loss":        1.0,
			"train/global_step": float64((step + 1) * 5),
		})
	}
	run := insertAxisRun(t, db, "axis-search", hfMetricConfig(t), rows)
	xMin, xMax := 12.0, 28.0
	bounds, err := db.axisStepBounds(run.ID, "train/global_step", &xMin, &xMax)
	if err != nil {
		t.Fatalf("axisStepBounds: %v", err)
	}
	if !bounds.ok || bounds.lo != 6 || bounds.hi != 12 {
		t.Fatalf("bounds=%+v want steps 6..12", bounds)
	}
}

func hfMetricConfig(t *testing.T) json.RawMessage {
	t.Helper()
	return metricConfig(t, []any{
		map[string]any{"1": "train/global_step", "6": []int{3}},
		map[string]any{"1": "train/hidden_probe", "6": []int{2, 3}},
		map[string]any{"2": "*", "5": 1, "6": []int{1, 3}},
	})
}

func metricConfig(t *testing.T, records []any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"_wandb": map[string]any{"value": map[string]any{"m": records}},
	})
	if err != nil {
		t.Fatalf("metric config: %v", err)
	}
	return raw
}

func insertAxisRun(t *testing.T, db *DB, project string, config json.RawMessage, rows []map[string]any) *Run {
	t.Helper()
	run, err := db.UpsertRun(UpsertRunParams{Entity: "local", Project: project, Name: "run1", Config: config})
	if err != nil {
		t.Fatalf("UpsertRun: %v", err)
	}
	batch := make([]struct {
		Step int
		Data json.RawMessage
	}, len(rows))
	for i, row := range rows {
		batch[i] = struct {
			Step int
			Data json.RawMessage
		}{Step: i, Data: mustJSON(t, row)}
	}
	if err := db.InsertHistoryBatch(run.ID, batch); err != nil {
		t.Fatalf("InsertHistoryBatch: %v", err)
	}
	db.Flush()
	return run
}

func collectScalars(t *testing.T, db *DB, runID string, maxPoints int, keys []string, xMin, xMax *float64) map[string][]ScalarPoint {
	t.Helper()
	out := map[string][]ScalarPoint{}
	err := db.StreamHistoryScalars(runID, maxPoints, keys, xMin, xMax, func(p ScalarPoint) error {
		out[p.Key] = append(out[p.Key], p)
		return nil
	})
	if err != nil {
		t.Fatalf("StreamHistoryScalars: %v", err)
	}
	return out
}

func containsKey(keys []string, want string) bool {
	for _, key := range keys {
		if key == want {
			return true
		}
	}
	return false
}
