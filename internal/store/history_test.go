package store

import (
	"encoding/json"
	"math"
	"testing"
)

func TestFlushScalarsMaintainsRunSteps(t *testing.T) {
	db := setupTestDB(t)

	run, err := db.UpsertRun(UpsertRunParams{Entity: "local", Project: "history-steps", Name: "run1"})
	if err != nil {
		t.Fatalf("UpsertRun: %v", err)
	}

	batch := []struct {
		Step int
		Data json.RawMessage
	}{
		{Step: 1, Data: mustJSON(t, map[string]any{"loss": 1.0, "acc": 0.1})},
		{Step: 2, Data: mustJSON(t, map[string]any{"loss": 2.0, "acc": 0.2})},
		{Step: 2, Data: mustJSON(t, map[string]any{"loss": 2.1, "acc": 0.3})},
		{Step: 4, Data: mustJSON(t, map[string]any{"loss": 4.0})},
	}

	if err := db.InsertHistoryBatch(run.ID, batch); err != nil {
		t.Fatalf("InsertHistoryBatch: %v", err)
	}
	db.Flush()

	var stepCount, historyLineCount int
	if err := db.QueryRow("SELECT COUNT(*) FROM run_steps WHERE run_id = ?", run.ID).Scan(&stepCount); err != nil {
		t.Fatalf("run_steps count: %v", err)
	}
	if err := db.QueryRow("SELECT history_line_count FROM runs WHERE id = ?", run.ID).Scan(&historyLineCount); err != nil {
		t.Fatalf("history_line_count: %v", err)
	}
	if stepCount != 3 {
		t.Fatalf("expected 3 unique steps, got %d", stepCount)
	}
	if historyLineCount != 3 {
		t.Fatalf("expected history_line_count=3, got %d", historyLineCount)
	}
}

func TestStreamHistoryScalarsBackfillsRunSteps(t *testing.T) {
	db := setupTestDB(t)

	run, err := db.UpsertRun(UpsertRunParams{Entity: "local", Project: "history-backfill", Name: "run1"})
	if err != nil {
		t.Fatalf("UpsertRun: %v", err)
	}

	batch := []struct {
		Step int
		Data json.RawMessage
	}{
		{Step: 10, Data: mustJSON(t, map[string]any{"loss": 10.0})},
		{Step: 12, Data: mustJSON(t, map[string]any{"loss": 12.0})},
		{Step: 15, Data: mustJSON(t, map[string]any{"loss": 15.0})},
	}

	if err := db.InsertHistoryBatch(run.ID, batch); err != nil {
		t.Fatalf("InsertHistoryBatch: %v", err)
	}
	db.Flush()

	if _, err := db.Exec("DELETE FROM run_steps WHERE run_id = ?", run.ID); err != nil {
		t.Fatalf("clear run_steps: %v", err)
	}
	if _, err := db.Exec("UPDATE runs SET history_line_count = 3 WHERE id = ?", run.ID); err != nil {
		t.Fatalf("restore history_line_count: %v", err)
	}

	xMin := 11.0
	xMax := 15.0
	var points []ScalarPoint
	err = db.StreamHistoryScalars(run.ID, 2, []string{"loss"}, &xMin, &xMax, func(p ScalarPoint) error {
		points = append(points, p)
		return nil
	})
	if err != nil {
		t.Fatalf("StreamHistoryScalars: %v", err)
	}
	if len(points) != 2 {
		t.Fatalf("expected 2 points after exact backfill count, got %d", len(points))
	}

	var stepCount int
	if err := db.QueryRow("SELECT COUNT(*) FROM run_steps WHERE run_id = ?", run.ID).Scan(&stepCount); err != nil {
		t.Fatalf("run_steps count: %v", err)
	}
	if stepCount != 3 {
		t.Fatalf("expected 3 backfilled steps, got %d", stepCount)
	}
}

func TestHistoryUsesWandbStepNotFileOffset(t *testing.T) {
	db := setupTestDB(t)

	run, err := db.UpsertRun(UpsertRunParams{Entity: "local", Project: "history-wandb-step", Name: "run1"})
	if err != nil {
		t.Fatalf("UpsertRun: %v", err)
	}

	// Agent: file_stream 行号从 0 起，JSON 里的 `_step` 从 20 起，图表应显示 20。
	batch := []struct {
		Step int
		Data json.RawMessage
	}{
		{Step: 0, Data: mustJSON(t, map[string]any{"_step": 20.0, "train/loss": 1.0})},
		{Step: 1, Data: mustJSON(t, map[string]any{"_step": 21.0, "train/loss": 0.9})},
		{Step: 2, Data: mustJSON(t, map[string]any{"_step": 29.0, "train/loss": 0.5})},
		{Step: 3, Data: mustJSON(t, map[string]any{"loss": 0.1})},
	}

	if err := db.InsertHistoryBatch(run.ID, batch); err != nil {
		t.Fatalf("InsertHistoryBatch: %v", err)
	}
	db.Flush()

	var points []ScalarPoint
	err = db.StreamHistoryScalars(run.ID, 0, []string{"train/loss", "loss"}, nil, nil, func(p ScalarPoint) error {
		points = append(points, p)
		return nil
	})
	if err != nil {
		t.Fatalf("StreamHistoryScalars: %v", err)
	}

	got := map[string][]float64{}
	for _, p := range points {
		got[p.Key] = append(got[p.Key], p.Step)
	}
	if len(got["train/loss"]) != 3 || got["train/loss"][0] != 20 || got["train/loss"][1] != 21 || got["train/loss"][2] != 29 {
		t.Fatalf("train/loss steps = %v, want 20,21,29", got["train/loss"])
	}
	if len(got["loss"]) != 1 || got["loss"][0] != 3 {
		t.Fatalf("fallback loss step = %v, want file offset 3", got["loss"])
	}

	var minStep, maxStep int
	if err := db.QueryRow("SELECT MIN(step), MAX(step) FROM history_scalars WHERE run_id = ? AND `key` = ?", run.ID, "train/loss").Scan(&minStep, &maxStep); err != nil {
		t.Fatalf("min/max step: %v", err)
	}
	if minStep != 20 || maxStep != 29 {
		t.Fatalf("stored train/loss steps min=%d max=%d, want 20..29", minStep, maxStep)
	}
}

func historyObj(t *testing.T, v map[string]any) map[string]json.RawMessage {
	t.Helper()
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(mustJSON(t, v), &obj); err != nil {
		t.Fatalf("historyObj: %v", err)
	}
	return obj
}

// TestWandbHistoryStepFields `_step` 是 wandb 标准；没有时才认 `step`；都没有用行号。
// TestWandbHistoryStepFields uses wandb `_step` first, then `step`, then the file_stream offset.
func TestWandbHistoryStepFields(t *testing.T) {
	cases := []struct {
		name     string
		obj      map[string]any
		fallback int
		wantStep int
		wantX    bool
		wantXVal float64
	}{
		{name: "wandb _step", obj: map[string]any{"_step": 20.0, "loss": 1.0}, fallback: 0, wantStep: 20, wantX: true, wantXVal: 20},
		{name: "plain step", obj: map[string]any{"step": 15.0, "loss": 1.0}, fallback: 0, wantStep: 15, wantX: true, wantXVal: 15},
		// Agent: 同时有 `_step` 和 `step` 时必须用 wandb 标准 `_step`。
		{name: "prefer _step", obj: map[string]any{"_step": 20.0, "step": 99.0, "loss": 1.0}, fallback: 0, wantStep: 20, wantX: true, wantXVal: 20},
		{name: "invalid _step uses step", obj: map[string]any{"_step": "x", "step": 7.0, "loss": 1.0}, fallback: 0, wantStep: 7, wantX: true, wantXVal: 7},
		{name: "offset fallback", obj: map[string]any{"loss": 1.0}, fallback: 3, wantStep: 3, wantX: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			step, x := wandbHistoryStep(historyObj(t, tc.obj), tc.fallback)
			if step != tc.wantStep {
				t.Fatalf("step=%d want %d", step, tc.wantStep)
			}
			if tc.wantX {
				if x == nil || *x != tc.wantXVal {
					t.Fatalf("xStep=%v want %v", x, tc.wantXVal)
				}
				return
			}
			if x != nil {
				t.Fatalf("xStep=%v want nil", *x)
			}
		})
	}
}

// TestParseHistoryRowsStepNotAMetric `_step`/`step` 只当坐标，不会当成一条叫 step 的指标。
// TestParseHistoryRowsStepNotAMetric keeps `_step`/`step` as the axis, not as a plotted metric.
func TestParseHistoryRowsStepNotAMetric(t *testing.T) {
	scalars, _ := parseHistoryRows([]struct {
		Step int
		Data json.RawMessage
	}{
		{Step: 0, Data: mustJSON(t, map[string]any{"_step": 20.0, "step": 99.0, "loss": 1.5})},
	})
	if len(scalars) != 1 {
		t.Fatalf("got %d scalars, want 1", len(scalars))
	}
	if scalars[0].key != "loss" || scalars[0].step != 20 {
		t.Fatalf("key=%s step=%d", scalars[0].key, scalars[0].step)
	}
	if scalars[0].xStep == nil || *scalars[0].xStep != 20 {
		t.Fatalf("xStep=%v want 20", scalars[0].xStep)
	}
}

// TestHistoryPlainStepWithoutUnderscore 只有 JSON `step` 时主键和图表 x 也用它，兼容旧解析和迁移数据。
// TestHistoryPlainStepWithoutUnderscore uses JSON `step` for PK and chart x when `_step` is absent.
func TestHistoryPlainStepWithoutUnderscore(t *testing.T) {
	db := setupTestDB(t)
	run, err := db.UpsertRun(UpsertRunParams{Entity: "local", Project: "history-plain-step", Name: "run1"})
	if err != nil {
		t.Fatalf("UpsertRun: %v", err)
	}
	batch := []struct {
		Step int
		Data json.RawMessage
	}{
		{Step: 0, Data: mustJSON(t, map[string]any{"step": 40.0, "acc": 0.2})},
	}
	if err := db.InsertHistoryBatch(run.ID, batch); err != nil {
		t.Fatalf("InsertHistoryBatch: %v", err)
	}
	db.Flush()

	var points []ScalarPoint
	err = db.StreamHistoryScalars(run.ID, 0, []string{"acc"}, nil, nil, func(p ScalarPoint) error {
		points = append(points, p)
		return nil
	})
	if err != nil {
		t.Fatalf("StreamHistoryScalars: %v", err)
	}
	if len(points) != 1 || points[0].Step != 40 {
		t.Fatalf("points=%v want step 40", points)
	}
}

// TestDownsampleSamplesRealScalarRows 超过 maxPoints 时只抽样真实行，不返回平均后的 s/v。
// TestDownsampleSamplesRealScalarRows samples real rows beyond maxPoints instead of averaging s/v.
func TestDownsampleSamplesRealScalarRows(t *testing.T) {
	db := setupTestDB(t)
	run, err := db.UpsertRun(UpsertRunParams{Entity: "local", Project: "history-sample", Name: "run1"})
	if err != nil {
		t.Fatalf("UpsertRun: %v", err)
	}
	batch := make([]struct {
		Step int
		Data json.RawMessage
	}, 10)
	for i := 0; i < 10; i++ {
		batch[i] = struct {
			Step int
			Data json.RawMessage
		}{Step: i, Data: mustJSON(t, map[string]any{"train/loss": float64(i * 10)})}
	}
	if err := db.InsertHistoryBatch(run.ID, batch); err != nil {
		t.Fatalf("InsertHistoryBatch: %v", err)
	}
	db.Flush()

	var points []ScalarPoint
	err = db.StreamHistoryScalars(run.ID, 3, []string{"train/loss"}, nil, nil, func(p ScalarPoint) error {
		points = append(points, p)
		return nil
	})
	if err != nil {
		t.Fatalf("StreamHistoryScalars: %v", err)
	}
	if len(points) != 3 {
		t.Fatalf("sample points=%v want 3", points)
	}
	wantSteps := []float64{0, 5, 9}
	wantValues := []float64{0, 50, 90}
	for i, p := range points {
		if p.Step != wantSteps[i] || p.Value != wantValues[i] {
			t.Fatalf("point[%d]=%+v want step=%v value=%v", i, p, wantSteps[i], wantValues[i])
		}
		if p.Index != int(p.Step) {
			t.Fatalf("point[%d] index=%d want internal step %v", i, p.Index, p.Step)
		}
		if p.Min != nil || p.Max != nil {
			t.Fatalf("point[%d] should not carry bucket min/max: %+v", i, p)
		}
	}
}

func TestSampleProfileSelectsOneRuleByTotalSteps(t *testing.T) {
	cases := []struct {
		span float64
		want int
	}{
		{400, 2},
		{1000, 2},
		{1100, 4},
		{1500, 4},
		{2000, 4},
		{2200, 8},
		{3000, 8},
		{3001, 8},
		{4000, 8},
		{5000, 16},
		{11895, 72},
	}
	for _, tc := range cases {
		profile := buildSampleProfile(tc.span, 1000, 0)
		if profile == nil || len(profile.bands) != 1 || profile.bands[0].stride != tc.want {
			t.Fatalf("span=%v profile=%+v want single stride=%d", tc.span, profile, tc.want)
		}
	}
	if p := newSampleProfile(1500, 1000); p == nil || len(p.bands) != 1 || p.bands[0].stride != 4 {
		t.Fatalf("total=1500 should use 1000-2000 rule stride 4: %+v", p)
	}
}

func TestSampleProfileAlignsDifferentRunLengths(t *testing.T) {
	profile := newSampleProfile(11895, 1000)
	if profile == nil {
		t.Fatal("profile should be enabled above maxPoints")
	}
	if len(profile.bands) != 1 || profile.bands[0].stride != 72 {
		t.Fatalf("bands=%+v want single stride=72", profile.bands)
	}

	keep := func(maxStep int) map[float64]bool {
		cursor := profile.cursor()
		out := map[float64]bool{}
		for x := 0.0; x <= float64(maxStep); x++ {
			if cursor.keep(x) {
				out[x] = true
			}
		}
		return out
	}
	short, long := keep(2500), keep(11895)
	if len(short) > 1000 || len(long) > 1000 {
		t.Fatalf("points exceed maxPoints: short=%d long=%d", len(short), len(long))
	}
	for x := range short {
		if !long[x] {
			t.Fatalf("step %v kept by the short run but dropped by the long run", x)
		}
	}
}

func TestSampleProfileDisabledWithinCap(t *testing.T) {
	if newSampleProfile(500, 1000) != nil {
		t.Fatal("a chart within maxPoints must not be sampled")
	}
	if newSampleProfile(11895, 0) != nil {
		t.Fatal("maxPoints=0 must not be sampled")
	}
}

func TestSampleProfileForRangeRebasesZoomWindow(t *testing.T) {
	xMin, xMax := 3000.0, 3400.0
	profile := sampleProfileForRange(4000, 1000, &xMin, &xMax)
	if profile == nil {
		t.Fatal("zoomed window should keep sampling")
	}
	if len(profile.bands) != 1 || profile.bands[0].start != 3000 || profile.bands[0].stride != 2 {
		t.Fatalf("bands=%+v want single band start=3000 stride=2", profile.bands)
	}
	cursor := profile.cursor()
	var kept []float64
	for x := 3000.0; x <= 3400; x++ {
		if cursor.keep(x) {
			kept = append(kept, x)
		}
	}
	if len(kept) != 201 || kept[0] != 3000 || kept[len(kept)-1] != 3400 {
		t.Fatalf("kept=%d points want 201 points 3000..3400", len(kept))
	}
	if kept[1] != 3002 || kept[2] != 3004 {
		t.Fatalf("kept head=%v want 3000,3002,3004", kept[:3])
	}
}

func TestSampleProfileForRangePartialAndInvalidWindows(t *testing.T) {
	plain := sampleProfileForRange(11895, 1000, nil, nil)
	want := newSampleProfile(11895, 1000)
	if plain == nil || want == nil {
		t.Fatal("full chart should be sampled")
	}
	if len(want.bands) != 1 || len(plain.bands) != 1 || plain.bands[0] != want.bands[0] {
		t.Fatalf("plain bands=%+v want=%+v", plain.bands, want.bands)
	}

	// 只设置 xMin：选区 [3000, 4000] 总步数 1000 → 0-1000 档 stride 2。
	xMin := 3000.0
	left := sampleProfileForRange(4000, 1000, &xMin, nil)
	if left == nil || len(left.bands) != 1 || left.bands[0].start != 3000 || left.bands[0].stride != 2 {
		t.Fatalf("left-only bands=%+v", left)
	}

	// 只设置 xMax：选区 [0, 400] 总步数 400 → 0-1000 档 stride 2。
	xMax := 400.0
	right := sampleProfileForRange(4000, 1000, nil, &xMax)
	if right == nil || len(right.bands) != 1 || right.bands[0].start != 0 || right.bands[0].stride != 2 {
		t.Fatalf("right-only bands=%+v", right)
	}

	// 整图未超过 maxPoints 时即使缩放也不抽样。
	if small := sampleProfileForRange(500, 1000, &xMin, &xMax); small != nil {
		t.Fatal("chart within maxPoints must not be sampled even when zoomed")
	}

	// 起点大于终点时回退到整图规则：总步数 4000 → 3000+ 档 stride 8。
	badMin, badMax := 3400.0, 3000.0
	back := sampleProfileForRange(4000, 1000, &badMin, &badMax)
	if back == nil || len(back.bands) != 1 || back.bands[0].start != 0 || back.bands[0].stride != 8 {
		t.Fatalf("invalid window should fall back to full-chart profile: %+v", back)
	}

	// NaN / Inf 边界视为未设置：只保留有效的 xMin，窗口 [3000, 4000] → stride 2。
	nan := math.NaN()
	inf := math.Inf(1)
	withNaNMax := sampleProfileForRange(4000, 1000, &xMin, &nan)
	if withNaNMax == nil || len(withNaNMax.bands) != 1 || withNaNMax.bands[0].start != 3000 || withNaNMax.bands[0].stride != 2 {
		t.Fatalf("NaN xMax should be ignored: %+v", withNaNMax)
	}
	withOnlyBad := sampleProfileForRange(4000, 1000, &nan, &inf)
	if withOnlyBad == nil || len(withOnlyBad.bands) != 1 || withOnlyBad.bands[0].start != 0 || withOnlyBad.bands[0].stride != 8 {
		t.Fatalf("non-finite bounds should fall back to full chart: %+v", withOnlyBad)
	}
}

func TestStreamHistoryScalarsSampledUsesFixedRule(t *testing.T) {
	db := setupTestDB(t)
	run, err := db.UpsertRun(UpsertRunParams{Entity: "local", Project: "history-bands", Name: "run1"})
	if err != nil {
		t.Fatalf("UpsertRun: %v", err)
	}
	batch := make([]struct {
		Step int
		Data json.RawMessage
	}, 10)
	for i := range batch {
		batch[i] = struct {
			Step int
			Data json.RawMessage
		}{Step: i, Data: mustJSON(t, map[string]any{"loss": float64(i)})}
	}
	if err := db.InsertHistoryBatch(run.ID, batch); err != nil {
		t.Fatalf("InsertHistoryBatch: %v", err)
	}
	db.Flush()

	var points []ScalarPoint
	err = db.StreamHistoryScalarsSampled(run.ID, 1000, 1500, []string{"loss"}, nil, nil, func(p ScalarPoint) error {
		points = append(points, p)
		return nil
	})
	if err != nil {
		t.Fatalf("StreamHistoryScalarsSampled: %v", err)
	}
	// 总步数 1500 落在 1000-2000 档：整图 stride 4，不补发末点。
	want := []float64{0, 4, 8}
	if len(points) != len(want) {
		t.Fatalf("points=%v want steps %v", points, want)
	}
	for i, step := range want {
		if points[i].Step != step {
			t.Fatalf("point[%d] step=%v want %v", i, points[i].Step, step)
		}
	}
}

func TestStreamHistoryScalarsSampledUsesTotalStepsRuleAcrossRuns(t *testing.T) {
	db := setupTestDB(t)
	runA, err := db.UpsertRun(UpsertRunParams{Entity: "local", Project: "history-total-rule", Name: "runA"})
	if err != nil {
		t.Fatalf("UpsertRun A: %v", err)
	}
	runB, err := db.UpsertRun(UpsertRunParams{Entity: "local", Project: "history-total-rule", Name: "runB"})
	if err != nil {
		t.Fatalf("UpsertRun B: %v", err)
	}
	insert := func(runID string, from, to int) {
		batch := make([]struct {
			Step int
			Data json.RawMessage
		}, 0, to-from+1)
		for step := from; step <= to; step++ {
			batch = append(batch, struct {
				Step int
				Data json.RawMessage
			}{Step: step, Data: mustJSON(t, map[string]any{"loss": float64(step)})})
		}
		if err := db.InsertHistoryBatch(runID, batch); err != nil {
			t.Fatalf("InsertHistoryBatch: %v", err)
		}
	}
	insert(runA.ID, 0, 1000)
	insert(runB.ID, 800, 1500)
	db.Flush()

	collect := func(runID string) []float64 {
		var points []ScalarPoint
		if err := db.StreamHistoryScalarsSampled(runID, 1000, 1500, []string{"loss"}, nil, nil, func(p ScalarPoint) error {
			points = append(points, p)
			return nil
		}); err != nil {
			t.Fatalf("StreamHistoryScalarsSampled: %v", err)
		}
		if len(points) == 0 {
			return nil
		}
		steps := make([]float64, len(points))
		for i, p := range points {
			steps[i] = p.Step
			if i > 0 && p.Step-points[i-1].Step != 4 {
				t.Fatalf("run %s gap=%v at index %d", runID, p.Step-points[i-1].Step, i)
			}
		}
		return steps
	}
	a := collect(runA.ID)
	b := collect(runB.ID)
	// 图表总步数 1500 → 1000-2000 档 stride 4，两条线整段都用同一 stride，且重叠区网格一致。
	if len(a) != 251 || a[0] != 0 || a[len(a)-1] != 1000 {
		t.Fatalf("runA steps=%d first=%v last=%v", len(a), a[0], a[len(a)-1])
	}
	if len(b) != 176 || b[0] != 800 || b[len(b)-1] != 1500 {
		t.Fatalf("runB steps=%d first=%v last=%v", len(b), b[0], b[len(b)-1])
	}
}

func TestStreamHistoryScalarsSampledUsesAxisX(t *testing.T) {
	db := setupTestDB(t)
	rows := make([]map[string]any, 0, 6)
	for step := 0; step < 6; step++ {
		rows = append(rows, map[string]any{
			"_step":             float64(step),
			"train/loss":        float64(step + 1),
			"train/global_step": float64((step + 1) * 5),
		})
	}
	run := insertAxisRun(t, db, "axis-bands", hfMetricConfig(t), rows)

	var points []ScalarPoint
	err := db.StreamHistoryScalarsSampled(run.ID, 8, 12000, []string{"train/loss"}, nil, nil, func(p ScalarPoint) error {
		points = append(points, p)
		return nil
	})
	if err != nil {
		t.Fatalf("StreamHistoryScalarsSampled: %v", err)
	}
	// 总步数 12000 → 3000+ 档，maxPoints=8 时 budget=1、tailWidth=9000 → stride 9000；
	// x=5 开 bucket，同一 bucket 的后续行不再输出，也不补发末点。
	if len(points) != 1 || points[0].Step != 5 {
		t.Fatalf("axis fixed-rule points=%v want only step 5", points)
	}
}

func TestStreamHistoryScalarsSampledRebasesZoomWindow(t *testing.T) {
	db := setupTestDB(t)
	run, err := db.UpsertRun(UpsertRunParams{Entity: "local", Project: "history-zoom-bands", Name: "run1"})
	if err != nil {
		t.Fatalf("UpsertRun: %v", err)
	}
	batch := make([]struct {
		Step int
		Data json.RawMessage
	}, 0, 441)
	for step := 2980; step <= 3420; step++ {
		batch = append(batch, struct {
			Step int
			Data json.RawMessage
		}{Step: step, Data: mustJSON(t, map[string]any{"loss": float64(step)})})
	}
	if err := db.InsertHistoryBatch(run.ID, batch); err != nil {
		t.Fatalf("InsertHistoryBatch: %v", err)
	}
	db.Flush()

	xMin, xMax := 3000.0, 3400.0
	var points []ScalarPoint
	err = db.StreamHistoryScalarsSampled(run.ID, 1000, 4000, []string{"loss"}, &xMin, &xMax, func(p ScalarPoint) error {
		points = append(points, p)
		return nil
	})
	if err != nil {
		t.Fatalf("StreamHistoryScalarsSampled: %v", err)
	}
	// 选区共 400 步，落入 0-1000 档 stride=2，整个选区统一输出 3000,3002,...,3400。
	if len(points) != 201 {
		t.Fatalf("zoom window points=%d want 201", len(points))
	}
	for i, p := range points {
		if wantStep := float64(3000 + i*2); p.Step != wantStep {
			t.Fatalf("point[%d] step=%v want %v", i, p.Step, wantStep)
		}
	}
}

func TestStreamHistoryScalarsSampledZoomTo1100StepsUses1000To2000Rule(t *testing.T) {
	db := setupTestDB(t)
	run, err := db.UpsertRun(UpsertRunParams{Entity: "local", Project: "history-zoom-1100", Name: "run1"})
	if err != nil {
		t.Fatalf("UpsertRun: %v", err)
	}
	batch := make([]struct {
		Step int
		Data json.RawMessage
	}, 0, 4001)
	for step := 0; step <= 4000; step++ {
		batch = append(batch, struct {
			Step int
			Data json.RawMessage
		}{Step: step, Data: mustJSON(t, map[string]any{"loss": float64(step)})})
	}
	if err := db.InsertHistoryBatch(run.ID, batch); err != nil {
		t.Fatalf("InsertHistoryBatch: %v", err)
	}
	db.Flush()

	collect := func(xMin, xMax *float64) []ScalarPoint {
		var points []ScalarPoint
		if err := db.StreamHistoryScalarsSampled(run.ID, 1000, 4000, []string{"loss"}, xMin, xMax, func(p ScalarPoint) error {
			points = append(points, p)
			return nil
		}); err != nil {
			t.Fatalf("StreamHistoryScalarsSampled: %v", err)
		}
		return points
	}
	// 未框选总步数 4000 → 3000+ 档 stride 8。
	full := collect(nil, nil)
	if len(full) != 501 || full[0].Step != 0 || full[len(full)-1].Step != 4000 {
		t.Fatalf("full chart points=%d first=%v last=%v", len(full), full[0].Step, full[len(full)-1].Step)
	}
	for i := 1; i < len(full); i++ {
		if full[i].Step-full[i-1].Step != 8 {
			t.Fatalf("full chart gap=%v at %d", full[i].Step-full[i-1].Step, i)
		}
	}

	// 框选 400-1500 共 1100 步 → 1000-2000 档 stride 4，整段重新取样 276 点。
	xMin, xMax := 400.0, 1500.0
	window := collect(&xMin, &xMax)
	if len(window) != 276 || window[0].Step != 400 || window[len(window)-1].Step != 1500 {
		t.Fatalf("zoom 1100 points=%d first=%v last=%v", len(window), window[0].Step, window[len(window)-1].Step)
	}
	for i, p := range window {
		if want := float64(400 + i*4); p.Step != want {
			t.Fatalf("point[%d] step=%v want %v", i, p.Step, want)
		}
	}
}

func TestStreamHistoryScalarsSampledRebasesZoomWindowOnAxis(t *testing.T) {
	db := setupTestDB(t)
	rows := make([]map[string]any, 0, 441)
	for step := 2980; step <= 3420; step++ {
		rows = append(rows, map[string]any{
			"_step":             float64(step),
			"train/loss":        float64(step),
			"train/global_step": float64(step),
		})
	}
	run := insertAxisRun(t, db, "axis-zoom-bands", hfMetricConfig(t), rows)

	xMin, xMax := 3000.0, 3400.0
	var points []ScalarPoint
	err := db.StreamHistoryScalarsSampled(run.ID, 1000, 4000, []string{"train/loss"}, &xMin, &xMax, func(p ScalarPoint) error {
		points = append(points, p)
		return nil
	})
	if err != nil {
		t.Fatalf("StreamHistoryScalarsSampled: %v", err)
	}
	if len(points) != 201 {
		t.Fatalf("axis zoom window points=%d want 201", len(points))
	}
	for i, p := range points {
		if wantStep := float64(3000 + i*2); p.Step != wantStep {
			t.Fatalf("point[%d] step=%v want %v", i, p.Step, wantStep)
		}
	}
}

func TestStreamHistoryScalarsSampledFractionalWindow(t *testing.T) {
	db := setupTestDB(t)
	run, err := db.UpsertRun(UpsertRunParams{Entity: "local", Project: "history-zoom-fraction", Name: "run1"})
	if err != nil {
		t.Fatalf("UpsertRun: %v", err)
	}
	batch := make([]struct {
		Step int
		Data json.RawMessage
	}, 0, 401)
	for step := 3000; step <= 3400; step++ {
		batch = append(batch, struct {
			Step int
			Data json.RawMessage
		}{Step: step, Data: mustJSON(t, map[string]any{"loss": float64(step)})})
	}
	if err := db.InsertHistoryBatch(run.ID, batch); err != nil {
		t.Fatalf("InsertHistoryBatch: %v", err)
	}
	db.Flush()

	xMin, xMax := 3000.5, 3400.5
	var points []ScalarPoint
	err = db.StreamHistoryScalarsSampled(run.ID, 1000, 4000, []string{"loss"}, &xMin, &xMax, func(p ScalarPoint) error {
		points = append(points, p)
		return nil
	})
	if err != nil {
		t.Fatalf("StreamHistoryScalarsSampled: %v", err)
	}
	// 窗口外的 3000 不能返回；从 3001 起按 stride=2 取样，末行 3400 与 3399 同 bucket 不补发。
	if len(points) != 200 || points[0].Step != 3001 || points[1].Step != 3003 || points[len(points)-1].Step != 3399 {
		t.Fatalf("fractional window got %d points first=%v second=%v last=%v", len(points), points[0].Step, points[1].Step, points[len(points)-1].Step)
	}
	for i := 1; i < len(points); i++ {
		if points[i].Step-points[i-1].Step != 2 {
			t.Fatalf("fractional window gap=%v at %d", points[i].Step-points[i-1].Step, i)
		}
	}
}

func TestStreamHistoryScalarsSampledCrossesRebasedBands(t *testing.T) {
	db := setupTestDB(t)
	run, err := db.UpsertRun(UpsertRunParams{Entity: "local", Project: "history-zoom-bands-cross", Name: "run1"})
	if err != nil {
		t.Fatalf("UpsertRun: %v", err)
	}
	batch := make([]struct {
		Step int
		Data json.RawMessage
	}, 0, 2201)
	for step := 900; step <= 3100; step++ {
		batch = append(batch, struct {
			Step int
			Data json.RawMessage
		}{Step: step, Data: mustJSON(t, map[string]any{"loss": float64(step)})})
	}
	if err := db.InsertHistoryBatch(run.ID, batch); err != nil {
		t.Fatalf("InsertHistoryBatch: %v", err)
	}
	db.Flush()

	xMin, xMax := 900.0, 3100.0
	var points []ScalarPoint
	err = db.StreamHistoryScalarsSampled(run.ID, 1000, 4000, []string{"loss"}, &xMin, &xMax, func(p ScalarPoint) error {
		points = append(points, p)
		return nil
	})
	if err != nil {
		t.Fatalf("StreamHistoryScalarsSampled: %v", err)
	}
	// 选区宽 2200 落在 2000-3000 档：整段统一 stride 8，不再按 x 位置切 2/4/8。
	if len(points) != 276 {
		t.Fatalf("wide window points=%d want 276", len(points))
	}
	for i, p := range points {
		want := float64(900 + i*8)
		if p.Step != want {
			t.Fatalf("point[%d] step=%v want %v", i, p.Step, want)
		}
	}
}

func TestStreamHistoryScalarsSampledSingleBound(t *testing.T) {
	db := setupTestDB(t)
	run, err := db.UpsertRun(UpsertRunParams{Entity: "local", Project: "history-zoom-single-bound", Name: "run1"})
	if err != nil {
		t.Fatalf("UpsertRun: %v", err)
	}
	batch := make([]struct {
		Step int
		Data json.RawMessage
	}, 0, 441)
	for step := 2980; step <= 3420; step++ {
		batch = append(batch, struct {
			Step int
			Data json.RawMessage
		}{Step: step, Data: mustJSON(t, map[string]any{"loss": float64(step)})})
	}
	if err := db.InsertHistoryBatch(run.ID, batch); err != nil {
		t.Fatalf("InsertHistoryBatch: %v", err)
	}
	db.Flush()

	xMin := 3000.0
	var points []ScalarPoint
	err = db.StreamHistoryScalarsSampled(run.ID, 1000, 4000, []string{"loss"}, &xMin, nil, func(p ScalarPoint) error {
		points = append(points, p)
		return nil
	})
	if err != nil {
		t.Fatalf("StreamHistoryScalarsSampled: %v", err)
	}
	// 只给 xMin 时窗口为 [3000, 4000]，总步数 1000 落在 0-1000 档，整段 stride 2。
	if len(points) != 211 || points[0].Step != 3000 || points[len(points)-1].Step != 3420 {
		t.Fatalf("single-bound points=%d first=%v last=%v", len(points), points[0].Step, points[len(points)-1].Step)
	}
}

func mustJSON(t *testing.T, v map[string]any) json.RawMessage {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	return data
}

func TestGetHistoryKeyMaxStepsUsesDisplayedCustomAxis(t *testing.T) {
	db := setupTestDB(t)
	config := metricConfig(t, []any{
		map[string]any{"2": "*", "4": "train/global_step"},
	})
	// 模拟日志行内部 _step 已到 11895，但图表自定义横轴 train/global_step 只到 1656。
	rows := make([]map[string]any, 1657)
	for i := range rows {
		internalStep := float64(i) * 11895.0 / 1656.0
		rows[i] = map[string]any{
			"_step":             math.Floor(internalStep),
			"train/global_step": float64(i),
			"train/loss":        1.0 - float64(i)/2000.0,
		}
	}
	run := insertAxisRun(t, db, "history-key-max-axis", config, rows)

	maxSteps, err := db.GetHistoryKeyMaxSteps(run.ID, []string{"train/loss"})
	if err != nil {
		t.Fatalf("GetHistoryKeyMaxSteps: %v", err)
	}
	if got := maxSteps["train/loss"]; got != 1656 {
		t.Fatalf("train/loss max=%v want 1656 (custom axis, not internal _step 11895)", got)
	}

	var points []ScalarPoint
	err = db.StreamHistoryScalarsSampledByKey(
		run.ID,
		1000,
		11895,
		map[string]float64{"train/loss": maxSteps["train/loss"]},
		[]string{"train/loss"},
		nil,
		nil,
		func(p ScalarPoint) error {
			points = append(points, p)
			return nil
		},
	)
	if err != nil {
		t.Fatalf("StreamHistoryScalarsSampledByKey: %v", err)
	}
	if len(points) != 415 {
		t.Fatalf("points=%d want 415 (0..1656 stride 4)", len(points))
	}
	for i, p := range points {
		if want := float64(i * 4); p.Step != want {
			t.Fatalf("point[%d] step=%v want %v", i, p.Step, want)
		}
	}
}

func TestGetHistoryKeyMaxStepsPlainKeysAndFallbackSampling(t *testing.T) {
	db := setupTestDB(t)
	run := insertAxisRun(t, db, "history-key-max-plain", nil, []map[string]any{
		{"_step": 0.0, "short": 1.0, "long": 1.0},
		{"_step": 4.0, "short": 1.1, "long": 1.1},
		{"_step": 8.0, "short": 1.2, "long": 1.2},
		{"_step": 12.0, "short": 1.3, "long": 1.3},
		{"_step": 16.0, "short": 1.4, "long": 1.4},
		{"_step": 1656.0, "short": 2.0},
		{"_step": 11895.0, "long": 2.0},
	})

	maxSteps, err := db.GetHistoryKeyMaxSteps(run.ID, []string{"short", "long", "missing"})
	if err != nil {
		t.Fatalf("GetHistoryKeyMaxSteps: %v", err)
	}
	if maxSteps["short"] != 1656 || maxSteps["long"] != 11895 {
		t.Fatalf("maxSteps=%v want short=1656 long=11895", maxSteps)
	}
	if _, ok := maxSteps["missing"]; ok {
		t.Fatalf("missing key should be omitted: %v", maxSteps)
	}

	// keyMaxSteps 未提供的 key 仍回退到 sampleMaxStep，保持旧调用方兼容。
	var points []ScalarPoint
	err = db.StreamHistoryScalarsSampledByKey(
		run.ID,
		1000,
		4000,
		map[string]float64{"short": 1656},
		[]string{"short", "long"},
		nil,
		nil,
		func(p ScalarPoint) error {
			points = append(points, p)
			return nil
		},
	)
	if err != nil {
		t.Fatalf("StreamHistoryScalarsSampledByKey fallback: %v", err)
	}
	byKey := map[string][]float64{}
	for _, p := range points {
		byKey[p.Key] = append(byKey[p.Key], p.Step)
	}
	if got := byKey["short"]; len(got) != 6 || got[0] != 0 || got[5] != 1656 {
		t.Fatalf("short points=%v want 0,4,8,12,16,1656 (stride 4)", got)
	}
	if got := byKey["long"]; len(got) != 4 || got[0] != 0 || got[1] != 8 || got[2] != 16 || got[3] != 11895 {
		t.Fatalf("long points=%v want 0,8,16,11895 (fallback stride 8)", got)
	}
}

func TestGetHistoryKeyMaxStepsGroupsByCustomAxis(t *testing.T) {
	db := setupTestDB(t)
	config := metricConfig(t, []any{
		map[string]any{"2": "train/*", "4": "train/global_step"},
		map[string]any{"2": "*", "4": "system/step"},
	})
	run := insertAxisRun(t, db, "history-key-max-multi-axis", config, []map[string]any{
		{"_step": 0.0, "train/loss": 1.0, "train/global_step": 10.0, "system/mem": 2.0, "system/step": 100.0},
		{"_step": 1.0, "train/loss": 2.0, "train/global_step": 20.0, "system/mem": 3.0, "system/step": 5.0},
	})
	maxSteps, err := db.GetHistoryKeyMaxSteps(run.ID, []string{"train/loss", "system/mem"})
	if err != nil {
		t.Fatalf("GetHistoryKeyMaxSteps: %v", err)
	}
	if maxSteps["train/loss"] != 20 || maxSteps["system/mem"] != 100 {
		t.Fatalf("maxSteps=%v want train/loss=20 system/mem=100", maxSteps)
	}
}
