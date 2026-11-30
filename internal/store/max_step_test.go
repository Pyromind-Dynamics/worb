package store

import (
	"encoding/json"
	"testing"
)

func TestRunMaxStepsUsesInternalStepWithoutCustomAxis(t *testing.T) {
	db := setupTestDB(t)
	plain := insertNamedAxisRun(t, db, "max-step", "plain", nil, []map[string]any{
		{"_step": 20.0, "loss": 0.5},
		{"_step": 29.0, "loss": 0.2},
	})
	empty := insertNamedAxisRun(t, db, "max-step", "empty", nil, nil)

	cells := mustMaxSteps(t, db, []*Run{plain, empty})
	if cells[plain.ID] != (MaxStepCell{Text: "29", Sort: "29"}) {
		t.Fatalf("plain cell=%+v", cells[plain.ID])
	}
	if cells[empty.ID] != (MaxStepCell{Text: "0", Sort: "0"}) {
		t.Fatalf("empty cell=%+v", cells[empty.ID])
	}
}

func TestRunMaxStepsUsesSingleCustomAxis(t *testing.T) {
	db := setupTestDB(t)
	run := insertNamedAxisRun(t, db, "max-step-one", "hf", metricConfig(t, []any{
		map[string]any{"1": "secret_step", "6": []int{2, 3}},
		map[string]any{"2": "*", "5": 1, "6": []int{1, 3}},
	}), []map[string]any{
		{"_step": 0.0, "train/loss": 1.0, "secret_step": 5.0},
		{"_step": 335.0, "train/loss": 0.2, "secret_step": 211.0},
		{"_step": 400.0, "secret_step": 180.0},
	})
	missing := insertNamedAxisRun(t, db, "max-step-one", "missing-axis", metricConfig(t, []any{
		map[string]any{"2": "*", "4": "train/global_step"},
	}), []map[string]any{
		{"_step": 0.0, "train/loss": 1.0},
	})

	cells := mustMaxSteps(t, db, []*Run{run})
	if cells[run.ID] != (MaxStepCell{Text: "335 / 211", Title: "_step / secret_step", Sort: "335"}) {
		t.Fatalf("single axis cell=%+v", cells[run.ID])
	}
	missingCells := mustMaxSteps(t, db, []*Run{missing})
	if missingCells[missing.ID] != (MaxStepCell{Text: "0 / -", Title: "_step / train/global_step", Sort: "0"}) {
		t.Fatalf("missing axis cell=%+v", missingCells[missing.ID])
	}
}

func TestRunMaxStepsAlignsMultipleAxes(t *testing.T) {
	db := setupTestDB(t)
	project := "max-step-many"
	d := insertNamedAxisRun(t, db, project, "d", axesConfig(t, "eval/step", "train/global_step"), []map[string]any{
		{"_step": 4.0, "eval/step": 516.0, "train/global_step": 789.0},
	})
	e := insertNamedAxisRun(t, db, project, "e", axesConfig(t, "eval/step", "train/global_step"), []map[string]any{
		{"_step": 4.0, "eval/step": 10.0, "train/global_step": 20.0},
	})
	f := insertNamedAxisRun(t, db, project, "f", axesConfig(t, "train/global_step", "val/step"), []map[string]any{
		{"_step": 8.0, "train/global_step": 100.0, "val/step": 3000.0},
	})
	single := insertNamedAxisRun(t, db, project, "single", metricConfig(t, []any{
		map[string]any{"2": "*", "4": "train/global_step"},
	}), []map[string]any{
		{"_step": 3.0, "train/global_step": 25.0, "train/loss": 0.4},
	})
	blank := insertNamedAxisRun(t, db, project, "blank", axesConfig(t, "eval/step", "train/global_step"), nil)

	cells := mustMaxSteps(t, db, []*Run{d, e, f, single, blank})
	title := "_step / eval/step / train/global_step / val/step"
	if cells[d.ID] != (MaxStepCell{Text: "- / 516 / 789 / -", Title: title, Missing: true}) {
		t.Fatalf("D cell=%+v", cells[d.ID])
	}
	if cells[e.ID] != (MaxStepCell{Text: "- / 10 / 20 / -", Title: title, Missing: true}) {
		t.Fatalf("E cell=%+v", cells[e.ID])
	}
	if cells[f.ID] != (MaxStepCell{Text: "- / - / 100 / 3000", Title: title, Missing: true}) {
		t.Fatalf("F cell=%+v", cells[f.ID])
	}
	if cells[single.ID] != (MaxStepCell{Text: "3 / - / 25 / -", Title: title, Sort: "3"}) {
		t.Fatalf("single cell=%+v", cells[single.ID])
	}
	if cells[blank.ID].Text != "" || !cells[blank.ID].Missing || cells[blank.ID].Title != title {
		t.Fatalf("blank cell=%+v", cells[blank.ID])
	}
}

func TestRunMaxStepsCollapsesRepeatedAxis(t *testing.T) {
	db := setupTestDB(t)
	run := insertNamedAxisRun(t, db, "max-step-repeat", "repeat", metricConfig(t, []any{
		map[string]any{"2": "train/*", "4": "train/global_step"},
		map[string]any{"2": "*", "4": "train/global_step"},
	}), []map[string]any{
		{"train/global_step": 8.0},
		{"train/global_step": 12.0},
	})
	cells := mustMaxSteps(t, db, []*Run{run})
	if cells[run.ID] != (MaxStepCell{Text: "- / 12", Title: "_step / train/global_step", Missing: true}) {
		t.Fatalf("repeated axis cell=%+v", cells[run.ID])
	}
}

func axesConfig(t *testing.T, left, right string) json.RawMessage {
	t.Helper()
	return metricConfig(t, []any{
		map[string]any{"2": left + "/*", "4": left},
		map[string]any{"2": right + "/*", "4": right},
	})
}

func insertNamedAxisRun(t *testing.T, db *DB, project, name string, config json.RawMessage, rows []map[string]any) *Run {
	t.Helper()
	run, err := db.UpsertRun(UpsertRunParams{Entity: "local", Project: project, Name: name, Config: config})
	if err != nil {
		t.Fatalf("UpsertRun: %v", err)
	}
	if len(rows) == 0 {
		return run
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

func mustMaxSteps(t *testing.T, db *DB, runs []*Run) map[string]MaxStepCell {
	t.Helper()
	cells, err := db.RunMaxSteps(runs)
	if err != nil {
		t.Fatalf("RunMaxSteps: %v", err)
	}
	return cells
}
