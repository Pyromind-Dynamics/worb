package filestream

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"math/rand"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/sarna/worb/internal/kafka"
	"github.com/sarna/worb/internal/store"
)

func TestTrimStopsAtFirstFittingPrefix(t *testing.T) {
	route := kafka.Route{Env: "pre", Cluster: "cn-east-1", Topic: "worb_events_topic_pre_cn-east-1"}
	for _, tc := range []struct {
		name        string
		count, tail int
	}{
		{"all omitted would exceed limit", 10151, 0},
		{"intermediate sizes increase", 10121, 12},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lines := make([]string, tc.count)
			for i := range lines {
				lines[i] = strings.Repeat("=", 100)
			}
			fill := func(rows []string, seed int64) {
				r := rand.New(rand.NewSource(seed))
				b := make([]byte, 75)
				for i := range rows {
					r.Read(b)
					rows[i] = base64.StdEncoding.EncodeToString(b)
				}
			}
			fill(lines[:6], 21)
			fill(lines[len(lines)-tc.tail:], 100)
			s := &requestSnapshot{
				run: &store.Run{ID: "r", Name: "train"}, project: &store.Project{ID: "p", Name: "test"},
				receivedAt: time.Date(2026, 12, 28, 10, 30, 35, 0, time.UTC),
				userUID:    "u", authSource: "bearer", metadata: map[string]any{"experiment": "a"},
			}
			var sent []kafka.Message
			h := NewHook(route, func(m kafka.Message) { sent = append(sent, m) })
			h.enqueue(s, "output.log", fileStreamFile{Content: lines})
			h.Close()
			if len(sent) != 1 || h.Dropped() != 0 || len(sent[0].Value) > kafka.MaxMessageBytes {
				t.Fatalf("messages=%d dropped=%d", len(sent), h.Dropped())
			}
			_, rows := decodeRecords(t, sent[0].Value)
			if len(rows) != len(lines) {
				t.Fatal("lost rows")
			}
			for i, row := range rows {
				if i < 6 {
					if row["line"] != "[Omit]" || !reflect.DeepEqual(row["truncated_fields"], []any{"line"}) {
						t.Fatalf("expected line %d to be omitted", i)
					}
				} else if row["line"] != lines[i] || row["truncated"] != nil {
					t.Fatalf("unnecessary omission at line %d", i)
				}
			}
			if records, fields := h.Truncated(); records != 6 || fields != 6 {
				t.Fatalf("records=%d fields=%d", records, fields)
			}
		})
	}
}

func TestTrimLargestFirstAcrossRows(t *testing.T) {
	r := rand.New(rand.NewSource(35))
	random := func(n int) string {
		raw := make([]byte, n<<10)
		r.Read(raw)
		return base64.StdEncoding.EncodeToString(raw)
	}
	small, medium, large := strings.Repeat("<", 136<<10), random(160), random(260)
	for filename := range eventTypes {
		t.Run(filename, func(t *testing.T) {
			lines := []string{small, medium, large}
			if filename != "output.log" {
				lines = []string{`{"a":"` + small + `","b":"` + medium + `"}`, `{"z":"` + large + `","loss":0.25}`}
			}
			job := batchJob{
				requestSnapshot: &requestSnapshot{run: &store.Run{ID: "r"}, project: &store.Project{ID: "p"}},
				filename:        filename, file: fileStreamFile{Content: lines},
			}
			var payload []byte
			err := job.emit(kafka.Route{}, func(m kafka.Message) { payload = m.Value }, func(s string) { t.Error(s) })
			if err != nil || len(payload) == 0 || len(payload) > kafka.MaxMessageBytes {
				t.Fatalf("size=%d err=%v", len(payload), err)
			}
			_, rows := decodeRecords(t, payload)
			if filename == "output.log" {
				if rows[0]["line"] != small || rows[1]["line"] != medium || rows[2]["line"] != "[Omit]" {
					t.Fatal("largest log was last in the input")
				}
			} else {
				first := rows[0]["metrics"].(map[string]any)
				second := rows[1]["metrics"].(map[string]any)
				if first["a"] != small || first["b"] != medium || second["z"] != "[Omit]" || second["loss"] != 0.25 || !reflect.DeepEqual(rows[1]["truncated_fields"], []any{"z"}) {
					t.Fatal("expected only the largest metric on the second row to be omitted")
				}
			}
		})
	}
}

func TestTrimSharedMetricMarker(t *testing.T) {
	r := rand.New(rand.NewSource(7))
	raw := make([]byte, 72)
	r.Read(raw)
	key := "validation/per_dataset/prediction_id_for_current_eval_shard_01"
	line := `{"` + key + `":"` + base64.StdEncoding.EncodeToString(raw) + `","debug":"` + strings.Repeat("A", 250) + `","loss":0.25}`
	for _, filename := range []string{"wandb-history.jsonl", "wandb-events.jsonl"} {
		t.Run(filename, func(t *testing.T) {
			j := batchJob{
				requestSnapshot: &requestSnapshot{run: &store.Run{ID: "r"}, project: &store.Project{}},
				filename:        filename, file: fileStreamFile{Content: []string{line}},
			}
			p, err := j.prepareRecords(kafka.Route{}, func(s string) { t.Error(s) })
			if err != nil {
				t.Fatal(err)
			}
			const budget = 352
			payload, err := p.fit(budget)
			if err != nil || payload == nil || base64.StdEncoding.EncodedLen(len(payload)) > budget || p.trimmedRecords != 1 || p.trimmedFields != 2 {
				t.Fatalf("records=%d fields=%d payload=%d err=%v", p.trimmedRecords, p.trimmedFields, len(payload), err)
			}
			envelope := map[string]any{"data": map[string]any{"schema_version": 1, "batch": eventBatch{Count: 1, Records: packedRecords{Encoding: "gzip+base64", Payload: payload}}}}
			value, err := json.Marshal(envelope)
			if err != nil {
				t.Fatal(err)
			}
			_, rows := decodeRecords(t, value)
			metrics := rows[0]["metrics"].(map[string]any)
			if !reflect.DeepEqual(rows[0]["truncated_fields"], []any{"debug", key}) || metrics["debug"] != "[Omit]" || metrics[key] != "[Omit]" || metrics["loss"] != 0.25 {
				t.Fatalf("unexpected omitted keys: %v", rows[0]["truncated_fields"])
			}
		})
	}
}

func TestTrimGroupedFieldsLargestFirst(t *testing.T) {
	for _, filename := range []string{"wandb-history.jsonl", "wandb-events.jsonl"} {
		t.Run(filename, func(t *testing.T) {
			random := rand.New(rand.NewSource(7))
			randomValue := func(n int) string {
				b := make([]byte, n)
				random.Read(b)
				return base64.StdEncoding.EncodeToString(b)
			}
			lines := make([]string, 520)
			prefix := "validation/per_dataset/prediction_id_for_current_eval_shard_0"
			for i := range lines {
				row := map[string]string{"short": randomValue(63)}
				for k := '0'; k <= '9'; k++ {
					row[prefix+string(k)] = randomValue(72)
				}
				raw, err := json.Marshal(row)
				if err != nil {
					t.Fatal(err)
				}
				lines[i] = string(raw)
			}
			j := batchJob{requestSnapshot: &requestSnapshot{run: &store.Run{ID: "r"}, project: &store.Project{}},
				filename: filename, file: fileStreamFile{Content: lines}}
			var value []byte
			var trimmed, records int
			j.onTrim = func(r, f int) { records, trimmed = r, f }
			err := j.emit(kafka.Route{}, func(m kafka.Message) { value = m.Value }, func(s string) { t.Error(s) })
			if err != nil || len(value) == 0 || len(value) > kafka.MaxMessageBytes || trimmed <= 8 {
				t.Fatalf("bytes=%d trimmed=%d error=%v", len(value), trimmed, err)
			}
			_, rows := decodeRecords(t, value)
			if len(rows) != len(lines) || records != (trimmed+9)/10 {
				t.Fatalf("rows=%d trimmed rows=%d fields=%d", len(rows), records, trimmed)
			}
			for i, row := range rows {
				metrics := row["metrics"].(map[string]any)
				if metrics["short"] == "[Omit]" {
					t.Fatal("omitted a smaller value before the larger group")
				}
				var want []any
				for k := '0'; k <= '9'; k++ {
					key := prefix + string(k)
					omitted := i*10+int(k-'0') < trimmed
					if (metrics[key] == "[Omit]") != omitted {
						t.Fatalf("wrong prefix at %d %s", i, key)
					}
					if omitted {
						want = append(want, key)
					}
				}
				fields, _ := row["truncated_fields"].([]any)
				if !reflect.DeepEqual(fields, want) {
					t.Fatalf("row %d labels=%v want=%v", i, fields, want)
				}
			}
		})
	}
}

func TestShortLogsAvoidTrimSlots(t *testing.T) {
	lines := make([]string, 2048)
	for i := range lines {
		lines[i] = "step 001: waiting for data loader"
	}
	j := batchJob{requestSnapshot: &requestSnapshot{run: &store.Run{}, project: &store.Project{}}, filename: "output.log", file: fileStreamFile{Content: lines}}
	p, err := j.prepareRecords(kafka.Route{}, nil)
	if err != nil || p.count != len(lines) || len(p.fields) != 0 || len(p.parts) > 32 {
		t.Fatalf("count=%d fields=%d parts=%d error=%v", p.count, len(p.fields), len(p.parts), err)
	}
}

func TestTrimGroupedConsoleOrder(t *testing.T) {
	r := rand.New(rand.NewSource(42))
	lines := []string{"[Omit]", "  "}
	for i := 0; i < 40; i++ {
		raw := make([]byte, (12<<10)+i*128)
		r.Read(raw)
		lines = append(lines, base64.StdEncoding.EncodeToString(raw))
	}
	job := batchJob{requestSnapshot: &requestSnapshot{run: &store.Run{ID: "r"}, project: &store.Project{}}, filename: "output.log", file: fileStreamFile{Offset: 10, Content: lines}}
	var payload []byte
	var trimmed int
	job.onTrim = func(n, f int) {
		if n != f {
			t.Errorf("records=%d fields=%d", n, f)
		}
		trimmed = f
	}
	err := job.emit(kafka.Route{}, func(m kafka.Message) { payload = m.Value }, func(reason string) { t.Error(reason) })
	if err != nil || len(payload) == 0 || len(payload) > kafka.MaxMessageBytes || trimmed <= 8 || trimmed >= 40 {
		t.Fatalf("bytes=%d trimmed=%d error=%v", len(payload), trimmed, err)
	}
	_, rows := decodeRecords(t, payload)
	if len(rows) != len(lines)-1 || rows[0]["line"] != "[Omit]" || rows[0]["truncated"] != nil {
		t.Fatal("blank row or literal changed")
	}
	for i, row := range rows[1:] {
		index := i + 2
		expected := lines[index]
		omit := index >= len(lines)-trimmed
		if omit {
			expected = "[Omit]"
		}
		if row["line"] != expected || (row["truncated"] == true) != omit || row["line_num"] != float64(index+10) || row["record_id"] != job.recordID("", "", index+10, lines[index]) {
			t.Fatalf("wrong log or identity at %d", index)
		}
	}
}

func TestCancelPreparedBatch(t *testing.T) {
	for filename := range eventTypes {
		stop := make(chan struct{})
		job := batchJob{requestSnapshot: &requestSnapshot{run: &store.Run{ID: "r"}, project: &store.Project{}}, filename: filename, file: fileStreamFile{Content: []string{`{"loss":1}`}}, stop: stop}
		p, err := job.prepareRecords(kafka.Route{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		close(stop)
		if _, err := p.fit(kafka.MaxMessageBytes); err != context.Canceled {
			t.Fatalf("%s: compression returned %v", filename, err)
		}
		if err := job.emit(kafka.Route{}, func(kafka.Message) { t.Error("published after cancellation") }, nil); err != context.Canceled {
			t.Fatalf("%s: emit returned %v", filename, err)
		}
	}
}

func TestNoFragmentsForUnprofitableMetricRows(t *testing.T) {
	const line = `{"x":"1234567890123456","y":"1234567890123456"}`
	for _, filename := range []string{"wandb-history.jsonl", "wandb-events.jsonl"} {
		t.Run(filename, func(t *testing.T) {
			lines := make([]string, 1000)
			for i := range lines {
				lines[i] = line
			}
			job := batchJob{requestSnapshot: &requestSnapshot{run: &store.Run{ID: "r"}, project: &store.Project{}}, filename: filename, file: fileStreamFile{Content: lines}}
			p, err := job.prepareRecords(kafka.Route{}, func(reason string) { t.Error(reason) })
			if err != nil || len(p.fields) != 0 || len(p.parts) > 32 {
				t.Fatalf("candidates=%d parts=%d err=%v", len(p.fields), len(p.parts), err)
			}
			var value []byte
			if err := job.emit(kafka.Route{}, func(m kafka.Message) { value = m.Value }, func(reason string) { t.Error(reason) }); err != nil {
				t.Fatal(err)
			}
			_, rows := decodeRecords(t, value)
			if len(rows) != len(lines) {
				t.Fatal("lost rows")
			}
			for i, row := range rows {
				metrics := row["metrics"].(map[string]any)
				if metrics["x"] != "1234567890123456" || metrics["y"] != "1234567890123456" || row["truncated"] != nil {
					t.Fatalf("changed metrics at %d", i)
				}
			}
		})
	}
}
