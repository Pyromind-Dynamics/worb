package filestream

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/json"
	"io"
	"math/rand"
	"reflect"
	"strings"
	"testing"

	"github.com/sarna/worb/internal/kafka"
	"github.com/sarna/worb/internal/store"
)

func decodeRecords(t *testing.T, payload []byte) (eventBatch, []map[string]any) {
	t.Helper()
	var e struct {
		Data struct {
			Version int `json:"schema_version"`
			Batch   eventBatch
		}
	}
	if err := json.Unmarshal(payload, &e); err != nil {
		t.Fatal(err)
	}
	batch := e.Data.Batch
	if e.Data.Version != 1 || batch.Records.Encoding != "gzip+base64" {
		t.Fatalf("version=%d encoding=%q", e.Data.Version, batch.Records.Encoding)
	}
	r, err := gzip.NewReader(bytes.NewReader(batch.Records.Payload))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	raw, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	var rows []map[string]any
	if err := json.Unmarshal(raw, &rows); err != nil {
		t.Fatal(err)
	}
	if len(rows) == 0 || batch.Count != len(rows) {
		t.Fatalf("record_count=%d rows=%d", batch.Count, len(rows))
	}
	return batch, rows
}

func TestOversizedEnvelopeDroppedOnce(t *testing.T) {
	run := &store.Run{ID: "run", Name: strings.Repeat("z", kafka.MaxMessageBytes)}
	job := batchJob{
		requestSnapshot: &requestSnapshot{project: &store.Project{ID: "project"}, run: run},
		filename:        "output.log", file: fileStreamFile{Content: []string{"first", "second", "third"}},
	}
	drops := 0
	err := job.emit(kafka.Route{}, func(kafka.Message) { t.Fatal("oversized envelope was sent") }, func(string) { drops++ })
	if err != nil || drops != 1 {
		t.Fatalf("expected one batch drop: dropped=%d err=%v", drops, err)
	}
}

func TestSingleEventPerFile(t *testing.T) {
	route := kafka.Route{Env: "pre2", Cluster: "cn-east-1", Topic: "worb_events_topic_pre2_cn-east-1"}
	snapshot := &requestSnapshot{
		project: &store.Project{ID: "project"}, run: &store.Run{ID: "run"},
		metadata: map[string]any{"task_id": "321", "node_code": "sft"},
	}
	for filename, kind := range eventTypes {
		t.Run(filename, func(t *testing.T) {
			row := `{"label":"` + strings.Repeat("字", 90000) + `"}`
			big := `{"label":"` + strings.Repeat("x", kafka.MaxMessageBytes) + `"}`
			job := batchJob{requestSnapshot: snapshot, filename: filename, file: fileStreamFile{
				Offset: 97, Content: []string{" ", row, "", row, big, "", `{"value":0}`},
			}}
			var messages []kafka.Message
			drops := 0
			err := job.emit(route, func(m kafka.Message) { messages = append(messages, m) }, func(string) { drops++ })
			if err != nil || drops != 0 || len(messages) != 1 {
				t.Fatalf("messages=%d dropped=%d err=%v", len(messages), drops, err)
			}
			m := messages[0]
			var e struct {
				ID       string `json:"message_id"`
				Metadata map[string]any
			}
			if err := json.Unmarshal(m.Value, &e); err != nil {
				t.Fatal(err)
			}
			if len(m.Value) > kafka.MaxMessageBytes || m.ID == "" || e.ID != m.ID || m.Key != "run" || m.EventType != kind || e.Metadata["task_id"] != "321" {
				t.Fatalf("invalid envelope id=%q bytes=%d", m.ID, len(m.Value))
			}
			batch, rows := decodeRecords(t, m.Value)
			if batch.Count != 4 || rows[0]["line_num"] != float64(98) {
				t.Fatalf("count=%d first=%v", batch.Count, rows[0]["line_num"])
			}
			for i, line := range []int{98, 100, 101, 103} {
				rec := rows[i]
				original := job.file.Content[line-job.file.Offset]
				want := job.recordID(route.Env, route.Cluster, line, original)
				if rec["record_id"] != want || rec["line_num"] != float64(line) || rec["truncated"] != nil {
					t.Fatalf("record at %d lost identity or was unnecessarily trimmed", line)
				}
				if filename == "output.log" && rec["line"] != original {
					t.Fatalf("changed line %d", line)
				}
			}
		})
	}
}

func TestTrimOnlyLargeValues(t *testing.T) {
	b := make([]byte, 480<<10)
	rand.New(rand.NewSource(1)).Read(b)
	big := base64.StdEncoding.EncodeToString(b[:300<<10])
	medium := base64.StdEncoding.EncodeToString(b[300<<10:])
	for filename := range eventTypes {
		t.Run(filename, func(t *testing.T) {
			first, second, third := big, medium, "eval saved"
			gap, wantInvalid := "", 0
			if filename != "output.log" {
				first = `{"large":"` + big + `","loss":0.25,"keep":"` + medium + `","_step":4,"train/global_step":500}`
				gap, wantInvalid = "null", 1
				second, third = `{"loss":0.2}`, `{"loss":0.1}`
			}
			run := &store.Run{ID: "r", Summary: json.RawMessage(`{"loss":0.25}`)}
			job := batchJob{
				requestSnapshot: &requestSnapshot{project: &store.Project{}, run: run},
				filename:        filename, file: fileStreamFile{Offset: 99, Content: []string{first, gap, second, third}},
			}
			var messages []kafka.Message
			invalid := 0
			err := job.emit(kafka.Route{}, func(m kafka.Message) { messages = append(messages, m) }, func(reason string) {
				if reason != invalidMetricReason {
					t.Errorf("unexpected drop: %s", reason)
				}
				invalid++
			})
			if err != nil || invalid != wantInvalid || len(messages) != 1 || len(messages[0].Value) > kafka.MaxMessageBytes {
				t.Fatalf("messages=%d invalid=%d err=%v", len(messages), invalid, err)
			}
			if bytes.Contains(messages[0].Value, []byte(`"summary"`)) {
				t.Fatal("v1 must omit the run summary")
			}
			_, rows := decodeRecords(t, messages[0].Value)
			if len(rows) != 3 || rows[0]["truncated"] != true || rows[1]["truncated"] != nil || rows[2]["truncated"] != nil {
				t.Fatal("expected only the first record to be trimmed")
			}
			if rows[1]["line_num"] != float64(101) || rows[0]["record_id"] != job.recordID("", "", 99, first) || job.file.Content[0] != first {
				t.Fatal("unexpected trim marker or changed record identity")
			}
			if filename == "output.log" {
				if !reflect.DeepEqual(rows[0]["truncated_fields"], []any{"line"}) || rows[0]["line"] != "[Omit]" || rows[1]["line"] != second || rows[2]["line"] != third {
					t.Fatal("wrong log line omitted")
				}
			} else {
				metrics := rows[0]["metrics"].(map[string]any)
				if metrics["large"] != "[Omit]" || metrics["keep"] != medium || metrics["loss"] != 0.25 || rows[1]["metrics"].(map[string]any)["loss"] != 0.2 {
					t.Fatal("wrong metric omitted")
				}
				if filename == "wandb-history.jsonl" && (rows[0]["step"] != float64(500) || rows[0]["wandb_step"] != float64(4)) {
					t.Fatal("training step lost")
				}
			}
		})
	}
}

func TestKafkaValueByteLimit(t *testing.T) {
	job := batchJob{
		requestSnapshot: &requestSnapshot{run: &store.Run{ID: "r"}, project: &store.Project{}},
		filename:        "output.log", file: fileStreamFile{Content: []string{"x"}},
	}
	emit := func() (int, int) {
		t.Helper()
		size, drops := 0, 0
		if err := job.emit(kafka.Route{Topic: "events"}, func(m kafka.Message) { size = len(m.Value) }, func(string) { drops++ }); err != nil {
			t.Fatal(err)
		}
		return size, drops
	}
	n, _ := emit()
	job.run.Name = strings.Repeat("x", kafka.MaxMessageBytes-n)
	if size, drops := emit(); size != kafka.MaxMessageBytes || drops != 0 {
		t.Fatalf("exact limit: size=%d drops=%d", size, drops)
	}
	job.run.Name += "x"
	if size, drops := emit(); size != 0 || drops != 1 {
		t.Fatalf("over limit: size=%d drops=%d", size, drops)
	}
}

func TestLargeSummaryDoesNotMultiplyMessages(t *testing.T) {
	raw := json.RawMessage(`{"label":"` + strings.Repeat("a", 510<<10) + `"}`)
	lines := make([]string, 100)
	for i := range lines {
		lines[i] = strings.Repeat("a", 800)
	}
	job := batchJob{
		requestSnapshot: &requestSnapshot{project: &store.Project{ID: "p"}, run: &store.Run{ID: "abc", Summary: raw}},
		filename:        "output.log", file: fileStreamFile{Content: lines},
	}
	var result struct {
		Data struct {
			Run   struct{ Summary json.RawMessage }
			Batch eventBatch
		}
	}
	messages := 0
	err := job.emit(kafka.Route{}, func(m kafka.Message) {
		messages++
		_, rows := decodeRecords(t, m.Value)
		if len(rows) != len(lines) {
			t.Fatalf("got %d rows, want %d", len(rows), len(lines))
		}
		if err := json.Unmarshal(m.Value, &result); err != nil {
			t.Fatal(err)
		}
	}, func(reason string) { t.Errorf("unexpected drop: %s", reason) })
	if err != nil || messages != 1 || result.Data.Run.Summary != nil || result.Data.Batch.Count != len(lines) {
		t.Fatalf("messages=%d summary=%d records=%d err=%v", messages, len(result.Data.Run.Summary), result.Data.Batch.Count, err)
	}
}

func TestV1Contract(t *testing.T) {
	t.Setenv("WORB_KAFKA_CONFIG_FIELDS", "")
	run := &store.Run{ID: "r", Name: "train", State: "running", DisplayName: "old",
		Config:  json.RawMessage(`{"save_strategy":{"desc":null,"value":"steps"},"eval_strategy":"epoch","save_steps":500,"eval_steps":{"value":100},"ignored":"private","_wandb":{}}`),
		Summary: json.RawMessage(`{"secret":"private"}`)}
	snapshot := &requestSnapshot{
		project: &store.Project{ID: "p", Name: "demo", Entity: "u"}, run: run,
		userUID: "user", metadata: map[string]any{"user_id": "other"},
	}
	file := fileStreamFile{Offset: 23, Content: []string{" ", `{"n":42}`}}
	route := kafka.Route{Env: "pre", Cluster: "east", Topic: "t"}
	for filename, kind := range eventTypes {
		var msgs []kafka.Message
		h := NewHook(route, func(m kafka.Message) { msgs = append(msgs, m) })
		h.enqueue(snapshot, filename, file)
		h.Close()
		if h.Dropped() != 0 {
			t.Fatalf("unexpected drops for %s: %d", filename, h.Dropped())
		}
		if len(msgs) != 1 || msgs[0].Key != "r" || msgs[0].EventType != kind {
			t.Fatal("wrong routing")
		}
		var msg map[string]any
		if err := json.Unmarshal(msgs[0].Value, &msg); err != nil {
			t.Fatal(err)
		}
		data := msg["data"].(map[string]any)
		batch := data["batch"].(map[string]any)
		if len(msg) != 10 || msg["key"] != nil || msg["biz_code"] != nil || len(data) != 8 || data["schema_version"] != float64(1) || len(batch) != 2 || batch["record_count"] != float64(1) {
			t.Errorf("unexpected v1 keys or counts for %s", filename)
			continue
		}
		if !reflect.DeepEqual(data["run"], map[string]any{"run_id": "r", "run_name": "train"}) || !reflect.DeepEqual(data["project"], map[string]any{"project_id": "p", "project_name": "demo"}) || !reflect.DeepEqual(data["config"], map[string]any{"save_strategy": "steps", "eval_strategy": "epoch", "save_steps": float64(500), "eval_steps": float64(100)}) {
			t.Errorf("unexpected project, run or config for %s", filename)
		}
		_, rs := decodeRecords(t, msgs[0].Value)
		j := batchJob{requestSnapshot: snapshot, filename: filename}
		if rs[0]["line_num"] != float64(24) || rs[0]["truncated_fields"] != nil || rs[0]["record_id"] != j.recordID(route.Env, route.Cluster, 24, file.Content[1]) {
			t.Error("unexpected record identity")
		}
	}
}

func TestTrimMarkerCollision(t *testing.T) {
	b := make([]byte, 450<<10)
	rand.New(rand.NewSource(21)).Read(b)
	big := base64.StdEncoding.EncodeToString(b)
	line := `{"_step":7,"train/global_step":500,"eval/code":"[Omit]","eval/predictions":"` + big + `","eval/loss":0.5}`
	job := batchJob{requestSnapshot: &requestSnapshot{project: &store.Project{ID: "p"}, run: &store.Run{ID: "r"}}, filename: "wandb-history.jsonl", file: fileStreamFile{Content: []string{line}}}
	var value []byte
	if err := job.emit(kafka.Route{}, func(m kafka.Message) { value = m.Value }, func(s string) { t.Error(s) }); err != nil {
		t.Fatal(err)
	}
	_, rows := decodeRecords(t, value)
	row := rows[0]
	fields := row["truncated_fields"]
	metrics := row["metrics"].(map[string]any)
	if !reflect.DeepEqual(fields, []any{"eval/predictions"}) || row["truncated"] != true || metrics["eval/code"] != "[Omit]" || metrics["eval/predictions"] != "[Omit]" || metrics["eval/loss"] != 0.5 || row["step"] != float64(500) {
		t.Fatalf("ambiguous omitted fields: %v", fields)
	}
}

func TestNearLimitRepeatedLogs(t *testing.T) {
	raw := make([]byte, 1500)
	rand.New(rand.NewSource(21)).Read(raw)
	for _, tc := range []struct {
		n   int
		msg string
	}{{10127, "INFO: waiting for data loader"}, {10155, "INFO: checkpoint save in progress"}} {
		lines := make([]string, tc.n)
		lines[0] = base64.StdEncoding.EncodeToString(raw)
		for i := 1; i < len(lines); i++ {
			lines[i] = tc.msg
		}
		s := &requestSnapshot{run: &store.Run{ID: "r"}, project: &store.Project{ID: "p"}, userUID: "u", authSource: "bearer", metadata: map[string]any{}}
		var sent []kafka.Message
		h := NewHook(kafka.Route{Env: "pre", Cluster: "cn-east-1", Topic: "worb_events_topic_pre_cn-east-1"}, func(m kafka.Message) { sent = append(sent, m) })
		h.enqueue(s, "output.log", fileStreamFile{Content: lines})
		h.Close()
		if len(sent) != 1 || h.Dropped() != 0 || len(sent[0].Value) > kafka.MaxMessageBytes {
			t.Errorf("%d lines: sent %d dropped %d", tc.n, len(sent), h.Dropped())
			continue
		}
		_, rows := decodeRecords(t, sent[0].Value)
		if len(rows) != tc.n {
			t.Error("incomplete batch")
			continue
		}
		for i := 1; i < tc.n; i++ {
			if rows[i]["line"] != lines[i] || rows[i]["truncated"] != nil {
				t.Errorf("%d lines: redundant omission at index %d", tc.n, i)
				break
			}
		}
	}
}

func TestTrimMultipleMetricsInOrder(t *testing.T) {
	random := rand.New(rand.NewSource(25))
	raw := make([]byte, 64<<10)
	input := map[string]any{"train/global_step": 21, "_step": 4, "eval/code": "[Omit]", "loss": 0.5}
	var keys []string
	for suffix := 'a'; suffix <= 'l'; suffix++ {
		key := "eval/\"验证\n" + string(suffix)
		keys = append(keys, key)
		random.Read(raw)
		input[key] = base64.StdEncoding.EncodeToString(raw)
	}
	original, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	job := batchJob{
		requestSnapshot: &requestSnapshot{project: &store.Project{}, run: &store.Run{ID: "r"}},
		filename:        "wandb-history.jsonl", file: fileStreamFile{Offset: 20, Content: []string{string(original), "null", `{"loss":0.4}`}},
	}
	var messages []kafka.Message
	var drops []string
	err = job.emit(kafka.Route{}, func(m kafka.Message) { messages = append(messages, m) }, func(s string) { drops = append(drops, s) })
	if err != nil || !reflect.DeepEqual(drops, []string{invalidMetricReason}) || len(messages) != 1 || len(messages[0].Value) > kafka.MaxMessageBytes {
		t.Fatalf("err=%v drops=%v messages=%d", err, drops, len(messages))
	}
	_, rows := decodeRecords(t, messages[0].Value)
	if len(rows) != 2 || rows[1]["line_num"] != float64(22) || rows[1]["truncated_fields"] != nil {
		t.Fatal("lost the second row or renumbered the input")
	}
	row := rows[0]
	if row["record_id"] != job.recordID("", "", 20, string(original)) || row["step"] != float64(21) || row["wandb_step"] != float64(4) || row["truncated"] != true {
		t.Fatal("lost row identity, steps or truncation flag")
	}
	fields := row["truncated_fields"].([]any)
	if len(fields) != 7 {
		t.Fatalf("expected 7 omitted values, got %v", fields)
	}
	metrics := row["metrics"].(map[string]any)
	if metrics["loss"] != 0.5 || metrics["eval/code"] != "[Omit]" {
		t.Fatal("changed an unrelated metric")
	}
	for i, key := range keys {
		if i < len(fields) {
			if fields[i] != key || metrics[key] != "[Omit]" {
				t.Fatalf("wrong omitted field at %d", i)
			}
		} else if metrics[key] != input[key] {
			t.Fatalf("changed untouched metric at %d", i)
		}
	}
}

func TestIrreducibleBatchDroppedOnce(t *testing.T) {
	lines := make([]string, 12)
	for i := range lines {
		lines[i] = strings.Repeat("abc", 1000)
	}
	job := batchJob{
		requestSnapshot: &requestSnapshot{project: &store.Project{}, run: &store.Run{ID: "r", Name: strings.Repeat("a", kafka.MaxMessageBytes-800)}},
		filename:        "output.log", file: fileStreamFile{Content: lines},
	}
	var drops int
	err := job.emit(kafka.Route{}, func(kafka.Message) { t.Fatal("sent an oversized or partial batch") }, func(string) { drops++ })
	if err != nil || drops != 1 {
		t.Fatalf("drops=%d err=%v", drops, err)
	}
}

func TestTrimBeforeRemovingRepeatedLines(t *testing.T) {
	t.Run("smaller", func(t *testing.T) {
		checkRepeatedLines(t, 10100, 2048, "INFO: waiting for data loader to finish; INFO: checkpoint save in progress")
	})
	t.Run("same size", func(t *testing.T) {
		checkRepeatedLines(t, 8970, 768, strings.Repeat("0", 1024))
	})
}

func checkRepeatedLines(t *testing.T, count, noise int, repeated string) {
	t.Helper()
	lines := make([]string, count)
	random := rand.New(rand.NewSource(21))
	raw := make([]byte, noise)
	for i := range lines {
		if i < 6 {
			random.Read(raw)
			lines[i] = base64.StdEncoding.EncodeToString(raw)
		} else {
			lines[i] = repeated
		}
	}
	job := batchJob{
		requestSnapshot: &requestSnapshot{project: &store.Project{ID: "p"}, run: &store.Run{ID: "r"}, userUID: "u", authSource: "bearer"},
		filename:        "output.log", file: fileStreamFile{Content: lines},
	}
	var value []byte
	err := job.emit(kafka.Route{Env: "pre", Cluster: "cn-east-1", Topic: "worb_events_topic_pre_cn-east-1"}, func(m kafka.Message) { value = m.Value }, func(reason string) { t.Error(reason) })
	if err != nil || len(value) == 0 || len(value) > kafka.MaxMessageBytes {
		t.Fatalf("bytes=%d err=%v", len(value), err)
	}
	_, rows := decodeRecords(t, value)
	if len(rows) != len(lines) {
		t.Fatal("lost rows")
	}
	for i, row := range rows {
		if i < 6 && row["line"] != "[Omit]" || i >= 6 && row["line"] != lines[i] {
			t.Fatalf("wrong trim at line %d", i)
		}
	}
}
