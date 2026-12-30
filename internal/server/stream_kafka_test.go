package server

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/sarna/worb/internal/auth"
	"github.com/sarna/worb/internal/filestream"
	"github.com/sarna/worb/internal/kafka"
	"github.com/sarna/worb/internal/store"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

type testKafkaNotifier func(context.Context, string) error

func (f testKafkaNotifier) Notify(ctx context.Context, msg string) error {
	return f(ctx, msg)
}

func TestKafkaAlertCooldown(t *testing.T) {
	var monitor kafkaMonitor
	now := time.Now()
	stats := kafkaTotals{Stats: kafka.Stats{Delivered: 9}}
	if monitor.needsAlert(now, stats, false) {
		t.Fatal("healthy deliveries triggered an alert")
	}
	stats.Unknown++
	if !monitor.needsAlert(now, stats, false) {
		t.Fatal("missing alert for unconfirmed delivery")
	}
	calls := 0
	notify := testKafkaNotifier(func(_ context.Context, msg string) error {
		calls++
		if msg != "original alert" || !monitor.nextAlert.IsZero() {
			t.Fatal("message changed or cooldown started before success")
		}
		if calls < 3 {
			return errors.New("offline")
		}
		return nil
	})
	monitor.notify(t.Context(), notify, "original alert", false, 0)
	if calls != 3 || monitor.nextAlert.Before(now.Add(10*time.Minute)) || monitor.nextAlert.After(time.Now().Add(10*time.Minute)) {
		t.Fatalf("calls=%d cooldown=%v", calls, monitor.nextAlert)
	}
	stats.Failed++
	if monitor.needsAlert(now.Add(time.Minute), stats, true) {
		t.Fatal("ignored cooldown")
	}
	now = monitor.nextAlert
	if !monitor.needsAlert(now, stats, false) || monitor.needsAlert(now, stats, false) || !monitor.needsAlert(now, stats, true) {
		t.Fatal("expected one deferred failure and a new backlog alert")
	}
	stats.Dropped++
	if !monitor.needsAlert(now.Add(10*time.Minute), stats, false) {
		t.Fatal("missing drop alert")
	}
}

func TestKafkaTrimAlert(t *testing.T) {
	var monitor kafkaMonitor
	now := time.Now()
	stats := kafkaTotals{truncatedRecords: 1, truncatedFields: 2}
	if !monitor.needsAlert(now, stats, false) || monitor.needsAlert(now.Add(time.Minute), stats, false) {
		t.Fatal("expected one alert for new truncations without a drop")
	}
	monitor.nextTrimAlert = now.Add(10 * time.Minute)
	stats.truncatedRecords++
	stats.truncatedFields++
	if monitor.needsAlert(now.Add(2*time.Minute), stats, false) {
		t.Fatal("truncation bypassed the alert cooldown")
	}
	if !monitor.needsAlert(monitor.nextTrimAlert, stats, false) || monitor.needsAlert(monitor.nextTrimAlert, stats, false) {
		t.Fatal("expected one deferred trim after cooldown")
	}
}

func TestKafkaAlertExhaustion(t *testing.T) {
	var monitor kafkaMonitor
	stats := kafkaTotals{Stats: kafka.Stats{Failed: 1}}
	now := time.Now()
	if !monitor.needsAlert(now, stats, true) {
		t.Fatal("missing initial alert")
	}
	calls := 0
	notify := testKafkaNotifier(func(context.Context, string) error {
		calls++
		return errors.New("offline")
	})
	monitor.notify(t.Context(), notify, "test", true, 0)
	if calls != 3 || !monitor.nextAlert.IsZero() || monitor.needsAlert(now.Add(time.Minute), stats, true) {
		t.Fatalf("unbounded retry or incorrect cooldown: calls=%d monitor=%+v", calls, monitor)
	}
	stats.Dropped++
	if !monitor.needsAlert(now.Add(2*time.Minute), stats, true) {
		t.Fatal("new drops were suppressed after a failed notification")
	}
	if monitor.needsAlert(now.Add(3*time.Minute), stats, false) || !monitor.needsAlert(now.Add(4*time.Minute), stats, true) {
		t.Fatal("a new backlog must trigger a fresh alert")
	}
}

func TestKafkaAlertCancelDuringBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var monitor kafkaMonitor
	calls := 0
	notify := testKafkaNotifier(func(context.Context, string) error {
		calls++
		cancel()
		return ctx.Err()
	})
	monitor.notify(ctx, notify, "test", false, time.Hour)
	if calls != 1 || !monitor.nextAlert.IsZero() {
		t.Fatalf("calls=%d cooldown=%v", calls, monitor.nextAlert)
	}
}

func TestClusterRequiredOnlyWithKafka(t *testing.T) {
	t.Setenv("USER_GRPC_ADDR", "")
	t.Setenv("WORB_ALLOW_LEGACY_AUTH", "true")
	t.Setenv("OBJECT_STORE", "")
	t.Setenv("ALERT_FEISHU", "off")
	t.Setenv("CLUSTER_REGION", "  ")
	t.Setenv("KAFKA_BROKERS", "127.0.0.1:9092")
	t.Setenv("WORB_KAFKA_TOPIC", "worb-events-test")
	for _, enabled := range []string{"false", "true"} {
		t.Setenv("WORB_KAFKA_ENABLED", enabled)
		s, err := New(Config{DataDir: t.TempDir(), DBEngine: "sqlite"})
		if s != nil {
			s.hook.Close()
			s.producer.Close()
			s.cloud.Stop()
			s.store.Close()
		}
		if enabled == "true" {
			if s != nil || err == nil || !strings.Contains(err.Error(), "CLUSTER_REGION") {
				t.Fatalf("Kafka enabled without cluster: server=%v err=%v", s != nil, err)
			}
		} else if err != nil || s == nil {
			t.Fatalf("Kafka disabled without cluster: %v", err)
		}
	}
}

func TestFileStreamKafka(t *testing.T) {
	t.Setenv("WORB_KAFKA_CONFIG_FIELDS", "")
	const topic = "worb_events_topic_pre_cn-east-1"
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, topic))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	t.Setenv("APP_ENV", "pre")
	t.Setenv("CLUSTER_REGION", "cn-east-1")
	t.Setenv("USER_GRPC_ADDR", "")
	t.Setenv("WORB_ALLOW_LEGACY_AUTH", "true")
	t.Setenv("OBJECT_STORE", "")
	t.Setenv("ALERT_FEISHU", "off")
	t.Setenv("WORB_KAFKA_ENABLED", "true")
	t.Setenv("KAFKA_BROKERS", cluster.ListenAddrs()[0])
	t.Setenv("WORB_KAFKA_TOPIC", "")
	if err := os.Unsetenv("WORB_KAFKA_TOPIC"); err != nil {
		t.Fatal(err)
	}
	s, err := New(Config{DataDir: t.TempDir(), DBEngine: "sqlite"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.store.Close()
	defer s.cloud.Stop()
	defer s.producer.Close()
	defer s.hook.Close()
	auth.SetLookup(fixedLookup{userID: "100001"})
	defer auth.SetLookup(nil)
	run, err := s.store.UpsertRun(store.UpsertRunParams{
		Entity: "100001", Project: "llm-training", Name: "abc123", DisplayName: "experiment",
		Config:  json.RawMessage(`{"save_steps":{"desc":null,"value":500},"eval_steps":100,"learning_rate":0.0001,"max_steps":1000,"_wandb":{"value":{}}}`),
		Summary: json.RawMessage(`{"loss":0.5}`), Tags: json.RawMessage(`["sft"]`),
	})
	if err != nil {
		t.Fatal(err)
	}
	body := `{"complete":true,"files":{
		"wandb-history.jsonl":{"offset":36,"content":["{\"_step\":35,\"step\":99,\"train/global_step\":1200,\"train/loss\":0.125}"," ","{\"step\":0,\"eval/loss\":0.108}"]},
		"output.log":{"offset":80,"content":["Saved eval outputs to /output/eval_step_500.jsonl\n"]},
		"wandb-events.jsonl":{"offset":24,"content":["{\"_runtime\":9,\"system.cpu\":0,\"system.gpu.0.gpu\":94.5}"]},
		"wandb-summary.json":{"content":["{\"loss\":0.3}"]},
		"other":{"content":["ignored"]}}}`
	req := httptest.NewRequest(http.MethodPost, "/files/ignored/llm-training/abc123/file_stream", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer good-key")
	req.Header.Set("X-Task-Id", "123")
	req.Header.Set("X-Cluster", "us-west-2")
	req.Header.Set("x-node-code", "sft")
	req.Header.Set("X-User-Id", "1000")
	req.Header.Set("X-Experiment-Id", "exp-001")
	req.Header.Set("X-Business-Id", "biz-001")
	req.Header.Set("X-Params", `json:{"epoch":2,"eval":true,"tags":["\u9a8c\u8bc1"]}`)
	req.Header.Set("X-Api-Key", "private")
	req.Header.Set("X-Forwarded-For", "192.0.2.10")
	rec := httptest.NewRecorder()
	s.router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("file_stream: status=%d body=%s", rec.Code, rec.Body)
	}
	s.hook.Close()
	s.producer.Close()
	if stats := s.producer.Stats(); stats != (kafka.Stats{Delivered: 3}) {
		t.Fatalf("unexpected delivery stats: %+v", stats)
	}

	reader, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	metadata := map[string]any{
		"task_id": "123", "node_code": "sft", "user_id": "1000", "experiment_id": "exp-001", "business_id": "biz-001",
		"params": map[string]any{"epoch": float64(2), "eval": true, "tags": []any{"验证"}},
	}
	events := map[string]bool{"worb_console_log": true, "worb_history_metrics": true, "worb_system_metrics": true}
	ids := map[string]bool{}
	for len(events) > 0 {
		fetch := reader.PollRecords(ctx, 3)
		if errs := fetch.Errors(); len(errs) > 0 {
			t.Fatal(errs)
		}
		for _, msg := range fetch.Records() {
			var e map[string]any
			if err := json.Unmarshal(msg.Value, &e); err != nil {
				t.Fatal(err)
			}
			id := e["message_id"].(string)
			if _, err := uuid.Parse(id); err != nil || ids[id] {
				t.Fatalf("bad message id %q", id)
			}
			ids[id] = true
			received, err := time.Parse(time.RFC3339Nano, e["received_at"].(string))
			if err != nil {
				t.Fatal(err)
			}
			timestamp, _ := e["timestamp"].(string)
			stamp, err := strconv.ParseInt(timestamp, 10, 64)
			if err != nil || stamp < received.Unix() || stamp > time.Now().Unix() {
				t.Fatalf("unexpected timestamp: %v", e["timestamp"])
			}
			if msg.Topic != topic || e["topic"] != msg.Topic || e["key"] != nil || e["biz_code"] != nil || len(e) != 10 {
				t.Fatalf("route mismatch: topic=%q key=%q", e["topic"], e["key"])
			}
			if string(msg.Key) != run.ID || e["source_app"] != "worb" || e["env"] != "pre" || e["cluster"] != "cn-east-1" || !reflect.DeepEqual(e["metadata"], metadata) {
				t.Fatalf("envelope: %s", msg.Value)
			}
			data := e["data"].(map[string]any)
			if data["user_uid"] != "100001" || data["auth_source"] != "bearer" || data["complete"] != true || data["schema_version"] != float64(1) || len(data) != 8 {
				t.Fatalf("identity: %v", data)
			}
			project := data["project"].(map[string]any)
			snapshot := data["run"].(map[string]any)
			if !reflect.DeepEqual(project, map[string]any{"project_id": run.ProjectID, "project_name": "llm-training"}) ||
				!reflect.DeepEqual(snapshot, map[string]any{"run_id": string(msg.Key), "run_name": "abc123"}) {
				t.Fatalf("snapshot: %v", data)
			}
			if !reflect.DeepEqual(data["config"], map[string]any{"save_steps": float64(500), "eval_steps": float64(100), "max_steps": float64(1000)}) {
				t.Fatalf("config: %v", data["config"])
			}
			batch := data["batch"].(map[string]any)
			kind := e["event_type"].(string)
			packed := batch["records"].(map[string]any)
			if packed["encoding"] != "gzip+base64" {
				t.Fatalf("encoding=%v", packed["encoding"])
			}
			compressed, err := base64.StdEncoding.DecodeString(packed["payload"].(string))
			if err != nil {
				t.Fatal(err)
			}
			reader, err := gzip.NewReader(bytes.NewReader(compressed))
			if err != nil {
				t.Fatal(err)
			}
			var rows []any
			err = json.NewDecoder(reader).Decode(&rows)
			reader.Close()
			if err != nil {
				t.Fatal(err)
			}
			if !events[kind] || len(batch) != 2 || batch["file_name"] != nil || batch["offset"] != nil || len(rows) == 0 || batch["record_count"] != float64(len(rows)) {
				t.Fatalf("batch: %v", batch)
			}
			delete(events, kind)
			row := rows[0].(map[string]any)
			if row["record_id"] == nil {
				t.Fatalf("first row: %v", row)
			}
			switch kind {
			case "worb_console_log":
				if row["line_num"] != float64(80) || row["line"] != "Saved eval outputs to /output/eval_step_500.jsonl\n" || row["metrics"] != nil {
					t.Fatalf("log: %v", row)
				}
			case "worb_history_metrics":
				if len(rows) != 2 || row["line_num"] != float64(36) || row["step"] != float64(1200) || row["step_source"] != "train/global_step" || row["wandb_step"] != float64(35) || !reflect.DeepEqual(row["metrics"], map[string]any{"train/loss": 0.125}) {
					t.Fatalf("history: %v", rows)
				}
				second := rows[1].(map[string]any)
				if v, ok := second["step"]; !ok || v != nil || second["step_source"] != "unknown" || second["wandb_step"] != float64(0) || second["line_num"] != float64(38) {
					t.Fatalf("missing step: %v", second)
				}
			case "worb_system_metrics":
				if row["line_num"] != float64(24) || !reflect.DeepEqual(row["metrics"], map[string]any{"system.cpu": float64(0), "system.gpu.0.gpu": 94.5}) {
					t.Fatalf("system: %v", row)
				}
			}
		}
	}
}

func TestKafkaDropAfterTrimAlert(t *testing.T) {
	var monitor kafkaMonitor
	stats := kafkaTotals{truncatedFields: 1}
	now := time.Now()
	ok := testKafkaNotifier(func(context.Context, string) error { return nil })
	if !monitor.needsAlert(now, stats, false) {
		t.Fatal("missing initial trim")
	}
	monitor.notify(t.Context(), ok, "trim", false, 0)
	stats.Dropped += 44
	if !monitor.needsAlert(now.Add(time.Minute), stats, false) {
		t.Fatal("loss hidden by trim cooldown")
	}
	monitor.notify(t.Context(), ok, "drop", false, 0)
	stats.Dropped++
	if monitor.needsAlert(now.Add(2*time.Minute), stats, false) {
		t.Fatal("loss ignored cooldown")
	}
	if !monitor.needsAlert(now.Add(11*time.Minute), stats, false) {
		t.Fatal("suppressed drop never delivered")
	}
	monitor.notify(t.Context(), ok, "drop", false, 0)
	if monitor.needsAlert(now.Add(22*time.Minute), stats, false) {
		t.Fatal("duplicate notification")
	}
}

type beforeBodyRead struct {
	io.Reader
	update func()
}

func (r *beforeBodyRead) Read(p []byte) (int, error) {
	if r.update != nil {
		r.update()
		r.update = nil
	}
	return r.Reader.Read(p)
}

func postConfigRequest(t *testing.T, s *Server, path string, body io.Reader) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, body)
	req.Header.Set("Authorization", "Bearer good-key")
	req.Header.Set("X-Task-Id", "4421")
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	s.router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), `"errors"`) {
		t.Fatalf("%s %d %s", path, rec.Code, rec.Body)
	}
}

func TestConfigWaitBeforeEnqueue(t *testing.T) {
	t.Setenv("WORB_KAFKA_CONFIG_FIELDS", "save_steps,custom")
	s := newWriteAuthServer(t)
	sent := make(chan kafka.Message, 3)
	s.hook = filestream.NewHook(kafka.Route{}, func(m kafka.Message) { sent <- m })
	defer s.hook.Close()
	s.setupRoutes()
	run, err := s.store.UpsertRun(store.UpsertRunParams{Entity: "1000000001", Project: "demo", Name: "train"})
	if err != nil {
		t.Fatal(err)
	}
	custom := strings.Repeat("x", 2048)
	body := &beforeBodyRead{Reader: strings.NewReader(`{"files":{"output.log":{"content":["start"]},"wandb-history.jsonl":{"content":["{}"]},"wandb-events.jsonl":{"content":["{}"]}}}`)}
	body.update = func() {
		payload, err := json.Marshal(map[string]any{
			"query":     `mutation Update($id:String!,$cfg:JSONString!){upsertBucket(id:$id,project:"demo",name:"train",config:$cfg){bucket{id}}}`,
			"variables": map[string]string{"id": run.ID, "cfg": `{"save_steps":{"value":500},"custom":"` + custom + `","ignored":1}`},
		})
		if err != nil {
			t.Fatal(err)
		}
		postConfigRequest(t, s, "/graphql", bytes.NewReader(payload))
	}
	postConfigRequest(t, s, "/files/ignored/demo/train/file_stream", body)
	for range 3 {
		select {
		case m := <-sent:
			var event struct {
				Data struct{ Config map[string]any }
			}
			if err := json.Unmarshal(m.Value, &event); err != nil {
				t.Fatal(err)
			}
			if m.Key != run.ID || !reflect.DeepEqual(event.Data.Config, map[string]any{"save_steps": float64(500), "custom": custom}) {
				t.Fatalf("stale config for %s", m.EventType)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("missed the update between GetRunByName and WAL admission")
		}
	}
}

func TestConfigWaitGraphQL(t *testing.T) {
	t.Setenv("WORB_KAFKA_CONFIG_FIELDS", "")
	s := newWriteAuthServer(t)
	sent := make(chan kafka.Message, 3)
	s.hook = filestream.NewHook(kafka.Route{}, func(m kafka.Message) { sent <- m })
	defer s.hook.Close()
	s.setupRoutes()
	run, err := s.store.UpsertRun(store.UpsertRunParams{Entity: "1000000001", Project: "demo", Name: "train", Config: json.RawMessage(`{"_wandb":{}}`)})
	if err != nil {
		t.Fatal(err)
	}
	postConfigRequest(t, s, "/files/ignored/demo/train/file_stream", strings.NewReader(`{"files":{"output.log":{"content":["start"]},"wandb-history.jsonl":{"content":["{}"]},"wandb-events.jsonl":{"content":["{}"]}}}`))
	if len(sent) > 0 {
		t.Fatal("published before config was saved")
	}
	body, err := json.Marshal(map[string]any{
		"query":     `mutation Update($id:String!,$cfg:JSONString!){upsertBucket(id:$id,project:"demo",name:"train",config:$cfg){bucket{id}}}`,
		"variables": map[string]string{"id": run.ID, "cfg": `{"save_steps":{"value":500},"eval_steps":null,"eval_strategy":"no","logging_steps":{"value":10},"max_steps":1000,"_wandb":{}}`},
	})
	if err != nil {
		t.Fatal(err)
	}
	postConfigRequest(t, s, "/graphql", bytes.NewReader(body))
	expected := map[string]bool{"worb_history_metrics": true, "worb_console_log": true, "worb_system_metrics": true}
	for len(expected) > 0 {
		select {
		case m := <-sent:
			var event struct {
				Metadata map[string]string
				Data     struct{ Config map[string]any }
			}
			if err := json.Unmarshal(m.Value, &event); err != nil {
				t.Fatal(err)
			}
			want := map[string]any{
				"eval_steps": nil, "eval_strategy": "no", "save_steps": float64(500),
				"logging_steps": float64(10), "max_steps": float64(1000),
			}
			if !expected[m.EventType] || m.Key != run.ID || event.Metadata["task_id"] != "4421" || !reflect.DeepEqual(event.Data.Config, want) {
				t.Fatalf("unexpected %s key=%s metadata=%v config=%v", m.EventType, m.Key, event.Metadata, event.Data.Config)
			}
			delete(expected, m.EventType)
		case <-time.After(2 * time.Second):
			t.Fatalf("no wakeup after upsert, pending %v", expected)
		}
	}
	if _, err := s.store.UpsertRun(store.UpsertRunParams{ID: run.ID, Config: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	postConfigRequest(t, s, "/files/ignored/demo/train/file_stream", strings.NewReader(`{"files":{"output.log":{"offset":1,"content":["after reset"]}}}`))
	select {
	case m := <-sent:
		var event struct {
			Data struct{ Config map[string]any }
		}
		if err := json.Unmarshal(m.Value, &event); err != nil {
			t.Fatal(err)
		}
		if m.Key != run.ID || m.EventType != "worb_console_log" || event.Data.Config == nil || len(event.Data.Config) != 0 {
			t.Fatalf("unexpected message after config reset: %s %s %v", m.Key, m.EventType, event.Data.Config)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("new upload waited again after config reset")
	}
}
