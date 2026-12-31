package filestream

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/sarna/worb/internal/auth"
	"github.com/sarna/worb/internal/kafka"
	"github.com/sarna/worb/internal/store"
)

func TestHookEncodingFailureLogs(t *testing.T) {
	var logs bytes.Buffer
	defer log.SetOutput(log.Writer())
	log.SetOutput(&logs)
	h := newHook(kafka.Route{Topic: "events"}, func(kafka.Message) { t.Error("invalid payload sent") }, 0)
	h.drop("buffer full")
	snapshot := &requestSnapshot{
		run: &store.Run{ID: "run-1"}, project: &store.Project{},
		metadata: map[string]any{"field": json.RawMessage("private-value")},
	}
	for range 100 {
		h.enqueue(snapshot, "output.log", fileStreamFile{Content: []string{"private-line"}})
	}
	h.Close()
	out := logs.String()
	if h.Dropped() != 101 || strings.Count(out, "encoding failed") != 2 || strings.Contains(out, "private") {
		t.Fatalf("dropped=%d logs=%s", h.Dropped(), out)
	}
	for _, field := range []string{`run_id="run-1"`, `file="output.log"`, "error_type=*json.MarshalerError", "encoding_failures=100"} {
		if !strings.Contains(out, field) {
			t.Errorf("missing %q: %s", field, out)
		}
	}
}

func TestHookWrappedCancellation(t *testing.T) {
	h := &Hook{}
	h.dropEmitError(batchJob{}, fmt.Errorf("stopped: %w", context.Canceled))
	if h.Dropped() != 1 || h.encodeFailures.Load() != 0 {
		t.Fatal("wrapped cancellation counted as an encoding failure")
	}
}

func TestRequestMetadata(t *testing.T) {
	headers := http.Header{
		"x-task-id": {"123"}, "X-User-Id": {"42"}, "X-Node-Code": {"json:raw"},
		"X-User-Metadata": {`json:{"task_id":"biz","score":3}`},
		"X-Task_Id":       {"injected"}, "X-Not--Valid": {"ignored"},
		"X-Repeat": {"one", "two"}, "X-CASE": {"A"}, "x-case": {"B"},
		"X-Experiment-Id": {"1234"}, "X-Enabled": {"json:false"}, "X-Values": {"json:[null,1]"},
		"X-Label": {`json:"json:5"`}, "X-Empty": {`json:""`}, "X-Broken": {"json:[}"},
		"X-Null": {"json:null"}, "X-Too-Large": {strings.Repeat("a", 8192)},
		"X-Forwarded-For": {"test"}, "X-Request-ID": {"req"}, "X-Real-IP": {"test"},
		"X-Wandb-Client": {"test"}, "X-Api-Key": {"secret"}, "X-Auth-Token": {"secret"},
		"X-Client-Secret": {"secret"}, "X-Test": {"Bearer secret"}, "Authorization": {"secret"},
		"X-Author": {"team"}, "X-Cloud-Region": {"east"}, "X-Token-Count": {"json:512"},
		"X-Cloud-Trace-Context": {"trace"}, "X-Authorization": {"secret"}, "X-Access-Token": {"secret"},
	}
	data, err := json.Marshal(requestMetadata(headers))
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"task_id": "123", "user_id": "42", "node_code": "json:raw", "experiment_id": "1234",
		"user_metadata": map[string]any{"task_id": "biz", "score": float64(3)},
		"enabled":       false, "values": []any{nil, float64(1)}, "label": "json:5", "empty": "", "null": nil,
		"author": "team", "cloud_region": "east", "token_count": float64(512)}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("metadata: %s", data)
	}
}

func TestPlatformHeaderLimit(t *testing.T) {
	for _, key := range []string{"task_id", "node_code", "user_id"} {
		name := "X-" + strings.ReplaceAll(key, "_", "-")
		for _, size := range []int{1024, 1025} {
			value := strings.Repeat("a", size)
			got := requestMetadata(http.Header{name: {value}, "X-Experiment": {"exp"}})
			v, ok := got[key]
			if ok != (size == 1024) || ok && v != value || got["experiment"] != "exp" {
				t.Errorf("key=%s size=%d present=%t", key, size, ok)
			}
		}
	}
}

func TestHookSnapshotBudget(t *testing.T) {
	for _, field := range []string{"metadata", "run", "project"} {
		t.Run(field, func(t *testing.T) {
			h := &Hook{usage: make(map[string]runUsage), queue: make([]batchJob, 0, 1), bytes: hookBufferBytes - 4096}
			s := &requestSnapshot{run: &store.Run{}, project: &store.Project{}}
			value := strings.Repeat("a", 4096)
			switch field {
			case "metadata":
				s.metadata = requestMetadata(http.Header{"X-Experiment": {value[:2048]}, "X-Params": {`json:"` + value[2048:] + `"`}})
			case "run":
				s.run.Name = value
			case "project":
				s.project.Name = value
			}
			h.enqueue(s, "output.log", fileStreamFile{Content: []string{"ok"}})
			if h.Dropped() != 1 || len(h.queue) != 0 || h.bytes != hookBufferBytes-4096 {
				t.Fatalf("queue=%d bytes=%d drops=%d", len(h.queue), h.bytes, h.Dropped())
			}
		})
	}
}

func TestOversizedSummaryBeforeEnqueue(t *testing.T) {
	h := &Hook{usage: make(map[string]runUsage), queue: make([]batchJob, 0, 1), bytes: hookBufferBytes - 4096}
	h.ready = sync.NewCond(&h.mu)
	raw := json.RawMessage(`{"key":"` + strings.Repeat("x", 64<<10) + `"}`)
	s := &requestSnapshot{run: &store.Run{Summary: raw}, project: &store.Project{}}
	h.enqueue(s, "output.log", fileStreamFile{Content: []string{"ok"}})
	if h.Dropped() != 0 || len(h.queue) != 1 {
		t.Fatalf("queue=%d drops=%d", len(h.queue), h.Dropped())
	}
	job := h.queue[0]
	if job.run.Summary != nil || !reflect.DeepEqual(s.run.Summary, raw) {
		t.Fatal("oversized summary retained or original run changed")
	}
}

func streamRouter(t *testing.T, hook *Hook) http.Handler {
	t.Helper()
	db := openTestDB(t)
	if _, err := db.UpsertRun(store.UpsertRunParams{Entity: "local", Project: "demo", Name: "run", Config: json.RawMessage(`{"save_steps":500}`)}); err != nil {
		t.Fatal(err)
	}
	r := chi.NewRouter()
	r.Use(auth.Middleware)
	r.Post("/files/{entity}/{project}/{run}/file_stream", (&Handler{Store: db, Hook: hook}).ServeHTTP)
	return r
}

func postStream(router http.Handler, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest("POST", "/files/not-authoritative/demo/run/file_stream", strings.NewReader(body))
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return rec
}

func newTestHook(t *testing.T, cluster string, publish func(string, []byte)) *Hook {
	t.Helper()
	t.Setenv("CLUSTER_REGION", cluster)
	route, err := kafka.RouteFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	return NewHook(route, func(m kafka.Message) { publish(m.Key, m.Value) })
}

func TestInvalidSummaryDoesNotBlockEvents(t *testing.T) {
	var messages [][]byte
	h := newTestHook(t, "cn-east-1", func(_ string, b []byte) { messages = append(messages, b) })
	defer h.Close()
	router := streamRouter(t, h)
	for _, body := range []string{
		`{"files":{"wandb-summary.json":{"content":["{\"loss\":NaN}"]}}}`,
		`{"files":{"output.log":{"content":["saved"]},"wandb-events.jsonl":{"content":["{\"system.cpu\":4}"]},"wandb-history.jsonl":{"content":["{\"loss\":1}"]}}}`,
	} {
		if rec := postStream(router, body); rec.Code != http.StatusOK {
			t.Fatalf("HTTP status=%d", rec.Code)
		}
	}
	h.Close()
	if len(messages) != 3 || h.Dropped() != 0 {
		t.Fatalf("messages=%d dropped=%d", len(messages), h.Dropped())
	}
	for _, value := range messages {
		var e struct {
			Data struct {
				Run struct{ Summary json.RawMessage }
			}
		}
		if err := json.Unmarshal(value, &e); err != nil || e.Data.Run.Summary != nil {
			t.Fatalf("summary=%s err=%v", e.Data.Run.Summary, err)
		}
	}
}

func TestInvalidMetricDrops(t *testing.T) {
	var messages [][]byte
	h := newTestHook(t, "cn-east-1", func(_ string, b []byte) { messages = append(messages, b) })
	defer h.Close()
	rec := postStream(streamRouter(t, h), `{"files":{
		"wandb-history.jsonl":{"offset":8,"content":["null"," ","[]","{\"loss\":0.5}"]},
		"wandb-events.jsonl":{"content":["false","null"]}}}`)
	h.Close()
	if rec.Code != http.StatusOK || h.Dropped() != 4 || h.InvalidMetrics() != 4 || len(messages) != 1 {
		t.Fatalf("status=%d dropped=%d invalid=%d messages=%d", rec.Code, h.Dropped(), h.InvalidMetrics(), len(messages))
	}
	batch, rows := decodeRecords(t, messages[0])
	if batch.Count != 1 || rows[0]["line_num"] != float64(11) {
		t.Fatalf("unexpected metric: %v", rows)
	}
}

func TestNoPublishOnFailedOrEmptyBatch(t *testing.T) {
	count := 0
	h := newTestHook(t, "cn-east-1", func(string, []byte) { count++ })
	defer h.Close()
	router := streamRouter(t, h)
	for _, file := range []string{"wandb-history.jsonl", "wandb-events.jsonl"} {
		rec := postStream(router, `{"files":{"`+file+`":{"content":["{not-json"]}}}`)
		if rec.Code != 503 || rec.Header().Get("Retry-After") != "5" {
			t.Fatalf("WAL failure: %d", rec.Code)
		}
	}
	for _, body := range []string{
		`{"files":{"output.log":{"content":["","   "]},"wandb-history.jsonl":{"content":[" "]},"wandb-events.jsonl":{"content":[]}}}`,
		`{"files":{"wandb-summary.json":{"content":["{}"]},"other":{"content":["abc"]}}}`,
		`{"complete":true}`,
	} {
		if rec := postStream(router, body); rec.Code != 200 {
			t.Fatalf("empty batch: %d", rec.Code)
		}
	}
	h.Close()
	if count != 0 {
		t.Fatalf("published %d unexpected batches", count)
	}
}

func TestRetryAcrossBatchBoundaries(t *testing.T) {
	t.Setenv("APP_ENV", "")
	var payloads [][]byte
	h := newTestHook(t, "cn-east-1", func(_ string, b []byte) { payloads = append(payloads, b) })
	defer h.Close()
	router := streamRouter(t, h)
	for _, body := range []string{
		`{"files":{"wandb-history.jsonl":{"offset":9,"content":["{\"loss\":1}","{\"loss\":0.5}"]}}}`,
		`{"files":{"wandb-history.jsonl":{"offset":10,"content":["{\"loss\":0.5}"]}}}`,
		`{"files":{"wandb-history.jsonl":{"offset":10,"content":["{\"loss\":0.4}"]}}}`,
	} {
		if rec := postStream(router, body); rec.Code != 200 {
			t.Fatalf("retry: %d", rec.Code)
		}
	}
	h.Close()
	if len(payloads) != 3 {
		t.Fatalf("got %d events", len(payloads))
	}
	var ids []string
	messages := map[string]bool{}
	for _, b := range payloads {
		var e map[string]any
		if err := json.Unmarshal(b, &e); err != nil {
			t.Fatal(err)
		}
		d := e["data"].(map[string]any)
		if e["env"] != "local" || d["user_uid"] != "local" || d["auth_source"] != "legacy" || len(e["metadata"].(map[string]any)) != 0 {
			t.Fatalf("anonymous: %s", b)
		}
		messages[e["message_id"].(string)] = true
		_, rows := decodeRecords(t, b)
		last := rows[len(rows)-1]
		if last["wandb_step"] != float64(10) {
			t.Fatal(last)
		}
		ids = append(ids, last["record_id"].(string))
	}
	if len(messages) != 3 || ids[0] == "" || ids[0] != ids[1] || ids[1] == ids[2] {
		t.Fatalf("ids=%v messages=%v", ids, messages)
	}
}

func TestRecordIDScopedByCluster(t *testing.T) {
	t.Setenv("APP_ENV", "pre")
	snapshot := &requestSnapshot{run: &store.Run{ID: "run"}, project: &store.Project{ID: "project"}}
	collect := func(cluster string) map[string]string {
		t.Helper()
		var payloads [][]byte
		h := newTestHook(t, cluster, func(_ string, b []byte) { payloads = append(payloads, b) })
		for filename := range eventTypes {
			h.enqueue(snapshot, filename, fileStreamFile{Offset: 5, Content: []string{`{"value":1}`}})
		}
		h.Close()
		ids := map[string]string{}
		for _, payload := range payloads {
			_, rows := decodeRecords(t, payload)
			var envelope struct {
				EventType string `json:"event_type"`
			}
			if err := json.Unmarshal(payload, &envelope); err != nil {
				t.Fatal(err)
			}
			ids[envelope.EventType] = rows[0]["record_id"].(string)
		}
		return ids
	}
	first, retry, other := collect("cn-east-1"), collect("cn-east-1"), collect("us-west-2")
	for _, kind := range eventTypes {
		if first[kind] == "" || first[kind] != retry[kind] || other[kind] == "" || first[kind] == other[kind] {
			t.Errorf("%s: first=%q retry=%q other=%q", kind, first[kind], retry[kind], other[kind])
		}
	}
}

func TestFullHookDoesNotBlockUploads(t *testing.T) {
	blocked := make(chan struct{})
	started := make(chan string, 1)
	h := newTestHook(t, "cn-east-1", func(id string, _ []byte) {
		select {
		case started <- id:
		default:
		}
		<-blocked
	})
	defer h.Close()
	defer close(blocked)
	router := streamRouter(t, h)
	const body = `{"files":{"output.log":{"content":["sent"]}}}`
	responses := make(chan int, 2)
	go func() { responses <- postStream(router, body).Code }()
	var runID string
	select {
	case runID = <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("publisher did not start")
	}
	awaitResponse := func() {
		t.Helper()
		select {
		case code := <-responses:
			if code != 200 {
				t.Fatalf("status=%d", code)
			}
		case <-time.After(time.Second):
			t.Fatal("publisher blocked upload")
		}
	}
	awaitResponse()
	snapshot := &requestSnapshot{run: &store.Run{ID: runID}, project: &store.Project{}}
	for i := 0; i < hookRunSlots; i++ {
		h.enqueue(snapshot, "output.log", fileStreamFile{Content: []string{"queued"}})
	}
	if !h.Backlogged() {
		t.Fatal("full queue was not reported")
	}
	go func() { responses <- postStream(router, body).Code }()
	awaitResponse()
	if got := h.dropped.Load(); got != 1 {
		t.Fatalf("dropped=%d", got)
	}
}

func TestHookRunIsolationAndOrder(t *testing.T) {
	first := make(chan struct{})
	release := make(chan struct{})
	published := make(chan kafka.Message, 4)
	h := NewHook(kafka.Route{}, func(m kafka.Message) {
		if m.Key == "busy" {
			select {
			case <-first:
			default:
				close(first)
				<-release
			}
		}
		published <- m
	})
	defer h.Close()
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	push := func(id string, n int) {
		s := &requestSnapshot{run: &store.Run{ID: id, Config: json.RawMessage(`{"save_steps":500}`)}, project: &store.Project{}}
		h.enqueue(s, "output.log", fileStreamFile{Offset: n, Content: []string{"line"}})
	}
	push("busy", 10)
	select {
	case <-first:
	case <-time.After(2 * time.Second):
		t.Fatal("worker failed to start")
	}
	push("busy", 11)
	push("other", 20)
	select {
	case m := <-published:
		if m.Key != "other" {
			t.Fatal("second busy batch overtook first")
		}
	case <-time.After(time.Second):
		t.Fatal("busy Run stalled unrelated Run")
	}
	close(release)
	h.Close()
	if len(published) != 2 || h.Dropped() != 0 || h.Backlogged() {
		t.Fatal("close did not drain both runs")
	}
	for _, n := range []int{10, 11} {
		_, rows := decodeRecords(t, (<-published).Value)
		if rows[0]["line_num"] != float64(n) {
			t.Fatal("same run out of order")
		}
	}
}

func TestReservedWorkerSkipsBlockedRunWithoutOvertaking(t *testing.T) {
	started := make(chan string, hookWorkers+hookRunSlots)
	release := make(chan struct{})
	sent := make(chan kafka.Message, 4)
	h := NewHook(kafka.Route{}, func(m kafka.Message) {
		if strings.HasPrefix(m.Key, "worker") {
			started <- m.Key
			<-release
			return
		}
		sent <- m
	})
	defer h.Close()
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	push := func(id string, offset int, line string) {
		s := &requestSnapshot{run: &store.Run{ID: id, Config: json.RawMessage(`{"save_steps":500}`)}, project: &store.Project{}}
		h.enqueue(s, "output.log", fileStreamFile{Offset: offset, Content: []string{line}})
	}
	big := strings.Repeat("A", hookSmallBatch+1)
	for i := 0; i < hookWorkers; i++ {
		push(fmt.Sprintf("worker-%d", i), 0, big)
	}
	for range hookWorkers {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("missing general worker")
		}
	}
	push("waiting", 10, big)
	push("waiting", 11, "small")
	for range hookRunSlots + 1 {
		push("worker-0", 0, "queued")
	}
	push("other", 30, "independent")
	select {
	case m := <-sent:
		if m.Key != "other" || h.Dropped() != 1 {
			t.Fatalf("key=%s drops=%d", m.Key, h.Dropped())
		}
	case <-time.After(time.Second):
		t.Fatal("unrelated batch stalled")
	}
	close(release)
	h.Close()
	if len(sent) != 2 || h.Dropped() != 1 || h.Backlogged() {
		t.Fatalf("sent=%d dropped=%d", len(sent), h.Dropped())
	}
	for _, n := range []int{10, 11} {
		_, rows := decodeRecords(t, (<-sent).Value)
		if rows[0]["line_num"] != float64(n) {
			t.Fatalf("expected line %d", n)
		}
	}
}

func TestHookQueueLimits(t *testing.T) {
	h := pausedHook()
	enqueueSized(h, "a", 8<<20)
	enqueueSized(h, "b", 8<<20)
	enqueueSized(h, "c", 128)
	if len(h.queue) != 2 || h.bytes != hookBufferBytes || h.Dropped() != 1 || !h.Backlogged() {
		t.Fatalf("queue=%d bytes=%d drops=%d", len(h.queue), h.bytes, h.Dropped())
	}

	h = pausedHook()
	for i := range hookQueueSize {
		enqueueSized(h, fmt.Sprint(i), 128)
	}
	enqueueSized(h, "overflow", 128)
	if len(h.queue) != hookQueueSize || h.Dropped() != 1 || !h.Backlogged() {
		t.Fatalf("queue=%d drops=%d", len(h.queue), h.Dropped())
	}
}

func TestHookDrainDeadline(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	h := NewHook(kafka.Route{}, func(m kafka.Message) {
		select {
		case <-started:
			t.Error("late publish")
		default:
			close(started)
		}
		<-release
	})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
		h.Close()
	}()
	s := &requestSnapshot{run: &store.Run{ID: "r", Config: json.RawMessage(`{"save_steps":500}`)}, project: &store.Project{}}
	push := func() { h.enqueue(s, "output.log", fileStreamFile{Content: []string{"queued"}}) }
	push()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("publisher did not start")
	}
	for range 3 {
		push()
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	returned := make(chan struct{})
	go func() { h.drain(ctx); h.Close(); close(returned) }()
	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("drain exceeded deadline")
	}
	if h.Dropped() != 3 || h.Backlogged() {
		t.Fatalf("pending drops=%d", h.Dropped())
	}
	push()
	close(release)
	select {
	case <-h.done:
	case <-time.After(time.Second):
		t.Fatal("worker did not release its budget")
	}
	if h.Dropped() != 4 || h.bytes != 0 || len(h.usage) != 0 || len(h.busy) != 0 {
		t.Fatalf("drops=%d bytes=%d active=%d", h.Dropped(), h.bytes, len(h.busy))
	}
}

func pausedHook() *Hook {
	h := &Hook{queue: make([]batchJob, 0, hookQueueSize), usage: make(map[string]runUsage), busy: make(map[string]bool)}
	h.ready = sync.NewCond(&h.mu)
	return h
}

func enqueueSized(h *Hook, id string, size int) {
	s := &requestSnapshot{run: &store.Run{ID: id}, project: &store.Project{}}
	line := strings.Repeat("x", size-s.inputBytes()-len("output.log")-16)
	h.enqueue(s, "output.log", fileStreamFile{Content: []string{line}})
}

func TestElasticQueueReserve(t *testing.T) {
	h := pausedHook()
	for i := range 240 {
		enqueueSized(h, "A", 128)
		if i == 99 && h.Backlogged() {
			t.Fatal("idle capacity reported as backlog")
		}
	}
	if len(h.queue) != 240 || h.Dropped() != 0 || !h.Backlogged() {
		t.Fatalf("waiting=%d drops=%d", len(h.queue), h.Dropped())
	}
	enqueueSized(h, "A", 128)
	for range 16 {
		enqueueSized(h, "B", 128)
	}
	enqueueSized(h, "C", 128)
	if len(h.queue) != 256 || h.usage["B"].waiting != 16 || h.Dropped() != 2 {
		t.Fatalf("waiting=%d usage=%v drops=%d", len(h.queue), h.usage, h.Dropped())
	}
}

func TestElasticMemoryReserve(t *testing.T) {
	h := pausedHook()
	for range 31 {
		enqueueSized(h, "a", 512<<10)
	}
	if h.bytes != hookBufferBytes-(512<<10) || h.Dropped() != 0 || !h.Backlogged() {
		t.Fatalf("bytes=%d drops=%d", h.bytes, h.Dropped())
	}
	enqueueSized(h, "a", 128)
	if h.Dropped() != 1 {
		t.Fatal("small batch used the same Run's reserve")
	}
	enqueueSized(h, "b", 512<<10)
	enqueueSized(h, "c", 128)
	if h.bytes != hookBufferBytes || h.usage["b"].bytes != 512<<10 || h.Dropped() != 2 {
		t.Fatalf("bytes=%d usage=%v drops=%d", h.bytes, h.usage, h.Dropped())
	}
}

func TestElasticQuotaRelease(t *testing.T) {
	h := pausedHook()
	for range 240 {
		enqueueSized(h, "a", 128)
	}
	if _, ok := h.next(false); !ok {
		t.Fatal("worker did not get first batch")
	}
	enqueueSized(h, "a", 128)
	if h.usage["a"].waiting != 240 || h.bytes != 241*128 || h.Dropped() != 0 {
		t.Fatalf("running batch consumed waiting slot: usage=%v", h.usage)
	}
	h = pausedHook()
	enqueueSized(h, "a", 8<<20)
	job, ok := h.next(false)
	if !ok {
		t.Fatal("worker did not get large batch")
	}
	enqueueSized(h, "a", (7<<20)+(512<<10))
	enqueueSized(h, "a", 128)
	if h.Dropped() != 1 || h.bytes != hookBufferBytes-(512<<10) {
		t.Fatalf("in-flight bytes not charged: %d drops=%d", h.bytes, h.Dropped())
	}
	h.release(job)
	delete(h.busy, job.run.ID)
	enqueueSized(h, "a", 8<<20)
	if h.Dropped() != 1 || h.bytes != hookBufferBytes-(512<<10) || h.usage["a"].waiting != 2 {
		t.Fatalf("did not reuse memory: usage=%v drops=%d", h.usage, h.Dropped())
	}
}

func TestRunCapacityOrderAndRefill(t *testing.T) {
	for _, order := range []string{"AB", "BA"} {
		t.Run(order, func(t *testing.T) {
			slots, memory := pausedHook(), pausedHook()
			for _, id := range order {
				count, blocks := 16, 1
				if id == 'A' {
					count, blocks = 240, 31
				}
				for range count {
					enqueueSized(slots, string(id), 128)
				}
				for range blocks {
					enqueueSized(memory, string(id), 512<<10)
				}
			}
			checkFull := func(h *Hook, items, bytes int) {
				t.Helper()
				if len(h.queue) != items || h.bytes != bytes || h.Dropped() != 0 {
					t.Fatalf("waiting=%d bytes=%d drops=%d", len(h.queue), h.bytes, h.Dropped())
				}
			}
			checkFull(slots, 256, 256*128)
			checkFull(memory, 32, 16<<20)
			for _, h := range []*Hook{slots, memory} {
				h.busy["B"] = true
				job, ok := h.next(false)
				if !ok || job.run.ID != "A" {
					t.Fatal("expected an A batch")
				}
				h.release(job)
				delete(h.busy, "A")
				enqueueSized(h, "A", job.size)
			}
			checkFull(slots, 256, 256*128)
			checkFull(memory, 32, 16<<20)
			for _, h := range []*Hook{slots, memory} {
				enqueueSized(h, "C", 128)
				if h.Dropped() != 1 || h.usage["C"].waiting != 0 {
					t.Fatal("exceeded global budget")
				}
			}
		})
	}
}
