package filestream

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sarna/worb/internal/kafka"
	"github.com/sarna/worb/internal/store"
)

func configSnapshot(id, raw string) *requestSnapshot {
	return &requestSnapshot{receivedAt: time.Now().UTC(), project: &store.Project{ID: "project"}, run: &store.Run{ID: id, Config: json.RawMessage(raw)}}
}

func expectConfig(t *testing.T, sent <-chan kafka.Message, id, filename, want string) {
	t.Helper()
	select {
	case msg := <-sent:
		var payload struct {
			Data struct{ Config map[string]any }
		}
		var expected map[string]any
		if err := json.Unmarshal(msg.Value, &payload); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal([]byte(want), &expected); err != nil {
			t.Fatal(err)
		}
		if msg.Key != id || msg.EventType != eventTypes[filename] || !reflect.DeepEqual(payload.Data.Config, expected) {
			t.Fatalf("got %q %q config=%v, want %q %q %s", msg.Key, msg.EventType, payload.Data.Config, id, filename, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting for %s %s", id, filename)
	}
}

func checkConfigDrain(t *testing.T, h *Hook) {
	t.Helper()
	h.Close()
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.bytes != 0 || len(h.queue) != 0 || len(h.usage) != 0 || len(h.busy) != 0 || h.recent.Len() != 0 {
		t.Fatalf("retained bytes=%d queue=%d usage=%d busy=%d recent=%d", h.bytes, len(h.queue), len(h.usage), len(h.busy), h.recent.Len())
	}
	if h.timeouts.Len() != 0 || h.projections.Len() != 0 || h.projectionBytes != 0 {
		t.Fatalf("timeouts=%d projections=%d bytes=%d", h.timeouts.Len(), h.projections.Len(), h.projectionBytes)
	}
}

func TestConfigWaitPerRun(t *testing.T) {
	t.Setenv("WORB_KAFKA_CONFIG_FIELDS", "save_steps,eval_steps,eval_strategy")
	sent := make(chan kafka.Message, 32)
	h := NewHook(kafka.Route{}, func(m kafka.Message) { sent <- m })
	defer h.Close()
	files := []string{"output.log", "wandb-history.jsonl", "wandb-events.jsonl"}
	batch := fileStreamFile{Content: []string{`{"loss":1}`}}
	for i := range hookWorkers + 2 {
		s := configSnapshot(fmt.Sprint(i), `{"_wandb":{},"logging_steps":1}`)
		for _, file := range files {
			h.enqueue(s, file, batch)
		}
	}
	h.RunConfigUpdated(configSnapshot("0", `{"max_steps":10}`).run)
	h.enqueue(configSnapshot("fast", `{"eval_steps":null}`), "output.log", batch)
	expectConfig(t, sent, "fast", "output.log", `{"eval_steps":null}`)
	h.RunConfigUpdated(configSnapshot("0", `{"save_steps":{"desc":null,"value":500},"eval_steps":null,"eval_strategy":"no","drop":1}`).run)
	for _, file := range files {
		expectConfig(t, sent, "0", file, `{"save_steps":500,"eval_steps":null,"eval_strategy":"no"}`)
	}
	checkConfigDrain(t, h)
	if h.Dropped() != 0 || len(sent) != len(files)*(hookWorkers+1) {
		t.Fatalf("dropped=%d pending=%d", h.Dropped(), len(sent))
	}
	for len(sent) > 0 {
		msg := <-sent
		if !strings.Contains(string(msg.Value), `"config":{}`) {
			t.Fatal("close did not drain with empty config")
		}
	}
}

func TestConfigFieldsDefaults(t *testing.T) {
	const raw = `{"save_strategy":"steps","save_steps":500,"eval_strategy":"no","eval_steps":null,"logging_steps":{"desc":null,"value":5},"max_steps":{"value":-1},"ignored":123}`
	const want = `{"save_strategy":"steps","save_steps":500,"eval_strategy":"no","eval_steps":null,"logging_steps":5,"max_steps":-1}`
	for _, value := range []string{"", "  , , "} {
		t.Setenv("WORB_KAFKA_CONFIG_FIELDS", value)
		sent := make(chan kafka.Message, 1)
		h := NewHook(kafka.Route{}, func(m kafka.Message) { sent <- m })
		t.Cleanup(h.Close)
		h.enqueue(configSnapshot("run", raw), "output.log", fileStreamFile{Content: []string{"start"}})
		expectConfig(t, sent, "run", "output.log", want)
	}
}

func TestConfigFieldsWakeOnNewSetting(t *testing.T) {
	t.Setenv("WORB_KAFKA_CONFIG_FIELDS", "")
	sent := make(chan kafka.Message, 2)
	h := NewHook(kafka.Route{}, func(m kafka.Message) { sent <- m })
	defer h.Close()
	for id, raw := range map[string]string{"logging": `{"logging_steps":1}`, "max": `{"max_steps":0}`} {
		h.enqueue(configSnapshot(id, "{}"), "output.log", fileStreamFile{Content: []string{"start"}})
		h.RunConfigUpdated(configSnapshot(id, raw).run)
		expectConfig(t, sent, id, "output.log", raw)
	}
}

func TestConfigFieldsOverride(t *testing.T) {
	t.Setenv("WORB_KAFKA_CONFIG_FIELDS", " learning_rate , ,learning_rate,custom.flag ")
	sent := make(chan kafka.Message, 3)
	h := NewHook(kafka.Route{}, func(m kafka.Message) { sent <- m })
	defer h.Close()
	t.Setenv("WORB_KAFKA_CONFIG_FIELDS", "save_steps")
	const raw = `{"save_steps":500,"logging_steps":1,"learning_rate":{"value":0.001},"custom.flag":false,"ignored":true}`
	const want = `{"learning_rate":0.001,"custom.flag":false}`
	f := fileStreamFile{Content: []string{`{"x":1}`}}
	h.enqueue(configSnapshot("ready", raw), "wandb-history.jsonl", f)
	expectConfig(t, sent, "ready", "wandb-history.jsonl", want)
	h.enqueue(configSnapshot("pending", `{"save_steps":1}`), "output.log", f)
	h.RunConfigUpdated(configSnapshot("pending", `{"max_steps":12}`).run)
	h.mu.Lock()
	waiting := h.usage["pending"].timer != nil
	h.mu.Unlock()
	if !waiting {
		t.Fatal("excluded config field released the waiting run")
	}
	h.RunConfigUpdated(configSnapshot("pending", raw).run)
	expectConfig(t, sent, "pending", "output.log", want)
	h.enqueue(configSnapshot("pending", raw), "wandb-events.jsonl", f)
	expectConfig(t, sent, "pending", "wandb-events.jsonl", want)
}

func TestConfigWaitDeadline(t *testing.T) {
	const wait = 100 * time.Millisecond
	sent := make(chan kafka.Message, 4)
	h := newHook(kafka.Route{}, func(m kafka.Message) { sent <- m }, wait)
	defer h.Close()
	s := configSnapshot("slow", "{}")
	f := fileStreamFile{Content: []string{"line"}}
	start := time.Now()
	h.enqueue(s, "output.log", f)
	h.mu.Lock()
	timer := h.usage["slow"].timer
	h.mu.Unlock()
	h.enqueue(s, "output.log", f)
	h.mu.Lock()
	same := timer != nil && h.usage["slow"].timer == timer
	h.mu.Unlock()
	if !same {
		t.Fatal("later batch reset deadline")
	}
	for range 2 {
		expectConfig(t, sent, "slow", "output.log", "{}")
	}
	if time.Since(start) < wait {
		t.Fatal("published before deadline")
	}
	deadline := time.Now().Add(time.Second)
	for {
		h.mu.Lock()
		idle := len(h.usage) == 0 && h.bytes == 0
		h.mu.Unlock()
		if idle {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timeout retained quota")
		}
		time.Sleep(time.Millisecond)
	}
	for i := range 2 * hookQueueSize {
		h.RunConfigUpdated(configSnapshot(fmt.Sprint(i), `{"save_steps":1}`).run)
	}
	h.enqueue(configSnapshot("slow", "{}"), "output.log", f)
	h.mu.Lock()
	waiting := h.usage["slow"].timer != nil
	h.mu.Unlock()
	if waiting {
		t.Fatal("same run started waiting again after timeout")
	}
	expectConfig(t, sent, "slow", "output.log", "{}")
	h.enqueue(configSnapshot("slow", `{"save_steps":50}`), "output.log", f)
	expectConfig(t, sent, "slow", "output.log", `{"save_steps":50}`)
	checkConfigDrain(t, h)
}

func TestConfigBackfillLastReference(t *testing.T) {
	t.Setenv("WORB_KAFKA_CONFIG_FIELDS", "custom,save_steps")
	h := pausedHook()
	h.initConfigCache()
	h.configWait = hookConfigWait
	h.configFields = configFieldsFromEnv()
	stale := configSnapshot("r", "{}")
	enqueueSized(h, "r", 128)
	enqueueSized(h, "r", 128)
	h.RunConfigUpdated(configSnapshot("r", `{"custom":"`+strings.Repeat("x", 80<<10)+`"}`).run)
	h.enqueue(stale, "output.log", fileStreamFile{Content: []string{"overlap"}})
	h.enqueue(configSnapshot("r", `{"save_steps":1}`), "output.log", fileStreamFile{Content: []string{"ready"}})
	size := h.queue[3].size
	shared := h.usage["r"].backfillBytes
	if shared <= hookSmallBatch || h.bytes != shared+256+h.queue[2].size+size {
		t.Fatal("shared config should be charged once")
	}
	for i := range 3 {
		job, ok := h.next(false)
		if !ok || job.config["custom"] == nil {
			t.Fatal("missing shared config")
		}
		delete(h.busy, "r")
		h.release(job)
		if i < 2 && h.usage["r"].backfillBytes != shared {
			t.Fatal("released shared config before the last reference")
		}
	}
	if h.bytes != size || h.usage["r"].bytes != size || h.usage["r"].backfill != nil || h.usage["r"].backfillBytes != 0 {
		t.Fatalf("only the ready job should remain, charged=%d want=%d", h.bytes, size)
	}
	job, ok := h.next(true)
	if !ok || job.config["save_steps"] == nil {
		t.Fatal("small worker could not take the ready job")
	}
	h.release(job)
	if len(h.usage) != 0 || h.bytes != 0 {
		t.Fatal("quota not released")
	}
}

func TestConfigWaitPriorUploads(t *testing.T) {
	t.Setenv("WORB_KAFKA_CONFIG_FIELDS", "save_steps")
	sent := make(chan kafka.Message, 4)
	h := NewHook(kafka.Route{}, func(m kafka.Message) { sent <- m })
	defer h.Close()
	batch := fileStreamFile{Content: []string{"line"}}
	for i := range 3 {
		s := configSnapshot(fmt.Sprint(i), "{}")
		counters := []*int{&s.run.ReceivedHistoryCount, &s.run.EventsLineCount, &s.run.LogLineCount}
		*counters[i] = 1
		h.enqueue(s, "output.log", batch)
		expectConfig(t, sent, s.run.ID, "output.log", "{}")
	}
	fork := configSnapshot("fork", "{}")
	parent := "parent"
	fork.run.ForkRunID, fork.run.HistoryLineCount = &parent, 500
	h.enqueue(fork, "output.log", batch)
	h.RunConfigUpdated(configSnapshot("fork", `{"save_steps":1}`).run)
	expectConfig(t, sent, "fork", "output.log", `{"save_steps":1}`)
}

func TestConfigWaitOverlappingUpload(t *testing.T) {
	sent := make(chan kafka.Message, 4)
	h := NewHook(kafka.Route{}, func(m kafka.Message) { sent <- m })
	defer h.Close()
	stale := configSnapshot("r", "{}")
	const cfg = `{"save_strategy":"steps"}`
	h.RunConfigUpdated(configSnapshot("r", cfg).run)
	f := fileStreamFile{Content: []string{"line"}}
	h.enqueue(stale, "output.log", f)
	expectConfig(t, sent, "r", "output.log", cfg)
	h.enqueue(configSnapshot("other", "{}"), "output.log", f)
	h.enqueue(configSnapshot("other", cfg), "wandb-history.jsonl", fileStreamFile{Content: []string{`{"loss":0.5}`}})
	expectConfig(t, sent, "other", "output.log", cfg)
	expectConfig(t, sent, "other", "wandb-history.jsonl", cfg)
	checkConfigDrain(t, h)
}

func TestConfigWaitBounded(t *testing.T) {
	sent := make(chan kafka.Message, hookQueueSize)
	h := NewHook(kafka.Route{}, func(m kafka.Message) { sent <- m })
	defer h.Close()
	for range hookRunSlots {
		enqueueSized(h, "a", 128)
	}
	enqueueSized(h, "a", 128)
	for range hookReservedSlots {
		enqueueSized(h, "b", 128)
	}
	enqueueSized(h, "c", 128)
	h.mu.Lock()
	ok := len(h.usage) == 2 && len(h.queue) == hookQueueSize && h.bytes == hookQueueSize*128+2*configReserve
	h.mu.Unlock()
	if !ok || h.Dropped() != 2 || !h.Backlogged() {
		t.Fatalf("unexpected queue pressure drops=%d", h.Dropped())
	}
	const cfg = `{"eval_steps":1}`
	h.enqueue(configSnapshot("a", cfg), "output.log", fileStreamFile{Content: []string{"full"}})
	for range hookRunSlots {
		expectConfig(t, sent, "a", "output.log", cfg)
	}
	h.RunConfigUpdated(configSnapshot("b", cfg).run)
	for range hookReservedSlots {
		expectConfig(t, sent, "b", "output.log", cfg)
	}
	checkConfigDrain(t, h)
	if h.Dropped() != 3 {
		t.Fatalf("dropped=%d", h.Dropped())
	}
}

func TestConfigWaitConcurrentShutdown(t *testing.T) {
	for range 10 {
		sent := make(chan kafka.Message, 32)
		h := newHook(kafka.Route{}, func(m kafka.Message) { sent <- m }, time.Millisecond)
		var group sync.WaitGroup
		for i := range cap(sent) {
			group.Add(1)
			go func() {
				defer group.Done()
				id := fmt.Sprint(i % 4)
				enqueueSized(h, id, 128)
				h.RunConfigUpdated(configSnapshot(id, `{"save_steps":1}`).run)
			}()
		}
		h.Close()
		group.Wait()
		checkConfigDrain(t, h)
		if int(h.Dropped())+len(sent) != cap(sent) {
			t.Fatalf("dropped=%d sent=%d", h.Dropped(), len(sent))
		}
	}
}

func TestConfigWaitCacheFreshness(t *testing.T) {
	sent := make(chan kafka.Message, 4)
	h := NewHook(kafka.Route{}, func(m kafka.Message) { sent <- m })
	defer h.Close()
	f := fileStreamFile{Content: []string{"line"}}
	const first = `{"save_steps":10}`
	const second = `{"save_steps":20}`
	for _, raw := range []string{first, first, second} {
		h.enqueue(configSnapshot("same", raw), "output.log", f)
		expectConfig(t, sent, "same", "output.log", raw)
	}
	before := configSnapshot("same", "{}")
	before.configVersion = h.configVersion.Load()
	before.receivedAt = time.Unix(0, 0).UTC()
	h.RunConfigUpdated(configSnapshot("same", second).run)
	after := configSnapshot("same", "{}")
	after.configVersion = h.configVersion.Load()
	after.receivedAt = before.receivedAt
	h.enqueue(before, "output.log", f)
	expectConfig(t, sent, "same", "output.log", second)
	h.enqueue(after, "output.log", f)
	expectConfig(t, sent, "same", "output.log", "{}")
	for i := range 2 * hookQueueSize {
		h.RunConfigUpdated(configSnapshot(fmt.Sprint(i), first).run)
	}
	if h.recent.Len() != hookQueueSize {
		t.Fatalf("cache size=%d", h.recent.Len())
	}
	checkConfigDrain(t, h)
}

func TestConfigProjectionCache(t *testing.T) {
	t.Setenv("WORB_KAFKA_CONFIG_FIELDS", "save_steps,custom")
	h := NewHook(kafka.Route{}, func(kafka.Message) {})
	defer h.Close()
	for _, raw := range []string{`{"_wandb":1}`, `{"save_steps":10}`, `{"save_steps":20}`, `{"custom":"` + strings.Repeat("x", 2048) + `"}`} {
		run := configSnapshot("same", raw).run
		want := h.configFields.project(run.Config)
		h.projectConfig(run.Config)
		cached, ok := h.projections.Peek(sha256.Sum256(run.Config))
		if !ok || !reflect.DeepEqual(cached, want) || !reflect.DeepEqual(h.projectConfig(run.Config), want) {
			t.Fatalf("incorrect projection for %d bytes", len(raw))
		}
		if allocs := testing.AllocsPerRun(10, func() { h.projectConfig(run.Config) }); allocs != 0 {
			t.Fatalf("projection cache hit allocated %v times", allocs)
		}
	}
	for i := range hookQueueSize + 1 {
		h.projectConfig(json.RawMessage(fmt.Sprintf(`{"custom":"%d%s"}`, i, strings.Repeat("x", 2048))))
	}
	if h.projectionBytes > projectionBudget || h.projectionBytes == 0 || h.projections.Len() >= hookQueueSize {
		t.Fatalf("unbounded cache entries=%d bytes=%d", h.projections.Len(), h.projectionBytes)
	}
	checkConfigDrain(t, h)
}

func TestConfigLookupFailure(t *testing.T) {
	var logs bytes.Buffer
	defer log.SetOutput(log.Writer())
	log.SetOutput(&logs)
	sent := make(chan kafka.Message, 1)
	h := newHook(kafka.Route{}, func(m kafka.Message) { sent <- m }, 150*time.Millisecond)
	defer h.Close()
	var calls atomic.Int32
	s := configSnapshot("pending", "{}")
	s.source = &configSource{lookup: func(context.Context, string) (json.RawMessage, error) {
		calls.Add(1)
		return nil, errors.New("private database details")
	}}
	h.enqueue(s, "output.log", fileStreamFile{Content: []string{"hello"}})
	expectConfig(t, sent, "pending", "output.log", "{}")
	if h.shouldWait(s.run) {
		t.Fatal("lookup error released the batch before the wait expired")
	}
	checkConfigDrain(t, h)
	if calls.Load() != 1 || h.ConfigLookupFailures() != 1 || h.Dropped() != 0 {
		t.Fatalf("calls=%d failures=%d dropped=%d", calls.Load(), h.ConfigLookupFailures(), h.Dropped())
	}
	if !strings.Contains(logs.String(), "config_lookup_failures=1") || strings.Contains(logs.String(), "private database details") {
		t.Fatal("missing config lookup diagnostic or leaked database error")
	}
}

func TestConfigLookupLogRateLimit(t *testing.T) {
	var logs bytes.Buffer
	defer log.SetOutput(log.Writer())
	log.SetOutput(&logs)
	h := &Hook{}
	now := time.Now()
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			h.recordLookupFailure(now, "sample", context.DeadlineExceeded)
		}()
	}
	wg.Wait()
	h.recordLookupFailure(now.Add(lookupLogInterval-time.Nanosecond), "sample", context.DeadlineExceeded)
	h.recordLookupFailure(now.Add(lookupLogInterval), "sample", context.DeadlineExceeded)
	if h.ConfigLookupFailures() != 12 || strings.Count(logs.String(), "config_lookup_failures=") != 2 ||
		!strings.Contains(logs.String(), "config_lookup_failures=12") {
		t.Fatalf("failures=%d logs=%s", h.ConfigLookupFailures(), logs.String())
	}
}

func TestConfigLookupDeadline(t *testing.T) {
	t.Setenv("WORB_KAFKA_CONFIG_FIELDS", "save_steps")
	sent := make(chan kafka.Message, 2)
	h := newHook(kafka.Route{}, func(m kafka.Message) { sent <- m }, 150*time.Millisecond)
	defer h.Close()
	id := strings.Repeat("r", noticeIDLimit+1)
	s := configSnapshot(id, `{}`)
	cancelled := make(chan struct{})
	s.source = &configSource{lookup: func(ctx context.Context, _ string) (json.RawMessage, error) {
		<-ctx.Done()
		close(cancelled)
		return json.RawMessage(`{"save_steps":500}`), nil
	}}
	batch := fileStreamFile{Content: []string{"line"}}
	h.enqueue(s, "output.log", batch)
	expectConfig(t, sent, id, "output.log", "{}")
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("lookup outlived the wait deadline")
	}
	if h.shouldWait(s.run) {
		t.Fatal("lost timeout for a long Run ID")
	}
	h.enqueue(configSnapshot(id, "{}"), "output.log", batch)
	expectConfig(t, sent, id, "output.log", "{}")
	checkConfigDrain(t, h)
}

func TestConfigLookupSharedAndCancelled(t *testing.T) {
	t.Setenv("WORB_KAFKA_CONFIG_FIELDS", "save_steps")
	var calls atomic.Int32
	started := make(chan string, hookQueueSize)
	sent := make(chan kafka.Message, hookQueueSize)
	h := NewHook(kafka.Route{}, func(m kafka.Message) { sent <- m })
	defer h.Close()
	batch := fileStreamFile{Content: []string{"hello"}}
	for i := range configReaders + 1 {
		s := configSnapshot(fmt.Sprint(i), `{}`)
		s.source = &configSource{lookup: func(ctx context.Context, id string) (json.RawMessage, error) {
			calls.Add(1)
			started <- id
			<-ctx.Done()
			if id == "0" {
				return nil, ctx.Err()
			}
			return json.RawMessage(`{"save_steps":99}`), nil
		}}
		for range 3 {
			h.enqueue(s, "output.log", batch)
		}
	}
	next := func() string {
		t.Helper()
		select {
		case id := <-started:
			return id
		case <-time.After(2 * time.Second):
			t.Fatal("lookup not started")
			return ""
		}
	}
	first := next()
	if next() == first {
		t.Fatal("concurrent lookups for one run")
	}
	h.enqueue(configSnapshot("ready", `{"save_steps":1}`), "output.log", batch)
	expectConfig(t, sent, "ready", "output.log", `{"save_steps":1}`)
	if calls.Load() != configReaders {
		t.Fatal("reader limit exceeded")
	}
	h.RunConfigUpdated(configSnapshot(first, `{"save_steps":2}`).run)
	for range 3 {
		expectConfig(t, sent, first, "output.log", `{"save_steps":2}`)
	}
	next()
	checkConfigDrain(t, h)
	if h.ConfigLookupFailures() != 0 {
		t.Fatal("cancelled lookups counted as failures")
	}
	if calls.Load() != configReaders+1 || len(sent) != 3*configReaders || h.Dropped() != 0 {
		t.Fatalf("calls=%d remaining=%d drops=%d", calls.Load(), len(sent), h.Dropped())
	}
	for len(sent) > 0 {
		if !strings.Contains(string((<-sent).Value), `"config":{}`) {
			t.Fatal("late lookup won during shutdown")
		}
	}
}

func TestConfigWaitByteLimit(t *testing.T) {
	sent := make(chan kafka.Message, 2)
	h := NewHook(kafka.Route{}, func(m kafka.Message) { sent <- m })
	defer h.Close()
	enqueueSized(h, "large", hookRunBytes-configReserve)
	enqueueSized(h, "small", hookReservedBytes-configReserve)
	h.mu.Lock()
	full := h.bytes == hookBufferBytes
	h.mu.Unlock()
	if !full {
		t.Fatal("could not fill buffer")
	}
	h.RunConfigUpdated(configSnapshot("large", `{"save_strategy":"`+strings.Repeat("a", 2*configReserve)+`"}`).run)
	expectConfig(t, sent, "large", "output.log", "{}")
	const cfg = `{"save_steps":500}`
	h.RunConfigUpdated(configSnapshot("small", cfg).run)
	expectConfig(t, sent, "small", "output.log", cfg)
	checkConfigDrain(t, h)
	if h.Dropped() != 0 {
		t.Fatalf("dropped=%d", h.Dropped())
	}
}
