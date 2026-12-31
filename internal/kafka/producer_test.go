package kafka

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestDisabled(t *testing.T) {
	t.Setenv("KAFKA_BROKERS", "bad address")
	for _, enabled := range []string{"", "false"} {
		t.Setenv("WORB_KAFKA_ENABLED", enabled)
		p, err := OpenFromEnv()
		if err != nil || p != nil {
			t.Fatalf("disabled producer: %v, %v", p, err)
		}
		p.Publish(Message{Key: "run", Value: []byte("ignored")})
		p.Close()
	}
}

func TestInvalidConfiguration(t *testing.T) {
	t.Setenv("CLUSTER_REGION", "cn-east-1")
	t.Setenv("APP_ENV", "prod")
	for _, tc := range []struct{ enabled, brokers, topic string }{
		{"maybe", "localhost:9092", "events"},
		{"true", "", "events"},
		{"true", "localhost:9092, :9092", "events"},
		{"true", "localhost:65536", "events"},
		{"true", "user:secret@localhost:9092", "events"},
		{"true", "localhost:9092", ""},
		{"true", "localhost:9092", ".."},
		{"true", "localhost:9092", "not a topic"},
	} {
		t.Setenv("WORB_KAFKA_ENABLED", tc.enabled)
		t.Setenv("KAFKA_BROKERS", tc.brokers)
		t.Setenv("WORB_KAFKA_TOPIC", tc.topic)
		p, err := OpenFromEnv()
		if p != nil || err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatalf("invalid configuration was accepted or disclosed: %v", err)
		}
	}
}

func TestPublishByRunAndFlush(t *testing.T) {
	const topic = "worb-test"
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, topic))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	t.Setenv("WORB_KAFKA_ENABLED", "true")
	t.Setenv("CLUSTER_REGION", "cn-east-1")
	t.Setenv("APP_ENV", "prod")
	t.Setenv("KAFKA_BROKERS", " "+cluster.ListenAddrs()[0]+" ")
	t.Setenv("WORB_KAFKA_TOPIC", topic)
	p, err := OpenFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := p.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	data := []byte("first")
	p.Publish(Message{Key: "run-1", Value: data})
	data[0] = 'X'
	p.Publish(Message{Key: "run-1", Value: []byte("second")})
	p.Publish(Message{Value: []byte("missing key")})
	p.Publish(Message{Key: "run-1"})
	p.Publish(Message{Key: "run-1", Value: make([]byte, MaxMessageBytes+1)})
	p.Close()
	assertProducerEmpty(t, p)
	if got := p.Stats(); got != (Stats{Delivered: 2, Dropped: 3}) {
		t.Fatalf("unexpected delivery stats: %+v", got)
	}
	reader, err := kgo.NewClient(
		kgo.SeedBrokers(cluster.ListenAddrs()...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	var records []*kgo.Record
	for len(records) < 2 {
		fetches := reader.PollRecords(ctx, 2)
		if errs := fetches.Errors(); len(errs) > 0 {
			t.Fatal(errs)
		}
		records = append(records, fetches.Records()...)
	}
	for i, value := range []string{"first", "second"} {
		r := records[i]
		if r.Topic != topic || string(r.Key) != "run-1" || string(r.Value) != value || r.Partition != records[0].Partition {
			t.Fatalf("unexpected record %d: %+v", i, r)
		}
	}
}

func TestPublishRejectionLogs(t *testing.T) {
	var logs bytes.Buffer
	defer log.SetOutput(log.Writer())
	log.SetOutput(&logs)
	p := &Producer{route: Route{Topic: "events"}, byRun: make(map[string]runUsage)}
	msg := Message{ID: "message-1", Key: "A", Value: []byte("private-payload")}
	var total uint64
	check := func(reason string) {
		t.Helper()
		logs.Reset()
		var wg sync.WaitGroup
		for range 10 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 10 {
					p.Publish(msg)
				}
			}()
		}
		wg.Wait()
		total += 100
		if got := p.Stats(); got != (Stats{Dropped: total}) {
			t.Fatalf("%s: stats=%+v, want %d drops", reason, got, total)
		}
		out := logs.String()
		if strings.Count(out, "outcome=dropped") != 2 || strings.Contains(out, "private-payload") {
			t.Fatalf("%s: unexpected rejection logs: %s", reason, out)
		}
		if !strings.Contains(out, "reason="+reason+" reason_count=1 ") ||
			!strings.Contains(out, "reason="+reason+" reason_count=100 dropped="+strconv.FormatUint(total, 10)+"\n") {
			t.Fatalf("%s: missing sample or inconsistent counters: %s", reason, out)
		}
	}
	msg.Key = ""
	check("invalid_record")
	msg.Key = "A"
	p.byRun["A"] = runUsage{bytes: maxRunBytes}
	check("run_byte_limit")
	p.byRun["A"] = runUsage{records: maxRunRecords}
	check("run_record_limit")
	p.inFlightBytes = maxBufferedBytes
	check("global_byte_limit")
	p.inFlightRecords = maxBufferedRecords
	check("global_record_limit")
	p.drained = make(chan struct{})
	check("closing")
}

func TestDeliveryErrors(t *testing.T) {
	var logs bytes.Buffer
	defer log.SetOutput(log.Writer())
	log.SetOutput(&logs)
	p := &Producer{route: Route{Env: "pre", Cluster: "cn-east-1", Topic: "events"}}
	prefix := strings.Repeat("界", 128)
	key := prefix + "private-key-tail"
	r := &kgo.Record{Topic: "events", Partition: 2, Offset: 123, Key: []byte(key), Value: []byte("private-payload")}
	for _, err := range []error{nil, kgo.ErrMaxBuffered, kerr.MessageTooLarge, context.DeadlineExceeded, errors.New("private-error")} {
		p.onDelivery(r, err, "message-1", "worb_console_log", 30*time.Millisecond)
	}
	if got := p.Stats(); got != (Stats{Delivered: 1, Dropped: 1, Failed: 1, Unknown: 2}) {
		t.Fatalf("unexpected delivery stats: %+v", got)
	}
	if string(r.Key) != key || strings.Count(logs.String(), "key="+strconv.Quote(prefix)) != 5 {
		t.Fatal("expected only the first 128 characters in every delivery log and an unchanged record key")
	}
	for _, want := range []string{"outcome=sent", "outcome=failed", "outcome=dropped", "outcome=unknown", "message-1", "partition=2 offset=123", "send_duration_ms=30", "broker_code=10"} {
		if !strings.Contains(logs.String(), want) || strings.Contains(logs.String(), "private") {
			t.Fatalf("unsafe or missing delivery diagnostics: %s", logs.String())
		}
	}
}

type pausedDeliveries struct {
	submitted atomic.Int64
	resume    chan struct{}
}

func (d *pausedDeliveries) OnProduceRecordBuffered(*kgo.Record) {
	d.submitted.Add(1)
}

func (d *pausedDeliveries) OnProduceRecordUnbuffered(*kgo.Record, error) {
	<-d.resume
}

type closingDeliveries struct {
	pausedDeliveries
	closed chan struct{}
}

func (d *closingDeliveries) OnClientClosed(*kgo.Client) { close(d.closed) }

type blockedDeliveryLog struct {
	started chan struct{}
	resume  chan struct{}
}

func (w blockedDeliveryLog) Write(b []byte) (int, error) {
	if bytes.Contains(b, []byte("message_id=\"blocked-log\"")) {
		close(w.started)
		<-w.resume
	}
	return len(b), nil
}

func TestReleaseBeforeDeliveryLog(t *testing.T) {
	d := &closingDeliveries{closed: make(chan struct{})}
	d.resume = make(chan struct{})
	close(d.resume)
	client, err := kgo.NewClient(kgo.MaxBufferedBytes(1), kgo.WithHooks(d))
	if err != nil {
		t.Fatal(err)
	}
	p := &Producer{client: client, route: Route{Topic: "events"}}
	w := blockedDeliveryLog{make(chan struct{}), make(chan struct{})}
	defer log.SetOutput(log.Writer())
	log.SetOutput(w)
	defer p.Close()
	resume := sync.OnceFunc(func() { close(w.resume) })
	defer resume()
	p.Publish(Message{Key: "A", ID: "blocked-log", Value: []byte("123")})
	select {
	case <-w.started:
	case <-time.After(2 * time.Second):
		t.Fatal("delivery log did not start")
	}
	assertProducerEmpty(t, p)
	returned := make(chan struct{})
	go func() { p.Close(); close(returned) }()
	select {
	case <-d.closed:
	case <-time.After(2 * time.Second):
		t.Fatal("client did not close")
	}
	select {
	case <-returned:
		t.Fatal("close returned while delivery log was blocked")
	case <-time.After(20 * time.Millisecond):
	}
	resume()
	select {
	case <-returned:
	case <-time.After(2 * time.Second):
		t.Fatal("close did not finish after logging")
	}
}

func TestClosePendingCallback(t *testing.T) {
	for _, name := range []string{"drain", "timeout"} {
		t.Run(name, func(t *testing.T) {
			d := &closingDeliveries{pausedDeliveries{resume: make(chan struct{})}, make(chan struct{})}
			cl, err := kgo.NewClient(kgo.MaxBufferedBytes(1), kgo.WithHooks(d))
			if err != nil {
				t.Fatal(err)
			}
			p := &Producer{client: cl, route: Route{Topic: "events"}}
			resume := sync.OnceFunc(func() { close(d.resume) })
			defer resume()
			p.Publish(Message{Key: "A", Value: []byte("123")})
			if name == "drain" {
				returned := make(chan struct{})
				go func() { p.Close(); close(returned) }()
				select {
				case <-d.closed:
				case <-time.After(2 * time.Second):
					t.Fatal("client did not close")
				}
				p.Publish(Message{Key: "B", Value: []byte("123")})
				if d.submitted.Load() != 1 || p.Stats().Dropped != 1 {
					t.Fatal("accepted a new submission during shutdown")
				}
				select {
				case <-returned:
					t.Fatal("returned before pending callback")
				case <-time.After(20 * time.Millisecond):
				}
				resume()
				select {
				case <-returned:
				case <-time.After(2 * time.Second):
					t.Fatal("close did not observe the callback")
				}
			} else {
				var logs bytes.Buffer
				out := log.Writer()
				log.SetOutput(&logs)
				p.closeWithin(50 * time.Millisecond)
				log.SetOutput(out)
				if !strings.Contains(logs.String(), "shutdown timeout topic=events pending_records=1 pending_bytes=4") {
					t.Fatalf("missing shutdown diagnostics: %s", logs.String())
				}
				if got := p.Stats(); got != (Stats{}) {
					t.Fatalf("premature delivery outcome: %+v", got)
				}
				resume()
				select {
				case <-p.drained:
				case <-time.After(2 * time.Second):
					t.Fatal("late callback did not release capacity")
				}
			}
			p.Close()
			assertProducerEmpty(t, p)
			if p.Stats().Failed != 1 {
				t.Fatalf("failed callbacks: %+v", p.Stats())
			}
		})
	}
}

func TestInFlightLimitWithPendingRejections(t *testing.T) {
	d := &pausedDeliveries{resume: make(chan struct{})}
	client, err := kgo.NewClient(kgo.MaxBufferedBytes(1), kgo.WithHooks(d))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	p := &Producer{client: client, route: Route{Topic: "events"}}
	value := make([]byte, MaxMessageBytes-1)
	const capacity = maxBufferedBytes / MaxMessageBytes
	var wg sync.WaitGroup
	for _, key := range []string{"A", "B", "A", "B"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < capacity/4+1; j++ {
				p.Publish(Message{Key: key, Value: value})
			}
		}()
	}
	wg.Wait()
	if d.submitted.Load() != capacity || p.Stats().Dropped != 4 || !p.Backlogged() {
		t.Errorf("submitted=%d dropped=%d backlog=%t", d.submitted.Load(), p.Stats().Dropped, p.Backlogged())
	}
	close(d.resume)
	done := make(chan struct{})
	client.TryProduce(t.Context(), &kgo.Record{Topic: "events", Value: []byte("end")}, func(*kgo.Record, error) { close(done) })
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("callbacks did not drain")
	}
	if p.Backlogged() || p.Stats() != (Stats{Failed: capacity, Dropped: 4}) {
		t.Fatalf("backlog=%t stats=%+v", p.Backlogged(), p.Stats())
	}
	assertProducerEmpty(t, p)
}

func assertProducerEmpty(t *testing.T, p *Producer) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.byRun) != 0 || p.inFlightRecords != 0 || p.inFlightBytes != 0 {
		t.Fatalf("leaked in-flight quota: runs=%d records=%d bytes=%d", len(p.byRun), p.inFlightRecords, p.inFlightBytes)
	}
}

func TestInFlightRecordLimit(t *testing.T) {
	for _, tc := range []struct {
		name                string
		size, first, second int
	}{{"bytes", 512 << 10, 31, 1}, {"count", 64, 1008, 16}} {
		for _, order := range []string{"AB", "BA"} {
			t.Run(tc.name+"/"+order, func(t *testing.T) {
				var p Producer
				submit := func(key string) bool {
					if reason, _ := p.beginPublish(key, tc.size); reason != "" {
						return false
					}
					p.submitting.Done()
					return true
				}
				for _, key := range order {
					n := tc.first
					if key == 'B' {
						n = tc.second
					}
					for i := range n {
						if !submit(string(key)) {
							t.Fatalf("rejected run=%c record=%d", key, i)
						}
					}
				}
				if !p.Backlogged() || submit("C") {
					t.Fatal("global limit or backlog ignored")
				}
				p.release("A", tc.size)
				if !submit("A") || submit("C") {
					t.Fatal("released capacity not reusable or double counted")
				}
				for range tc.first {
					p.release("A", tc.size)
				}
				for range tc.second {
					p.release("B", tc.size)
				}
				assertProducerEmpty(t, &p)
			})
		}
	}
}

func TestRouteWarnsOnlyForImplicitLocal(t *testing.T) {
	t.Setenv("CLUSTER_REGION", "cn-east-1")
	t.Setenv("WORB_KAFKA_TOPIC", "events")
	var logs bytes.Buffer
	defer log.SetOutput(log.Writer())
	log.SetOutput(&logs)
	for _, env := range []string{"", "  ", "local"} {
		t.Setenv("APP_ENV", env)
		logs.Reset()
		got, err := RouteFromEnv()
		if err != nil || got.Env != "local" || got.Topic != "events" {
			t.Fatalf("env=%q route=%+v err=%v", env, got, err)
		}
		if strings.Contains(logs.String(), "WARNING: APP_ENV") != (env != "local") {
			t.Errorf("env=%q logs=%s", env, logs.String())
		}
	}
}

func TestRouteFromEnv(t *testing.T) {
	t.Setenv("WORB_KAFKA_TOPIC", "")
	if err := os.Unsetenv("WORB_KAFKA_TOPIC"); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ env, cluster, want string }{
		{"prod", "cn-east-1", "worb_events_topic_cn-east-1"},
		{"pre", "cn-east-1", "worb_events_topic_pre_cn-east-1"},
		{"pre2", "us-west-2", "worb_events_topic_pre2_us-west-2"},
		{"local", "cn-east-1", "worb_events_topic_local_cn-east-1"},
		{"prod", "cn-east-1/bad", ""},
		{"pre x", "cn-east-1", ""},
		{"prod", strings.Repeat("a", 249), ""},
	} {
		t.Setenv("APP_ENV", tc.env)
		t.Setenv("CLUSTER_REGION", tc.cluster)
		got, err := RouteFromEnv()
		if tc.want == "" {
			if err == nil {
				t.Fatalf("accepted invalid route: %+v", got)
			}
			continue
		}
		if err != nil || got != (Route{Env: tc.env, Cluster: tc.cluster, Topic: tc.want}) {
			t.Fatalf("%+v: route=%+v, err=%v", tc, got, err)
		}
	}
}

func TestPingRespectsDeadlineDuringHandshake(t *testing.T) {
	client, stalled := net.Pipe()
	c, err := kgo.NewClient(kgo.Dialer(func(context.Context, string, string) (net.Conn, error) {
		return client, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	p := &Producer{client: c}
	defer p.Close()
	defer stalled.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- p.Ping(ctx) }()
	select {
	case err := <-result:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected deadline error, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("broker handshake blocked the startup probe beyond its deadline")
	}
}

func TestProducerRunIsolation(t *testing.T) {
	defer log.SetOutput(log.Writer())
	log.SetOutput(io.Discard)
	for _, tc := range []struct {
		name                string
		size, first, second int
	}{{"bytes", 512 << 10, 31, 1}, {"count", 64, 1008, 16}} {
		t.Run(tc.name, func(t *testing.T) {
			d := &pausedDeliveries{resume: make(chan struct{})}
			cl, err := kgo.NewClient(kgo.MaxBufferedBytes(1), kgo.WithHooks(d))
			if err != nil {
				t.Fatal(err)
			}
			p := &Producer{client: cl, route: Route{Topic: "events"}}
			defer func() { close(d.resume); p.Close(); assertProducerEmpty(t, p) }()
			value := make([]byte, tc.size-1)
			for range tc.first + 1 {
				p.Publish(Message{Key: "A", Value: value})
			}
			if d.submitted.Load() != int64(tc.first) || p.Stats().Dropped != 1 {
				t.Fatalf("A submitted=%d drops=%d", d.submitted.Load(), p.Stats().Dropped)
			}
			for range tc.second {
				p.Publish(Message{Key: "B", Value: value})
			}
			p.Publish(Message{Key: "C", Value: value})
			if d.submitted.Load() != int64(tc.first+tc.second) || p.Stats().Dropped != 2 {
				t.Fatalf("combined submitted=%d drops=%d", d.submitted.Load(), p.Stats().Dropped)
			}
		})
	}
}
