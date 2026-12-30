package kafka

import (
	"bytes"
	"context"
	"errors"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	MaxMessageBytes      = 512 << 10
	maxBufferedBytes     = 16 << 20
	maxBufferedRecords   = 1024
	maxRunRecords        = maxBufferedRecords - 16
	maxRunBytes          = maxBufferedBytes - (512 << 10)
	producerCloseTimeout = 5 * time.Second
)

type Message struct {
	ID        string
	EventType string
	Key       string
	Value     []byte
}

type runUsage struct {
	records int
	bytes   int
}

type Producer struct {
	client          *kgo.Client
	route           Route
	close           sync.Once
	mu              sync.Mutex
	submitting      sync.WaitGroup
	drained         chan struct{}
	byRun           map[string]runUsage
	rejections      map[string]uint64
	inFlightRecords int
	inFlightBytes   int
	sent            atomic.Uint64
	failed          atomic.Uint64
	unknown         atomic.Uint64
	dropped         atomic.Uint64
}

func (p *Producer) beginPublish(key string, size int) (reason string, count uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	u := p.byRun[key]
	switch {
	case p.drained != nil:
		reason = "closing"
	case p.inFlightRecords >= maxBufferedRecords:
		reason = "global_record_limit"
	case size > maxBufferedBytes-p.inFlightBytes:
		reason = "global_byte_limit"
	case u.records >= maxRunRecords:
		reason = "run_record_limit"
	case size > maxRunBytes-u.bytes:
		reason = "run_byte_limit"
	}
	if reason != "" {
		if p.rejections == nil {
			p.rejections = make(map[string]uint64)
		}
		p.dropped.Add(1)
		p.rejections[reason]++
		return reason, p.rejections[reason]
	}
	if p.byRun == nil {
		p.byRun = make(map[string]runUsage)
	}
	u.records++
	u.bytes += size
	p.byRun[key] = u
	p.inFlightRecords++
	p.inFlightBytes += size
	p.submitting.Add(1)
	return "", 0
}

func (p *Producer) release(key string, size int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	u := p.byRun[key]
	u.records--
	u.bytes -= size
	if u.records == 0 {
		delete(p.byRun, key)
	} else {
		p.byRun[key] = u
	}
	p.inFlightRecords--
	p.inFlightBytes -= size
	if p.drained != nil && p.inFlightRecords == 0 {
		close(p.drained)
	}
}

type Stats struct {
	Delivered uint64
	Failed    uint64
	Unknown   uint64
	Dropped   uint64
}

func OpenFromEnv() (*Producer, error) {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("WORB_KAFKA_ENABLED"))) {
	case "", "false":
		return nil, nil
	case "true":
	default:
		return nil, errors.New("WORB_KAFKA_ENABLED must be true or false")
	}

	route, err := RouteFromEnv()
	if err != nil {
		return nil, err
	}
	brokers := strings.Split(os.Getenv("KAFKA_BROKERS"), ",")
	for i, broker := range brokers {
		brokers[i] = strings.TrimSpace(broker)
		host, port, err := net.SplitHostPort(brokers[i])
		n, portErr := strconv.ParseUint(port, 10, 16)
		if err != nil || host == "" || strings.ContainsAny(host, "/@?# \t\r\n") || portErr != nil || n == 0 {
			return nil, errors.New("KAFKA_BROKERS must contain comma-separated host:port addresses")
		}
	}
	client, err := kgo.NewClient(
		kgo.ClientID("worb"),
		kgo.SeedBrokers(brokers...),
		kgo.DialTimeout(2*time.Second),
		kgo.RequestTimeoutOverhead(2*time.Second),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.MaxBufferedRecords(maxBufferedRecords),
		kgo.MaxBufferedBytes(maxBufferedBytes),
		kgo.RecordDeliveryTimeout(15*time.Second),
		kgo.RecordRetries(3),
	)
	if err != nil {
		return nil, err
	}
	log.Printf("kafka: producer enabled env=%s cluster=%s topic=%s", route.Env, route.Cluster, route.Topic)
	return &Producer{client: client, route: route}, nil
}

func (p *Producer) Route() Route { return p.route }

func (p *Producer) Ping(ctx context.Context) error {
	result := make(chan error, 1)
	go func() { result <- p.client.Ping(ctx) }()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-result:
		return err
	}
}

func (p *Producer) Publish(m Message) {
	if p == nil {
		return
	}
	if m.Key == "" || len(m.Value) == 0 || len(m.Value) > MaxMessageBytes {
		log.Printf("kafka: outcome=dropped topic=%s message_id=%q reason=invalid_record bytes=%d dropped=%d",
			p.route.Topic, m.ID, len(m.Value), p.dropped.Add(1))
		return
	}
	key := m.Key
	size := len(key) + len(m.Value)
	if reason, count := p.beginPublish(key, size); reason != "" {
		if count == 1 || count%100 == 0 {
			log.Printf("kafka: outcome=dropped topic=%s message_id=%q key=%.128q bytes=%d reason=%s reason_count=%d dropped=%d",
				p.route.Topic, m.ID, key, size, reason, count, p.dropped.Load())
		}
		return
	}
	defer p.submitting.Done()
	record := &kgo.Record{Topic: p.route.Topic, Key: []byte(key), Value: bytes.Clone(m.Value)}
	id, kind, start := m.ID, m.EventType, time.Now()
	p.client.TryProduce(context.Background(), record, func(r *kgo.Record, err error) {
		defer p.release(key, size)
		p.onDelivery(r, err, id, kind, time.Since(start))
	})
}

func (p *Producer) onDelivery(r *kgo.Record, err error, id, kind string, elapsed time.Duration) {
	if err == nil {
		p.sent.Add(1)
		log.Printf("kafka: outcome=sent topic=%s env=%s cluster=%s message_id=%q event_type=%q key=%.128q partition=%d offset=%d send_duration_ms=%d",
			r.Topic, p.route.Env, p.route.Cluster, id, kind, r.Key, r.Partition, r.Offset, elapsed.Milliseconds())
		return
	}
	outcome := "unknown"
	var brokerErr *kerr.Error
	code := int16(0)
	if errors.As(err, &brokerErr) {
		code = brokerErr.Code
	}
	switch {
	case errors.Is(err, kgo.ErrMaxBuffered):
		p.dropped.Add(1)
		outcome = "dropped"
	case errors.Is(err, kerr.ClusterAuthorizationFailed), errors.Is(err, kerr.InvalidTopicException),
		errors.Is(err, kerr.MessageTooLarge), errors.Is(err, kerr.RecordListTooLarge),
		errors.Is(err, kerr.TopicAuthorizationFailed), errors.Is(err, kerr.UnsupportedForMessageFormat):
		p.failed.Add(1)
		outcome = "failed"
	default:
		p.unknown.Add(1)
	}
	log.Printf("kafka: outcome=%s topic=%s env=%s cluster=%s message_id=%q event_type=%q key=%.128q send_duration_ms=%d error_type=%T broker_code=%d",
		outcome, r.Topic, p.route.Env, p.route.Cluster, id, kind, r.Key, elapsed.Milliseconds(), err, code)
}

func (p *Producer) Stats() Stats {
	if p == nil {
		return Stats{}
	}
	return Stats{Delivered: p.sent.Load(), Failed: p.failed.Load(), Unknown: p.unknown.Load(), Dropped: p.dropped.Load()}
}

func (p *Producer) Backlogged() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.inFlightRecords*5 >= maxBufferedRecords*4 || p.inFlightBytes*5 >= maxBufferedBytes*4
}

func (p *Producer) Close() {
	if p == nil {
		return
	}
	p.closeWithin(producerCloseTimeout)
}

func (p *Producer) closeWithin(timeout time.Duration) {
	p.close.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		flushCtx, stopFlush := context.WithTimeout(ctx, timeout*4/5)
		defer stopFlush()
		p.mu.Lock()
		p.drained = make(chan struct{})
		if p.inFlightRecords == 0 {
			close(p.drained)
		}
		p.mu.Unlock()

		closed := make(chan struct{})
		go func() {
			defer close(closed)
			p.submitting.Wait()
			if err := p.client.Flush(flushCtx); err != nil {
				log.Printf("kafka: flush incomplete, buffered=%d", p.client.BufferedProduceRecords())
			}
			p.client.Close()
		}()
		for _, done := range []<-chan struct{}{closed, p.drained} {
			select {
			case <-done:
			case <-ctx.Done():
				p.mu.Lock()
				records, size := p.inFlightRecords, p.inFlightBytes
				p.mu.Unlock()
				log.Printf("kafka: shutdown timeout topic=%s pending_records=%d pending_bytes=%d", p.route.Topic, records, size)
				return
			}
		}
	})
}
