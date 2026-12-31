package filestream

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"log"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/golang-lru/v2"
	"github.com/sarna/worb/internal/kafka"
	"github.com/sarna/worb/internal/store"
)

const (
	hookBufferBytes   = 16 << 20
	hookWorkers       = 4
	hookQueueSize     = 256
	hookReservedSlots = 16
	hookReservedBytes = 512 << 10
	hookRunSlots      = hookQueueSize - hookReservedSlots
	hookRunBytes      = hookBufferBytes - hookReservedBytes
	hookSmallBatch    = 64 << 10
	hookDrainTimeout  = 5 * time.Second
	hookConfigWait    = 30 * time.Second
)

type requestSnapshot struct {
	receivedAt    time.Time
	configVersion uint64
	userUID       string
	authSource    string
	project       *store.Project
	run           *store.Run
	complete      bool
	metadata      map[string]any
	config        runConfig
	source        *configSource
}

func (s *requestSnapshot) inputBytes() int {
	r, p := s.run, s.project
	size := len(s.userUID) + len(s.authSource) + len(p.ID) + len(p.Name)
	size += len(r.ID) + len(r.Name) + s.config.bytes()
	const entryOverhead = 64
	for key, value := range s.metadata {
		size += len(key) + entryOverhead
		switch v := value.(type) {
		case string:
			size += len(v)
		case json.RawMessage:
			size += cap(v)
		}
	}
	return size
}

type batchJob struct {
	*requestSnapshot
	filename   string
	file       fileStreamFile
	size       int
	onTrim     func(records, fields int)
	stop       <-chan struct{}
	backfilled bool
}

type runUsage struct {
	waiting       int
	bytes         int
	timer         *time.Timer
	lookup        configLookup
	cancel        context.CancelFunc
	backfill      *configNotice
	backfillBytes int
	backfillRefs  int
}

type Hook struct {
	usage           map[string]runUsage
	configVersion   atomic.Uint64
	recent          *lru.Cache[string, configNotice]
	timeouts        *lru.Cache[[sha256.Size]byte, struct{}]
	projections     *lru.Cache[[sha256.Size]byte, runConfig]
	projectionBytes int
	lookupReady     *sync.Cond
	lookupFailures  uint64
	nextLookupLog   time.Time
	configWait      time.Duration
	configFields    configFields
	stop            chan struct{}
	done            chan struct{}
	route           kafka.Route
	publish         func(kafka.Message)
	queue           []batchJob
	busy            map[string]bool
	ready           *sync.Cond
	workers         sync.WaitGroup
	mu              sync.Mutex
	closed          bool
	bytes           int
	trimmedRecords  uint64
	trimmedFields   uint64
	dropped         atomic.Uint64
	invalidMetrics  atomic.Uint64
	encodeFailures  atomic.Uint64
}

func NewHook(route kafka.Route, publish func(kafka.Message)) *Hook {
	return newHook(route, publish, hookConfigWait)
}

func newHook(route kafka.Route, publish func(kafka.Message), wait time.Duration) *Hook {
	h := &Hook{
		route: route, publish: publish,
		configWait: wait, configFields: configFieldsFromEnv(),
		usage: make(map[string]runUsage), stop: make(chan struct{}), done: make(chan struct{}),
		queue: make([]batchJob, 0, hookQueueSize), busy: make(map[string]bool),
	}
	h.ready = sync.NewCond(&h.mu)
	h.initConfigCache()
	h.lookupReady = sync.NewCond(&h.mu)
	h.workers.Add(hookWorkers + 1 + configReaders)
	for range configReaders {
		go h.readConfigs()
	}
	go h.process(true)
	for range hookWorkers {
		go h.process(false)
	}
	return h
}

func (h *Hook) enqueue(snapshot *requestSnapshot, filename string, file fileStreamFile) {
	s := *snapshot
	s.run = &store.Run{ID: snapshot.run.ID, Name: snapshot.run.Name}
	if s.config == nil {
		s.config = h.projectConfig(snapshot.run.Config)
	}
	s.project = &store.Project{ID: snapshot.project.ID, Name: snapshot.project.Name}
	size := s.inputBytes() + len(filename) + 16*cap(file.Content)
	for _, line := range file.Content {
		size += len(line)
	}
	h.mu.Lock()
	id := s.run.ID
	u := h.usage[id]
	reserve := 0
	shared := false
	if len(s.config) > 0 && u.timer != nil {
		h.resolveConfigLocked(id, h.newConfigNotice(s.config))
		u = h.usage[id]
	} else if !h.closed && h.configWait > 0 && len(s.config) == 0 && u.timer == nil {
		notice, known := h.recent.Get(id)
		switch {
		case u.backfill != nil && s.configVersion < u.backfill.version && notice.version <= u.backfill.version:
			s.config = u.backfill.config
			shared = true
		case s.source != nil && s.source.resolved != nil:
			s.config = s.source.resolved
		case known && s.configVersion < notice.version:
			s.config = notice.config
		case !known && u.bytes == 0 && h.shouldWait(snapshot.run):
			reserve = configReserve
		}
		if !shared {
			size += s.config.bytes()
		}
	}
	var reason string
	switch {
	case h.closed:
		reason = "closing"
	case len(h.queue) >= cap(h.queue) || h.bytes+size+reserve > hookBufferBytes:
		reason = "buffer full"
	case u.waiting >= hookRunSlots:
		reason = "queue slots reserved for other runs"
	case u.bytes+size+reserve > hookRunBytes:
		reason = "buffer space reserved for other runs"
	default:
		if reserve > 0 {
			u.timer = h.startConfigWait(id)
			if s.source != nil {
				u.lookup = s.source.lookup
				h.lookupReady.Signal()
			}
		}
		if shared {
			u.backfillRefs++
		}
		if u.timer == nil && s.source != nil {
			s.source.resolved = s.config
			s.source = nil
		}
		u.waiting++
		u.bytes += size + reserve
		h.usage[id] = u
		h.bytes += size + reserve
		h.queue = append(h.queue, batchJob{
			requestSnapshot: &s, filename: filename, file: file, size: size, backfilled: shared, onTrim: h.countTrim, stop: h.stop,
		})
		if u.timer == nil && u.waiting == 1 && !h.busy[id] {
			h.ready.Broadcast()
		}
		h.mu.Unlock()
		return
	}
	h.mu.Unlock()
	h.drop(reason)
}

func (h *Hook) next(smallOnly bool) (batchJob, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for !h.closed || len(h.queue) > 0 {
		skipped := make(map[string]bool)
		for i, job := range h.queue {
			id := job.run.ID
			u := h.usage[id]
			if h.busy[id] || skipped[id] || u.timer != nil {
				continue
			}
			size := job.size
			if job.backfilled {
				size += u.backfillBytes
			}
			if smallOnly && size > hookSmallBatch {
				skipped[id] = true
				continue
			}
			h.busy[id] = true
			u.waiting--
			h.usage[id] = u
			h.queue = slices.Delete(h.queue, i, i+1)
			return job, true
		}
		h.ready.Wait()
	}
	return batchJob{}, false
}

func (h *Hook) release(job batchJob) {
	id := job.run.ID
	u := h.usage[id]
	size := job.size
	if job.backfilled {
		u.backfillRefs--
		if u.backfillRefs == 0 {
			size += u.backfillBytes
			u.backfillBytes = 0
			u.backfill = nil
		}
	}
	u.bytes -= size
	h.bytes -= size
	if u.bytes == 0 {
		delete(h.usage, id)
	} else {
		h.usage[id] = u
	}
}

func (h *Hook) process(smallOnly bool) {
	defer h.workers.Done()
	for {
		job, ok := h.next(smallOnly)
		if !ok {
			return
		}
		if err := job.emit(h.route, h.publish, h.drop); err != nil {
			h.dropEmitError(job, err)
		}
		h.mu.Lock()
		delete(h.busy, job.run.ID)
		h.release(job)
		if h.closed || h.usage[job.run.ID].waiting > 0 {
			h.ready.Broadcast()
		}
		h.mu.Unlock()
	}
}

func (h *Hook) dropEmitError(job batchJob, err error) {
	if errors.Is(err, context.Canceled) {
		h.drop("shutdown timeout")
		return
	}
	total := h.dropped.Add(1)
	n := h.encodeFailures.Add(1)
	if n == 1 || n%100 == 0 {
		log.Printf("filestream: event dropped (encoding failed), topic=%s run_id=%.128q file=%.128q error_type=%T encoding_failures=%d dropped=%d",
			h.route.Topic, job.run.ID, job.filename, err, n, total)
	}
}

func (h *Hook) drop(reason string) {
	total := h.dropped.Add(1)
	n := total
	if reason == invalidMetricReason {
		n = h.invalidMetrics.Add(1)
	}
	if n == 1 || n%100 == 0 {
		log.Printf("filestream: event dropped (%s), topic=%s dropped=%d invalid_metrics=%d", reason, h.route.Topic, total, h.InvalidMetrics())
	}
}

func (h *Hook) Dropped() uint64 { return h.dropped.Load() }

func (h *Hook) InvalidMetrics() uint64 { return h.invalidMetrics.Load() }

func (h *Hook) ConfigLookupFailures() uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.lookupFailures
}

func (h *Hook) countTrim(records, fields int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.trimmedRecords += uint64(records)
	h.trimmedFields += uint64(fields)
}

func (h *Hook) Truncated() (records, fields uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.trimmedRecords, h.trimmedFields
}

func (h *Hook) Backlogged() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, u := range h.usage {
		if u.waiting*5 >= hookRunSlots*4 || u.bytes*5 >= hookRunBytes*4 {
			return true
		}
	}
	return len(h.queue)*5 >= cap(h.queue)*4 || h.bytes*5 >= hookBufferBytes*4
}

func (h *Hook) Close() {
	if h == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), hookDrainTimeout)
	defer cancel()
	h.drain(ctx)
}

func (h *Hook) drain(ctx context.Context) {
	h.mu.Lock()
	if !h.closed {
		h.closed = true
		for id, u := range h.usage {
			if u.timer != nil {
				h.resolveConfigLocked(id, configNotice{})
			}
		}
		h.recent.Purge()
		h.timeouts.Purge()
		h.projections.Purge()
		h.projectionBytes = 0
		h.lookupReady.Broadcast()
		h.ready.Broadcast()
		go func() {
			h.workers.Wait()
			close(h.done)
		}()
	}
	h.mu.Unlock()
	select {
	case <-h.done:
		return
	case <-h.stop:
		return
	case <-ctx.Done():
	}
	h.mu.Lock()
	select {
	case <-h.stop:
		h.mu.Unlock()
		return
	default:
		close(h.stop)
	}
	n := len(h.queue)
	for _, job := range h.queue {
		u := h.usage[job.run.ID]
		u.waiting--
		h.usage[job.run.ID] = u
		h.release(job)
	}
	clear(h.queue)
	h.queue = h.queue[:0]
	total := h.dropped.Add(uint64(n))
	h.ready.Broadcast()
	h.mu.Unlock()
	log.Printf("filestream: shutdown timeout topic=%s discarded_queued=%d dropped=%d", h.route.Topic, n, total)
}
