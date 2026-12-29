package filestream

import (
	"context"
	"encoding/json"
	"log"
	"slices"
	"sync"
	"sync/atomic"
	"time"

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
)

type requestSnapshot struct {
	receivedAt time.Time
	userUID    string
	authSource string
	project    *store.Project
	run        *store.Run
	complete   bool
	metadata   map[string]any
}

func (s *requestSnapshot) inputBytes() int {
	r, p := s.run, s.project
	size := len(s.userUID) + len(s.authSource) + len(p.ID) + len(p.Name)
	size += len(r.ID) + len(r.Name) + cap(r.Config)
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
	filename string
	file     fileStreamFile
	size     int
	onTrim   func(records, fields int)
	stop     <-chan struct{}
}

type runUsage struct {
	waiting int
	bytes   int
}

type Hook struct {
	usage          map[string]runUsage
	stop           chan struct{}
	done           chan struct{}
	route          kafka.Route
	publish        func(kafka.Message)
	queue          []batchJob
	busy           map[string]bool
	ready          *sync.Cond
	workers        sync.WaitGroup
	mu             sync.Mutex
	closed         bool
	bytes          int
	trimmedRecords uint64
	trimmedFields  uint64
	dropped        atomic.Uint64
	invalidMetrics atomic.Uint64
}

func NewHook(route kafka.Route, publish func(kafka.Message)) *Hook {
	h := &Hook{
		route: route, publish: publish,
		usage: make(map[string]runUsage), stop: make(chan struct{}), done: make(chan struct{}),
		queue: make([]batchJob, 0, hookQueueSize), busy: make(map[string]bool),
	}
	h.ready = sync.NewCond(&h.mu)
	h.workers.Add(hookWorkers + 1)
	go h.process(true)
	for range hookWorkers {
		go h.process(false)
	}
	return h
}

func (h *Hook) enqueue(snapshot *requestSnapshot, filename string, file fileStreamFile) {
	s := *snapshot
	s.run = &store.Run{ID: snapshot.run.ID, Name: snapshot.run.Name, Config: snapshot.run.Config}
	s.project = &store.Project{ID: snapshot.project.ID, Name: snapshot.project.Name}
	size := s.inputBytes() + len(filename) + 16*cap(file.Content)
	for _, line := range file.Content {
		size += len(line)
	}
	h.mu.Lock()
	u := h.usage[s.run.ID]
	var reason string
	switch {
	case h.closed:
		reason = "closing"
	case len(h.queue) >= cap(h.queue) || h.bytes+size > hookBufferBytes:
		reason = "buffer full"
	case u.waiting >= hookRunSlots:
		reason = "queue slots reserved for other runs"
	case u.bytes+size > hookRunBytes:
		reason = "buffer space reserved for other runs"
	default:
		u.waiting++
		u.bytes += size
		h.usage[s.run.ID] = u
		h.bytes += size
		h.queue = append(h.queue, batchJob{
			requestSnapshot: &s, filename: filename, file: file, size: size, onTrim: h.countTrim, stop: h.stop,
		})
		if u.waiting == 1 && !h.busy[s.run.ID] {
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
			if h.busy[id] || skipped[id] {
				continue
			}
			if smallOnly && job.size > hookSmallBatch {
				skipped[id] = true
				continue
			}
			h.busy[id] = true
			u := h.usage[id]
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
	u.bytes -= job.size
	if u.bytes == 0 {
		delete(h.usage, id)
	} else {
		h.usage[id] = u
	}
	h.bytes -= job.size
}

func (h *Hook) process(smallOnly bool) {
	defer h.workers.Done()
	for {
		job, ok := h.next(smallOnly)
		if !ok {
			return
		}
		if err := job.emit(h.route, h.publish, h.drop); err == context.Canceled {
			h.drop("shutdown timeout")
		} else if err != nil {
			h.drop("encoding failed")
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
