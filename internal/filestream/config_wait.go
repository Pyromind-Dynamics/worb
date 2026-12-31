package filestream

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"log"
	"os"
	"strings"
	"time"

	"github.com/hashicorp/golang-lru/v2"
	"github.com/sarna/worb/internal/store"
)

const (
	noticeIDLimit     = 128
	configReserve     = 1024
	projectionBudget  = hookQueueSize * configReserve
	configReaders     = 2
	lookupLogInterval = 30 * time.Second
	timeoutHistory    = 4096
)

type runConfig map[string]json.RawMessage

type configFields map[string]struct{}

func configFieldsFromEnv() configFields {
	fields := make(configFields)
	for name := range strings.SplitSeq(os.Getenv("WORB_KAFKA_CONFIG_FIELDS"), ",") {
		if key := strings.TrimSpace(name); key != "" {
			fields[key] = struct{}{}
		}
	}
	if len(fields) == 0 {
		return configFields{
			"save_strategy": {}, "save_steps": {}, "eval_strategy": {},
			"eval_steps": {}, "logging_steps": {}, "max_steps": {},
		}
	}
	return fields
}

func (c runConfig) bytes() int {
	n := 0
	for k, v := range c {
		n += len(k) + cap(v) + 64
	}
	return n
}

type configNotice struct {
	version uint64
	config  runConfig
}

func (h *Hook) newConfigNotice(config runConfig) configNotice {
	return configNotice{version: h.configVersion.Add(1), config: config}
}

type configLookup func(context.Context, string) (json.RawMessage, error)

type configSource struct {
	lookup   configLookup
	resolved runConfig
}

func (h *Hook) initConfigCache() {
	h.recent, _ = lru.New[string, configNotice](hookQueueSize)
	h.timeouts, _ = lru.New[[sha256.Size]byte, struct{}](timeoutHistory)
	h.projections, _ = lru.New[[sha256.Size]byte, runConfig](hookQueueSize)
}

func (h *Hook) shouldWait(run *store.Run) bool {
	ownHistory := run.ReceivedHistoryCount > 0 || (run.HistoryLineCount > 0 && run.ForkRunID == nil)
	if ownHistory || run.EventsLineCount > 0 || run.LogLineCount > 0 {
		return false
	}
	_, expired := h.timeouts.Get(sha256.Sum256([]byte(run.ID)))
	return !expired
}

func (h *Hook) projectConfig(raw json.RawMessage) runConfig {
	if len(raw) == 0 || bytes.Equal(raw, []byte("{}")) {
		return runConfig{}
	}
	if h.projections == nil {
		return h.configFields.project(raw)
	}
	digest := sha256.Sum256(raw)
	if config, ok := h.projections.Get(digest); ok {
		return config
	}
	config := h.configFields.project(raw)
	size := config.bytes()
	if size > projectionBudget {
		return config
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return config
	}
	if cached, ok := h.projections.Get(digest); ok {
		return cached
	}
	for h.projections.Len() >= hookQueueSize || h.projectionBytes+size > projectionBudget {
		_, old, _ := h.projections.RemoveOldest()
		h.projectionBytes -= old.bytes()
	}
	h.projections.Add(digest, config)
	h.projectionBytes += size
	return config
}

func (h *Hook) RunConfigUpdated(run *store.Run) {
	config := h.projectConfig(run.Config)
	if len(config) == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	notice := h.newConfigNotice(config)
	if len(run.ID) <= noticeIDLimit && config.bytes() <= configReserve {
		h.recent.Add(run.ID, notice)
	} else {
		h.recent.Remove(run.ID)
	}
	h.resolveConfigLocked(run.ID, notice)
}

func (h *Hook) startConfigWait(id string) *time.Timer {
	var timer *time.Timer
	timer = time.AfterFunc(h.configWait, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.usage[id].timer != timer {
			return
		}
		h.timeouts.Add(sha256.Sum256([]byte(id)), struct{}{})
		h.resolveConfigLocked(id, configNotice{})
	})
	return timer
}

func (h *Hook) recordLookupFailure(now time.Time, id string, err error) {
	h.mu.Lock()
	h.lookupFailures++
	count := h.lookupFailures
	if now.Before(h.nextLookupLog) {
		h.mu.Unlock()
		return
	}
	h.nextLookupLog = now.Add(lookupLogInterval)
	h.mu.Unlock()
	log.Printf("filestream: config lookup failed run_id=%.128q error_type=%T config_lookup_failures=%d", id, err, count)
}

func (h *Hook) readConfigs() {
	defer h.workers.Done()
	h.mu.Lock()
	defer h.mu.Unlock()
	for !h.closed {
		var id string
		var u runUsage
		for i := range h.queue {
			id = h.queue[i].run.ID
			u = h.usage[id]
			if u.lookup != nil {
				break
			}
		}
		if u.lookup == nil {
			h.lookupReady.Wait()
			continue
		}
		lookup := u.lookup
		ctx, cancel := context.WithCancel(context.Background())
		u.lookup, u.cancel = nil, cancel
		h.usage[id] = u
		h.mu.Unlock()
		raw, err := lookup(ctx, id)
		var config runConfig
		if ctx.Err() == nil {
			if err == nil {
				config = h.projectConfig(raw)
			} else if !errors.Is(err, context.Canceled) {
				h.recordLookupFailure(time.Now(), id, err)
			}
		}
		cancel()
		h.mu.Lock()
		if current := h.usage[id]; current.timer == u.timer {
			current.cancel = nil
			h.usage[id] = current
			if len(config) > 0 {
				h.resolveConfigLocked(id, h.newConfigNotice(config))
			}
		}
	}
}

func (h *Hook) resolveConfigLocked(id string, notice configNotice) {
	u := h.usage[id]
	if u.timer == nil {
		return
	}
	u.timer.Stop()
	u.timer = nil
	u.lookup = nil
	if u.cancel != nil {
		u.cancel()
		u.cancel = nil
	}
	config := notice.config
	n := config.bytes()
	if u.bytes+n-configReserve > hookRunBytes || h.bytes+n-configReserve > hookBufferBytes {
		n = 0
	} else if n > 0 {
		u.backfill = &notice
		for i := range h.queue {
			job := &h.queue[i]
			if job.run.ID == id {
				job.config = config
				job.backfilled = true
				u.backfillRefs++
				if job.source != nil {
					job.source.resolved = config
					job.source = nil
				}
			}
		}
	}
	u.backfillBytes = n
	u.bytes += n - configReserve
	h.bytes += n - configReserve
	h.usage[id] = u
	if !h.closed {
		h.ready.Broadcast()
	}
}
