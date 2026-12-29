package server

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/sarna/worb/internal/alert"
	"github.com/sarna/worb/internal/kafka"
)

type kafkaTotals struct {
	kafka.Stats
	truncatedRecords uint64
	truncatedFields  uint64
}

type kafkaMonitor struct {
	last             kafkaTotals
	nextAlert        time.Time
	nextTrimAlert    time.Time
	reportLoss       bool
	reportTrim       bool
	backlogExhausted bool
}

func (m *kafkaMonitor) needsAlert(now time.Time, stats kafkaTotals, backlog bool) bool {
	if !backlog {
		m.backlogExhausted = false
	}
	loss := stats.Failed > m.last.Failed || stats.Unknown > m.last.Unknown || stats.Dropped > m.last.Dropped
	m.reportLoss = !now.Before(m.nextAlert) && (loss || backlog && !m.backlogExhausted)
	m.reportTrim = !now.Before(m.nextTrimAlert) && stats.truncatedFields > m.last.truncatedFields
	if m.reportLoss {
		m.last.Stats = stats.Stats
	}
	if m.reportTrim {
		m.last.truncatedFields = stats.truncatedFields
	}
	return m.reportLoss || m.reportTrim
}

func (m *kafkaMonitor) notify(ctx context.Context, notifier alert.Notifier, msg string, backlog bool, delay time.Duration) {
	const maxAttempts = 3
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if ctx.Err() != nil {
			return
		}
		err := notifier.Notify(ctx, msg)
		if err == nil {
			next := time.Now().Add(10 * time.Minute)
			if m.reportLoss {
				m.nextAlert = next
				m.backlogExhausted = false
			}
			if m.reportTrim {
				m.nextTrimAlert = next
			}
			return
		}
		log.Printf("kafka: alert failed attempt=%d/%d error_type=%T", attempt, maxAttempts, err)
		if attempt == maxAttempts {
			if m.reportLoss {
				m.backlogExhausted = backlog
			}
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
			delay *= 2
		}
	}
}

func (s *Server) monitorKafka(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	route := s.producer.Route()
	var monitor kafkaMonitor
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			stats := kafkaTotals{Stats: s.producer.Stats()}
			stats.truncatedRecords, stats.truncatedFields = s.hook.Truncated()
			invalidMetrics := s.hook.InvalidMetrics()
			stats.Dropped += s.hook.Dropped()
			backlog := s.hook.Backlogged() || s.producer.Backlogged()
			if !monitor.needsAlert(now, stats, backlog) {
				continue
			}
			msg := fmt.Sprintf("worb Kafka delivery alert env=%s cluster=%s topic=%s backlog=%t totals: sent=%d failed=%d unknown=%d dropped=%d invalid_metrics=%d truncated_records=%d truncated_fields=%d",
				route.Env, route.Cluster, route.Topic, backlog, stats.Delivered, stats.Failed, stats.Unknown, stats.Dropped, invalidMetrics,
				stats.truncatedRecords, stats.truncatedFields)
			log.Print(msg)
			monitor.notify(ctx, s.alerts, msg, backlog, time.Second)
		}
	}
}
