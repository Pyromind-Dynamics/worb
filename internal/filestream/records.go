package filestream

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/sarna/worb/internal/kafka"
)

const (
	recordChunkBytes = 16 << 10
	omittedJSON      = `"[Omit]"`
	truncationPrefix = `,"truncated":true,"truncated_fields":[`
)

var recordWriters = sync.Pool{New: func() any { return gzip.NewWriter(io.Discard) }}

type eventBatch struct {
	Count   int           `json:"record_count"`
	Records packedRecords `json:"records"`
}

type packedRecords struct {
	Encoding string `json:"encoding"`
	Payload  []byte `json:"payload"`
}

type preparedRecords struct {
	count          int
	parts          [][]byte
	logs           *consoleBatch
	fields         []largeField
	compressed     bytes.Buffer
	stop           <-chan struct{}
	trimmedRecords int
	trimmedFields  int
}

type largeField struct {
	size          int
	value, marker int
	label         []byte
}

type metricValue struct {
	name, value []byte
	trimSize    int
}

func (j batchJob) prepareRecords(route kafka.Route, drop func(string)) (preparedRecords, error) {
	if j.filename == "output.log" {
		return j.prepareLogs(route)
	}
	p := preparedRecords{parts: [][]byte{[]byte{'['}}, stop: j.stop}
	row := make([]metricValue, 0, 8)
	for i, line := range j.file.Content {
		select {
		case <-j.stop:
			return preparedRecords{}, context.Canceled
		default:
		}
		if strings.TrimSpace(line) == "" {
			continue
		}
		n := j.file.Offset + i
		record := j.recordFields(n, line)
		if record == nil {
			drop(invalidMetricReason)
			continue
		}
		record["record_id"] = j.recordID(route.Env, route.Cluster, n, line)
		metrics := record["metrics"].(map[string]json.RawMessage)
		delete(record, "metrics")
		row = slices.Grow(row[:0], len(metrics))[:len(metrics)]
		p.startRecord()
		if err := p.appendMetrics(record, metrics, row); err != nil {
			return preparedRecords{}, err
		}
		clear(row)
	}
	p.write("]")
	return p, nil
}

func (p *preparedRecords) startRecord() {
	if p.count > 0 {
		if len(p.parts[len(p.parts)-1]) >= recordChunkBytes {
			p.parts = append(p.parts, make([]byte, 0, recordChunkBytes+512))
		}
		p.write(",")
	}
	p.count++
}

func (p *preparedRecords) write(s string) {
	i := len(p.parts) - 1
	p.parts[i] = append(p.parts[i], s...)
}

func (p *preparedRecords) slot(value []byte) int {
	i := len(p.parts)
	p.parts = append(p.parts, value, nil)
	return i
}

func largerFirst(a, b largeField) int {
	if a.size != b.size {
		return b.size - a.size
	}
	return a.value - b.value
}

func (p *preparedRecords) appendMetrics(record map[string]any, metrics map[string]json.RawMessage, row []metricValue) error {
	base, err := json.Marshal(record)
	if err != nil {
		return err
	}
	p.write(string(base[:len(base)-1]))
	p.write(`,"metrics":{`)
	savings := 0
	for i, key := range slices.Sorted(maps.Keys(metrics)) {
		name, _ := json.Marshal(key)
		value, err := json.Marshal(metrics[key])
		if err != nil {
			return err
		}
		field := metricValue{name: name, value: value}
		if gain := len(value) - len(omittedJSON) - len(name) - 1; gain > 0 {
			savings += gain
			field.trimSize = len(metrics[key])
		}
		row[i] = field
	}
	first := len(p.fields)
	for i, field := range row {
		if i > 0 {
			p.write(",")
		}
		p.write(string(field.name))
		p.write(":")
		if savings > len(truncationPrefix) && field.trimSize > 0 {
			p.fields = append(p.fields, largeField{size: field.trimSize, value: p.slot(field.value), label: field.name})
		} else {
			p.write(string(field.value))
		}
	}
	p.write("}")
	if len(p.fields) > first {
		marker := p.slot(nil)
		for i := first; i < len(p.fields); i++ {
			p.fields[i].marker = marker
		}
	}
	p.write("}\n")
	return nil
}

func (p *preparedRecords) omit(f largeField) {
	if p.logs != nil {
		p.logs.omitted[f.value] = true
		p.trimmedFields++
		p.trimmedRecords++
		return
	}
	marker := p.parts[f.marker]
	if len(marker) == 0 {
		marker = append(marker, truncationPrefix...)
		p.trimmedRecords++
	} else {
		marker[len(marker)-1] = ','
	}
	p.parts[f.marker] = append(append(marker, f.label...), ']')
	p.parts[f.value] = []byte(omittedJSON)
	p.trimmedFields++
}

func (p *preparedRecords) gzip(limit int) ([]byte, error) {
	buf := &p.compressed
	buf.Reset()
	w := recordWriters.Get().(*gzip.Writer)
	w.Reset(buf)
	defer func() {
		w.Reset(io.Discard)
		recordWriters.Put(w)
	}()
	if p.logs != nil {
		if err := p.logs.write(w, buf, limit); err != nil {
			return nil, err
		}
		if buf.Len() > limit {
			return nil, nil
		}
	} else {
		for _, part := range p.parts {
			select {
			case <-p.stop:
				return nil, context.Canceled
			default:
			}
			if len(part) == 0 {
				continue
			}
			if _, err := w.Write(part); err != nil {
				return nil, err
			}
			if buf.Len() > limit {
				return nil, nil
			}
		}
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	if buf.Len() > limit {
		return nil, nil
	}
	payload := buf.Bytes()
	p.compressed = bytes.Buffer{}
	return payload, nil
}

func (p *preparedRecords) fit(budget int) ([]byte, error) {
	if budget < 4 {
		return nil, nil
	}
	limit := budget / 4 * 3
	payload, err := p.gzip(limit)
	if err != nil || payload != nil || len(p.fields) == 0 {
		return payload, err
	}
	slices.SortFunc(p.fields, largerFirst)

	const exact = 8
	const refinements = 10
	var originals [][]byte
	for low := 0; low < len(p.fields); {
		high := low + 1
		if low >= exact {
			high = min(2*low, len(p.fields))
		}
		for _, f := range p.fields[low:high] {
			if p.logs == nil {
				originals = append(originals, p.parts[f.value])
			}
			p.omit(f)
		}
		payload, err = p.gzip(limit)
		if err != nil {
			return nil, err
		}
		if payload == nil {
			low = high
			continue
		}
		for range refinements {
			if high-low <= 1 {
				break
			}
			mid := low + (high-low)/2
			p.setPrefix(originals, mid)
			probe, err := p.gzip(limit)
			if err != nil {
				return nil, err
			}
			if probe != nil {
				p.compressed = *bytes.NewBuffer(payload[:0])
				payload, high = probe, mid
			} else {
				low = mid
			}
		}
		if p.trimmedFields != high {
			p.setPrefix(originals, high)
		}
		return payload, nil
	}
	return nil, nil
}

func (p *preparedRecords) setPrefix(originals [][]byte, n int) {
	for i, f := range p.fields[:p.trimmedFields] {
		if p.logs != nil {
			p.logs.omitted[f.value] = false
		} else {
			p.parts[f.value] = originals[i]
			p.parts[f.marker] = p.parts[f.marker][:0]
		}
	}
	p.trimmedRecords, p.trimmedFields = 0, 0
	for _, f := range p.fields[:n] {
		p.omit(f)
	}
}
