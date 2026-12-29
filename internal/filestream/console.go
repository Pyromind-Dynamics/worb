package filestream

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"strings"

	"github.com/sarna/worb/internal/kafka"
)

type consoleBatch struct {
	job     batchJob
	route   kafka.Route
	ids     []string
	omitted []bool
}

type consoleRow struct {
	Line      string   `json:"line"`
	LineNum   int      `json:"line_num"`
	RecordID  string   `json:"record_id"`
	Truncated bool     `json:"truncated,omitempty"`
	Fields    []string `json:"truncated_fields,omitempty"`
}

func (j batchJob) prepareLogs(route kafka.Route) (preparedRecords, error) {
	lines := j.file.Content
	logs := &consoleBatch{job: j, route: route, omitted: make([]bool, len(lines))}
	p := preparedRecords{logs: logs, stop: j.stop}
	const overhead = len(omittedJSON) + len(truncationPrefix) + len(`"line"`) + 1
	for i, line := range lines {
		select {
		case <-j.stop:
			return preparedRecords{}, context.Canceled
		default:
		}
		if strings.TrimSpace(line) == "" {
			continue
		}
		p.count++
		if len(line)+2 <= overhead {
			encoded, _ := json.Marshal(line)
			if len(encoded) <= overhead {
				continue
			}
		}
		p.fields = append(p.fields, largeField{size: len(line), value: i})
	}
	return p, nil
}

func (b *consoleBatch) write(w *gzip.Writer, buf *bytes.Buffer, limit int) error {
	if _, err := w.Write([]byte{'['}); err != nil {
		return err
	}
	encoder := json.NewEncoder(w)
	truncated := []string{"line"}
	var row consoleRow
	n := 0
	for i, line := range b.job.file.Content {
		select {
		case <-b.job.stop:
			return context.Canceled
		default:
		}
		if strings.TrimSpace(line) == "" {
			continue
		}
		if n > 0 {
			if _, err := w.Write([]byte{','}); err != nil {
				return err
			}
		}
		num := b.job.file.Offset + i
		if n == len(b.ids) {
			b.ids = append(b.ids, b.job.recordID(b.route.Env, b.route.Cluster, num, line))
		}
		row = consoleRow{Line: line, LineNum: num, RecordID: b.ids[n]}
		if b.omitted[i] {
			row.Line, row.Truncated, row.Fields = "[Omit]", true, truncated
		}
		if err := encoder.Encode(&row); err != nil {
			return err
		}
		if buf.Len() > limit {
			return nil
		}
		n++
	}
	_, err := w.Write([]byte{']'})
	return err
}
