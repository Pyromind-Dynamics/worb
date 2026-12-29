package filestream

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/sarna/worb/internal/kafka"
)

const (
	sourceApp           = "worb"
	invalidMetricReason = "expected a JSON object for metric record"
)

var eventTypes = map[string]string{
	"wandb-history.jsonl": "worb_history_metrics",
	"output.log":          "worb_console_log",
	"wandb-events.jsonl":  "worb_system_metrics",
}

func (j batchJob) emit(route kafka.Route, send func(kafka.Message), drop func(string)) error {
	kind := eventTypes[j.filename]
	if kind == "" {
		return nil
	}
	records, err := j.prepareRecords(route, drop)
	if err != nil || records.count == 0 {
		return err
	}
	batch := eventBatch{Count: records.count, Records: packedRecords{Encoding: "gzip+base64", Payload: []byte{}}}
	id := uuid.NewString()
	envelope := map[string]any{
		"message_id":  id,
		"event_type":  kind,
		"source_app":  sourceApp,
		"env":         route.Env,
		"cluster":     route.Cluster,
		"topic":       route.Topic,
		"timestamp":   strconv.FormatInt(time.Now().Unix(), 10),
		"received_at": j.receivedAt,
		"metadata":    j.metadata,
		"data": map[string]any{
			"schema_version": 1,
			"user_uid":       j.userUID,
			"auth_source":    j.authSource,
			"complete":       j.complete,
			"project": map[string]string{
				"project_id": j.project.ID, "project_name": j.project.Name,
			},
			"run":    map[string]string{"run_id": j.run.ID, "run_name": j.run.Name},
			"config": j.eventConfig(),
			"batch":  &batch,
		},
	}
	empty, err := json.Marshal(envelope)
	if err != nil {
		return err
	}
	batch.Records.Payload, err = records.fit(kafka.MaxMessageBytes - len(empty))
	if err != nil {
		return err
	}
	if batch.Records.Payload == nil {
		drop("batch exceeds 512 KiB after trimming")
		return nil
	}
	value, err := json.Marshal(envelope)
	if err != nil {
		return err
	}
	if len(value) > kafka.MaxMessageBytes {
		drop("batch exceeds 512 KiB after trimming")
		return nil
	}
	select {
	case <-j.stop:
		return context.Canceled
	default:
	}
	send(kafka.Message{ID: id, EventType: kind, Key: j.run.ID, Value: value})
	if records.trimmedFields > 0 && j.onTrim != nil {
		j.onTrim(records.trimmedRecords, records.trimmedFields)
	}
	return nil
}

func (j batchJob) recordFields(lineNum int, line string) map[string]any {
	record := make(map[string]any)
	var metrics map[string]json.RawMessage
	if json.Unmarshal([]byte(line), &metrics) != nil || metrics == nil {
		return nil
	}
	if j.filename == "wandb-history.jsonl" {
		addSteps(record, metrics, lineNum)
	}
	for key := range metrics {
		if strings.HasPrefix(key, "_") {
			delete(metrics, key)
		}
	}
	record["metrics"] = metrics
	record["line_num"] = lineNum
	return record
}

func (j batchJob) recordID(env, cluster string, n int, line string) string {
	task, _ := j.metadata["task_id"].(string)
	node, _ := j.metadata["node_code"].(string)
	scope, _ := json.Marshal([]string{
		sourceApp, env, cluster, j.userUID, j.project.ID, j.run.ID, j.filename, strconv.Itoa(n), task, node,
	})
	digest := sha256.Sum256([]byte(line))
	key := sha256.Sum256(append(scope, digest[:]...))
	return hex.EncodeToString(key[:])
}

func addSteps(record map[string]any, metrics map[string]json.RawMessage, line int) {
	record["wandb_step"] = line
	for _, key := range []string{"_step", "step"} {
		if v := metrics[key]; numeric(v) {
			record["wandb_step"] = v
			break
		}
	}
	record["step"], record["step_source"] = nil, "unknown"
	if v := metrics["train/global_step"]; numeric(v) {
		record["step"], record["step_source"] = v, "train/global_step"
	}
	delete(metrics, "step")
	delete(metrics, "train/global_step")
}

func numeric(raw json.RawMessage) bool {
	return len(raw) > 0 && (raw[0] == '-' || raw[0] >= '0' && raw[0] <= '9')
}

func (s *requestSnapshot) eventConfig() runConfig {
	if s.config != nil {
		return s.config
	}
	return configFieldsFromEnv().project(s.run.Config)
}

func (fields configFields) project(raw json.RawMessage) runConfig {
	var config map[string]json.RawMessage
	out := make(runConfig)
	if len(raw) == 0 {
		return out
	}
	if json.Unmarshal(raw, &config) != nil {
		return out
	}
	for key := range fields {
		field, ok := config[key]
		if !ok {
			continue
		}
		var wrapper map[string]json.RawMessage
		if json.Unmarshal(field, &wrapper) == nil && wrapper["value"] != nil &&
			(len(wrapper) == 1 || len(wrapper) == 2 && wrapper["desc"] != nil) {
			field = wrapper["value"]
		}
		out[key] = field
	}
	return out
}
