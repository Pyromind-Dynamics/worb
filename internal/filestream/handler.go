package filestream

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/sarna/worb/internal/auth"
	"github.com/sarna/worb/internal/store"
)

type Handler struct {
	Store *store.DB
	Hook  *Hook
}

type fileStreamRequest struct {
	Files    map[string]fileStreamFile `json:"files"`
	Offset   map[string]int            `json:"offset"`
	Complete bool                      `json:"complete"`
}

type fileStreamFile struct {
	Offset  int      `json:"offset"`
	Content []string `json:"content"`
}

// ServeHTTP 接收 wandb 指标流，并把数据记到当前 user_id 名下。
// ServeHTTP accepts a wandb file stream and stores it under the current user_id.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	receivedAt := time.Now().UTC()
	var configVersion uint64
	if h.Hook != nil {
		configVersion = h.Hook.configVersion.Load()
	}
	// Agent: 不使用 URL 中的 entity，归属以 context 里的 user_id 为准。
	entity := auth.EntityFromContext(r.Context())
	project := chi.URLParam(r, "project")
	runName := chi.URLParam(r, "run")

	proj, err := h.Store.EnsureProject(entity, project)
	if err != nil {
		http.Error(w, fmt.Sprintf("ensure project: %v", err), http.StatusInternalServerError)
		return
	}

	run, err := h.Store.GetRunByName(proj.ID, runName)
	if err != nil {
		http.Error(w, fmt.Sprintf("find run %s: %v", runName, err), http.StatusNotFound)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return
	}

	var req fileStreamRequest
	if err := json.Unmarshal(body, &req); err != nil {
		// Agent: 解析失败也输出原始 URL 和原始正文，且不写 Authorization。
		logReceivedParams(r, body)
		http.Error(w, fmt.Sprintf("parse body: %v", err), http.StatusBadRequest)
		return
	}
	// Agent: 入库前按收到的字节输出原始 URL 和原始 JSON，不拆字段。
	logReceivedParams(r, body)

	var snapshot *requestSnapshot
	afterWAL := func(filename string, file fileStreamFile) {
		if h.Hook == nil || len(file.Content) == 0 {
			return
		}
		if snapshot == nil {
			snapshot = &requestSnapshot{
				receivedAt: receivedAt, configVersion: configVersion,
				userUID: entity, authSource: auth.SourceFromContext(r.Context()),
				project: proj, run: run, complete: req.Complete, metadata: requestMetadata(r.Header),
				config: h.Hook.projectConfig(run.Config),
			}
			if len(snapshot.config) == 0 {
				snapshot.source = &configSource{lookup: h.Store.GetRunConfig}
			}
		}
		h.Hook.enqueue(snapshot, filename, file)
	}
	for filename, file := range req.Files {
		switch {
		case filename == "wandb-history.jsonl":
			var batch []struct {
				Step int
				Data json.RawMessage
			}
			for i, line := range file.Content {
				if strings.TrimSpace(line) == "" {
					continue
				}
				batch = append(batch, struct {
					Step int
					Data json.RawMessage
				}{Step: file.Offset + i, Data: json.RawMessage(line)})
			}
			if err := h.Store.InsertHistoryBatch(run.ID, batch); err != nil {
				log.Printf("insert history batch: %v", err)
				w.Header().Set("Retry-After", "5")
				http.Error(w, "WAL full", http.StatusServiceUnavailable)
				return
			}
			if len(batch) > 0 {
				afterWAL(filename, file)
				log.Printf("[filestream] history batch: offset=%d lines=%d steps=%d..%d", file.Offset, len(batch), batch[0].Step, batch[len(batch)-1].Step)
				h.Store.IncrReceivedHistoryCount(run.ID, len(batch))
			}

		case filename == "wandb-summary.json":
			if len(file.Content) > 0 {
				last := file.Content[len(file.Content)-1]
				if strings.TrimSpace(last) != "" {
					if err := h.Store.UpdateRunSummary(run.ID, json.RawMessage(last)); err != nil {
						log.Printf("update summary: %v", err)
					}
				}
			}

		case filename == "wandb-events.jsonl":
			var batch []struct {
				LineNum int
				Data    json.RawMessage
			}
			for i, line := range file.Content {
				if strings.TrimSpace(line) == "" {
					continue
				}
				batch = append(batch, struct {
					LineNum int
					Data    json.RawMessage
				}{LineNum: file.Offset + i, Data: json.RawMessage(line)})
			}
			if err := h.Store.InsertSystemEventBatch(run.ID, batch); err != nil {
				log.Printf("insert events batch: %v", err)
				w.Header().Set("Retry-After", "5")
				http.Error(w, "WAL full", http.StatusServiceUnavailable)
				return
			}
			if len(batch) > 0 {
				afterWAL(filename, file)
			}

		case filename == "output.log":
			var batch []struct {
				LineNum int
				Line    string
			}
			for i, line := range file.Content {
				batch = append(batch, struct {
					LineNum int
					Line    string
				}{LineNum: file.Offset + i, Line: line})
			}
			if err := h.Store.InsertConsoleLogBatch(run.ID, batch); err != nil {
				log.Printf("insert logs batch: %v", err)
				w.Header().Set("Retry-After", "5")
				http.Error(w, "WAL full", http.StatusServiceUnavailable)
				return
			}
			afterWAL(filename, file)
		}
	}

	if req.Complete {
		if err := h.Store.FinishRun(run.ID); err != nil {
			log.Printf("finish run: %v", err)
		}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"exitcode": nil,
		"limits":   map[string]any{},
	})
}

var headerSeparators = strings.NewReplacer("-", "", "_", "", ".", "")

func isCredentialHeader(name string) bool {
	name = headerSeparators.Replace(strings.ToLower(name))
	for _, marker := range []string{
		"auth", "cookie", "token", "secret", "password", "passwd", "credential",
		"apikey", "accesskey", "privatekey", "wandbkey", "clientkey", "securitykey",
		"signature", "session", "jwt", "csrf", "xsrf", "clientcert",
	} {
		if strings.Contains(name, marker) {
			return true
		}
	}
	return name == "key" || name == "xkey"
}

func isCredentialValue(value string) bool {
	value = strings.TrimSpace(value)
	if i := strings.IndexAny(value, " \t"); i > 0 {
		switch strings.ToLower(value[:i]) {
		case "bearer", "basic", "digest", "negotiate", "token", "aws4-hmac-sha256":
			return true
		}
	}
	if strings.Contains(value, "=") {
		for _, part := range strings.FieldsFunc(value, func(r rune) bool {
			return r == '?' || r == '&' || r == ';'
		}) {
			if key, _, ok := strings.Cut(part, "="); ok && isCredentialHeader(strings.TrimSpace(key)) {
				return true
			}
		}
	}
	return strings.HasPrefix(value, "eyJ") && strings.Count(value, ".") == 2
}

func logReceivedParams(r *http.Request, body []byte) {
	var headers strings.Builder
	for _, name := range slices.Sorted(maps.Keys(r.Header)) {
		if isCredentialHeader(name) {
			continue
		}
		for _, value := range r.Header[name] {
			if value != "" && !isCredentialValue(value) {
				fmt.Fprintf(&headers, " %s=%q", name, value)
			}
		}
	}
	log.Printf("[filestream]%s\n%s\n%s", headers.String(), rawRequestURL(r), body)
}

// rawRequestURL 返回请求行中的原始 URI，并在前面保留本次请求的 Host。不解码 path 或 query。
// rawRequestURL returns the raw request-line URI, preceded by this request's Host. It does not decode the path or query.
func rawRequestURL(r *http.Request) string {
	// Agent: RequestURI 保持客户端的编码、参数顺序和 query，不用解析后的路径字段。
	uri := r.RequestURI
	if uri == "" && r.URL != nil {
		uri = r.URL.RequestURI()
	}
	if r.Host == "" || strings.Contains(uri, "://") {
		return uri
	}
	return r.Host + uri
}
