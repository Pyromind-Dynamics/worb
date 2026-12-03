package server

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	gqlgraphql "github.com/99designs/gqlgen/graphql"
	"github.com/99designs/gqlgen/graphql/handler"
	"github.com/99designs/gqlgen/graphql/playground"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/sarna/worb/internal/alert"
	"github.com/sarna/worb/internal/auth"
	"github.com/sarna/worb/internal/filecloud"
	"github.com/sarna/worb/internal/filestore"
	"github.com/sarna/worb/internal/filestream"
	"github.com/sarna/worb/internal/graphql"
	"github.com/sarna/worb/internal/logerr"
	"github.com/sarna/worb/internal/objectstore"
	"github.com/sarna/worb/internal/store"
	"github.com/sarna/worb/ui"
	"github.com/vektah/gqlparser/v2/gqlerror"
)

type Config struct {
	Host     string
	Port     int
	DataDir  string
	DBEngine string
}

type Server struct {
	config Config
	store  *store.DB
	files  *filestore.Store
	cloud  *filecloud.Pipeline
	alerts alert.Notifier
	router *chi.Mux
}

// New 打开存储并接上按 wandb key 换 user_id 的 gRPC 客户端。
// New opens storage and the gRPC client that exchanges a wandb key for a user_id.
func New(cfg Config) (*Server, error) {
	// Agent: 地址缺失或 CA 读不到时先失败，避免先打开数据库再退出。
	if err := auth.OpenFromEnv(); err != nil {
		return nil, logStartup("grpc", err)
	}
	db, err := store.New(cfg.DataDir, cfg.DBEngine)
	if err != nil {
		return nil, logStartup("store", fmt.Errorf("init store: %w", err))
	}

	filesDir := filepath.Join(cfg.DataDir, "files")
	fs, err := filestore.New(filesDir)
	if err != nil {
		return nil, logStartup("filestore", fmt.Errorf("init filestore: %w", err))
	}
	// Agent: 对象存储和飞书都只在启动时读一次。未配置则不上云、不发飞书。
	cloudClient, err := objectstore.Open(os.Getenv("OBJECT_STORE"), "/etc/secrets")
	if err != nil {
		return nil, logStartup("object store", err)
	}
	alerts := alert.New("/etc/secrets")
	pipe := filecloud.Start(db, cloudClient, alerts, cfg.DataDir, os.Getenv("OBJECT_STORE"))
	// Agent: DeleteRun、DeleteProject 和 purge 都通过这个回调把软删文件送进删除队列。
	db.SetFileDeleteNotify(pipe.EnqueueDelete)

	s := &Server{
		config: cfg,
		store:  db,
		files:  fs,
		cloud:  pipe,
		alerts: alerts,
	}
	s.setupRoutes()
	return s, nil
}

func (s *Server) setupRoutes() {
	r := chi.NewRouter()
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)
	r.Use(auth.Middleware)
	r.Use(corsMiddleware)

	gqlResolver := &graphql.Resolver{
		Store: s.store,
		// Agent: 查询已有文件时用它现签 directUrl。没有对象存储时签名会失败，地址退回 upload 路径。
		Sign: s.cloud.Sign,
	}
	gqlSrv := handler.NewDefaultServer(graphql.NewExecutableSchema(graphql.Config{Resolvers: gqlResolver}))
	gqlSrv.SetErrorPresenter(func(ctx context.Context, err error) *gqlerror.Error {
		gqlErr := gqlgraphql.DefaultErrorPresenter(ctx, err)
		logerr.Errorf("GraphQL error: %s (path: %v, extensions: %v)", gqlErr.Message, gqlErr.Path, gqlErr.Extensions)
		return gqlErr
	})

	// Agent: 启动探针与静态资源保持公开。
	r.Get("/health", s.handleHealth)
	r.Handle("/static/*", http.FileServer(http.FS(ui.Static)))

	// Training / wandb path: keeps the existing Bearer (gRPC) behavior.
	// These routes do not require a portal login cookie.
	r.Group(func(r chi.Router) {
		r.Use(auth.RequireIdentity)

		r.Handle("/graphql", graphql.BaseURLMiddleware(gqlSrv))
		r.Handle("/playground", playground.Handler("worb", "/graphql"))

		fsHandler := &filestream.Handler{Store: s.store}
		r.Post("/files/{entity}/{project}/{run}/file_stream", fsHandler.ServeHTTP)

		r.Put("/files/upload/{token}", s.handleFileUpload)
		r.Get("/files/upload/{token}", s.handleFileDownload)

		r.Get("/api/v1/viewer", func(w http.ResponseWriter, r *http.Request) {
			// Agent: 回给客户端的 entity 是 user_id。
			entity := auth.EntityFromContext(r.Context())
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]any{
				"entity": entity,
				"flags":  "{}",
				"teams":  []any{},
			})
		})

		r.Get("/api/v1/reports", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode([]any{})
		})
	})

	// Console read path: project/run queries and the HTML UI require a verified
	// portal session. A Bearer key cannot read projects through these routes.
	r.Group(func(r chi.Router) {
		r.Use(auth.RequirePortalSession)

		r.Route("/api", func(r chi.Router) {
			r.Get("/projects", s.apiListProjects)
			r.Get("/projects/{projectID}/runs", s.apiListRuns)
			r.Get("/projects/{projectID}/history", s.apiGetProjectHistory)
			r.Get("/perf", s.apiGetPerf)
			r.Get("/perf/storage", s.apiGetPerfStorage)
			r.Get("/perf/storage/fresh", s.apiGetPerfStorageFresh)
			r.Get("/runs/{runID}", s.apiGetRun)
			r.Get("/runs/{runID}/history", s.apiGetHistory)
			r.Get("/runs/{runID}/history/keys", s.apiGetHistoryKeys)
			r.Get("/runs/{runID}/histograms", s.apiGetHistograms)
			r.Get("/runs/{runID}/logs", s.apiGetLogs)
			r.Get("/runs/{runID}/files", s.apiGetFiles)
			r.Post("/runs/{runID}/fork", s.apiForkRun)
			r.Delete("/runs/{runID}", s.apiDeleteRun)
			r.Delete("/projects/{projectID}", s.apiDeleteProject)
			r.Post("/query", s.apiQuery)
			r.Get("/admin/wal-stats", s.apiWalStats)
		})

		r.Get("/", s.uiIndex)
		r.Get("/projects", http.RedirectHandler("/", http.StatusTemporaryRedirect).ServeHTTP)
		r.Get("/projects/", http.RedirectHandler("/", http.StatusTemporaryRedirect).ServeHTTP)
		r.Get("/projects/{projectID}", s.uiProject)
		r.Get("/runs/{runID}", s.uiRun)
		r.Get("/perf.html", s.uiPerf)

		r.Get("/{entity}/{project}", s.wandbProjectRedirect)
		r.Get("/{entity}/{project}/runs/{runName}", s.wandbRunRedirect)
	})

	r.NotFound(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/?notfound="+r.URL.Path, http.StatusTemporaryRedirect)
	})

	s.router = r
}

func (s *Server) Run() error {
	if err := auth.Init(); err != nil {
		return logStartup("portal jwt", err)
	}
	if !auth.Enforced() && !auth.AllowLegacyAuth() && !auth.HasLookup() {
		return logStartup("auth", fmt.Errorf(
			"PORTAL_JWT_SECRET/PORTAL_JWT_SECRET_FILE and USER_GRPC_ADDR are not configured; set WORB_ALLOW_LEGACY_AUTH=true only for local single-user mode"))
	}
	addr := fmt.Sprintf("%s:%d", s.config.Host, s.config.Port)
	log.Printf("worb listening on http://%s (db: %s)", addr, s.config.DBEngine)
	if auth.Enforced() {
		log.Printf("portal JWT authentication enabled")
	}
	if auth.HasLookup() {
		log.Printf("wandb key lookup enabled")
	}
	if !auth.Enforced() && !auth.HasLookup() {
		log.Printf("WARNING: running in legacy no-auth mode (WORB_ALLOW_LEGACY_AUTH=true)")
	}
	// Agent: 端口被占用或地址无效时，先记下原因再把错误交回进程退出。
	if err := http.ListenAndServe(addr, s.router); err != nil {
		return logStartup("listen", err)
	}
	return nil
}

// logStartup 把启动失败的检查项和原因打到标准错误，再把同一错误交回调用方。
// logStartup logs the failed startup check and its cause, then returns that error.
func logStartup(step string, err error) error {
	// Agent: 这些错误只含检查项和原因，不含数据库密码、OSS 密钥、wandb key 或证书正文。
	logerr.Errorf("startup failed: %s: %v", step, err)
	return fmt.Errorf("%s: %w", step, err)
}

func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-CSRF-Token, X-Requested-With")
		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) authorizeProject(r *http.Request, projectID string) (*store.Project, bool) {
	project, err := s.store.GetProject(projectID)
	if err != nil {
		return nil, false
	}
	if auth.Enforced() && project.Entity != auth.EntityFromContext(r.Context()) {
		return nil, false
	}
	return project, true
}

func (s *Server) authorizeRun(r *http.Request, runID string) (*store.Run, bool) {
	run, err := s.store.GetRun(runID)
	if err != nil {
		return nil, false
	}
	project, err := s.store.GetProject(run.ProjectID)
	if err != nil {
		return nil, false
	}
	if auth.Enforced() && project.Entity != auth.EntityFromContext(r.Context()) {
		return nil, false
	}
	return run, true
}

func stripLeadingSQLComments(query string) string {
	s := strings.TrimSpace(query)
	for {
		switch {
		case strings.HasPrefix(s, "--"):
			idx := strings.IndexByte(s, '\n')
			if idx < 0 {
				return ""
			}
			s = strings.TrimSpace(s[idx+1:])
		case strings.HasPrefix(s, "/*"):
			idx := strings.Index(s, "*/")
			if idx < 0 {
				return ""
			}
			s = strings.TrimSpace(s[idx+2:])
		default:
			return s
		}
	}
}

func isReadOnlyQuery(query string) bool {
	s := stripLeadingSQLComments(query)
	if s == "" {
		return false
	}
	trimmed := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(s), ";"))
	if strings.Contains(trimmed, ";") {
		return false
	}
	fields := strings.Fields(trimmed)
	if len(fields) == 0 {
		return false
	}
	switch strings.ToUpper(fields[0]) {
	case "SELECT", "EXPLAIN":
		return true
	case "WITH":
		upper := " " + strings.ToUpper(trimmed) + " "
		for _, keyword := range []string{
			" INSERT ", " UPDATE ", " DELETE ", " REPLACE ",
			" DROP ", " ALTER ", " ATTACH ", " DETACH ", " PRAGMA ",
		} {
			if strings.Contains(upper, keyword) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func isSafeFileToken(token string) bool {
	if token == "" || len(token) > 128 {
		return false
	}
	for _, r := range token {
		switch {
		case r >= 'a' && r <= 'z':
		case r >= 'A' && r <= 'Z':
		case r >= '0' && r <= '9':
		case r == '-' || r == '_':
		default:
			return false
		}
	}
	return true
}

// apiListProjects 只返回当前 user_id 下的项目。
// apiListProjects returns projects owned by the current user_id.
func (s *Server) apiListProjects(w http.ResponseWriter, r *http.Request) {
	// Agent: 列表按 context 里的 user_id 过滤。
	projects, err := s.store.ListProjects(auth.EntityFromContext(r.Context()))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(projects)
}

func (s *Server) apiListRuns(w http.ResponseWriter, r *http.Request) {
	projectID := chi.URLParam(r, "projectID")
	if _, ok := s.authorizeProject(r, projectID); !ok {
		http.Error(w, "project not found", http.StatusNotFound)
		return
	}
	var (
		runs []*store.Run
		err  error
	)
	if r.URL.Query().Get("view") == "charts" {
		runs, err = s.store.ListRunsLite(projectID)
	} else {
		runs, err = s.store.ListRuns(projectID)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(runs)
}

func (s *Server) apiGetRun(w http.ResponseWriter, r *http.Request) {
	runID := chi.URLParam(r, "runID")
	run, ok := s.authorizeRun(r, runID)
	if !ok {
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(run)
}

func (s *Server) apiGetPerf(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.store.SQLPerfSnapshot())
}

func (s *Server) apiGetPerfStorage(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.store.CachedStorageUsageSnapshot())
}

func (s *Server) apiGetPerfStorageFresh(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.store.FreshStorageUsageSnapshot())
}

func (s *Server) apiDeleteRun(w http.ResponseWriter, r *http.Request) {
	runID := chi.URLParam(r, "runID")
	if _, ok := s.authorizeRun(r, runID); !ok {
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}
	// Agent: 软删文件和入队在 DeleteRun 内完成，HTTP 层不再做第二次。
	if err := s.store.DeleteRun(runID); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "deleted"})
}

func (s *Server) apiDeleteProject(w http.ResponseWriter, r *http.Request) {
	projectID := chi.URLParam(r, "projectID")
	if _, ok := s.authorizeProject(r, projectID); !ok {
		http.Error(w, "project not found", http.StatusNotFound)
		return
	}
	// Agent: 软删文件和入队在 DeleteProject 内完成，HTTP 层不再做第二次。
	if err := s.store.DeleteProject(projectID); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "deleted"})
}

func (s *Server) apiForkRun(w http.ResponseWriter, r *http.Request) {
	runID := chi.URLParam(r, "runID")
	if _, ok := s.authorizeRun(r, runID); !ok {
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}

	var req struct {
		ForkStep    int    `json:"fork_step"`
		DisplayName string `json:"display_name"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	run, err := s.store.ForkRun(store.ForkRunParams{
		ParentRunID: runID,
		ForkStep:    req.ForkStep,
		DisplayName: req.DisplayName,
	})
	if err != nil {
		if strings.Contains(err.Error(), "not found") {
			http.Error(w, err.Error(), http.StatusNotFound)
		} else if strings.Contains(err.Error(), "invalid") || strings.Contains(err.Error(), "unflushed") {
			http.Error(w, err.Error(), http.StatusBadRequest)
		} else {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(run)
}

func (s *Server) apiGetHistoryKeys(w http.ResponseWriter, r *http.Request) {
	runID := chi.URLParam(r, "runID")
	if _, ok := s.authorizeRun(r, runID); !ok {
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}
	keys, err := s.store.GetHistoryKeys(runID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(keys)
}

func (s *Server) apiGetHistory(w http.ResponseWriter, r *http.Request) {
	runID := chi.URLParam(r, "runID")
	if _, ok := s.authorizeRun(r, runID); !ok {
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}
	maxPoints, _ := strconv.Atoi(r.URL.Query().Get("maxPoints"))
	var filterKeys []string
	if keysParam := r.URL.Query().Get("keys"); keysParam != "" {
		filterKeys = strings.Split(keysParam, ",")
	}
	var xMin, xMax *float64
	if v := r.URL.Query().Get("xMin"); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			xMin = &f
		}
	}
	if v := r.URL.Query().Get("xMax"); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			xMax = &f
		}
	}

	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("X-Content-Type-Options", "nosniff")

	flusher, canFlush := w.(http.Flusher)
	enc := json.NewEncoder(w)
	n := 0

	err := s.store.StreamHistoryScalars(runID, maxPoints, filterKeys, xMin, xMax, func(p store.ScalarPoint) error {
		if err := enc.Encode(p); err != nil {
			return err
		}
		n++
		if canFlush && n%50 == 0 {
			flusher.Flush()
		}
		return nil
	})
	if err != nil {
		if n == 0 {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}
	if canFlush {
		flusher.Flush()
	}
}

func (s *Server) apiGetProjectHistory(w http.ResponseWriter, r *http.Request) {
	projectID := chi.URLParam(r, "projectID")
	if _, ok := s.authorizeProject(r, projectID); !ok {
		http.Error(w, "project not found", http.StatusNotFound)
		return
	}
	maxPoints, _ := strconv.Atoi(r.URL.Query().Get("maxPoints"))

	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("X-Content-Type-Options", "nosniff")

	flusher, canFlush := w.(http.Flusher)
	enc := json.NewEncoder(w)
	n := 0

	err := s.store.StreamProjectHistoryScalars(projectID, maxPoints, func(p store.ProjectScalarPoint) error {
		if err := enc.Encode(p); err != nil {
			return err
		}
		n++
		if canFlush && n%50 == 0 {
			flusher.Flush()
		}
		return nil
	})
	if err != nil {
		if n == 0 {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}
	if canFlush {
		flusher.Flush()
	}
}

func (s *Server) apiGetHistograms(w http.ResponseWriter, r *http.Request) {
	runID := chi.URLParam(r, "runID")
	if _, ok := s.authorizeRun(r, runID); !ok {
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("X-Content-Type-Options", "nosniff")

	flusher, canFlush := w.(http.Flusher)
	enc := json.NewEncoder(w)
	n := 0

	err := s.store.StreamHistoryHistograms(runID, func(p store.HistogramPoint) error {
		if err := enc.Encode(p); err != nil {
			return err
		}
		n++
		if canFlush && n%50 == 0 {
			flusher.Flush()
		}
		return nil
	})
	if err != nil {
		if n == 0 {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}
	if canFlush {
		flusher.Flush()
	}
}

func (s *Server) apiQuery(w http.ResponseWriter, r *http.Request) {
	var req struct {
		SQL string `json:"sql"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	if req.SQL == "" {
		http.Error(w, "sql is required", http.StatusBadRequest)
		return
	}
	if !isReadOnlyQuery(req.SQL) {
		http.Error(w, "only read-only queries are allowed", http.StatusBadRequest)
		return
	}

	result, err := s.store.ExecuteQuery(req.SQL)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)
}

func (s *Server) wandbProjectRedirect(w http.ResponseWriter, r *http.Request) {
	entity := chi.URLParam(r, "entity")
	projectName := chi.URLParam(r, "project")
	project, err := s.store.GetProjectByName(entity, projectName)
	if err != nil {
		http.Error(w, "project not found", http.StatusNotFound)
		return
	}
	http.Redirect(w, r, "/projects/"+project.ID, http.StatusFound)
}

func (s *Server) wandbRunRedirect(w http.ResponseWriter, r *http.Request) {
	entity := chi.URLParam(r, "entity")
	projectName := chi.URLParam(r, "project")
	runName := chi.URLParam(r, "runName")
	project, err := s.store.GetProjectByName(entity, projectName)
	if err != nil {
		http.Error(w, "project not found", http.StatusNotFound)
		return
	}
	run, err := s.store.GetRunByName(project.ID, runName)
	if err != nil {
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}
	http.Redirect(w, r, "/runs/"+run.ID, http.StatusFound)
}

// handleHealth 在进程开始监听后返回 200。不访问 MySQL、OSS 或 gRPC。
// handleHealth returns 200 once the process is listening. It does not contact MySQL, OSS, or gRPC.
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	// Agent: 正文固定为 ok，探针只看状态码。
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (s *Server) handleFileUpload(w http.ResponseWriter, r *http.Request) {
	token := chi.URLParam(r, "token")
	if !isSafeFileToken(token) {
		http.Error(w, "invalid file token", http.StatusBadRequest)
		return
	}
	// Agent: 无 run-/art- 前缀不落盘，避免写进无法选表的路径。
	if store.FileKindOf(token) == store.FileKindUnknown {
		http.Error(w, "invalid file id", http.StatusBadRequest)
		return
	}
	if auth.Enforced() {
		stored, err := s.store.GetStoredFile(token)
		if err != nil || stored.Entity != auth.EntityFromContext(r.Context()) {
			http.Error(w, "file not found", http.StatusNotFound)
			return
		}
	}
	n, err := filecloud.SaveLocal(s.files.Dir, token, r.Body, s.alerts)
	if err != nil {
		http.Error(w, "write file", http.StatusInternalServerError)
		return
	}
	path := filepath.Join(s.files.Dir, token)
	ok, err := s.store.MarkFileLocal(token, path, n)
	if err != nil || !ok {
		if err == nil {
			// Agent: 行已不存在或已软删时删掉刚写入的字节，避免留下无法入队的本地文件。
			_ = os.Remove(path)
		}
		http.Error(w, "file record missing", http.StatusNotFound)
		return
	}
	s.cloud.EnqueueUpload(token)
	w.WriteHeader(http.StatusOK)
}

// handleFileDownload 对软删返回 404；本地还在则读盘；只剩云端则 302。
// handleFileDownload returns 404 for a soft-deleted row, the local file when it exists, or a 302 when only the cloud object remains.
func (s *Server) handleFileDownload(w http.ResponseWriter, r *http.Request) {
	token := chi.URLParam(r, "token")
	if !isSafeFileToken(token) {
		http.NotFound(w, r)
		return
	}
	file, err := s.store.GetStoredFile(token)
	if err != nil || file.DeletedAt != "" {
		http.NotFound(w, r)
		return
	}
	if auth.Enforced() && file.Entity != auth.EntityFromContext(r.Context()) {
		http.NotFound(w, r)
		return
	}
	if file.LocalPath != "" {
		if _, err := os.Stat(file.LocalPath); err == nil {
			http.ServeFile(w, r, file.LocalPath)
			return
		}
	}
	if file.ObjectKey != "" {
		url, err := s.cloud.Sign(r.Context(), file.ObjectKey)
		if err == nil && url != "" {
			http.Redirect(w, r, url, http.StatusFound)
			return
		}
	}
	http.NotFound(w, r)
}

func (s *Server) apiGetFiles(w http.ResponseWriter, r *http.Request) {
	runID := chi.URLParam(r, "runID")
	if _, ok := s.authorizeRun(r, runID); !ok {
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}
	files, err := s.store.ListFiles(runID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if files == nil {
		files = []*store.File{}
	}
	// Resolve relative paths to full URLs based on the current request host.
	baseURL := "http://" + r.Host
	for _, f := range files {
		if len(f.URL) > 0 && f.URL[0] == '/' {
			f.URL = baseURL + f.URL
		}
	}
	json.NewEncoder(w).Encode(files)
}

func (s *Server) apiWalStats(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.store.WalStats())
}

func (s *Server) apiGetLogs(w http.ResponseWriter, r *http.Request) {
	runID := chi.URLParam(r, "runID")
	if _, ok := s.authorizeRun(r, runID); !ok {
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}
	logs, err := s.store.GetConsoleLogs(runID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(logs)
}
