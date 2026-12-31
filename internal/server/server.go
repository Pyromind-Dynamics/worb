package server

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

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
	"github.com/sarna/worb/internal/kafka"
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
	config   Config
	store    *store.DB
	files    *filestore.Store
	cloud    *filecloud.Pipeline
	alerts   alert.Notifier
	producer *kafka.Producer
	hook     *filestream.Hook
	router   *chi.Mux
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
	producer, err := kafka.OpenFromEnv()
	if err != nil {
		db.Close()
		return nil, logStartup("kafka", err)
	}
	var hook *filestream.Hook
	if producer != nil {
		hook = filestream.NewHook(producer.Route(), producer.Publish)
	}
	alerts := alert.New("/etc/secrets")
	pipe := filecloud.Start(db, cloudClient, alerts, cfg.DataDir, os.Getenv("OBJECT_STORE"))
	// Agent: DeleteRun、DeleteProject 和 purge 都通过这个回调把软删文件送进删除队列。
	db.SetFileDeleteNotify(pipe.EnqueueDelete)

	s := &Server{
		config:   cfg,
		store:    db,
		files:    fs,
		cloud:    pipe,
		alerts:   alerts,
		producer: producer,
		hook:     hook,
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
	if s.hook != nil {
		gqlResolver.OnRunConfig = s.hook.RunConfigUpdated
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

	// Training / wandb write path: same as master — these routes do not
	// require a portal login session. A request without credentials is
	// attributed to "local"; a present API key is still resolved to its
	// user_id through gRPC. Only the Console read routes below enforce the
	// portal login.
	r.Handle("/graphql", graphql.BaseURLMiddleware(gqlSrv))
	r.Handle("/playground", playground.Handler("worb", "/graphql"))

	fsHandler := &filestream.Handler{Store: s.store, Hook: s.hook}
	r.Post("/files/{entity}/{project}/{run}/file_stream", fsHandler.ServeHTTP)

	// PUT stays exactly like master: uploads are attributed only by the API
	// key resolved in Middleware (wandb clients never send the portal cookie).
	r.Put("/files/upload/{token}", s.handleFileUpload)
	// Agent: wandb 日志里的 run 链接需要支持无 cookie 直接访问，统一 302 到 Console 对应页面。
	r.Get("/{entity}/{project}/runs/{runName}", s.wandbRunRedirect)
	// Download may be reached from a logged-in browser through the portal
	// proxy, which forwards only the cookie. Resolve it optionally to keep
	// entity scoping; requests without a cookie keep master's token access.
	r.Group(func(r chi.Router) {
		r.Use(auth.OptionalPortalSession)
		r.Get("/files/upload/{token}", s.handleFileDownload)
	})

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

	// Console read path and HTML UI require a verified portal login session.
	// Console reads never accept an API key; only the cookie identity is used.
	r.Group(func(r chi.Router) {
		r.Use(auth.RequirePortalSession)

		r.Route("/api", func(r chi.Router) {
			r.Get("/projects", s.apiListProjects)
			r.Get("/projects/{projectID}", s.apiGetProject)
			r.Get("/projects/{projectID}/runs", s.apiListRuns)
			r.Get("/projects/{projectID}/history", s.apiGetProjectHistory)
			r.Get("/perf", s.apiGetPerf)
			r.Get("/perf/storage", s.apiGetPerfStorage)
			r.Get("/perf/storage/fresh", s.apiGetPerfStorageFresh)
			r.Get("/runs/{runID}", s.apiGetRun)
			r.Get("/runs/{runID}/history", s.apiGetHistory)
			r.Get("/runs/{runID}/history/keys", s.apiGetHistoryKeys)
			r.Get("/runs/{runID}/history/key-max-steps", s.apiGetHistoryKeyMaxSteps)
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
		// Agent: run 链接重定向已移到鉴权组外，直接访问 worb 域名时无需 cookie。
	})

	r.NotFound(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/?notfound="+r.URL.Path, http.StatusTemporaryRedirect)
	})

	s.router = r
}

func (s *Server) Run() error {
	ctx := context.Background()
	if s.producer != nil {
		var stop context.CancelFunc
		ctx, stop = signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
		defer stop()
	}
	defer s.producer.Close()
	defer s.hook.Close()
	if err := auth.Init(); err != nil {
		return logStartup("portal jwt", err)
	}
	if !auth.Enforced() && !auth.AllowLegacyAuth() && !auth.HasLookup() {
		return logStartup("auth", fmt.Errorf(
			"/etc/secrets/web_secret_key and USER_GRPC_ADDR are not configured; set WORB_ALLOW_LEGACY_AUTH=true only for local single-user mode"))
	}
	// legacy 的语义是“完全不做鉴权”，同时配置 gRPC 会放行匿名写请求。
	if auth.AllowLegacyAuth() && auth.HasLookup() {
		return logStartup("auth", fmt.Errorf(
			"WORB_ALLOW_LEGACY_AUTH cannot be combined with USER_GRPC_ADDR; remove one of them"))
	}
	addr := fmt.Sprintf("%s:%d", s.config.Host, s.config.Port)
	log.Printf("worb listening on http://%s (db: %s)", addr, s.config.DBEngine)
	if auth.Enforced() {
		log.Printf("portal JWT authentication enabled")
	}
	if auth.HasLookup() {
		log.Printf("wandb key lookup enabled")
	}
	if !auth.Enforced() && auth.HasLookup() {
		log.Printf("WARNING: /etc/secrets/web_secret_key is not configured; portal cookie authentication is disabled and Console reads will be rejected")
	}
	if !auth.Enforced() && !auth.HasLookup() {
		log.Printf("WARNING: running in legacy no-auth mode (WORB_ALLOW_LEGACY_AUTH=true)")
	}
	return s.listen(ctx, addr)
}

func (s *Server) listen(ctx context.Context, addr string) error {
	if s.producer == nil {
		return logStartup("listen", http.ListenAndServe(addr, s.router))
	}
	monitorCtx, cancel := context.WithCancel(ctx)
	monitorDone := make(chan struct{})
	go func() {
		defer close(monitorDone)
		s.checkBroker(monitorCtx)
		s.monitorKafka(monitorCtx)
	}()
	err := serveUntilStopped(ctx, &http.Server{Addr: addr, Handler: s.router}, 10*time.Second)
	cancel()
	<-monitorDone
	return err
}

func (s *Server) checkBroker(ctx context.Context) {
	probe, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	err := s.producer.Ping(probe)
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		log.Printf("kafka: broker check failed, will reconnect on publish (error_type=%T)", err)
	} else {
		log.Print("kafka: broker check passed")
	}
}

func serveUntilStopped(ctx context.Context, srv *http.Server, shutdownTimeout time.Duration) error {
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServe() }()
	select {
	case err := <-done:
		return logStartup("listen", err)
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdown); err != nil {
			srv.Close()
			return fmt.Errorf("HTTP shutdown failed: %w", err)
		}
		return nil
	}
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
	if auth.RequestScoped(r.Context()) && project.Entity != auth.EntityFromContext(r.Context()) {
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
	if auth.RequestScoped(r.Context()) && project.Entity != auth.EntityFromContext(r.Context()) {
		return nil, false
	}
	return run, true
}

// stripSQLComments removes line and block comments so a keyword cannot be
// hidden behind a comment used as a token separator.
func stripSQLComments(query string) string {
	var b strings.Builder
	b.Grow(len(query))
	for i := 0; i < len(query); {
		c := query[i]
		switch {
		case c == '\'' || c == '"' || c == '`':
			quote := c
			b.WriteByte(c)
			i++
			for i < len(query) {
				b.WriteByte(query[i])
				if query[i] == quote {
					if i+1 < len(query) && query[i+1] == quote {
						b.WriteByte(query[i+1])
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
		case c == '-' && i+1 < len(query) && query[i+1] == '-' &&
			(i+2 == len(query) || query[i+2] <= ' '):
			// MySQL 只在 -- 后面跟空白/控制字符时才当注释；--2 是两次负号。
			for i < len(query) && query[i] != '\n' {
				i++
			}
			b.WriteByte(' ')
		case c == '#':
			for i < len(query) && query[i] != '\n' {
				i++
			}
			b.WriteByte(' ')
		case c == '/' && i+1 < len(query) && query[i+1] == '*':
			i += 2
			for i+1 < len(query) && !(query[i] == '*' && query[i+1] == '/') {
				i++
			}
			if i+1 < len(query) {
				i += 2
			}
			b.WriteByte(' ')
		default:
			b.WriteByte(c)
			i++
		}
	}
	return b.String()
}

var (
	// SQL 词法里 `)DELETE`、`,LOAD_FILE(` 这类紧贴写法同样是独立 token，
	// 因此用标识符边界匹配，而不是要求关键字两侧是空格。
	readonlyBlockedClause = regexp.MustCompile(`(?i)(^|[^a-z0-9_$])(outfile|dumpfile|for\s+update|for\s+share|lock\s+in\s+share\s+mode)([^a-z0-9_$]|$)`)
	readonlyBlockedFile   = regexp.MustCompile(`(?i)(^|[^a-z0-9_$])(load_file|load_extension|read_csv|read_csv_auto|read_parquet|read_text|read_blob)\s*\(`)
	readonlyBlockedStmt   = regexp.MustCompile(`(?i)(^|[^a-z0-9_$])(insert|update|delete|replace|drop|alter|attach|detach|pragma|copy|load|install|merge|create|vacuum)([^a-z0-9_$]|$)`)
)

func isReadOnlyQuery(query string) bool {
	// MySQL executes /*! ... */ as SQL rather than as a comment; stripping it
	// would hide a second statement from the checks below.
	if strings.Contains(query, "/*!") {
		return false
	}
	s := strings.TrimSpace(stripSQLComments(query))
	if s == "" {
		return false
	}
	trimmed := strings.TrimSpace(strings.TrimSuffix(s, ";"))
	// 分号只允许出现在末尾；多语句一律拒绝。
	if strings.Contains(trimmed, ";") {
		return false
	}
	fields := strings.Fields(trimmed)
	if len(fields) == 0 {
		return false
	}
	// 归一化空白后做关键字判断；换行、Tab、/**/ 都可以作为 SQL 词间隔，
	// 原始文本再看一遍，防止注释剥离被转义引号误导。
	upper := " " + strings.ToUpper(strings.Join(fields, " ")) + " "
	rawUpper := " " + strings.ToUpper(strings.Join(strings.Fields(query), " ")) + " "
	for _, text := range []string{upper, rawUpper} {
		if readonlyBlockedClause.MatchString(text) || readonlyBlockedFile.MatchString(text) {
			return false
		}
	}
	switch strings.ToUpper(fields[0]) {
	case "SELECT":
		return true
	case "EXPLAIN":
		// EXPLAIN ANALYZE 在 MySQL 8.0.19+ 会真正执行被解释的语句。
		if len(fields) > 1 && strings.EqualFold(fields[1], "ANALYZE") {
			return false
		}
		return true
	case "WITH":
		for _, text := range []string{upper, rawUpper} {
			if readonlyBlockedStmt.MatchString(text) {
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

// apiGetProject 返回当前 user_id 下的单个项目。项目页按 ID 取项目，避免依赖
// 列表接口的身份过滤结果；列表为空时仍然可以正确展示该项目的 runs。
func (s *Server) apiGetProject(w http.ResponseWriter, r *http.Request) {
	project, ok := s.authorizeProject(r, chi.URLParam(r, "projectID"))
	if !ok {
		http.Error(w, "project not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(project)
}

func (s *Server) apiListRuns(w http.ResponseWriter, r *http.Request) {
	projectID := chi.URLParam(r, "projectID")
	if _, ok := s.authorizeProject(r, projectID); !ok {
		http.Error(w, "project not found", http.StatusNotFound)
		return
	}
	view := r.URL.Query().Get("view")
	var (
		runs []*store.Run
		err  error
	)
	if view == "charts" {
		runs, err = s.store.ListRunsLite(projectID)
	} else {
		runs, err = s.store.ListRuns(projectID)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	// 空列表固定返回 []，不要把 nil slice 编码成 JSON null。
	if runs == nil {
		runs = []*store.Run{}
	}
	w.Header().Set("Content-Type", "application/json")
	// The charts view is intentionally lightweight (no Config); Max Step needs
	// Config to resolve custom axes, so it is only added for the full list.
	if view == "charts" {
		json.NewEncoder(w).Encode(runs)
		return
	}
	maxSteps, err := s.store.RunMaxSteps(runs)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	type runWithMaxStep struct {
		*store.Run
		MaxStep        string `json:"max_step,omitempty"`
		MaxStepTitle   string `json:"max_step_title,omitempty"`
		MaxStepSort    string `json:"max_step_sort,omitempty"`
		MaxStepMissing bool   `json:"max_step_missing,omitempty"`
	}
	out := make([]runWithMaxStep, len(runs))
	for i, run := range runs {
		cell := maxSteps[run.ID]
		out[i] = runWithMaxStep{
			Run:            run,
			MaxStep:        cell.Text,
			MaxStepTitle:   cell.Title,
			MaxStepSort:    cell.Sort,
			MaxStepMissing: cell.Missing,
		}
	}
	json.NewEncoder(w).Encode(out)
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
	// 存储排行包含所有租户的项目名/run 名，多租户模式不对外暴露。
	if auth.Enforced() {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.store.CachedStorageUsageSnapshot())
}

func (s *Server) apiGetPerfStorageFresh(w http.ResponseWriter, r *http.Request) {
	if auth.Enforced() {
		http.NotFound(w, r)
		return
	}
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

// apiGetHistoryKeyMaxSteps 返回请求 key 在图表横轴口径下的最大 step。
// 自定义横轴 key 用横轴指标最大值，其余 key 用 COALESCE(x_step, step) 最大值。
func (s *Server) apiGetHistoryKeyMaxSteps(w http.ResponseWriter, r *http.Request) {
	runID := chi.URLParam(r, "runID")
	if _, ok := s.authorizeRun(r, runID); !ok {
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}
	var keys []string
	if keysParam := r.URL.Query().Get("keys"); keysParam != "" {
		keys = strings.Split(keysParam, ",")
	}
	maxSteps, err := s.store.GetHistoryKeyMaxSteps(runID, keys)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(maxSteps)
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
		if f, err := strconv.ParseFloat(v, 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			xMin = &f
		}
	}
	if v := r.URL.Query().Get("xMax"); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			xMax = &f
		}
	}
	// Agent: 图表级最大 step 让所有 run 共用一套分 band 抽样；没有它时维持逐 key 抽样。
	var sampleMaxStep float64
	if v := r.URL.Query().Get("sampleMaxStep"); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil && f > 0 && !math.IsInf(f, 0) {
			sampleMaxStep = f
		}
	}
	// Agent: 新的前端按 key 传各自图表的显示总步数，避免不同横轴/不同 key 被 run 级总步数带偏。
	var sampleKeyMaxSteps map[string]float64
	if v := r.URL.Query().Get("sampleKeyMaxSteps"); v != "" {
		if err := json.Unmarshal([]byte(v), &sampleKeyMaxSteps); err != nil {
			sampleKeyMaxSteps = nil
		}
	}

	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("X-Content-Type-Options", "nosniff")

	flusher, canFlush := w.(http.Flusher)
	enc := json.NewEncoder(w)
	n := 0

	emit := func(p store.ScalarPoint) error {
		if err := enc.Encode(p); err != nil {
			return err
		}
		n++
		if canFlush && n%50 == 0 {
			flusher.Flush()
		}
		return nil
	}
	var err error
	if len(sampleKeyMaxSteps) > 0 {
		err = s.store.StreamHistoryScalarsSampledByKey(runID, maxPoints, sampleMaxStep, sampleKeyMaxSteps, filterKeys, xMin, xMax, emit)
	} else {
		err = s.store.StreamHistoryScalarsSampled(runID, maxPoints, sampleMaxStep, filterKeys, xMin, xMax, emit)
	}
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

// sqlConsoleEnabled keeps arbitrary read-only SQL behind an explicit opt-in
// for local single-user debugging. Authenticated multi-tenant mode never
// exposes it: any portal user could otherwise read every tenant's rows with
// their own copied cookie.
func sqlConsoleEnabled() bool {
	return sqlConsoleAllowed(auth.Enforced(), auth.AllowLegacyAuth(), sqlConsoleFlag())
}

func sqlConsoleFlag() bool {
	return strings.EqualFold(strings.TrimSpace(os.Getenv("WORB_ENABLE_SQL_CONSOLE")), "true")
}

func sqlConsoleAllowed(enforced, legacy, flag bool) bool {
	if enforced {
		return false
	}
	return legacy || flag
}

func (s *Server) apiQuery(w http.ResponseWriter, r *http.Request) {
	if !sqlConsoleEnabled() {
		http.NotFound(w, r)
		return
	}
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
	if err != nil || (auth.RequestScoped(r.Context()) && project.Entity != auth.EntityFromContext(r.Context())) {
		http.Error(w, "project not found", http.StatusNotFound)
		return
	}
	http.Redirect(w, r, "/projects/"+project.ID, http.StatusFound)
}

// wandbRunRedirect 将 wandb 风格的 run 链接重定向到 Console 对应的 run 页面；未配置 Console 地址时回退到 worb 内置页面。
// wandbRunRedirect redirects wandb-style run links to the matching Console run page, falling back to the built-in worb UI when the Console origin is unset.
func (s *Server) wandbRunRedirect(w http.ResponseWriter, r *http.Request) {
	entity := chi.URLParam(r, "entity")
	projectName := chi.URLParam(r, "project")
	runName := chi.URLParam(r, "runName")
	project, err := s.store.GetProjectByName(entity, projectName)
	if err != nil || (auth.RequestScoped(r.Context()) && project.Entity != auth.EntityFromContext(r.Context())) {
		http.Error(w, "project not found", http.StatusNotFound)
		return
	}
	run, err := s.store.GetRunByName(project.ID, runName)
	if err != nil {
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}
	// Agent: 优先跳转到 Console 的 Training Board run 页，使用内部 run.ID 而非 URL 里的短 name。
	if base := consoleWebBaseURL(); base != "" {
		// Agent: 禁止缓存重定向，避免中间层缓存过期目标地址。
		w.Header().Set("Cache-Control", "no-store")
		// Agent: run.ID 做路径转义，防止异常字符影响 Location。
		http.Redirect(w, r, base+"/training-board/runs/"+url.PathEscape(run.ID), http.StatusFound)
		return
	}
	// Agent: 本地或未配置环境保持原有 worb 内置页面跳转。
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
	if auth.RequestScoped(r.Context()) {
		stored, err := s.store.GetStoredFile(token)
		// Agent: 上传和下载必须用同一套归属规则（run → project），否则行上的冗余
		// entity 一旦漂移，就会出现“能登记、不能写入/读取”。
		if err != nil || !s.fileBelongsToEntity(stored, auth.EntityFromContext(r.Context())) {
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
	if auth.RequestScoped(r.Context()) && !s.fileBelongsToEntity(file, auth.EntityFromContext(r.Context())) {
		http.NotFound(w, r)
		return
	}
	if file.LocalPath != "" {
		if _, err := os.Stat(file.LocalPath); err == nil {
			// Agent: 本地文件也按附件返回，浏览器一律下载而不是内联渲染；
			// 本地文件名是 token，这里用登记时的原始文件名。
			w.Header().Set("Content-Disposition", filecloud.AttachmentDisposition(file.Name, token))
			http.ServeFile(w, r, file.LocalPath)
			return
		}
	}
	if file.ObjectKey != "" {
		url, err := s.cloud.SignAttachment(r.Context(), file.ObjectKey, file.Name)
		if err == nil && url != "" {
			http.Redirect(w, r, url, http.StatusFound)
			return
		}
		// Agent: 签名失败否则只剩 404，日志里必须留痕，否则线上无法区分“没对象”和“签不出地址”。
		if err != nil {
			log.Printf("sign download for %s failed: %v", token, err)
		}
	}
	http.NotFound(w, r)
}

// fileBelongsToEntity 判断文件是否属于 entity。
// fileBelongsToEntity reports whether the file belongs to entity.
// files.entity 只是登记时的冗余列：历史行可能为空，也可能来自旧的 entity 规则，
// 而列表接口（apiGetFiles）用的是 run → project 的归属。下载必须与列表保持一致，
// 否则会出现“列表能看到、点下载 404”。
func (s *Server) fileBelongsToEntity(file *store.StoredFile, entity string) bool {
	if file == nil {
		return false
	}
	if run, err := s.store.GetRun(file.RunID); err == nil {
		if project, err := s.store.GetProject(run.ProjectID); err == nil {
			return project.Entity == entity
		}
	}
	// run/project 已不存在时回退到行上的 entity，保持旧行为。
	return file.Entity == entity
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
