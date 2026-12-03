package server

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"

	gqlgraphql "github.com/99designs/gqlgen/graphql"
	"github.com/99designs/gqlgen/graphql/handler"
	"github.com/99designs/gqlgen/graphql/playground"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/sarna/worb/internal/auth"
	"github.com/sarna/worb/internal/filestore"
	"github.com/sarna/worb/internal/filestream"
	"github.com/sarna/worb/internal/graphql"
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
	router *chi.Mux
}

func New(cfg Config) (*Server, error) {
	db, err := store.New(cfg.DataDir, cfg.DBEngine)
	if err != nil {
		return nil, fmt.Errorf("init store: %w", err)
	}

	filesDir := filepath.Join(cfg.DataDir, "files")
	fs, err := filestore.New(filesDir)
	if err != nil {
		return nil, fmt.Errorf("init filestore: %w", err)
	}

	s := &Server{
		config: cfg,
		store:  db,
		files:  fs,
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
	}
	gqlSrv := handler.NewDefaultServer(graphql.NewExecutableSchema(graphql.Config{Resolvers: gqlResolver}))
	gqlSrv.SetErrorPresenter(func(ctx context.Context, err error) *gqlerror.Error {
		gqlErr := gqlgraphql.DefaultErrorPresenter(ctx, err)
		log.Printf("GraphQL error: %s (path: %v, extensions: %v)", gqlErr.Message, gqlErr.Path, gqlErr.Extensions)
		return gqlErr
	})

	r.Handle("/static/*", http.FileServer(http.FS(ui.Static)))

	// Training / wandb write path: keep the existing Bearer behavior. These
	// routes do not require a portal login cookie.
	r.Group(func(r chi.Router) {
		r.Use(auth.RequireIdentity)

		r.Handle("/graphql", graphql.BaseURLMiddleware(gqlSrv))
		r.Handle("/playground", playground.Handler("worb", "/graphql"))

		fsHandler := &filestream.Handler{Store: s.store}
		r.Post("/files/{entity}/{project}/{run}/file_stream", fsHandler.ServeHTTP)

		r.Put("/files/upload/{token}", s.handleFileUpload)
		r.Get("/files/upload/{token}", s.handleFileDownload)

		r.Get("/api/v1/viewer", func(w http.ResponseWriter, r *http.Request) {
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
	// portal session. A forged or unrelated Bearer key cannot read projects.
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
		log.Fatalf("fatal: cannot load portal JWT secret: %v", err)
	}
	if !auth.Enforced() && !auth.AllowLegacyAuth() {
		log.Fatalf("fatal: PORTAL_JWT_SECRET/PORTAL_JWT_SECRET_FILE is not configured; set WORB_ALLOW_LEGACY_AUTH=true only for local single-user mode")
	}
	addr := fmt.Sprintf("%s:%d", s.config.Host, s.config.Port)
	log.Printf("worb listening on http://%s (db: %s)", addr, s.config.DBEngine)
	if auth.Enforced() {
		log.Printf("portal JWT authentication enabled")
	} else {
		log.Printf("WARNING: running in legacy no-auth mode (WORB_ALLOW_LEGACY_AUTH=true)")
	}
	return http.ListenAndServe(addr, s.router)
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

func (s *Server) apiListProjects(w http.ResponseWriter, r *http.Request) {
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

func (s *Server) handleFileUpload(w http.ResponseWriter, r *http.Request) {
	token := chi.URLParam(r, "token")
	if !isSafeFileToken(token) {
		http.Error(w, "invalid file token", http.StatusBadRequest)
		return
	}
	if auth.Enforced() {
		// Artifact uploads only create a token (no files row); only enforce
		// run ownership when the token is known to belong to a run file.
		if file, err := s.store.GetFile(token); err == nil {
			if _, ok := s.authorizeRun(r, file.RunID); !ok {
				http.Error(w, "file not found", http.StatusNotFound)
				return
			}
		}
	}
	s.files.Upload(w, r)
	if token != "" {
		if info, err := s.files.Stat(token); err == nil {
			s.store.UpdateFileSize(token, info.Size())
		}
	}
}

func (s *Server) handleFileDownload(w http.ResponseWriter, r *http.Request) {
	token := chi.URLParam(r, "token")
	if !isSafeFileToken(token) {
		http.Error(w, "invalid file token", http.StatusBadRequest)
		return
	}
	if auth.Enforced() {
		if file, err := s.store.GetFile(token); err == nil {
			if _, ok := s.authorizeRun(r, file.RunID); !ok {
				http.Error(w, "file not found", http.StatusNotFound)
				return
			}
		}
	}
	s.files.Download(w, r)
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
