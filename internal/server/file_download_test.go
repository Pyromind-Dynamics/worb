package server

import (
	"testing"

	"github.com/sarna/worb/internal/store"
)

func newDownloadTestServer(t *testing.T) (*Server, *store.DB) {
	t.Helper()
	dir := t.TempDir()
	db, err := store.New(dir, "sqlite")
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	s := &Server{
		config: Config{Host: "127.0.0.1", Port: 18083, DataDir: dir, DBEngine: "sqlite"},
		store:  db,
	}
	return s, db
}

// 下载和列表必须用同一个归属来源：列表走 run → project，行上的 entity 只是
// 登记时的冗余列，历史行可能为空。否则会出现“列表能看到、点下载 404”。
func TestFileBelongsToEntityFollowsRunProject(t *testing.T) {
	s, db := newDownloadTestServer(t)
	run, err := db.UpsertRun(store.UpsertRunParams{Entity: "1000002036", Project: "demo", Name: "r1"})
	if err != nil {
		t.Fatalf("UpsertRun: %v", err)
	}

	const fileID = "run-drifted"
	if err := db.InsertPendingRunFile(fileID, run.ID, "a.log", "/files/upload/"+fileID, ""); err != nil {
		t.Fatalf("InsertPendingRunFile: %v", err)
	}
	file, err := db.GetStoredFile(fileID)
	if err != nil {
		t.Fatalf("GetStoredFile: %v", err)
	}
	if file.Entity != "" {
		t.Fatalf("test needs an empty legacy entity, got %q", file.Entity)
	}

	if !s.fileBelongsToEntity(file, "1000002036") {
		t.Fatal("owner must be allowed even when files.entity is empty")
	}
	if s.fileBelongsToEntity(file, "999") {
		t.Fatal("other entity must be rejected")
	}
}

func TestFileBelongsToEntityFallsBackWhenRunMissing(t *testing.T) {
	s, db := newDownloadTestServer(t)
	run, err := db.UpsertRun(store.UpsertRunParams{Entity: "1000002036", Project: "demo", Name: "r1"})
	if err != nil {
		t.Fatalf("UpsertRun: %v", err)
	}

	const fileID = "run-orphan"
	if err := db.InsertPendingRunFile(fileID, run.ID, "a.log", "/files/upload/"+fileID, "1000002036"); err != nil {
		t.Fatalf("InsertPendingRunFile: %v", err)
	}
	file, err := db.GetStoredFile(fileID)
	if err != nil {
		t.Fatalf("GetStoredFile: %v", err)
	}
	// run 被软删后查不到，归属只能回退到行上的 entity。
	if err := db.DeleteRun(run.ID); err != nil {
		t.Fatalf("DeleteRun: %v", err)
	}

	if !s.fileBelongsToEntity(file, "1000002036") {
		t.Fatal("orphan row must fall back to files.entity")
	}
	if s.fileBelongsToEntity(file, "999") {
		t.Fatal("other entity must be rejected")
	}
}
