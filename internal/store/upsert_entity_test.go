package store

import "testing"

func TestUpsertRunRejectsDeletedRunIDWithoutCreatingProject(t *testing.T) {
	db := setupTestDB(t)
	run, err := db.UpsertRun(UpsertRunParams{Entity: "1000000101", Project: "deleted-id", Name: "r1"})
	if err != nil {
		t.Fatalf("create run: %v", err)
	}
	if err := db.DeleteRun(run.ID); err != nil {
		t.Fatalf("delete run: %v", err)
	}

	if _, err := db.UpsertRun(UpsertRunParams{
		ID: run.ID, Entity: "1000000102", Project: "fresh-project", Name: "r2",
	}); err == nil {
		t.Fatal("reusing a soft-deleted run id must fail")
	}
	if _, err := db.GetProjectByName("1000000102", "fresh-project"); err == nil {
		t.Fatal("rejected run id must not create a project")
	}
}

// 与 master 一致：带客户端 id 命中已有 run 时直接更新，不再额外校验 entity。
func TestUpsertRunUpdatesExistingRunByClientID(t *testing.T) {
	db := setupTestDB(t)
	owned, err := db.UpsertRun(UpsertRunParams{Entity: "1000000001", Project: "entity-guard", Name: "r1"})
	if err != nil {
		t.Fatalf("create run: %v", err)
	}

	if _, err := db.UpsertRun(UpsertRunParams{
		ID: owned.ID, Entity: "1000000002", Project: "entity-guard", Name: "r1",
		State: "finished",
	}); err != nil {
		t.Fatalf("update by client id: %v", err)
	}
	got, err := db.GetRun(owned.ID)
	if err != nil || got.State != "finished" {
		t.Fatalf("state=%q err=%v", got.State, err)
	}
}
