package store

import "testing"

func TestUpsertRunEnforcesEntityForClientID(t *testing.T) {
	db := setupTestDB(t)
	owned, err := db.UpsertRun(UpsertRunParams{Entity: "1000000001", Project: "entity-guard", Name: "r1"})
	if err != nil {
		t.Fatalf("create run: %v", err)
	}

	if _, err := db.UpsertRun(UpsertRunParams{
		ID: owned.ID, Entity: "1000000002", Project: "entity-guard", Name: "r1",
		State: "finished", EnforceEntity: true,
	}); err == nil {
		t.Fatal("cross-entity update must fail")
	}
	got, err := db.GetRun(owned.ID)
	if err != nil || got.State == "finished" {
		t.Fatalf("victim run changed: %+v %v", got, err)
	}

	if _, err := db.UpsertRun(UpsertRunParams{
		ID: owned.ID, Entity: "1000000001", Project: "entity-guard", Name: "r1",
		State: "finished", EnforceEntity: true,
	}); err != nil {
		t.Fatalf("same-entity update: %v", err)
	}
	got, err = db.GetRun(owned.ID)
	if err != nil || got.State != "finished" {
		t.Fatalf("state=%q err=%v", got.State, err)
	}
}
