package rodedb_test

import (
	"errors"
	"path/filepath"
	"testing"

	rodedb "github.com/j4crev/rodedb/bindings/go"
)

func TestSQLSearchTransactionsAndReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store")
	db, err := rodedb.Open(dir, &rodedb.Options{MemoryLimitBytes: 16 * 1024 * 1024})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	err = db.ExecDDL(`
		CREATE TABLE docs (
			id UINT PRIMARY KEY,
			org_id UINT NOT NULL,
			title TEXT NOT NULL,
			body TEXT NOT NULL,
			embedding JSONB NOT NULL
		);
		CREATE INDEX idx_docs_org ON docs (org_id ASC);
		CREATE FULLTEXT INDEX idx_docs_body ON docs (body);
		CREATE VECTOR INDEX idx_docs_emb ON docs (embedding) DIMENSIONS 4 METRIC COSINE;
	`)
	if err != nil {
		t.Fatalf("ExecDDL failed: %v", err)
	}

	_, err = db.Transact(func(tx *rodedb.Tx) error {
		if _, err := tx.Exec(
			`INSERT INTO docs (id, org_id, title, body, embedding) VALUES ($1, $2, $3, $4, $5)`,
			1, 42, "Storage", "Embedded Rust database for larger than memory datasets", []float64{1, 0, 0, 0},
		); err != nil {
			return err
		}
		_, err := tx.Exec(
			`INSERT INTO docs (id, org_id, title, body, embedding) VALUES ($1, $2, $3, $4, $5)`,
			2, 42, "Search", "Rust database with BM25 keyword and vector search", []float64{0.7, 0.7, 0, 0},
		)
		return err
	})
	if err != nil {
		t.Fatalf("Transact failed: %v", err)
	}

	// BM25 Full-Text search
	fts, err := db.Query(
		`SELECT id, title, BM25(body, $1) AS score FROM docs WHERE body MATCH $1 ORDER BY score DESC LIMIT 5`,
		"rust database",
	)
	if err != nil {
		t.Fatalf("FTS query failed: %v", err)
	}
	if len(fts.Rows) != 2 {
		t.Fatalf("expected 2 FTS rows, got %d", len(fts.Rows))
	}

	// Filtered vector search
	vecRes, err := db.Query(
		`SELECT id, title, DISTANCE(embedding, $1) AS dist FROM docs WHERE org_id = $2 AND embedding NEAR $1 LIMIT 1`,
		[]float64{0.99, 0.05, 0, 0}, 42,
	)
	if err != nil {
		t.Fatalf("vector query failed: %v", err)
	}
	var nearest []struct {
		ID    uint64  `json:"id"`
		Title string  `json:"title"`
		Dist  float64 `json:"dist"`
	}
	if err := vecRes.DecodeRows(&nearest); err != nil {
		t.Fatalf("DecodeRows failed: %v", err)
	}
	if len(nearest) != 1 || nearest[0].ID != 1 {
		t.Fatalf("expected nearest id=1, got %+v", nearest)
	}

	// Shadow overlay writes are visible inside the shadow tx, not persisted live
	shadow, err := db.BeginShadow()
	if err != nil {
		t.Fatalf("BeginShadow failed: %v", err)
	}
	if _, err := shadow.Exec(
		`INSERT INTO docs (id, org_id, title, body, embedding) VALUES ($1, $2, $3, $4, $5)`,
		99, 42, "Shadow", "ephemeral", []float64{0, 1, 0, 0},
	); err != nil {
		t.Fatalf("shadow insert failed: %v", err)
	}
	shadowRes, err := shadow.Query(`SELECT id FROM docs WHERE id = $1`, 99)
	if err != nil || len(shadowRes.Rows) != 1 {
		t.Fatalf("expected shadow row visible inside shadow tx: err=%v rows=%d", err, len(shadowRes.Rows))
	}
	_ = shadow.Rollback()

	liveCheck, err := db.Query(`SELECT id FROM docs WHERE id = $1`, 99)
	if err != nil || len(liveCheck.Rows) != 0 {
		t.Fatalf("expected shadow row absent from live store: err=%v rows=%d", err, len(liveCheck.Rows))
	}

	// Checkpoint & Stats
	if _, err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint failed: %v", err)
	}
	st, err := db.Stats()
	if err != nil {
		t.Fatalf("Stats failed: %v", err)
	}
	if st.CommittedSeq == 0 || st.EntryCount == 0 {
		t.Fatalf("unexpected stats: %+v", st)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Reopen and verify persistence
	reopened, err := rodedb.Open(dir, nil)
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer reopened.Close()

	after, err := reopened.Query(`SELECT id FROM docs ORDER BY id ASC`)
	if err != nil || len(after.Rows) != 2 {
		t.Fatalf("expected 2 persisted rows after reopen, got err=%v rows=%d", err, len(after.Rows))
	}
}

func TestSSIConflictDetection(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ssi")
	db, err := rodedb.Open(dir, nil)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer db.Close()

	if err := db.ExecDDL(`CREATE TABLE accounts (id UINT PRIMARY KEY, bal INT NOT NULL)`); err != nil {
		t.Fatalf("ExecDDL failed: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO accounts (id, bal) VALUES (1, 100), (2, 100)`); err != nil {
		t.Fatalf("insert failed: %v", err)
	}

	tx1, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin tx1: %v", err)
	}
	defer tx1.Rollback()
	tx2, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin tx2: %v", err)
	}
	defer tx2.Rollback()

	// Both transactions read account 1 and update account 1 -> second commit must hit ErrConflict.
	if _, err := tx1.Query(`SELECT bal FROM accounts WHERE id = $1`, 1); err != nil {
		t.Fatalf("tx1 select: %v", err)
	}
	if _, err := tx2.Query(`SELECT bal FROM accounts WHERE id = $1`, 1); err != nil {
		t.Fatalf("tx2 select: %v", err)
	}
	if _, err := tx1.Exec(`UPDATE accounts SET bal = 90 WHERE id = $1`, 1); err != nil {
		t.Fatalf("tx1 update: %v", err)
	}
	if _, err := tx2.Exec(`UPDATE accounts SET bal = 80 WHERE id = $1`, 1); err != nil {
		t.Fatalf("tx2 update: %v", err)
	}

	if _, err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 commit failed: %v", err)
	}
	if _, err := tx2.Commit(); !errors.Is(err, rodedb.ErrConflict) {
		t.Fatalf("expected ErrConflict on tx2 commit, got %v", err)
	}
}
