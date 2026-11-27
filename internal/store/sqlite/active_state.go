package sqlite

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"time"
)

// ActiveStateFileName is the file written next to the database after every change to the
// active accounts or to their stored quota. It lets tools outside the switcher, such as a
// terminal status line, show which account serves each model family and how much of its quota
// is left, without opening the database, which holds OAuth tokens. It holds e-mail addresses and
// quota numbers only, never tokens, and is written on change, never on a timer of its own.
//
//	{"global": "a@x.com",
//	 "categories": {"gemini": "b@x.com", "claude_gpt": "a@x.com"},
//	 "quota": {"a@x.com": [{"bucket_id": "...", "display_name": "...", "window": "WEEKLY",
//	                        "remaining_fraction": 0.95, "reset_time": "2026-12-04T01:15:00Z",
//	                        "updated_at": "2026-11-27T07:40:00Z"}], "b@x.com": [...]},
//	 "updated_at": "2026-11-27T10:00:00Z"}
//
// "quota" lists only the accounts named in "global" or "categories".
const ActiveStateFileName = "active.json"

type activeBucket struct {
	BucketID          string  `json:"bucket_id"`
	DisplayName       string  `json:"display_name,omitempty"`
	Window            string  `json:"window,omitempty"`
	RemainingFraction float64 `json:"remaining_fraction"`
	RemainingAmount   int64   `json:"remaining_amount,omitempty"`
	ResetTime         string  `json:"reset_time,omitempty"`
	UpdatedAt         string  `json:"updated_at,omitempty"`
}

type activeState struct {
	Global     string                    `json:"global,omitempty"`
	Categories map[string]string         `json:"categories"`
	Quota      map[string][]activeBucket `json:"quota"`
	UpdatedAt  string                    `json:"updated_at"`
}

// activeStatePath is where the active-state file for db lives; empty for an in-memory database.
func activeStatePath(db *DB) string {
	if db == nil || db.path == "" {
		return ""
	}
	return filepath.Join(filepath.Dir(db.path), ActiveStateFileName)
}

// publishActiveState rewrites the active-state file at path from the database. Best effort: a
// failure never fails the change that triggered it.
//
// The read and the write both happen inside a write transaction (_txlock=immediate), which
// SQLite serialises across processes. Several switcher processes share one database, so
// without that a process could read before another's change and write after it, leaving
// stale content as the last write.
func publishActiveState(ctx context.Context, db *DB, path string) {
	if path == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return
	}
	defer func() { _ = tx.Rollback() }()

	st := activeState{Categories: map[string]string{}, Quota: map[string][]activeBucket{}}
	_ = tx.QueryRowContext(ctx, "SELECT email FROM accounts WHERE is_active = 1 LIMIT 1").Scan(&st.Global)

	rows, err := tx.QueryContext(ctx, `
		SELECT aca.category, a.email
		FROM active_category_accounts aca
		JOIN accounts a ON a.id = aca.account_id
	`)
	if err != nil {
		return
	}
	for rows.Next() {
		var category, email string
		if rows.Scan(&category, &email) == nil {
			st.Categories[category] = email
		}
	}
	if rows.Close() != nil || rows.Err() != nil {
		return
	}

	rows, err = tx.QueryContext(ctx, `
		SELECT a.email, qb.bucket_id, qb.display_name, qb.window, qb.remaining_fraction,
		       qb.remaining_amount, qb.reset_time, qb.updated_at
		FROM quota_buckets qb
		JOIN accounts a ON a.id = qb.account_id
		WHERE a.is_active = 1 OR a.id IN (SELECT account_id FROM active_category_accounts)
		ORDER BY a.email, qb.bucket_id
	`)
	if err != nil {
		return
	}
	for rows.Next() {
		var email string
		var b activeBucket
		if rows.Scan(&email, &b.BucketID, &b.DisplayName, &b.Window, &b.RemainingFraction,
			&b.RemainingAmount, &b.ResetTime, &b.UpdatedAt) == nil {
			st.Quota[email] = append(st.Quota[email], b)
		}
	}
	if rows.Close() != nil || rows.Err() != nil {
		return
	}
	st.UpdatedAt = time.Now().UTC().Format(time.RFC3339)

	_ = writeFileAtomic(path, st)
}

// publishActiveState rewrites the active-state file after a change to the active accounts.
func (r *AccountRepository) publishActiveState(ctx context.Context) {
	publishActiveState(ctx, r.db, r.activeFile)
}

// writeFileAtomic writes v as JSON to path through a temp file and a rename, so a reader
// never sees a half-written file. The file is readable by the owner only.
func writeFileAtomic(path string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".active-*.json")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer func() { _ = os.Remove(tmp) }() // no-op after a successful rename
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return err
	}
	if _, err := f.Write(append(data, '\n')); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
