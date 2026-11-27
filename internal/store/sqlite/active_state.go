package sqlite

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"time"
)

// ActiveStateFileName is the file written next to the database after every change to the
// active accounts. It lets tools outside the switcher, such as a terminal status line, show
// which account serves each model family without opening the database, which holds OAuth
// tokens. It holds e-mail addresses only, never tokens, and is written on change, never on a
// timer.
//
//	{"global": "a@x.com", "categories": {"gemini": "b@x.com", "claude_gpt": "a@x.com"},
//	 "updated_at": "2026-11-27T10:00:00Z"}
const ActiveStateFileName = "active.json"

type activeState struct {
	Global     string            `json:"global,omitempty"`
	Categories map[string]string `json:"categories"`
	UpdatedAt  string            `json:"updated_at"`
}

// publishActiveState rewrites the active-state file from the database. Best effort: a
// failure never fails the change that triggered it.
//
// The read and the write both happen inside a write transaction (_txlock=immediate), which
// SQLite serialises across processes. Several switcher processes share one database, so
// without that a process could read before another's switch and write after it, leaving
// stale content as the last write.
func (r *AccountRepository) publishActiveState(ctx context.Context) {
	if r.activeFile == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return
	}
	defer func() { _ = tx.Rollback() }()

	st := activeState{Categories: map[string]string{}}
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
	st.UpdatedAt = time.Now().UTC().Format(time.RFC3339)

	_ = writeFileAtomic(r.activeFile, st)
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
