package sqlite_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Muriel-Gasparini/antigravity-account-switcher/internal/domain"
	"github.com/Muriel-Gasparini/antigravity-account-switcher/internal/store/sqlite"
)

type activeFile struct {
	Global     string            `json:"global"`
	Categories map[string]string `json:"categories"`
	UpdatedAt  string            `json:"updated_at"`
}

func openActiveStore(t *testing.T) (string, *sqlite.DB, *sqlite.AccountRepository) {
	t.Helper()
	dir := t.TempDir()
	db, err := sqlite.Open(filepath.Join(dir, "accounts.db"))
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return filepath.Join(dir, sqlite.ActiveStateFileName), db, sqlite.NewAccountRepository(db)
}

func readActive(t *testing.T, path string) activeFile {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var st activeFile
	if err := json.Unmarshal(data, &st); err != nil {
		t.Fatalf("parse %s: %v (%q)", path, err, data)
	}
	return st
}

func addAccount(t *testing.T, repo *sqlite.AccountRepository, id, email string, active bool) {
	t.Helper()
	err := repo.Create(context.Background(), &domain.Account{
		ID: id, Email: email, RefreshToken: "rt-secret-" + id, AccessToken: "at-secret-" + id,
		TokenExpiry: time.Now().Add(time.Hour), IsActive: active, Status: domain.AccountStatusActive,
	})
	if err != nil {
		t.Fatalf("create %s: %v", id, err)
	}
}

func TestActiveState_WrittenAtStartEvenWithNoAccounts(t *testing.T) {
	path, _, _ := openActiveStore(t)
	st := readActive(t, path)
	if st.Global != "" || len(st.Categories) != 0 || st.UpdatedAt == "" {
		t.Fatalf("empty pool: got %+v", st)
	}
}

func TestActiveState_FollowsEverySwitch(t *testing.T) {
	path, _, repo := openActiveStore(t)
	ctx := context.Background()

	addAccount(t, repo, "a", "alpha@gmail.com", true)
	addAccount(t, repo, "b", "beta@gmail.com", false)
	st := readActive(t, path)
	if st.Global != "alpha@gmail.com" || st.Categories["gemini"] != "alpha@gmail.com" ||
		st.Categories["claude_gpt"] != "alpha@gmail.com" {
		t.Fatalf("after create: %+v", st)
	}

	// A per-family switch moves that family, and the global pointer, to the new account.
	if err := repo.SetActiveForCategory(ctx, domain.CategoryGemini, "b"); err != nil {
		t.Fatal(err)
	}
	st = readActive(t, path)
	if st.Categories["gemini"] != "beta@gmail.com" || st.Categories["claude_gpt"] != "alpha@gmail.com" ||
		st.Global != "beta@gmail.com" {
		t.Fatalf("after gemini switch: %+v", st)
	}

	if err := repo.SetActive(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	st = readActive(t, path)
	if st.Global != "alpha@gmail.com" || st.Categories["gemini"] != "alpha@gmail.com" {
		t.Fatalf("after global switch: %+v", st)
	}

	if err := repo.Delete(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	st = readActive(t, path)
	if st.Global != "" || st.Categories["gemini"] != "" {
		t.Fatalf("after deleting the active account: %+v", st)
	}
}

func TestActiveState_RepoAcrossProcessesSeesLatest(t *testing.T) {
	// A second repository on the same database (as a second switcher process would have)
	// rewrites the file from the database, so its write carries the first one's switch too.
	path, db, repo := openActiveStore(t)
	addAccount(t, repo, "a", "alpha@gmail.com", true)
	addAccount(t, repo, "b", "beta@gmail.com", false)
	other := sqlite.NewAccountRepository(db)
	if err := other.SetActiveForCategory(context.Background(), domain.CategoryClaudeGPT, "b"); err != nil {
		t.Fatal(err)
	}
	if st := readActive(t, path); st.Categories["claude_gpt"] != "beta@gmail.com" {
		t.Fatalf("got %+v", st)
	}
}

func TestActiveState_NoTokensAndOwnerOnly(t *testing.T) {
	path, _, repo := openActiveStore(t)
	addAccount(t, repo, "a", "alpha@gmail.com", true)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "secret") {
		t.Fatalf("token material in the active-state file: %s", data)
	}
	if info, err := os.Stat(path); err == nil && info.Mode().Perm()&0o077 != 0 {
		t.Fatalf("mode %v, want owner-only", info.Mode().Perm())
	}
	matches, _ := filepath.Glob(filepath.Join(filepath.Dir(path), ".active-*.json"))
	if len(matches) != 0 {
		t.Fatalf("temp files left behind: %v", matches)
	}
}

func TestActiveState_InMemoryDatabaseWritesNothing(t *testing.T) {
	db, err := sqlite.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	cwd, _ := os.Getwd()
	repo := sqlite.NewAccountRepository(db)
	addAccount(t, repo, "a", "alpha@gmail.com", true)
	if _, err := os.Stat(filepath.Join(cwd, sqlite.ActiveStateFileName)); err == nil {
		t.Fatal("in-memory database wrote an active-state file")
	}
}

func TestActiveState_ConcurrentSwitchesEndOnTheLatest(t *testing.T) {
	path, db, repo := openActiveStore(t)
	addAccount(t, repo, "a", "alpha@gmail.com", true)
	addAccount(t, repo, "b", "beta@gmail.com", false)
	ctx := context.Background()
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			r := sqlite.NewAccountRepository(db)
			id := "a"
			if i%2 == 1 {
				id = "b"
			}
			_ = r.SetActiveForCategory(ctx, domain.CategoryGemini, id)
		}(i)
	}
	wg.Wait()
	got, err := repo.GetActiveForCategory(ctx, domain.CategoryGemini)
	if err != nil {
		t.Fatal(err)
	}
	if st := readActive(t, path); st.Categories["gemini"] != got.Email {
		t.Fatalf("file says %q, database says %q", st.Categories["gemini"], got.Email)
	}
}
