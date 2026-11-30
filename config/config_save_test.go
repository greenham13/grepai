package config

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A watcher saves last_index_time while searches in other processes read the
// config. Every read must see a whole config, never an empty or partial one.
func TestConfigSaveNeverExposesPartialFile(t *testing.T) {
	root := t.TempDir()
	cfg := DefaultConfig()
	cfg.Embedder.Provider = "ollama"
	if err := cfg.Save(root); err != nil {
		t.Fatalf("initial save: %v", err)
	}
	configPath := GetConfigPath(root)

	var stop atomic.Bool
	var torn atomic.Int64
	var reads atomic.Int64
	var readErr atomic.Value
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				data, err := os.ReadFile(configPath)
				if err != nil {
					readErr.Store(err)
					return
				}
				reads.Add(1)
				if !strings.Contains(string(data), "provider: ollama") || !strings.Contains(string(data), "\nwatch:") {
					torn.Add(1)
				}
			}
		}()
	}
	deadline := time.Now().Add(time.Second)
	saves := 0
	for time.Now().Before(deadline) {
		cfg.Watch.LastIndexTime = time.Now()
		if err := cfg.Save(root); err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("save %d: %v", saves, err)
		}
		saves++
	}
	stop.Store(true)
	wg.Wait()
	if err, _ := readErr.Load().(error); err != nil {
		t.Fatalf("read failed during saves: %v", err)
	}
	if reads.Load() == 0 || saves == 0 {
		t.Fatalf("no overlap exercised: reads=%d saves=%d", reads.Load(), saves)
	}
	if n := torn.Load(); n != 0 {
		t.Fatalf("%d of %d reads saw a partial config across %d saves", n, reads.Load(), saves)
	}
	entries, err := os.ReadDir(filepath.Dir(configPath))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name() != ConfigFileName {
			t.Errorf("save left %s behind", entry.Name())
		}
	}
	info, err := os.Stat(configPath)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0600 {
		t.Errorf("config mode = %v, want 0600", info.Mode().Perm())
	}
}

// Separate indexes may share one config through a symlink; saving through
// the link must update the shared file, not replace the link.
func TestConfigSaveKeepsSymlinkedConfig(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks need extra privileges on Windows")
	}
	root := t.TempDir()
	shared := filepath.Join(t.TempDir(), "shared.yaml")
	if err := os.WriteFile(shared, []byte("version: 1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(GetConfigDir(root), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(shared, GetConfigPath(root)); err != nil {
		t.Fatal(err)
	}
	cfg := DefaultConfig()
	cfg.Embedder.Provider = "lmstudio"
	if err := cfg.Save(root); err != nil {
		t.Fatalf("save: %v", err)
	}
	info, err := os.Lstat(GetConfigPath(root))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode()&os.ModeSymlink == 0 {
		t.Fatal("save replaced the config symlink with a regular file")
	}
	data, err := os.ReadFile(shared)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "provider: lmstudio") {
		t.Fatalf("shared config not updated:\n%s", data)
	}
}
