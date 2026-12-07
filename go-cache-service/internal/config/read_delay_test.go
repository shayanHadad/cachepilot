package config

import (
	"os"
	"path/filepath"
	"testing"
)

// loadForDelayTest loads a configuration made only of defaults and
// environment overrides.
func loadForDelayTest(t *testing.T) (*Config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return Load(path)
}

func TestReadDelayIsOffByDefault(t *testing.T) {
	cfg, err := loadForDelayTest(t)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Mongo.ReadDelayMs != 0 {
		t.Fatalf("ReadDelayMs = %d, want 0", cfg.Mongo.ReadDelayMs)
	}
}

func TestReadDelayEnvOverride(t *testing.T) {
	t.Setenv("CACHEPILOT_MONGO_READ_DELAY_MS", "3")
	cfg, err := loadForDelayTest(t)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Mongo.ReadDelayMs != 3 {
		t.Fatalf("ReadDelayMs = %d, want 3", cfg.Mongo.ReadDelayMs)
	}
}

func TestReadDelayRejectsOutOfRangeValues(t *testing.T) {
	for _, v := range []string{"-1", "101"} {
		t.Setenv("CACHEPILOT_MONGO_READ_DELAY_MS", v)
		if _, err := loadForDelayTest(t); err == nil {
			t.Fatalf("a read delay of %s should be rejected", v)
		}
	}
	t.Setenv("CACHEPILOT_MONGO_READ_DELAY_MS", "100")
	if _, err := loadForDelayTest(t); err != nil {
		t.Fatalf("a read delay of 100 should be accepted: %v", err)
	}
}
