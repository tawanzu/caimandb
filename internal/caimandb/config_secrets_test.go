package caimandb

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestConfig_SecretsNeverInJSON covers the fix for a real, exploitable
// bug: SaveToFile used to write the literal string "REDACTED" in place
// of QueryPassword before persisting the auto-generated config, but
// LoadFromFile had no way to tell "REDACTED" apart from a real
// password -- so every restart after the first one silently loaded
// that fixed, guessable string back in as the actual login credential.
// QueryPassword and JWTSecret are now json:"-" (config.go): never
// written to the file, never read from it either. This test checks
// both directions plus the Validate() defense-in-depth against the
// project's own old example placeholder values.
func TestConfig_SecretsNeverInJSON(t *testing.T) {
	t.Run("SaveToFile omits both secrets from the JSON entirely", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.QueryPassword = "super-secret-password"
		cfg.JWTSecret = "super-secret-jwt-key"
		cfg.DataRoot = t.TempDir()

		path := filepath.Join(t.TempDir(), "caimandb.conf")
		if err := cfg.SaveToFile(path); err != nil {
			t.Fatalf("SaveToFile failed: %v", err)
		}

		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading saved config failed: %v", err)
		}
		text := string(raw)
		if strings.Contains(text, "super-secret-password") || strings.Contains(text, "REDACTED") {
			t.Errorf("saved config file contains the password or the old REDACTED placeholder:\n%s", text)
		}
		if strings.Contains(text, "super-secret-jwt-key") {
			t.Errorf("saved config file contains the JWT secret:\n%s", text)
		}
		if strings.Contains(text, "query_password") || strings.Contains(text, "jwt_secret") {
			t.Errorf("saved config file still mentions query_password/jwt_secret as keys at all:\n%s", text)
		}

		// Sanity: everything else non-secret did get saved (this isn't
		// testing an empty file).
		var roundtrip map[string]any
		if err := json.Unmarshal(raw, &roundtrip); err != nil {
			t.Fatalf("saved config isn't valid JSON: %v", err)
		}
		if _, ok := roundtrip["data_root"]; !ok {
			t.Errorf("saved config is missing data_root -- SaveToFile may have written nothing useful")
		}
	})

	t.Run("LoadFromFile ignores query_password/jwt_secret keys if present in an old-style file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "old.conf")
		oldStyleJSON := `{
			"data_root": "./data",
			"cache_mb": 128,
			"l2_cache_mb": 128,
			"query_password": "leftover-from-an-old-config-file",
			"jwt_secret": "leftover-jwt-secret"
		}`
		if err := os.WriteFile(path, []byte(oldStyleJSON), 0600); err != nil {
			t.Fatalf("writing test fixture failed: %v", err)
		}

		cfg := DefaultConfig()
		originalPassword := cfg.QueryPassword
		originalSecret := cfg.JWTSecret

		if err := cfg.LoadFromFile(path); err != nil {
			t.Fatalf("LoadFromFile failed: %v", err)
		}

		if cfg.QueryPassword != originalPassword {
			t.Errorf("QueryPassword changed to %q from the old config file's leftover key -- json:\"-\" should have made this impossible", cfg.QueryPassword)
		}
		if cfg.JWTSecret != originalSecret {
			t.Errorf("JWTSecret changed to %q from the old config file's leftover key -- json:\"-\" should have made this impossible", cfg.JWTSecret)
		}
		// The non-secret fields in the same file must still load normally.
		if cfg.CacheMB != 128 {
			t.Errorf("CacheMB = %d, want 128 -- LoadFromFile should still apply non-secret fields", cfg.CacheMB)
		}
	})

	t.Run("Validate rejects the project's own known placeholder values", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			mutate  func(*Config)
			wantErr string
		}{
			{"jwt placeholder", func(c *Config) { c.JWTSecret = "change-me-in-production" }, "jwt_secret"},
			{"password placeholder", func(c *Config) { c.QueryPassword = "change-me" }, "query_password"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cfg := DefaultConfig()
				cfg.DataRoot = t.TempDir()
				tc.mutate(cfg)
				err := cfg.Validate()
				if err == nil {
					t.Fatalf("Validate() succeeded with a known-insecure placeholder set, want an error")
				}
				if !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("Validate() error = %q, want it to mention %q", err.Error(), tc.wantErr)
				}
			})
		}
	})

	t.Run("DefaultConfig secrets are random, not empty or a known placeholder", func(t *testing.T) {
		a := DefaultConfig()
		b := DefaultConfig()
		if a.QueryPassword == "" || a.JWTSecret == "" {
			t.Fatalf("DefaultConfig produced an empty secret: password=%q secret=%q", a.QueryPassword, a.JWTSecret)
		}
		if a.QueryPassword == b.QueryPassword {
			t.Errorf("two DefaultConfig() calls produced the same QueryPassword -- not actually random")
		}
		if a.JWTSecret == b.JWTSecret {
			t.Errorf("two DefaultConfig() calls produced the same JWTSecret -- not actually random")
		}
	})
}
