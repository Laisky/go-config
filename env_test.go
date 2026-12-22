package config

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/require"
)

func envTestFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "settings.yml")
	require.NoError(t, os.WriteFile(path, []byte(content), 0600))
	return path
}

func TestEnvFileOverlay(t *testing.T) {
	path := envTestFile(t, `
server:
  user: preserved
  password: file
  label: file
  port: 80
  enabled: false
  timeout: 1s
  peers: [old]
  limits:
    requests: 10
    burst: 2
`)
	t.Setenv("GO_CONFIG_TEST_SERVER__PASSWORD", "000123")
	t.Setenv("GO_CONFIG_TEST_SERVER__LABEL", "")
	t.Setenv("GO_CONFIG_TEST_SERVER__PORT", "443")
	t.Setenv("GO_CONFIG_TEST_SERVER__ENABLED", "true")
	t.Setenv("GO_CONFIG_TEST_SERVER__TIMEOUT", "2m")
	t.Setenv("GO_CONFIG_TEST__SERVER__PEERS", `["a","b c"]`)
	t.Setenv("GO_CONFIG_TEST__SERVER__LIMITS", `{"burst":5}`)
	t.Setenv("GO_CONFIG_TEST_SERVER__USER_NAME", "alice")
	t.Setenv("GO_CONFIG_TEST_UNRELATED__KEY", "new")
	t.Setenv("GO_CONFIG_OTHER_SERVER__USER", "ignored")

	cfg := New()
	require.NoError(t, cfg.LoadFromFile(path, WithEnvPrefix("GO_CONFIG_TEST")))
	require.Equal(t, "000123", cfg.Get("server.password"))
	require.Equal(t, "", cfg.GetString("server.label"))
	require.True(t, cfg.IsSet("server.label"))
	require.Equal(t, 443, cfg.GetInt("server.port"))
	require.True(t, cfg.GetBool("server.enabled"))
	require.Equal(t, 2*time.Minute, cfg.GetDuration("server.timeout"))
	require.Equal(t, []string{"a", "b c"}, cfg.GetStringSlice("server.peers"))
	require.Equal(t, "preserved", cfg.GetString("server.user"))
	require.Equal(t, "alice", cfg.GetString("server.user_name"))
	require.Equal(t, "new", cfg.GetString("unrelated.key"))
	require.Equal(t, "000123", cfg.GetStringMapString("server")["password"])
	require.Equal(t, 10, cfg.GetInt("server.limits.requests"))
	require.Equal(t, 5, cfg.GetInt("server.limits.burst"))
	type server struct {
		User     string
		UserName string `mapstructure:"user_name"`
		Password string
		Label    string
		Port     int
		Enabled  bool
		Timeout  time.Duration
		Peers    []string
		Limits   map[string]int
	}
	var got struct {
		Server server
	}
	require.NoError(t, cfg.Unmarshal(&got))
	require.Equal(t, server{User: "preserved", UserName: "alice", Password: "000123", Port: 443, Enabled: true, Timeout: 2 * time.Minute, Peers: []string{"a", "b c"}, Limits: map[string]int{"requests": 10, "burst": 5}}, got.Server)
	var partial server
	require.NoError(t, cfg.UnmarshalKey("server", &partial))
	require.Equal(t, got.Server, partial)

	// Existing callers do not read environment by default.
	fileOnly := New()
	require.NoError(t, fileOnly.LoadFromFile(path))
	require.Equal(t, "file", fileOnly.GetString("server.password"))
	require.False(t, fileOnly.IsSet("server.user_name"))
}

func TestEnvPrecedenceAndInclude(t *testing.T) {
	path := envTestFile(t, "include: base.yml\nport: 80\nfrom_entry: yes\n")
	require.NoError(t, os.WriteFile(filepath.Join(filepath.Dir(path), "base.yml"), []byte("port: 90\nshared: base\n"), 0600))
	t.Setenv("GO_CONFIG_PRIORITY_PORT", "443")
	t.Setenv("GO_CONFIG_PRIORITY_SHARED", "env")
	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	flags.Int("port", 8080, "")
	flags.String("shared", "default", "")
	cfg := New()
	require.NoError(t, cfg.BindPFlags(flags))
	require.NoError(t, cfg.LoadFromFile(path, WithEnableInclude(), WithEnvPrefix("GO_CONFIG_PRIORITY")))
	require.Equal(t, 443, cfg.GetInt("port"))
	require.Equal(t, "env", cfg.GetString("shared"))
	require.True(t, cfg.IsSet("from_entry"))
	require.NoError(t, flags.Set("port", "8443"))
	require.Equal(t, 8443, cfg.GetInt("port"))
	cfg.Set("port", 9443)
	require.Equal(t, 9443, cfg.GetInt("port"))
}

func TestEnvOnly(t *testing.T) {
	t.Setenv("GO_CONFIG_ONLY_SETTINGS__MCP__SECRET", "leading  spaces  ")
	t.Setenv("GO_CONFIG_ONLY_SETTINGS__MCP__EMPTY", "")
	t.Setenv("GO_CONFIG_ONLY__SETTINGS__MCP__NAMES", `["foo", "bar"]`)
	t.Setenv("GO_CONFIG_ONLY__SETTINGS__MCP__LIMIT", "9007199254740993")
	t.Setenv("GO_CONFIG_OTHER_SETTINGS__MCP__SECRET", "wrong")
	cfg := New()
	require.NoError(t, LoadFromEnv(cfg, "GO_CONFIG_ONLY"))
	require.Equal(t, "leading  spaces  ", cfg.GetString("settings.mcp.secret"))
	require.True(t, cfg.IsSet("settings.mcp.empty"))
	require.Equal(t, "", cfg.GetString("settings.mcp.empty"))
	require.Equal(t, int64(9007199254740993), cfg.GetInt64("settings.mcp.limit"))
	require.Equal(t, []string{"foo", "bar"}, cfg.GetStringSlice("settings.mcp.names"))
	var got struct {
		Secret string
		Empty  string
		Names  []string
		Limit  int64
	}
	require.NoError(t, cfg.UnmarshalKey("settings.mcp", &got))
	require.Equal(t, "leading  spaces  ", got.Secret)
	require.Equal(t, int64(9007199254740993), got.Limit)
	require.Equal(t, []string{"foo", "bar"}, got.Names)
	require.Equal(t, "leading  spaces  ", cfg.GetStringMap("settings.mcp")["secret"])
	require.Error(t, cfg.LoadFromFile(filepath.Join(t.TempDir(), "missing.yml"), WithEnvPrefix("GO_CONFIG_ONLY")))
}

func TestEnvRejectsAmbiguousInputWithoutMutation(t *testing.T) {
	tests := []struct {
		name string
		vars map[string]string
	}{
		{"scalar and JSON", map[string]string{"GO_CONFIG_INVALID_A": "secret-1", "GO_CONFIG_INVALID__A": `"secret-2"`}},
		{"parent and child", map[string]string{"GO_CONFIG_INVALID_A": "secret-1", "GO_CONFIG_INVALID_A__B": "secret-2"}},
		{"empty segment", map[string]string{"GO_CONFIG_INVALID_A____B": "secret-1"}},
		{"ambiguous underscore", map[string]string{"GO_CONFIG_INVALID_A___B": "secret-1"}},
		{"invalid JSON", map[string]string{"GO_CONFIG_INVALID__A": `{"secret-1":`}},
		{"case collision", map[string]string{"GO_CONFIG_INVALID_A": "secret-1", "GO_CONFIG_INVALID_a": "secret-2"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.name == "case collision" && runtime.GOOS == "windows" {
				t.Skip("Windows environment names are case insensitive")
			}
			for k, v := range tt.vars {
				t.Setenv(k, v)
			}
			cfg := New()
			cfg.Set("preserved", "initial")
			err := LoadFromEnv(cfg, "GO_CONFIG_INVALID")
			require.Error(t, err)
			require.NotContains(t, err.Error(), "secret-1")
			require.NotContains(t, err.Error(), "secret-2")
			require.Equal(t, "initial", cfg.GetString("preserved"))
			require.False(t, cfg.IsSet("a"))
		})
	}
	require.Error(t, LoadFromEnv(New(), ""))
}

func TestEnvJSONAndShapeErrors(t *testing.T) {
	// Numeric JSON uses int64 rather than lossy float64, and objects are
	// case-insensitive like other Viper config maps.
	for _, value := range []string{`{"a":1,"A":2}`, `9223372036854775808`, `null`, `{} {}`} {
		_, err := readEnvironment("GO_CONFIG_JSON", []string{"GO_CONFIG_JSON__VALUE=" + value})
		require.Error(t, err)
	}
	cfg := New()
	path := envTestFile(t, "server:\n  user: preserved\n")
	require.NoError(t, cfg.LoadFromFile(path))
	t.Setenv("GO_CONFIG_SHAPE_OTHER", "new")
	t.Setenv("GO_CONFIG_SHAPE_SERVER", "sensitive-value")
	err := LoadFromEnv(cfg, "GO_CONFIG_SHAPE")
	require.Error(t, err)
	require.NotContains(t, err.Error(), "sensitive-value")
	require.Equal(t, "preserved", cfg.GetString("server.user"))
	require.False(t, cfg.IsSet("other"))
}

func TestEnvWatchedFileReload(t *testing.T) {
	path := envTestFile(t, "secret: file\nversion: first\n")
	t.Setenv("GO_CONFIG_WATCH_SECRET", "env")
	cfg := New()
	require.NoError(t, cfg.LoadFromDir(filepath.Dir(path), WithEnvPrefix("GO_CONFIG_WATCH"), WithWatchFileModified(nil)))
	require.Equal(t, "env", cfg.GetString("secret"))
	require.Equal(t, "first", cfg.GetString("version"))

	// Reloads must preserve the overlay rather than exposing the file's secret.
	require.NoError(t, os.WriteFile(path, []byte("secret: updated_file\nversion: second\n"), 0600))
	require.Eventually(t, func() bool { return cfg.GetString("version") == "second" }, 5*time.Second, 25*time.Millisecond)
	require.Equal(t, "env", cfg.GetString("secret"))

	// The environment is re-snapshotted on reload, so removing an override
	// restores the current file value instead of retaining a stale secret.
	require.NoError(t, os.Unsetenv("GO_CONFIG_WATCH_SECRET"))
	require.NoError(t, os.WriteFile(path, []byte("secret: updated_file\nversion: third\n"), 0600))
	require.Eventually(t, func() bool { return cfg.GetString("version") == "third" }, 5*time.Second, 25*time.Millisecond)
	require.Equal(t, "updated_file", cfg.GetString("secret"))
}

func TestEnvJSONLiteralDottedKey(t *testing.T) {
	path := envTestFile(t, "server:\n  domain.local: old\n  untouched: kept\n")
	t.Setenv("GO_CONFIG_DOTTED__SERVER", `{"domain.local":"new"}`)
	cfg := New()
	require.NoError(t, cfg.LoadFromFile(path, WithEnvPrefix("GO_CONFIG_DOTTED")))
	require.Equal(t, "new", cfg.GetString("server.domain.local"))
	require.Equal(t, "new", cfg.GetStringMap("server")["domain.local"])
	require.Equal(t, "kept", cfg.GetString("server.untouched"))
}
