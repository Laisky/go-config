package config

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
	jww "github.com/spf13/jwalterweatherman"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/require"
)

func TestEnvRejectedReloadRetainsSnapshot(t *testing.T) {
	p := envTestFile(t, "secret: file-fallback\nendpoint: stable\nshape: scalar\n")
	c := New()
	t.Setenv("REVIEW_CONFIG_SECRET", "injected")
	t.Setenv("REVIEW_CONFIG_SHAPE", "override")
	if e := c.LoadFromFile(p, WithEnvPrefix("REVIEW_CONFIG")); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(p, []byte("secret: unexpected-fallback\nendpoint: changed\nshape:\n  nested: true\n"), 0600); e != nil {
		t.Fatal(e)
	}
	if e := c.LoadFromFile(p, WithEnvPrefix("REVIEW_CONFIG")); e == nil {
		t.Fatal("expected new shape invalid")
	}
	if c.GetString("secret") != "injected" || c.GetString("endpoint") != "stable" {
		t.Fatalf("rejected reload published new unvalidated file; secret fallback=%t endpoint changed=%t", c.GetString("secret") == "unexpected-fallback", c.GetString("endpoint") == "changed")
	}
}
func TestEnvJSONNestedPathAmbiguity(t *testing.T) {
	t.Setenv("REVIEW_CONFIG__SERVER", `{"foo.bar":"a","foo":{"bar":"b"}}`)
	c := New()
	e := LoadFromEnv(c, "REVIEW_CONFIG")
	if e == nil {
		t.Fatal("ambiguous dotted path accepted")
	}
}
func TestEnvDuplicateJSONKey(t *testing.T) {
	t.Setenv("REVIEW_CONFIG__SERVER", `{"x":"first","x":"last"}`)
	c := New()
	e := LoadFromEnv(c, "REVIEW_CONFIG")
	if e == nil {
		t.Fatal("duplicate exact JSON key accepted")
	}
}
func TestEnvHigherSetterDoesNotInvalidateLowerEnv(t *testing.T) {
	p := envTestFile(t, "endpoint: file\n")
	c := New()
	c.Set("endpoint", map[string]interface{}{"host": "runtime"})
	t.Setenv("REVIEW_CONFIG_ENDPOINT", "lower")
	if e := c.LoadFromFile(p, WithEnvPrefix("REVIEW_CONFIG")); e != nil {
		t.Fatalf("higher-priority setter should preserve existing value without invalidating env: %v", e)
	}
	if c.GetString("endpoint.host") != "runtime" {
		t.Fatal("setter precedence broken")
	}
}
func TestEnvJSONMapReplacesScalar(t *testing.T) {
	p := envTestFile(t, "shape: scalar\n")
	t.Setenv("REVIEW_CONFIG__SHAPE", `{"nested":"new"}`)
	c := New()
	e := c.LoadFromFile(p, WithEnvPrefix("REVIEW_CONFIG"))
	if e != nil {
		t.Fatalf("valid map replacement was rejected: %v", e)
	}
	if c.GetString("shape.nested") != "new" {
		t.Fatalf("accepted map overlay was ignored, type=%T", c.Get("shape"))
	}
}
func TestEnvWatchedRejectedReload(t *testing.T) {
	p := envTestFile(t, "secret: fallback\nversion: first\nshape: scalar\n")
	t.Setenv("REVIEW_WATCH_SECRET", "injected")
	t.Setenv("REVIEW_WATCH_SHAPE", "overridden")
	c := New()
	reloaded := make(chan struct{}, 4)
	if e := c.LoadFromFile(p, WithEnvPrefix("REVIEW_WATCH"), WithWatchFileModified(func(fsnotify.Event) {
		select {
		case reloaded <- struct{}{}:
		default:
		}
	})); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(p, []byte("secret: bad-fallback\nversion: second\nshape:\n  nested: true\n"), 0600); e != nil {
		t.Fatal(e)
	}
	select {
	case <-reloaded:
	case <-time.After(5 * time.Second):
		t.Fatal("watcher did not attempt the invalid reload")
	}
	if c.GetString("secret") != "injected" || c.GetString("version") != "first" {
		t.Fatal("failed watched file reload published unvalidated state")
	}
	if e := os.WriteFile(p, []byte("secret: new-fallback\nversion: third\nshape: scalar\n"), 0600); e != nil {
		t.Fatal(e)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if c.GetString("secret") != "injected" {
			t.Fatal("environment override was lost")
		}
		if c.GetString("version") == "third" {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("watcher did not recover after invalid file was corrected")
}

type envLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *envLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}
func (b *envLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestEnvGuardBypassSecretLogging(t *testing.T) {
	p := envTestFile(t, "a:\n  child: baseline\n")
	c := New()
	if err := c.LoadFromFile(p); err != nil {
		t.Fatal(err)
	}
	c.Set("a", "higher")
	const marker = "SYNTHETIC_REVIEW_LEAK_MARKER"
	t.Setenv("REVIEW_LOGGING_A", marker)
	// The invalid lower-layer overlay is refused independently of the valid
	// higher Set. Capture the Viper error sink: no secret may reach it.
	var logs envLogBuffer
	old := jww.ERROR.Writer()
	jww.ERROR.SetOutput(&logs)
	defer jww.ERROR.SetOutput(old)
	err := c.LoadFromFile(p, WithEnvPrefix("REVIEW_LOGGING"))
	if err == nil {
		t.Fatal("expected file map-to-scalar overlay to fail")
	}
	if strings.Contains(err.Error(), marker) || strings.Contains(logs.String(), marker) {
		t.Fatal("secret exposed by rejected environment overlay")
	}
	if c.GetString("a") != "higher" {
		t.Fatal("higher-priority setter was lost")
	}
}

func TestEnvTraceCannotExposeSecrets(t *testing.T) {
	var logs envLogBuffer
	old := jww.TRACE.Writer()
	jww.TRACE.SetOutput(&logs)
	defer jww.TRACE.SetOutput(old)
	const marker = "SYNTHETIC_TRACE_SECRET_MARKER"
	t.Setenv("REVIEW_TRACE_SECRET", marker)
	c := New()
	if err := c.LoadFromFile(envTestFile(t, "debug_file: existing")); err != nil {
		t.Fatal("file-only configuration must still work when Viper trace is explicitly enabled")
	}
	err := LoadFromEnv(c, "REVIEW_TRACE")
	if err == nil {
		t.Fatal("unsafe raw-value trace must fail closed")
	}
	if strings.Contains(logs.String(), marker) || strings.Contains(err.Error(), marker) {
		t.Fatal("environment secret reached trace or error")
	}
	if c.IsSet("secret") {
		t.Fatal("failed overlay changed configuration")
	}
}

func TestEnvDottedFileAlias(t *testing.T) {
	p := envTestFile(t, "server:\n  foo.bar: original\n  unchanged: kept\n")
	c := New()
	if err := c.LoadFromFile(p); err != nil {
		t.Fatal(err)
	}
	t.Setenv("REVIEW_DOTTED_SERVER__FOO__BAR", "nested")
	if err := LoadFromEnv(c, "REVIEW_DOTTED"); err == nil {
		t.Fatal("nested alias must not hide existing literal dotted file key")
	}
	if c.GetString("server.foo.bar") != "original" {
		t.Fatal("rejected overlay modified existing literal key")
	}
	if err := os.Unsetenv("REVIEW_DOTTED_SERVER__FOO__BAR"); err != nil {
		t.Fatal(err)
	}
	t.Setenv("REVIEW_DOTTED__SERVER", `{"foo.bar":"updated"}`)
	if err := LoadFromEnv(c, "REVIEW_DOTTED"); err != nil {
		t.Fatal(err)
	}
	if c.GetString("server.foo.bar") != "updated" || c.GetStringMap("server")["foo.bar"] != "updated" {
		t.Fatal("explicit literal key override did not work")
	}
	if c.GetString("server.unchanged") != "kept" {
		t.Fatal("unrelated file sibling changed")
	}
}

func TestEnvDirectReadAndMergeSources(t *testing.T) {
	p := envTestFile(t, "a: original\n")
	c := New()
	if err := c.LoadFromFile(p); err != nil {
		t.Fatal(err)
	}
	c.Set("a", map[string]interface{}{"runtime": "higher"})
	if err := c.ReadConfig(strings.NewReader("a: read\nb: second\n")); err != nil {
		t.Fatal(err)
	}
	if err := c.MergeConfig(strings.NewReader("c: third\n")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("REVIEW_SOURCES_A", "lower")
	t.Setenv("REVIEW_SOURCES_B", "env")
	if err := LoadFromEnv(c, "REVIEW_SOURCES"); err != nil {
		t.Fatal(err)
	}
	if c.GetString("a.runtime") != "higher" || c.GetString("b") != "env" || c.GetString("c") != "third" {
		t.Fatal("existing direct read/merge and setter precedence changed")
	}
}

func TestEnvMergeConfigDoesNotLogExistingEnv(t *testing.T) {
	const marker = "SYNTHETIC_EXISTING_ENV_MARKER"
	p := envTestFile(t, "a:\n  original: kept\n")
	t.Setenv("REVIEW_MERGE_A__SECRET", marker)
	c := New()
	if err := c.LoadFromFile(p, WithEnvPrefix("REVIEW_MERGE")); err != nil {
		t.Fatal(err)
	}
	var logs envLogBuffer
	old := jww.ERROR.Writer()
	jww.ERROR.SetOutput(&logs)
	defer jww.ERROR.SetOutput(old)
	err := c.MergeConfig(strings.NewReader("a: scalar"))
	if err == nil {
		t.Fatal("incompatible map replacement must not enter Viper merge logging")
	}
	if strings.Contains(err.Error(), marker) || strings.Contains(logs.String(), marker) {
		t.Fatal("existing environment value exposed in merge diagnostics")
	}
	if c.GetString("a.secret") != marker || c.GetString("a.original") != "kept" {
		t.Fatal("rejected merge changed the previous snapshot")
	}
	if err = c.MergeConfig(strings.NewReader("a:\n  next: permitted")); err != nil {
		t.Fatal(err)
	}
	if c.GetString("a.next") != "permitted" || c.GetString("a.secret") != marker {
		t.Fatal("valid later merge did not preserve the environment")
	}
}

func TestEnvReloadKeepsChangedFlagsAndSet(t *testing.T) {
	p := envTestFile(t, "endpoint: file\nport: 80\n")
	c := New()
	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	flags.Int("port", 8080, "")
	require.NoError(t, c.BindPFlags(flags))
	c.Set("endpoint", map[string]interface{}{"host": "runtime"})
	t.Setenv("REVIEW_RELOAD_ENDPOINT", "lower")
	t.Setenv("REVIEW_RELOAD_PORT", "443")
	require.NoError(t, c.LoadFromFile(p, WithEnvPrefix("REVIEW_RELOAD")))
	require.NoError(t, flags.Set("port", "9443"))
	require.NoError(t, os.WriteFile(p, []byte("endpoint: next\nport: 90\n"), 0600))
	require.NoError(t, c.LoadFromFile(p, WithEnvPrefix("REVIEW_RELOAD")))
	require.Equal(t, "runtime", c.GetString("endpoint.host"))
	require.Equal(t, 9443, c.GetInt("port"))
	require.NoError(t, flags.Set("port", "10443"))
	require.Equal(t, 10443, c.GetInt("port"))
}

func TestEnvKeepsUnchangedFileTypes(t *testing.T) {
	for extension, contents := range map[string]string{
		"yaml": "number: 1\nfraction: 1.5\nroot:\n  dotted.key: kept\n  empty: {}\n",
		"json": `{"number":1,"fraction":1.5,"root":{"dotted.key":"kept","empty":{}}}`,
		"toml": "number = 1\nfraction = 1.5\n[root]\n\"dotted.key\" = \"kept\"\n[root.empty]\n",
	} {
		t.Run(extension, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "config."+extension)
			require.NoError(t, os.WriteFile(p, []byte(contents), 0600))
			fileOnly := New()
			require.NoError(t, fileOnly.LoadFromFile(p))
			t.Setenv("REVIEW_TYPED_OVERRIDE", "override")
			mixed := New()
			require.NoError(t, mixed.LoadFromFile(p, WithEnvPrefix("REVIEW_TYPED")))
			for _, key := range []string{"number", "fraction", "root", "root.dotted.key", "root.empty"} {
				require.Equal(t, fileOnly.Get(key), mixed.Get(key), "unrelated raw file value or type changed: %s", key)
			}
			require.Equal(t, "override", mixed.GetString("override"))
		})
	}
}
