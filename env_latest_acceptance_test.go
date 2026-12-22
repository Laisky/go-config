package config

import (
	jww "github.com/spf13/jwalterweatherman"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/require"
	"strings"
	"testing"
)

func TestReviewCurrentEnvPrecedenceAfterMergeConfig(t *testing.T) {
	c := New()
	t.Setenv("REVIEW_NEW_SECRET", "synthetic-injected")
	require.NoError(t, c.LoadFromFile(envTestFile(t, "secret: default\nother: old\n"), WithEnvPrefix("REVIEW_NEW")))
	require.NoError(t, c.MergeConfig(strings.NewReader("secret: alternate-fallback\nother: new\n")))
	require.Equal(t, "synthetic-injected", c.GetString("secret"), "environment must retain documented higher precedence over subsequent file-layer merge")
	require.Equal(t, "new", c.GetString("other"))
}

func TestReviewCurrentMutableMapBypassesValidation(t *testing.T) {
	c := New()
	require.NoError(t, c.LoadFromFile(envTestFile(t, "a:\n  child: original\n")))
	m := c.GetStringMap("a")
	m["child"] = map[string]interface{}{"nested": "synthetic-old-value"}
	require.NotEmpty(t, c.GetString("a.child.nested"), "fixture requires returned map mutation visible")
	const marker = "SYNTHETIC_REVIEW_RAW_ENV_MARKER"
	t.Setenv("REVIEW_NEW_A__CHILD", marker)
	var logs envLogBuffer
	old := jww.ERROR.Writer()
	jww.ERROR.SetOutput(&logs)
	defer jww.ERROR.SetOutput(old)
	err := LoadFromEnv(c, "REVIEW_NEW")
	if strings.Contains(logs.String(), marker) {
		t.Fatal("environment value leaked in Viper merge log")
	}
	require.Error(t, err, "a map-to-scalar mismatch must be rejected")
}

func TestEnvMergePreservesSnapshotAndFlags(t *testing.T) {
	c := New()
	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	flags.String("secret", "flag-default", "")
	require.NoError(t, c.BindPFlags(flags))
	t.Setenv("REVIEW_NEW_SECRET", "env")
	t.Setenv("REVIEW_NEW_A__SECRET", "nested-env")
	require.NoError(t, c.LoadFromFile(envTestFile(t, "secret: file\na:\n  secret: fallback\n  original: kept\n"), WithEnvPrefix("REVIEW_NEW")))
	require.NoError(t, flags.Set("secret", "flag-changed"))
	require.NoError(t, c.MergeConfig(strings.NewReader("secret: changed\na:\n  secret: alternate\n  next: kept\n")))
	require.Equal(t, "flag-changed", c.GetString("secret"))
	require.Equal(t, "nested-env", c.GetString("a.secret"))
	require.Equal(t, "kept", c.GetString("a.next"))
	c.Set("secret", "setter")
	require.NoError(t, c.MergeConfig(strings.NewReader("secret: final")))
	require.Equal(t, "setter", c.GetString("secret"))
	require.Error(t, c.MergeConfig(strings.NewReader("a:\n  secret:\n    nested: invalid\nother: should-not-publish")))
	require.False(t, c.IsSet("other"))
	require.Equal(t, "nested-env", c.GetString("a.secret"))
}

func TestEnvMutableGetterIsolation(t *testing.T) {
	c := New()
	require.NoError(t, c.LoadFromFile(envTestFile(t, "a:\n  child: base\n  items:\n  - value\n")))
	prior := c.GetStringMap("a")
	t.Setenv("REVIEW_NEW_A__CHILD", "env")
	require.NoError(t, LoadFromEnv(c, "REVIEW_NEW"))
	prior["child"] = "stale"
	require.Equal(t, "env", c.GetString("a.child"))
	current := c.GetStringMap("a")
	current["child"] = "mutated"
	require.Equal(t, "env", c.GetString("a.child"))
	raw := c.Get("a").(map[string]interface{})
	raw["items"].([]interface{})[0] = "mutated"
	require.Equal(t, []string{"value"}, c.GetStringSlice("a.items"))
	require.NoError(t, c.MergeConfig(strings.NewReader("a:\n  child: alternate")))
	require.Equal(t, "env", c.GetString("a.child"))
}

func TestEnvUnmarshalInterfaceIsolation(t *testing.T) {
	c := New()
	t.Setenv("REVIEW_NEW_A__SECRET", "env")
	require.NoError(t, c.LoadFromFile(envTestFile(t, "a:\n  secret: base\n"), WithEnvPrefix("REVIEW_NEW")))
	var out interface{}
	require.NoError(t, c.UnmarshalKey("a", &out))
	out.(map[string]interface{})["secret"] = "changed"
	require.Equal(t, "env", c.GetString("a.secret"))
	var all map[string]interface{}
	require.NoError(t, c.Unmarshal(&all))
	all["a"].(map[string]interface{})["secret"] = "changed-again"
	require.Equal(t, "env", c.GetString("a.secret"))
}

func TestEnvLegacyGetterThenOrdinaryMerge(t *testing.T) {
	c := New()
	require.NoError(t, c.LoadFromFile(envTestFile(t, "a:\n  child: base\n")))
	require.Equal(t, "base", c.GetStringMap("a")["child"])
	require.NoError(t, c.MergeConfig(strings.NewReader("a:\n  child: ordinary")))
	t.Setenv("REVIEW_NEW_A__SECRET", "env")
	require.NoError(t, LoadFromEnv(c, "REVIEW_NEW"))
	require.Equal(t, "ordinary", c.GetString("a.child"))
	require.Equal(t, "env", c.GetString("a.secret"))
}

func TestEnvRepeatedMergeBoundedHistory(t *testing.T) {
	c := New()
	t.Setenv("REVIEW_NEW_SECRET", "env")
	require.NoError(t, c.LoadFromFile(envTestFile(t, "secret: base\n"), WithEnvPrefix("REVIEW_NEW")))
	for i := 0; i < 1000; i++ {
		require.NoError(t, c.MergeConfig(strings.NewReader("secret: fallback\nother: ordinary")))
	}
	require.Equal(t, "env", c.GetString("secret"))
	require.Equal(t, "ordinary", c.GetString("other"))
	raw := c.(*config)
	require.Empty(t, raw.sources)
	require.Zero(t, raw.sourceBytes)
	legacy := New()
	require.NoError(t, legacy.LoadFromFile(envTestFile(t, "a:\n  child: base\n")))
	_ = legacy.GetStringMap("a")
	for i := 0; i < 1000; i++ {
		require.NoError(t, legacy.MergeConfig(strings.NewReader("other: ordinary")))
	}
	require.Empty(t, legacy.(*config).sources)
	require.True(t, legacy.(*config).sourceOverflow)
	require.Error(t, LoadFromEnv(legacy, "REVIEW_NEW"))
	require.Equal(t, "ordinary", legacy.GetString("other"))
	require.NoError(t, legacy.LoadFromFile(envTestFile(t, "secret: base\n"), WithEnvPrefix("REVIEW_NEW")))
	require.Equal(t, "env", legacy.GetString("secret"))
}
