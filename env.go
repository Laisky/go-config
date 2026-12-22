package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"

	jww "github.com/spf13/jwalterweatherman"
)

// Names use single underscores literally and double underscores as the path
// delimiter. Prefixes and path segments may not start or end with underscores.
var (
	envPrefixPattern  = regexp.MustCompile("^[A-Z][A-Z0-9]*(_[A-Z0-9]+)*$")
	envSegmentPattern = regexp.MustCompile("^[A-Za-z0-9]([A-Za-z0-9_-]*[A-Za-z0-9])?$")
)

// WithEnvPrefix overlays environment variables on the loaded configuration.
// See LoadFromEnv for the name and value formats. File includes are processed
// before applying the environment, including during watched file reloads.
func WithEnvPrefix(prefix string) Option {
	return func(opt *option) error {
		if !envPrefixPattern.MatchString(prefix) {
			return fmt.Errorf("invalid environment prefix %q", prefix)
		}
		opt.envPrefix = prefix
		return nil
	}
}

// LoadFromEnv snapshots environment variables with the explicit prefix into
// cfg. It works without a config file and may also overlay a previously loaded
// file. PREFIX_KEY__CHILD maps to key.child; single underscores are literal.
// PREFIX__KEY__CHILD decodes the value as JSON rather than an exact string.
// Empty strings are valid overrides. JSON null at the top level is not an
// override. Invalid or ambiguous variable names and values return an error
// without applying any of the environment variables.
//
// The precedence is unchanged flags' defaults < file/include < environment <
// explicitly changed flags < Set. Use WithEnvPrefix when a file is watched.
func LoadFromEnv(cfg Config, prefix string) error {
	// Preserve the existing Config interface, including callers embedding it.
	s, ok := cfg.(*config)
	if !ok || s == nil {
		return fmt.Errorf("environment loading requires a configuration created by New")
	}
	overlay, err := readEnvironment(prefix, os.Environ())
	if err != nil {
		return fmt.Errorf("read environment configuration: %w", err)
	}
	s.Lock()
	defer s.Unlock()
	if len(overlay) == 0 {
		return nil
	}
	if s.environment == nil && s.borrowed.Load() {
		return fmt.Errorf("load environment before obtaining mutable configuration values, or use a fresh LoadFromFile or LoadFromDir with WithEnvPrefix")
	}
	return s.mergeEnvironment(overlay)
}

func readEnvironment(prefix string, environ []string) (map[string]interface{}, error) {
	if !envPrefixPattern.MatchString(prefix) {
		return nil, fmt.Errorf("invalid environment prefix %q", prefix)
	}
	type entry struct {
		name, key string
		value     interface{}
	}
	var entries []entry
	for _, item := range environ {
		name, raw, ok := strings.Cut(item, "=")
		if !ok || !strings.HasPrefix(name, prefix+"_") {
			continue
		}
		suffix := strings.TrimPrefix(name, prefix+"_")
		typed := strings.HasPrefix(suffix, "_")
		if typed {
			suffix = strings.TrimPrefix(suffix, "_")
		}
		parts := strings.Split(suffix, "__")
		for _, part := range parts {
			if !envSegmentPattern.MatchString(part) {
				return nil, fmt.Errorf("invalid environment variable name %q", name)
			}
		}
		var value interface{} = raw
		if typed {
			var err error
			value, err = decodeEnvJSON(raw)
			if err != nil || value == nil {
				// Do not propagate JSON parser messages: the raw value can be a secret.
				return nil, fmt.Errorf("invalid JSON environment value for %q", name)
			}
		}
		entries = append(entries, entry{name: name, key: strings.ToLower(strings.Join(parts, ".")), value: value})
	}
	// Deterministic validation; parents sort before their children.
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].key == entries[j].key {
			return entries[i].name < entries[j].name
		}
		return entries[i].key < entries[j].key
	})
	overlay := make(map[string]interface{})
	seen := make(map[string]string, len(entries))
	for _, entry := range entries {
		if previous, exists := seen[entry.key]; exists {
			return nil, fmt.Errorf("environment variables %q and %q target the same key", previous, entry.name)
		}
		parts := strings.Split(entry.key, ".")
		current := overlay
		for i, part := range parts[:len(parts)-1] {
			ancestor := strings.Join(parts[:i+1], ".")
			if previous, exists := seen[ancestor]; exists {
				return nil, fmt.Errorf("environment variables %q and %q target overlapping keys", previous, entry.name)
			}
			next, ok := current[part].(map[string]interface{})
			if !ok {
				next = make(map[string]interface{})
				current[part] = next
			}
			current = next
		}
		current[parts[len(parts)-1]] = entry.value
		seen[entry.key] = entry.name
	}
	if _, err := logicalEnvPaths(overlay); err != nil {
		return nil, fmt.Errorf("invalid environment overlay: %w", err)
	}
	return overlay, nil
}

// Use JSON number precision rather than decoding every number into float64.
func decodeEnvJSON(raw string) (interface{}, error) {
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	value, err := readEnvJSON(dec)
	if err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("trailing JSON data")
	}
	return value, nil
}

// Read tokens instead of decoding straight into a map: encoding/json would
// otherwise silently collapse repeated exact keys before validation.
func readEnvJSON(dec *json.Decoder) (interface{}, error) {
	token, err := dec.Token()
	if err != nil {
		return nil, err
	}
	switch value := token.(type) {
	case json.Delim:
		switch value {
		case '{':
			result := make(map[string]interface{})
			for dec.More() {
				keyToken, err := dec.Token()
				if err != nil {
					return nil, err
				}
				key, ok := keyToken.(string)
				if !ok {
					return nil, fmt.Errorf("invalid JSON object key")
				}
				key = strings.ToLower(key)
				if _, exists := result[key]; exists {
					return nil, fmt.Errorf("duplicate JSON object key")
				}
				child, err := readEnvJSON(dec)
				if err != nil {
					return nil, err
				}
				result[key] = child
			}
			if _, err := dec.Token(); err != nil {
				return nil, err
			}
			return result, nil
		case '[':
			result := make([]interface{}, 0)
			for dec.More() {
				child, err := readEnvJSON(dec)
				if err != nil {
					return nil, err
				}
				result = append(result, child)
			}
			if _, err := dec.Token(); err != nil {
				return nil, err
			}
			return result, nil
		default:
			return nil, fmt.Errorf("invalid JSON delimiter")
		}
	case json.Number:
		if i, err := value.Int64(); err == nil {
			return i, nil
		}
		if !strings.ContainsAny(string(value), ".eE") {
			return nil, fmt.Errorf("JSON integer outside int64 range")
		}
		return strconv.ParseFloat(string(value), 64)
	default:
		return value, nil
	}
}

type logicalEnvPath struct {
	physical string
	isMap    bool
}

// logicalEnvPaths permits a literal dotted key by itself but rejects alternate
// object paths that Viper would resolve to the same logical setting, including
// scalar ancestors such as {"a":"x","a.b":"y"}. NUL is reserved here solely
// as an unambiguous physical path separator.
func logicalEnvPaths(values map[string]interface{}) (map[string]logicalEnvPath, error) {
	paths := make(map[string]logicalEnvPath)
	var walk func(string, string, map[string]interface{}) error
	walk = func(logical, physical string, values map[string]interface{}) error {
		for key, value := range values {
			if strings.ContainsRune(key, 0) {
				return fmt.Errorf("configuration key contains NUL")
			}
			for _, part := range strings.Split(key, ".") {
				if part == "" {
					return fmt.Errorf("configuration key contains an empty path segment")
				}
			}
			path := logical + key
			rawPath := physical + key
			children, isMap := value.(map[string]interface{})
			if previous, exists := paths[path]; exists && previous.physical != rawPath {
				return fmt.Errorf("ambiguous dotted configuration path")
			}
			paths[path] = logicalEnvPath{physical: rawPath, isMap: isMap}
			if isMap {
				if err := walk(path+".", rawPath+"\x00", children); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := walk("", "", values); err != nil {
		return nil, err
	}
	for key := range paths {
		for i := strings.LastIndexByte(key, '.'); i >= 0; i = strings.LastIndexByte(key[:i], '.') {
			if ancestor, ok := paths[key[:i]]; ok && !ancestor.isMap {
				return nil, fmt.Errorf("scalar overlaps a dotted configuration path")
			}
		}
	}
	return paths, nil
}

// Validate the lower layers, not the effective Viper with flags and setters.
// Every map-to-scalar mismatch must be rejected before passing the values to
// Viper, whose merge routine otherwise logs both raw values and silently skips
// the overwrite. A scalar-to-map replacement is explicitly allowed.
func (s *config) validateEnvironment(overlay map[string]interface{}) error {
	want, err := logicalEnvPaths(overlay)
	if err != nil {
		return err
	}
	existing := make(map[string]interface{})
	for root := range overlay {
		if value := s.lower.Get(root); value != nil {
			existing[root] = value
		}
	}
	have, err := logicalEnvPaths(existing)
	if err != nil {
		return fmt.Errorf("ambiguous file configuration for environment overlay: %w", err)
	}
	for path, target := range want {
		// Only the outer key is used in diagnostics: JSON map keys can
		// themselves be sensitive data inside an environment value.
		root := strings.SplitN(path, ".", 2)[0]
		if previous, ok := have[path]; ok {
			if previous.physical != target.physical {
				return fmt.Errorf("environment overlay for %q overlaps a literal dotted file key", root)
			}
			if previous.isMap && !target.isMap {
				return fmt.Errorf("environment overlay for %q cannot replace a configuration map with a scalar", root)
			}
		} else if s.lower.Get(path) != nil {
			// A raw top-level dotted key can be accessible through Viper even
			// when the requested root has no physical map to inspect.
			return fmt.Errorf("environment overlay for %q overlaps a literal dotted file key", root)
		}
	}
	// Literal dotted root keys are absent from existing when Viper resolves
	// a logical prefix only through a longest-match literal key. Reject
	// overlaps rather than silently leaving the old file value in effect.
	for _, fileKey := range s.lower.AllKeys() {
		if _, known := have[fileKey]; known {
			continue
		}
		for path, target := range want {
			if fileKey == path || (!target.isMap && strings.HasPrefix(fileKey, path+".")) || strings.HasPrefix(path, fileKey+".") {
				return fmt.Errorf("environment overlay overlaps a literal dotted file key")
			}
		}
	}
	// Also ensure the union introduces no new logical collision (for
	// example, a new scalar foo next to an existing literal foo.bar).
	combined := cloneEnvMap(existing)
	mergeValidatedMaps(combined, overlay)
	if _, err := logicalEnvPaths(combined); err != nil {
		return fmt.Errorf("environment overlay introduces an ambiguous dotted path: %w", err)
	}
	return nil
}

func mergeValidatedMaps(dst, src map[string]interface{}) {
	for key, value := range src {
		children, sourceMap := value.(map[string]interface{})
		target, targetMap := dst[key].(map[string]interface{})
		if sourceMap && targetMap {
			mergeValidatedMaps(target, children)
		} else {
			dst[key] = cloneEnvValue(value)
		}
	}
}

func cloneEnvMap(values map[string]interface{}) map[string]interface{} {
	result := make(map[string]interface{}, len(values))
	for key, value := range values {
		result[key] = cloneEnvValue(value)
	}
	return result
}

func cloneEnvValue(value interface{}) interface{} {
	switch value := value.(type) {
	case map[string]interface{}:
		return cloneEnvMap(value)
	case []interface{}:
		result := make([]interface{}, len(value))
		for i, item := range value {
			result[i] = cloneEnvValue(item)
		}
		return result
	default:
		rv := reflect.ValueOf(value)
		switch rv.Kind() {
		case reflect.Map:
			if rv.IsNil() {
				return value
			}
			cp := reflect.MakeMapWithSize(rv.Type(), rv.Len())
			iterator := rv.MapRange()
			for iterator.Next() {
				cp.SetMapIndex(iterator.Key(), cloneReflectValue(iterator.Value()))
			}
			return cp.Interface()
		case reflect.Slice:
			if rv.IsNil() {
				return value
			}
			cp := reflect.MakeSlice(rv.Type(), rv.Len(), rv.Len())
			for i := 0; i < rv.Len(); i++ {
				cp.Index(i).Set(cloneReflectValue(rv.Index(i)))
			}
			return cp.Interface()
		default:
			return value
		}
	}
}

func cloneReflectValue(value reflect.Value) reflect.Value {
	cloned := cloneEnvValue(value.Interface())
	if cloned == nil {
		return reflect.Zero(value.Type())
	}
	return reflect.ValueOf(cloned)
}

func (s *config) mergeEnvironment(overlay map[string]interface{}) error {
	if len(overlay) == 0 {
		return nil
	}
	if err := ensureNoRawValueTrace(); err != nil {
		return err
	}
	// Preserve the already accepted environment, including its map shape.
	// Validate independently of flags and explicit Set.
	previous, err := logicalEnvPaths(s.environment)
	if err != nil {
		return err
	}
	next, err := logicalEnvPaths(overlay)
	if err != nil {
		return err
	}
	for key, path := range next {
		if old, ok := previous[key]; ok && old.isMap && !path.isMap {
			return fmt.Errorf("environment overlay cannot replace an environment object with a scalar")
		}
	}
	combined := cloneEnvMap(s.environment)
	mergeValidatedMaps(combined, overlay)
	if err = s.validateEnvironment(combined); err != nil {
		return fmt.Errorf("validate environment overlay: %w", err)
	}
	if err = s.applyEnvironment(overlay); err != nil {
		return err
	}
	s.environment = combined
	return nil
}

func (s *config) applyEnvironment(overlay map[string]interface{}) error {
	// The pinned Viper merge method succeeds once shape is validated.
	if err := s.v.MergeConfigMap(cloneEnvMap(overlay)); err != nil {
		return fmt.Errorf("merge environment configuration: %w", err)
	}
	return nil
}

// A later file merge must not overwrite or ambiguously shadow an accepted
// environment value. Parse and validate before touching either live Viper.
func (s *config) validateFileMerge(data []byte) error {
	if err := ensureNoRawValueTrace(); err != nil {
		return err
	}
	incoming := *s.lower
	if err := incoming.ReadConfig(bytes.NewReader(data)); err != nil {
		return fmt.Errorf("parse configuration to merge: %w", err)
	}
	if err := (&config{lower: &incoming}).validateEnvironment(s.environment); err != nil {
		return fmt.Errorf("validate retained environment configuration: %w", err)
	}
	envPaths, err := logicalEnvPaths(s.environment)
	if err != nil {
		return err
	}
	for _, key := range incoming.AllKeys() {
		// The effective file layer also contains environment maps. Viper
		// would log their raw values on an incompatible scalar replacement.
		if path, ok := envPaths[key]; ok && path.isMap {
			return fmt.Errorf("cannot merge a scalar into an environment object")
		}
		switch s.lower.Get(key).(type) {
		case map[string]interface{}, map[interface{}]interface{}:
			return fmt.Errorf("cannot merge a scalar into a configuration map while an environment overlay is active")
		}
	}
	// The union of individually valid files may contain dotted aliases.
	affected, additions := make(map[string]interface{}, len(s.environment)), make(map[string]interface{}, len(s.environment))
	for key := range s.environment {
		if value := s.lower.Get(key); value != nil {
			affected[key] = cloneEnvValue(value)
		}
		if value := incoming.Get(key); value != nil {
			additions[key] = value
		}
	}
	mergeValidatedMaps(affected, additions)
	mergeValidatedMaps(affected, s.environment)
	if _, err = logicalEnvPaths(affected); err != nil {
		return fmt.Errorf("merged configuration introduces an ambiguous path: %w", err)
	}
	return nil
}

// Viper v1.12 uses a process-global trace logger inside its merge routine,
// including normal successful inserts. Refuse when TRACE has an active
// output sink; never change another caller's global logging settings.
func ensureNoRawValueTrace() error {
	if jww.TRACE == nil || jww.TRACE.Writer() != io.Discard {
		return fmt.Errorf("environment loading requires Viper raw-value trace logging to be disabled")
	}
	return nil
}
