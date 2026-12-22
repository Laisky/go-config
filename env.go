package config

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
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
	return overlay, nil
}

// Use JSON number precision rather than decoding every number into float64.
func decodeEnvJSON(raw string) (interface{}, error) {
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	var value interface{}
	if err := dec.Decode(&value); err != nil {
		return nil, err
	}
	if err := dec.Decode(new(interface{})); err != io.EOF {
		return nil, fmt.Errorf("trailing JSON data")
	}
	return normalizeEnvJSON(value)
}

func normalizeEnvJSON(value interface{}) (interface{}, error) {
	switch value := value.(type) {
	case json.Number:
		if i, err := value.Int64(); err == nil {
			return i, nil
		}
		if !strings.ContainsAny(string(value), ".eE") {
			return nil, fmt.Errorf("JSON integer outside int64 range")
		}
		return strconv.ParseFloat(string(value), 64)
	case map[string]interface{}:
		normalized := make(map[string]interface{}, len(value))
		for key, child := range value {
			lower := strings.ToLower(key)
			if _, exists := normalized[lower]; exists {
				return nil, fmt.Errorf("case-insensitive JSON key collision")
			}
			v, err := normalizeEnvJSON(child)
			if err != nil {
				return nil, err
			}
			normalized[lower] = v
		}
		return normalized, nil
	case []interface{}:
		for i, child := range value {
			v, err := normalizeEnvJSON(child)
			if err != nil {
				return nil, err
			}
			value[i] = v
		}
		return value, nil
	default:
		return value, nil
	}
}

// Viper's merge map API is the file layer, below changed flags and setters,
// and deep-merges ordinary nested maps. Reject a scalar overwrite of a map:
// Viper silently ignores this case, and its log may contain the value.
func (s *config) mergeEnvironment(overlay map[string]interface{}) error {
	var validate func(string, map[string]interface{}) error
	validate = func(prefix string, values map[string]interface{}) error {
		for key, value := range values {
			path := prefix + key
			if children, isMap := value.(map[string]interface{}); isMap {
				if err := validate(path+".", children); err != nil {
					return err
				}
			} else {
				switch s.v.Get(path).(type) {
				case map[string]interface{}, map[interface{}]interface{}:
					return fmt.Errorf("environment key %q cannot replace a configuration map with a scalar", path)
				}
			}
		}
		return nil
	}
	if err := validate("", overlay); err != nil {
		return err
	}
	if err := s.v.MergeConfigMap(overlay); err != nil {
		return fmt.Errorf("merge environment configuration: %w", err)
	}
	return nil
}
