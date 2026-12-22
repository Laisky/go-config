# Go-Config

Separate from Laisky/go-utils Settings

| Version | Golang |
| ------- | ------ |
| v1      | >=1.18 |
| v2      | >=1.19 |

## File and environment configuration (v2)

Environment loading is opt-in. Existing callers keep their file-only behavior,
including failure when the requested file does not exist.

```go
cfg := config.New()
err := cfg.LoadFromFile("/etc/service/settings.yml",
    config.WithEnvPrefix("MY_SERVICE"),
)
if err != nil {
    return fmt.Errorf("load service settings: %w", err)
}
```

For this prefix, environment names start with `MY_SERVICE_`. Separate nested
configuration keys with two underscores; a single underscore remains part of
a key. Names are case-insensitive after the exact uppercase prefix.

| Variable | Config key | Value |
| --- | --- | --- |
| `MY_SERVICE_DATABASE__PASSWORD=001234` | `database.password` | exact string `001234` |
| `MY_SERVICE_DATABASE__MAX_CONNECTIONS=50` | `database.max_connections` | string `50`, readable with `GetInt` |
| `MY_SERVICE_SERVER__TIMEOUT=30s` | `server.timeout` | string `30s`, readable with `GetDuration` |
| `MY_SERVICE_SERVER__LABEL=` | `server.label` | explicit empty string |

Strings are **never automatically parsed**. Typed getters and `Unmarshal`
perform the same Viper conversions as before. To supply a typed JSON value,
use two underscores immediately after the prefix:

```sh
export MY_SERVICE__SERVER__PEERS='["primary","backup"]'
export MY_SERVICE__SERVER__LIMITS='{"requests":50,"burst":5}'
export MY_SERVICE__SERVER__ENABLED=true
```

JSON arrays replace existing arrays; JSON objects deep-merge into configuration
objects, so a partial object keeps its unspecified file siblings. Use explicit
JSON objects for literal dotted map keys or other keys that cannot be expressed
using environment variable names. Integer JSON values preserve signed 64-bit
precision; a top-level JSON `null` is rejected. Do not set the string and JSON
forms of the same key or both a parent and its child. Invalid or ambiguous
environment names, JSON values and overlaps are rejected without including
environment values in errors.

No intermediate file is necessary when the application explicitly wants
environment-only configuration:

```go
cfg := config.New()
if err := config.LoadFromEnv(cfg, "MY_SERVICE"); err != nil {
    return fmt.Errorf("load service settings: %w", err)
}
```

`LoadFromEnv` merges a snapshot into an existing configuration from `New`;
it does not create, edit or require a file. To re-read file configuration with
a fresh environment snapshot, call `LoadFromFile`/`LoadFromDir` again using
`WithEnvPrefix`. The same option re-applies environment overrides after a
successful watched file reload.

Precedence from lowest to highest: unchanged flag defaults, included/entry
configuration files (existing order), environment, explicitly changed flags,
and `Set`. Configuration files still control which files they include;
environment variables do not redirect include discovery. A later MergeConfig
keeps the last accepted environment values at their original priority.

Legacy file-only getters and decoding retain their existing behavior. Enable
environment loading before obtaining maps or slices (which can expose mutable
Viper values). To opt in after those operations, explicitly reload with
LoadFromFile or LoadFromDir and WithEnvPrefix, or create a new configuration.
Once enabled, map/slice getters and decoding return detached values; use Set
for explicit runtime changes.

Environment overlays validate the file layer independently of higher-priority
flags/Set values. A scalar cannot replace a file object, while a JSON object
can replace a scalar or deep-merge an existing object. Ambiguous logical
paths (for example, a nested path targeting a different literal dotted key)
are rejected; explicitly supply the literal key inside a JSON object instead.
Repeated JSON keys, including case-insensitive duplicates, are rejected.
A rejected file load or watched reload retains the last successful
configuration; correcting the file permits the next reload.

The pinned Viper version writes raw configuration values at TRACE, including
successful merges. Environment loading therefore refuses to merge when that
specific raw-value logger has an active output sink; leave it disabled
(the library default). It never changes global logging settings. File-only
loading is unaffected. Other application logging levels do not need to
change.
