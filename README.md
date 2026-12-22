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
environment variables do not redirect include discovery. Public MergeConfig
keeps the last accepted environment snapshot at its higher priority. Explicit
ReadConfig or a file reload without WithEnvPrefix starts a new file snapshot.

Legacy file-only map/slice getters continue exposing mutable values. When
switching an existing configuration to environment loading, use Set for
runtime changes, or explicitly reload the file before applying environment
variables if a previously returned map or slice has been edited. A mutated
borrowed value is rejected rather than silently lost or merged with secrets.
After environment loading, getters and decoding return detached maps/slices;
use Set to change configuration explicitly. To detach existing borrowed
references, standalone LoadFromEnv can replay up to 128 legacy file inputs
or 16 MiB of original configuration input (whichever comes first).
Configurations exceeding this bound can use a fresh LoadFromFile with
WithEnvPrefix instead. Environment mode retains no raw file history, and
subsequent merges do not replay prior inputs.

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
