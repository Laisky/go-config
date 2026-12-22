package config

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Laisky/errors"
	gutils "github.com/Laisky/go-utils/v3"
	"github.com/Laisky/go-utils/v3/encrypt"
	"github.com/Laisky/go-utils/v3/log"
	zap "github.com/Laisky/zap"
	"github.com/fsnotify/fsnotify"
	"github.com/mitchellh/mapstructure"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

// Config to load configurations from file
//
// # Features
//
// support encrypted file with AES
//
// support `include: xxx.toml` to include other file
//
// support watch file changes and auto reload
//
// goroutine-safe viper
//
// Example
//
//	  import gconfig "github.com/Laisky/go-config"
//
//	  cfg := gconfig.New()
//	  cfg.LoadFromFile("/etc/app/settings.yml",
//	  	gconfig.WithEnableInclude(),
//			gconfig.WithAesEncrypt([]byte("secret")),
//			gconfig.WithWatchFileModified(nil),
//	  )
//
//	  cfg.Unmarshal(&yourConfigStruct)
//
// More informations can be found at godoc samples
type Config interface {
	BindPFlags(p *pflag.FlagSet) error
	Get(key string) interface{}
	GetString(key string) string
	GetStringSlice(key string) []string
	GetBool(key string) bool
	GetInt(key string) int
	GetInt64(key string) int64
	GetDuration(key string) time.Duration
	Set(key string, val interface{})
	IsSet(key string) bool
	Unmarshal(obj interface{}) error
	UnmarshalKey(key string, obj interface{}) error
	GetStringMap(key string) map[string]interface{}
	GetStringMapString(key string) map[string]string
	ReadConfig(in io.Reader) error
	MergeConfig(in io.Reader) error
	LoadFromDir(dirPath string, opts ...Option) error
	LoadFromFile(entryFile string, opts ...Option) (err error)
	loadConfigFiles(opt *option, cfgFiles []string) (err error)
	LoadFromConfigServer(url, app, profile, label string) (err error)
	LoadFromConfigServerWithRawYaml(url, app, profile, label, key string) (err error)
	LoadSettings()
}

// AtomicFieldBool is a bool field which is goroutine-safe
type AtomicFieldBool struct {
	v int64
}

// True value == true
func (a *AtomicFieldBool) True() bool {
	return atomic.LoadInt64(&a.v) == 1
}

// SetTrue set true
func (a *AtomicFieldBool) SetTrue() {
	atomic.StoreInt64(&a.v, 1)
}

// SetFalse set false
func (a *AtomicFieldBool) SetFalse() {
	atomic.StoreInt64(&a.v, 0)
}

const defaultConfigFileName = "settings.yml"

// config type of project settings
type config struct {
	sync.RWMutex

	// v includes flags and explicit setters. lower contains only file and
	// environment data, so validation is independent of higher priorities.
	v              *viper.Viper
	lower          *viper.Viper
	hasEnvironment bool
	environment    map[string]interface{}
	sources        []fileSource
	sourceBytes    int
	sourceOverflow bool
	borrowed       map[string]borrowedValue
	borrowedDirty  bool
	configType     string

	watchOnce sync.Once
}

// Shared is the settings for this project
//
// enhance viper.Viper with threadsafe and richer features.
//
// Basic Usage
//
//	  import gutils "github.com/Laisky/go-utils/v3"
//
//		 gutils.Shared.
var Shared = New()

var S = Shared

// New new settings
func New() Config {
	return &config{
		v:     viper.New(),
		lower: viper.New(),
	}
}

// BindPFlags bind pflags to settings
func (s *config) BindPFlags(p *pflag.FlagSet) error {
	s.Lock()
	defer s.Unlock()

	return s.v.BindPFlags(p)
}

// Get get setting by key
func (s *config) Get(key string) interface{} {
	s.Lock()
	defer s.Unlock()

	return s.borrow("get:"+key, s.v.Get(key))
}

// GetString get setting by key
func (s *config) GetString(key string) string {
	s.RLock()
	defer s.RUnlock()

	return s.v.GetString(key)
}

// GetStringSlice get setting by key
func (s *config) GetStringSlice(key string) []string {
	s.Lock()
	defer s.Unlock()

	return s.borrow("slice:"+key, s.v.GetStringSlice(key)).([]string)
}

// GetBool get setting by key
func (s *config) GetBool(key string) bool {
	s.RLock()
	defer s.RUnlock()

	return s.v.GetBool(key)
}

// GetInt get setting by key
func (s *config) GetInt(key string) int {
	s.RLock()
	defer s.RUnlock()

	return s.v.GetInt(key)
}

// GetInt64 get setting by key
func (s *config) GetInt64(key string) int64 {
	s.RLock()
	defer s.RUnlock()

	return s.v.GetInt64(key)
}

// GetDuration get setting by key
func (s *config) GetDuration(key string) time.Duration {
	s.RLock()
	defer s.RUnlock()

	return s.v.GetDuration(key)
}

// Set set setting by key
func (s *config) Set(key string, val interface{}) {
	s.Lock()
	defer s.Unlock()

	s.v.Set(key, val)
}

// IsSet check whether exists
func (s *config) IsSet(key string) bool {
	s.Lock()
	defer s.Unlock()

	return s.v.IsSet(key)
}

// Unmarshal unmarshals the config into a Struct. Make sure that the tags
// on the fields of the structure are properly set.
func (s *config) Unmarshal(obj interface{}) error {
	s.Lock()
	defer s.Unlock()
	return s.v.Unmarshal(obj, s.decodeSnapshot("unmarshal"))
}

// UnmarshalKey takes a single key and unmarshals it into a Struct.
func (s *config) UnmarshalKey(key string, obj interface{}) error {
	s.Lock()
	defer s.Unlock()
	return s.v.UnmarshalKey(key, obj, s.decodeSnapshot("unmarshal-key:"+key))
}

// GetStringMap return map contains interface
func (s *config) GetStringMap(key string) map[string]interface{} {
	s.Lock()
	defer s.Unlock()

	return s.borrow("map:"+key, s.v.GetStringMap(key)).(map[string]interface{})
}

// GetStringMapString return map contains strings
func (s *config) GetStringMapString(key string) map[string]string {
	s.Lock()
	defer s.Unlock()
	return s.borrow("string-map:"+key, s.v.GetStringMapString(key)).(map[string]string)
}

type fileSource struct {
	data   []byte
	format string
}
type borrowedValue struct{ live, snapshot interface{} }

// Legacy file-only callers may mutate returned maps and slices. Preserve that
// behavior, but never publish an env snapshot built from stale file data.
func (s *config) borrow(key string, value interface{}) interface{} {
	switch reflect.ValueOf(value).Kind() {
	case reflect.Map, reflect.Slice:
		if s.hasEnvironment {
			return cloneEnvValue(value)
		}
		if s.borrowed == nil {
			s.borrowed = make(map[string]borrowedValue)
		}
		if _, ok := s.borrowed[key]; !ok {
			s.borrowed[key] = borrowedValue{value, cloneEnvValue(value)}
		}
	}
	return value
}

// Match Viper's standard decode hooks, adding only snapshot isolation before
// mapstructure can return an interface containing a mutable input object.
func (s *config) decodeSnapshot(key string) viper.DecoderConfigOption {
	first := true
	snapshot := func(_, _ reflect.Type, input interface{}) (interface{}, error) {
		if first {
			first = false
			return s.borrow(key, input), nil
		}
		return input, nil
	}
	return viper.DecodeHook(mapstructure.ComposeDecodeHookFunc(
		snapshot,
		mapstructure.StringToTimeDurationHookFunc(),
		mapstructure.StringToSliceHookFunc(","),
	))
}

func (s *config) hasBorrowedMutation() bool {
	if s.borrowedDirty {
		return true
	}
	for _, ref := range s.borrowed {
		if !reflect.DeepEqual(ref.live, ref.snapshot) {
			return true
		}
	}
	return false
}

func (s *config) setConfigType(format string) {
	s.configType = format
	s.v.SetConfigType(format)
	s.lower.SetConfigType(format)
}
func (s *config) publish(staged *config) {
	s.v, s.lower = staged.v, staged.lower
	s.environment, s.hasEnvironment = staged.environment, staged.hasEnvironment
	s.sources, s.configType = staged.sources, staged.configType
	s.sourceBytes, s.sourceOverflow = staged.sourceBytes, staged.sourceOverflow
	s.borrowed = nil
	s.borrowedDirty = false
}

// A bounded replay log is only used on first transition from legacy
// file-only mode with borrowed mutable references. Environment mode never
// retains file input bytes, and repeated MergeConfig does not replay history.
const maxLegacyReplayBytes = 16 << 20
const maxLegacyReplaySources = 128

func (s *config) rememberSource(data []byte) {
	if s.hasEnvironment || s.sourceOverflow {
		return
	}
	if len(s.sources) == maxLegacyReplaySources || len(data) > maxLegacyReplayBytes-s.sourceBytes {
		s.sources = nil
		s.sourceBytes = 0
		s.sourceOverflow = true
		return
	}
	s.sources = append(s.sources, fileSource{data: data, format: s.configType})
	s.sourceBytes += len(data)
}

// Recreate Viper's file maps using exactly the original inputs, without
// serializing through AllSettings (which flattens literal dotted keys and
// drops empty maps). No old mutable getter alias can reach the new snapshot.
func (s *config) rebuildFileConfig() (*config, error) {
	staged := s.stageFileConfig()
	if len(s.sources) == 0 {
		if err := staged.readConfig(bytes.NewReader(nil)); err != nil {
			return nil, err
		}
	} else {
		for i, src := range s.sources {
			staged.setConfigType(src.format)
			var err error
			if i == 0 {
				err = staged.readConfig(bytes.NewReader(src.data))
			} else {
				err = staged.mergeConfig(bytes.NewReader(src.data))
			}
			if err != nil {
				return nil, err
			}
		}
	}
	staged.setConfigType(s.configType)
	return staged, nil
}

// stageFileConfig copies the Viper handles under the configuration lock, not
// their live file maps. Before a staged merge, ReadConfig resets Viper's
// file layer to a new map. The pinned Viper implementation keeps flags and
// Set values in separate registries, which remain untouched during file
// loading. This lets a successful load publish both new snapshots together
// without rebinding flags or losing existing Set values.
func (s *config) stageFileConfig() *config {
	v, lower := *s.v, *s.lower
	return &config{v: &v, lower: &lower, hasEnvironment: s.hasEnvironment, environment: s.environment, sources: append([]fileSource(nil), s.sources...), sourceBytes: s.sourceBytes, sourceOverflow: s.sourceOverflow, configType: s.configType}
}

func (s *config) readConfig(in io.Reader) error {
	data, err := io.ReadAll(in)
	if err != nil {
		return errors.Wrap(err, "read configuration")
	}
	if err = s.lower.ReadConfig(bytes.NewReader(data)); err != nil {
		return errors.Wrap(err, "parse file configuration")
	}
	if err = s.v.ReadConfig(bytes.NewReader(data)); err != nil {
		return errors.Wrap(err, "parse effective configuration")
	}
	s.hasEnvironment = false
	s.environment = nil
	s.sources = nil
	s.sourceBytes, s.sourceOverflow = 0, false
	s.rememberSource(data)
	s.borrowed = nil
	s.borrowedDirty = false
	return nil
}

func (s *config) mergeConfig(in io.Reader) error {
	data, err := io.ReadAll(in)
	if err != nil {
		return errors.Wrap(err, "read configuration to merge")
	}

	if err = s.lower.MergeConfig(bytes.NewReader(data)); err != nil {
		return errors.Wrap(err, "merge file configuration")
	}
	if err = s.v.MergeConfig(bytes.NewReader(data)); err != nil {
		return errors.Wrap(err, "merge effective configuration")
	}
	s.rememberSource(data)
	return nil
}

func (s *config) ReadConfig(in io.Reader) error {
	s.Lock()
	defer s.Unlock()

	staged := s.stageFileConfig()
	if err := staged.readConfig(in); err != nil {
		return errors.Wrap(err, "read staged configuration")
	}
	s.publish(staged)
	return nil
}

func (s *config) MergeConfig(in io.Reader) error {
	s.Lock()
	defer s.Unlock()

	if !s.hasEnvironment {
		// Distinguish a known library merge from a preceding direct mutation.
		s.borrowedDirty = s.hasBorrowedMutation()
		if err := s.mergeConfig(in); err != nil {
			return err
		}
		for key, ref := range s.borrowed {
			ref.snapshot = cloneEnvValue(ref.live)
			s.borrowed[key] = ref
		}
		return nil
	}
	if err := ensureNoRawValueTrace(); err != nil {
		return err
	}
	data, err := io.ReadAll(in)
	if err != nil {
		return errors.Wrap(err, "read configuration to merge")
	}
	// Reject file updates that would create a shape conflict with an active
	// override before Viper can perform a raw-value diagnostic.
	incoming := viper.New()
	incoming.SetConfigType(s.configType)
	if err = incoming.ReadConfig(bytes.NewReader(data)); err != nil {
		return errors.Wrap(err, "parse configuration to merge")
	}
	for _, key := range incoming.AllKeys() {
		switch s.lower.Get(key).(type) {
		case map[string]interface{}, map[interface{}]interface{}:
			return errors.New("cannot merge a scalar into a configuration map while an environment overlay is active")
		}
	}
	// Validate only the environment-affected roots in a detached map.
	// Incoming file data is parsed once in the validator and in each Viper
	// below; no previous input history is replayed.
	affected := make(map[string]interface{}, len(s.environment))
	for key := range s.environment {
		if value := s.lower.Get(key); value != nil {
			affected[key] = cloneEnvValue(value)
		}
	}
	validation := &config{lower: viper.New()}
	validation.lower.SetConfigType(s.configType)
	if err = validation.lower.MergeConfigMap(affected); err != nil {
		return errors.Wrap(err, "stage current configuration")
	}
	if err = validation.lower.MergeConfig(bytes.NewReader(data)); err != nil {
		return errors.Wrap(err, "stage file merge")
	}
	if err = validation.validateEnvironment(s.environment); err != nil {
		return errors.Wrap(err, "validate retained environment configuration")
	}
	// All parsing and structural errors have been checked. The pinned Viper
	// MergeConfigMap cannot fail once parsing succeeds.
	if err = s.mergeConfig(bytes.NewReader(data)); err != nil {
		return err
	}
	return s.applyEnvironment(s.environment)
}

// LoadFromDir load settings from dir, default fname is `settings.yml`
func (s *config) LoadFromDir(dirPath string, opts ...Option) error {
	fpath := filepath.Join(dirPath, defaultConfigFileName)
	return s.LoadFromFile(fpath, opts...)
}

type option struct {
	enableInclude bool
	envPrefix     string
	aesKey        []byte
	// encryptedSuffix encrypted file must end with this suffix
	encryptedSuffix string
	// watchModify automate update when file modified
	watchModify         bool
	watchModifyCallback func(fsnotify.Event)
}

const (
	defaultEncryptSuffix = ".enc"
)

func (o *option) fillDefault() *option {
	o.encryptedSuffix = defaultEncryptSuffix
	return o
}

func (o *option) applyOptfs(opts ...Option) (*option, error) {
	for _, opt := range opts {
		if err := opt(o); err != nil {
			return nil, err
		}
	}

	return o, nil
}

// Option opt for settings
type Option func(*option) error

// WithEnableInclude enable `include` in config file
func WithEnableInclude() Option {
	return func(opt *option) error {
		opt.enableInclude = true
		return nil
	}
}

// WithAesEncrypt decrypt config file by aes
func WithAesEncrypt(key []byte) Option {
	return func(opt *option) error {
		if len(key) == 0 {
			return errors.Errorf("aes key is empty")
		}

		opt.aesKey = key
		return nil
	}
}

// WithEncryptedFileSuffix only decrypt files which name ends with `encryptedSuffix`
func WithEncryptedFileSuffix(suffix string) Option {
	return func(opt *option) error {
		opt.encryptedSuffix = suffix
		return nil
	}
}

// WithWatchFileModified automate update when file modified
//
// callback will be called when file modified.
// you can set callback to nil if you don't want to process file changing event manually.
func WithWatchFileModified(callback func(fsnotify.Event)) Option {
	return func(opt *option) error {
		opt.watchModify = true
		opt.watchModifyCallback = callback
		return nil
	}
}

const settingsIncludeKey = "include"

// isSettingsFileEncrypted encrypted file's name contains encryptedMark
func isSettingsFileEncrypted(opt *option, fname string) bool {
	if opt.aesKey == nil {
		return false
	}

	if opt.encryptedSuffix != "" &&
		strings.HasSuffix(fname, opt.encryptedSuffix) {
		return true
	}

	return false
}

func (s *config) watch(opt *option, entryFile string, files []string, opts ...Option) {
	s.watchOnce.Do(func() {
		if err := gutils.WatchFileChanging(context.Background(), files, func(e fsnotify.Event) {
			if err := s.LoadFromFile(entryFile, opts...); err != nil {
				log.Shared.Error("file watcher auto reload settings", zap.Error(err))
			}

			if opt.watchModifyCallback != nil {
				opt.watchModifyCallback(e)
			}
		}); err != nil {
			log.Shared.Error("watch file error", zap.Error(err), zap.Strings("files", files))
		}

		log.Shared.Debug("watching config files", zap.Strings("files", files))
	})
}

// LoadFromFile load settings from file
func (s *config) LoadFromFile(entryFile string, opts ...Option) (err error) {
	if ok, err := gutils.IsFile(entryFile); err != nil {
		return errors.Wrapf(err, "check config file path %q", entryFile)
	} else if !ok {
		return errors.Errorf("%q is not a file", entryFile)
	}

	opt, err := new(option).fillDefault().applyOptfs(opts...)
	if err != nil {
		return errors.Wrap(err, "apply options")
	}

	var envOverlay map[string]interface{}
	if opt.envPrefix != "" {
		envOverlay, err = readEnvironment(opt.envPrefix, os.Environ())
		if err != nil {
			return errors.Wrap(err, "read environment configuration")
		}
	}

	// Keep readers from observing intermediate file/include values before
	// the higher-priority environment overlay is applied.
	s.Lock()
	defer s.Unlock()

	staged := s.stageFileConfig()
	logger := log.Shared.With(
		zap.String("file", entryFile),
		zap.Bool("include", opt.enableInclude),
	)

	curFpath := entryFile
	cfgDir := filepath.Dir(entryFile)
	cfgFiles := []string{entryFile}
	var fp *os.File

RECUR_INCLUDE_LOOP:
	for {
		if fp, err = os.Open(curFpath); err != nil {
			return errors.Wrapf(err, "open config file `%s`", curFpath)
		}
		defer gutils.SilentClose(fp)

		configType := strings.TrimLeft(filepath.Ext(strings.TrimSuffix(curFpath, opt.encryptedSuffix)), ".")
		staged.setConfigType(configType)
		if isSettingsFileEncrypted(opt, curFpath) {
			decrptReader, err := encrypt.NewAesReaderWrapper(fp, opt.aesKey)
			if err != nil {
				return err
			}

			if err = staged.readConfig(decrptReader); err != nil {
				return errors.Wrapf(err, "load encrypted config from file `%s`", curFpath)
			}
		} else {
			if err = staged.readConfig(fp); err != nil {
				return errors.Wrapf(err, "load config from file `%s`", curFpath)
			}
		}

		_ = fp.Close()
		if curFpath = staged.v.GetString(settingsIncludeKey); curFpath == "" {
			break
		}

		curFpath = filepath.Join(cfgDir, curFpath)
		for _, f := range cfgFiles {
			if f == curFpath {
				break RECUR_INCLUDE_LOOP
			}
		}

		cfgFiles = append(cfgFiles, curFpath)
	}

	if err = staged.loadConfigFiles(opt, cfgFiles); err != nil {
		return err
	}

	if envOverlay != nil {
		if err = staged.mergeEnvironment(envOverlay); err != nil {
			return errors.Wrap(err, "apply environment configuration")
		}
	}

	s.publish(staged)

	if opt.watchModify {
		s.watch(opt, entryFile, cfgFiles, opts...)
	}

	logger.Info("load configs", zap.Strings("config_files", cfgFiles))
	return nil
}

func (s *config) loadConfigFiles(opt *option, cfgFiles []string) (err error) {
	var (
		filePath string
		fp       *os.File
	)
	for i := len(cfgFiles) - 1; i >= 0; i-- {
		if err = func() error {
			filePath = cfgFiles[i]
			if fp, err = os.Open(filePath); err != nil {
				return errors.Wrapf(err, "open config file `%s`", filePath)
			}
			defer gutils.SilentClose(fp)

			if isSettingsFileEncrypted(opt, filePath) {
				encryptedFp, err := encrypt.NewAesReaderWrapper(fp, opt.aesKey)
				if err != nil {
					return err
				}

				if err = s.mergeConfig(encryptedFp); err != nil {
					return errors.Wrapf(err, "merge encrypted config file `%s`", filePath)
				}
			} else {
				if err = s.mergeConfig(fp); err != nil {
					return errors.Wrapf(err, "merge config file `%s`", filePath)
				}
			}

			return nil
		}(); err != nil {
			return err
		}
	}

	return nil
}

// LoadFromConfigServer load configs from config-server,
//
// endpoint `{url}/{app}/{profile}/{label}`
func (s *config) LoadFromConfigServer(url, app, profile, label string) (err error) {
	log.Shared.Info("load settings from remote",
		zap.String("url", url),
		zap.String("profile", profile),
		zap.String("label", label),
		zap.String("app", app))

	srv := NewSpringConfigServer(url, app, profile, label)
	if err = srv.Fetch(); err != nil {
		return errors.Wrap(err, "try to fetch remote config got error")
	}
	s.Lock()
	defer s.Unlock()
	srv.Map(s.v.Set)

	return nil
}

// LoadFromConfigServerWithRawYaml load configs from config-server
//
// endpoint `{url}/{app}/{profile}/{label}`
//
// load raw yaml content and parse.
func (s *config) LoadFromConfigServerWithRawYaml(url, app, profile, label, key string) (err error) {
	log.Shared.Info("load settings from remote",
		zap.String("url", url),
		zap.String("profile", profile),
		zap.String("label", label),
		zap.String("app", app))

	srv := NewSpringConfigServer(url, app, profile, label)
	if err = srv.Fetch(); err != nil {
		return errors.Wrap(err, "try to fetch remote config got error")
	}
	raw, ok := srv.GetString(key)
	if !ok {
		return errors.Errorf("can not load raw cfg with key `%s`", key)
	}
	log.Shared.Debug("load raw cfg", zap.String("raw", raw))
	s.Lock()
	defer s.Unlock()

	staged := s.stageFileConfig()
	staged.setConfigType("yaml")
	if err = staged.readConfig(bytes.NewReader([]byte(raw))); err != nil {
		return errors.Wrap(err, "try to load config file got error")
	}
	s.publish(staged)

	return nil
}

// LoadSettings load settings file
func (s *config) LoadSettings() {
	s.Lock()
	defer s.Unlock()

	staged := s.stageFileConfig()
	if err := staged.lower.ReadInConfig(); err != nil {
		panic(errors.Errorf("fatal error config file: %s", err))
	}
	if err := staged.v.ReadInConfig(); err != nil {
		panic(errors.Errorf("fatal error config file: %s", err))
	}
	data, err := os.ReadFile(staged.lower.ConfigFileUsed())
	if err != nil {
		panic(errors.Wrap(err, "read settings snapshot"))
	}
	staged.configType = strings.TrimLeft(filepath.Ext(staged.lower.ConfigFileUsed()), ".")
	staged.sources = nil
	staged.sourceBytes, staged.sourceOverflow = 0, false
	staged.rememberSource(data)
	staged.environment = nil
	staged.hasEnvironment = false
	s.publish(staged)
}
