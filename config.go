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

	// v includes flags and explicit setters; lower contains only file data.
	// Environment values are held separately to retain their precedence.
	v           *viper.Viper
	lower       *viper.Viper
	environment map[string]interface{}
	borrowed    atomic.Bool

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
	s.RLock()
	defer s.RUnlock()

	return s.snapshot(s.v.Get(key))
}

// GetString get setting by key
func (s *config) GetString(key string) string {
	s.RLock()
	defer s.RUnlock()

	return s.v.GetString(key)
}

// GetStringSlice get setting by key
func (s *config) GetStringSlice(key string) []string {
	s.RLock()
	defer s.RUnlock()

	return s.snapshot(s.v.GetStringSlice(key)).([]string)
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
	s.RLock()
	defer s.RUnlock()

	return s.v.Unmarshal(obj, s.decodeSnapshot())
}

// UnmarshalKey takes a single key and unmarshals it into a Struct.
func (s *config) UnmarshalKey(key string, obj interface{}) error {
	s.RLock()
	defer s.RUnlock()

	return s.v.UnmarshalKey(key, obj, s.decodeSnapshot())
}

// GetStringMap return map contains interface
func (s *config) GetStringMap(key string) map[string]interface{} {
	s.RLock()
	defer s.RUnlock()

	return s.snapshot(s.v.GetStringMap(key)).(map[string]interface{})
}

// GetStringMapString return map contains strings
func (s *config) GetStringMapString(key string) map[string]string {
	s.RLock()
	defer s.RUnlock()

	return s.snapshot(s.v.GetStringMapString(key)).(map[string]string)
}

// Legacy file-only methods retain their original mutable return values.
// Once an alias may have escaped, a fresh file load is needed to safely
// enable the new environment mode. Opt-in values are detached snapshots.
func (s *config) snapshot(value interface{}) interface{} {
	switch reflect.ValueOf(value).Kind() {
	case reflect.Map, reflect.Slice:
		if s.environment != nil {
			return cloneEnvValue(value)
		}
		s.borrowed.Store(true)
	}
	return value
}

func (s *config) decodeSnapshot() viper.DecoderConfigOption {
	// Apply the original Viper default conversions, but detach the initial
	// mapstructure input when environment loading is enabled.
	first := true
	hook := func(_, _ reflect.Type, value interface{}) (interface{}, error) {
		if first {
			first = false
			return s.snapshot(value), nil
		}
		return value, nil
	}
	return viper.DecodeHook(mapstructure.ComposeDecodeHookFunc(hook,
		mapstructure.StringToTimeDurationHookFunc(), mapstructure.StringToSliceHookFunc(",")))
}

func (s *config) publish(staged *config) {
	s.v, s.lower, s.environment = staged.v, staged.lower, staged.environment
	s.borrowed.Store(false)
}

// stageFileConfig copies the Viper handles under the configuration lock, not
// their live file maps. Before a staged merge, ReadConfig resets Viper's
// file layer to a new map. The pinned Viper implementation keeps flags and
// Set values in separate registries, which remain untouched during file
// loading. This lets a successful load publish both new snapshots together
// without rebinding flags or losing existing Set values.
func (s *config) stageFileConfig() *config {
	v, lower := *s.v, *s.lower
	return &config{v: &v, lower: &lower, environment: s.environment}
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
	s.environment = nil
	s.borrowed.Store(false)
	return nil
}

func (s *config) mergeConfig(in io.Reader) error {
	data, err := io.ReadAll(in)
	if err != nil {
		return errors.Wrap(err, "read configuration to merge")
	}
	if s.environment != nil {
		if err = s.validateFileMerge(data); err != nil {
			return err
		}
	}

	if err = s.lower.MergeConfig(bytes.NewReader(data)); err != nil {
		return errors.Wrap(err, "merge file configuration")
	}
	if err = s.v.MergeConfig(bytes.NewReader(data)); err != nil {
		return errors.Wrap(err, "merge effective configuration")
	}
	if s.environment != nil {
		return s.applyEnvironment(s.environment)
	}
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

	return s.mergeConfig(in)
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
		staged.v.SetConfigType(configType)
		staged.lower.SetConfigType(configType)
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
	staged.v.SetConfigType("yaml")
	staged.lower.SetConfigType("yaml")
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
	staged.environment = nil
	s.publish(staged)
}
