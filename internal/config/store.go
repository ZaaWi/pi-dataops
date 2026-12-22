package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"dataops/internal/connectors"
)

const MaxConfigBytes = 32 << 10

var (
	ErrVersionConflict = errors.New("configuration version conflict")
	ErrInvalidSettings = errors.New("invalid runtime configuration")
)

type SourceSettings struct {
	Enabled bool   `json:"enabled"`
	URL     string `json:"url"`
}

type Sources struct {
	Prometheus SourceSettings `json:"prometheus"`
	IoTAPI     SourceSettings `json:"iot_api"`
	LabOps     SourceSettings `json:"labops"`
	Dimora     SourceSettings `json:"dimora"`
	AIControl  SourceSettings `json:"ai_control"`
}

func (s Sources) entries() map[string]SourceSettings {
	return map[string]SourceSettings{
		"prometheus": s.Prometheus, "iot_api": s.IoTAPI, "labops": s.LabOps,
		"dimora": s.Dimora, "ai_control": s.AIControl,
	}
}

type RuntimeSettings struct {
	Version                 int64     `json:"version"`
	UpdatedAt               time.Time `json:"updated_at"`
	PipelineEnabled         bool      `json:"pipeline_enabled"`
	PipelineIntervalSeconds int       `json:"pipeline_interval_seconds"`
	RunOnStart              bool      `json:"run_on_start"`
	QueryTimeoutSeconds     int       `json:"query_timeout_seconds"`
	MaxHistoryRuns          int       `json:"max_history_runs"`
	Sources                 Sources   `json:"sources"`
}

func (s RuntimeSettings) Interval() time.Duration {
	return time.Duration(s.PipelineIntervalSeconds) * time.Second
}

func (s RuntimeSettings) validate() error {
	switch {
	case s.PipelineIntervalSeconds != 0 && (s.PipelineIntervalSeconds < 60 || s.PipelineIntervalSeconds > 86400):
		return errors.New("pipeline_interval_seconds must be 0 or between 60 and 86400")
	case s.QueryTimeoutSeconds < 5 || s.QueryTimeoutSeconds > 120:
		return errors.New("query_timeout_seconds must be between 5 and 120")
	case s.MaxHistoryRuns < 10 || s.MaxHistoryRuns > 500:
		return errors.New("max_history_runs must be between 10 and 500")
	}
	for name, source := range s.Sources.entries() {
		if source.Enabled || source.URL != "" {
			if err := connectors.ValidateSourceURL(source.URL); err != nil {
				return fmt.Errorf("sources.%s.url: %w", name, err)
			}
		}
	}
	return nil
}

func bootstrapRuntime() (RuntimeSettings, error) {
	var s RuntimeSettings
	for key, target := range map[string]*int{
		"PIPELINE_INTERVAL": &s.PipelineIntervalSeconds, "QUERY_TIMEOUT": &s.QueryTimeoutSeconds,
	} {
		var d time.Duration
		if err := parse(key, &d, time.ParseDuration, func(v time.Duration) bool {
			return v >= 0 && v%time.Second == 0 && v <= 86400*time.Second
		}); err != nil {
			return s, err
		}
		*target = int(d / time.Second)
	}
	if err := parse("MAX_HISTORY_RUNS", &s.MaxHistoryRuns, strconv.Atoi, func(int) bool { return true }); err != nil {
		return s, err
	}
	if err := parse("RUN_ON_START", &s.RunOnStart, strconv.ParseBool, func(bool) bool { return true }); err != nil {
		return s, err
	}
	s.PipelineEnabled = s.Interval() > 0 || s.RunOnStart
	if err := parse("PIPELINE_ENABLED", &s.PipelineEnabled, strconv.ParseBool, func(bool) bool { return true }); err != nil {
		return s, err
	}
	for name, target := range map[string]*SourceSettings{
		"PROMETHEUS": &s.Sources.Prometheus, "IOT_API": &s.Sources.IoTAPI, "LABOPS": &s.Sources.LabOps,
		"DIMORA": &s.Sources.Dimora, "AI_CONTROL": &s.Sources.AIControl,
	} {
		target.URL = env(name + "_URL")
		target.Enabled = target.URL != ""
		if err := parse(name+"_ENABLED", &target.Enabled, strconv.ParseBool, func(bool) bool { return true }); err != nil {
			return s, err
		}
	}
	s.Version, s.UpdatedAt = 1, time.Now().UTC()
	return s, nil
}

type ConfigStore struct {
	mu          sync.RWMutex
	current     RuntimeSettings
	path        string
	validate    func(RuntimeSettings) error
	subscribers map[chan struct{}]struct{}
}

func OpenStore(b BootstrapSettings) (*ConfigStore, error) {
	if b.ConfigPath != "" && b.SnapshotPath != "" {
		configPath, configErr := filepath.Abs(b.ConfigPath)
		snapshotPath, snapshotErr := filepath.Abs(b.SnapshotPath)
		if configErr != nil || snapshotErr != nil || configPath == snapshotPath {
			return nil, errors.New("runtime configuration and results require distinct paths")
		}
	}
	s := &ConfigStore{
		path: b.ConfigPath, subscribers: make(map[chan struct{}]struct{}),
		validate: func(settings RuntimeSettings) error {
			if err := settings.validate(); err != nil {
				return err
			}
			if len(b.EnabledSources(settings)) > 0 {
				return b.Collection(settings).validateSources()
			}
			return nil
		},
	}
	settings, err := readRuntime(s.path)
	if errors.Is(err, os.ErrNotExist) {
		settings, err = bootstrapRuntime()
	} else if err == nil && (settings.Version < 1 || settings.UpdatedAt.IsZero()) {
		return nil, errors.New("persisted runtime configuration has invalid metadata")
	}
	if err != nil {
		return nil, err
	}
	if err := s.validate(settings); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidSettings, err)
	}
	s.current = settings
	return s, nil
}

func (s *ConfigStore) Current() RuntimeSettings {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.current
}

// Subscribe coalesces updates. Read Current after receiving a notification.
func (s *ConfigStore) Subscribe() (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	s.mu.Lock()
	s.subscribers[ch] = struct{}{}
	s.mu.Unlock()
	return ch, func() {
		s.mu.Lock()
		delete(s.subscribers, ch)
		s.mu.Unlock()
	}
}

func (s *ConfigStore) Update(next RuntimeSettings) (RuntimeSettings, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if next.Version != s.current.Version || next.Version == math.MaxInt64 {
		return s.current, ErrVersionConflict
	}
	if err := s.validate(next); err != nil {
		return s.current, fmt.Errorf("%w: %w", ErrInvalidSettings, err)
	}
	next.Version++
	next.UpdatedAt = time.Now().UTC()
	if s.path != "" {
		if err := persistRuntime(s.path, next); err != nil {
			return s.current, err
		}
	}
	s.current = next
	for ch := range s.subscribers {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	return next, nil
}

func DecodeRuntime(r io.Reader) (RuntimeSettings, error) {
	d := json.NewDecoder(r)
	d.DisallowUnknownFields()
	var settings *RuntimeSettings
	if err := d.Decode(&settings); err != nil || settings == nil {
		return RuntimeSettings{}, errors.New("invalid runtime configuration object")
	}
	if d.Decode(new(json.RawMessage)) != io.EOF {
		return RuntimeSettings{}, errors.New("unexpected data after runtime configuration")
	}
	return *settings, nil
}

func readRuntime(path string) (RuntimeSettings, error) {
	if path == "" {
		return RuntimeSettings{}, os.ErrNotExist
	}
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return RuntimeSettings{}, os.ErrNotExist
	}
	if err != nil {
		return RuntimeSettings{}, errors.New("could not open persisted runtime configuration")
	}
	defer file.Close()
	reader := &io.LimitedReader{R: file, N: MaxConfigBytes + 1}
	settings, err := DecodeRuntime(reader)
	if err != nil || reader.N == 0 {
		return RuntimeSettings{}, errors.New("could not decode persisted runtime configuration")
	}
	return settings, nil
}

func persistRuntime(path string, settings RuntimeSettings) error {
	body, err := json.Marshal(settings)
	if err != nil || len(body) > MaxConfigBytes {
		return errors.New("could not encode runtime configuration")
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".dataops-config-*")
	if err != nil {
		return errors.New("could not create temporary runtime configuration")
	}
	defer os.Remove(file.Name())
	_, writeErr := file.Write(body)
	syncErr := file.Sync()
	closeErr := file.Close()
	if writeErr != nil || syncErr != nil || closeErr != nil {
		return errors.New("could not write runtime configuration")
	}
	if err := os.Rename(file.Name(), path); err != nil {
		return errors.New("could not replace runtime configuration")
	}
	return nil
}
