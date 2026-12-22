// Package config loads bootstrap settings and manages live configuration.
package config

import (
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"dataops/internal/analytics"
	"dataops/internal/connectors"
)

type Endpoint struct {
	URL, Token string
}

type BootstrapSettings struct {
	HTTPTimeout, Lookback, BucketWidth, PrometheusStep time.Duration
	OpsToken, ConfigPath, SnapshotPath                 string
	PostgresDSNs                                       map[string]string
	PrometheusQuery                                    string
	Correlation                                        analytics.CorrelationConfig
	Anomaly                                            analytics.AnomalyConfig
	Forecast                                           analytics.ForecastConfig
	sourceCredentials                                  map[string]Endpoint
}

// CollectionConfig contains the effective inputs for a single configuration version.
type CollectionConfig struct {
	BootstrapSettings
	QueryTimeout                                  time.Duration
	Prometheus, IoTAPI, LabOps, Dimora, AIControl Endpoint
}

func LoadBootstrap() (BootstrapSettings, error) {
	var c BootstrapSettings
	for key, target := range map[string]*time.Duration{
		"HTTP_TIMEOUT": &c.HTTPTimeout, "LOOKBACK": &c.Lookback, "BUCKET_WIDTH": &c.BucketWidth,
		"PROMETHEUS_STEP": &c.PrometheusStep,
	} {
		if err := parse(key, target, time.ParseDuration, func(v time.Duration) bool { return v > 0 }); err != nil {
			return c, err
		}
	}
	for key, target := range map[string]*int{
		"CORRELATION_MIN_SAMPLES": &c.Correlation.MinSamples,
		"ANOMALY_WINDOW":          &c.Anomaly.Window, "ANOMALY_MIN_SAMPLES": &c.Anomaly.MinSamples,
		"FORECAST_HORIZON": &c.Forecast.Horizon, "FORECAST_MIN_SAMPLES": &c.Forecast.MinSamples,
	} {
		if err := parse(key, target, strconv.Atoi, func(v int) bool { return v > 0 }); err != nil {
			return c, err
		}
	}
	for key, target := range map[string]*float64{
		"ANOMALY_THRESHOLD": &c.Anomaly.Threshold, "ANOMALY_CRITICAL_THRESHOLD": &c.Anomaly.CriticalThreshold, "FORECAST_BAND_MULTIPLIER": &c.Forecast.BandMultiplier,
	} {
		decode := func(s string) (float64, error) { return strconv.ParseFloat(s, 64) }
		if err := parse(key, target, decode, func(v float64) bool { return v > 0 && !math.IsInf(v, 0) }); err != nil {
			return c, err
		}
	}
	c.OpsToken = os.Getenv("DATAOPS_OPS_TOKEN")
	c.ConfigPath = os.Getenv("DATAOPS_CONFIG_PATH")
	c.SnapshotPath = os.Getenv("DATAOPS_SNAPSHOT_PATH")
	c.PrometheusQuery = env("PROMETHEUS_QUERY")
	c.Anomaly.Method = analytics.AnomalyMethod(env("ANOMALY_METHOD"))
	if raw := env("CORRELATION_LAGS"); raw != "" {
		for _, value := range strings.Split(raw, ",") {
			lag, err := strconv.Atoi(strings.TrimSpace(value))
			if err != nil {
				return c, errors.New("invalid DATAOPS_CORRELATION_LAGS")
			}
			c.Correlation.Lags = append(c.Correlation.Lags, lag)
		}
	}
	c.PostgresDSNs = make(map[string]string)
	for _, database := range []string{"pi_mix", "home_keep", "appdb", "ai_control", "litellm"} {
		if dsn := env("PG_DSN_" + strings.ToUpper(database)); dsn != "" {
			c.PostgresDSNs[database] = dsn
		}
	}
	c.sourceCredentials = make(map[string]Endpoint)
	for name := range (Sources{}).entries() {
		if token := os.Getenv("DATAOPS_" + strings.ToUpper(name) + "_TOKEN"); token != "" {
			c.sourceCredentials[name] = Endpoint{URL: env(strings.ToUpper(name) + "_URL"), Token: token}
		}
	}
	return c, nil
}

func (b BootstrapSettings) Collection(settings RuntimeSettings) CollectionConfig {
	endpoint := func(name string, source SourceSettings) Endpoint {
		if !source.Enabled {
			return Endpoint{}
		}
		result := Endpoint{URL: source.URL}
		if credentials := b.sourceCredentials[name]; credentials.URL == source.URL {
			result.Token = credentials.Token
		}
		return result
	}
	return CollectionConfig{
		BootstrapSettings: b,
		QueryTimeout:      time.Duration(settings.QueryTimeoutSeconds) * time.Second,
		Prometheus:        endpoint("prometheus", settings.Sources.Prometheus),
		IoTAPI:            endpoint("iot_api", settings.Sources.IoTAPI),
		LabOps:            endpoint("labops", settings.Sources.LabOps),
		Dimora:            endpoint("dimora", settings.Sources.Dimora),
		AIControl:         endpoint("ai_control", settings.Sources.AIControl),
	}
}

func (b BootstrapSettings) EnabledSources(settings RuntimeSettings) []string {
	names := make([]string, 0)
	for db := range b.PostgresDSNs {
		names = append(names, "postgres."+db)
	}
	for name, source := range settings.Sources.entries() {
		if source.Enabled {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

func (c CollectionConfig) validateSources() error {
	switch {
	case c.BucketWidth != time.Hour && c.BucketWidth != 24*time.Hour:
		return errors.New("DATAOPS_BUCKET_WIDTH must select hourly or daily analytics")
	case c.Lookback < c.BucketWidth || c.Lookback%c.BucketWidth != 0:
		return errors.New("DATAOPS_LOOKBACK must be a positive multiple of DATAOPS_BUCKET_WIDTH")
	case c.Lookback > connectors.MaxWindow-c.BucketWidth:
		return errors.New("DATAOPS_LOOKBACK plus DATAOPS_BUCKET_WIDTH exceeds the bounded source window")
	case len(c.Correlation.Lags) == 0:
		return errors.New("configured sources require DATAOPS_CORRELATION_LAGS")
	case c.Prometheus.URL != "" && (c.PrometheusQuery == "" || c.PrometheusStep < time.Millisecond):
		return errors.New("the Prometheus source requires DATAOPS_PROMETHEUS_QUERY and a DATAOPS_PROMETHEUS_STEP of at least one millisecond")
	}
	if c.Prometheus.URL != "" {
		if err := connectors.ValidatePrometheusRange(c.Lookback+c.BucketWidth, c.PrometheusStep); err != nil {
			return fmt.Errorf("DATAOPS_PROMETHEUS_STEP: %w", err)
		}
	}
	if _, err := analytics.Correlate(0, nil, c.Correlation); err != nil {
		return fmt.Errorf("DATAOPS_CORRELATION_MIN_SAMPLES and DATAOPS_CORRELATION_LAGS: %w", err)
	}
	if err := c.Anomaly.Validate(); err != nil {
		return fmt.Errorf("DATAOPS_ANOMALY_*: %w", err)
	}
	if err := c.Forecast.Validate(); err != nil {
		return fmt.Errorf("DATAOPS_FORECAST_*: %w", err)
	}
	return nil
}

func env(key string) string {
	return strings.TrimSpace(os.Getenv("DATAOPS_" + key))
}

func parse[T any](key string, target *T, decode func(string) (T, error), valid func(T) bool) error {
	if value := env(key); value != "" {
		parsed, err := decode(value)
		if err != nil || !valid(parsed) {
			return fmt.Errorf("invalid DATAOPS_%s", key)
		}
		*target = parsed
	}
	return nil
}
