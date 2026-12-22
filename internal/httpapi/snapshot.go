package httpapi

import (
	"cmp"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"regexp"
	"slices"
	"time"

	"dataops/internal/analytics"
	"dataops/internal/catalog"
	"dataops/internal/pipelines"
	"dataops/internal/quality"
)

const maxSnapshotBytes = 8 << 20

var revisionName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)

// Snapshot is supplied by a trusted publisher. Dataset IDs declare the complete
// provenance of each item. The API admits only public and ops catalog datasets.
type Snapshot struct {
	Quality      []QualitySuite          `json:"quality"`
	Runs         []PipelineRun           `json:"runs"`
	Correlations []analytics.Correlation `json:"correlations"`
	Anomalies    []analytics.Anomaly     `json:"anomalies"`
	Forecasts    []analytics.Forecast    `json:"forecasts"`
}

type CheckResult struct {
	ID               string         `json:"id"`
	Status           quality.Status `json:"status"`
	MeasuredValue    *float64       `json:"measured_value,omitempty"`
	ObservationCount *int64         `json:"observation_count,omitempty"`
}

type QualitySuite struct {
	DatasetID  string         `json:"dataset_id"`
	Projection string         `json:"projection"`
	RunID      int64          `json:"run_id,omitempty"`
	ObservedAt *time.Time     `json:"observed_at"`
	Status     quality.Status `json:"status"` // Derived from the declared checks when served.
	Checks     []CheckResult  `json:"checks"`
}

type PipelineRun struct {
	ID               int64            `json:"id"`
	Pipeline         string           `json:"pipeline_name"`
	DatasetIDs       []string         `json:"dataset_ids"`
	ContractRevision string           `json:"contract_revision"`
	Attempt          int              `json:"attempt"`
	Status           pipelines.Status `json:"status"`
	WindowStart      time.Time        `json:"window_start"`
	WindowEnd        time.Time        `json:"window_end"`
	StartedAt        time.Time        `json:"started_at"`
	FinishedAt       *time.Time       `json:"finished_at"`
	DurationMS       *int64           `json:"duration_ms"`
	RowsProcessed    *int64           `json:"rows_processed"`
}

type servedRun struct {
	PipelineRun
	ErrorSummary string `json:"error_summary,omitempty"`
}

func projectRuns(runs []PipelineRun) []servedRun {
	output := make([]servedRun, 0, len(runs))
	for _, run := range runs {
		entry := servedRun{PipelineRun: run}
		switch run.Status {
		case pipelines.Failed:
			entry.ErrorSummary = "Pipeline task failed."
		case pipelines.Cancelled:
			entry.ErrorSummary = "Pipeline was cancelled or expired."
		}
		output = append(output, entry)
	}
	return output
}

// DecodeSnapshot reads a bounded JSON object and rejects unknown fields.
func DecodeSnapshot(reader io.Reader) (*Snapshot, error) {
	input := &io.LimitedReader{R: reader, N: maxSnapshotBytes + 1}
	decoder := json.NewDecoder(input)
	decoder.DisallowUnknownFields()
	var snapshot *Snapshot
	if err := decoder.Decode(&snapshot); err != nil || snapshot == nil {
		return nil, errors.New("invalid analytics and ledger snapshot")
	}
	if err := decoder.Decode(new(any)); err != io.EOF || input.N == 0 {
		return nil, errors.New("invalid or oversized analytics and ledger snapshot")
	}
	return snapshot, nil
}

// New validates the catalog and constructs an immutable serving view. A nil
// snapshot serves the catalog and unavailable quality without external I/O.
func New(contracts *catalog.Catalog, snapshot *Snapshot) (http.Handler, error) {
	if contracts == nil {
		return nil, errors.New("serving requires a catalog")
	}
	if err := contracts.Validate(); err != nil {
		return nil, err
	}
	datasets, allowed := projectCatalog(contracts)
	status := "available"
	if snapshot == nil {
		status, snapshot = "unavailable", &Snapshot{}
	}
	admitted := admitSnapshot(snapshot, allowed)
	return withPortal(handler{routes: map[string]func(page) any{
		"/api/v1/catalog":                list(datasets, "available"),
		"/api/v1/quality":                list(latestQuality(contracts, allowed, snapshot.Quality), status),
		"/api/v1/pipelines/runs":         list(projectRuns(admitted.Runs), status),
		"/api/v1/analytics/correlations": list(admitted.Correlations, status),
		"/api/v1/analytics/anomalies":    list(admitted.Anomalies, status),
		"/api/v1/analytics/forecasts":    list(admitted.Forecasts, status),
	}})
}

func admitSnapshot(snapshot *Snapshot, allowed map[string]bool) Snapshot {
	var output Snapshot
	for _, run := range snapshot.Runs {
		if len(run.DatasetIDs) == 0 || !logicalName.MatchString(run.Pipeline) ||
			!revisionName.MatchString(run.ContractRevision) || run.ID <= 0 || run.Attempt <= 0 ||
			run.WindowStart.IsZero() || !run.WindowEnd.After(run.WindowStart) || run.StartedAt.IsZero() ||
			!nonnegative(run.DurationMS) || !nonnegative(run.RowsProcessed) || !validRunStatus(run) {
			continue
		}
		if slices.ContainsFunc(run.DatasetIDs, func(id string) bool { return !allowed[id] }) {
			continue
		}
		run.DatasetIDs = slices.Clone(run.DatasetIDs)
		slices.Sort(run.DatasetIDs)
		run.DatasetIDs = slices.Compact(run.DatasetIDs)
		run.WindowStart, run.WindowEnd, run.StartedAt = run.WindowStart.UTC(), run.WindowEnd.UTC(), run.StartedAt.UTC()
		if run.FinishedAt != nil {
			run.FinishedAt = utc(run.FinishedAt)
		}
		run.DurationMS, run.RowsProcessed = cloneInt(run.DurationMS), cloneInt(run.RowsProcessed)
		output.Runs = append(output.Runs, run)
	}
	slices.SortStableFunc(output.Runs, func(a, b PipelineRun) int {
		if order := b.StartedAt.Compare(a.StartedAt); order != 0 {
			return order
		}
		return cmp.Compare(b.ID, a.ID)
	})

	featureAllowed := func(f analytics.Feature) bool {
		return allowed[f.DatasetID] && logicalName.MatchString(f.Name)
	}
	for _, item := range snapshot.Correlations {
		if !featureAllowed(item.Left) || !featureAllowed(item.Right) || item.Left.DatasetID == item.Right.DatasetID || item.SampleCount < 0 {
			continue
		}
		switch item.Status {
		case analytics.Available:
			if item.Coefficient == nil || !finite(*item.Coefficient) || math.Abs(*item.Coefficient) > 1 || item.SampleCount < 2 {
				continue
			}
			value := *item.Coefficient
			item.Coefficient = &value
		case analytics.InsufficientData:
			item.Coefficient = nil
		default:
			continue
		}
		output.Correlations = append(output.Correlations, item)
	}
	for _, item := range snapshot.Anomalies {
		if featureAllowed(item.Feature) && !item.ObservedAt.IsZero() &&
			(item.Method == analytics.ZScore || item.Method == analytics.MAD) &&
			(item.Severity == analytics.Warning || item.Severity == analytics.Critical) &&
			finite(item.BaselineValue) && finite(item.ObservedValue) && finite(item.Score) && item.Score >= 0 {
			item.ObservedAt = item.ObservedAt.UTC()
			output.Anomalies = append(output.Anomalies, item)
		}
	}
	for _, item := range snapshot.Forecasts {
		if featureAllowed(item.Feature) && item.ModelVersion == analytics.LinearTrend &&
			!item.IssuedAt.IsZero() && item.TargetAt.After(item.IssuedAt) &&
			finite(item.Estimate) && finite(item.LowerBound) && finite(item.UpperBound) &&
			item.LowerBound <= item.Estimate && item.Estimate <= item.UpperBound {
			item.IssuedAt, item.TargetAt = item.IssuedAt.UTC(), item.TargetAt.UTC()
			output.Forecasts = append(output.Forecasts, item)
		}
	}
	return output
}

func validRunStatus(run PipelineRun) bool {
	switch run.Status {
	case pipelines.Running:
		return run.FinishedAt == nil
	case pipelines.Succeeded, pipelines.Failed, pipelines.Cancelled:
		return run.FinishedAt != nil && !run.FinishedAt.Before(run.StartedAt)
	default:
		return false
	}
}

func finite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}

func nonnegative(value *int64) bool {
	return value == nil || *value >= 0
}

func cloneInt(value *int64) *int64 {
	if value == nil {
		return nil
	}
	copy := *value
	return &copy
}

func utc(value *time.Time) *time.Time {
	copy := value.UTC()
	return &copy
}
