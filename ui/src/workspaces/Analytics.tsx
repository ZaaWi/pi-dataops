import { Badge, CollectionView, duration, number, Table, timestamp } from '../components';
import type { Anomaly, Correlation, Feature, Forecast } from '../types';

export const tabs = {
  correlations: 'Correlations',
  anomalies: 'Anomalies',
  forecasts: 'Forecasts',
} as const;

export type AnalyticsTab = keyof typeof tabs;

function feature({ dataset_id, name }: Feature) {
  return <><strong>{name}</strong><small>{dataset_id}</small></>;
}

function Correlations() {
  return (
    <CollectionView<Correlation> path="analytics/correlations" empty="No correlations are published">
      {(items) => (
        <Table label="Correlations" items={items} columns={[
          { label: 'Left feature', render: (item) => feature(item.left) },
          { label: 'Right feature', render: (item) => feature(item.right) },
          { label: 'Status', render: (item) => <Badge status={item.status} /> },
          { label: 'Pearson r', render: (item) => item.status === 'insufficient_data' ? <span class="muted">—</span> : number(item.coefficient) },
          { label: 'Lag (buckets)', render: (item) => number(item.lag_buckets) },
          { label: 'Overlap count', render: (item) => number(item.sample_count) },
        ]} />
      )}
    </CollectionView>
  );
}

function Anomalies() {
  return (
    <CollectionView<Anomaly> path="analytics/anomalies" empty="No anomalies are published">
      {(items) => (
        <Table label="Anomalies" items={items} columns={[
          { label: 'Feature', render: (item) => feature(item.feature) },
          { label: 'Severity', render: (item) => <Badge status={item.severity} /> },
          { label: 'Observed at', render: (item) => timestamp(item.observed_at) },
          { label: 'Baseline', render: (item) => number(item.baseline_value) },
          { label: 'Observed', render: (item) => number(item.observed_value) },
          { label: 'Score', render: (item) => <>{number(item.score)}<small>{item.method === 'mad' ? 'MAD' : 'Z-score'}</small></> },
        ]} />
      )}
    </CollectionView>
  );
}

function Forecasts() {
  return (
    <CollectionView<Forecast> path="analytics/forecasts" empty="No forecasts are published">
      {(items) => (
        <Table label="Forecasts" items={items} columns={[
          { label: 'Feature', render: (item) => feature(item.feature) },
          { label: 'Target time', render: (item) => timestamp(item.target_at) },
          { label: 'Horizon', render: (item) => duration(Date.parse(item.target_at) - Date.parse(item.issued_at)) },
          { label: 'Projected value', render: (item) => number(item.estimate) },
          { label: 'Lower bound', render: (item) => number(item.lower_bound) },
          { label: 'Upper bound', render: (item) => number(item.upper_bound) },
        ]} />
      )}
    </CollectionView>
  );
}

export function Analytics({ tab }: { tab: AnalyticsTab }) {
  return (
    <>
      <nav class="tabs" aria-label="Analytics views">
        {Object.entries(tabs).map(([key, label]) => (
          <a key={key} href={`#/analytics/${key}`} aria-current={tab === key ? 'page' : undefined}>{label}</a>
        ))}
      </nav>
      <div class="section-heading">
        <h2>{tabs[tab]}</h2>
        {tab === 'correlations' && <span class="muted">Positive lag means the right series follows the left.</span>}
      </div>
      {tab === 'correlations' && <Correlations />}
      {tab === 'anomalies' && <Anomalies />}
      {tab === 'forecasts' && <Forecasts />}
    </>
  );
}
