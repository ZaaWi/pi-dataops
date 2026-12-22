import { useSignal } from '@preact/signals';
import { Badge, CollectionView, EmptyState, number, Table, timestamp } from '../components';
import type { QualityStatus, QualitySuite } from '../types';

const states: [QualityStatus, string][] = [
  ['healthy', 'Healthy'],
  ['stale', 'Stale'],
  ['degraded', 'Degraded'],
  ['unavailable', 'Unavailable'],
];

const diagnoses: Record<QualityStatus, string> = {
  healthy: 'Assertion passed.',
  stale: 'Evidence fell outside the expected time window.',
  degraded: 'Evidence violated the assertion.',
  unavailable: 'No usable assertion result was published.',
};

export function Quality() {
  const filter = useSignal('');

  return (
    <CollectionView<QualitySuite> path="quality" empty="No quality suites are published">
      {(suites, status) => {
        const counts = { healthy: 0, stale: 0, degraded: 0, unavailable: 0 };
        for (const suite of suites) counts[suite.status] += 1;
        const visible = suites.filter((suite) => !filter.value || suite.status === filter.value);
        return (
          <>
            {status === 'unavailable' && (
              <p class="notice"><Badge status="unavailable" /> No quality results snapshot is loaded.</p>
            )}
            <dl class="quality-kpis" aria-label="All quality suites by status">
              {states.map(([status, label]) => (
                <div key={status} class="kpi">
                  <dt><Badge status={status} /></dt>
                  <dd aria-label={`${counts[status]} ${label.toLowerCase()} suites`}>
                    {counts[status]}
                  </dd>
                </div>
              ))}
            </dl>
            <div class="section-heading quality-heading">
              <div><h2>Latest suite results</h2><span class="muted" role="status">{visible.length} of {suites.length} suites</span></div>
              <label>Suite status
                <select value={filter.value} onChange={(event) => { filter.value = event.currentTarget.value; }}>
                  <option value="">All statuses</option>
                  {states.map(([status, label]) => <option key={status} value={status}>{label}</option>)}
                </select>
              </label>
            </div>
            {visible.length ? (
              <div class="suite-list">
                {visible.map((suite) => (
                  <details class="suite" key={`${suite.dataset_id}/${suite.projection}`}>
                    <summary>
                      <span><strong>{suite.dataset_id}</strong><code>{suite.projection}</code></span>
                      <Badge status={suite.status} />
                      <span class="muted">{timestamp(suite.observed_at, 'No observation')}</span>
                    </summary>
                    <div class="suite-checks">
                      <Table label={`Assertions for ${suite.projection}`} items={suite.checks} rowKey={(check) => check.id}
                        columns={[
                          { label: 'Assertion', render: (check) => <code>{check.id}</code> },
                          { label: 'Status', render: (check) => <Badge status={check.status} /> },
                          { label: 'Measured value', render: (check) => number(check.measured_value) },
                          { label: 'Observations', render: (check) => number(check.observation_count) },
                          { label: 'Diagnostic', render: (check) => diagnoses[check.status] },
                        ]} />
                    </div>
                  </details>
                ))}
              </div>
            ) : <EmptyState title="No suites match this status" />}
          </>
        );
      }}
    </CollectionView>
  );
}
