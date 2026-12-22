import { useSignal } from '@preact/signals';
import { useEffect, useRef } from 'preact/hooks';
import { Badge, CollectionView, duration, EmptyState, Table } from '../components';
import type { Dataset } from '../types';

const sources: Record<string, string> = {
  http: 'HTTP',
  postgres_view: 'PostgreSQL view',
  prometheus: 'Prometheus',
};

function DatasetDrawer({ dataset, close, open }: {
  dataset: Dataset;
  close: () => void;
  open: (id: string) => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);

  useEffect(() => {
    const element = dialog.current!;
    element.showModal();
    return () => element.close();
  }, []);

  return (
    <dialog class="drawer" ref={dialog} aria-labelledby="dataset-title"
      onCancel={(event) => { event.preventDefault(); close(); }}
      onClick={(event) => { if (event.target === event.currentTarget) close(); }}>
      <div class="drawer-content">
        <header class="drawer-header">
          <div>
            <Badge status={dataset.classification} />
            <h2 id="dataset-title">{dataset.id}</h2>
          </div>
          <button class="button" type="button" onClick={close}>Close</button>
        </header>
        <dl class="metadata">
          <div><dt>Owner</dt><dd>{dataset.owner ?? 'Unavailable'}</dd></div>
          <div><dt>Source</dt><dd>{sources[dataset.source_type] ?? 'Unavailable'}</dd></div>
          <div><dt>Freshness SLA</dt><dd>{duration(dataset.freshness_sla_seconds * 1000)}</dd></div>
        </dl>
        <section>
          <h3>Upstream lineage</h3>
          {dataset.upstream_lineage.length ? (
            <ul class="lineage">
              {dataset.upstream_lineage.map(({ upstream, classification }) => (
                <li key={upstream}>
                  {upstream.startsWith('dataset:') ? (
                    <button class="text-button" onClick={() => open(upstream.slice('dataset:'.length))}>
                      {upstream.slice('dataset:'.length)}
                    </button>
                  ) : <code>{upstream}</code>}
                  <Badge status={classification} />
                </li>
              ))}
            </ul>
          ) : <p class="muted">No upstream assets are available.</p>}
        </section>
        <section>
          <h3>Columns by projection</h3>
          {dataset.projections.map((projection) => (
            <div class="projection" key={projection.name}>
              <h4>{projection.name}</h4>
              <p class="muted">Timestamp column <code>{projection.timestamp_column}</code></p>
              <Table label={`Columns for ${projection.name}`} items={projection.fields} rowKey={(field) => field.name}
                columns={[
                  { label: 'Column', render: (field) => <code>{field.name}</code> },
                  { label: 'Type', render: (field) => field.type },
                  { label: 'Nullable', render: (field) => field.nullable ? 'Yes' : 'No' },
                ]} />
            </div>
          ))}
        </section>
      </div>
    </dialog>
  );
}

export function Catalog() {
  const search = useSignal('');
  const tier = useSignal('');
  const source = useSignal('');
  const selected = useSignal('');

  return (
    <CollectionView<Dataset> path="catalog" empty="No datasets are published">
      {(items) => {
        const query = search.value.trim().toLowerCase();
        const filtered = items.filter((item) =>
          (!tier.value || item.classification === tier.value) &&
          (!source.value || item.source_type === source.value) &&
          (!query || [item.id, item.owner, ...item.projections.map(({ name }) => name)]
            .some((value) => value?.toLowerCase().includes(query))),
        );
        const current = items.find(({ id }) => id === selected.value);

        return (
          <>
            <div class="toolbar">
              <label class="search">Search datasets
                <input type="search" placeholder="Dataset, owner, or projection" value={search.value}
                  onInput={(event) => { search.value = event.currentTarget.value; }} />
              </label>
              <label>Classification
                <select value={tier.value} onChange={(event) => { tier.value = event.currentTarget.value; }}>
                  <option value="">All tiers</option>
                  <option value="ops">Ops</option>
                  <option value="public">Public</option>
                </select>
              </label>
              <label>Source type
                <select value={source.value} onChange={(event) => { source.value = event.currentTarget.value; }}>
                  <option value="">All sources</option>
                  {Object.entries(sources).map(([key, label]) => <option key={key} value={key}>{label}</option>)}
                </select>
              </label>
            </div>
            <div class="section-heading">
              <h2>Datasets</h2>
              <span class="muted" role="status">{filtered.length} of {items.length} datasets</span>
            </div>
            {filtered.length ? (
              <Table label="Datasets" items={filtered} rowKey={(item) => item.id} columns={[
                { label: 'Dataset', render: (item) => (
                  <button class="text-button" onClick={() => { selected.value = item.id; }}>{item.id}</button>
                ) },
                { label: 'Classification', render: (item) => <Badge status={item.classification} /> },
                { label: 'Freshness SLA', render: (item) => duration(item.freshness_sla_seconds * 1000) },
                { label: 'Source type', render: (item) => sources[item.source_type] ?? 'Unavailable' },
                { label: 'Owner', render: (item) => item.owner ?? <span class="muted">Unavailable</span> },
              ]} />
            ) : <EmptyState title="No datasets match the filters" />}
            {current && <DatasetDrawer dataset={current} close={() => { selected.value = ''; }}
              open={(id) => { selected.value = id; }} />}
          </>
        );
      }}
    </CollectionView>
  );
}
