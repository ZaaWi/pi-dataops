import { Badge, CollectionView, duration, number, Table, timestamp } from '../components';
import type { PipelineRun } from '../types';

export function Pipelines() {
  return (
    <CollectionView<PipelineRun> path="pipelines/runs" empty="No pipeline runs are published">
      {(runs) => (
        <>
          <div class="section-heading"><h2>Execution ledger</h2><span class="muted">{runs.length} runs</span></div>
          <Table label="Pipeline runs" items={runs} rowKey={(run) => run.id} columns={[
            { label: 'Job', render: (run) => <><strong>{run.pipeline_name}</strong><small>Run #{run.id} · Attempt {run.attempt}</small></> },
            { label: 'Status', render: (run) => <Badge status={run.status} /> },
            { label: 'Started', render: (run) => timestamp(run.started_at) },
            { label: 'Finished', render: (run) => timestamp(run.finished_at, run.status === 'running' ? 'In progress' : 'Unavailable') },
            { label: 'Duration', render: (run) => duration(run.duration_ms) },
            { label: 'Rows', render: (run) => number(run.rows_processed) },
            { label: 'Error summary', render: (run) => run.error_summary ?? (
              <span class="muted">{run.status === 'succeeded' || run.status === 'running' ? '—' : 'Unavailable'}</span>
            ) },
          ]} />
        </>
      )}
    </CollectionView>
  );
}
