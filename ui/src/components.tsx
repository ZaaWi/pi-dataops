import type { ComponentChildren } from 'preact';
import { useCollection } from './api';
import type { Collection } from './types';

const statuses = {
  healthy: ['Healthy', 'good'],
  stale: ['Stale', 'warn'],
  degraded: ['Degraded', 'bad'],
  unavailable: ['Unavailable', 'neutral'],
  insufficient_data: ['Insufficient data', 'violet'],
  available: ['Available', 'good'],
  succeeded: ['Succeeded', 'good'],
  running: ['Running', 'blue'],
  failed: ['Failed', 'bad'],
  cancelled: ['Cancelled', 'neutral'],
  warning: ['Warning', 'warn'],
  critical: ['Critical', 'bad'],
  ops: ['Ops', 'blue'],
  public: ['Public', 'good'],
} as const;

export type Status = keyof typeof statuses;

export function Badge({ status }: { status: Status }) {
  const [label, tone] = statuses[status];
  return <span class={`badge badge--${tone}`}><span aria-hidden="true" />{label}</span>;
}

export function EmptyState({ title, children }: { title: string; children?: ComponentChildren }) {
  return (
    <div class="empty-state" role="status">
      <strong>{title}</strong>
      {children && <div>{children}</div>}
    </div>
  );
}

export function CollectionView<T>({ path, empty, children }: {
  path: string;
  empty: string;
  children: (items: T[], status: Collection<T>['status']) => ComponentChildren;
}) {
  const { result, retry } = useCollection<T>(path);
  if (result.state === 'loading') return <EmptyState title="Loading records…" />;
  if (result.state === 'error') {
    return (
      <EmptyState title="Could not load records">
        <button class="button" onClick={retry}>Try again</button>
      </EmptyState>
    );
  }
  const { status, items } = result.data;
  if (items.length === 0) {
    return status === 'unavailable'
      ? <EmptyState title="No results snapshot"><Badge status="unavailable" /></EmptyState>
      : <EmptyState title={empty} />;
  }
  return <>{children(items, status)}</>;
}

interface Column<T> {
  label: string;
  render: (item: T) => ComponentChildren;
}

export function Table<T>({ label, items, columns, rowKey }: {
  label: string;
  items: T[];
  columns: Column<T>[];
  rowKey?: (item: T) => string | number;
}) {
  return (
    <table class="data-table" role="table" aria-label={label}>
      <thead role="rowgroup">
        <tr role="row">{columns.map(({ label }) => <th key={label} role="columnheader" scope="col">{label}</th>)}</tr>
      </thead>
      <tbody role="rowgroup">
        {items.map((item, index) => (
          <tr role="row" key={rowKey ? rowKey(item) : index}>
            {columns.map(({ label, render }) => (
              <td role="cell" key={label}>
                <span class="mobile-label" aria-hidden="true">{label}</span>
                <div>{render(item)}</div>
              </td>
            ))}
          </tr>
        ))}
      </tbody>
    </table>
  );
}

const numeric = new Intl.NumberFormat('en', { maximumSignificantDigits: 8 });
const utcDate = new Intl.DateTimeFormat('en-GB', {
  dateStyle: 'medium',
  timeStyle: 'medium',
  timeZone: 'UTC',
});

export function number(value: number | null | undefined, suffix = '') {
  return value == null || !Number.isFinite(value)
    ? <span class="muted">Unavailable</span>
    : `${numeric.format(value)}${suffix}`;
}

export function timestamp(value: string | null | undefined, missing = 'Unavailable') {
  if (!value || !Number.isFinite(Date.parse(value))) return <span class="muted">{missing}</span>;
  return <time dateTime={value}>{utcDate.format(new Date(value))} UTC</time>;
}

export function duration(ms: number | null | undefined) {
  if (ms == null || !Number.isFinite(ms)) return number(ms);
  if (ms < 1000) return number(ms, ' ms');
  const seconds = ms / 1000;
  if (seconds < 60) return number(seconds, ' s');
  const minutes = Math.floor(seconds / 60);
  const hours = Math.floor(minutes / 60);
  const days = Math.floor(hours / 24);
  return [
    days && `${days} d`,
    hours % 24 && `${hours % 24} h`,
    minutes % 60 && `${minutes % 60} m`,
    seconds % 60 && `${numeric.format(seconds % 60)} s`,
  ].filter(Boolean).join(' ');
}
