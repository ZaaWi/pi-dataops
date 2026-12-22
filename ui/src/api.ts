import { useSignal } from '@preact/signals';
import { useEffect } from 'preact/hooks';
import type { Collection } from './types';

type Result<T> =
  | { state: 'loading' }
  | { state: 'error' }
  | { state: 'ready'; data: Collection<T> };

async function loadCollection<T>(path: string, signal: AbortSignal): Promise<Collection<T>> {
  const items: T[] = [];
  let offset = 0;
  for (;;) {
    const response = await fetch(`/api/v1/${path}?offset=${offset}`, { signal });
    if (!response.ok) throw new Error('Collection request failed');
    const page: Collection<T> = await response.json();
    items.push(...page.items);
    if (page.next_offset === undefined) return { status: page.status, items };
    if (!Number.isSafeInteger(page.next_offset) || page.next_offset <= offset) {
      throw new Error('Invalid collection offset');
    }
    offset = page.next_offset;
  }
}

export function useCollection<T>(path: string) {
  const result = useSignal<Result<T>>({ state: 'loading' });
  const attempt = useSignal(0);
  const version = attempt.value;

  useEffect(() => {
    const controller = new AbortController();
    result.value = { state: 'loading' };
    loadCollection<T>(path, controller.signal).then(
      (data) => {
        if (!controller.signal.aborted) result.value = { state: 'ready', data };
      },
      () => {
        if (!controller.signal.aborted) result.value = { state: 'error' };
      },
    );
    return () => controller.abort();
  }, [path, version]);

  return { result: result.value, retry: () => { attempt.value += 1; } };
}
