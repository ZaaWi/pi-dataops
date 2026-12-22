import { signal } from '@preact/signals';
import { render } from 'preact';
import { Analytics, type AnalyticsTab, tabs } from './workspaces/Analytics';
import { Catalog } from './workspaces/Catalog';
import { Pipelines } from './workspaces/Pipelines';
import { Quality } from './workspaces/Quality';
import './tokens.css';
import './styles.css';

const workspaces = {
  catalog: { title: 'Catalog & Lineage', description: 'Browse approved datasets, source contracts, and upstream dependencies.' },
  quality: { title: 'Quality Suites', description: 'Review the latest assertion results and the evidence behind each suite status.' },
  pipelines: { title: 'Pipeline Runs', description: 'Review execution history, processing volume, and pipeline failures.' },
  analytics: { title: 'Analytics & Insights', description: 'Explore relationships, unusual observations, and projected values.' },
} as const;

type Workspace = keyof typeof workspaces;
type Theme = 'system' | 'alabaster' | 'graphite';

function readRoute(): { workspace: Workspace; tab: AnalyticsTab } {
  const [workspace, tab] = location.hash.slice(2).split('/');
  return {
    workspace: location.hash.startsWith('#/') && Object.hasOwn(workspaces, workspace) ? workspace as Workspace : 'catalog',
    tab: Object.hasOwn(tabs, tab) ? tab as AnalyticsTab : 'correlations',
  };
}

function readTheme(): Theme {
  try {
    const saved = localStorage.getItem('dataops.theme');
    if (saved === 'alabaster' || saved === 'graphite') return saved;
  } catch {
    // Storage can be disabled by the browser.
  }
  return 'system';
}

const route = signal(readRoute());
const theme = signal(readTheme());
window.addEventListener('hashchange', () => { route.value = readRoute(); });
if (!location.hash) history.replaceState(null, '', '#/catalog');

function setTheme(value: Theme) {
  theme.value = value;
  document.documentElement.dataset.theme = value;
  try {
    localStorage.setItem('dataops.theme', value);
  } catch {
    // The selection still applies for this visit.
  }
}

document.documentElement.dataset.theme = theme.value;

function App() {
  const { workspace, tab } = route.value;
  const { title, description } = workspaces[workspace];

  return (
    <div class="shell">
      <aside class="sidebar">
        <a class="brand" href="#/catalog"><span class="brand-mark" aria-hidden="true"><i /><i /><i /></span>DataOps</a>
        <nav class="workspace-nav" aria-label="Workspaces">
          <span class="nav-heading">Workspaces</span>
          {Object.entries(workspaces).map(([key, { title }]) => (
            <a key={key} href={`#/${key}`} aria-current={workspace === key ? 'page' : undefined}>{title}</a>
          ))}
        </nav>
      </aside>
      <div class="body">
        <header class="topbar">
          <span>DataOps Portal</span>
          <label class="theme-control">Theme
            <select value={theme.value} onChange={(event) => setTheme(event.currentTarget.value as Theme)}>
              <option value="system">System</option>
              <option value="alabaster">Alabaster (Light)</option>
              <option value="graphite">Graphite (Dark)</option>
            </select>
          </label>
        </header>
        <main>
          <header class="page-heading">
            <h1>{title}</h1>
            <p>{description}</p>
          </header>
          {workspace === 'catalog' && <Catalog />}
          {workspace === 'quality' && <Quality />}
          {workspace === 'pipelines' && <Pipelines />}
          {workspace === 'analytics' && <Analytics tab={tab} />}
        </main>
      </div>
    </div>
  );
}

render(<App />, document.getElementById('app')!);
