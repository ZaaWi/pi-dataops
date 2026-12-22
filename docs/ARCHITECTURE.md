# Architecture

## DataOps planes

| Plane | Responsibility |
| --- | --- |
| Catalog and Lineage | Versioned YAML defines each dataset's owner, serving projection, class, artifact retention, and source lineage. Use `dataset:<id>` for internal edges and a stable external asset ID for source edges. Each projected source has a quality suite. The validator rejects cycles, dangling internal edges, conflicting classifications, and lineage that crosses into a less restrictive tier. |
| Quality Engine | A scheduled runner will evaluate assertions against bounded source windows. It will persist status, sample count, and numeric evidence when available, linked to the check and execution ledger. |
| Pipelines and Execution Ledger | A pipeline run records its UTC window, contract revision, attempt, status, and timestamps. A partial unique index limits each revision and window to one running attempt. A runner should commit results and successful completion together and serve artifacts from successful attempts. Expired artifacts are removed by a separate retention job in foreign-key order. |
| Cross-Domain Analytics and Intelligence | Join approved series on explicit UTC windows. Persist compact features, correlations, anomaly scores, and forecast bounds with run lineage. Preserve gaps throughout evaluation. Observed associations remain separate from causal claims. |
| Governed Serving API and MCP | Serve contract-approved projections and derived artifacts through fixed read operations with bounded time ranges, caller authorization, and quality status. Use separate principals and allowlists for each audience. PostgreSQL and Prometheus stay behind the serving process. |

The current executable implements catalog validation. The SQL creates projections, metadata, and artifact storage. The remaining planes describe the runtime interfaces to be implemented. Sources own ingestion and retention. PostgreSQL projections are ordinary views. DataOps stores descriptors and bounded derived artifacts without landing source rows, prompts, raw telemetry, or source responses.

## Privacy tiers

| Tier | Audience and treatment |
| --- | --- |
| `private` | Restricted source access. Health, bedroom telemetry, identity, media records, credentials, and AI content. |
| `household` | Authenticated household audience with a dedicated serving path. |
| `ops` | Authorized operators with access to approved operational fields and aggregates. |
| `public` | Explicitly approved public release. |

Only `ops` and `public` datasets can opt into ops marts. Serving classification applies to the projected fields. A raw table can carry fields from multiple tiers, so external lineage identifies the specific approved column set or series. Private source exclusions are versioned in the contracts and checked across the catalog. SQL implements the independent allowlist with explicit columns, fixed status vocabularies, and a fixed Cudy metric list.

Cassetto exposes run timing, status, duration, and successful transfer totals. Audit activity is hourly aggregate counts. AI run metadata excludes task identity and content. LiteLLM spend aggregates omit tags, team and user IDs, gateway identifiers, API keys, and model dimensions. The four families can describe overlapping requests, so select one family for totals. Gateway rows expose request counts from `LiteLLM_DailyGatewayRequests` and have null spend.

## Time and quality

`timestamp` represents an instant. `timestamp_utc` represents a timestamp without time zone whose wall time is defined as UTC. WAN epoch seconds are projected as `timestamp_utc`. Normalize this value to an instant before comparing it with other domains. Radio buckets and run times use timestamp with time zone. LiteLLM text days are parsed as ISO dates at UTC midnight, and naive update timestamps are interpreted in UTC.

A quality suite declares the same four states for each projection.

| Status | Evidence |
| --- | --- |
| `healthy` | A valid observation window passed the assertion. |
| `stale` | A valid watermark exceeded its freshness SLA or its rollup lag ceiling. |
| `degraded` | Observed rows violate a required field, timestamp order, uniqueness, or other data invariant. |
| `unavailable` | A source is unreachable, reading failed, or the window contains insufficient evidence to evaluate the check. |

Freshness lag uses evaluation time minus the newest event or bucket-start time and compares it with the dataset SLA. Rollup lag uses the end of the latest closed bucket and the check's grace period. The runner must exclude still-open buckets for that calculation and mark timestamps ahead of the evaluation clock as a data violation. Monotonicity compares timestamps in the specified source sequence and permits ties. An unresolved ordering tie makes the affected check unavailable. Duplicate checks group by the declared key. The Cassetto and backup projections omit source run identifiers, so their suites omit a uniqueness assertion. The AI sequence check can surface clock regressions or database transaction ordering effects.

Empty windows and missing measurements remain absent. A measured zero is valid where the source proves it, such as a scrape success ratio of zero when selected targets were scraped and every scrape failed. Freshness on event-driven audit, Cassetto, and AI data measures the last real activity. A stale result there can reflect an idle source. Prometheus configuration should pin an approved infrastructure target selection and expose only the aggregate ratio and observation time. Empty selections yield unavailable. The CLI resolves the logical reference syntactically and reads no endpoint configuration.

## PostgreSQL boundary

Use PostgreSQL 15 or newer and `psql` for the source template. The source tables and views live in the `public` schema of five databases on the same PostgreSQL cluster. The first component of each PostgreSQL contract source names the database. Confirm table and column types, source indexes, and role ownership against disposable database fixtures before rollout. The LiteLLM projection uses ISO text dates and naive `updated_at` columns from its daily tables.

Use `001_dataops_role.sql` as the entry point. It provisions the cluster-wide role, then includes `002_ops_views.sql`. Each database commits its views and grants after its privilege checks pass. A failure stops provisioning and rolls back the current database transaction. Earlier database commits remain in place. The provisioning administrator must have role and grant administration privileges plus permission to manage the views. Confirm any source row-level security requirements and the effective identity of the view owner. Use an approved non-runtime owner with the required source reads. The reader must own no database or source objects.

The role starts as `NOLOGIN` with cleared password state. For password authentication, use the explicit `dataops_password_login` psql option in an interactive terminal. The password goes through psql's password prompt. For external authentication, grant the group role to a dedicated workload identity and validate that identity separately. A default read-only transaction setting is supplementary to the explicit access grants.

PostgreSQL combines direct and `PUBLIC` privileges. The bootstrap checks for effective schema creation, relation, column, sequence, and non-system routine privileges in each source database. It allows effective execution of `home_keep`’s `public.assign_member_apps()` and `ai_control`’s `public.ai_check_local()` to preserve existing application grants. If the check fails, review existing ACLs with the source owner. Provisioning leaves other applications' `PUBLIC` ACLs alone. Keep future grants and view definitions under change review. Database connection and authentication policy must restrict the workload identity to the five source databases.

Apply the three numbered metadata migrations in order with a separate identity in a DataOps-owned database. The source reader has no DataOps write path. Review artifact classification and retention before connecting a writer or exposing derived results to any audience.
