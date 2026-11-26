# Monday lifecycle replication

Finance owns Monday data. Deleting a Monday item now has a durable, exact-ID path
to deleting its Supabase counterpart. This release includes code and a migration;
deploying Python alone does not enable the feature.

## BI analyst contract correction: 8 October 2026

For the BI analyst, [current eligibility](bi-analyst-implementation-plan.md#business-definition-correction-8-october-2026)
now means retained `reportable_projects`, including genuine archived history and
excluding only effective reviewed redundant placeholders. The later owner decision
supersedes the earlier API-active proposal. Monthly revenue must not require
`Won - Closed (Invoiced)`. Order Value must carry hidden `formula_mkncjq9`
(material plus customer additional charges) through the child and parent mirrors.

The runtime behaviour documented below has not changed with this clarification.
In particular, `current_projects` narrows `reportable_projects` to active records,
and existing coverage gates that operational population. Do not substitute those
views or gates for retained-history analyst eligibility. Parent refresh preserves the configured
mirror, which still needs verification against the required formula chain.
Keep operational state/membership freshness checks and explicit incomplete-coverage
failures. This policy does not change archive processing, infer financial zeros
from missing evidence, or rewrite historical snapshots.

## Verified archive handling: staged rollout

Monday API `state=archived` is a lifecycle state. Board labels such as **Archive**
or **Archived** are administrative/business data and never establish lifecycle
eligibility. All archive reads use the exact-ID, query-only comparison client.
No Monday mutations or new webhook subscriptions are needed for this rollout.

After the preparatory migration below, apply these complete files in order:

1. [Archive runtime SQL](../src/database/schema/monday_lifecycle_archive_runtime.sql):
   archive write protection, an archive-capable worker fence, and backend-only
   `current_projects`, `current_subitems`, and `current_hidden_items` views.
2. [Archive reporting SQL](../src/database/schema/monday_archive_reporting.sql):
   current forecast/smoothing views and new snapshot functions. This copies the
   **installed** forecasting formulas, replacing only their current population
   source. Unexpected dependencies/signatures abort the migration. Reapply this
   migration after future changes to the original forecasting formulas.

Neither file backfills lifecycle states, changes business rows, rewrites existing
snapshots, or switches existing reporting consumers. Do not run the historical
full schema instead of these migrations.

There are two switches, both **false by default**:

| Switch | Purpose |
|---|---|
| `MONDAY_ARCHIVE_ENABLED` | Verified archive processing, exact-ID sync gates and source-based current financial refreshes |
| `MONDAY_ARCHIVE_REPORTING_ENABLED` | Switch current analysis/forecasting consumers to verified-active populations |

Deployment sequence:

1. Leave both switches false while applying SQL and deploying the code.
2. Stop/drain old sync and lifecycle processes before enabling archive ingestion
   on **all** replacement writers. Keep `MONDAY_LIFECYCLE_ENABLED=true` for the
   existing lifecycle worker. Do not mix archive-enabled and legacy writers:
   database guards reject their attempts to update archived rows.
   All archive-enabled sync, analysis and reporting processes need the
   `SUPABASE_DB_URL` server-side secret, not just the lifecycle worker.
3. Run normal synchronisation/rehydration to establish fresh active-state,
   membership and financial coverage. Missing source responses are explicit
   errors/review cases, not active/archive/deletion defaults.
4. Stage the curated, non-excluded archive review CSV using the existing CLI:

   ```powershell
   python -m scripts.monday_lifecycle stage --state archived --review-csv <curated-review.csv> --run-dir <new-run-directory>
   ```

   Staging is read-only in **both** systems. Its plan retains exact IDs and
   before-rows, and includes a hypothetical financial preview for affected
   active parents. Use the remaining non-excluded review export, not the
   original historical list containing New project/FREE records or audit holds.
   Review its selected/deferred counts and financial issues before queueing.

5. Queue the reviewed run with `queue --run-dir ... --confirm-run-id ...`.
   Queueing requires the runtime migration and enabled archive code. Workers
   recheck API state and the reviewed before-rows; changed evidence returns to
   review. A queued archive can never become a deletion merely because the
   source changes state. Drain the scoped archive/refresh/verification jobs,
   then run another ordinary sync and fresh comparison.
6. Check coverage before switching reports:

   ```python
   from src.services import monday_lifecycle as life, monday_archive as archive
   with life.connect() as connection:
       with connection.transaction():
           connection.execute("SET TRANSACTION READ ONLY")
           print(archive.coverage(connection))
   ```

   All counts must be zero. They cover unverified projects, children, source
   links, current financial/membership evidence, and unresolved archive jobs.
   A failed current-value check cannot silently publish an incomplete total.
   Routine pending periodic state checks alone do not disable reporting.
7. Only then enable `MONDAY_ARCHIVE_REPORTING_ENABLED`. Current application
   readers also check coverage and fail explicitly if it becomes incomplete.
   External SQL/Power BI consumers must explicitly adopt the `current_*` views
   **after** the same coverage check. Those low-level views select verified
   populations; they are not a substitute for the readiness check.

### Guarded initial coverage pilot

Scheduled rehydration uses a three-day creation-date window, so it does not
establish coverage for the full historical population. The ordinary by-ID
rehydrator also warms hidden records by name prefix; **do not use it for an
exact approved pilot boundary**.

Deploy [the pilot runner](../scripts/monday_archive_pilot.py) and its
[pinned approval](../scripts/monday_archive_pilot_targets.json) first. This
approval contains ten parents, twelve children and twelve hidden sources from
the reviewed initial coverage inventory. It excludes New project/FREE records,
archived/missing records and unresolved audit holds. It is not approval to run
the remaining 15,143 initial-scope projects.

Keep `MONDAY_ARCHIVE_ENABLED=true`, `MONDAY_LIFECYCLE_ENABLED=true` and
`MONDAY_ARCHIVE_REPORTING_ENABLED=false` on all replacement writers. The CLI
requires `SUPABASE_DB_URL` with full visibility, normal foreign-key enforcement,
PostgreSQL 17+ and the already-installed archive migrations. No additional SQL
migration is required for this runner.

From the repository root (including the Render shell):

```bash
python -m scripts.monday_archive_pilot stage --run-dir archive_pilot_01
```

Staging is read-only in both systems. Review `review.csv` for **every** proposed
field change (`null` means NULL, not zero), and retain `plan.json` and
`manifest.json`. Even if no business values change, the apply establishes audited
active-state and financial coverage. Copy the UUID printed as `run_id` only
after approving the preview:

```bash
python -m scripts.monday_archive_pilot apply --run-dir archive_pilot_01 --confirm-run-id "UUID_FROM_STAGE"
```

Apply rechecks all ten projects before starting, then repeats the source reads
for each project. Each project has its own bounded transaction and a fresh
post-write verification. A failure stops the run; earlier verified projects
remain committed. Source/schema/lifecycle/SQL drift, missing or non-active items,
changed membership/links, outside stored owners, and changed placeholder/FREE
names stop the operation without guessed repairs. There is no prefix warm-up,
Monday mutation, deletion, archive, restoration or queued refresh fan-out.
SQL business rows and lifecycle metadata are locked only during short write
transactions; no network reads occur while locked.

`result.json` must report `complete: true`, ten `verified_projects`, and
`expected_projects: 10`. Supabase retains authoritative audit receipts keyed
`archive-pilot:<run-id>:<project-id>`. Receipts are never queued: only `review`
or `processed` states are committed, so even older workers cannot claim them.
A `review` receipt means operator completion is still required and blocks
archive-reporting readiness. Financial verification is set only after the fresh
post-write source projection agrees with checked SQL.

For an interruption, retain the **same** directory, code and UUID. Rerun
`apply` to resume unfinished projects without replaying verified writes.
If all business writes finished and only verification remains, use:

```bash
python -m scripts.monday_archive_pilot verify --run-dir archive_pilot_01 --confirm-run-id "UUID_FROM_STAGE"
```

`verify` can certify lifecycle metadata and close the operator receipt; it does
not rewrite business values. New applies expire after 24 hours; each write also
requires a matching source capture less than five minutes old. Verification
still requires unchanged source, SQL, lifecycle, schema, code and approval.
If these guards reject a partial run, stop for review rather than restaging
blindly or requeueing operator receipts to ordinary workers. A disconnected
commit has an uncertain outcome until the retained database receipt is checked.
Download/copy the private run directory before a Render restart or redeploy
unless it is on a persistent disk. Preview files are not automatically deployed.

The ten-project result is **not** full reporting readiness. Rerun the coverage
query above afterward and leave reporting disabled while other projects remain
unverified or held.

### Remaining approved IDs: automatic, resumable batches

After the pilot succeeds, deploy [the batch runner](../scripts/monday_archive_backfill.py)
and its [numeric-only approval input](../scripts/monday_archive_backfill_targets.json).
The input is checksum-pinned to the original reviewed inventory; it does not
include project names, financial values or credentials. No additional migration
is needed. The same archive/lifecycle/reporting flags and privileged
`SUPABASE_DB_URL` requirements above still apply.

This workflow approves the **remaining scope once**, rather than requesting
approval for each batch's individual field changes. Confirmation authorizes
fresh source-based financial and metadata corrections, including meaningful
NULL/zero differences, not just lifecycle flags. It preserves Won/Lost enquiry
values, counts each eligible child contribution even when source IDs repeat,
and never publishes changes to Monday.

Prepare using the completed pilot UUID. This verifies the actual successful
Supabase receipts and makes **no database changes**:

```bash
python -m scripts.monday_archive_backfill prepare --run-dir archive_backfill_01 --pilot-run-id "15b6d2ec-0b7d-429e-b65e-997b60a2f012"
```

For this approved inventory and pilot, the campaign UUID is
`a63dd908-b2ab-504d-8dae-9af0be5b99f2`. Preparation must report **15,143 remaining
projects, 37,396 subitems and 37,379 hidden sources**. The ten pilot projects,
all held cases and New project/FREE exclusions are not selected again.
The full initial inventory includes 44 remaining projects with no children;
these are checked explicitly, not silently omitted.

An optional read-only first-batch preview is available:

```bash
python -m scripts.monday_archive_backfill preview --run-dir archive_backfill_01 --batch-size 25 --max-batches 1
```

After confirming the prepared scope, start sequential automatic batches:

```bash
python -m scripts.monday_archive_backfill run --run-dir archive_backfill_01 --confirm-run-id "a63dd908-b2ab-504d-8dae-9af0be5b99f2" --batch-size 25
```

There is no per-batch prompt. `--batch-size` accepts 1-25 projects; captures are
also limited to 500 related rows, so a batch may be smaller. Shared-source
project groups cannot be split (an indivisible group can exceed the requested
project count, but never 500 rows). In this approval, all parent groups are
independent; repeated source IDs occur only within individual projects.
The largest approved project has 139 children and 279 related rows. Set-based
business updates and pipelined audited observations retain the existing
750 ms lock, four-second statement and ten-second transaction limits.

Each batch gets two matching source captures and checked SQL baselines before
writing. Each project/group commits separately, followed by fresh batch
verification. API calls never occur while write locks are held. By default the
process stops on errors. Add `--continue-on-error` for the
[invoice-date backfill](../scripts/backfill_invoice_dates.py) pattern: batch reads,
changed-only writes, isolated per-project errors and progress summaries. A scoped
review failure, data/constraint error or lock/statement timeout leaves that
project/group unresolved and allows other approved groups to proceed. A failed
bulk capture is retried as individual groups to isolate scoped problems.
Shared-source groups remain indivisible. Authentication, API transport/cooldown,
connection, schema and unexpected programming errors still stop the invocation;
they are not retried across thousands of projects. Missing/inactive items, changed
exclusions or links never authorize guessed states, deletion or restoration.

Results include `failed_projects`, `failed_project_ids` and a `failures` mapping
with each project's phase and reason. An invocation with failures returns exit
code **1**, `phase: incomplete_with_errors` and `complete: false`, even if other
projects succeeded. Rerunning retries unresolved projects, not completed writes.
The `preview` command is the read-only/dry-run equivalent and also checks existing
applied-but-unverified receipts against fresh evidence.

Keep the foreground shell/process alive; **do not run concurrent copies** or
deploy different code while the campaign is in progress. To deliberately
stop after a bounded number of batches, add `--max-batches 10`. That successful
pause returns `phase: paused` and `complete: false`; it is not completion.

Rerun the **same run command** to resume. Verified projects are skipped and
applied-but-unverified projects are verified without rewriting business values.
Supabase operator receipts, not local counters, determine progress. They are
never queued to ordinary workers and block readiness while unresolved. Fresh
errors after partial application require review; do not clear/requeue receipts.
Check progress without writes using:

```bash
python -m scripts.monday_archive_backfill status --run-dir archive_backfill_01
```

The final result must have `complete: true`, `verified_projects: 15143` and
`remaining_projects: 0`. Private source snapshots and proposed field changes
are retained under unique attempt directories. Preserve them on persistent
storage or download them before a Render redeploy. If the local directory is
lost, rerun `prepare` with the **same pilot UUID, approval and code**: it
reconstructs the same campaign identity and resumes from Supabase receipts.

### Recovering the 6 October rounding failure

The first stalled project had an API enquiry value of `659253.6899999999`.
Supabase correctly stored `659253.69`, but the old verifier compared before
rounding and kept proposing the same update. The refresh now normalizes to the
database column's precision **before** calculating differences. This does not
relax state, ownership, financial or checkpoint verification.

Read-only diagnosis found 190 verified projects and 25 applied-but-unverified
projects in the existing campaign. Stop any old backfill process, deploy the fix,
and keep the original evidence directory if it is available. No SQL migration is
needed. If Render replaced the local directory, recover into a new directory:

```bash
python -m scripts.monday_archive_backfill prepare --run-dir archive_backfill_02 --pilot-run-id "15b6d2ec-0b7d-429e-b65e-997b60a2f012"
```

Preparation can reconstruct the supported previous deployment's manifest only
when its **entire hash** matches the existing Supabase receipts. It validates
every receipt's scope and identity; unknown or mixed identities are rejected.
It does not replace receipts or create a new campaign.

Explicitly accept the updated code while retaining the original approved
manifest, scope, database target, pilot and receipt identities:

```bash
python -m scripts.monday_archive_backfill preview --run-dir archive_backfill_02 --batch-size 25 --max-batches 1 --accept-code-update --continue-on-error
python -m scripts.monday_archive_backfill run --run-dir archive_backfill_02 --confirm-run-id "a63dd908-b2ab-504d-8dae-9af0be5b99f2" --batch-size 25 --accept-code-update --continue-on-error
python -m scripts.monday_archive_backfill status --run-dir archive_backfill_02 --accept-code-update
```

If reusing the intact original directory, omit preparation and substitute its
name in these commands. Subsequent restarts use the same run command. Completed
projects are untouched; the 25 pending projects require fresh matching
verification, **not another financial write**. Applied and verified receipts
record the actual new runtime fingerprint. Any genuine subsequent source/SQL
drift remains unresolved and is reported rather than silently accepted.

Completion covers this approved scope only, not the 47 held reportable projects.
Recheck global coverage and keep reporting disabled until its readiness checks
pass and those remaining cases have their separate resolutions.

### Remaining approved IDs: bulk runner (replaces `run`, 21 October 2026)

The batch runner above stopped on 7 October with 4,756 projects verified, 250
part-way and about 10,100 not started. Its own log shows why it was slow and
fragile: it read each 25-project batch from Monday four times, 10 IDs per call
(20,330 calls for 4,511 projects, about 4.5 per project), and 245 of its 252
failures were 750 ms Supabase lock waits that were never retried. Monday
throttling itself appeared only 8 times. The remaining projects would have
needed about 46,700 calls, roughly two days of the account's daily allowance.

[The bulk runner](../scripts/monday_archive_bulk_backfill.py) resolves the same
approved projects differently:

- It reads each chunk of projects (default 100) twice, 100 IDs per call, and
  writes only projects whose two reads match. Numeric parent formula displays
  are compared at the mapped database column's declared precision, so Monday's
  floating-point output (e.g. `241502.0100000001` versus `241502.01`) does not
  cause endless retries. Raw evidence is retained; child/source formulas,
  membership, timestamps and other fields still match exactly. A 100-project
  production preview used 14 calls (0.14 per project), so all remaining projects
  need about 1,450.
- It paces itself from Monday's `RateLimit` headers, waits out throttling of
  any length up to 15 minutes, and stops cleanly at `DAILY_LIMIT_EXCEEDED` or
  at `--max-monday-calls` (default 2,000), leaving the account's allowance for
  production. Rerun to resume: it selects approved projects not yet verified.
- Each project is written in its own short locked transaction that retries lock
  waits for about 20 seconds. It uses the lifecycle worker's full-refresh
  projection, observations, read-back checks and value verification, so a
  verified project meets the same standard as one verified by the worker.
- Problems are isolated per project. Monday changes between the two reads, or
  database changes before the write, are reported as `retry` and picked up by
  the next run. Shared subitems or sources, placeholder names, recorded
  archives/deletions, projection issues and unreadable items are reported as
  `review`; nothing is guessed, restored or written to Monday.
- Current Monday membership is used, not the 6 October child mapping; children
  moved from another stored project still stop for review. When a project is
  verified, its unfinished campaign receipt (if its scope is exactly that
  project) is marked verified and audited, which clears it from coverage.

Unlike the batch runner, there is no separate post-write Monday read. As in the
worker's own refresh, two matching reads precede the write and the written rows
are read back and checked inside the same transaction.

Run from the repository root with production credentials and archive mode on:

```powershell
$env:MONDAY_ARCHIVE_ENABLED = 'true'
python -m scripts.monday_archive_bulk_backfill --dry-run --limit 200   # read-only preview
python -m scripts.monday_archive_bulk_backfill --limit 500             # first real batch
python -m scripts.monday_archive_bulk_backfill                         # the rest, in reruns
```

`--dry-run` makes the database session read-only. Progress is written after
every chunk to `outputs/archive_coverage/bulk_<mode>_<time>/result.json` and
`outcomes.csv`, including Monday calls per project and an estimate for the
rest. Exit code 0 means everything selected was verified, 1 that some projects
need `retry` or `review`, and 2 that the run stopped early (daily limit, call
budget or an ended database session). Do not run it alongside the old batch
runner; each refuses to start while the other holds its lock.

Operational guarantees:

- Archiving retains business rows, their financial values and historical parent
  links. An archived parent does not change any child's own API state.
- Each observation is audited with its previous metadata, exact source evidence,
  correlation key, and verification time (not a claimed archive date).
- Normal upserts use fresh, repeated exact-ID evidence. Archived rows are not
  upserted. Restored/reparented rows go through full rehydration; the old and new
  parent are checked, the old link is audited, and affected parents are refreshed.
- Known items are periodically rechecked by exact ID, so pagination absence is
  never used to infer lifecycle. These checks are a safety net for missed Monday
  notifications. Each item is checked about every `MONDAY_LIFECYCLE_RECHECK_DAYS`
  days (default 7, spread ±25% so a backlog does not recur at once); `0` pauses
  all periodic checks without stopping lifecycle events. Daily per-item checks,
  each a queued job with 2-8 Monday reads and a full refresh for every project,
  cost about 60,000 Monday API calls a day.
- When idle, the worker checks up to 200 due **active** items at a time, reading
  their lifecycle state (no column values) 100 IDs per call, twice. Items fall due
  continuously, so it waits until 200 are due or the oldest due item has waited an
  hour; checking whatever was due on each five-second idle pass read one or two
  items per call and cost about 24,000 calls a day (November 2026). About 92,000
  items need roughly 400 calls a day. An unchanged subitem or hidden item, with
  its stored row present and a subitem still under its stored parent, gets a fresh
  observation. An unchanged project with verified values keeps its observation
  and value verification, which a lifecycle read cannot re-establish; the check is
  recorded as `recheck_monday_state` in the audit log. Anything else, such as a
  changed state, parent or subitem list, a missing row, a project without
  verified values, or an item missing from Monday, is queued as the existing
  per-item check and takes its full path: refresh, restoration, archive or review.
  Items that change between the two reads are leased for an hour and checked again.
- Archived items and tombstones keep per-item checks, ten per idle pass.
  A per-item check that finds a known active subitem or hidden item still active
  records only the new observation. A check already superseded by a later active
  observation completes without writing. Moved, missing, blocked or archived
  items keep the full path.
- Writers read Monday seconds before writing under the lock, and checks of single
  children can commit in between. A full project refresh or sync batch therefore
  keeps a newer stored observation of a subitem or hidden item that records the
  same state and parent, instead of failing for review. A newer observation that
  disagrees, or any newer project observation, still stops the write.
- Archive-enabled parent totals do **not** use sums of retained SQL children.
  New Enquiry Value uses current API-active children for Open parents; Won/Lost
  enquiry values are retained. The implemented order refresh reads the actual
  typed Monday **parent mirror**; this does not establish that the mirror carries
  the required material-plus-charges formula. Reconcile its live wiring against
  the corrected analyst contract rather than silently substituting a SQL total. Invoice value
  uses current child invoice mirrors; all blank remains NULL and explicit zero
  remains zero. No separate current-order measure is silently substituted.
  Inactive mirror dependencies withhold the affected current fields for
  source-link review; they do not turn historical amounts into zero.
- Historical `reportable_projects`, training/cohort readers and saved snapshots
  retain their populations. Current forecasts use separate live views rather
  than stale legacy materializations. The new snapshot functions accept today
  only and refuse to replace a snapshot that already exists; activate future
  snapshot scheduling after the previous day's run has completed.
- Comparison runs recognise an archive only when the exact current API state
  agrees with retained, audited lifecycle metadata. Missing/deleted/unverified
  records and unrelated source-link/audit concerns remain review cases.

Keep reporting disabled if coverage is incomplete; do not classify missing
records as active to make the counts pass. After archive observations exist,
rollback means pausing writers, not restarting old code against the guards.
Keep the guards and retained history in place.

## Archive support: preparatory database migration

Apply [monday_lifecycle_archive_state.sql](../src/database/schema/monday_lifecycle_archive_state.sql)
in the Supabase SQL Editor as the database owner, after the existing
`monday_lifecycle.sql` migration. Run the entire file, including `BEGIN` and
`COMMIT`. PostgreSQL 17+ and the existing lifecycle tables with RLS enabled are
required. Do not run the full historical `schema.sql`.

This is schema preparation, not activation of archive handling. It adds four
nullable columns to `monday_item_lifecycle`:

| Column | Meaning |
|---|---|
| `monday_state` | Verified API `active`, `archived` or `deleted`; NULL means unverified |
| `state_verified_at` | When the state was checked, not when the archive occurred |
| `state_event_key` | Durable lifecycle event/audit correlation key for the observation |
| `state_evidence` | Nonempty JSON object containing the observation evidence |

An observation must supply all four fields together. Business labels such as
Archive/Archived, an absent API result, and `blocked=false` do not establish an
API state. The old deletion marker is deliberately independent: this migration
neither derives states from it nor changes its meaning. Event keys have no
cascading foreign key, so audit correlation can survive queue retention.

There are no business-data updates, state backfills, new grants, archive jobs,
new worker protocols, reporting filters or financial recalculations in this
migration. Existing deletion guards, scope guards, queue constraints and audit
history are unchanged. The partial index prepares future exact-ID archive
rechecks using the existing `recheck_after` scheduling column.

The migration can be rerun. Unexpected preexisting column definitions or
invalid observations stop it and roll back its changes. Lock waits are bounded
to five seconds and statements to thirty seconds; a timeout means retry the
whole file in a quieter window, not remove its safeguards.
If the editor leaves a transaction open or aborted after an error, run
`ROLLBACK;` before retrying. Do not continue with individual statements.

After applying, these read-only checks should return four nullable columns
without defaults, one validated constraint, and one valid index:

```sql
SELECT column_name, data_type, is_nullable, column_default
FROM information_schema.columns
WHERE table_schema = 'public'
  AND table_name = 'monday_item_lifecycle'
  AND column_name IN
      ('monday_state', 'state_verified_at', 'state_event_key', 'state_evidence')
ORDER BY column_name;

SELECT conname, convalidated
FROM pg_constraint
WHERE conrelid = 'public.monday_item_lifecycle'::regclass
  AND conname = 'monday_item_lifecycle_state_observation_check';

SELECT c.relname, i.indisvalid
FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
WHERE c.oid = to_regclass('public.monday_item_lifecycle_archived_rechecks');
```

Do not manually populate the new fields or equate NULL with active. The runtime
release described above validates fresh exact-ID API evidence, updates lifecycle
metadata and transition audits atomically, handles archive/reactivation, and
applies lifecycle-aware current membership across sync and rollups.
Historical values and reports must remain available. Deploy all relevant
workers before enabling that behaviour; applying this migration alone does not
resolve any manual-review archive cases.

## Deployment order

1. Apply `src/database/schema/monday_lifecycle.sql` in Supabase SQL Editor as the
   database owner. It creates the durable inbox, audit history, lifecycle markers,
   indexes and write guards. It does **not** delete existing business records or
   change generated columns. Existing immediate foreign keys must provide project
   CASCADE and hidden-source SET NULL behavior. PostgreSQL 17+ is required.
2. Configure Render's environment with `SUPABASE_DB_URL` (a privileged PostgreSQL
   connection, supplied as a secret) and `MONDAY_LIFECYCLE_ENABLED=true`. Retain the
   existing Monday API, Supabase service key and webhook authentication settings.
   Run migrations before rolling out the enabled code. The worker requires the
   PostgreSQL URL in addition to the Supabase REST URL/service key.
3. Deploy this code. The worker starts with either `src.webhooks.webhook_server:app`
   or `src.api.app:app`. Multiple processes can run workers: leases and transaction
   checks prevent an expired worker from committing. Follow-up jobs survive restarts.
4. Set the local `MONDAY_WEBHOOK_URL` to the deployed endpoint, then register the
   subscriptions below. Subscriptions recorded by this setup command are reused. Errors now
   produce a nonzero exit instead of a success-looking partial setup.

```powershell
& .\report.venv\Scripts\python.exe -m scripts.setup_webhooks `
    --boards 1825117125 --events item_deleted subitem_deleted item_restored
if ($LASTEXITCODE -ne 0) { throw 'Project webhook registration failed.' }

& .\report.venv\Scripts\python.exe -m scripts.setup_webhooks `
    --boards 1825138260 --events item_deleted item_restored
if ($LASTEXITCODE -ne 0) { throw 'Hidden-source webhook registration failed.' }
```

Monday registers subitem events on the **parent** board. A subitem delivery must
identify its actual subitem board; conflicting IDs or unexpected boards fail
closed. See [Monday webhook documentation](https://developer.monday.com/api-reference/reference/webhooks).

Keep `outputs/monday_webhooks/registry.json` (or pass `--registry-file`). The
documented webhook read fields omit the destination URL, so the setup command
records which subscription IDs it created for your URL and checks that those IDs
still exist before reusing them. On the first run without this registry it creates
its own subscriptions, even if another same-event subscription exists. It never
deletes an existing subscription. Concurrent/redundant deliveries remain safe.

The receiver supports `delete_pulse`, `delete_item`, `item_deleted`,
`delete_subitem`, `subitem_deleted` and restoration aliases. It acknowledges a
deletion/restoration only after storing the event. Failed storage returns HTTP 503.
The ordinary create/change webhook path remains separate. Before enablement,
lifecycle requests return 503 rather than use the former blind-delete path.

Provider retries are finite: a deletion never delivered during a prolonged outage
has no durable inbox entry. Use targeted historical comparison/staging for such
missed deletions; the daily marker check covers already known deletions/restores.

## Processing and safeguards

- The default path requires fresh, successfully returned `state=deleted` evidence
  on the expected board. An explicit single-subitem activity-log recovery is also
  available below. Missing results alone, API errors, moved items, and API archives
  never authorize deletion. The business Status label `Archived` is not a deletion signal.
- Delete transactions contain marker changes, before-row audit history, actual
  deletion, durable refresh jobs and a durable post-deletion source verification.
  They use 750 ms lock, 4 second statement and 10 second transaction timeouts.
  Table write locks last only for the bounded SQL transaction; no HTTP runs there.
- Archive-enabled sync gates and current-value refreshes retry a lock timeout for
  about 20 seconds. Each retry reruns the whole transaction and its checks after a
  full rollback, so nothing is held or written between tries. A synchronous parent
  refresh that still fails returns its claimed job to `retry` rather than leaving
  it `processing` until the lease expires. Because a transaction timeout ends the
  whole session, the lifecycle worker and parent refresh release failed claims on
  a fresh connection when the original one has been closed. The sync's PostgREST
  upserts run with 8-second lock and statement timeouts, so they retry those two
  errors a few times; a timed-out request has already been rolled back.
- While a writer holds the three-table lock, every other gated writer waits, and
  each database round trip from the service costs tens of milliseconds. The sync
  gate and full project refresh therefore read their stored rows and lifecycle
  states once and send their observations, markers, audits, queued jobs and
  business writes as pipelined batches. Their locked transactions cost a fixed
  number of round trips, whatever the batch or project size; with per-row round
  trips, full refreshes of projects with 10 or more subitems timed out.
- A deleted project cascades to stored subitems only after **every affected child**
  is independently confirmed deleted in Monday. Moved or unreadable children stop
  the operation for review. Independently existing hidden sources are retained.
- A deleted subitem leaves its parent, siblings and hidden source intact. A deleted
  hidden source leaves its owners intact with null links; every exact stored owner
  is queued for a fresh project comparison. Surviving rows are checked in-transaction.
- Triggers on all three core tables prevent stale inserts/upserts from recreating
  a deleted row or referencing a deleted parent/source. Other valid rows in an
  import batch continue. No importer can clear a deletion marker implicitly.
- Current active Monday evidence allows restoration. Markers are cleared in the
  same transaction that writes freshly rehydrated rows, using production metadata
  extraction with all name/prefix fallback caches disabled. Generated fields,
  including `status_category`, are left to the database's defined expressions.
- Refresh reads one current parent, its exact children and mirror/source IDs.
  Order total follows the parent's actual mirror; invoice total follows its current
  Monday children. It does not sum stale Supabase children or discard amounts based
  on business status. Blank source links clear the relation and hidden-only amounts.
- Rehydration captures current source evidence twice before writing and compares
  SQL before-state under lock. Representable differences are checked after writing.
  A durable follow-up compares again; continuing drift is reported for review.
  Unsupported mirror aggregation and multi-source scalar links remain explicit
  issues, rather than guessed values. Refresh `review` does not undo a successfully
  committed deletion: inspect the deletion and refresh job results separately.
- Each operation is capped at 500 related rows and the Monday transport has a
  request/time budget. Worker errors retry with backoff, then remain in `review`
  after 12 attempts. An interrupted claim can be reclaimed after its 20-minute
  lease. The worker checks the lease token before writing.
- When idle, the worker schedules at most ten indexed tombstones for rechecking;
  each marker is checked about every `MONDAY_LIFECYCLE_RECHECK_DAYS` days
  (default 7; `0` pauses periodic checks). This recovers missed restoration
  events, including subitem restorations, without scanning business tables/boards.

Monday and PostgreSQL cannot share one transaction. A Finance edit during the
small interval after a source check is handled by verification and subsequent
events. The feature protects deleted IDs across all writers; it does not replace
every existing sync field mapping or promise that an unrelated writer cannot
subsequently change an ordinary value. Repeated differences appear in job review.

### Project dates and gestation in archive mode

Archive mode does not build money values from stored children, and the parent's
"First/Last Date Designed" and "First Date Invoiced" mirrors are always blank
through the Monday API. The archive sync gate therefore drops these project
fields from the ordinary upsert: `first_date_designed`, `last_date_designed`,
`first_date_invoiced`, `last_date_invoiced`, `date_order_received` and
`gestation_period`. A separate step ([project_rollups.py](../src/services/project_rollups.py))
then writes them from the stored subitems, before the verified money refresh:

- first/last design date, first/last invoice date and the earliest order date come
  from the project's subitems. Children recorded as archived or deleted are
  ignored; children without a verified state count.
- A field only changes when a live child supplies a value, so a stored value is
  never replaced by a missing one. Projects without stored subitems, and projects
  recorded as archived or deleted, are left unchanged.
- `gestation_period` follows the resulting dates: 0 when designed but not yet
  invoiced, otherwise the days from first design to first invoice. When the first
  invoice is dated before the first design, gestation cannot be measured and is
  left blank; the sync logs a warning naming the project so its dates can be
  checked in Monday. Projects without a design date keep their stored value.

Correcting the dates in Monday is enough: the next sync of the project recomputes
its dates and gestation. Replace a wrong date rather than clearing it, because
a project field is only changed when a live subitem supplies a value. The
read-only preview (`python -m scripts.backfill_project_derived_dates`) ends with
every project whose first invoice is dated before its first design; with
`--project-id` it checks only those projects. The same list in SQL:

```sql
SELECT monday_id, item_name, first_date_designed, first_date_invoiced, gestation_period
FROM public.projects
WHERE first_date_invoiced < first_date_designed
ORDER BY monday_id;
```

To restore values written before this step existed, run the backfill from the
repository root. It uses the same SQL, makes no Monday API calls, previews by
default and asks for confirmation before writing:

```powershell
python -m scripts.backfill_project_derived_dates --report derived-dates-preview.csv
python -m scripts.backfill_project_derived_dates --apply
```

It writes in short batches and retries lock timeouts, so it can run while the
workers are active. Re-running it is safe; a second run reports no changes.

## Historical recovery: project 18824

The known candidate is deleted subitem `3242789524`, not active same-name subitem
`3242816565`. Stage only the candidate below. Stage is read-only for both systems.

```powershell
$runDir = 'outputs/monday_lifecycle/18824_' + (Get-Date -Format 'yyyyMMdd_HHmmss')
& .\report.venv\Scripts\python.exe -m scripts.monday_lifecycle stage `
    --board 1825117144 --item-id 3242789524 --run-dir $runDir
if ($LASTEXITCODE -ne 0) { throw 'Lifecycle staging failed.' }
Get-Content -LiteralPath (Join-Path $runDir 'manifest.json')
Import-Csv -LiteralPath (Join-Path $runDir 'review.csv') | Format-Table
```

After reviewing the staged ID and dependencies, enqueue it for the worker. This
command writes an event, and the enabled worker will apply the confirmed deletion.
The worker rechecks current Monday evidence, including any dependent children;
the stage file alone never authorizes an unchecked delete.

```powershell
$manifest = Get-Content -LiteralPath (Join-Path $runDir 'manifest.json') -Raw | ConvertFrom-Json
if ($manifest.selected -lt 1) { throw 'No confirmed deletions were staged.' }
& .\report.venv\Scripts\python.exe -m scripts.monday_lifecycle queue `
    --run-dir $runDir --confirm-run-id $manifest.run_id
if ($LASTEXITCODE -ne 0) { throw 'Lifecycle queueing failed.' }

& .\report.venv\Scripts\python.exe -m scripts.monday_lifecycle status --run-id $manifest.run_id
```

`status --run-id` also includes follow-ups whose keys descend from the recovery
event. Inspect `processed`, `review` and `retry` separately; an empty queue view
or a successful enqueue is not evidence that deletion verification has completed.

To stage only confirmed-deletion candidates from the saved review report:

```powershell
$runDir = 'outputs/monday_lifecycle/review_deleted_' + (Get-Date -Format 'yyyyMMdd_HHmmss')
& .\report.venv\Scripts\python.exe -m scripts.monday_lifecycle stage `
    --review-csv outputs/order_value_backfill/manual_review_96_20261005/review_issues_176.csv `
    --run-dir $runDir
```

Only reasons containing `state=deleted` are selected; archives and unavailable
items remain excluded from deletion. Each selected ID receives a fresh Monday
check. Review `plan.json` for deferred IDs, then use the same queue/status steps.

## Activity-log recovery: missing subitem in project 18747

Use this explicit exception only for one stored subitem whose exact deletion
event can still be read from Monday. It does not apply to projects, hidden sources,
bulk CSV selections, or items currently returned by Monday. The ordinary staging
and webhook paths never infer deletion from absence or automatically enable it.

For subitem `3201675663` (`18747_26.01 - A-FB`), the known deletion event is
`c544b619-f673-463c-87df-fec7efc46d2d`, recorded on 2 September 2026 at 14:28:01 UTC.
The parent is `3199168336`. Active sibling `3200638626` is a separate record.
Run from the repository root, with the existing Monday and PostgreSQL credentials:

```powershell
$activityRunDir = 'outputs/monday_lifecycle/18747_activity_' + (Get-Date -Format 'yyyyMMdd_HHmmss')
& .\report.venv\Scripts\python.exe -m scripts.monday_lifecycle stage `
    --board 1825117144 --item-id 3201675663 --parent-id 3199168336 `
    --activity-log-id c544b619-f673-463c-87df-fec7efc46d2d `
    --activity-log-from '2026-09-01T00:00:00Z' --run-dir $activityRunDir
if ($LASTEXITCODE -ne 0) { throw 'Activity recovery staging failed.' }
Get-Content -LiteralPath (Join-Path $activityRunDir 'manifest.json')
Import-Csv -LiteralPath (Join-Path $activityRunDir 'review.csv') | Format-Table
```

Stage is read-only for both remote systems. A successful selection creates:

- `review.csv`: exact subitem and parent IDs, evidence basis, deletion event ID
  and UTC timestamp, and the number of stored rows to delete.
- `plan.json`: the complete stored row, the deletion event, fresh activity history,
  and the parent membership checks made before and after reading that history.
- `manifest.json`: target database identity, code/artifact fingerprints, run ID,
  and selected/deferred counts. `selected=1, deferred=0` means eligible for review,
  not that anything has been queued or deleted.

The reader exhausts item-filtered activity pages on both the subitem and parent
boards from the supplied start through the current check. It requires accessible,
active boards, an active parent on the expected board, and absence of the selected
ID from both direct reads and the parent's complete current child list. The exact
deletion must identify the selected item, subitem board, parent and parent board.
Later or simultaneous activity for the subitem stops recovery, including
unknown event types. One narrowly checked exception is a later parent Subitems
update whose typed membership removes the deleted ID, adds no IDs, and refers
to that ID only in its previous membership. Its full event remains in the audit.
This observation reflects the deletion; it cannot authorize a restore or move.
Later parent lifecycle or unfamiliar actions also stop recovery;
ordinary parent field/name edits and subscriptions are allowed. API/permission
errors, missing events, malformed data, inconsistent/duplicate pagination, changed
membership and the ten-page-per-board limit all fail closed.

Activity logs are queried using the documented [board activity log API](https://developer.monday.com/api-reference/reference/activity-logs).
They cover available history on these two boards, not a global account-wide audit.
There is no atomic transaction shared by Monday and PostgreSQL. Incomplete history
or an inaccessible source requires manual investigation, not a forced deletion.

After reviewing the single-row plan, deploy the updated worker code **before**
queueing it. No additional database migration is needed when the existing lifecycle
migration is installed. Queueing is a database write and an enabled worker may
process it immediately:

```powershell
$activityManifest = Get-Content -Raw -LiteralPath (Join-Path $activityRunDir 'manifest.json') | ConvertFrom-Json
if ($activityManifest.selected -ne 1 -or $activityManifest.deferred -ne 0) {
    throw 'Review the deferred reason in plan.json; no deletion is ready.'
}
& .\report.venv\Scripts\python.exe -m scripts.monday_lifecycle queue `
    --run-dir $activityRunDir --confirm-run-id $activityManifest.run_id
if ($LASTEXITCODE -ne 0) { throw 'Activity recovery queueing failed.' }
& .\report.venv\Scripts\python.exe -m scripts.monday_lifecycle status --run-id $activityManifest.run_id
```

The worker re-reads the same event and later history, rechecks current membership,
and rejects a stored row that changed since review. It never fabricates a current
Monday `state=deleted` response. The transaction records the original row and
fresh activity evidence, deletes only that subitem, installs the normal stale-write
guard, and queues parent refresh and source verification. All writes roll back
together on failure. Parent, sibling and hidden-source records are retained.

Immediate and daily verification jobs retain the reviewed activity reference and
re-read it when the item remains missing. A returned active item uses the normal
restoration path. If the historical event expires or becomes inaccessible, the
check remains in `review` with the deletion marker intact. A failed parent refresh
also remains visible separately; do not treat a processed deletion as proof that
every follow-up succeeded. Restage after changing the code, stored row or reviewed
event; do not edit artifacts or manually insert a replacement job to bypass checks.

## Operations and verification

For the explicit 31-subitem selection reviewed on 5 October 2026, use the
[batch cleanup workflow](monday-review-cleanup-31.md). It stages the existing
single-subitem proof independently for each reviewed ID and performs a targeted
parent enquiry-value refresh using the confirmed current-subitem SUM rule.

```sql
SELECT event_key, kind, item_id, status, attempts, last_error, result
FROM public.monday_lifecycle_events
WHERE item_id IN ('3242789524', '3240803517')
ORDER BY received_at DESC;

SELECT monday_id, parent_monday_id, item_name
FROM public.subitems
WHERE monday_id IN ('3242789524', '3242816565');
-- After verified recovery: only 3242816565 remains from these two IDs.

SELECT table_name, monday_id, blocked, last_event_key
FROM public.monday_item_lifecycle
WHERE monday_id = '3242789524';
-- blocked remains true unless fresh Monday evidence confirms restoration.
```

Inspect a failed/review event, correct its cause in Monday or the integration,
then use `python -m scripts.monday_lifecycle requeue --event-key <exact-key>`.
This accepts only retry/review jobs and preserves their audit history. To request
an immediate fresh lifecycle check for a restored item, use `reconcile --board
<board-id> --item-id <item-id>`; this can enqueue/apply a confirmed deletion or
restoration and is not a read-only command.

A separate Render worker process may use `python -m scripts.monday_lifecycle worker
--loop`. For a controlled local pass use `worker --max-jobs 10`; it processes real
queued work and must not be used as a dry-run. Monitor `status` / inbox SQL for
retries and review items. Preserve lifecycle markers/audit history when cleaning
ordinary webhook logs; they deliberately have no cascading FK to business rows.

## Local validation

Unit tests prohibit HTTP. Database tests create random disposable databases only
on an explicitly supplied loopback PostgreSQL server:

```powershell
$env:ORDER_SCOPE_TEST_DSN = 'host=127.0.0.1 port=55439 dbname=postgres user=postgres'
& .\report.venv\Scripts\python.exe -m pytest tests/test_monday_lifecycle.py tests/test_monday_lifecycle_activity.py tests/test_monday_lifecycle_postgres.py tests/test_monday_lifecycle_activity_postgres.py -q
```

The preparatory archive migration has focused idempotency, data-preservation,
constraint, RLS and existing-worker compatibility coverage:

```powershell
& .\report.venv\Scripts\python.exe -m pytest tests\test_monday_archive_schema_postgres.py -q
```

## Worker monitoring

The application worker and standalone `worker --loop` publish instance heartbeats.
Apply the worker-operations migration before deploying this version and configure
the independent watchdog as described in [Worker monitoring](worker-monitoring.md).
Lifecycle claims, evidence checks and deletion safeguards remain in effect.
