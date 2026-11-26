"""Verified API lifecycle observations; never infer state from business labels."""
from __future__ import annotations

from datetime import datetime, timezone
import logging
import os
from uuid import uuid4

import psycopg
from psycopg.types.json import Jsonb

from . import monday_lifecycle as life
from . import project_rollups

LOG = logging.getLogger(__name__)
POLICY = 'verified_archive_v1'
FINANCIAL_FIELDS = {'total_order_value', 'total_amount_invoiced', 'new_enquiry_value'}


def enabled() -> bool:
    return os.getenv('MONDAY_ARCHIVE_ENABLED', 'false').lower() in {'true', '1', 'yes'}


def current_relation(name: str) -> str:
    reporting = os.getenv('MONDAY_ARCHIVE_REPORTING_ENABLED', 'false').lower() in {'true', '1', 'yes'}
    if not reporting:
        return name
    if not enabled():
        raise RuntimeError('Archive reporting requires MONDAY_ARCHIVE_ENABLED')
    with life.connect() as connection:
        with connection.transaction():
            connection.execute('SET TRANSACTION READ ONLY')
            missing = coverage(connection)
            if any(missing.values()):
                raise life.ReviewRequired(f'Archive reporting coverage is incomplete: {missing}')
    return {
        'reportable_projects': 'current_projects',
        'vw_pipeline_forecast_project_v1': 'current_pipeline_forecast_project',
        'vw_pipeline_smoothing_score_v1': 'current_pipeline_smoothing_score',
        'mv_pipeline_forecast_monthly_12m_v1': 'current_pipeline_forecast_monthly',
        'mv_pipeline_smoothed_revenue_monthly_12m_v1': 'current_pipeline_smoothed_monthly',
        'create_pipeline_forecast_snapshot': 'create_current_pipeline_forecast_snapshot',
        'create_pipeline_smoothing_forecast_snapshot': 'create_current_pipeline_smoothing_forecast_snapshot',
    }[name]


def coverage(connection):
    """Unknown identities or unverifiable current links must not disappear from totals."""
    return connection.execute('''
        SELECT
        (SELECT count(*) FROM public.reportable_projects p
         LEFT JOIN public.monday_item_lifecycle l ON l.table_name='projects' AND l.monday_id=p.monday_id
         WHERE l.monday_state IS NULL AND NOT COALESCE(l.blocked,false)) AS unverified_projects,
        (SELECT count(*) FROM public.subitems s JOIN public.reportable_projects p ON p.monday_id=s.parent_monday_id
         JOIN public.monday_item_lifecycle pl ON pl.table_name='projects' AND pl.monday_id=p.monday_id
         LEFT JOIN public.monday_item_lifecycle l ON l.table_name='subitems' AND l.monday_id=s.monday_id
         WHERE pl.monday_state='active' AND NOT pl.blocked AND NOT COALESCE(l.blocked,false)
           AND (l.monday_state IS NULL OR (l.monday_state='active'
                AND l.state_evidence->>'parent_monday_id' IS DISTINCT FROM s.parent_monday_id))) AS unverified_subitems,
        (SELECT count(DISTINCT s.hidden_item_id) FROM public.current_subitems s
         LEFT JOIN public.monday_item_lifecycle l ON l.table_name='hidden_items' AND l.monday_id=s.hidden_item_id
         WHERE s.hidden_item_id IS NOT NULL AND l.monday_state IS NULL
           AND NOT COALESCE(l.blocked,false)) AS unverified_sources,
        (SELECT count(*) FROM public.current_projects p
         JOIN public.monday_item_lifecycle l ON l.table_name='projects' AND l.monday_id=p.monday_id
         WHERE l.state_evidence->>'transaction_values_verified' IS DISTINCT FROM 'true'
            OR jsonb_typeof(l.state_evidence->'item'->'subitems') IS DISTINCT FROM 'array'
            OR EXISTS (
                SELECT FROM jsonb_array_elements(CASE
                    WHEN jsonb_typeof(l.state_evidence->'item'->'subitems')='array'
                    THEN l.state_evidence->'item'->'subitems' ELSE '[]'::jsonb END) member
                WHERE COALESCE(member->>'state','active')='active' AND NOT EXISTS (
                    SELECT FROM public.current_subitems s WHERE s.monday_id=member->>'id'
                      AND s.parent_monday_id=p.monday_id))) AS unverified_current_values,
        (SELECT count(*) FROM public.monday_lifecycle_events e
         WHERE e.payload->>'archive_policy'=%s AND (e.status IN ('retry','review')
           OR (e.status IN ('pending','processing')
               AND e.payload->>'cause' IS DISTINCT FROM 'periodic_lifecycle_check'))
           AND ((e.board_id=%s AND EXISTS (SELECT FROM public.reportable_projects p WHERE p.monday_id=e.item_id))
             OR (e.board_id=%s AND EXISTS (SELECT FROM public.subitems s JOIN public.reportable_projects p
                 ON p.monday_id=s.parent_monday_id WHERE s.monday_id=e.item_id))
             OR (e.board_id=%s AND EXISTS (SELECT FROM public.subitems s JOIN public.reportable_projects p
                 ON p.monday_id=s.parent_monday_id WHERE s.hidden_item_id=e.item_id)))) AS unresolved_archive_jobs
    ''', (POLICY, life.PARENT_BOARD_ID, life.SUBITEM_BOARD_ID, life.HIDDEN_ITEMS_BOARD_ID)).fetchone()


def require_runtime(connection):
    row = connection.execute("SELECT to_regprocedure('public.guard_monday_archived_item()') IS NOT NULL AS ready").fetchone()
    if not row['ready']:
        raise RuntimeError('Apply monday_lifecycle_archive_runtime.sql before enabling archive handling')


def state_row(connection, table, item):
    return connection.execute('SELECT * FROM public.monday_item_lifecycle WHERE table_name=%s AND monday_id=%s',
                              (table, item)).fetchone()


def state_rows(connection, keys):
    """state_row() for many (table, monday_id) keys in one indexed read."""
    keys = sorted(set(keys))
    if not keys:
        return {}
    return {(r['table_name'], r['monday_id']): r for r in connection.execute(
        'SELECT l.* FROM unnest(%s::text[],%s::text[]) AS k(table_name,monday_id) '
        'JOIN public.monday_item_lifecycle l USING (table_name,monday_id)',
        ([t for t, _ in keys], [i for _, i in keys])).fetchall()}


def read_states(connection, boundary):
    return {table: {r['row']['monday_id']: r['row'] for r in connection.execute(
        'SELECT to_jsonb(l) AS row FROM public.monday_item_lifecycle l '
        'WHERE table_name=%s AND monday_id=ANY(%s)', (table, list(ids))).fetchall()}
        for table, ids in boundary.items() if table in life.BOARDS.values()}


def verify_parent_values(connection, job, pid):
    connection.execute('UPDATE public.monday_item_lifecycle '
        "SET state_evidence=state_evidence || '{\"transaction_values_verified\":true}'::jsonb "
        "WHERE table_name='projects' AND monday_id=%s AND monday_state='active'", (pid,))
    life.audit(connection, job, 'verify_current_parent_values', 'projects', pid, None,
               {'basis': 'fresh_monday_projection_and_checked_sql_after_values',
                'fields': sorted(FINANCIAL_FIELDS)})


OBSERVATION_SQL_TEMPLATE = '''
    INSERT INTO public.monday_item_lifecycle
        (table_name,monday_id,monday_state,state_verified_at,state_event_key,state_evidence,recheck_after)
    VALUES (%s,%s,%s,%s,%s,%s,{next_recheck})
    ON CONFLICT(table_name,monday_id) DO UPDATE SET
        monday_state=EXCLUDED.monday_state,state_verified_at=EXCLUDED.state_verified_at,
        state_event_key=EXCLUDED.state_event_key,state_evidence=EXCLUDED.state_evidence,
        changed_at=CASE WHEN monday_item_lifecycle.monday_state IS DISTINCT FROM EXCLUDED.monday_state
            THEN now() ELSE monday_item_lifecycle.changed_at END,
        recheck_after=EXCLUDED.recheck_after
'''


def observation_sql():
    """Record an observation; the item's next periodic check follows the configured interval."""
    return OBSERVATION_SQL_TEMPLATE.format(next_recheck=life.next_recheck_sql())


def observation_values(table, item, source, previous, verified_at, *, restore=False):
    state = source.get('state')
    if state not in {'active', 'archived', 'deleted'}:
        raise life.ReviewRequired(f'Unknown API lifecycle state for {item}')
    if previous and previous['state_verified_at'] and previous['state_verified_at'] > verified_at:
        raise life.ReviewRequired('A newer lifecycle observation already exists')
    if state == 'active' and previous and (
            previous['blocked'] or previous['monday_state'] in {'archived', 'deleted'}) and not restore:
        raise life.ReviewRequired(f'{item} requires full verified restoration, not an ordinary upsert')
    parent = (source.get('parent_item') or {}).get('id')
    if table == 'subitems' and state == 'active' and not parent:
        raise life.ReviewRequired(f'Active subitem {item} has no verified parent')
    proof = {'basis': 'exact_id_monday_api', 'parent_monday_id': parent, 'item': source}
    before = {k: str(v) if isinstance(v, datetime) else v for k, v in previous.items()} if previous else None
    return state, proof, before


def superseded(table, previous, observed, verified_at):
    """A later stored observation already records this child's same state and parent.

    Writers read Monday seconds before they write under the lock, and periodic checks of
    single children commit in between; that must not fail a whole project refresh or sync
    batch. Project observations carry value verification, so they are never skipped.
    """
    return bool(table != 'projects' and previous and previous['state_verified_at']
                and previous['state_verified_at'] > verified_at and not previous['blocked']
                and previous['monday_state'] == observed.get('state')
                and (previous['state_evidence'] or {}).get('parent_monday_id')
                == (observed.get('parent_item') or {}).get('id'))


def observe(connection, job, table, item, evidence, verified_at, *, restore=False):
    """Called inside the writer transaction, after a second matching API capture."""
    source = life.require_item(evidence, item, table)
    state, proof, before = observation_values(
        table, item, source, state_row(connection, table, item), verified_at, restore=restore)
    connection.execute(observation_sql(), (table, item, state, verified_at, job['event_key'], Jsonb(proof)))
    life.audit(connection, job, 'observe_monday_state', table, item, before,
               {**proof, 'verified_at': verified_at.isoformat(), 'state': state})


def observe_source(connection, job, source, verified_at, *, restore=False):
    """observe() every active source item with one state read and pipelined writes.

    Runs under the three-table write lock; per-item round trips made larger
    projects exceed the locked transaction's ten-second limit.
    """
    active = [(table, item, evidence) for table in life.BOARDS.values()
              for item, evidence in sorted(source.get(table, {}).items()) if evidence.get('state') == 'active']
    if not active:
        return
    previous = state_rows(connection, [(table, item) for table, item, _ in active])
    values, audits = [], []
    for table, item, evidence in active:
        observed = life.require_item({item: evidence}, item, table)
        if superseded(table, previous.get((table, item)), observed, verified_at):
            continue
        state, proof, before = observation_values(
            table, item, observed, previous.get((table, item)), verified_at, restore=restore)
        values.append((table, item, state, verified_at, job['event_key'], Jsonb(proof)))
        audits.append(('observe_monday_state', table, item, before,
                       {**proof, 'verified_at': verified_at.isoformat(), 'state': state}))
    if values:
        with connection.cursor() as cursor:
            cursor.executemany(observation_sql(), values)
    life.audit_many(connection, job, audits)


def observe_active_source_batch(connection, job, source, verified_at):
    """Same observation rules, pipelined for a locked, bounded operator scope."""
    ids = [item for table in life.BOARDS.values() for item in source[table]]
    if not ids or len(ids) > life.MAX_ROWS:
        raise life.ReviewRequired('Active observation batch must contain 1-500 rows')
    connection.execute('LOCK TABLE public.monday_item_lifecycle IN SHARE ROW EXCLUSIVE MODE')
    previous = {(r['table_name'], r['monday_id']): r for r in connection.execute(
        'SELECT * FROM public.monday_item_lifecycle WHERE monday_id=ANY(%s)', (ids,)).fetchall()}
    values, audits = [], []
    for table in life.BOARDS.values():
        for item in sorted(source[table]):
            evidence = life.require_item(source[table], item, table, 'active')
            state, proof, before = observation_values(
                table, item, evidence, previous.get((table, item)), verified_at)
            values.append((table, item, state, verified_at, job['event_key'], Jsonb(proof)))
            audits.append(('observe_monday_state', table, item, before,
                           {**proof, 'verified_at': verified_at.isoformat(), 'state': state}))
    with connection.cursor() as cursor:
        cursor.executemany(observation_sql(), values)
    life.audit_many(connection, job, audits)


REFRESH_PAYLOAD = {'archive_policy': POLICY, 'refresh_mode': 'archive_current_values'}


def enqueue_refresh(connection, parent, key):
    return life.enqueue(connection, 'refresh', life.PARENT_BOARD_ID, parent, key=key, payload=REFRESH_PAYLOAD)


def archive_item(connection, monday, job, evidence):
    table, item = life.BOARDS[job['board_id']], job['item_id']
    before = life.deletion_snapshot(connection, table, item)
    if len(before[table]) != 1:
        raise life.ReviewRequired('Soft archive requires the retained business row; do not invent history')
    if job['payload'].get('reviewed_before') is not None and job['payload']['reviewed_before'] != before:
        raise life.ReviewRequired('Archive rows changed since the reviewed preview; stage again')
    observed = life.require_item(evidence, item, table, 'archived')
    verified_at = datetime.now(timezone.utc)
    if life.read_items(monday, [item]).get(item) != observed:
        raise life.ReviewRequired('Monday changed during archive verification')
    parents = {r.get('parent_monday_id') for r in before['subitems']} - {None, ''}

    def write():
        with life.write_transaction(connection, job):
            if life.deletion_snapshot(connection, table, item) != before:
                raise life.ReviewRequired('Stored archive scope changed; retry')
            observe(connection, job, table, item, {item: observed}, verified_at)
            life.audit(connection, job, 'retain_archived_record', table, item, before[table][0], observed)
            if table != 'projects' and not job['payload'].get('verification_only'):
                for parent in sorted(parents):
                    enqueue_refresh(connection, parent, f"{job['event_key']}:refresh:{parent}")
            if not job['payload'].get('verification_only'):
                life.enqueue(connection, 'reconcile', job['board_id'], item,
                             key=f"{job['event_key']}:verify_archive", payload={'verification_only': True})
            life.finish(connection, job, 'processed',
                {'archived': item, 'table': table, 'retained': True, 'business_rows_changed': 0,
                 'refresh_projects': sorted(parents) if table != 'projects' else []})

    life.retry_lock_conflicts(connection, write)


def recheck_active(connection, monday, job, observed, before, previous):
    """Record a periodic check that finds a known active subitem or hidden item still active.

    These checks used to refresh the whole parent project, and every owner of a hidden
    item, holding the three-table lock for most of each day. Projects keep the full
    refresh: their observation carries the value verification that reporting coverage
    requires. Returns False when the item needs the full refresh path instead.
    """
    table, item = life.BOARDS[job['board_id']], job['item_id']
    parent = (observed.get('parent_item') or {}).get('id')

    def eligible(stored, state):
        return bool(len(stored) == 1 and state and not state['blocked'] and state['monday_state'] == 'active'
                    and (table != 'subitems' or (parent and stored[0].get('parent_monday_id') == parent)))

    if table == 'projects' or not eligible(before[table], previous):
        return False
    verified_at = datetime.now(timezone.utc)
    if life.read_items(monday, [item]).get(item) != observed:
        raise ValueError('Monday changed during lifecycle check; retry with fresh evidence')

    def write():
        with life.write_transaction(connection, job):
            current = state_row(connection, table, item)
            if not eligible(life.read_rows(connection, table, 'monday_id', [item]), current):
                raise ValueError('Stored row or lifecycle state changed during lifecycle check; retry')
            result = {'observed_active': item, 'table': table, 'rows_written': 0}
            if current['state_verified_at'] and current['state_verified_at'] > verified_at:
                # A later observation of this still-active item already satisfies the check.
                life.finish(connection, job, 'processed', {**result, 'superseded_by': current['state_event_key']})
                return
            state, proof, before_state = observation_values(table, item, observed, current, verified_at)
            with connection.pipeline():
                connection.execute(observation_sql(), (table, item, state, verified_at, job['event_key'], Jsonb(proof)))
                life.audit(connection, job, 'observe_monday_state', table, item, before_state,
                           {**proof, 'verified_at': verified_at.isoformat(), 'state': state})
                life.finish(connection, job, 'processed', result)

    life.retry_lock_conflicts(connection, write)
    return True


PERIODIC_BATCH = 200
# Items fall due continuously, about one every five seconds. Checking whatever was due on
# each five-second idle pass read one or two items per call: about 24,000 calls a day.
# The idle worker waits for a full batch, or until the oldest due item has waited this long.
PERIODIC_MAX_WAIT_SECONDS = 3600
PERIODIC_TRACKED = ('monday_state', 'blocked', 'state_verified_at', 'state_event_key')


def membership(subitems):
    """A project's Monday subitems as comparable (id, state, board, parent) rows."""
    if not isinstance(subitems, list):
        return None
    return sorted((s.get('id'), s.get('state'), (s.get('board') or {}).get('id'),
                   (s.get('parent_item') or {}).get('id')) for s in subitems)


def unchanged_active(table, observed, stored, state):
    """Monday still shows this known active item as stored: row, parent and subitems unchanged.

    A project also needs verified values, which a lifecycle read cannot re-establish.
    """
    board = next(b for b, t in life.BOARDS.items() if t == table)
    if (not observed or observed.get('state') != 'active' or stored is None or not state
            or state['blocked'] or state['monday_state'] != 'active'
            or str((observed.get('board') or {}).get('id')) != board):
        return False
    parent = (observed.get('parent_item') or {}).get('id')
    if table == 'subitems':
        return bool(parent) and stored.get('parent_monday_id') == parent
    if table == 'projects':
        evidence = state['state_evidence'] or {}
        known = membership((evidence.get('item') or {}).get('subitems'))
        return (parent is None and evidence.get('transaction_values_verified') is True
                and known is not None and known == membership(observed.get('subitems')))
    return True


def periodic_check(connection, monday, *, limit=PERIODIC_BATCH, min_batch=1, max_wait_seconds=None):
    """Check up to `limit` due active items' Monday lifecycle in bulk; returns the number claimed.

    Each item used to be its own queued job, with 2-8 Monday reads at 10 IDs per read and
    a full refresh for every project: about 60,000 calls a day. This reads 100 items per
    call, twice. Unchanged subitems and hidden items get a fresh observation. Unchanged
    projects with verified values keep their stored observation, and the check is
    audited. Anything else, such as a changed state, parent, subitem list or stored row,
    or a project without verified values, is queued for the existing per-item check.

    Claims nothing while fewer than `min_batch` items are due, unless the oldest has
    waited `max_wait_seconds`. The decision is made under the claim's row locks.
    """
    from scripts import order_value_monday_compare as compare

    with connection.transaction():
        claimed = connection.execute('''
            SELECT l.*, e.payload->'activity_recovery' AS activity_recovery,
                   extract(epoch FROM now()-l.recheck_after) AS waited_seconds
            FROM public.monday_item_lifecycle l
            LEFT JOIN public.monday_lifecycle_events e ON e.event_key=l.last_event_key
            WHERE l.monday_state='active' AND NOT l.blocked AND l.recheck_after<=now()
            ORDER BY l.recheck_after FOR UPDATE OF l SKIP LOCKED LIMIT %s''', (limit,)).fetchall()
        if not claimed:
            return 0
        if len(claimed) < min_batch and (max_wait_seconds is None
                                         or claimed[0]['waited_seconds'] < max_wait_seconds):
            return 0
        # Lease them for an hour: other workers skip them and a failed pass retries soon.
        connection.execute("UPDATE public.monday_item_lifecycle l SET recheck_after=now()+interval '1 hour' "
                           'FROM unnest(%s::text[],%s::text[]) AS k(table_name,monday_id) '
                           'WHERE l.table_name=k.table_name AND l.monday_id=k.monday_id',
                           ([r['table_name'] for r in claimed], [r['monday_id'] for r in claimed]))
    snapshot = {(r['table_name'], r['monday_id']): r for r in claimed}
    keys = sorted(snapshot)

    def stored_rows():
        return {(table, r['monday_id']): r for table in life.BOARDS.values()
                for r in life.read_rows(connection, table, 'monday_id', [i for t, i in keys if t == table])}

    def read():
        projects = [i for t, i in keys if t == 'projects']
        others = [i for t, i in keys if t != 'projects']
        return {'projects': compare.fetch_items(monday, projects, [], parents=True, mirror_depth=0, batch_size=100)
                if projects else {},
                'others': compare.fetch_items(monday, others, [], mirror_depth=0, batch_size=100) if others else {}}

    stored = stored_rows()
    first = read()
    verified_at = datetime.now(timezone.utc)
    second = read()
    observed, unchanged, escalate = {}, [], []
    for key in keys:
        group = 'projects' if key[0] == 'projects' else 'others'
        if first[group].get(key[1]) != second[group].get(key[1]):
            continue  # Changed between the reads; checked again when the lease expires.
        observed[key] = first[group].get(key[1])
        (unchanged if unchanged_active(key[0], observed[key], stored.get(key), snapshot[key]) else escalate).append(key)
    operation = {'event_key': f'periodic-check:{uuid4()}'}
    boards = {t: b for b, t in life.BOARDS.items()}

    def write():
        with life.locked_write_transaction(connection):
            current, now_stored = state_rows(connection, keys), stored_rows()
            values, audits, events, rescheduled = [], [], [], []

            def untouched(key):
                # Another writer observed it meanwhile; that also set its next check.
                state = current.get(key)
                return state is not None and all(state[f] == snapshot[key][f] for f in PERIODIC_TRACKED)

            for key in unchanged:
                table, item = key
                if not untouched(key) or not unchanged_active(table, observed[key], now_stored.get(key), current[key]):
                    continue
                if table == 'projects':
                    audits.append(('recheck_monday_state', table, item, None, {
                        'basis': 'exact_id_monday_api', 'item': observed[key], 'state': 'active',
                        'verified_at': verified_at.isoformat(),
                        'kept_observation': current[key]['state_event_key']}))
                    rescheduled.append(key)
                    continue
                try:
                    state, proof, before = observation_values(table, item, observed[key], current[key], verified_at)
                except life.ReviewRequired:
                    continue
                values.append((table, item, state, verified_at, operation['event_key'], Jsonb(proof)))
                audits.append(('observe_monday_state', table, item, before,
                               {**proof, 'verified_at': verified_at.isoformat(), 'state': state}))
            for key in escalate:
                if not untouched(key):
                    continue
                payload = {'verification_only': True, 'cause': 'periodic_lifecycle_check'}
                if snapshot[key]['activity_recovery']:
                    payload['activity_recovery'] = snapshot[key]['activity_recovery']
                events.append(life.event_values('reconcile', boards[key[0]], key[1],
                                                parent=snapshot[key]['former_parent_id'], payload=payload))
                rescheduled.append(key)
            if values:
                with connection.cursor() as cursor:
                    cursor.executemany(observation_sql(), values)
            life.audit_many(connection, operation, audits)
            life.enqueue_many(connection, events)
            if rescheduled:
                connection.execute(
                    f'UPDATE public.monday_item_lifecycle l SET recheck_after={life.next_recheck_sql()} '
                    'FROM unnest(%s::text[],%s::text[]) AS k(table_name,monday_id) '
                    'WHERE l.table_name=k.table_name AND l.monday_id=k.monday_id',
                    ([t for t, _ in rescheduled], [i for _, i in rescheduled]))
            return len(values), len(rescheduled) - len(events), len(events)

    recorded, kept, queued = life.retry_lock_conflicts(connection, write)
    LOG.info('Periodic lifecycle check of %d items: %d observed, %d projects kept, %d queued for a full check, '
             '%d left for a later pass', len(keys), recorded, kept, queued, len(keys) - recorded - kept - queued)
    return len(keys)


def refresh_current_values(connection, monday, job):
    """Fresh parent mirror values and active-child enquiry/invoices, never stored-child sums."""
    from scripts import order_value_monday_compare as compare
    from scripts import reconcile_order_values as reconcile
    from . import monday_lifecycle_refresh as refresh

    pid = job['item_id']
    before_children = life.read_rows(connection, 'subitems', 'parent_monday_id', [pid])
    source = compare.capture(monday, [pid], [r['monday_id'] for r in before_children])
    parent = life.require_item(source['projects'], pid, 'projects')
    if parent['state'] == 'archived':
        return archive_item(connection, monday, job, life.read_items(monday, [pid]))
    life.require_item(source['projects'], pid, 'projects', 'active')
    before = refresh.read_snapshot(connection, pid, source)
    if not before['projects']:
        raise life.ReviewRequired('Current-value refresh requires an existing project')
    contract = reconcile.read_contract(connection)
    lifecycle = read_states(connection, {t: list(source[t]) for t in life.BOARDS.values()})
    parent_state = lifecycle['projects'].get(pid, {})
    if parent_state.get('blocked') or parent_state.get('monday_state') in {'archived', 'deleted'}:
        def defer():
            with life.write_transaction(connection, job):
                life.enqueue(connection, 'restore', life.PARENT_BOARD_ID, pid,
                             key=f"{job['event_key']}:restore")
                life.finish(connection, job, 'processed', {'deferred_to_restoration': pid, 'rows_written': 0})

        life.retry_lock_conflicts(connection, defer)
        LOG.warning('Deferring current values for %s until full restoration', pid)
        return
    proposed, issues = compare.project_projection(pid, source, before, contract, lifecycle=lifecycle)
    values = {t: [] for t in life.BOARDS.values()}
    row = {k: v for k, v in proposed['projects'].get(pid, {}).items()
           if k == 'monday_id' or k in FINANCIAL_FIELDS}
    if len(row) > 1:
        values['projects'] = [row]
    if 'new_enquiry_value' in row:
        compare.require_stored_enquiry_category(parent, before['projects'][0])
    verified_at = datetime.now(timezone.utc)
    if compare.capture(monday, [pid], [r['monday_id'] for r in before_children]) != source:
        raise life.ReviewRequired('Monday changed during current-value refresh')

    def write():
        with life.write_transaction(connection, job):
            if refresh.read_snapshot(connection, pid, source) != before or reconcile.read_contract(connection) != contract:
                raise life.ReviewRequired('Current-value baseline changed')
            if read_states(connection, {t: list(source[t]) for t in life.BOARDS.values()}) != lifecycle:
                raise life.ReviewRequired('Lifecycle states changed during current-value refresh')
            # This path is not a restoration path. Never reactivate an archived row here.
            observe_source(connection, job, source, verified_at)
            refresh.write_values(connection, values, before, contract, job=job)
            financial_issues = [i for i in issues if i['table'] == 'projects' and i['field'] in FINANCIAL_FIELDS]
            if not financial_issues:
                verify_parent_values(connection, job, pid)
            life.finish(connection, job, 'review' if financial_issues else 'processed',
                {'project_id': pid, 'rows_written': len(values['projects']), 'issues': issues,
                 'financial_issues': financial_issues, 'refresh_mode': 'archive_current_values'})

    life.retry_lock_conflicts(connection, write)


def refresh_parents(parent_ids):
    """Synchronous, leased refresh; errors also remain in the durable queue."""
    from scripts import order_value_monday_compare as compare

    count = 0
    with life.connect() as connection:
        require_runtime(connection)
        monday = compare.ComparisonMondayClient()
        for parent in sorted(set(parent_ids)):
            prefix = f'recovery:{uuid4()}:'
            with connection.transaction():
                key = enqueue_refresh(connection, parent, f'{prefix}current-values')
                job = life.claim(connection, event_prefixes=[prefix])
            if job is None:
                raise RuntimeError('Could not claim current-value refresh')
            try:
                refresh_current_values(connection, monday, job)
            except (ValueError, RuntimeError) as exc:
                def review():
                    with life.write_transaction(connection, job):
                        life.finish(connection, job, 'review', {}, error=str(exc))

                life.retry_lock_conflicts(connection, review)
                raise
            except Exception as exc:
                # Return transient failures, such as exhausted lock retries, to the durable
                # queue now; otherwise the claim stays 'processing' until its lease expires.
                try:
                    life.release(connection, job, 'retry', {'error_type': type(exc).__name__},
                                 error=type(exc).__name__)
                except psycopg.Error:
                    LOG.warning('Could not release refresh %s; its lease will expire', job['event_key'])
                raise
            result = connection.execute('SELECT status,result FROM public.monday_lifecycle_events WHERE event_key=%s',
                                        (key,)).fetchone()
            if result['status'] != 'processed':
                raise life.ReviewRequired(f"Current values for {parent} require review: {result['result']}")
            count += result['result'].get('rows_written', 0)
    return count


def prepare_sync_rows(table, rows):
    """Fresh exact-ID gate for every normal upsert, independent of extraction labels."""
    if not enabled() or not rows:
        return rows
    from scripts import order_value_monday_compare as compare

    ids = {str(r['monday_id']) for r in rows}
    if len(ids) > life.MAX_ROWS:
        raise life.ReviewRequired('Archive-aware sync batch exceeds 500 IDs')
    monday = compare.ComparisonMondayClient()
    with life.connect() as connection:
        require_runtime(connection)
        columns = [compare.SUBITEM_COLUMNS['hidden_item_id']] if table == 'subitems' else []
        # A relation column and lifecycle metadata only, so the API's 100-ID maximum is safe.
        source = compare.fetch_items(monday, ids, columns, mirror_depth=0, batch_size=100)
        for item in ids:
            life.require_item(source, item, table)
        parent_ids = {(v.get('parent_item') or {}).get('id') for v in source.values()} - {None, ''}
        parents = life.read_items(monday, parent_ids) if table == 'subitems' else {}
        for pid in parent_ids:
            life.require_item(parents, pid, 'projects')
        hidden_ids = {str(r['hidden_item_id']) for r in rows if r.get('hidden_item_id')} if table == 'subitems' else set()
        hidden = life.read_items(monday, hidden_ids)
        for hid in hidden_ids:
            life.require_item(hidden, hid, 'hidden_items')
        verified_at = datetime.now(timezone.utc)
        if compare.fetch_items(monday, ids, columns, mirror_depth=0, batch_size=100) != source or (
                parents and life.read_items(monday, parent_ids) != parents) or (
                hidden and life.read_items(monday, hidden_ids) != hidden):
            raise life.ReviewRequired('Monday changed while gating normal sync')
        operation = {'event_key': f'sync-observation:{uuid4()}'}
        boards = {t: b for b, t in life.BOARDS.items()}

        def write():
            accepted, observations, audits, events = [], [], [], []
            with connection.transaction():
                connection.execute("SET LOCAL lock_timeout='750ms'")
                connection.execute("SET LOCAL statement_timeout='4s'")
                connection.execute('LOCK TABLE public.projects,public.hidden_items,public.subitems IN SHARE ROW EXCLUSIVE MODE')
                # Every other gated writer waits while this lock is held, so read stored rows and
                # lifecycle states once and send all writes as pipelined batches, not per row.
                stored_rows = {r['monday_id']: r for r in life.read_rows(connection, table, 'monday_id', ids)}
                states = state_rows(connection, {(table, i) for i in ids} | {('projects', p) for p in parents}
                                    | {('hidden_items', h) for h in hidden_ids})

                def observe_later(obs_table, item, evidence):
                    """observe(), with the write deferred to the batch below."""
                    observed = life.require_item(evidence, item, obs_table)
                    previous = states.get((obs_table, item))
                    if superseded(obs_table, previous, observed, verified_at):
                        return
                    state, proof, before = observation_values(obs_table, item, observed, previous, verified_at)
                    observations.append((obs_table, item, state, verified_at, operation['event_key'], Jsonb(proof)))
                    audits.append(('observe_monday_state', obs_table, item, before,
                                   {**proof, 'verified_at': verified_at.isoformat(), 'state': state}))
                    # Later rows see this observation, as they would by re-reading it.
                    states[(obs_table, item)] = {**(previous or {'blocked': False}), 'table_name': obs_table,
                        'monday_id': item, 'monday_state': state, 'state_verified_at': verified_at,
                        'state_event_key': operation['event_key'], 'state_evidence': proof}

                for row in rows:
                    item = str(row['monday_id'])
                    previous = states.get((table, item))
                    state = source[item]['state']
                    stored = stored_rows.get(item)
                    moved = (table == 'subitems' and stored
                             and stored.get('parent_monday_id') != (source[item].get('parent_item') or {}).get('id'))
                    if state == 'active' and (moved or (previous and (
                            previous['blocked'] or previous['monday_state'] in {'archived', 'deleted'}))):
                        events.append(life.event_values('restore', boards[table], item,
                            payload={'archive_policy': POLICY}, key=f"{operation['event_key']}:restore:{item}"))
                        LOG.warning('Deferring %s %s to verified restoration', table, item)
                        continue
                    observe_later(table, item, source)
                    if state != 'active':
                        if state == 'archived':
                            snapshot = life.deletion_snapshot(connection, table, item)
                            audits.append(('retain_archived_record', table, item,
                                           snapshot[table][0] if snapshot[table] else None, source[item]))
                            events.append(life.event_values('reconcile', boards[table], item,
                                key=f"{operation['event_key']}:verify:{item}", payload={'verification_only': True}))
                            for pid in sorted({r.get('parent_monday_id') for r in snapshot['subitems']} - {None, ''}):
                                events.append(life.event_values('refresh', life.PARENT_BOARD_ID, pid,
                                    key=f"{operation['event_key']}:refresh:{pid}", payload=REFRESH_PAYLOAD))
                        LOG.info('Retaining inactive %s %s without a business-row upsert', table, item)
                        continue
                    if table == 'subitems':
                        pid = (source[item].get('parent_item') or {}).get('id')
                        if row.get('parent_monday_id') != pid:
                            raise life.ReviewRequired(f'Stale parent membership in incoming subitem {item}')
                        if parents[pid]['state'] != 'active':
                            LOG.info('Skipping subitem %s under inactive parent %s', item, pid)
                            continue
                        links = compare.links(source[item])
                        expected = [str(row['hidden_item_id'])] if row.get('hidden_item_id') else []
                        if links != expected:
                            raise life.ReviewRequired(f'Stale or ambiguous hidden-source link for {item}')
                        dependencies = [('projects', pid, parents[pid])]
                        dependencies.extend(('hidden_items', hid, hidden[hid]) for hid in expected)
                        deferred = False
                        for dep_table, dep_id, dep_source in dependencies:
                            previous_dep = states.get((dep_table, dep_id))
                            if previous_dep and (previous_dep['blocked'] or previous_dep['monday_state'] in {'archived', 'deleted'}):
                                if dep_source['state'] == 'active':
                                    events.append(life.event_values('restore', boards[dep_table], dep_id,
                                        key=f"{operation['event_key']}:restore:{dep_table}:{dep_id}"))
                                deferred = True
                            elif dep_source['state'] != 'active':
                                observe_later(dep_table, dep_id, {dep_id: dep_source})
                                deferred = True
                        if deferred:
                            LOG.warning('Deferring subitem %s until parent/source lifecycle is eligible', item)
                            continue
                    clean = dict(row)
                    if table == 'projects':
                        for field in FINANCIAL_FIELDS:
                            if stored:
                                clean.pop(field, None)
                            else:
                                clean[field] = None
                        # Written after the subitems by project_rollups; the parent's date
                        # mirrors are blank through the API and would erase stored values.
                        for field in project_rollups.DERIVED_FIELDS:
                            clean.pop(field, None)
                    accepted.append(clean)
                if observations:
                    with connection.cursor() as cursor:
                        cursor.executemany(observation_sql(), observations)
                life.audit_many(connection, operation, audits)
                life.enqueue_many(connection, events)
            return accepted

        return life.retry_lock_conflicts(connection, write)


def preview_values(connection, monday, selected):
    """Read-only hypothetical financial effects, with selected archives represented."""
    from scripts import order_value_monday_compare as compare
    from scripts import reconcile_order_values as reconcile
    from . import monday_lifecycle_refresh as refresh

    parents = {r.get('parent_monday_id') for entry in selected for r in entry['before']['subitems']} - {None, ''}
    archived_parents = {entry['item_id'] for entry in selected if life.BOARDS[entry['board_id']] == 'projects'}
    results = []
    for pid in sorted(parents - archived_parents):
        with connection.transaction():
            connection.execute('SET TRANSACTION READ ONLY')
            children = life.read_rows(connection, 'subitems', 'parent_monday_id', [pid])
        source = compare.capture(monday, [pid], [r['monday_id'] for r in children])
        with connection.transaction():
            connection.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
            before = refresh.read_snapshot(connection, pid, source)
            contract = reconcile.read_contract(connection)
            states = read_states(connection, {t: list(source[t]) for t in life.BOARDS.values()})
        for entry in selected:
            table, item = life.BOARDS[entry['board_id']], entry['item_id']
            if source[table].get(item, {}).get('state') == 'archived':
                states[table][item] = {'monday_state': 'archived', 'blocked': False}
        proposed, issues = compare.project_projection(pid, source, before, contract, lifecycle=states)
        values = {k: v for k, v in proposed['projects'].get(pid, {}).items() if k in FINANCIAL_FIELDS}
        if compare.capture(monday, [pid], [r['monday_id'] for r in children]) != source:
            raise life.ReviewRequired('Monday changed during archive preview; stage again')
        results.append({'project_id': pid, 'before': {k: before['projects'][0].get(k) for k in FINANCIAL_FIELDS},
                        'proposed': values, 'issues': issues})
    return {'active_parent_values': results, 'archived_parents_preserved': sorted(archived_parents),
            'historical_business_rows_deleted': 0, 'hypothetical_only': True}
