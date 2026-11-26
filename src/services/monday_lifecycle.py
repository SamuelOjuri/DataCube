"""Durable, exact-ID Monday deletions and restoration, with no board traversal."""
from __future__ import annotations

import asyncio
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import logging
import os
import random
import time
from uuid import UUID, uuid4

import psycopg
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from ..config import PARENT_BOARD_ID, SUBITEM_BOARD_ID, HIDDEN_ITEMS_BOARD_ID
from .worker_monitor import monitor

LOG = logging.getLogger(__name__)
BOARDS = {str(PARENT_BOARD_ID): 'projects', str(SUBITEM_BOARD_ID): 'subitems',
          str(HIDDEN_ITEMS_BOARD_ID): 'hidden_items'}
DELETE_EVENTS = {'delete_pulse', 'delete_item', 'item_deleted', 'delete_subitem', 'subitem_deleted'}
RESTORE_EVENTS = {'restore_pulse', 'restore_item', 'item_restored', 'restore_subitem', 'subitem_restored'}
ARCHIVE_EVENTS = {'archive_pulse', 'archive_item', 'item_archived', 'archive_subitem', 'subitem_archived'}
MAX_ROWS = 500
MAX_ATTEMPTS = 12
CLEANUP_POLICY = 'enquiry_active_open_v1'
# Gated writers hold the three-table lock for seconds while each waits only 750 ms,
# so concurrent writers mostly time out. Retry for about 20 s before failing.
LOCK_RETRY_DELAYS = (0.25, 0.5, 1, 1.5, 2, 3, 4, 5)
DEFAULT_RECHECK_DAYS = 7


class ReviewRequired(ValueError):
    """Evidence is inconclusive or the operation exceeds the bounded workflow."""


def enabled():
    return os.getenv('MONDAY_LIFECYCLE_ENABLED', 'false').lower() in {'true', '1', 'yes'}


def recheck_days():
    """Days between periodic Monday checks of each known item; 0 pauses them.

    The checks are a safety net for missed Monday notifications, so an invalid
    setting falls back to the default rather than stopping lifecycle writers.
    """
    raw = os.getenv('MONDAY_LIFECYCLE_RECHECK_DAYS', str(DEFAULT_RECHECK_DAYS)).strip()
    try:
        days = float(raw)
    except ValueError:
        days = -1
    if not 0 <= days <= 90:
        LOG.warning('Ignoring MONDAY_LIFECYCLE_RECHECK_DAYS=%r; using %s days', raw, DEFAULT_RECHECK_DAYS)
        return DEFAULT_RECHECK_DAYS
    return days


def next_recheck_sql():
    """SQL time of an item's next periodic check.

    Spread over ±25% of the interval, so items checked together, such as a backlog,
    do not all fall due together again. Pausing keeps the default spacing.
    """
    seconds = (recheck_days() or DEFAULT_RECHECK_DAYS) * 86400
    return f'now()+make_interval(secs => {seconds:.0f}*(0.75+random()/2))'


def event_from_payload(payload):
    from . import monday_archive as archive
    event = payload.get('event') or {}
    event_type = event.get('type')
    if event_type not in DELETE_EVENTS | RESTORE_EVENTS | (ARCHIVE_EVENTS if archive.enabled() else set()):
        return None
    board = str(event.get('boardId') or '')
    item = str(event.get('pulseId') or event.get('itemId') or '')
    if board not in BOARDS or not item.isdecimal():
        raise ValueError('Lifecycle event requires a configured item board and numeric Monday ID')
    if event.get('pulseId') and event.get('itemId') and str(event['pulseId']) != str(event['itemId']):
        raise ValueError('Conflicting item IDs in lifecycle event')
    # The subscription lives on the parent board; boardId in a subitem payload
    # is the actual subitem board. Never guess a table from a name or parent ID.
    parent = event.get('parentItemId') or event.get('parent_item_id')
    if ('subitem' in event_type or parent) and board != str(SUBITEM_BOARD_ID):
        raise ValueError('Subitem lifecycle event must identify its actual subitem board')
    parent_board = event.get('parentItemBoardId') or event.get('parent_item_board_id')
    if parent_board and str(parent_board) != str(PARENT_BOARD_ID):
        raise ValueError('Unexpected parent board in lifecycle event')
    if parent is not None and not str(parent).isdecimal():
        raise ValueError('Invalid parent ID')
    kind = 'delete' if event_type in DELETE_EVENTS else 'reconcile' if event_type in ARCHIVE_EVENTS else 'restore'
    if archive.enabled():
        payload = {**payload, 'archive_policy': archive.POLICY}
    token = event.get('triggerUuid') or event.get('originalTriggerUuid') or event.get('id')
    if token is None:
        token = json.dumps(event, sort_keys=True, separators=(',', ':'))
    key = hashlib.sha256(f'{board}:{item}:{kind}:{token}'.encode()).hexdigest()
    return dict(event_key=key, board_id=board, item_id=item, kind=kind,
                parent_id=str(parent) if parent else None, payload=payload)


def persist_event(client, event):
    # Only immutable inputs are submitted. A duplicate cannot reset status/lease.
    client.table('monday_lifecycle_events').upsert(
        event, on_conflict='event_key', ignore_duplicates=True).execute()
    return event['event_key']


def connect():
    dsn = os.getenv('SUPABASE_DB_URL')
    if not dsn:
        raise RuntimeError('SUPABASE_DB_URL is required for the lifecycle worker')
    return psycopg.connect(dsn, autocommit=True, row_factory=dict_row,
                           connect_timeout=10, application_name='datacube-monday-lifecycle')


ENQUEUE_SQL = ('INSERT INTO public.monday_lifecycle_events '
               '(event_key,board_id,item_id,kind,parent_id,payload) VALUES (%s,%s,%s,%s,%s,%s) '
               'ON CONFLICT(event_key) DO NOTHING')


def event_values(kind, board, item, *, parent=None, payload=None, key=None):
    from . import monday_archive as archive
    if str(board) not in BOARDS or not str(item).isdecimal():
        raise ValueError('Invalid lifecycle target')
    key = key or str(uuid4())
    if archive.enabled():
        payload = {**(payload or {}), 'archive_policy': archive.POLICY}
    return (key, str(board), str(item), kind, parent, Jsonb(payload or {}))


def enqueue(connection, kind, board, item, *, parent=None, payload=None, key=None):
    values = event_values(kind, board, item, parent=parent, payload=payload, key=key)
    connection.execute(ENQUEUE_SQL, values)
    return values[0]


def enqueue_many(connection, events):
    """enqueue() each event_values() tuple in one pipelined batch."""
    if events:
        with connection.cursor() as cursor:
            cursor.executemany(ENQUEUE_SQL, events)


def claim(connection, *, event_prefixes=None):
    from . import monday_archive as archive
    if event_prefixes is not None:
        try:
            if not event_prefixes or any(p != f'recovery:{UUID(p[9:-1])}:' for p in event_prefixes):
                raise ValueError
        except (TypeError, ValueError, AttributeError):
            raise ValueError('Scoped lifecycle claims require literal recovery UUID prefixes') from None
    restriction = ' AND event_key LIKE ANY(%s)' if event_prefixes is not None else ''
    if not archive.enabled():
        restriction += " AND NOT (payload ? 'archive_policy')"
    params = ([p + '%' for p in event_prefixes],) if event_prefixes is not None else None
    with connection.transaction():
        # Transaction-local capability: older processes cannot claim scoped jobs.
        connection.execute("SELECT set_config('datacube.lifecycle_worker_protocol','scoped_cleanup_v1',true)")
        if archive.enabled():
            archive.require_runtime(connection)
            connection.execute("SELECT set_config('datacube.archive_worker_protocol','verified_archive_v1',true)")
        return connection.execute('''
        WITH candidate AS (
            SELECT event_key FROM public.monday_lifecycle_events
            WHERE ((status IN ('pending','retry') AND next_attempt_at<=now())
                OR (status='processing' AND lease_until<now()))''' + restriction + '''
            ORDER BY next_attempt_at,received_at FOR UPDATE SKIP LOCKED LIMIT 1
        ) UPDATE public.monday_lifecycle_events e SET status='processing',
            attempts=e.attempts+1,lease_token=gen_random_uuid(),lease_until=now()+interval '20 minutes'
        FROM candidate c WHERE e.event_key=c.event_key RETURNING e.*
    ''', params).fetchone()


def schedule_rechecks(connection, *, include_active=True):
    """Queue a periodic check job for up to ten due known items per idle pass.

    Recovers missed restoration notifications, including subitem restorations.
    This queries the indexed marker queue, never all business tables or boards.
    The idle worker passes include_active=False: archive mode checks due active
    items in bulk (monday_archive.periodic_check), leaving tombstones and archives here.
    """
    from . import monday_archive as archive
    if archive.enabled():
        condition = ("(l.blocked OR l.monday_state IN ('active','archived'))" if include_active
                     else "(l.blocked OR l.monday_state='archived')")
    else:
        condition = 'l.blocked'
    with connection.transaction():
        rows = connection.execute("SELECT l.table_name,l.monday_id,l.former_parent_id, "
            "e.payload->'activity_recovery' AS activity_recovery "
            'FROM public.monday_item_lifecycle l LEFT JOIN public.monday_lifecycle_events e '
            f'ON e.event_key=l.last_event_key WHERE {condition} AND l.recheck_after<=now() '
            'ORDER BY l.recheck_after FOR UPDATE OF l SKIP LOCKED LIMIT 10').fetchall()
        for row in rows:
            board = next(b for b, t in BOARDS.items() if t == row['table_name'])
            payload = {'verification_only': True, 'cause': 'periodic_lifecycle_check' if archive.enabled() else 'periodic_tombstone_check'}
            if row['activity_recovery']:
                payload['activity_recovery'] = row['activity_recovery']
            enqueue(connection, 'reconcile', board, row['monday_id'], parent=row['former_parent_id'], payload=payload)
            connection.execute(f'UPDATE public.monday_item_lifecycle SET recheck_after={next_recheck_sql()} '
                'WHERE table_name=%s AND monday_id=%s', (row['table_name'], row['monday_id']))
        return len(rows)


def check_lease(connection, job):
    row = connection.execute('SELECT status,lease_token FROM public.monday_lifecycle_events '
        'WHERE event_key=%s FOR UPDATE', (job['event_key'],)).fetchone()
    if not row or row['status'] != 'processing' or row['lease_token'] != job['lease_token']:
        raise RuntimeError('Lifecycle lease replaced; stale worker cannot commit')


def finish(connection, job, status, result, *, error=None):
    connection.execute('UPDATE public.monday_lifecycle_events SET status=%s,result=%s,last_error=%s, '
        'processed_at=CASE WHEN %s IN (\'processed\',\'ignored\',\'review\') THEN now() ELSE NULL END, '
        'next_attempt_at=now()+(%s * interval \'1 second\'),lease_until=NULL '
        'WHERE event_key=%s AND lease_token=%s AND status=\'processing\'',
        (status, Jsonb(result), error, status, min(3600, 2 ** min(job['attempts'], 12)),
         job['event_key'], job['lease_token']))


def release(connection, job, status, result, *, error=None):
    """finish() a failed claim, on a fresh connection if a timeout terminated this one.

    transaction_timeout ends the whole session; without this the claim would stay
    'processing' until its lease expires. finish() matches the lease token, so a
    claim that was already replaced is left unchanged.
    """
    if not connection.closed:
        try:
            finish(connection, job, status, result, error=error)
            return
        except psycopg.OperationalError:
            if not connection.closed:
                raise
    with connect() as fresh:
        finish(fresh, job, status, result, error=error)


@contextmanager
def locked_write_transaction(connection):
    with connection.transaction():
        connection.execute('SET TRANSACTION ISOLATION LEVEL READ COMMITTED')
        connection.execute("SET LOCAL lock_timeout='750ms'")
        connection.execute("SET LOCAL statement_timeout='4s'")
        connection.execute("SET LOCAL transaction_timeout='10s'")
        from . import monday_archive as archive
        if archive.enabled():
            connection.execute("SELECT set_config('datacube.archive_worker_protocol','verified_archive_v1',true)")
        # Protect absent IDs, incoming links and cascades. No HTTP while locked.
        connection.execute('LOCK TABLE public.projects,public.hidden_items,public.subitems '
                           'IN SHARE ROW EXCLUSIVE MODE')
        yield


@contextmanager
def write_transaction(connection, job):
    with locked_write_transaction(connection):
        check_lease(connection, job)
        yield


def retry_lock_conflicts(connection, write):
    """Run write(), which opens and closes its own transaction, again after a lock timeout.

    The timed-out transaction has rolled back before each wait, so nothing is held or
    written between attempts and every check inside write() reruns on current rows.
    """
    for delay in LOCK_RETRY_DELAYS:
        try:
            return write()
        except psycopg.errors.LockNotAvailable:
            # Never retry inside an outer transaction that is still open or aborted.
            if connection.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
                raise
            time.sleep(delay * random.uniform(0.5, 1.5))
    return write()


def read_rows(connection, table, field, ids):
    if table not in BOARDS.values() or field not in {'monday_id','parent_monday_id','hidden_item_id'}:
        raise ValueError('Invalid row selector')
    if not ids:
        return []
    rows = connection.execute(sql.SQL('SELECT to_jsonb(t) AS row FROM public.{} t '
        'WHERE {}=ANY(%s) ORDER BY monday_id LIMIT %s').format(sql.Identifier(table), sql.Identifier(field)),
        (list(ids), MAX_ROWS + 1)).fetchall()
    if len(rows) > MAX_ROWS:
        raise ReviewRequired('Lifecycle dependency exceeds 500 rows; use a reviewed maintenance run')
    return [r['row'] for r in rows]


def deletion_snapshot(connection, table, item):
    result = {t: [] for t in BOARDS.values()}
    result[table] = read_rows(connection, table, 'monday_id', [item])
    if table in {'projects', 'hidden_items'}:
        field = 'parent_monday_id' if table == 'projects' else 'hidden_item_id'
        result['subitems'] = read_rows(connection, 'subitems', field, [item])
    if sum(map(len, result.values())) > MAX_ROWS:
        raise ReviewRequired('Lifecycle dependency exceeds 500 rows')
    return result


def read_items(monday, ids, *, parents=False):
    from scripts.order_value_monday_compare import fetch_items
    if len(ids) > MAX_ROWS:
        raise ReviewRequired('Too many lifecycle evidence IDs')
    # Metadata only, no column values, so the API's 100-ID maximum is safe here.
    return fetch_items(monday, list(ids), [], parents=parents, mirror_depth=0, batch_size=100)


def require_item(items, item, table, state=None):
    row = items.get(item)
    if not row:
        raise ReviewRequired(f'Monday did not return {item}; absence is not deletion evidence')
    expected = next(board for board, name in BOARDS.items() if name == table)
    if str((row.get('board') or {}).get('id')) != expected:
        raise ReviewRequired(f'Monday item {item} belongs to a different board')
    if state and row.get('state') != state:
        raise ReviewRequired(f'Monday item {item} is not {state}')
    return row


MARKER_SQL = ('INSERT INTO public.monday_item_lifecycle '
              '(table_name,monday_id,blocked,last_event_key,former_parent_id) VALUES (%s,%s,%s,%s,%s) '
              'ON CONFLICT(table_name,monday_id) DO UPDATE SET blocked=EXCLUDED.blocked, '
              'last_event_key=EXCLUDED.last_event_key,changed_at=now(), '
              'former_parent_id=COALESCE(EXCLUDED.former_parent_id,monday_item_lifecycle.former_parent_id)')


def marker(connection, table, item, blocked, job, *, parent=None):
    connection.execute(MARKER_SQL, (table, item, blocked, job['event_key'], parent))


def markers(connection, job, entries):
    """marker() each (table, item, blocked, parent) entry, in order, in one pipelined batch."""
    if entries:
        with connection.cursor() as cursor:
            cursor.executemany(MARKER_SQL, [(table, item, blocked, job['event_key'], parent)
                                            for table, item, blocked, parent in entries])


AUDIT_SQL = ('INSERT INTO public.monday_lifecycle_audit '
             '(event_key,action,table_name,monday_id,before_row,evidence) VALUES (%s,%s,%s,%s,%s,%s)')


def audit(connection, job, action, table, item, before, evidence):
    connection.execute(AUDIT_SQL,
        (job['event_key'], action, table, item, Jsonb(before), Jsonb(evidence)))


def audit_many(connection, job, entries):
    if not entries:
        return
    with connection.cursor() as cursor:
        cursor.executemany(AUDIT_SQL, [
            (job['event_key'], action, table, item, Jsonb(before), Jsonb(evidence))
            for action, table, item, before, evidence in entries])


def apply_deletion(connection, job, before, evidence, *, activity_proof=None):
    from . import monday_archive as archive
    table, item = BOARDS[job['board_id']], job['item_id']
    if activity_proof is None:
        require_item(evidence, item, table, 'deleted')
    else:
        from . import monday_lifecycle_activity as activity
        activity.require_proof(activity_proof, job, before, evidence)
    if table == 'projects':
        # A stored child might have moved in Monday. Never cascade-delete it on
        # the assumption that old Supabase membership is still authoritative.
        for child in before['subitems']:
            require_item(evidence, child['monday_id'], 'subitems', 'deleted')
    parents = {r.get('parent_monday_id') for r in before['subitems']} - {None, ''}
    if table == 'subitems' and job.get('parent_id'):
        parents.add(job['parent_id'])
    with write_transaction(connection, job):
        if deletion_snapshot(connection, table, item) != before:
            raise RuntimeError('Stored deletion dependencies changed; capture again')
        targets = [(table, row) for row in before[table]]
        if table == 'projects':
            targets += [('subitems', row) for row in before['subitems']]
        # Also block an absent root so an old create/upsert cannot resurrect it.
        marker(connection, table, item, True, job)
        if archive.enabled() and activity_proof is None:
            archive.observe(connection, job, table, item, evidence, datetime.now(timezone.utc))
        for name, row in targets:
            marker(connection, name, row['monday_id'], True, job, parent=row.get('parent_monday_id'))
            if archive.enabled() and activity_proof is None and (name, row['monday_id']) != (table, item):
                archive.observe(connection, job, name, row['monday_id'], evidence, datetime.now(timezone.utc))
            proof = ({'basis': 'activity_log', 'activity': activity_proof} if activity_proof is not None else
                     {'deleted_root': evidence[item], 'deleted_item': evidence[row['monday_id']]})
            audit(connection, job, 'delete', name, row['monday_id'], row, proof)
        if not targets:
            audit(connection, job, 'delete_already_absent', table, item, None, evidence)
        if table == 'hidden_items':
            for child in before['subitems']:
                audit(connection, job, 'unlink_deleted_hidden_source', 'subitems', child['monday_id'], child, evidence)
        connection.execute(sql.SQL('DELETE FROM public.{} WHERE monday_id=%s').format(sql.Identifier(table)), (item,))
        if read_rows(connection, table, 'monday_id', [item]):
            raise RuntimeError('Deleted row still exists; rolling back')
        if table == 'projects' and read_rows(connection, 'subitems', 'parent_monday_id', [item]):
            raise RuntimeError('Parent cascade failed; rolling back')
        if table == 'hidden_items' and read_rows(connection, 'subitems', 'hidden_item_id', [item]):
            raise RuntimeError('Hidden-source unlink failed; rolling back')
        if table == 'hidden_items':
            surviving = {r['monday_id']: r for r in read_rows(connection, 'subitems', 'monday_id',
                          [r['monday_id'] for r in before['subitems']])}
            for child in before['subitems']:
                actual = surviving.get(child['monday_id'])
                if actual is None or any(actual.get(k) != v for k, v in child.items()
                                         if k not in {'hidden_item_id', 'updated_at', 'last_synced_at'}):
                    raise RuntimeError('Hidden deletion unexpectedly altered a surviving child; rolling back')
        if table != 'projects':
            for parent in sorted(parents):
                refresh_payload = {'cause': job['event_key']}
                if job['payload'].get('refresh_mode') == 'new_enquiry_sum':
                    refresh_payload['refresh_mode'] = 'new_enquiry_sum'
                enqueue(connection, 'refresh', PARENT_BOARD_ID, parent,
                        key=f"{job['event_key']}:refresh:{parent}", payload=refresh_payload)
        # Source verification is itself durable, so a restart after COMMIT does
        # not lose the check for a restoration concurrent with the deletion.
        verification_payload = {'verification_only': True, 'cause': job['event_key']}
        if activity_proof is not None:
            verification_payload['activity_recovery'] = activity_proof['request']
        enqueue(connection, 'reconcile', job['board_id'], item,
                parent=job.get('parent_id'), key=f"{job['event_key']}:verify",
                payload=verification_payload)
        finish(connection, job, 'processed', {'deleted': item, 'table': table, 'refresh_projects': sorted(parents),
               'evidence_basis': 'activity_log' if activity_proof is not None else 'current_state'})


def process_job(connection, monday, job):
    from . import monday_archive as archive
    if job['payload'].get('operator_policy') is not None:
        raise ReviewRequired('Operator-only receipt; resume with its dedicated CLI, not a lifecycle worker')
    if job['payload'].get('archive_policy') is not None:
        if not archive.enabled() or job['payload']['archive_policy'] != archive.POLICY:
            raise ReviewRequired('Archive job requires enabled archive-capable code')
        archive.require_runtime(connection)
    policy = job['payload'].get('cleanup_policy')
    if policy is not None and (policy != CLEANUP_POLICY or
                               job['payload'].get('refresh_mode') != 'new_enquiry_sum'):
        raise ReviewRequired('Unsupported or inconsistent cleanup policy')
    if job['attempts'] > MAX_ATTEMPTS:
        raise ReviewRequired('Retry limit reached; inspect evidence and requeue this event')
    if job['kind'] == 'refresh':
        if job['payload'].get('refresh_mode') == 'archive_current_values':
            archive.refresh_current_values(connection, monday, job)
            return
        from .monday_lifecycle_refresh import refresh_project
        refresh_project(connection, monday, job)
        return
    table, item = BOARDS[job['board_id']], job['item_id']
    before = deletion_snapshot(connection, table, item)
    ids = {item}
    if table == 'projects':
        ids.update(r['monday_id'] for r in before['subitems'])
    evidence = read_items(monday, ids)
    if policy and item in evidence and evidence[item].get('state') != 'deleted':
        raise ReviewRequired('Reviewed old ID has returned; scoped cleanup cannot restore or refresh it')
    blocked = connection.execute('SELECT blocked FROM public.monday_item_lifecycle '
        'WHERE table_name=%s AND monday_id=%s', (table, item)).fetchone()
    blocked = bool(blocked and blocked['blocked'])
    recovery = job['payload'].get('activity_recovery')
    if recovery and (job['kind'] == 'delete' or item not in evidence):
        from . import monday_lifecycle_activity as activity
        verification = job['kind'] == 'reconcile' and job['payload'].get('verification_only')
        if verification:
            if not blocked or before[table]:
                raise ReviewRequired('Activity verification requires an absent row and an existing deletion marker')
        else:
            activity.require_snapshot(recovery, before)
            if before != job['payload'].get('reviewed_before'):
                raise ReviewRequired('Stored row changed since activity recovery staging; stage again')
        proof = activity.capture(monday, recovery)
        activity.require_proof(proof, job, before, evidence, verification=verification)
        if verification:
            with write_transaction(connection, job):
                current_marker = connection.execute('SELECT blocked FROM public.monday_item_lifecycle '
                    'WHERE table_name=%s AND monday_id=%s', (table, item)).fetchone()
                if read_rows(connection, table, 'monday_id', [item]) or not current_marker or not current_marker['blocked']:
                    raise ValueError('Lifecycle state changed during activity verification')
                audit(connection, job, 'verify_activity_deletion', table, item, None, proof)
                finish(connection, job, 'processed', {'deletion_verified': item, 'evidence_basis': 'activity_log'})
        else:
            apply_deletion(connection, job, before, evidence, activity_proof=proof)
        return
    observed = require_item(evidence, item, table)
    state = observed['state']
    if job['payload'].get('expected_state') and state != job['payload']['expected_state']:
        raise ReviewRequired('Monday state changed since archive staging; stage again')
    if state == 'archived' and archive.enabled():
        archive.archive_item(connection, monday, job, evidence)
        return
    if state == 'deleted':
        if (job['payload'].get('verification_only') and not before[table] and blocked):
            with write_transaction(connection, job):
                current_marker = connection.execute('SELECT blocked FROM public.monday_item_lifecycle '
                    'WHERE table_name=%s AND monday_id=%s', (table, item)).fetchone()
                if read_rows(connection, table, 'monday_id', [item]) or not current_marker or not current_marker['blocked']:
                    raise ValueError('Lifecycle state changed during deletion verification')
                finish(connection, job, 'processed', {'deletion_verified': item})
            return
        apply_deletion(connection, job, before, evidence)
    elif state == 'active':
        if job['kind'] == 'delete' and not blocked:
            with write_transaction(connection, job):
                finish(connection, job, 'ignored', {'reason': 'Current Monday item is active; no deletion'})
            return
        archive_state = archive.state_row(connection, table, item) if archive.enabled() else None
        restoring_archive = bool(archive_state and archive_state['monday_state'] in {'archived', 'deleted'})
        if job['kind'] == 'reconcile' and not blocked and not restoring_archive and not archive.enabled():
            with write_transaction(connection, job):
                finish(connection, job, 'ignored', {'reason': 'Active item has no deletion marker'})
            return
        if (job['kind'] == 'reconcile' and job['payload'].get('cause') == 'periodic_lifecycle_check'
                and archive.enabled() and archive.recheck_active(connection, monday, job, observed, before, archive_state)):
            return
        # Active evidence is required even for a purported restoration webhook.
        # Refresh clears markers and inserts fresh data atomically; no unchecked
        # interval during which stale import jobs can recreate an empty record.
        from .monday_lifecycle_refresh import restore_item
        restore_item(connection, monday, job, observed)
    else:
        raise ReviewRequired(f'Monday API state {state!r}; archive is not a deletion or restoration')


def bounded_monday():
    """The lifecycle Monday client, limited to 200 requests and 10 minutes per pass."""
    from .monday_lifecycle_activity import LifecycleMondayClient

    class BoundedMonday(LifecycleMondayClient):
        def __init__(self):
            super().__init__()
            self.deadline = time.monotonic() + 600
            self.remaining = 200

        def execute_query(self, query, variables=None):
            self.remaining -= 1
            if self.remaining < 0 or time.monotonic() > self.deadline:
                raise ValueError('Lifecycle Monday request/time budget exhausted; retry later')
            return super().execute_query(query, variables)
    return BoundedMonday()


def run_periodic_checks(connection, monday):
    """Run due periodic checks on an idle pass; returns how many items were checked."""
    from . import monday_archive as archive
    if not recheck_days():
        return 0
    checked = 0
    if archive.enabled():
        monitor.update('lifecycle', 'busy', job='periodic_lifecycle_check')
        try:
            checked = archive.periodic_check(connection, monday, limit=archive.PERIODIC_BATCH,
                                             min_batch=archive.PERIODIC_BATCH,
                                             max_wait_seconds=archive.PERIODIC_MAX_WAIT_SECONDS)
        except Exception as exc:
            # Claimed items stay leased for an hour, then fall due again.
            LOG.warning('Periodic lifecycle check failed: %s', type(exc).__name__)
            monitor.update('lifecycle', 'degraded', error=exc)
        else:
            monitor.update('lifecycle', 'idle', success=checked > 0)
    return checked + schedule_rechecks(connection, include_active=False)


def run_once(connection=None, monday=None, *, event_prefixes=None):
    from . import monday_archive as archive
    own = connection is None
    own_monday = monday is None
    connection = connection or connect()
    try:
        job = claim(connection, event_prefixes=event_prefixes) if event_prefixes is not None else claim(connection)
        if not job:
            if event_prefixes is not None:
                return False
            if monday is None and archive.enabled() and recheck_days():
                monday = bounded_monday()
            checked = run_periodic_checks(connection, monday)
            job = claim(connection)
            if not job:
                return checked > 0
        monitor.update('lifecycle', 'busy', job=job['event_key'])
        try:
            monday = monday or bounded_monday()
            process_job(connection, monday, job)
            monitor.update('lifecycle', 'idle', success=True)
        except Exception as exc:
            # Exception class/message only for evidence/logic failures; transport
            # exceptions may contain credential-bearing DSNs or URLs.
            message = str(exc)[:1500] if isinstance(exc, (ReviewRequired, ValueError)) else type(exc).__name__
            status = 'review' if isinstance(exc, ReviewRequired) or job['attempts'] >= MAX_ATTEMPTS else 'retry'
            release(connection, job, status, {'error_type': type(exc).__name__}, error=message)
            LOG.warning('Lifecycle %s for %s: %s', status, job['item_id'], message)
            monitor.update('lifecycle', 'degraded', error=exc)
        return True
    finally:
        if own_monday and monday is not None:
            monday.session.close()
        if own:
            connection.close()


class LifecycleWorker:
    def __init__(self):
        self.task = None
        self.stopping = False
        self.inflight = None

    def start(self):
        if self.task is not None and not self.task.done():
            return
        if self.inflight is not None and not self.inflight.done():
            raise RuntimeError('Lifecycle thread is still running')
        monitor.register('lifecycle', enabled=enabled(), budget=1200)
        if enabled() and (self.task is None or self.task.done()):
            if not os.getenv('SUPABASE_DB_URL'):
                raise RuntimeError('Enabled lifecycle worker requires SUPABASE_DB_URL')
            self.stopping = False
            self.task = asyncio.create_task(self.run(), name='monday-lifecycle')
            monitor.bind('lifecycle', self.task)

    async def run(self):
        while not self.stopping:
            try:
                self.inflight = asyncio.create_task(asyncio.to_thread(run_once))
                worked = await asyncio.shield(self.inflight)
                if not worked:
                    monitor.update('lifecycle', 'idle')
            except Exception as exc:
                LOG.error('Lifecycle worker unavailable: %s', type(exc).__name__)
                monitor.update('lifecycle', 'degraded', error=exc)
                worked = False
            if not worked:
                await asyncio.sleep(5)

    async def stop(self):
        self.stopping = True
        if self.task:
            # Do not cancel/restart an in-flight database thread.
            done, _ = await asyncio.wait([self.task], timeout=10)
            if done:
                await self.task
                monitor.update('lifecycle', 'stopped')


worker = LifecycleWorker()
