"""Creation of invalidation requests, with deduplication against earlier requests.

A name is left out of a new request only when earlier requests already cover the work
the new one asks for (dmwm/CMSRucio#1083):

* Coverage is per catalog. A dbs-only request does not cover a later global request,
  which also needs Rucio, and a request for one RSE does not cover another RSE.
* Only rows whose work is done or on its way count. Failed rows do not: their files
  can be submitted again (or retried from their request page).
* The duplicate check and the insert run under one lock, so concurrent or repeated
  uploads of the same work create a single request. The later upload is told which
  request already covers it.
"""
import logging
import threading
from contextlib import contextmanager

from django.db import connection, transaction

from .models import FileInvalidationRequests

# Rows in these statuses mean the work is done or will be done.
COVERING_STATUSES = ('waiting_approval', 'approved', 'queued', 'in_progress', 'success')

# Request modes, and the labels the log processor gives successful file rows.
_CATALOGS = {
    'global': {'dbs', 'rucio'},
    'dbs-only': {'dbs'},
    'dbs_only': {'dbs'},
    'rucio-only': {'rucio'},
    'rucio_only': {'rucio'},
}

LOCK_NAME = 'fi_manager.request_creation'
LOCK_TIMEOUT_SECONDS = 60
_local_lock = threading.Lock()


class RequestCreationBusy(Exception):
    """The creation lock could not be taken in time."""


def work_items(mode, rse=None, global_invalidate_last_replicas=False):
    """What a request in `mode` does, as a set of items."""
    if mode == 'local':
        items = {f'rse:{rse}'}
        if global_invalidate_last_replicas:
            items.add('last-replicas')
        return items
    return set(_CATALOGS.get(mode, ()))


def is_covered(needed, done):
    """True if the work in `done` includes all of `needed`."""
    for item in needed:
        if item in done:
            continue
        if item.startswith('rse:') and 'rucio' in done:
            continue  # every replica was declared bad, at every RSE
        if item == 'last-replicas' and 'dbs' in done:
            continue  # the file is already invalid in DBS
        return False
    return True


@contextmanager
def request_creation_lock():
    """Serialise request creation across server processes (MySQL named lock) or, on
    other databases (local testing), across threads of this process."""
    if connection.vendor != 'mysql':
        if not _local_lock.acquire(timeout=LOCK_TIMEOUT_SECONDS):
            raise RequestCreationBusy()
        try:
            yield
        finally:
            _local_lock.release()
        return

    with connection.cursor() as cursor:
        cursor.execute('SELECT GET_LOCK(%s, %s)', [LOCK_NAME, LOCK_TIMEOUT_SECONDS])
        if cursor.fetchone()[0] != 1:
            raise RequestCreationBusy()
    try:
        yield
    finally:
        with connection.cursor() as cursor:
            cursor.execute('SELECT RELEASE_LOCK(%s)', [LOCK_NAME])


def find_covering_requests(names, needed):
    """{name: (request_id, status)} for the names whose needed work earlier requests cover."""
    done = {}
    latest = {}
    rows = (FileInvalidationRequests.objects
            .filter(file_name__in=names, dry_run=False, status__in=COVERING_STATUSES)
            .order_by('id')
            .values('file_name', 'request_id', 'status', 'mode', 'rse', 'global_invalidate_last_replicas'))
    for row in rows:
        name = row['file_name']
        done.setdefault(name, set()).update(
            work_items(row['mode'], row['rse'], row['global_invalidate_last_replicas']))
        latest[name] = (row['request_id'], row['status'])
    return {name: latest[name] for name in done if is_covered(needed, done[name])}


def create_request(names, request_id, *, status, mode, dry_run, reason, rse, global_invalidate_last_replicas,
                   request_user):
    """
    Insert the rows of a new request, leaving out names that earlier requests cover.
    Returns (number of rows created, {skipped name: (covering request_id, status)}).
    """
    needed = work_items(mode, rse, global_invalidate_last_replicas)
    names = list(dict.fromkeys(names))  # one row per name, in submission order
    with request_creation_lock():
        with transaction.atomic():  # committed before the lock is released
            covered = find_covering_requests(names, needed)
            records = [FileInvalidationRequests(
                request_id=request_id, file_name=name, status=status, mode=mode, dry_run=dry_run, reason=reason,
                global_invalidate_last_replicas=global_invalidate_last_replicas, request_user=request_user, rse=rse)
                for name in names if name not in covered]
            FileInvalidationRequests.objects.bulk_create(records, batch_size=200)
    if covered:
        logging.info(f'Request {request_id}: {len(covered)} of {len(names)} entries are already covered by '
                     f'{len({rid for rid, _ in covered.values()})} earlier request(s).')
    return len(records), covered
