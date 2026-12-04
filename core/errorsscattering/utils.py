"""
    Shared helpers for the errors scattering matrix views.

    Data flow used by both views:
      select_tasks()      -> prod tasks that are active or changed state within the time window
      get_job_counts()    -> finished/failed job counts per (computingsite, reqid, jeditaskid)
      add_clouds()        -> attach cloud to each row
      aggregate()         -> nested sums per row key (reqid or jeditaskid) and column key (cloud or site)
      column_stats()      -> per column totals for the matrix footer
"""

import json
import logging
from datetime import datetime

from django.conf import settings
from django.db import connection
from django.db.models import Q
from django.shortcuts import render
from django.utils.cache import patch_response_headers

from core.libs.cache import getCacheEntry, setCacheEntry, setCacheData
from core.libs.DateEncoder import DateEncoder
from core.libs.exlib import dictfetchall, get_tmp_table_name, insert_to_temp_table
from core.pandajob.models import JediTasks
from core.views import setupView

_logger = logging.getLogger('bigpandamon')

CACHE_LIFETIME = 60 * 20
TASK_LIMIT = 100000
DEFAULT_HOURS = 8
STATS_PARAMS = ('percent', 'finishedc', 'failedc', 'allc')
SUCCESS_RATE_INTERVALS = {'green': (80, 100), 'yellow': (50, 79), 'red': (0, 49)}
ACTIVE_TASK_SUPERSTATUSES = ('submitting', 'running')
UNKNOWN_CLOUD = ''
DB_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS'


def get_cached_response(request, cache_key, template):
    """Rendered response from cache, or None."""
    data = getCacheEntry(request, cache_key)
    if data is None:
        return None
    data = json.loads(data)
    data['request'] = request
    return _render(request, template, data)


def render_and_cache(request, cache_key, template, data):
    setCacheEntry(request, cache_key, json.dumps(data, cls=DateEncoder), CACHE_LIFETIME)
    return _render(request, template, data)


def _render(request, template, data):
    response = render(request, template, data, content_type='text/html')
    patch_response_headers(response, cache_timeout=request.session['max_age_minutes'] * 60)
    return response


def get_hours(request, default=DEFAULT_HOURS):
    try:
        return int(request.session['requestParams'].get('hours', default))
    except (TypeError, ValueError):
        return default


def pop_param(request, name):
    """
    Remove a view-specific parameter (e.g. scouts, paused) from requestParams so setupView does not
    treat it as a task filter, and return its value.
    """
    return request.session['requestParams'].pop(name, None)


# ---------------------------------------------------------------- data selection

def select_tasks(request, hours, reqid=None, exclude_paused=True):
    """
    Prod tasks to show in the matrix: active ones (whatever their modificationtime) plus any task
    that changed state within the time window, so tasks that finished, failed or broke after
    failing in the window are still counted.
    Paused tasks are excluded by default, as shifters already take care of them.
    :return: (list of {jeditaskid, reqid, status}, time_range [start, end])
    """
    query, wildcard_extension, _ = setupView(
        request, hours=hours, limit=9999999, querytype='task', wildCardExt=True)
    time_range = query.pop('modificationtime__castdate__range')
    query['tasktype'] = 'prod'
    if reqid is not None:
        query['reqid'] = reqid

    active_superstatuses = ACTIVE_TASK_SUPERSTATUSES if exclude_paused else ACTIVE_TASK_SUPERSTATUSES + ('paused',)
    is_active = Q(superstatus__in=active_superstatuses)
    changed_in_window = Q(modificationtime__castdate__range=time_range)
    tasks_qs = JediTasks.objects.filter(**query).filter(is_active | changed_in_window)
    if exclude_paused:
        tasks_qs = tasks_qs.exclude(status='paused').exclude(superstatus='paused')

    tasks = list(tasks_qs.extra(where=[wildcard_extension])[:TASK_LIMIT].values('jeditaskid', 'reqid', 'status'))
    _logger.debug(f'{len(tasks)} tasks found')
    return tasks, time_range


def task_ids_by_reqid(tasks):
    result = {}
    for t in tasks:
        result.setdefault(t['reqid'], []).append(t['jeditaskid'])
    return result


def _as_db_str(value):
    return value.strftime('%Y-%m-%d %H:%M:%S') if isinstance(value, datetime) else str(value)


def get_job_counts(task_ids, time_range, exclude_scouts=False, sites=None):
    """
    Finished/failed job counts per (computingsite, reqid, jeditaskid) for the given tasks, for jobs
    with modificationtime in time_range (the same time field as the errors page).
    Rows of jobsarchived4 and the archive are merged on pandaid, so a job present in both is counted once.
    :return: list of dicts with lower-case keys: computingsite, reqid, jeditaskid, finishedc, failedc, allc
    """
    if not task_ids:
        return []

    tmp_table = get_tmp_table_name()
    transaction_key = insert_to_temp_table(task_ids)

    conditions = [
        f'jeditaskid in (select id from {tmp_table} where transactionkey = %s)',
        'jeditaskid != reqid',
        "jobstatus in ('finished', 'failed')",
        f"modificationtime >= to_date(%s, '{DB_DATE_FORMAT}')",
        f"modificationtime <= to_date(%s, '{DB_DATE_FORMAT}')",
    ]
    params = [transaction_key, _as_db_str(time_range[0]), _as_db_str(time_range[1])]
    if exclude_scouts:
        # specialhandling is often NULL, and NULL NOT LIKE ... is not true, so NULLs must be kept explicitly
        conditions.append("(specialhandling is null or specialhandling not like '%%sj')")
    if sites is not None:
        if len(sites) == 0:
            return []
        conditions.append(f"computingsite in ({', '.join(['%s'] * len(sites))})")
        params.extend(sites)
    where = ' and '.join(conditions)

    sql = f"""
        select sum(case when jobstatus = 'failed' then 1 else 0 end) as failedc,
               sum(case when jobstatus = 'finished' then 1 else 0 end) as finishedc,
               count(*) as allc,
               computingsite, reqid, jeditaskid
        from (
            select pandaid, jobstatus, computingsite, reqid, jeditaskid
              from {settings.DB_SCHEMA_PANDA}.jobsarchived4 where {where}
            union all
            select pandaid, jobstatus, computingsite, reqid, jeditaskid
              from {settings.DB_SCHEMA_PANDA_ARCH}.jobsarchived where {where}
        ) j
        group by computingsite, reqid, jeditaskid
    """
    with connection.cursor() as cursor:
        cursor.execute(sql, params + params)
        rows = dictfetchall(cursor)
    # Oracle returns upper-case column names, PostgreSQL lower-case
    return [{k.lower(): v for k, v in row.items()} for row in rows]


def add_clouds(rows, pq_clouds):
    """Set row['cloud']; queues missing from the mapping get UNKNOWN_CLOUD and are logged."""
    unknown = set()
    for row in rows:
        row['cloud'] = pq_clouds.get(row['computingsite'], UNKNOWN_CLOUD)
        if row['cloud'] == UNKNOWN_CLOUD:
            unknown.add(row['computingsite'])
    if unknown:
        _logger.warning(f'Queues without cloud (counted in totals, not in cloud columns): {sorted(unknown)}')
    return rows


def site_sort_key(pq_clouds):
    """Sort key ordering queues by cloud, then name; queues without cloud go last."""
    ordered = sorted(pq_clouds.items(), key=lambda kv: (kv[1], kv[0]))
    order = {site: i for i, (site, _) in enumerate(ordered)}
    return lambda site: (order.get(site, len(order)), site)


def success_pct(finishedc, allc):
    """Rounded down, so any failure keeps a cell below 100 and the number matches its colour bucket."""
    return int(finishedc * 100 / allc) if allc > 0 else 0


def new_stats():
    return dict.fromkeys(STATS_PARAMS, 0)


def add_counts(stats, row):
    stats['finishedc'] += row['finishedc']
    stats['failedc'] += row['failedc']
    stats['allc'] += row['allc']


def set_percent(stats):
    stats['percent'] = success_pct(stats['finishedc'], stats['allc'])
    return stats


def set_color_counts(stats, percents):
    """Number of items (tasks or sites) per success-rate colour, plus the minimum percent."""
    for color, (low, high) in SUCCESS_RATE_INTERVALS.items():
        stats[color + 'c'] = sum(1 for p in percents if low <= p <= high)
    stats['minpercent'] = min(percents) if percents else 100
    return stats


def aggregate(rows, row_key, column_key, skip_columns=()):
    """
    :return: {row value: {'totalstats': stats, 'columns': {column value: stats}, 'tasks': {jeditaskid: stats}}}
    Rows whose column value is in skip_columns still count in totalstats and tasks.
    """
    table = {}
    for row in rows:
        entry = table.setdefault(row[row_key], {'totalstats': new_stats(), 'columns': {}, 'tasks': {}})
        add_counts(entry['totalstats'], row)
        add_counts(entry['tasks'].setdefault(row['jeditaskid'], new_stats()), row)
        if row[column_key] not in skip_columns:
            add_counts(entry['columns'].setdefault(row[column_key], new_stats()), row)

    for entry in table.values():
        set_percent(entry['totalstats'])
        for stats in list(entry['columns'].values()) + list(entry['tasks'].values()):
            set_percent(stats)
    return table


def column_stats(rows, column_key, columns, with_colors=False):
    """Per column totals; with_colors adds site colour counts and minpercent per column."""
    stats = {str(c): new_stats() for c in columns}
    sites_per_column = {}
    for row in rows:
        column = row[column_key]
        if column not in stats:
            continue
        add_counts(stats[column], row)
        if with_colors:
            add_counts(sites_per_column.setdefault(column, {}).setdefault(row['computingsite'], new_stats()), row)

    for column, cstats in stats.items():
        set_percent(cstats)
        if with_colors:
            set_color_counts(
                cstats, [success_pct(s['finishedc'], s['allc']) for s in sites_per_column.get(column, {}).values()])
    return stats


def columns_as_list(columns, names):
    """Zero-filled list of column stats in the given order, each with its 'computingsite' name."""
    return [dict(columns.get(name) or new_stats(), computingsite=name) for name in names]


def task_status_counts(task_ids, status_by_task):
    counts = {}
    for task_id in task_ids:
        status = status_by_task.get(task_id, 'unknown')
        counts[status] = counts.get(status, 0) + 1
    return counts


def add_task_list_keys(request, entries, ids_by_reqid):
    """Cache the task list of each request so the links to the job list show the same tasks."""
    for entry in entries:
        ids = ids_by_reqid.get(entry['reqid'])
        if ids:
            entry['tk'] = setCacheData(request, lifetime=CACHE_LIFETIME, jeditaskid=','.join(str(i) for i in ids))
