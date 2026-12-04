"""
    Created on 06.06.2018
    :author Tatiana Korchuganova
    A set of views showed errors scattering matrix on different levels of grouping
"""

import logging
from datetime import datetime

from django.http import HttpResponse
from django.shortcuts import redirect

from core.oauth.decorators import login_required
from core.views import initRequest
from core.schedresource.utils import get_pq_clouds
from core.errorsscattering.utils import (
    UNKNOWN_CLOUD, get_cached_response, render_and_cache, get_hours, pop_param, select_tasks,
    task_ids_by_reqid, get_job_counts, add_clouds, site_sort_key, aggregate, column_stats, columns_as_list,
    new_stats, set_color_counts, task_status_counts, add_task_list_keys,
)

_logger = logging.getLogger('bigpandamon')


def _common_data(request, exclude_scouts, exclude_paused):
    return {
        'request': request,
        'viewParams': request.session['viewParams'],
        'requestParams': request.session['requestParams'],
        'scouts': 'exclude' if exclude_scouts else 'include',
        'paused': 'exclude' if exclude_paused else 'include',
        'built': datetime.now().strftime("%H:%M:%S"),
    }


@login_required
def errorsScattering(request):
    """Requests x clouds"""
    valid, response = initRequest(request)
    if not valid:
        return response

    response = get_cached_response(request, 'errorsScattering', 'errorsScattering.html')
    if response is not None:
        return response

    hours = get_hours(request)
    exclude_scouts = pop_param(request, 'scouts') == 'exclude'
    # paused tasks are handled by shifters already, show them only on request (?paused=include)
    exclude_paused = pop_param(request, 'paused') != 'include'

    tasks, time_range = select_tasks(request, hours, exclude_paused=exclude_paused)
    status_by_task = {t['jeditaskid']: t['status'] for t in tasks}
    ids_by_reqid = task_ids_by_reqid(tasks)

    rows = get_job_counts(list(status_by_task.keys()), time_range, exclude_scouts=exclude_scouts)

    pq_clouds = get_pq_clouds()
    clouds = sorted(set(pq_clouds.values()))
    add_clouds(rows, pq_clouds)

    reqerrors = []
    for reqid, entry in aggregate(rows, 'reqid', 'cloud', skip_columns={UNKNOWN_CLOUD}).items():
        # only requests with failures are shown
        if entry['totalstats']['failedc'] == 0:
            continue
        reqentry = {
            'reqid': reqid,
            'totalstats': set_color_counts(entry['totalstats'], [t['percent'] for t in entry['tasks'].values()]),
            'tasks': entry['tasks'],
            'taskstatuses': task_status_counts(entry['tasks'].keys(), status_by_task),
        }
        for cloud in clouds:
            cstats = entry['columns'].get(cloud) or new_stats()
            if cstats['allc'] == 0:
                cstats['percent'] = -1
            reqentry[cloud] = cstats
        reqerrors.append(reqentry)

    add_task_list_keys(request, reqerrors, ids_by_reqid)

    data = _common_data(request, exclude_scouts, exclude_paused)
    data.update({
        'clouds': clouds,
        'columnstats': column_stats(rows, 'cloud', clouds, with_colors=True),
        'reqerrors': sorted(reqerrors, key=lambda x: x['totalstats']['percent']),
    })
    return render_and_cache(request, 'errorsScattering', 'errorsScattering.html', data)


@login_required
def errorsScatteringDetailed(request, cloud, reqid):
    """
    cloud=X, reqid=Y        -> tasks x sites
    cloud=ALL, reqid=Y      -> tasks x clouds (tasks x sites with view=queues)
    cloud=X|ALL, reqid=ALL  -> requests x sites (ALL/ALL only with view=queues)
    """
    valid, response = initRequest(request)
    if not valid:
        return response

    response = get_cached_response(request, 'errorsScatteringDetailed', 'errorsScatteringDetailed.html')
    if response is not None:
        return response

    pq_clouds = get_pq_clouds()
    clouds = sorted(set(pq_clouds.values()))
    site_key = site_sort_key(pq_clouds)

    grouping = []
    if not cloud:
        return HttpResponse("No cloud supplied", content_type='text/html')
    elif cloud == 'ALL':
        grouping.append('reqid')
    elif cloud not in clouds:
        return HttpResponse("The provided cloud name does not exist", content_type='text/html')

    if not reqid:
        return HttpResponse("No request ID supplied", content_type='text/html')
    elif reqid == 'ALL':
        grouping.append('cloud')
    else:
        try:
            reqid = int(reqid)
        except ValueError:
            return HttpResponse("The provided request ID is not valid", content_type='text/html')

    view = 'queues' if request.session['requestParams'].get('view') == 'queues' else None
    if len(grouping) == 2 and view != 'queues':
        return redirect('/errorsscat/')

    hours = get_hours(request)
    exclude_scouts = pop_param(request, 'scouts') == 'exclude'
    # paused tasks are handled by shifters already, show them only on request (?paused=include)
    exclude_paused = pop_param(request, 'paused') != 'include'

    tasks, time_range = select_tasks(
        request, hours, reqid=None if reqid == 'ALL' else reqid, exclude_paused=exclude_paused)
    if reqid != 'ALL':
        request.session['requestParams']['reqid'] = reqid
    sites = None
    if cloud != 'ALL':
        request.session['requestParams']['region'] = cloud
        sites = [site for site, site_cloud in pq_clouds.items() if site_cloud == cloud]

    status_by_task = {t['jeditaskid']: t['status'] for t in tasks}
    ids_by_reqid = task_ids_by_reqid(tasks)

    rows = get_job_counts(list(status_by_task.keys()), time_range, exclude_scouts=exclude_scouts, sites=sites)
    add_clouds(rows, pq_clouds)

    computing_sites = []
    tasks_errors = []
    req_errors = []

    if not grouping or (grouping == ['reqid'] and view == 'queues'):
        # tasks x sites
        computing_sites = sorted({r['computingsite'] for r in rows}, key=site_key)
        for jeditaskid, entry in aggregate(rows, 'jeditaskid', 'computingsite').items():
            tasks_errors.append({
                'jeditaskid': jeditaskid,
                'status': status_by_task.get(jeditaskid),
                'totalstats': entry['totalstats'],
                'columns': columns_as_list(entry['columns'], computing_sites),
            })
        columnstats = column_stats(rows, 'computingsite', computing_sites)

    elif grouping == ['reqid']:
        # tasks x clouds
        for jeditaskid, entry in aggregate(rows, 'jeditaskid', 'cloud', skip_columns={UNKNOWN_CLOUD}).items():
            tasks_errors.append({
                'jeditaskid': jeditaskid,
                'status': status_by_task.get(jeditaskid),
                'totalstats': entry['totalstats'],
                'columns': {c: entry['columns'].get(c) or new_stats() for c in clouds},
            })
        columnstats = column_stats(rows, 'cloud', clouds, with_colors=True)

    else:
        # requests x sites
        computing_sites = sorted({r['computingsite'] for r in rows}, key=site_key)
        for rid, entry in aggregate(rows, 'reqid', 'computingsite').items():
            req_errors.append({
                'reqid': rid,
                'totalstats': set_color_counts(entry['totalstats'], [t['percent'] for t in entry['tasks'].values()]),
                'tasks': entry['tasks'],
                'taskstatuses': task_status_counts(entry['tasks'].keys(), status_by_task),
                'columns': columns_as_list(entry['columns'], computing_sites),
            })
        add_task_list_keys(request, req_errors, ids_by_reqid)
        columnstats = column_stats(rows, 'computingsite', computing_sites)

    tasks_errors.sort(key=lambda x: x['totalstats']['percent'])
    req_errors.sort(key=lambda x: x['totalstats']['percent'])

    data = _common_data(request, exclude_scouts, exclude_paused)
    data.update({
        'cloud': cloud,
        'reqid': reqid,
        'grouping': grouping,
        'view': view,
        'computingSites': computing_sites,
        'clouds': clouds,
        'columnstats': columnstats,
        'taskserrors': tasks_errors,
        'reqerrors': req_errors,
        'nrows': max(len(tasks_errors), len(req_errors)),
    })
    return render_and_cache(request, 'errorsScatteringDetailed', 'errorsScatteringDetailed.html', data)