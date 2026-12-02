"""Real AWX launch/discovery fault cases; credentials remain only in memory."""

import base64
import concurrent.futures
import datetime as dt
import http.client
import json
import os
from pathlib import Path
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from inspect_environment import KUBE, secret

OUT = Path(os.environ['AWX_EVIDENCE_DIR']).resolve()
OUT.mkdir(parents=True, exist_ok=True)
RUN = 'dst-live-' + dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
EVENTS = OUT / (RUN + '-events.jsonl')
STATE = OUT / (RUN + '-resources.json')
TOKEN = secret('awx-token', 'token')
ADMIN = secret('awx-admin-password', 'password')
LOCK = threading.Lock()
OWNED = []


def emit(event, **data):
    item = {'utc': dt.datetime.now(dt.timezone.utc).isoformat(), 'event': event, **data}
    with LOCK:
        with EVENTS.open('a') as f:
            f.write(json.dumps(item, sort_keys=True) + '\n')
        if event not in ['discovery', 'job_poll']:
            print(json.dumps(item), flush=True)
    return item


def api(path, method='GET', payload=None, admin=False, timeout=35, base='http://127.0.0.1:18052/api/v2/'):
    auth = ('Basic ' + base64.b64encode(('admin:' + ADMIN).encode()).decode()) if admin else 'Bearer ' + TOKEN
    req = urllib.request.Request(base + path, method=method,
        data=None if payload is None else json.dumps(payload).encode(),
        headers={'Authorization': auth, 'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            data = r.read()
            return r.status, json.loads(data) if data else {}
    except urllib.error.HTTPError as e:
        # Response bodies may include parameters; report status only.
        emit('api_error', path=path.split('?')[0], status=e.code)
        raise RuntimeError(f'AWX HTTP {e.code} for {path.split("?")[0]}') from None


def shell(code, timeout=30):
    r = subprocess.run(KUBE + ['exec', 'deploy/awx-web', '-c', 'awx-web', '--', 'awx-manage', 'shell', '-c', code],
        text=True, capture_output=True, timeout=timeout, check=True)
    for line in reversed(r.stdout.splitlines()):
        if line.startswith('DST_RESULT '):
            return json.loads(line[len('DST_RESULT '):])
    raise RuntimeError('No structured AWX observer result')


def db_jobs(template):
    return shell('import json; from awx.main.models import Job; from django.db import connection; '
        'c=connection.cursor(); c.execute("SELECT clock_timestamp()::text,pg_backend_pid(),txid_current()"); '
        f'print("DST_RESULT "+json.dumps({{"db":c.fetchone(),"jobs":list(Job.objects.filter(job_template_id={template}).values("id","status"))}}))')


def clone(suffix, labels):
    status, data = api('job_templates/7/copy/', 'POST', {'name': RUN + '-' + suffix})
    template = data['id']
    OWNED.append(('job_templates', template))
    api(f'job_templates/{template}/', 'PATCH', {'ask_labels_on_launch': labels})
    status, label = api('labels/', 'POST', {'name': RUN + '-' + suffix, 'organization': 1})
    OWNED.append(('labels', label['id']))
    STATE.write_text(json.dumps({'run': RUN, 'owned': OWNED}, indent=2))
    emit('test_setup', case=suffix, template=template, label=label['name'], label_id=label['id'], ask_labels_on_launch=labels)
    return template, label


def discover(label, case, elapsed):
    results = {}
    for principal, admin in [('osac', False), ('admin', True)]:
        status, data = api('jobs/?' + urllib.parse.urlencode({'labels__name': label['name'], 'order_by': 'id', 'page_size': 200}), admin=admin)
        results[principal] = {'http': status, 'ids': [j['id'] for j in data['results']], 'count': data['count'], 'next_page': bool(data['next'])}
    emit('discovery', case=case, elapsed_seconds=round(elapsed, 3), label=label['name'], principals=results)
    return results


def detail(job, case):
    _, data = api(f'jobs/{job}/', admin=True)
    _, labels = api(f'jobs/{job}/labels/', admin=True)
    safe = {k: data.get(k) for k in ['id', 'status', 'created', 'modified', 'started', 'finished', 'job_template', 'project', 'scm_revision', 'execution_environment']}
    safe['labels'] = [{'id': v['id'], 'name': v['name']} for v in labels['results']]
    emit('job_poll', case=case, job=safe)
    return safe


def cancel_and_wait(job, case):
    before = detail(job, case)
    status, allowed = api(f'jobs/{job}/cancel/')
    emit('cancel_capability', case=case, job_id=job, can_cancel=allowed.get('can_cancel'), status_before=before['status'])
    if allowed.get('can_cancel'):
        status, data = api(f'jobs/{job}/cancel/', 'POST', {})
        emit('cancel_ack', case=case, job_id=job, http=status)
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        data = detail(job, case)
        if data['status'] in ['successful', 'failed', 'error', 'canceled']:
            emit('terminal_job', case=case, job=data)
            return
        time.sleep(1)
    raise RuntimeError(f'Test job {job} did not reach terminal state')


class DropResponse(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        payload = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        status, data = api(self.path.lstrip('/'), 'POST', payload)
        self.server.job_id = data['job']
        self.server.status = status
        emit('upstream_launch_response', case='A', http=status, job_id=data['job'], ignored_fields=data.get('ignored_fields'))
        observation = db_jobs(self.server.template)
        emit('separate_db_observer', case='A', observation=observation)
        assert any(j['id'] == data['job'] for j in observation['jobs'])
        self.server.observed.set()
        emit('response_dropped_after_db_visibility', case='A', job_id=data['job'])
        self.close_connection = True
        self.connection.shutdown(socket.SHUT_RDWR)
        self.connection.close()


def main():
    emit('run_start', run=RUN, purpose='Real AWX boundary cases; no deployed OSAC reconfiguration or VM provisioning')
    _, ping = api('ping/')
    principals = {}
    for role, admin in [('osac', False), ('admin', True)]:
        _, me = api('me/', admin=admin)
        principals[role] = {k: me['results'][0][k] for k in ['id', 'username', 'is_superuser']}
    emit('environment', awx_version=ping['version'], principals=principals)

    template, label = clone('label-disabled-control', False)
    status, data = api(f'job_templates/{template}/launch/', 'POST', {'labels': [label['id']]})
    emit('label_disabled_launch', http=status, job_id=data['job'], ignored_fields=data.get('ignored_fields'))
    found = discover(label, 'label-disabled-control', 0)
    emit('label_disabled_detail', job=detail(data['job'], 'label-disabled-control'), discovery=found)
    cancel_and_wait(data['job'], 'label-disabled-control')

    template, label = clone('A-post-commit-drop', True)
    server = ThreadingHTTPServer(('127.0.0.1', 0), DropResponse)
    server.template = template
    server.observed = threading.Event()
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    started = time.monotonic()
    try:
        api(f'job_templates/{template}/launch/', 'POST', {'labels': [label['id']]}, base=f'http://127.0.0.1:{server.server_port}/')
        raise RuntimeError('Response loss was not observed by client')
    except (http.client.RemoteDisconnected, ConnectionError, urllib.error.URLError) as exc:
        emit('launch_client_error', case='A', error_type=type(exc).__name__, elapsed_seconds=round(time.monotonic()-started, 3))
    finally:
        server.shutdown()
        server.server_close()
    assert server.observed.is_set()
    for sample in range(3):
        found = discover(label, 'A', time.monotonic()-started)
        assert all(server.job_id in v['ids'] for v in found.values())
        time.sleep(1)
    cancel_and_wait(server.job_id, 'A')
    emit('case_A_complete', conclusion='Committed labeled job immediately discoverable after real lost response; no hard visibility bound established')

    template, label = clone('B-pre-commit-timeout', True)
    # Lock only this dedicated JobTemplate. Its deferred FK checks/update block
    # the ordinary launch transaction. No schema, global settings or code changes.
    lock_code = ('import json,time; from django.db import transaction,connection; from awx.main.models import JobTemplate; '
        '\nwith transaction.atomic():\n'
        f' JobTemplate.objects.select_for_update().get(pk={template})\n'
        ' c=connection.cursor(); c.execute("SELECT clock_timestamp()::text,pg_backend_pid(),txid_current()")\n'
        ' print("DST_LOCK "+json.dumps(c.fetchone()),flush=True)\n'
        ' time.sleep(180)\n'
        ' print("DST_UNLOCK",flush=True)\n')
    locker = subprocess.Popen(KUBE + ['exec', 'deploy/awx-web', '-c', 'awx-web', '--', 'awx-manage', 'shell', '-c', lock_code], text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    line = locker.stdout.readline().strip()
    if not line.startswith('DST_LOCK '):
        raise RuntimeError('Failed to acquire test-template lock')
    lock_info = json.loads(line[len('DST_LOCK '):])
    locker_pid = lock_info[1]
    emit('template_row_lock_acquired', case='B', template=template, db_time=lock_info[0], backend_pid=locker_pid, transaction_id=lock_info[2], hold_seconds=180)
    started = time.monotonic()
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    future = pool.submit(api, f'job_templates/{template}/launch/', 'POST', {'labels': [label['id']]}, False, 30)
    emit('launch_sent', case='B', template=template, client_timeout_seconds=30)
    timeout_observed = False
    visible = False
    while time.monotonic() - started < 240:
        elapsed = time.monotonic() - started
        found = discover(label, 'B', elapsed)
        obs = shell('import json; from django.db import connection; c=connection.cursor(); '
            f'c.execute("SELECT pid,state,wait_event_type,wait_event,backend_xid::text FROM pg_stat_activity WHERE %s = ANY(pg_blocking_pids(pid))",[{locker_pid}]); '
            'print("DST_RESULT "+json.dumps(c.fetchall()))')
        emit('blocked_launch_db_observation', case='B', elapsed_seconds=round(elapsed, 3), blocked_backends=obs)
        if future.done() and not timeout_observed:
            try:
                future.result()
                raise RuntimeError('Launch did not hit the client timeout')
            except (TimeoutError, socket.timeout) as exc:
                timeout_observed = True
                emit('launch_client_timeout', case='B', elapsed_seconds=round(time.monotonic()-started, 3), error_type=type(exc).__name__)
        if found['osac']['ids']:
            visible = True
            job = found['osac']['ids'][0]
            emit('late_job_discovered', case='B', elapsed_seconds=round(time.monotonic()-started, 3), job_id=job, observation=db_jobs(template))
            cancel_and_wait(job, 'B')
            break
        time.sleep(5)
    locker.wait(timeout=20)
    pool.shutdown(wait=True)
    emit('case_B_complete', client_timeout_observed=timeout_observed, late_job_visible=visible, final_db_observation=db_jobs(template), lock_process_exit=locker.returncode)
    emit('run_complete', run=RUN, state_file=STATE.name, limitation='Dedicated real AWX Demo playbook; no OSAC finalizer or VM-write evidence in these boundary cases')


if __name__ == '__main__':
    main()
