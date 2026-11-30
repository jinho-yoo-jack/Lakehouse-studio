#!/usr/bin/env python3
"""Real loopback API + Spark smoke. Only generated samples; no RDB/S3 writes.
Creates and removes its own UUID-scoped failure fixtures. Requires sample seed.
"""
import argparse
import copy
import json
import socket
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path
from typing import Any

parser = argparse.ArgumentParser()
parser.add_argument('--base-url', default='http://127.0.0.1:8787')
parser.add_argument('--output')
args = parser.parse_args()
base = args.base_url.rstrip('/')
if urllib.parse.urlparse(base).hostname not in {'127.0.0.1', 'localhost', '::1'}:
    raise SystemExit('This smoke is restricted to a loopback test service.')

def api(method: str, path: str, body: Any = None, expected: int = 200) -> Any:
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(base + '/api' + path, data=data, method=method,
                                     headers={'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            status, raw = response.status, response.read()
    except urllib.error.HTTPError as error:
        status, raw = error.code, error.read()
    payload = json.loads(raw) if raw else None
    assert status == expected, (method, path, status, expected, payload)
    if status != 204:
        assert isinstance(payload, (dict, list)), 'Expected an object/array JSON response'
    return payload

def completed(run_id: str) -> dict[str, Any]:
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        run = api('GET', '/runs/' + run_id)
        if run['finishedAt'] is not None:
            return run
        time.sleep(0.1)
    raise AssertionError('Run did not finish before smoke deadline: ' + run_id)

checks = []
assert api('GET', '/health')['status'] == 'ok'
workflow = api('GET', '/workflows/spark-preview')
key = 'smoke-' + uuid.uuid4().hex
request = {'workflowId': workflow['id'], 'revision': workflow['revision'], 'idempotencyKey': key, 'confirmWrites': False}
started = api('POST', '/runs', request, 202)
run = completed(started['id'])
assert run['status'] == 'succeeded', run
assert run['result']['preview']['columns'] == ['record_count', 'id_sum']
expected_rows = [[len(range(500, 1000)), sum(range(500, 1000))]]
assert run['result']['preview']['rows'] == expected_rows, run['result']
assert api('POST', '/runs', request, 202)['id'] == run['id']
assert api('GET', '/runs/' + run['id'])['result'] == run['result']
checks += ['real_spark_result', 'idempotent_run_request', 'run_result_readback']

invalid = copy.deepcopy(workflow)
invalid['edges'].append({'id': 'cycle-smoke', 'source': 'preview', 'target': 'range'})
assert api('POST', '/validate', invalid)['valid'] is False
api('POST', '/compile', invalid, 422)
checks.append('cyclic_graph_rejected')

write_workflow = api('GET', '/workflows/orders-to-iceberg')
blocked = api('POST', '/runs', {'workflowId': write_workflow['id'], 'revision': write_workflow['revision'], 'idempotencyKey': 'write-guard-' + uuid.uuid4().hex, 'confirmWrites': False}, 409)
assert blocked['error'] == 'write_confirmation_required'
checks.append('unconfirmed_external_write_rejected')

fixture_id = 'smoke-unreachable-' + uuid.uuid4().hex
with socket.socket() as listener:
    listener.bind(('127.0.0.1', 0))
    closed_port = listener.getsockname()[1]
connection = {'id': fixture_id, 'name': '연결 실패 테스트 전용', 'kind': 'spark', 'endpoint': f'sc://127.0.0.1:{closed_port}', 'config': {}, 'secretRefs': {}}
failure_workflow = copy.deepcopy(workflow)
failure_workflow.update(id=fixture_id, name='연결 실패 회귀 테스트', revision=0)
failure_workflow['settings']['sparkConnectionId'] = fixture_id
connection_created = workflow_created = False
failed_run: dict[str, Any] | None = None
try:
    api('POST', '/connections', connection, 201)
    connection_created = True
    saved = api('POST', '/workflows', failure_workflow, 201)
    workflow_created = True
    failed_start = api('POST', '/runs', {'workflowId': fixture_id, 'revision': saved['revision'], 'idempotencyKey': fixture_id, 'confirmWrites': False}, 202)
    failed_run = completed(failed_start['id'])
    assert failed_run['status'] == 'failed', failed_run
    assert failed_run['error'] and any(e['status'] == 'failed' for e in failed_run['events'])
    checks.append('unreachable_spark_failed_not_simulated')
finally:
    if workflow_created:
        api('DELETE', '/workflows/' + fixture_id, expected=204)
    if connection_created:
        api('DELETE', '/connections/' + fixture_id, expected=204)

assert failed_run is not None
report = {'scope': 'real loopback HTTP API and Spark-generated sample; no external storage writes', 'checks': checks, 'check_count': len(checks), 'spark_run_id': run['id'], 'actual_preview': run['result']['preview'], 'failure_run_id': failed_run['id'], 'failure_status': failed_run['status'], 'passed': True}
if args.output:
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
print(json.dumps(report, ensure_ascii=False, indent=2))
