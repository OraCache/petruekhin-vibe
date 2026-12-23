"""Fail closed on stale telemetry or incomplete local diagnostics."""
import base64
import json
from pathlib import Path
import re
import sys
import time

import requests

TEMPO = 'http://127.0.0.1:19300/api/datasources/proxy/uid/tempo/api/'
PYRO = 'http://127.0.0.1:19340/querier.v1.QuerierService/'
SERVICES = ('api-gateway', 'storage-node')


def require(ok, message):
    if not ok:
        raise ValueError(message)


def spans(doc):
    for batch in doc.get('batches', []):
        attrs = {a['key']: a['value'].get('stringValue') for a in batch['resource']['attributes']}
        for scope in batch.get('scopeSpans', []):
            for span in scope.get('spans', []):
                yield attrs.get('service.name'), attrs.get('service.instance.id'), span


def profile_ok(doc):
    graph = doc.get('flamegraph', {})
    return len(graph.get('names', [])) > 1 and int(graph.get('total', 0)) > 0


def post(path, body):
    r = requests.post(PYRO + path, json=body, timeout=10)
    r.raise_for_status()
    return r.json()


def check_trace(doc, gateway, tid):
    trace_id = base64.b64encode(bytes.fromhex(tid)).decode()
    rows = [(s, host, span) for s, host, span in spans(doc)
            if span.get('traceId') == trace_id and span.get('spanId')
            and span.get('status', {}).get('code') != 'STATUS_CODE_ERROR']
    incoming = {span['spanId'] for s, host, span in rows if s == 'api-gateway' and host == gateway
                and span.get('name') == 'gateway.v1.CacheGateway/Get' and span.get('kind') == 'SPAN_KIND_SERVER'}
    requests = {span['spanId'] for s, host, span in rows if s == 'api-gateway' and host == gateway
                and span.get('name') == 'bidi.request' and span.get('kind') == 'SPAN_KIND_CLIENT'
                and span.get('parentSpanId') in incoming}
    require(any(s == 'storage-node' and span.get('name') == 'bidi.handle'
                and span.get('kind') == 'SPAN_KIND_SERVER' and span.get('parentSpanId') in requests
                for s, _, span in rows), 'missing linked GET/bidi.request/bidi.handle: '+gateway)


def live(root, start):
    ids = dict(re.findall(r'probe gateway=(\S+) trace=([0-9a-f]{32})', (root/'telecheck.log').read_text()))
    expected = {f'gw{i}-{r}' for i in ('',2,3,4,5) for r in 'ab'}
    require(set(ids) == expected and len(set(ids.values())) == 10, 'missing probe IDs')
    out = root/'probes'
    out.mkdir(exist_ok=True)
    deadline = time.monotonic() + 90
    while True:
        try:
            for host, tid in list(ids.items()):
                r = requests.get(TEMPO+'traces/'+tid, headers={'Accept':'application/json'}, timeout=5)
                r.raise_for_status()
                check_trace(r.json(), host, tid)
                (out/(tid+'.json')).write_bytes(r.content)
                del ids[host]
            cpu = next((t['ID'] for t in post('ProfileTypes', {}).get('profileTypes', []) if t['sampleType']=='cpu'), None)
            require(cpu, 'missing CPU profile type')
            for svc in SERVICES:
                doc = post('SelectMergeStacktraces', dict(profileTypeID=cpu, labelSelector='{service_name="'+svc+'"}',
                            start=start*1000, end=int(time.time()*1000), maxNodes=100))
                require(profile_ok(doc), 'no new CPU stacks: '+svc)
                (out/(svc+'.json')).write_text(json.dumps(doc))
            print('Verified 10 fresh Gateway GETs linked to bidi requests and Storage handlers, and fresh CPU profiles for both services')
            return
        except (ValueError, requests.RequestException) as exc:
            if time.monotonic() >= deadline:
                raise
            print('Waiting for telemetry:', exc, flush=True)
            time.sleep(4)


def archive(root):
    errors = []
    # Keep historical archives readable, but never accept a missing or mixed window.
    labels = [line.split()[0] for line in (root/'windows').read_text().splitlines() if line.strip()]
    require(labels in (['bidi10', 'bidi20'], ['unary10', 'unary20']), 'unexpected windows: '+str(labels))
    for label in labels:
        d = root/label
        for svc in SERVICES:
            for kind in ('cpu', 'alloc_space', 'inuse_space'):
                if not any(profile_ok(json.loads(f.read_text())) for f in d.glob(f'{svc}-*-{kind}.json')):
                    errors.append(f'{label} {svc}: missing {kind}')
        # Tempo search may omit leading zeros. Preserve the manifest ID and verify the actual span IDs.
        saved = set()
        for f in d.glob('*.json'):
            if not re.fullmatch('[a-f0-9]{1,32}', f.stem):
                continue
            ids = {base64.b64decode(span['traceId'], validate=True).hex()
                   for _, _, span in spans(json.loads(f.read_text()))}
            if ids == {f.stem.zfill(32)} and int(f.stem, 16):
                saved.add(f.stem)
        manifest = d/'requested.txt'
        requested = set(manifest.read_text().split()) if manifest.exists() else set()
        print(label, 'traces with spans:', len(saved), 'missing:', len(requested-saved))
        if not requested or requested-saved:
            errors.append(label+': missing trace manifest or bodies')
    if not any(f.stat().st_size for f in (root/'data/wal').glob('[0-9]*')):
        errors.append('missing Prometheus WAL')
    for log in (root/'obs').glob('*.log'):
        for tid in re.findall(r'flight trigger.*?traceID[^a-f0-9]+([a-f0-9]{32})', log.read_text()):
            path = root/f'flight-{tid}.json'
            if not path.exists() or not next(spans(json.loads(path.read_text())), None):
                errors.append('missing flight-linked trace: '+tid)
    require(not errors, '; '.join(errors))


if __name__ == '__main__':
    root = Path(sys.argv[2])
    if sys.argv[1] == 'live':
        live(root, int(sys.argv[3]))
    elif sys.argv[1] == 'archive':
        archive(root)
    else:
        raise SystemExit('expected live or archive')
