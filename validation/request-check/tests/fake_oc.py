#!/usr/bin/env python3
"""A stand-in for `oc` that lets run_check.py run end to end offline. State lives in $FAKE_OC_STATE."""
import json
import os
import sys
from pathlib import Path

import yaml

state_file = Path(os.environ['FAKE_OC_STATE'])
state = json.loads(state_file.read_text()) if state_file.exists() else {'applied': [], 'patches': [], 'quotas': None, 'gen': 1, 'deleted': []}
args = sys.argv[1:]


def save():
    state_file.write_text(json.dumps(state))


def out(obj):
    print(json.dumps(obj))


def broker(n):
    return {'metadata': {'name': f'kaas-dev-dual-role-{n}', 'uid': f'u{n}'},
            'spec': {'containers': [{'image': 'registry.redhat.io/amq-streams/kafka-42-rhel9@sha256:abc'}]},
            'status': {'containerStatuses': [{'restartCount': 7}]}}


def smoke_log():
    cm = next(d for d in state['applied'] if d['kind'] == 'ConfigMap')
    run = cm['metadata']['labels']['kaas.example.com/run-id']
    lines, t = [], 1000
    def ev(kind, **f):
        nonlocal t
        t += 50
        lines.append('SMOKE_EVENT ' + json.dumps({'type': kind, 'run_id': run, 'at_ms': t, **f}))
    rows = [r.split('\t') for r in cm['data']['cases.tsv'].splitlines()]
    ev('start', record_count=len(rows), acks='all')
    offsets = {}
    for topic, seq, rid, group, size, sha in rows:
        off = offsets.setdefault(topic, 0); offsets[topic] += 1
        c = dict(id=rid, topic=topic, value_bytes=int(size), sha256=sha)
        ev('attempt', attempt=1, **c); ev('acknowledged', partition=0, offset=off, **c)
        ev('received', group=group, partition=0, offset=off, valid=True, **c)
    for topic in sorted(offsets):
        ev('offsets_committed', topic=topic)
    for topic in sorted(offsets):
        ev('replicas', topic=topic, partition=0, replicas=2, isr=2)
    ev('end', status='PASS', clean_shutdown=True, elapsed_ms=60000)
    return '\n'.join(lines) + '\n'


PERF = ('PERF_BEGIN\n3840 records sent, 32.0 records/sec (0.03 MB/sec), 12.0 ms avg latency, 90.0 ms max latency, '
        '9 ms 50th, 30 ms 95th, 60 ms 99th, 90 ms 99.9th.\n'
        'producer-metrics:produce-throttle-time-max:{client-id=x}  : 0.000\nPERF_END exit=0\n')

verb = args[0]
if verb in ('apply', 'create'):
    for doc in yaml.safe_load_all(sys.stdin.read()):
        # The runner's account cannot read Secrets in the run namespace, so a Secret must be created, never applied.
        assert (doc['kind'] == 'Secret') == (verb == 'create'), f'{verb} {doc["kind"]}'
        if doc['kind'] == 'Secret':
            assert set(doc['data']) == {'password', 'ca.crt'}
            doc = {'kind': 'Secret', 'metadata': doc['metadata']}  # never keep the value
        state['applied'].append(doc)
elif verb == 'patch':
    patch = json.loads(args[args.index('-p') + 1])
    state['patches'].append(patch)
    state['quotas'] = patch['spec']['quotas']
    state['gen'] += 1
elif verb == 'delete':
    state['deleted'].append(args[1:3])
elif verb == 'logs':
    print(smoke_log() if args[1].endswith('-smoke') else PERF, end='')
elif verb == 'get':
    kind, rest = args[1], args[2:]
    if kind == 'pods' and any('strimzi.io/name=' in a for a in rest):
        out({'items': [broker(n) for n in range(3)]})
    elif kind == 'pods':
        out({'items': [{'status': {'containerStatuses': [{'state': {'terminated': {'exitCode': 0, 'finishedAt': '2026-12-05T10:11:30Z'}}}]}}]})
    elif kind == 'kafkauser':
        spec = {'authentication': {'type': 'scram-sha-512'}}
        if state['quotas']:
            spec['quotas'] = state['quotas']
        out({'metadata': {'generation': state['gen']}, 'spec': spec,
             'status': {'observedGeneration': state['gen'], 'conditions': [{'type': 'Ready', 'status': 'True'}]}})
    elif kind == 'secret':
        out({'data': {'password': 'c2VjcmV0', 'ca.crt': 'Y2E='}})
    elif kind == 'job':
        out({'status': {'succeeded': 1, 'startTime': '2026-12-05T10:10:00Z', 'conditions': [{'type': 'Complete', 'status': 'True'}]}})
    elif kind == 'kafkatopic':
        out({'metadata': {'name': rest[0]}, 'status': {'conditions': [{'type': 'Ready', 'status': 'True'}]}})
    else:
        sys.exit(f'fake oc: unknown get {kind}')
else:
    sys.exit(f'fake oc: unknown verb {verb}')
save()
