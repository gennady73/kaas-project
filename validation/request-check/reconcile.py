#!/usr/bin/env python3
"""Check a smoke client log against the expected records. Offline only.

Adapted from kaas-demo/tests/dev-smoke/reconcile.py (run 2026-11-23). The checks are the same:
every expected record attempted once, acknowledged, received with the right size and checksum at
the acknowledged location, no duplicates, offsets committed, clean end, Job completed in time.
What changed: record count, topic count and deadlines come from cases.json instead of being fixed
at 16 / 4 / 300 s, and the xk6 path is dropped (the Java client is the supported client).
"""
import argparse
import collections
import datetime
import hashlib
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import read_json, write_json  # noqa: E402
from prepare_cases import value_chunks  # noqa: E402

MARK = 'SMOKE_EVENT '


def parse_events(text):
    import json
    return [json.loads(line[len(MARK):]) for line in text.splitlines() if line.startswith(MARK)]


def reconcile(plan, log_text, observation):
    expected = {r['id']: r for r in plan['records']}
    topics = {r['topic'] for r in expected.values()}
    limit_s = plan['client_wall_clock_limit_seconds']
    errors = []

    def need(ok, msg):
        if not ok:
            errors.append(msg)

    try:
        events = parse_events(log_text)
    except ValueError:
        events, _ = [], errors.append('malformed SMOKE_EVENT line')
    need(len(expected) > 0, 'no expected records')
    need(all(e.get('run_id') == plan['run_id'] for e in events), 'event from another run')
    for r in expected.values():
        digest = hashlib.sha256()
        for chunk in value_chunks(plan['seed'], r['topic'], r['sequence'], r['value_bytes']):
            digest.update(chunk)
        need(digest.hexdigest() == r['sha256'], 'expected checksum not reproducible: ' + r['id'])

    acks, received, attempts = {}, collections.defaultdict(list), collections.Counter()
    for e in events:
        if e.get('type') not in ('attempt', 'acknowledged', 'received'):
            continue
        r = expected.get(e.get('id'))
        need(r is not None, 'unexpected record ID')
        if not r:
            continue
        for k in ('topic', 'value_bytes', 'sha256'):
            need(e.get(k) == r[k], f"{e['type']} {k} mismatch: {r['id']}")
        if e['type'] == 'attempt':
            attempts[e['id']] += 1
        elif e['type'] == 'acknowledged':
            need(e['id'] not in acks, 'duplicate acknowledgement: ' + e['id'])
            acks[e['id']] = e
        else:
            need(e.get('group') == r['consumer_group'], 'consumer group mismatch: ' + r['id'])
            need(e.get('valid') is True, 'client flagged invalid receipt: ' + r['id'])
            received[e['id']].append(e)
    need(set(acks) == set(expected), 'missing acknowledgements')
    need(set(received) == set(expected), 'missing deliveries')
    need(set(attempts) == set(expected) and all(n == 1 for n in attempts.values()),
         'expected exactly one send attempt per record')
    for key, receipts in received.items():
        ack = acks.get(key, {})
        for rec in receipts:
            need(all(rec.get(k) == ack.get(k) for k in ('topic', 'partition', 'offset')),
                 'acknowledged and received location differ: ' + key)
    duplicates = sum(len(v) - 1 for v in received.values())
    need(duplicates == 0, 'duplicate deliveries')

    starts = [e for e in events if e.get('type') == 'start']
    ends = [e for e in events if e.get('type') == 'end']
    need(len(starts) == 1 and len(ends) == 1, 'missing or duplicate start/end event')
    end = ends[0] if ends else {}
    need(not any(e.get('type') == 'error' for e in events), 'client error event')
    need(end.get('status') == 'PASS' and end.get('clean_shutdown') is True, 'no clean PASS marker')
    need(isinstance(end.get('elapsed_ms'), int) and end['elapsed_ms'] < (limit_s - 15) * 1000, 'client deadline exceeded')
    committed = {e.get('topic') for e in events if e.get('type') == 'offsets_committed'}
    need(committed == topics, 'offset commit confirmation missing for some topics')

    job = observation.get('job', {})
    status = job.get('status', {})
    need(status.get('succeeded') == 1, 'Job did not succeed')
    need(any(c.get('type') == 'Complete' and c.get('status') == 'True' for c in status.get('conditions', [])), 'Job not Complete')
    pods = observation.get('pods', [])
    need(len(pods) == 1, 'expected exactly one Pod')
    wall = None
    if len(pods) == 1:
        state = pods[0]['status']['containerStatuses'][0]['state'].get('terminated', {})
        need(state.get('exitCode') == 0, 'container exit code not 0')
        if state.get('finishedAt') and status.get('startTime'):
            parse = lambda s: datetime.datetime.fromisoformat(s.replace('Z', '+00:00'))  # noqa: E731
            wall = (parse(state['finishedAt']) - parse(status['startTime'])).total_seconds()
    need(wall is not None and wall < limit_s, f'Job did not finish within {limit_s} s')

    ack_times = [e.get('at_ms') for e in acks.values() if isinstance(e.get('at_ms'), int)]
    recv_times = [r[0].get('at_ms') for r in received.values() if isinstance(r[0].get('at_ms'), int)]
    catch_up_ms = (max(recv_times) - max(ack_times)) if ack_times and recv_times and len(recv_times) == len(expected) else None
    return {
        'status': 'PASS' if not errors else 'FAIL',
        'run_id': plan['run_id'],
        'expected': len(expected),
        'acknowledged': len(acks),
        'received': len(received),
        'duplicates': duplicates,
        'max_value_bytes_sent': max((expected[k]['value_bytes'] for k in acks), default=0),
        'original_value_bytes': sum(r['value_bytes'] for r in expected.values()),
        'acks_all': bool(starts) and starts[0].get('acks') == 'all',
        'offsets_committed_all_topics': committed == topics,
        'catch_up_ms': None if catch_up_ms is None else max(0, catch_up_ms),
        'client_elapsed_ms': end.get('elapsed_ms'),
        'job_seconds': wall,
        'errors': errors,
    }


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--cases', type=Path, required=True)
    p.add_argument('--log', type=Path, required=True)
    p.add_argument('--observation', type=Path, required=True, help='JSON with the Job and its Pods (oc get -o json)')
    p.add_argument('--output', type=Path, required=True)
    a = p.parse_args()
    result = reconcile(read_json(a.cases), a.log.read_text(), read_json(a.observation))
    result['evidence_sha256'] = {f.name: hashlib.sha256(f.read_bytes()).hexdigest() for f in (a.cases, a.log, a.observation)}
    write_json(a.output, result)
    print(f"delivery {result['status']}: {result['received']}/{result['expected']} received, {len(result['errors'])} errors")
    raise SystemExit(0 if result['status'] == 'PASS' else 1)


if __name__ == '__main__':
    main()
