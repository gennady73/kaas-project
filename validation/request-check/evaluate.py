#!/usr/bin/env python3
"""Decide a tenant request from its evidence record. Offline only; the same record always gives the same verdict.

  evaluate.py --record record.json          full decision after a check run
  evaluate.py --request request.yaml        request limits only, before any run

Verdicts and exit codes:
  APPROVE       0  every check passed
  REJECT        1  at least one check failed
  INCONCLUSIVE  2  nothing failed, but evidence is missing or malformed; run again, never approve
"""
import argparse
import hashlib
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import read_json, read_request  # noqa: E402

PASS, FAIL, MISSING = 'PASS', 'FAIL', 'MISSING'
EXIT = {'APPROVE': 0, 'REJECT': 1, 'INCONCLUSIVE': 2}


def _missing(*values):
    return any(v is None for v in values)


def check_request(req, limits):
    """Limits the platform cannot meet. A FAIL here rejects the request without a run."""
    out = {}
    size, rate, quota = req.get('max_message_bytes'), req.get('expected_peak_bytes_per_second'), req.get('producer_quota_bytes_per_second')
    if _missing(size, rate, quota, req.get('partitions'), req.get('retention_hours')):
        return {'request': MISSING + ': request needs partitions, retention_hours, maximum_value_bytes, '
                                     'expected_peak_bytes_per_second and quotas.producer_bytes_per_second'}
    problems = []
    if size > limits['broker_max_message_bytes']:
        problems.append(f"message size {size} B is above the broker limit {limits['broker_max_message_bytes']} B")
    if rate > quota:
        problems.append(f'expected peak {rate} B/s is above the requested producer quota {quota} B/s')
    if quota > limits['max_producer_quota_bytes_per_second']:
        problems.append(f"producer quota {quota} B/s is above the platform maximum {limits['max_producer_quota_bytes_per_second']} B/s")
    consumer = req.get('consumer_quota_bytes_per_second')
    if consumer is not None and consumer > limits['max_consumer_quota_bytes_per_second']:
        problems.append(f"consumer quota {consumer} B/s is above the platform maximum {limits['max_consumer_quota_bytes_per_second']} B/s")
    if req['partitions'] > limits['max_partitions'] or req['partitions'] < 1:
        problems.append(f"{req['partitions']} partitions is outside 1..{limits['max_partitions']}")
    if req['retention_hours'] > limits['max_retention_hours']:
        problems.append(f"retention {req['retention_hours']} h is above the service limit {limits['max_retention_hours']} h")
    out['request'] = FAIL + ': ' + '; '.join(problems) if problems else PASS
    return out


def check_run(record, c):
    req, run, d, rate, pl = record['request'], record['run'], record['delivery'], record['rate'], record['platform']
    out = {}

    # Delivery: every acknowledged record received once, with the right size and checksum.
    if _missing(d.get('status')):
        out['delivery'] = MISSING
    elif d['status'] == 'PASS' and not d.get('errors'):
        out['delivery'] = PASS
    else:
        out['delivery'] = f"{FAIL}: {d.get('received')}/{d.get('expected')} received; " + '; '.join((d.get('errors') or [])[:3])

    # Durability: acks=all, enough in-sync replicas, topic Ready.
    if _missing(d.get('acks_all'), pl.get('isr_min'), pl.get('topic_ready')):
        out['durability'] = MISSING
    elif d['acks_all'] and pl['isr_min'] >= c['min_in_sync_replicas'] and pl['topic_ready']:
        out['durability'] = PASS
    else:
        out['durability'] = f"{FAIL}: acks_all={d['acks_all']}, isr_min={pl['isr_min']}, topic_ready={pl['topic_ready']}"

    # Size: the largest requested message went through.
    if _missing(d.get('max_value_bytes_sent'), req.get('max_message_bytes')):
        out['size'] = MISSING
    elif d['max_value_bytes_sent'] >= req['max_message_bytes']:
        out['size'] = PASS
    else:
        out['size'] = f"{FAIL}: largest sent {d['max_value_bytes_sent']} B, requested {req['max_message_bytes']} B"

    # Rate: the expected peak was held under the requested quota without throttling.
    expected, quota = req.get('expected_peak_bytes_per_second'), req.get('producer_quota_bytes_per_second')
    if _missing(rate.get('achieved_rate_bytes_per_s'), rate.get('producer_throttle_ms_max'), expected, quota,
                run.get('client_producer_quota_bytes_per_second')):
        out['rate'] = MISSING
    elif run['client_producer_quota_bytes_per_second'] != quota:
        out['rate'] = (f"{MISSING}: test client quota {run['client_producer_quota_bytes_per_second']} B/s "
                       f'differs from requested {quota} B/s, so the run does not test the request')
    elif (rate['achieved_rate_bytes_per_s'] >= c['rate_min_fraction_of_expected'] * expected
          and rate['producer_throttle_ms_max'] <= c['max_producer_throttle_ms']):
        out['rate'] = PASS
    else:
        out['rate'] = (f"{FAIL}: achieved {rate['achieved_rate_bytes_per_s']} B/s of expected {expected} B/s, "
                       f"producer throttled up to {rate['producer_throttle_ms_max']} ms")

    # Catch-up: consumers drained the backlog.
    if _missing(pl.get('lag_at_end'), pl.get('lag_zero_after_s')):
        out['catch_up'] = MISSING
    elif pl['lag_at_end'] == 0 and pl['lag_zero_after_s'] <= c['max_seconds_to_zero_lag']:
        out['catch_up'] = PASS
    else:
        out['catch_up'] = f"{FAIL}: lag at end {pl['lag_at_end']}, reached zero after {pl['lag_zero_after_s']} s"

    # Health: the run did not disturb the cluster.
    if _missing(pl.get('broker_restarts_delta'), pl.get('under_replicated_max')):
        out['health'] = MISSING
    elif (pl['broker_restarts_delta'] <= c['max_broker_restarts']
          and pl['under_replicated_max'] <= c['max_under_replicated_partitions']):
        out['health'] = PASS
    else:
        out['health'] = f"{FAIL}: broker restarts {pl['broker_restarts_delta']}, under-replicated up to {pl['under_replicated_max']}"
    return out


def verdict(checks):
    states = [v.split(':')[0] for v in checks.values()]
    if FAIL in states:
        return 'REJECT'
    if MISSING in states or not states:
        return 'INCONCLUSIVE'
    return 'APPROVE'


def evaluate_record(record, config):
    if not isinstance(record, dict) or record.get('schema') != 'request-evidence/v1':
        return {'verdict': 'INCONCLUSIVE', 'checks': {'record': MISSING + ': not a request-evidence/v1 record'}}
    try:
        checks = check_request(record['request'], config['platform_limits'])
        checks.update(check_run(record, config['checks']))
    except (KeyError, TypeError, AttributeError) as err:
        return {'verdict': 'INCONCLUSIVE', 'checks': {'record': f'{MISSING}: malformed record ({err!r})'}}
    return {'verdict': verdict(checks), 'run_id': record['run'].get('run_id'), 'checks': checks}


def main():
    here = Path(__file__).resolve().parent
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    src = p.add_mutually_exclusive_group(required=True)
    src.add_argument('--record', type=Path)
    src.add_argument('--request', type=Path)
    p.add_argument('--checks', type=Path, default=here / 'checks.json')
    a = p.parse_args()
    config = read_json(a.checks)
    if a.request:
        checks = check_request(read_request(a.request), config['platform_limits'])
        state = checks['request'].split(':')[0]
        result = {'verdict': {'PASS': 'READY_TO_TEST', 'FAIL': 'REJECT', 'MISSING': 'INCONCLUSIVE'}[state], 'checks': checks}
        print(json.dumps(result, indent=2))
        raise SystemExit({'READY_TO_TEST': 0, 'REJECT': 1, 'INCONCLUSIVE': 2}[result['verdict']])
    try:
        record = read_json(a.record)
    except ValueError as err:
        record = None
        print(f'malformed record: {err}', file=sys.stderr)
    result = evaluate_record(record, config)
    result['record_sha256'] = hashlib.sha256(a.record.read_bytes()).hexdigest()
    result['checks_sha256'] = hashlib.sha256(a.checks.read_bytes()).hexdigest()
    print(json.dumps(result, indent=2))
    raise SystemExit(EXIT[result['verdict']])


if __name__ == '__main__':
    main()
