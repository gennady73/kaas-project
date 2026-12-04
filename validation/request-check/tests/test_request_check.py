"""Offline tests for the request check. Run from the repository root:

    python3 -m unittest discover -s validation/request-check/tests -v
"""
import copy
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(HERE))
import build_record  # noqa: E402
import evaluate  # noqa: E402
import prepare_cases  # noqa: E402
import reconcile  # noqa: E402
from common import normalize_request, read_json  # noqa: E402

CONFIG = read_json(HERE / 'checks.json')
RECORD = read_json(HERE / 'samples' / 'record.example.json')
REQUEST = normalize_request(read_json(HERE / 'samples' / 'request.example.json'))


def with_change(path, value):
    record = copy.deepcopy(RECORD)
    target = record
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = value
    return record


class Evaluator(unittest.TestCase):
    def verdict(self, record):
        return evaluate.evaluate_record(record, CONFIG)

    def test_sample_record_is_approved(self):
        result = self.verdict(RECORD)
        self.assertEqual(result['verdict'], 'APPROVE', result)
        self.assertEqual(set(result['checks']), {'request', 'delivery', 'durability', 'size', 'rate', 'catch_up', 'health'})

    def test_each_failed_check_rejects(self):
        cases = {
            'delivery': (('delivery', 'status'), 'FAIL'),
            'durability': (('platform', 'isr_min'), 1),
            'size': (('delivery', 'max_value_bytes_sent'), 524288),
            'rate': (('rate', 'producer_throttle_ms_max'), 840.0),
            'catch_up': (('platform', 'lag_at_end'), 12),
            'health': (('platform', 'broker_restarts_delta'), 1),
            'request': (('request', 'max_message_bytes'), 4194304),
        }
        for name, (path, value) in cases.items():
            with self.subTest(check=name):
                result = self.verdict(with_change(path, value))
                self.assertEqual(result['verdict'], 'REJECT', result)
                self.assertTrue(result['checks'][name].startswith('FAIL'), result['checks'][name])

    def test_slow_rate_rejects(self):
        result = self.verdict(with_change(('rate', 'achieved_rate_bytes_per_s'), 21000))
        self.assertEqual(result['verdict'], 'REJECT')

    def test_missing_evidence_is_inconclusive_never_approve(self):
        for path in (('platform', 'lag_at_end'), ('rate', 'producer_throttle_ms_max'), ('delivery', 'status'),
                     ('platform', 'isr_min'), ('run', 'client_producer_quota_bytes_per_second')):
            with self.subTest(field='.'.join(path)):
                self.assertEqual(self.verdict(with_change(path, None))['verdict'], 'INCONCLUSIVE')

    def test_wrong_test_quota_is_inconclusive(self):
        result = self.verdict(with_change(('run', 'client_producer_quota_bytes_per_second'), 10485760))
        self.assertEqual(result['verdict'], 'INCONCLUSIVE')

    def test_fail_wins_over_missing(self):
        record = with_change(('platform', 'lag_at_end'), None)
        record['delivery']['status'] = 'FAIL'
        self.assertEqual(self.verdict(record)['verdict'], 'REJECT')

    def test_malformed_records_are_never_approved(self):
        for bad in (None, {}, {'schema': 'other'}, {'schema': 'request-evidence/v1'},
                    {**RECORD, 'platform': 'oops'}, {**RECORD, 'delivery': None}):
            with self.subTest(record=str(bad)[:40]):
                self.assertNotEqual(self.verdict(bad)['verdict'], 'APPROVE')

    def test_request_over_quota_rejected_before_run(self):
        req = dict(REQUEST, expected_peak_bytes_per_second=131072)
        self.assertTrue(evaluate.check_request(req, CONFIG['platform_limits'])['request'].startswith('FAIL'))

    def test_request_with_placeholders_is_missing(self):
        req = dict(REQUEST, expected_peak_bytes_per_second=None)
        self.assertTrue(evaluate.check_request(req, CONFIG['platform_limits'])['request'].startswith('MISSING'))

    def test_cli_exit_codes(self):
        with tempfile.TemporaryDirectory() as tmp:
            rec = Path(tmp) / 'r.json'
            for record, code in ((RECORD, 0), (with_change(('platform', 'lag_at_end'), 5), 1),
                                 (with_change(('platform', 'lag_at_end'), None), 2)):
                rec.write_text(json.dumps(record))
                run = subprocess.run([sys.executable, str(HERE / 'evaluate.py'), '--record', str(rec)], capture_output=True)
                self.assertEqual(run.returncode, code, run.stdout)
            rec.write_text('{"schema": "request-evidence/v1", "schema": "x"}')
            run = subprocess.run([sys.executable, str(HERE / 'evaluate.py'), '--record', str(rec)], capture_output=True)
            self.assertEqual(run.returncode, 2)


def synthetic_run(cases, drop_receipt=None, duplicate=None):
    """A smoke client log and Job observation in the format Smoke.java and oc produce."""
    run = cases['run_id']
    clock = iter(range(1_000_000, 10_000_000, 100))
    ev = lambda t, **f: 'SMOKE_EVENT ' + json.dumps({'type': t, 'run_id': run, 'at_ms': next(clock), **f})  # noqa: E731
    lines = [ev('start', record_count=len(cases['records']), acks='all')]
    offsets = {}
    for r in cases['records']:
        off = offsets.get(r['topic'], 0)
        offsets[r['topic']] = off + 1
        common = dict(id=r['id'], topic=r['topic'], value_bytes=r['value_bytes'], sha256=r['sha256'])
        lines.append(ev('attempt', attempt=1, **common))
        lines.append(ev('acknowledged', partition=0, offset=off, **common))
        if r['id'] != drop_receipt:
            receipt = ev('received', group=r['consumer_group'], partition=0, offset=off, valid=True, **common)
            lines.append(receipt)
            if r['id'] == duplicate:
                lines.append(receipt)
    for t in sorted({r['topic'] for r in cases['records']}):
        lines.append(ev('offsets_committed', topic=t))
    lines.append(ev('end', status='PASS', clean_shutdown=True, elapsed_ms=120000))
    observation = {'job': {'status': {'succeeded': 1, 'startTime': '2026-12-05T10:10:00Z',
                                      'conditions': [{'type': 'Complete', 'status': 'True'}]}},
                   'pods': [{'status': {'containerStatuses': [{'state': {'terminated': {
                       'exitCode': 0, 'finishedAt': '2026-12-05T10:12:05Z'}}}]}}]}
    return '\n'.join(lines) + '\n', observation


class SmokeCases(unittest.TestCase):
    def setUp(self):
        self.cases = prepare_cases.prepare(REQUEST, CONFIG['platform_limits'], 'req-c-test', 7)

    def test_largest_requested_size_is_always_sent(self):
        self.assertEqual(self.cases['max_value_bytes'], REQUEST['max_message_bytes'])
        self.assertEqual(len(self.cases['records']), 16)

    def test_sizes_follow_the_request(self):
        small = prepare_cases.prepare(dict(REQUEST, max_message_bytes=2000), CONFIG['platform_limits'], 'req-small', 7)
        self.assertEqual(sorted({r['value_bytes'] for r in small['records']}), [1000, 1024, 2000])

    def test_oversize_request_is_refused_before_a_run(self):
        with self.assertRaises(ValueError):
            prepare_cases.prepare(dict(REQUEST, max_message_bytes=4194304), CONFIG['platform_limits'], 'req-big', 7)

    def test_tsv_matches_cases(self):
        rows = prepare_cases.to_tsv(self.cases).splitlines()
        self.assertEqual(len(rows), 16)
        self.assertEqual(rows[0].split('\t')[2], self.cases['records'][0]['id'])

    def test_clean_run_passes(self):
        log, obs = synthetic_run(self.cases)
        result = reconcile.reconcile(self.cases, log, obs)
        self.assertEqual(result['status'], 'PASS', result['errors'])
        self.assertEqual(result['max_value_bytes_sent'], REQUEST['max_message_bytes'])

    def test_lost_record_fails(self):
        log, obs = synthetic_run(self.cases, drop_receipt=self.cases['records'][5]['id'])
        result = reconcile.reconcile(self.cases, log, obs)
        self.assertEqual(result['status'], 'FAIL')
        self.assertIn('missing deliveries', result['errors'])

    def test_duplicate_fails(self):
        log, obs = synthetic_run(self.cases, duplicate=self.cases['records'][0]['id'])
        self.assertEqual(reconcile.reconcile(self.cases, log, obs)['status'], 'FAIL')

    def test_corrupted_payload_fails(self):
        log, obs = synthetic_run(self.cases)
        log = log.replace(self.cases['records'][3]['sha256'], '0' * 64, 2)
        self.assertEqual(reconcile.reconcile(self.cases, log, obs)['status'], 'FAIL')

    def test_failed_job_fails(self):
        log, obs = synthetic_run(self.cases)
        obs['pods'][0]['status']['containerStatuses'][0]['state']['terminated']['exitCode'] = 1
        self.assertEqual(reconcile.reconcile(self.cases, log, obs)['status'], 'FAIL')


PERF = """\
3 records sent, 0.6 records/sec (0.60 MB/sec), 52.0 ms avg latency, 80.0 ms max latency.
9 records sent, 0.031373 records/sec (0.03 MB/sec), 41.20 ms avg latency, 140.00 ms max latency, 35 ms 50th, 120 ms 95th, 120 ms 99th, 140 ms 99.9th.

Metric Name                                                                          Value
producer-metrics:produce-throttle-time-avg:{client-id=perf-producer-client}         : 0.000
producer-metrics:produce-throttle-time-max:{client-id=perf-producer-client}         : 0.000
"""


class Record(unittest.TestCase):
    def test_perf_output_is_parsed(self):
        rate = build_record.parse_perf(PERF)
        self.assertEqual(rate['records_sent'], 9)
        self.assertEqual(rate['producer_throttle_ms_max'], 0.0)
        self.assertEqual(rate['achieved_rate_bytes_per_s'], round(0.03 * 1024 * 1024))

    def test_unparsable_perf_output_is_missing(self):
        self.assertIsNone(build_record.parse_perf('error: timeout')['achieved_rate_bytes_per_s'])

    def test_end_to_end_record_from_synthetic_run(self):
        cases = prepare_cases.prepare(REQUEST, CONFIG['platform_limits'], 'req-c-e2e', 11)
        log, obs = synthetic_run(cases)
        delivery = reconcile.reconcile(cases, log, obs)
        run = dict(RECORD['run'], run_id='req-c-e2e')
        record = build_record.build(REQUEST, run, delivery, PERF.replace('0.03 MB/sec', '0.033 MB/sec'),
                                    RECORD['platform'])
        self.assertEqual(evaluate.evaluate_record(record, CONFIG)['verdict'], 'APPROVE')
        record = build_record.build(REQUEST, run, delivery, 'no output', RECORD['platform'])
        self.assertEqual(evaluate.evaluate_record(record, CONFIG)['verdict'], 'INCONCLUSIVE')

    def test_lag_comes_from_the_smoke_client(self):
        cases = prepare_cases.prepare(REQUEST, CONFIG['platform_limits'], 'req-c-lag', 11)
        log, obs = synthetic_run(cases)
        delivery = reconcile.reconcile(cases, log, obs)
        platform = {k: v for k, v in RECORD['platform'].items() if k not in ('lag_at_end', 'lag_zero_after_s')}
        record = build_record.build(REQUEST, RECORD['run'], delivery, PERF, platform)
        self.assertEqual(record['platform']['lag_at_end'], 0)
        self.assertIsNotNone(record['platform']['lag_zero_after_s'])
        self.assertLess(record['platform']['lag_zero_after_s'], 60)


if __name__ == '__main__':
    unittest.main()
