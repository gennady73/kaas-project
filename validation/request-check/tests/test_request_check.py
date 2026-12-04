"""Offline tests for the request check. Run from the repository root:

    python3 -m unittest discover -s validation/request-check/tests -v
"""
import copy
import json
import os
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
    for t in sorted({r['topic'] for r in cases['records']}):
        lines.append(ev('replicas', topic=t, partition=0, replicas=2, isr=2))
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



class JobAndPlatform(unittest.TestCase):
    def test_job_templates_render_to_valid_manifests(self):
        import yaml
        import run_check
        cases = prepare_cases.prepare(REQUEST, CONFIG['platform_limits'], 'req-c-tpl', 3)
        smoke = run_check.render(HERE / 'job' / 'smoke-job.yaml', RUN_ID='req-c-tpl', NAMESPACE='kaas-demo', SEED=3,
                                 KAFKA_IMAGE='img@sha256:x', KAFKA_USER='kaas-smoke-client', BOOTSTRAP='b:9093',
                                 SMOKE_JAVA=run_check.indent((HERE / 'Smoke.java').read_text()),
                                 CASES_TSV=run_check.indent(prepare_cases.to_tsv(cases)))
        docs = list(yaml.safe_load_all(smoke))
        self.assertEqual([d['kind'] for d in docs], ['ConfigMap', 'Job'])
        self.assertEqual(docs[0]['data']['Smoke.java'], (HERE / 'Smoke.java').read_text().rstrip('\n') + '\n')
        self.assertEqual(docs[0]['data']['cases.tsv'], prepare_cases.to_tsv(cases))
        pod = docs[1]['spec']['template']
        self.assertEqual(pod['metadata']['labels']['kaas.example.com/r2-component'], 'client')
        self.assertFalse(pod['spec']['automountServiceAccountToken'])
        perf = run_check.render(HERE / 'job' / 'perf-job.yaml', RUN_ID='req-c-tpl', NAMESPACE='kaas-demo',
                                KAFKA_IMAGE='img', KAFKA_USER='kaas-smoke-client', BOOTSTRAP='b:9093',
                                PERF_TOPIC='kaas-dev-smoke-01', PERF_RECORDS=3840, PERF_RECORD_SIZE=1024,
                                PERF_RECORDS_PER_SECOND=32, PERF_DEADLINE=240)
        job = yaml.safe_load(perf)
        script = job['spec']['template']['spec']['containers'][0]['args'][0]
        self.assertIn('--throughput 32', script)
        self.assertIn('"$(cat /credentials/password)"', script)

    def test_platform_facts(self):
        import collect_platform
        def pod(n, uid, r):
            return {'metadata': {'name': n, 'uid': uid}, 'status': {'containerStatuses': [{'restartCount': r}]}}
        before = {'items': [pod('b0', 'u0', 7), pod('b1', 'u1', 8), pod('b2', 'u2', 7)]}
        self.assertEqual(collect_platform.restart_delta(before, before), 0)
        self.assertEqual(collect_platform.restart_delta(before, {'items': [pod('b0', 'u0', 8), pod('b1', 'u1', 8), pod('b2', 'u2', 7)]}), 1)
        self.assertEqual(collect_platform.restart_delta(before, {'items': [pod('b0', 'new', 0), pod('b1', 'u1', 8), pod('b2', 'u2', 7)]}), 1)
        def ready(n):
            return {'metadata': {'name': n}, 'status': {'conditions': [{'type': 'Ready', 'status': 'True'}]}}
        self.assertTrue(collect_platform.topics_ready({'items': [ready(t) for t in collect_platform.SMOKE_TOPICS]}))
        self.assertIsNone(collect_platform.topics_ready({'items': [ready('kaas-dev-smoke-01')]}))
        cases = prepare_cases.prepare(REQUEST, CONFIG['platform_limits'], 'req-c-rep', 3)
        log, _ = synthetic_run(cases)
        self.assertEqual(collect_platform.replicas(log), (2, 0))
        self.assertEqual(collect_platform.replicas(log.replace('"isr": 2', '"isr": 1', 1)), (1, 1))
        self.assertEqual(collect_platform.replicas(''), (None, None))



class Driver(unittest.TestCase):
    """run_check.py end to end against a fake oc: no cluster needed."""

    def test_full_run_approves_restores_quota_and_deletes_secret(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            fake = HERE / 'tests' / 'fake_oc.py'
            if sys.platform == 'win32':
                oc = tmp / 'oc.cmd'
                oc.write_text(f'@"{sys.executable}" "{fake}" %*\r\n')
            else:
                oc = tmp / 'oc'
                oc.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{fake}" "$@"\n')
                oc.chmod(0o755)
            env = dict(__import__('os').environ, FAKE_OC_STATE=str(tmp / 'state.json'))
            run = subprocess.run([sys.executable, str(HERE / 'run_check.py'), '--request', str(HERE / 'samples' / 'request.example.json'),
                                  '--run-id', 'req-c-fake', '--seed', '5', '--out', str(tmp / 'out'), '--oc', str(oc)],
                                 capture_output=True, text=True, env=env)
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            verdict = json.loads((tmp / 'out' / 'verdict.json').read_text())
            self.assertEqual(verdict['verdict'], 'APPROVE', verdict)
            state = json.loads((tmp / 'state.json').read_text())
            self.assertEqual(state['patches'][0], {'spec': {'quotas': {'producerByteRate': 65536, 'consumerByteRate': 262144}}})
            self.assertEqual(state['patches'][-1], {'spec': {'quotas': None}})
            self.assertIn(['secret', 'kaas-request-check-req-c-fake'], state['deleted'])
            self.assertIn(['configmap', 'kaas-request-check-req-c-fake'], state['deleted'])
            self.assertEqual(json.loads((tmp / 'out' / 'record.json').read_text())['platform']['isr_min'], 2)
            self.assertNotIn('c2VjcmV0', run.stdout + run.stderr)
            self.assertNotIn('c2VjcmV0', ''.join(f.read_text() for f in (tmp / 'out').iterdir()))

    def test_request_over_limits_never_touches_the_cluster(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            req = json.loads((HERE / 'samples' / 'request.example.json').read_text())
            req['stream']['maximum_value_bytes'] = 4194304
            (tmp / 'req.json').write_text(json.dumps(req))
            run = subprocess.run([sys.executable, str(HERE / 'run_check.py'), '--request', str(tmp / 'req.json'),
                                  '--run-id', 'req-big', '--out', str(tmp / 'out'), '--oc', '/nonexistent/oc'],
                                 capture_output=True, text=True)
            self.assertEqual(run.returncode, 1, run.stdout + run.stderr)
            self.assertIn('broker limit', run.stdout)


class GitHubSide(unittest.TestCase):
    """runner/gh_check.py: which PRs the in-cluster runner accepts, and how a verdict becomes a commit status."""

    def setUp(self):
        sys.path.insert(0, str(HERE / 'runner'))
        import gh_check
        self.gh = gh_check
        self.sha = 'a' * 40

    def fake_api(self, files, content=b'tenant: c\n', state='open'):
        import base64
        def call(path, method='GET', body=None):
            if path.endswith('/pulls/7'):
                return {'state': state, 'head': {'sha': self.sha}}
            if '/files' in path:
                return [{'filename': f, 'status': 'added'} for f in files]
            if '/contents/' in path:
                self.assertIn(f'ref={self.sha}', path)
                return {'type': 'file', 'encoding': 'base64', 'size': len(content),
                        'content': base64.b64encode(content).decode()}
            raise AssertionError(path)
        self.gh.call = call

    def test_reads_only_the_request_file_at_the_head_commit(self):
        self.fake_api(['tenants/c/request.yaml'])
        with tempfile.TemporaryDirectory() as tmp:
            sha, path = self.gh.resolve('o/r', 7, f'{tmp}/request.yaml')
            self.assertEqual((sha, path), (self.sha, 'tenants/c/request.yaml'))
            self.assertEqual(Path(tmp, 'request.yaml').read_bytes(), b'tenant: c\n')

    def test_refuses_prs_that_change_anything_else(self):
        for files in (['tenants/c/request.yaml', 'validation/request-check/run_check.py'],
                      ['.github/workflows/request-check.yml'], ['tenants/../x/request.yaml'], []):
            self.fake_api(files)
            with self.assertRaises(SystemExit, msg=files):
                self.gh.resolve('o/r', 7, os.devnull)

    def test_refuses_closed_prs(self):
        self.fake_api(['tenants/c/request.yaml'], state='closed')
        with self.assertRaises(SystemExit):
            self.gh.resolve('o/r', 7, os.devnull)

    def test_verdict_to_status(self):
        with tempfile.TemporaryDirectory() as tmp:
            v = Path(tmp, 'verdict.json')
            v.write_text(json.dumps({'verdict': 'REJECT', 'checks': {'rate': 'FAIL 50%', 'size': 'PASS'}}))
            self.assertEqual(self.gh.verdict_status(1, v), ('failure', 'REJECT: rate'))
            v.write_text(json.dumps({'verdict': 'APPROVE', 'checks': {'size': 'PASS'}}))
            self.assertEqual(self.gh.verdict_status(0, v), ('success', 'APPROVE'))
            self.assertEqual(self.gh.verdict_status(3, v)[0], 'error')
            self.assertEqual(self.gh.verdict_status(2, Path(tmp, 'missing.json')), ('failure', 'INCONCLUSIVE'))


if __name__ == '__main__':
    unittest.main()
