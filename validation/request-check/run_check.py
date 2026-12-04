#!/usr/bin/env python3
"""Run one request check against the cluster and print the verdict. Needs `oc`, logged in as a platform owner.

What it changes on the cluster, all labelled kaas.example.com/run-id=<run>:
  - in kaas-demo: one Secret (smoke account password and Kafka CA) and one ConfigMap, both deleted at the end, and two Jobs
  - KafkaUser kaas-kafka/kaas-smoke-client: quotas set to the requested values during the rate test,
    then restored to what they were
The Secret and ConfigMap are deleted at the end, also on failure. The Jobs clean themselves up after 24 hours.
It never prints the password.

Steps: request limits -> expected records -> smoke Job -> requested quota -> perf Job -> quota restored
-> platform facts -> evidence record -> verdict. All files land in --out.

Exit codes as evaluate.py: 0 APPROVE, 1 REJECT, 2 INCONCLUSIVE; 3 the run itself could not be done.
"""
import argparse
import base64
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from string import Template

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import build_record  # noqa: E402
import collect_platform  # noqa: E402
import evaluate  # noqa: E402
import prepare_cases  # noqa: E402
import reconcile  # noqa: E402
from common import SMOKE_TOPICS, read_json, read_request, write_json  # noqa: E402

KAFKA_NS = 'kaas-kafka'
CLUSTER = 'kaas-dev'
SMOKE_USER = 'kaas-smoke-client'
BOOTSTRAP = 'kaas-dev-kafka-bootstrap.kaas-kafka.svc:9093'


class Oc:
    def __init__(self, binary):
        self.binary = binary

    def run(self, *args, stdin=None, check=True):
        proc = subprocess.run([self.binary, *args], input=stdin, capture_output=True, text=True)
        if check and proc.returncode != 0:
            raise RuntimeError(f"oc {' '.join(args[:3])} failed: {proc.stderr.strip()[:300]}")
        return proc.stdout

    def json(self, *args):
        return json.loads(self.run(*args, '-o', 'json'))

    def apply(self, manifest):
        self.run('apply', '-f', '-', stdin=manifest)

    def create(self, manifest):
        self.run('create', '-f', '-', stdin=manifest)


def log(msg):
    print(f'[{time.strftime("%H:%M:%S")}] {msg}', flush=True)


def wait_job(oc, ns, name, timeout):
    end = time.time() + timeout
    while time.time() < end:
        job = oc.json('get', 'job', name, '-n', ns)
        conds = {c['type']: c['status'] for c in job.get('status', {}).get('conditions', [])}
        if conds.get('Complete') == 'True' or conds.get('Failed') == 'True':
            return job
        time.sleep(5)
    raise RuntimeError(f'Job {name} did not finish within {timeout} s')


def job_pods(oc, ns, name):
    return oc.json('get', 'pods', '-n', ns, '-l', f'job-name={name}')


def indent(text, spaces=4):
    pad = ' ' * spaces
    return '\n'.join(pad + line for line in text.rstrip('\n').split('\n'))


def render(path, **values):
    return Template(path.read_text()).substitute(**values)


def wait_user_ready(oc, generation_before, timeout=120):
    end = time.time() + timeout
    while time.time() < end:
        user = oc.json('get', 'kafkauser', SMOKE_USER, '-n', KAFKA_NS)
        status = user.get('status', {})
        ready = any(c.get('type') == 'Ready' and c.get('status') == 'True' for c in status.get('conditions', []))
        if ready and status.get('observedGeneration', 0) > generation_before:
            return
        time.sleep(3)
    raise RuntimeError('KafkaUser did not become Ready with the new quota')


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--request', type=Path, required=True)
    p.add_argument('--run-id', required=True, help='lowercase letters, digits, dashes; unique per run')
    p.add_argument('--seed', type=int, default=int(time.time()) % 1_000_000 + 1)
    p.add_argument('--out', type=Path, required=True)
    p.add_argument('--namespace', default='kaas-demo')
    p.add_argument('--perf-seconds', type=int, default=120)
    p.add_argument('--perf-record-size', type=int, default=1024)
    p.add_argument('--oc', default=shutil.which('oc') or 'oc')
    p.add_argument('--checks', type=Path, default=HERE / 'checks.json')
    a = p.parse_args()

    out = a.out
    out.mkdir(parents=True, exist_ok=False)
    config = read_json(a.checks)
    shutil.copy(a.request, out / 'request.yaml')
    request = read_request(out / 'request.yaml')

    # 0. Request limits. A request the platform cannot meet is rejected without touching the cluster.
    pre = evaluate.check_request(request, config['platform_limits'])
    if not pre['request'].startswith('PASS'):
        verdict = {'verdict': 'REJECT' if pre['request'].startswith('FAIL') else 'INCONCLUSIVE', 'checks': pre}
        write_json(out / 'verdict.json', verdict)
        print(json.dumps(verdict, indent=2))
        raise SystemExit(evaluate.EXIT[verdict['verdict']])

    oc = Oc(a.oc)
    run_id, ns = a.run_id, a.namespace
    cases = prepare_cases.prepare(request, config['platform_limits'], run_id, a.seed)
    write_json(out / 'cases.json', cases)
    image = oc.json('get', 'pods', '-n', KAFKA_NS, '-l', f'strimzi.io/name={CLUSTER}-kafka')['items'][0]['spec']['containers'][0]['image']
    user = oc.json('get', 'kafkauser', SMOKE_USER, '-n', KAFKA_NS)
    original_quotas = user['spec'].get('quotas')
    rate = request['expected_peak_bytes_per_second']
    size = min(a.perf_record_size, request['max_message_bytes'])
    per_second = max(1, round(rate / size))
    run = {'run_id': run_id, 'seed': a.seed, 'start': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
           'image': image, 'job': f'{ns}/kaas-request-check-{run_id}', 'client_user': SMOKE_USER,
           'client_producer_quota_bytes_per_second': None, 'perf_record_size_bytes': size,
           'perf_target_rate_bytes_per_second': per_second * size}
    secret_name = f'kaas-request-check-{run_id}'
    quota_changed = False
    try:
        write_json(out / 'pods-before.json', oc.json('get', 'pods', '-n', KAFKA_NS, '-l', f'strimzi.io/name={CLUSTER}-kafka'))

        # Credentials: copied in memory from the operator's Secrets into a run-scoped Secret. Never printed.
        password = oc.json('get', 'secret', SMOKE_USER, '-n', KAFKA_NS)['data']['password']
        ca = oc.json('get', 'secret', f'{CLUSTER}-cluster-ca-cert', '-n', KAFKA_NS)['data']['ca.crt']
        # create, not apply: the runner's account may create and delete Secrets in the namespace but not read them.
        oc.create(json.dumps({'apiVersion': 'v1', 'kind': 'Secret', 'type': 'Opaque',
                              'metadata': {'name': secret_name, 'namespace': ns,
                                           'labels': {'kaas.example.com/purpose': 'request-check',
                                                      'kaas.example.com/run-id': run_id}},
                              'data': {'password': password, 'ca.crt': ca}}))
        del password

        # 1. Smoke Job: every expected record sent with acks=all, received and checksummed.
        log(f'smoke Job: {len(cases["records"])} records, largest {cases["max_value_bytes"]} B')
        oc.apply(render(HERE / 'job' / 'smoke-job.yaml', RUN_ID=run_id, NAMESPACE=ns, SEED=a.seed,
                        KAFKA_IMAGE=image, KAFKA_USER=SMOKE_USER, BOOTSTRAP=BOOTSTRAP,
                        SMOKE_JAVA=indent((HERE / 'Smoke.java').read_text()),
                        CASES_TSV=indent(prepare_cases.to_tsv(cases))))
        smoke_name = f'kaas-request-check-{run_id}-smoke'
        job = wait_job(oc, ns, smoke_name, 330)
        (out / 'smoke.log').write_text(oc.run('logs', f'job/{smoke_name}', '-n', ns, check=False))
        write_json(out / 'smoke-observation.json', {'job': job, 'pods': job_pods(oc, ns, smoke_name)['items']})

        # 2. Requested quota on the smoke account, so the rate test runs under the same limit as the tenant.
        quotas = {'producerByteRate': request['producer_quota_bytes_per_second']}
        if request.get('consumer_quota_bytes_per_second'):
            quotas['consumerByteRate'] = request['consumer_quota_bytes_per_second']
        generation = user['metadata'].get('generation', 0)
        oc.run('patch', 'kafkauser', SMOKE_USER, '-n', KAFKA_NS, '--type', 'merge', '-p', json.dumps({'spec': {'quotas': quotas}}))
        quota_changed = True
        wait_user_ready(oc, generation)
        run['client_producer_quota_bytes_per_second'] = oc.json('get', 'kafkauser', SMOKE_USER, '-n', KAFKA_NS)['spec']['quotas']['producerByteRate']
        log(f'quota {quotas} applied; perf Job: {per_second} records/s of {size} B for {a.perf_seconds} s')

        # 3. Perf Job: the expected peak rate under that quota.
        perf_name = f'kaas-request-check-{run_id}-perf'
        oc.apply(render(HERE / 'job' / 'perf-job.yaml', RUN_ID=run_id, NAMESPACE=ns, KAFKA_IMAGE=image,
                        KAFKA_USER=SMOKE_USER, BOOTSTRAP=BOOTSTRAP, PERF_TOPIC=SMOKE_TOPICS[0],
                        PERF_RECORDS=per_second * a.perf_seconds, PERF_RECORD_SIZE=size,
                        PERF_RECORDS_PER_SECOND=per_second, PERF_DEADLINE=a.perf_seconds + 120))
        wait_job(oc, ns, perf_name, a.perf_seconds + 150)
        perf_log = oc.run('logs', f'job/{perf_name}', '-n', ns, check=False)
        (out / 'perf.log').write_text(perf_log)
    finally:
        if quota_changed:
            oc.run('patch', 'kafkauser', SMOKE_USER, '-n', KAFKA_NS, '--type', 'merge', '-p',
                   json.dumps({'spec': {'quotas': original_quotas}}), check=False)
            log('smoke account quota restored')
        oc.run('delete', 'secret', secret_name, '-n', ns, '--ignore-not-found', check=False)
        oc.run('delete', 'configmap', secret_name, '-n', ns, '--ignore-not-found', check=False)
        log('run Secret and ConfigMap deleted')

    run['end'] = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())
    write_json(out / 'run.json', run)
    write_json(out / 'pods-after.json', oc.json('get', 'pods', '-n', KAFKA_NS, '-l', f'strimzi.io/name={CLUSTER}-kafka'))
    topics = {'items': [oc.json('get', 'kafkatopic', t, '-n', KAFKA_NS) for t in SMOKE_TOPICS]}
    write_json(out / 'topics.json', topics)

    delivery = reconcile.reconcile(cases, (out / 'smoke.log').read_text(), read_json(out / 'smoke-observation.json'))
    write_json(out / 'delivery.json', delivery)
    platform = collect_platform.collect(read_json(out / 'pods-before.json'), read_json(out / 'pods-after.json'),
                                        topics, (out / 'smoke.log').read_text())
    write_json(out / 'platform.json', platform)
    record = build_record.build(request, run, delivery, (out / 'perf.log').read_text(), platform)
    import hashlib
    record['evidence_sha256'] = {f.name: hashlib.sha256(f.read_bytes()).hexdigest() for f in sorted(out.iterdir()) if f.is_file()}
    write_json(out / 'record.json', record)
    result = evaluate.evaluate_record(read_json(out / 'record.json'), config)
    result['record_sha256'] = hashlib.sha256((out / 'record.json').read_bytes()).hexdigest()
    write_json(out / 'verdict.json', result)
    print(json.dumps(result, indent=2))
    raise SystemExit(evaluate.EXIT[result['verdict']])


if __name__ == '__main__':
    try:
        main()
    except RuntimeError as err:
        print(f'run failed: {err}', file=sys.stderr)
        raise SystemExit(3)
