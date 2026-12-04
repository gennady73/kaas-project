#!/usr/bin/env python3
"""Assemble one evidence record (request-evidence/v1) from the outputs of a check run. Offline only.

Inputs:
  --request   the tenant request (request.yaml)
  --run       run.json written by the check Job: run_id, start, end, image, job, client quota used
  --delivery  reconcile.py output
  --perf      kafka-producer-perf-test output, run with --print-metrics
  --platform  platform.json from collect_platform.py (topic Ready, in-sync replicas, broker restarts)

A value that is not in the inputs is written as null. The evaluator treats null as missing evidence.
"""
import argparse
import hashlib
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import read_json, read_request, write_json  # noqa: E402

SUMMARY = re.compile(r'(\d+) records sent, ([\d.]+) records/sec \(([\d.]+) MB/sec\), ([\d.]+) ms avg latency, '
                     r'([\d.]+) ms max latency, (\d+) ms 50th, (\d+) ms 95th, (\d+) ms 99th, (\d+) ms 99\.9th')
THROTTLE = re.compile(r'producer-metrics:produce-throttle-time-max:\{[^}]*\}\s*:\s*([0-9.]+|NaN)')
PLATFORM_FIELDS = ('lag_at_end', 'lag_zero_after_s', 'topic_ready', 'isr_min',
                   'broker_restarts_delta', 'under_replicated_max')


def parse_perf(text):
    """Read the last summary line and the producer throttle metric of kafka-producer-perf-test."""
    lines = [m for m in SUMMARY.finditer(text)]
    if not lines:
        return {'records_sent': None, 'achieved_rate_bytes_per_s': None, 'latency_ms_p99': None,
                'producer_throttle_ms_max': None}
    m = lines[-1]
    sent = int(m.group(1))
    throttle = THROTTLE.search(text)
    throttle_ms = None
    if throttle:
        # NaN means the client recorded no throttle samples; only trust that if records were sent.
        throttle_ms = 0.0 if throttle.group(1) == 'NaN' and sent > 0 else (
            None if throttle.group(1) == 'NaN' else float(throttle.group(1)))
    return {'records_sent': sent,
            'achieved_rate_bytes_per_s': round(float(m.group(3)) * 1024 * 1024),
            'latency_ms_avg': float(m.group(4)), 'latency_ms_p99': int(m.group(8)),
            'producer_throttle_ms_max': throttle_ms}


def build(request, run, delivery, perf_text, platform):
    platform = {k: platform.get(k) for k in PLATFORM_FIELDS}
    # Lag comes from the smoke client itself: its groups committed every record it received, so lag at
    # the end is what was acknowledged but never received, and catch-up is the time from the last
    # acknowledgement to the last receipt. The Kafka Exporter only watches kaas-sbx-* topics.
    if platform['lag_at_end'] is None and delivery.get('offsets_committed_all_topics'):
        platform['lag_at_end'] = delivery['acknowledged'] - delivery['received']
    if platform['lag_zero_after_s'] is None and delivery.get('catch_up_ms') is not None:
        platform['lag_zero_after_s'] = round(delivery['catch_up_ms'] / 1000, 3)
    return {
        'schema': 'request-evidence/v1',
        'request': request,
        'run': {k: run.get(k) for k in ('run_id', 'start', 'end', 'image', 'job', 'client_user',
                                        'client_producer_quota_bytes_per_second', 'perf_record_size_bytes',
                                        'perf_target_rate_bytes_per_second')},
        'delivery': {k: delivery.get(k) for k in ('status', 'expected', 'acknowledged', 'received', 'duplicates',
                                                   'max_value_bytes_sent', 'acks_all', 'errors')},
        'rate': parse_perf(perf_text),
        'platform': platform,
    }


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for name in ('request', 'run', 'delivery', 'perf', 'platform', 'output'):
        p.add_argument('--' + name, type=Path, required=True)
    a = p.parse_args()
    record = build(read_request(a.request), read_json(a.run), read_json(a.delivery), a.perf.read_text(),
                   read_json(a.platform))
    if read_json(a.delivery).get('run_id') != record['run']['run_id']:
        p.exit(2, 'delivery result belongs to another run\n')
    record['evidence_sha256'] = {f.name: hashlib.sha256(f.read_bytes()).hexdigest()
                                 for f in (a.request, a.run, a.delivery, a.perf, a.platform)}
    write_json(a.output, record)
    print(f'wrote {a.output}')


if __name__ == '__main__':
    main()
