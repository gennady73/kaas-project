#!/usr/bin/env python3
"""Prepare the exact records for a request smoke run. Offline only; never connects to Kafka.

Adapted from kaas-demo/tests/dev-smoke/prepare_cases.py (run 2026-11-23). The record format and
payload algorithm (sha256-hex-ascii-v1) are unchanged; sizes now come from the request instead of
being fixed at 1 KiB / 64 KiB / 1 MiB / 2 MiB.
"""
import argparse
import hashlib
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import SMOKE_TOPICS, read_json, read_request, write_json  # noqa: E402

DEFAULT_DEADLINE_SECONDS = 300


def value_chunks(seed, topic, sequence, size):
    """ASCII SHA-256 hex blocks; deterministic and byte-exact, no compression."""
    left, block = size, 0
    while left:
        body = hashlib.sha256(f'{seed}:{topic}:{sequence}:{block}'.encode('ascii')).hexdigest().encode('ascii')
        chunk = body[:min(left, len(body))]
        yield chunk
        left -= len(chunk)
        block += 1


def sizes_for(max_bytes):
    """Small, medium, half of max and exactly max: the largest requested size is always sent."""
    return sorted({s for s in (min(1024, max_bytes), min(65536, max_bytes), max_bytes // 2, max_bytes) if s >= 1})


def prepare(request, limits, run_id, seed, topics=SMOKE_TOPICS, deadline=DEFAULT_DEADLINE_SECONDS):
    if not re.fullmatch(r'[a-z0-9-]{1,48}', run_id):
        raise ValueError('run ID must be 1..48 lowercase letters, digits or dashes')
    if type(seed) is not int or seed < 1:
        raise ValueError('positive integer seed required')
    max_bytes = request['max_message_bytes']
    if type(max_bytes) is not int or max_bytes < 1:
        raise ValueError('request has no valid maximum_value_bytes')
    if max_bytes > limits['broker_max_message_bytes']:
        raise ValueError('requested size is above the broker limit; reject the request without a run')
    if not topics or len(set(topics)) != len(topics):
        raise ValueError('distinct smoke topics required')
    records = []
    for topic in topics:
        if not topic.startswith('kaas-dev-smoke-'):
            raise ValueError('smoke topics must start with kaas-dev-smoke- (the smoke account ACL)')
        for seq, size in enumerate(sizes_for(max_bytes)):
            digest = hashlib.sha256()
            for chunk in value_chunks(seed, topic, seq, size):
                digest.update(chunk)
            records.append({'id': f'{run_id}:{topic}:{seq}', 'topic': topic, 'sequence': seq,
                            'value_bytes': size, 'sha256': digest.hexdigest(),
                            'consumer_group': f'{topic}-{run_id}'})
    return {'case_contract_version': '1.0', 'algorithm': 'sha256-hex-ascii-v1', 'run_id': run_id,
            'seed': seed, 'client_wall_clock_limit_seconds': deadline,
            'max_value_bytes': max(r['value_bytes'] for r in records),
            'total_original_value_bytes': sum(r['value_bytes'] for r in records), 'records': records}


def to_tsv(cases):
    """The file Smoke.java reads from /script/cases.tsv."""
    return ''.join(f"{r['topic']}\t{r['sequence']}\t{r['id']}\t{r['consumer_group']}\t{r['value_bytes']}\t{r['sha256']}\n"
                   for r in cases['records'])


def main():
    here = Path(__file__).resolve().parent
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--request', type=Path, required=True)
    p.add_argument('--run-id', required=True)
    p.add_argument('--seed', type=int, required=True)
    p.add_argument('--checks', type=Path, default=here / 'checks.json')
    p.add_argument('--output', type=Path, required=True, help='cases.json; cases.tsv is written beside it')
    a = p.parse_args()
    try:
        cases = prepare(read_request(a.request), read_json(a.checks)['platform_limits'], a.run_id, a.seed)
    except (ValueError, KeyError, OSError) as err:
        p.exit(2, f'case preparation rejected: {err}\n')
    write_json(a.output, cases)
    a.output.with_suffix('.tsv').write_text(to_tsv(cases))
    print(f"{len(cases['records'])} records, {cases['total_original_value_bytes']} bytes, max {cases['max_value_bytes']}")


if __name__ == '__main__':
    main()
