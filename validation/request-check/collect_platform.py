#!/usr/bin/env python3
"""Platform facts for the evidence record, from what run_check.py saved. Offline only.

  broker pods before and after   -> broker_restarts_delta
  smoke KafkaTopics (oc get -o json) -> topic_ready
  smoke client replicas events  -> isr_min, under_replicated_max (Admin API, read at the end of the smoke run)
"""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import SMOKE_TOPICS, read_json, write_json  # noqa: E402

MARK = 'SMOKE_EVENT '


def restarts(pods):
    """Restart count and UID per broker pod; a replaced pod counts as a restart."""
    out = {}
    for pod in pods.get('items', []):
        name = pod['metadata']['name']
        count = sum(c.get('restartCount', 0) for c in pod.get('status', {}).get('containerStatuses', []))
        out[name] = (pod['metadata'].get('uid'), count)
    return out


def restart_delta(before, after):
    b, a = restarts(before), restarts(after)
    if not b or set(b) != set(a):
        return None if not b else max(1, len(set(b) ^ set(a)))
    return sum((a[n][1] - b[n][1]) if a[n][0] == b[n][0] else 1 for n in b)


def topics_ready(topics, names=SMOKE_TOPICS):
    found = {t['metadata']['name']: t for t in topics.get('items', [])}
    if not all(n in found for n in names):
        return None
    return all(any(c.get('type') == 'Ready' and c.get('status') == 'True'
                   for c in found[n].get('status', {}).get('conditions', [])) for n in names)


def replicas(smoke_log, names=SMOKE_TOPICS):
    """Lowest in-sync replica count and number of under-replicated partitions across the smoke topics."""
    rows = []
    for line in smoke_log.splitlines():
        if line.startswith(MARK):
            event = json.loads(line[len(MARK):])
            if event.get('type') == 'replicas' and event.get('topic') in names:
                rows.append(event)
    if {r['topic'] for r in rows} != set(names):
        return None, None
    return min(r['isr'] for r in rows), sum(1 for r in rows if r['isr'] < r['replicas'])


def collect(pods_before, pods_after, topics, smoke_log):
    isr_min, under = replicas(smoke_log)
    return {'topic_ready': topics_ready(topics), 'isr_min': isr_min, 'under_replicated_max': under,
            'broker_restarts_delta': restart_delta(pods_before, pods_after),
            'lag_at_end': None, 'lag_zero_after_s': None}


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for name in ('pods-before', 'pods-after', 'topics', 'smoke-log', 'output'):
        p.add_argument('--' + name, type=Path, required=True)
    a = p.parse_args()
    write_json(a.output, collect(read_json(a.pods_before), read_json(a.pods_after), read_json(a.topics), a.smoke_log.read_text()))


if __name__ == '__main__':
    main()
