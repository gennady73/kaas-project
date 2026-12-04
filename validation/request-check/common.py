"""Shared helpers for the request check. Offline only: nothing here contacts Kafka or the cluster."""
import json
import math
from pathlib import Path

SMOKE_TOPICS = ['kaas-dev-smoke-01', 'kaas-dev-smoke-02', 'kaas-dev-smoke-03', 'kaas-dev-smoke-04']


def _no_duplicates(pairs):
    out = {}
    for key, value in pairs:
        if key in out:
            raise ValueError(f'duplicate JSON field: {key}')
        out[key] = value
    return out


def _no_constants(value):
    raise ValueError(f'non-finite JSON number: {value}')


def read_json(path):
    """Strict JSON: rejects duplicate keys, NaN and Infinity."""
    return json.loads(Path(path).read_text(), object_pairs_hook=_no_duplicates, parse_constant=_no_constants)


def read_request(path):
    """Read a tenant request (tenants/template/request.yaml.template shape). JSON or YAML."""
    text = Path(path).read_text()
    try:
        doc = json.loads(text, object_pairs_hook=_no_duplicates, parse_constant=_no_constants)
    except ValueError:
        try:
            import yaml
        except ImportError as err:
            raise ValueError('request is YAML but PyYAML is not installed') from err
        doc = yaml.safe_load(text)
    return normalize_request(doc)


def normalize_request(doc):
    """Flatten the request into the fields the check uses. Missing or placeholder values become None."""
    stream = doc.get('stream') or {}
    quotas = doc.get('quotas') or {}

    def number(value):
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
            return None
        return value

    return {
        'tenant': doc.get('tenant'),
        'topic': stream.get('topic'),
        'pull_request': doc.get('pull_request'),
        'partitions': number(stream.get('partitions', 1)),
        'retention_hours': number(stream.get('retention_hours')),
        'max_message_bytes': number(stream.get('maximum_value_bytes')),
        'expected_peak_bytes_per_second': number(stream.get('expected_peak_bytes_per_second')),
        'producer_quota_bytes_per_second': number(quotas.get('producer_bytes_per_second')),
        'consumer_quota_bytes_per_second': number(quotas.get('consumer_bytes_per_second')),
    }


def write_json(path, data):
    Path(path).write_text(json.dumps(data, indent=2, sort_keys=False) + '\n')
