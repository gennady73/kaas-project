#!/usr/bin/env python3
"""Turn a tenant request into the KafkaTopic and KafkaUser manifests Argo CD applies,
and the credential delivery manifests for the tenant's namespace.

  generate.py tenants/<x>/request.yaml            write environments/<env>/tenants/<x>/ and its delivery/ folder
  generate.py tenants/<x>/request.yaml --check    exit 1 if the committed files differ from the request
  generate.py tenants/<x>/request.yaml --stdout   print resources.yaml, write nothing

Offline only: it reads the request and writes files in this repository. It never contacts the cluster.
A request the platform cannot meet (the same limits the request check applies) is refused.
Needs Python 3 with PyYAML.
"""
import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / 'validation' / 'request-check'))
from common import read_json, read_request  # noqa: E402
from evaluate import check_request  # noqa: E402

NAME = re.compile(r'^[a-z0-9]([a-z0-9-]{0,30}[a-z0-9])?$')
TOPIC = re.compile(r'^[a-z0-9]([a-z0-9-]{0,200}[a-z0-9])?$')

TOPIC_YAML = """\
apiVersion: kafka.strimzi.io/v1
kind: KafkaTopic
metadata:
  name: {topic}
  namespace: {namespace}
  labels:
    strimzi.io/cluster: {cluster}
    kaas.example.com/tenant: {tenant_id}
spec:
  topicName: {topic}
  partitions: {partitions}
  replicas: {replicas}
  config:
    retention.ms: {retention_ms}
    min.insync.replicas: {min_isr}
    max.message.bytes: {max_message_bytes}
    cleanup.policy: delete
"""

PRODUCER_YAML = """\
apiVersion: kafka.strimzi.io/v1
kind: KafkaUser
metadata:
  name: {tenant_id}-producer
  namespace: {namespace}
  labels:
    strimzi.io/cluster: {cluster}
    kaas.example.com/tenant: {tenant_id}
spec:
  authentication:
    type: scram-sha-512
  authorization:
    type: simple
    acls:
    - resource:
        type: topic
        name: {topic}
        patternType: literal
      operations:
      - Write
      - Describe
    - resource:
        type: cluster
      operations:
      - IdempotentWrite
  quotas:
    producerByteRate: {producer_quota}
    consumerByteRate: {producer_quota}
    requestPercentage: {request_percentage}
"""

CONSUMER_YAML = """\
apiVersion: kafka.strimzi.io/v1
kind: KafkaUser
metadata:
  name: {tenant_id}-consumer
  namespace: {namespace}
  labels:
    strimzi.io/cluster: {cluster}
    kaas.example.com/tenant: {tenant_id}
spec:
  authentication:
    type: scram-sha-512
  authorization:
    type: simple
    acls:
    - resource:
        type: topic
        name: {topic}
        patternType: literal
      operations:
      - Read
      - Describe
    - resource:
        type: group
        name: {topic}-group
        patternType: literal
      operations:
      - Read
      - Describe
  quotas:
    producerByteRate: {producer_quota}
    consumerByteRate: {consumer_quota}
    requestPercentage: {request_percentage}
"""

DELIVERY_YAML = """\
apiVersion: v1
kind: ServiceAccount
metadata:
  name: {tenant_id}-secret-reader
  namespace: {delivery_namespace}
---
# Only this tenant's own user Secrets and the cluster CA certificate, by name.
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: {tenant_id}-secret-reader
  namespace: {namespace}
rules:
  - apiGroups: [""]
    resources: ["secrets"]
    resourceNames:
      - {tenant_id}-producer
      - {tenant_id}-consumer
      - {ca_secret}
    verbs: ["get"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: {tenant_id}-secret-reader
  namespace: {namespace}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: {tenant_id}-secret-reader
subjects:
  - kind: ServiceAccount
    name: {tenant_id}-secret-reader
    namespace: {delivery_namespace}
---
apiVersion: external-secrets.io/v1
kind: SecretStore
metadata:
  name: {tenant_id}-kafka
  namespace: {delivery_namespace}
spec:
  provider:
    kubernetes:
      remoteNamespace: {namespace}
      server:
        caProvider:
          type: ConfigMap
          name: kube-root-ca.crt
          key: ca.crt
      auth:
        serviceAccount:
          name: {tenant_id}-secret-reader
"""

DELIVERY_SECRET_YAML = """\
apiVersion: external-secrets.io/v1
kind: ExternalSecret
metadata:
  name: {user}-kafka
  namespace: {delivery_namespace}
spec:
  refreshInterval: {refresh_interval}
  secretStoreRef:
    kind: SecretStore
    name: {tenant_id}-kafka
  target:
    name: {user}-kafka
    creationPolicy: Owner
    template:
      engineVersion: v2
      data:
        bootstrap.servers: {bootstrap}
        security.protocol: SASL_SSL
        sasl.mechanism: SCRAM-SHA-512
        username: {user}
        password: "{{{{ .password }}}}"
        sasl.jaas.config: 'org.apache.kafka.common.security.scram.ScramLoginModule required username="{user}" password="{{{{ .password }}}}";'
        ca.crt: "{{{{ .ca }}}}"
  data:
    - secretKey: password
      remoteRef:
        key: {user}
        property: password
    - secretKey: ca
      remoteRef:
        key: {ca_secret}
        property: ca.crt
"""

KUSTOMIZATION = 'apiVersion: kustomize.config.k8s.io/v1beta1\nkind: Kustomization\nresources:\n'


class Refused(Exception):
    """The request cannot be turned into manifests. The message says why."""


def build(req, defaults, limits):
    """Return (tenant, resources.yaml text) for a normalized request, or raise Refused."""
    tenant, topic = req['tenant'], req['topic']
    if not isinstance(tenant, str) or not NAME.match(tenant):
        raise Refused('tenant must be lowercase letters, digits and hyphens, at most 32 characters')
    tenant_id = f"{defaults['name_prefix']}-{tenant}"
    if not isinstance(topic, str) or not TOPIC.match(topic) or not topic.startswith(tenant_id + '-'):
        raise Refused(f'topic must start with "{tenant_id}-" and use lowercase letters, digits and hyphens')

    result = check_request(req, limits)['request']
    if result != 'PASS':
        raise Refused('request limits: ' + result)
    whole = ('partitions', 'retention_hours', 'max_message_bytes',
             'producer_quota_bytes_per_second', 'consumer_quota_bytes_per_second')
    for field in whole:
        if not isinstance(req[field], int) or req[field] < 1:
            raise Refused(f'{field} must be a whole number of at least 1')

    values = {
        'tenant_id': tenant_id,
        'topic': topic,
        'namespace': defaults['namespace'],
        'cluster': defaults['cluster'],
        'partitions': req['partitions'],
        'replicas': defaults['replicas'],
        'min_isr': defaults['min_insync_replicas'],
        'retention_ms': req['retention_hours'] * 3600000,
        # The broker limit, as for the existing tenants. The requested size is proven by the request check.
        'max_message_bytes': limits['broker_max_message_bytes'],
        'producer_quota': req['producer_quota_bytes_per_second'],
        'consumer_quota': req['consumer_quota_bytes_per_second'],
        'request_percentage': defaults['request_percentage'],
    }
    header = (f'# Generated by tenants/generate.py from tenants/{tenant}/request.yaml.\n'
              '# Do not edit by hand: change the request and generate again.\n')
    body = '---\n'.join(t.format(**values) for t in (TOPIC_YAML, PRODUCER_YAML, CONSUMER_YAML))
    delivery = dict(values, delivery_namespace=defaults['delivery']['namespace'],
                    bootstrap=defaults['delivery']['bootstrap'], ca_secret=defaults['delivery']['ca_secret'],
                    refresh_interval=defaults['delivery']['refresh_interval'])
    parts = [DELIVERY_YAML.format(**delivery)]
    parts += [DELIVERY_SECRET_YAML.format(user=f'{tenant_id}-{role}', **delivery) for role in ('producer', 'consumer')]
    note = ('# Credential delivery with External Secrets: see environments/sandbox/external-secrets/README.md.\n'
            '# No password is stored here. External Secrets copies it on the cluster.\n')
    return tenant, header + body, header + note + '---\n' + '---\n'.join(parts)


def tenant_list(text, tenant):
    """The tenants kustomization with this tenant listed, sorted."""
    names = {line[2:].strip() for line in text.splitlines() if line.startswith('- ')}
    names.add(tenant)
    return KUSTOMIZATION + ''.join(f'- {n}\n' for n in sorted(names))


def committed_partitions(text, topic):
    """Partitions of this topic in an already generated resources.yaml, or None if it is not there."""
    match = re.search(r'kind: KafkaTopic\nmetadata:\n  name: ' + re.escape(topic) + r'\n.*?\n  partitions: (\d+)\n',
                      text, re.S)
    return int(match.group(1)) if match else None


def tenant_file(path, tenant, default_sync):
    """tenant.json for the Argo CD ApplicationSet. A sync mode already chosen for the tenant is kept."""
    sync = default_sync
    if path.exists():
        current = read_json(path).get('sync')
        if current in ('auto', 'manual'):
            sync = current
    return json.dumps({'tenant': tenant, 'sync': sync}, indent=2) + '\n'


def plan(request_path, root=ROOT):
    """Return {path: text} for every file the request produces, or raise Refused."""
    defaults = read_json(root / 'tenants' / 'defaults.json')
    limits = read_json(root / 'validation' / 'request-check' / 'checks.json')['platform_limits']
    try:
        req = read_request(request_path)
    except (OSError, ValueError, AttributeError) as err:
        raise Refused(f'cannot read the request: {err}') from err
    tenant, resources, delivery = build(req, defaults, limits)
    folder = Path(request_path).resolve().parent.name
    if folder != tenant:
        raise Refused(f'the request is in folder "{folder}" but names tenant "{tenant}"')
    base = root / 'environments' / defaults['environment'] / 'tenants'
    listing = base / 'kustomization.yaml'
    committed = base / tenant / 'resources.yaml'
    if committed.exists():
        before = committed_partitions(committed.read_text(), req['topic'])
        if before is not None and req['partitions'] < before:
            raise Refused(f"{req['topic']} has {before} partitions; Kafka cannot reduce that to {req['partitions']}")
        if before is not None and req['partitions'] > before:
            print(f"WARNING: {req['topic']} grows from {before} to {req['partitions']} partitions. "
                  'Keys move to other partitions, so ordering by key is not kept across the change.',
                  file=sys.stderr)
    current = listing.read_text() if listing.exists() else ''
    return {
        base / tenant / 'resources.yaml': resources,
        base / tenant / 'kustomization.yaml': KUSTOMIZATION + '- resources.yaml\n- delivery\n',
        base / tenant / 'tenant.json': tenant_file(base / tenant / 'tenant.json', tenant, defaults['sync']),
        base / tenant / 'delivery' / 'resources.yaml': delivery,
        base / tenant / 'delivery' / 'kustomization.yaml': KUSTOMIZATION + '- resources.yaml\n',
        listing: tenant_list(current, tenant),
    }


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('request', type=Path)
    mode = p.add_mutually_exclusive_group()
    mode.add_argument('--check', action='store_true', help='compare with the committed files, write nothing')
    mode.add_argument('--stdout', action='store_true', help='print resources.yaml, write nothing')
    a = p.parse_args()
    try:
        files = plan(a.request)
    except Refused as err:
        print(f'REFUSED: {err}', file=sys.stderr)
        return 1
    if a.stdout:
        print(next(iter(files.values())), end='')
        return 0
    if a.check:
        stale = [str(f.relative_to(ROOT)) for f, text in files.items() if not f.exists() or f.read_text() != text]
        for f in stale:
            print(f'OUT OF DATE: {f}', file=sys.stderr)
        return 1 if stale else 0
    for f, text in files.items():
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(text)
        print(f.relative_to(ROOT))
    return 0


if __name__ == '__main__':
    sys.exit(main())
