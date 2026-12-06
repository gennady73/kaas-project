"""Offline tests for the tenant generator. Run from the repository root:

    python3 -m unittest discover -s tenants/tests -v
"""
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(ROOT / 'tenants'))
import generate  # noqa: E402

REQUEST = {
    'tenant': 'c',
    'stream': {'topic': 'kaas-sbx-c-orders', 'partitions': 3, 'retention_hours': 6,
               'maximum_value_bytes': 1048576, 'expected_peak_bytes_per_second': 32768},
    'quotas': {'producer_bytes_per_second': 65536, 'consumer_bytes_per_second': 262144},
}


class Generator(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root)
        for rel in ('tenants/defaults.json', 'validation/request-check/checks.json'):
            (self.root / rel).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(ROOT / rel, self.root / rel)
        listing = self.root / 'environments/sandbox/tenants/kustomization.yaml'
        listing.parent.mkdir(parents=True)
        listing.write_text(generate.KUSTOMIZATION + '- a\n- b\n')

    def plan(self, change=None, folder='c'):
        doc = yaml.safe_load(yaml.safe_dump(REQUEST))
        if change:
            change(doc)
        path = self.root / 'tenants' / folder / 'request.yaml'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(yaml.safe_dump(doc))
        return generate.plan(path, self.root)

    def docs(self, change=None):
        files = self.plan(change)
        text = files[self.root / 'environments/sandbox/tenants/c/resources.yaml']
        return list(yaml.safe_load_all(text))

    def delivery(self):
        files = self.plan()
        text = files[self.root / 'environments/sandbox/tenants/c/delivery/resources.yaml']
        return [d for d in yaml.safe_load_all(text) if d]

    def test_delivery_reads_only_this_tenants_secrets(self):
        docs = self.delivery()
        self.assertEqual([d['kind'] for d in docs],
                         ['ServiceAccount', 'Role', 'RoleBinding', 'SecretStore', 'ExternalSecret', 'ExternalSecret'])
        role = docs[1]
        self.assertEqual(role['metadata']['namespace'], 'kaas-kafka')
        self.assertEqual(role['rules'], [{
            'apiGroups': [''], 'resources': ['secrets'], 'verbs': ['get'],
            'resourceNames': ['kaas-sbx-c-producer', 'kaas-sbx-c-consumer', 'kaas-dev-cluster-ca-cert']}])
        self.assertEqual(docs[2]['subjects'], [{
            'kind': 'ServiceAccount', 'name': 'kaas-sbx-c-secret-reader', 'namespace': 'kaas-demo'}])
        store = docs[3]
        self.assertEqual(store['kind'], 'SecretStore')
        self.assertEqual(store['spec']['provider']['kubernetes']['remoteNamespace'], 'kaas-kafka')

    def test_delivered_secret_holds_connection_settings_and_no_password(self):
        producer, consumer = self.delivery()[4:]
        for doc, user in ((producer, 'kaas-sbx-c-producer'), (consumer, 'kaas-sbx-c-consumer')):
            self.assertEqual(doc['metadata']['namespace'], 'kaas-demo')
            self.assertEqual(doc['spec']['target']['name'], user + '-kafka')
            data = doc['spec']['target']['template']['data']
            self.assertEqual(data['username'], user)
            self.assertEqual(data['bootstrap.servers'], 'kaas-dev-kafka-bootstrap.kaas-kafka.svc:9093')
            self.assertEqual(data['password'], '{{ .password }}')
            self.assertIn(f'username="{user}"', data['sasl.jaas.config'])
            self.assertEqual([r['remoteRef']['key'] for r in doc['spec']['data']], [user, 'kaas-dev-cluster-ca-cert'])

    def test_delivery_matches_the_verified_tenant_a_pilot(self):
        d = generate.read_json(ROOT / 'tenants' / 'defaults.json')
        values = dict(d['delivery'], tenant_id='kaas-sbx-a', namespace=d['namespace'],
                      delivery_namespace=d['delivery']['namespace'])
        parts = [generate.DELIVERY_YAML.format(**values)]
        parts += [generate.DELIVERY_SECRET_YAML.format(user=f'kaas-sbx-a-{r}', **values)
                  for r in ('producer', 'consumer')]
        pilot = ROOT / 'environments/sandbox/tenants/a/delivery/resources.yaml'
        self.assertEqual(list(yaml.safe_load_all('---\n'.join(parts))),
                         [x for x in yaml.safe_load_all(pilot.read_text()) if x])

    def test_tenant_file_takes_the_default_mode_and_keeps_a_chosen_one(self):
        path = self.root / 'environments/sandbox/tenants/c/tenant.json'
        default = generate.read_json(ROOT / 'tenants' / 'defaults.json')['sync']
        self.assertEqual(yaml.safe_load(self.plan()[path]), {'tenant': 'c', 'sync': default})
        other = 'auto' if default == 'manual' else 'manual'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('{"tenant": "c", "sync": "%s"}' % other)
        self.assertEqual(yaml.safe_load(self.plan()[path]), {'tenant': 'c', 'sync': other})

    def test_partitions_cannot_be_reduced(self):
        files = self.plan()
        committed = self.root / 'environments/sandbox/tenants/c/resources.yaml'
        committed.parent.mkdir(parents=True, exist_ok=True)
        committed.write_text(files[committed])

        def fewer(doc):
            doc['stream']['partitions'] = 2
        with self.assertRaises(generate.Refused) as refused:
            self.plan(fewer)
        self.assertIn('cannot reduce', str(refused.exception))

        def more(doc):
            doc['stream']['partitions'] = 6
        grown = list(yaml.safe_load_all(self.plan(more)[committed]))
        self.assertEqual(grown[0]['spec']['partitions'], 6)

    def test_topic_follows_the_request_and_platform_settings(self):
        topic = self.docs()[0]
        self.assertEqual(topic['kind'], 'KafkaTopic')
        self.assertEqual(topic['metadata']['name'], 'kaas-sbx-c-orders')
        self.assertEqual(topic['metadata']['namespace'], 'kaas-kafka')
        self.assertEqual(topic['metadata']['labels'],
                         {'strimzi.io/cluster': 'kaas-dev', 'kaas.example.com/tenant': 'kaas-sbx-c'})
        defaults = generate.read_json(ROOT / 'tenants' / 'defaults.json')
        self.assertEqual(topic['spec']['partitions'], 3)
        self.assertEqual(topic['spec']['replicas'], defaults['replicas'])
        self.assertEqual(topic['spec']['config'], {
            'retention.ms': 21600000, 'min.insync.replicas': defaults['min_insync_replicas'],
            'max.message.bytes': 3145728, 'cleanup.policy': 'delete'})

    def test_users_get_only_their_own_topic_and_group(self):
        _, producer, consumer = self.docs()
        self.assertEqual(producer['metadata']['name'], 'kaas-sbx-c-producer')
        self.assertEqual(consumer['metadata']['name'], 'kaas-sbx-c-consumer')
        for user in (producer, consumer):
            for acl in user['spec']['authorization']['acls']:
                res = acl['resource']
                if res['type'] != 'cluster':
                    self.assertEqual(res['patternType'], 'literal')
                    self.assertTrue(res['name'].startswith('kaas-sbx-c-orders'))
        self.assertEqual(producer['spec']['authorization']['acls'][0]['operations'], ['Write', 'Describe'])
        self.assertEqual([a['resource']['type'] for a in consumer['spec']['authorization']['acls']],
                         ['topic', 'group'])
        self.assertEqual(consumer['spec']['authorization']['acls'][1]['resource']['name'],
                         'kaas-sbx-c-orders-group')
        self.assertNotIn('Write', str(consumer['spec']['authorization']))

    def test_quotas_come_from_the_request(self):
        _, producer, consumer = self.docs()
        self.assertEqual(producer['spec']['quotas'],
                         {'producerByteRate': 65536, 'consumerByteRate': 65536, 'requestPercentage': 5})
        self.assertEqual(consumer['spec']['quotas'],
                         {'producerByteRate': 65536, 'consumerByteRate': 262144, 'requestPercentage': 5})

    def test_matches_the_shape_of_live_tenant_b(self):
        """Same keys as the hand-written tenant, so Argo sees the same kind of resource."""
        live = list(yaml.safe_load_all((ROOT / 'environments/sandbox/tenants/b/resources.yaml').read_text()))
        by_kind = {}
        for doc in live:
            by_kind.setdefault(doc['kind'], doc)
        topic, producer, _ = self.docs()
        self.assertEqual(set(topic['spec']), set(by_kind['KafkaTopic']['spec']))
        self.assertEqual(set(topic['spec']['config']), set(by_kind['KafkaTopic']['spec']['config']))
        self.assertEqual(set(producer['spec']), set(by_kind['KafkaUser']['spec']))

    def test_tenant_is_added_to_the_list_once_and_sorted(self):
        files = self.plan()
        listing = self.root / 'environments/sandbox/tenants/kustomization.yaml'
        self.assertEqual(yaml.safe_load(files[listing])['resources'], ['a', 'b', 'c'])
        listing.write_text(files[listing])
        self.assertEqual(self.plan()[listing], files[listing])

    def test_same_request_gives_the_same_files(self):
        self.assertEqual(self.plan(), self.plan())

    def refused(self, change, folder='c'):
        with self.assertRaises(generate.Refused) as ctx:
            self.plan(change, folder)
        return str(ctx.exception)

    def test_bad_tenant_names_are_refused(self):
        for name in ('C', 'c_d', '-c', 'c-', 'a/../b', 'c\nx', '', None, 5):
            self.refused(lambda d, n=name: d.update(tenant=n), folder='c')

    def test_topic_outside_the_tenant_prefix_is_refused(self):
        for topic in ('kaas-sbx-a-events', 'orders', 'kaas-sbx-c', 'kaas-sbx-c-Orders', 'kaas-sbx-c-x\n---', None):
            self.refused(lambda d, t=topic: d['stream'].update(topic=t))

    def test_request_above_platform_limits_is_refused(self):
        self.assertIn('request limits', self.refused(lambda d: d['stream'].update(partitions=500)))
        self.assertIn('request limits', self.refused(lambda d: d['stream'].update(maximum_value_bytes=10 ** 9)))
        self.assertIn('request limits', self.refused(lambda d: d['quotas'].update(producer_bytes_per_second=10 ** 9)))

    def test_template_placeholders_are_refused(self):
        self.refused(lambda d: d['stream'].update(expected_peak_bytes_per_second='REQUIRED_BYTES_PER_SECOND'))
        self.refused(lambda d: d['stream'].update(partitions='3'))
        self.refused(lambda d: d['stream'].update(retention_hours=1.5))

    def test_request_must_sit_in_its_own_tenant_folder(self):
        self.assertIn('folder', self.refused(None, folder='d'))


if __name__ == '__main__':
    unittest.main()
