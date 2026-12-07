import json
import os
import sys
import tempfile
import unittest
from unittest import mock
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import preflight  # noqa: E402


class FakeOc:
    """Answers oc calls from a dict keyed by the joined arguments."""

    def __init__(self, answers):
        self.answers = answers
        self.calls = []

    def run(self, *args):
        self.calls.append(args)
        key = ' '.join(args)
        if key in self.answers:
            return 0, self.answers[key], ''
        return 1, '', 'not found'

    def get_json(self, *args):
        return preflight.parse_json(self.run('get', *args, '-o', 'json'))


def j(obj):
    return json.dumps(obj)


PKG = 'get packagemanifest -n openshift-marketplace -o json'


def healthy():
    pods = [{'metadata': {'name': n}, 'status': {'phase': 'Running'}}
            for n in ('prometheus-user-workload-0', 'thanos-ruler-user-workload-0')]
    return {
        'whoami': 'admin',
        'get clusterversion version -o json': j({'status': {'desired': {'version': '4.21.42'}}}),
        PKG: j({'items': [
            {'metadata': {'name': 'amq-streams'},
             'status': {'catalogSource': 'redhat-operators', 'channels': [{'name': 'amq-streams-3.2.x'}]}},
            {'metadata': {'name': 'apicurio-registry-3'},
             'status': {'catalogSource': 'community-operators', 'channels': [{'name': '3.x'}]}},
            {'metadata': {'name': 'apicurio-registry-3'},
             'status': {'catalogSource': 'redhat-operators', 'channels': [{'name': '3.x'}]}}]}),
        'get storageclass -o json': j({'items': [{'metadata': {
            'name': 'gp3-csi', 'annotations': {'storageclass.kubernetes.io/is-default-class': 'true'}}}]}),
        'get pods -n openshift-user-workload-monitoring -o json': j({'items': pods}),
        'get argocd -n openshift-gitops -o json': j({'items': [{'metadata': {'name': 'openshift-gitops'}}]}),
        'get crd applications.argoproj.io -o json': '{}',
        'get crd applicationsets.argoproj.io -o json': '{}',
        'get crd appprojects.argoproj.io -o json': '{}',
        'get namespace kaas-kafka -o json': '{}',
        'auth can-i create namespaces': 'yes',
    }


SETTINGS = {
    'min_openshift': '4.18', 'tested_openshift': ['4.21'],
    'catalog_packages': [{'name': 'amq-streams', 'channel': 'amq-streams-3.2.x', 'source': 'redhat-operators'}],
    'argocd': {'namespace': 'openshift-gitops'},
    'namespaces': ['kaas-kafka', 'kaas-new'],
    'permissions': [{'verb': 'create', 'resource': 'namespaces'}],
}


def levels(results):
    return {label: level for level, label, _ in results}


class PreflightTest(unittest.TestCase):
    def test_healthy_cluster_passes(self):
        results = preflight.run(FakeOc(healthy()), SETTINGS)
        self.assertEqual({r[0] for r in results}, {preflight.PASS})

    def test_only_read_verbs_are_called(self):
        oc = FakeOc(healthy())
        preflight.run(oc, SETTINGS)
        self.assertTrue(all(c[0] in ('get', 'auth', 'whoami') for c in oc.calls))

    def test_real_oc_wrapper_refuses_writes(self):
        for args in (('apply', '-f', 'x.yaml'), ('auth', 'reconcile', '-f', 'x.yaml'), ('delete', 'pod', 'x'),
                     ('version',)):
            with self.assertRaises(ValueError):
                preflight.Oc().run(*args)

    def test_real_oc_wrapper_decodes_utf8_on_any_platform(self):
        with tempfile.TemporaryDirectory() as d:
            fake = Path(d) / 'oc.py'
            fake.write_text('import sys\nsys.stdout.buffer.write(b\'{"note": "caf\\xc3\\xa9 \\xe2\\x80\\x9d"}\')\n')
            wrapper = Path(d) / ('oc.cmd' if os.name == 'nt' else 'oc')
            if os.name == 'nt':
                wrapper.write_text(f'@"{sys.executable}" "{fake}" %*\n')
            else:
                wrapper.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{fake}" "$@"\n')
                wrapper.chmod(0o755)
            env = dict(os.environ, PYTHONUTF8='0', LC_ALL='C', LANG='C')
            with mock.patch.dict(os.environ, env):
                got = preflight.Oc(str(wrapper)).get_json('configmap', 'x')
            self.assertEqual(got, {'note': 'caf\u00e9 \u201d'})

    def test_unreadable_json_is_reported_not_raised_as_a_crash(self):
        a = healthy()
        a['get clusterversion version -o json'] = 'Error from server'
        with self.assertRaises(preflight.Unreadable):
            preflight.run(FakeOc(a), SETTINGS)

    def test_not_logged_in_stops_early(self):
        a = healthy()
        del a['whoami']
        results = preflight.run(FakeOc(a), SETTINGS)
        self.assertEqual([(r[0], r[1]) for r in results], [(preflight.FAIL, 'login')])

    def test_missing_package_fails_and_optional_warns(self):
        a = healthy()
        a[PKG] = j({'items': []})
        self.assertEqual(levels(preflight.run(FakeOc(a), SETTINGS))['operator package amq-streams'], preflight.FAIL)
        s = dict(SETTINGS, catalog_packages=[{'name': 'amq-streams', 'required': False}])
        self.assertEqual(levels(preflight.run(FakeOc(a), s))['operator package amq-streams'], preflight.WARN)

    def test_package_is_matched_by_catalog_source(self):
        pkg = {'name': 'apicurio-registry-3', 'channel': '3.x'}
        got = preflight.check_packages(FakeOc(healthy()), {'catalog_packages': [dict(pkg, source='redhat-operators')]})
        self.assertEqual([r[0] for r in got], [preflight.PASS])
        self.assertIn('redhat-operators', got[0][2])
        got = preflight.check_packages(FakeOc(healthy()), {'catalog_packages': [pkg]})
        self.assertIn(preflight.WARN, [r[0] for r in got])
        got = preflight.check_packages(FakeOc(healthy()), {'catalog_packages': [dict(pkg, source='mirror')]})
        self.assertEqual([r[0] for r in got], [preflight.FAIL])

    def test_can_i_with_warning_line_still_passes(self):
        a = healthy()
        a['auth can-i create namespaces'] = 'Warning: resource is not namespace scoped\nyes'
        self.assertEqual(levels(preflight.run(FakeOc(a), SETTINGS))['may create namespaces'], preflight.PASS)

    def test_missing_channel_fails(self):
        s = dict(SETTINGS, catalog_packages=[{'name': 'amq-streams', 'channel': 'amq-streams-9.9.x'}])
        self.assertEqual(levels(preflight.run(FakeOc(healthy()), s))['operator package amq-streams'], preflight.FAIL)

    def test_old_and_untested_versions(self):
        a = healthy()
        a['get clusterversion version -o json'] = j({'status': {'desired': {'version': '4.16.3'}}})
        self.assertEqual(levels(preflight.run(FakeOc(a), SETTINGS))['openshift version'], preflight.FAIL)
        a['get clusterversion version -o json'] = j({'status': {'desired': {'version': '4.19.1'}}})
        self.assertEqual(levels(preflight.run(FakeOc(a), SETTINGS))['openshift version'], preflight.WARN)

    def test_no_default_storage_class_fails_unless_named(self):
        a = healthy()
        a['get storageclass -o json'] = j({'items': [{'metadata': {'name': 'slow'}}]})
        self.assertEqual(levels(preflight.run(FakeOc(a), SETTINGS))['storage class'], preflight.FAIL)
        self.assertEqual(levels(preflight.run(FakeOc(a), dict(SETTINGS, storage_class='slow')))['storage class'],
                         preflight.PASS)

    def test_monitoring_not_running_fails(self):
        a = healthy()
        a['get pods -n openshift-user-workload-monitoring -o json'] = j({'items': []})
        self.assertEqual(levels(preflight.run(FakeOc(a), SETTINGS))['user workload monitoring'], preflight.FAIL)

    def test_missing_argocd_and_permission_fail(self):
        a = healthy()
        del a['get argocd -n openshift-gitops -o json']
        a['auth can-i create namespaces'] = 'no'
        got = levels(preflight.run(FakeOc(a), SETTINGS))
        self.assertEqual(got['argo cd'], preflight.FAIL)
        self.assertEqual(got['may create namespaces'], preflight.FAIL)

    def test_absent_namespace_is_not_a_failure(self):
        got = levels(preflight.run(FakeOc(healthy()), SETTINGS))
        self.assertEqual(got['namespace kaas-new'], preflight.PASS)


if __name__ == '__main__':
    unittest.main()
