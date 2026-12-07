#!/usr/bin/env python3
"""Read-only check that a cluster is ready for the KaaS bootstrap.

It only runs `oc get`, `oc auth can-i` and `oc whoami`. It creates, changes and deletes nothing.
Exit code 0 means no check failed; 1 means at least one failed; 2 means the check could not run.
"""
import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

PASS, WARN, FAIL = 'PASS', 'WARN', 'FAIL'


class Unreadable(Exception):
    """oc answered with something that is not the JSON it was asked for."""


def is_read_only(args):
    return args[:1] in (('get',), ('whoami',)) or args[:2] == ('auth', 'can-i')


def parse_json(answer):
    rc, out, _ = answer
    if rc != 0:
        return None
    try:
        return json.loads(out)
    except ValueError as e:
        raise Unreadable(f'oc returned unreadable JSON: {e}') from None


class Oc:
    def __init__(self, binary='oc'):
        self.binary = binary

    def run(self, *args):
        """Return (return code, stdout, stderr) of one read-only oc call."""
        if not is_read_only(args):
            raise ValueError(f'preflight is read-only; refused: oc {" ".join(args[:2])}')
        # oc prints UTF-8. Decode it as such on every platform; the Windows default code page fails on it.
        p = subprocess.run([self.binary, *args], capture_output=True, encoding='utf-8', errors='replace')
        return p.returncode, (p.stdout or '').strip(), (p.stderr or '').strip()

    def get_json(self, *args):
        return parse_json(self.run('get', *args, '-o', 'json'))


def minor(version):
    m = re.match(r'(\d+)\.(\d+)', version or '')
    return (int(m.group(1)), int(m.group(2))) if m else None


def check_login(oc, settings):
    rc, out, err = oc.run('whoami')
    if rc != 0:
        return [(FAIL, 'login', f'not logged in: {err or "oc whoami failed"}')]
    return [(PASS, 'login', 'logged in')]


def check_version(oc, settings):
    cv = oc.get_json('clusterversion', 'version')
    if cv is None:
        return [(FAIL, 'openshift version', 'cannot read clusterversion')]
    version = cv.get('status', {}).get('desired', {}).get('version', '')
    have, tested = minor(version), [minor(v) for v in settings.get('tested_openshift', [])]
    low = minor(settings.get('min_openshift', ''))
    if have is None:
        return [(FAIL, 'openshift version', f'unreadable version "{version}"')]
    if low and have < low:
        return [(FAIL, 'openshift version', f'{version} is older than the minimum {settings["min_openshift"]}')]
    if tested and have not in tested:
        return [(WARN, 'openshift version', f'{version} is not one of the tested versions {settings["tested_openshift"]}')]
    return [(PASS, 'openshift version', version)]


def check_packages(oc, settings):
    """A package name can exist in more than one catalog, so match on name and catalog source."""
    wanted = settings.get('catalog_packages', [])
    if not wanted:
        return []
    listing = oc.get_json('packagemanifest', '-n', settings.get('catalog_namespace', 'openshift-marketplace'))
    if listing is None:
        return [(FAIL, 'operator catalog', 'cannot list package manifests')]
    results = []
    for pkg in wanted:
        name, label = pkg['name'], f'operator package {pkg["name"]}'
        bad = FAIL if pkg.get('required', True) else WARN
        found = [i.get('status', {}) for i in listing.get('items', []) if i['metadata']['name'] == name]
        if not found:
            results.append((bad, label, 'not in the operator catalog'))
            continue
        if pkg.get('source'):
            match = [st for st in found if st.get('catalogSource') == pkg['source']]
            if not match:
                others = ', '.join(sorted(st.get('catalogSource', '?') for st in found))
                results.append((bad, label, f'not in catalog "{pkg["source"]}"; found in: {others}'))
                continue
            status = match[0]
        else:
            status = found[0]
            if len(found) > 1:
                results.append((WARN, label, 'exists in more than one catalog; set "source" in the settings'))
        source = status.get('catalogSource', '')
        channels = [c.get('name') for c in status.get('channels', [])]
        if pkg.get('channel') and pkg['channel'] not in channels:
            results.append((bad, label, f'channel {pkg["channel"]} missing; available: {", ".join(channels)}'))
        else:
            results.append((PASS, label, f'catalog {source}, channel {pkg.get("channel", "any")}'))
    return results


def check_storage(oc, settings):
    sc = oc.get_json('storageclass')
    if sc is None:
        return [(FAIL, 'storage class', 'cannot list storage classes')]
    names = [i['metadata']['name'] for i in sc.get('items', [])]
    default = [i['metadata']['name'] for i in sc.get('items', [])
               if i['metadata'].get('annotations', {}).get('storageclass.kubernetes.io/is-default-class') == 'true']
    wanted = settings.get('storage_class')
    if wanted:
        if wanted in names:
            return [(PASS, 'storage class', wanted)]
        return [(FAIL, 'storage class', f'{wanted} not found; available: {", ".join(names) or "none"}')]
    if len(default) == 1:
        return [(PASS, 'storage class', f'default is {default[0]}')]
    return [(FAIL, 'storage class', f'need exactly one default storage class, found {len(default)}')]


def check_monitoring(oc, settings):
    if not settings.get('user_workload_monitoring', True):
        return []
    label = 'user workload monitoring'
    pods = oc.get_json('pods', '-n', 'openshift-user-workload-monitoring')
    if pods is None:
        return [(FAIL, label, 'cannot read namespace openshift-user-workload-monitoring')]
    running = [p['metadata']['name'] for p in pods.get('items', []) if p.get('status', {}).get('phase') == 'Running']
    missing = [part for part in ('prometheus-user-workload', 'thanos-ruler-user-workload')
               if not any(n.startswith(part) for n in running)]
    if missing:
        return [(FAIL, label, f'not running: {", ".join(missing)}')]
    return [(PASS, label, 'prometheus and thanos ruler are running')]


def check_argocd(oc, settings):
    cfg = settings.get('argocd')
    if not cfg:
        return []
    ns, label = cfg.get('namespace', 'openshift-gitops'), 'argo cd'
    inst = oc.get_json('argocd', '-n', ns)
    if inst is None or not inst.get('items'):
        return [(FAIL, label, f'no Argo CD instance in namespace {ns}')]
    names = ', '.join(i['metadata']['name'] for i in inst['items'])
    results = [(PASS, label, f'instance {names} in {ns}')]
    for crd in ('applications.argoproj.io', 'applicationsets.argoproj.io', 'appprojects.argoproj.io'):
        if oc.get_json('crd', crd) is None:
            results.append((FAIL, label, f'CRD {crd} missing'))
    return results


def check_crds(oc, settings):
    results = []
    for item in settings.get('expected_crds', []):
        present = oc.get_json('crd', item['name']) is not None
        if present:
            results.append((PASS, f'crd {item["name"]}', item.get('note', 'present')))
        else:
            results.append((FAIL if item.get('required') else WARN, f'crd {item["name"]}',
                            item.get('if_missing', 'missing')))
    return results


def check_namespaces(oc, settings):
    results = []
    for ns in settings.get('namespaces', []):
        exists = oc.get_json('namespace', ns) is not None
        results.append((PASS, f'namespace {ns}', 'exists' if exists else 'absent; the bootstrap creates it'))
    return results


def check_permissions(oc, settings):
    results = []
    for perm in settings.get('permissions', []):
        args = ['auth', 'can-i', perm['verb'], perm['resource']]
        if perm.get('namespace'):
            args += ['-n', perm['namespace']]
        rc, out, _ = oc.run(*args)
        where = f' in {perm["namespace"]}' if perm.get('namespace') else ''
        label = f'may {perm["verb"]} {perm["resource"]}{where}'
        results.append((PASS, label, 'yes') if 'yes' in out.splitlines()
                       else (FAIL, label, 'no; ask the platform team for this right'))
    return results


CHECKS = [check_login, check_version, check_packages, check_storage, check_monitoring, check_argocd,
          check_crds, check_namespaces, check_permissions]


def run(oc, settings):
    results = []
    for check in CHECKS:
        found = check(oc, settings)
        results += found
        if check is check_login and found[0][0] == FAIL:
            break
    return results


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument('--settings', required=True, help='per-cluster settings file (JSON)')
    ap.add_argument('--oc', default='oc', help='path of the oc binary')
    ap.add_argument('--report', help='write the result as JSON to this file')
    args = ap.parse_args(argv)
    try:
        settings = json.loads(Path(args.settings).read_text())
    except (OSError, ValueError) as e:
        print(f'cannot read settings: {e}', file=sys.stderr)
        return 2
    try:
        results = run(Oc(args.oc), settings)
    except FileNotFoundError:
        print(f'oc binary not found: {args.oc}', file=sys.stderr)
        return 2
    except Unreadable as e:
        print(str(e), file=sys.stderr)
        return 2
    for level, label, detail in results:
        print(f'{level:4}  {label}: {detail}')
    counts = {lvl: sum(1 for r in results if r[0] == lvl) for lvl in (PASS, WARN, FAIL)}
    print(f'\n{counts[PASS]} passed, {counts[WARN]} warnings, {counts[FAIL]} failed')
    if args.report:
        Path(args.report).write_text(json.dumps(
            {'settings': args.settings, 'counts': counts,
             'results': [{'level': l, 'check': c, 'detail': d} for l, c, d in results]}, indent=2) + '\n')
    return 1 if counts[FAIL] else 0


if __name__ == '__main__':
    sys.exit(main())
