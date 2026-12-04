"""GitHub side of the request check: find the request file of a pull request, and post the verdict as a commit status.

Runs inside the request-check workflow with GITHUB_TOKEN. It only reads the PR through the API: no code from the PR is
checked out or run. The request file must be the only file the PR changes, at tenants/<name>/request.yaml.
"""
import argparse
import base64
import json
import os
import re
import sys
import urllib.parse
import urllib.request
from pathlib import Path

API = os.environ.get('GITHUB_API_URL', 'https://api.github.com')
CONTEXT = 'kaas/request-check'
REQUEST_PATH = re.compile(r'^tenants/[a-z0-9][a-z0-9-]{0,40}/request\.yaml$')
MAX_REQUEST_BYTES = 64 * 1024
STATES = {0: ('success', 'APPROVE'), 1: ('failure', 'REJECT'), 2: ('failure', 'INCONCLUSIVE')}


def call(path, method='GET', body=None):
    req = urllib.request.Request(f'{API}{path}', method=method,
                                 data=None if body is None else json.dumps(body).encode(),
                                 headers={'Authorization': f"Bearer {os.environ['GITHUB_TOKEN']}",
                                          'Accept': 'application/vnd.github+json',
                                          'X-GitHub-Api-Version': '2022-11-28'})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)


def output(**values):
    with open(os.environ.get('GITHUB_OUTPUT', os.devnull), 'a', encoding='utf-8') as fh:
        for key, value in values.items():
            fh.write(f'{key}={value}\n')


def resolve(repo, pr, dest):
    """Write the PR's request file to dest. Returns (head sha, path)."""
    pull = call(f'/repos/{repo}/pulls/{pr}')
    if pull['state'] != 'open':
        raise SystemExit(f'PR {pr} is {pull["state"]}, not open')
    sha = pull['head']['sha']
    if not re.fullmatch(r'[0-9a-f]{40}', sha):
        raise SystemExit('unexpected head sha')
    files = call(f'/repos/{repo}/pulls/{pr}/files?per_page=100')
    names = [f['filename'] for f in files]
    if len(files) != 1 or files[0]['status'] not in ('added', 'modified') or not REQUEST_PATH.fullmatch(names[0]):
        raise SystemExit(f'PR {pr} must change exactly one file, tenants/<name>/request.yaml. It changes: {names[:10]}')
    path = names[0]
    item = call(f'/repos/{repo}/contents/{urllib.parse.quote(path)}?ref={sha}')
    if item.get('type') != 'file' or item.get('encoding') != 'base64' or item.get('size', 0) > MAX_REQUEST_BYTES:
        raise SystemExit('request file is not a small regular file')
    Path(dest).write_bytes(base64.b64decode(item['content']))
    return sha, path


def status(repo, sha, state, description, target_url):
    call(f'/repos/{repo}/statuses/{sha}', 'POST',
         {'state': state, 'context': CONTEXT, 'description': description[:140], 'target_url': target_url})


def verdict_status(exit_code, verdict_file):
    """Map the run_check exit code and verdict.json to a commit status."""
    if exit_code not in STATES:
        return 'error', f'Run failed (exit {exit_code}). Nothing decided.'
    state, verdict = STATES[exit_code]
    failed = []
    try:
        checks = json.loads(Path(verdict_file).read_text())['checks']
        failed = [name for name, result in checks.items() if not str(result).startswith('PASS')]
    except (OSError, ValueError, KeyError, AttributeError):
        pass
    return state, verdict + (f": {', '.join(failed)}" if failed else '')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest='cmd', required=True)
    r = sub.add_parser('resolve')
    r.add_argument('--repo', required=True)
    r.add_argument('--pr', type=int, required=True)
    r.add_argument('--dest', required=True)
    s = sub.add_parser('status')
    s.add_argument('--repo', required=True)
    s.add_argument('--sha', required=True)
    s.add_argument('--target-url', required=True)
    s.add_argument('--pending', action='store_true')
    s.add_argument('--exit-code', type=int)
    s.add_argument('--verdict', default='')
    a = p.parse_args()

    if a.cmd == 'resolve':
        sha, path = resolve(a.repo, a.pr, a.dest)
        output(sha=sha, path=path)
        print(f'PR {a.pr}: {path} at {sha}')
    elif a.pending:
        status(a.repo, a.sha, 'pending', 'Request check running', a.target_url)
    else:
        state, description = verdict_status(a.exit_code, a.verdict)
        status(a.repo, a.sha, state, description, a.target_url)
        print(f'{state}: {description}')


if __name__ == '__main__':
    sys.exit(main())
