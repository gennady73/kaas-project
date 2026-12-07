# Bootstrap

Tools and settings for installing the platform on a cluster. The goal and the open gaps are described in the
roadmap; this folder holds what exists so far.

## Contents

| File | What it is |
|---|---|
| [preflight/](preflight/) | Read-only check that a cluster is ready, described below |
| [platform-request.md](platform-request.md) | What the platform needs from a platform team on a prepared cluster |
| [cluster-settings.md](cluster-settings.md) | The values that differ per cluster and where they are hard-coded today |
| [mirror/v0.1.0-alpha.4.md](mirror/v0.1.0-alpha.4.md) | Operator packages and image digests to mirror for this release |
| [inventory-2026-12-07.md](inventory-2026-12-07.md) | What the sandbox depends on that this repository does not define yet |

## Preflight check

`preflight/preflight.py` checks whether a cluster is ready before anything is installed. It is read-only: it
runs only `oc get`, `oc auth can-i` and `oc whoami`, and the script refuses any other `oc` call.
It needs Python 3 (standard library only) and an `oc` login.

```sh
python3 bootstrap/preflight/preflight.py --settings bootstrap/preflight/settings.sandbox.json --report preflight-report.json
```

Each line is `PASS`, `WARN` or `FAIL`. The exit code is 0 when nothing failed, 1 when a check failed, and 2 when
the check could not run.

| Check | Passes when |
|---|---|
| Login | `oc whoami` answers |
| OpenShift version | Not older than `min_openshift`. A version outside `tested_openshift` is a warning |
| Operator packages | Each package is in the named catalog and offers the named channel. A package name can exist in several catalogs, so the catalog source is part of the match |
| Storage class | The class named in `storage_class` exists. Without a name, the cluster must have exactly one default class |
| User workload monitoring | Prometheus and Thanos Ruler run in `openshift-user-workload-monitoring` |
| Argo CD | An Argo CD instance exists in the named namespace, with the Application, ApplicationSet and AppProject kinds |
| Expected kinds | Each listed CRD exists; a missing optional one is a warning with its consequence |
| Namespaces | Informational: says whether each namespace exists already |
| Permissions | The logged-in user may do each listed action |

One settings file describes one cluster. `settings.sandbox.json` describes the sandbox. For a new cluster, copy
it and change the catalog source, channels, storage class and Argo CD namespace to what that cluster offers.

Not checked yet: reachability of the Git repository from Argo CD, the identity provider, a secret store, and
mirrored images. These belong to the checks for a cluster prepared by a platform team.

A run against the sandbox on 7 December 2026 gave 22 passed, 0 warnings, 0 failed, and took about 22 seconds
from a Windows workstation. With a wrong storage class and a wrong catalog source in the settings it reported
exactly those two failures and exit code 1.

Tests: `python3 -m unittest discover -s bootstrap/preflight/tests`.
