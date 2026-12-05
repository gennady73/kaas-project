# Argo CD bootstrap

`bootstrap/` holds the Argo CD objects for the KaaS sandbox in `openshift-gitops`:

| File | What it defines |
|---|---|
| `appprojects.yaml` | Six AppProjects. Each one limits its apps to this repo, one or two namespaces, and a short list of resource kinds. |
| `applications.yaml` | Seven Applications, each pinned to a reviewed commit of this repo. Manual sync only: no automated policy, no prune. |

| Application | Project | Path |
|---|---|---|
| `kaas-demo-kafka` | `kaas-demo-kafka` | `environments/sandbox/kafka` |
| `kaas-c5-postgres` | `kaas-c5-registry` | `environments/sandbox/registry/postgres` |
| `kaas-c5-registry` | `kaas-c5-registry` | `environments/sandbox/registry/application` |
| `kaas-demo-observability` | `kaas-demo-observability` | `environments/sandbox/monitoring/collection` |
| `kaas-dashboard-recordings` | `kaas-dashboard-recordings` | `environments/sandbox/monitoring/recording-rules` |
| `kaas-sbx-tenants-a` | `kaas-sbx-tenants-a` | `environments/sandbox/tenants/a` |
| `kaas-sbx-tenants-b` | `kaas-sbx-tenants-b` | `environments/sandbox/tenants/b` |

The Strimzi and Apicurio operator installs are not here yet. `kaas-demo-operator`, `kaas-c5-operator` and `kaas-demo-monitoring-platform` still read from `gennady73/kaas-demo`. That is why the `kaas-c5-registry` project also allows `kaas-demo.git`.

## Apply (Platform owner)

Projects first, then applications. Applying creates or updates the Argo objects only. It does not sync anything.

```sh
oc apply -f gitops/bootstrap/appprojects.yaml
oc apply -f gitops/bootstrap/applications.yaml
oc get applications.argoproj.io -n openshift-gitops \
  -o custom-columns=NAME:.metadata.name,REPO:.spec.source.repoURL,REV:.status.sync.revision,SYNC:.status.sync.status,HEALTH:.status.health.status
```

On the current sandbox the applications already match this file. The projects change in two ways: their descriptions are updated, and they stop allowing an older repository that no app uses any more. The four tenant, Kafka and monitoring projects also stop allowing `kaas-demo.git`, which none of their apps use.

The first `oc apply` on an object created some other way prints a warning about a missing `last-applied-configuration` annotation. That warning is expected.

## Roll out a change

1. Merge the pull request.
2. In `applications.yaml`, set `targetRevision` of each affected app to the new full commit SHA, in a small pull request of its own.
3. After it merges, run `oc apply -f gitops/bootstrap/applications.yaml`.
4. Check the diff of each affected app in Argo. Only the change you expect should be OutOfSync.
5. Sync each affected app by hand. Keep auto-sync and prune off.

Order matters when a change spans apps. Sync Kafka first, then monitoring collection, then rules.

## Test objects outside Argo

Six older test objects are live in the sandbox: four `kaas-dev-smoke-*` topics, the `kaas-smoke-client` account and the `kaas-dashboard-evidence-platform` rule. Argo lists them under `kaas-demo-kafka` and `kaas-dashboard-recordings`, but their `IgnoreExtraneous` and `Prune=false,Delete=false` annotations keep Argo from removing them. Argo still lists them as OutOfSync with `requiresPruning`, and a sync without prune leaves them alone. They are preserved, with when and why to use them, in [`validation/`](../validation/README.md).
