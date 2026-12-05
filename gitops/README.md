# Argo CD bootstrap

`bootstrap/` holds the Argo CD objects for the KaaS sandbox in `openshift-gitops`:

| File | What it defines |
|---|---|
| `appprojects.yaml` | Seven AppProjects. Each one limits its apps to this repo, one or two namespaces, and a short list of resource kinds. |
| `applications.yaml` | Five platform Applications, each pinned to a reviewed commit of this repo. Manual sync only: no automated policy, no prune. |
| `tenants-applicationset.yaml` | One ApplicationSet that creates an Application for every tenant folder. See [Tenant applications](#tenant-applications). |

| Application | Project | Path |
|---|---|---|
| `kaas-demo-kafka` | `kaas-demo-kafka` | `environments/sandbox/kafka` |
| `kaas-c5-postgres` | `kaas-c5-registry` | `environments/sandbox/registry/postgres` |
| `kaas-c5-registry` | `kaas-c5-registry` | `environments/sandbox/registry/application` |
| `kaas-demo-observability` | `kaas-demo-observability` | `environments/sandbox/monitoring/collection` |
| `kaas-dashboard-recordings` | `kaas-dashboard-recordings` | `environments/sandbox/monitoring/recording-rules` |
| `kaas-sbx-tenants-<x>` (from the ApplicationSet) | `kaas-sbx-tenants` | `environments/sandbox/tenants/<x>` |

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

## Tenant applications

Status: **prepared, not applied to the sandbox yet.** Until the migration below is done, tenants A and B are still
the two hand-made Applications, pinned to a commit.

`tenants-applicationset.yaml` creates one Application, `kaas-sbx-tenants-<x>`, for every
`environments/sandbox/tenants/<x>/tenant.json` on `main`. A new tenant needs no change in this folder. The
Applications follow `main`, not a pinned commit, because the merge is already protected by review and the
required `kaas/request-check` status. Kafka, the Registry and monitoring stay pinned and manual.

### Mode per tenant

`tenant.json` holds the tenant's mode. Change it in a pull request.

| `"sync"` | What happens after a merge |
|---|---|
| `"auto"` | Argo CD applies the change within a few minutes. |
| `"manual"` | The Application shows OutOfSync and waits for a manual Sync. |

Neither mode prunes or self-heals. Removing a file from Git never deletes a topic or a user by itself, and a
change made directly on the cluster is shown as a difference, not reverted. The generator writes `tenant.json`
for a new tenant with the mode from `tenants/defaults.json` and keeps a mode that was already chosen.

### Emergency: stop all automatic syncs

A deny sync window on the shared project stops automatic syncs for every tenant at once, within seconds and
without a pull request. Manual Sync stays possible, so a fix can still be applied.

```sh
# Freeze
oc patch appproject kaas-sbx-tenants -n openshift-gitops --type merge -p \
  '{"spec":{"syncWindows":[{"kind":"deny","schedule":"* * * * *","duration":"24h","applications":["*"],"manualSync":true}]}}'

# Unfreeze
oc patch appproject kaas-sbx-tenants -n openshift-gitops --type json -p \
  '[{"op":"remove","path":"/spec/syncWindows"}]'
```

While frozen, Argo CD shows the window on each tenant Application. `oc apply -f gitops/bootstrap/appprojects.yaml`
also removes the window, because the file has none, so do not run it during a freeze. Record when and why a
freeze was set.

### Migration of tenants A and B (once)

1. `oc apply -f gitops/bootstrap/appprojects.yaml` adds the shared project `kaas-sbx-tenants`.
2. `oc apply -f gitops/bootstrap/tenants-applicationset.yaml`. The ApplicationSet takes over the existing
   Applications `kaas-sbx-tenants-a` and `-b` by name: project becomes `kaas-sbx-tenants`, revision becomes
   `main`, mode stays manual. No topic or user changes, and both should stay Synced.
3. Check both Applications, then switch one tenant to `"auto"` in a pull request and confirm a merged change is
   applied without a manual Sync.
4. Afterwards the old projects `kaas-sbx-tenants-a` and `-b` can be removed from `appprojects.yaml` and the cluster.

The ApplicationSet has `preserveResourcesOnDeletion: true`: deleting it, or a `tenant.json`, removes only the
Argo CD Application and leaves the tenant's topics and users on the cluster.

Credential delivery (`tenants/<x>/delivery/`) is not part of these Applications yet. Apply it with `oc apply -k`.

## Test objects outside Argo

Six older test objects are live in the sandbox: four `kaas-dev-smoke-*` topics, the `kaas-smoke-client` account and the `kaas-dashboard-evidence-platform` rule. Argo lists them under `kaas-demo-kafka` and `kaas-dashboard-recordings`, but their `IgnoreExtraneous` and `Prune=false,Delete=false` annotations keep Argo from removing them. Argo still lists them as OutOfSync with `requiresPruning`, and a sync without prune leaves them alone. They are preserved, with when and why to use them, in [`validation/`](../validation/README.md).
