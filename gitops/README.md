# Argo CD bootstrap

`bootstrap/` holds the Argo CD objects for the KaaS sandbox in `openshift-gitops`:

| File | What it defines |
|---|---|
| `appprojects.yaml` | Six AppProjects. Each one limits its apps to this repo, one or two namespaces, and a short list of resource kinds. |
| `applications.yaml` | Five platform Applications, each pinned to a reviewed commit of this repo. Manual sync only: no automated policy, no prune. |
| `operator-applications.yaml` | Two Applications for the operator installs under `environments/sandbox/operators/`: streams for Apache Kafka and Apicurio Registry. Both operators are pinned to a version and need a manual InstallPlan approval. |
| `monitoring-platform-application.yaml` | One Application for the user workload monitoring settings under `environments/sandbox/monitoring/platform`. Bare cluster or sandbox only. |
| `namespaces.yaml` | The namespaces `kafka-operator`, `kaas-kafka` and `kaas-c5-registry` with their labels. |
| `controller-access.yaml` | Roles and RoleBindings that let the Argo CD application controller manage Kafka resources and the broker PodMonitor in `kaas-kafka`, and the Registry's objects in `kaas-c5-registry`. No delete. |
| `tenant-delivery-access.yaml` | A Role and RoleBinding in `kaas-demo` that let the Argo CD application controller create and update the credential delivery objects (ServiceAccount, SecretStore, ExternalSecret). No delete. |
| `recording-rules-access.yaml` | Roles and RoleBindings in `kaas-kafka` and `kaas-demo` that let the Argo CD application controller create PrometheusRules and update the named ones. Add a name when `kaas-dashboard-recordings` gains a PrometheusRule. |
| `tenants-applicationset.yaml` | One ApplicationSet that creates an Application for every tenant folder. See [Tenant applications](#tenant-applications). |

| Application | Project | Path |
|---|---|---|
| `kaas-demo-kafka` | `kaas-demo-kafka` | `environments/sandbox/kafka` |
| `kaas-c5-postgres` | `kaas-c5-registry` | `environments/sandbox/registry/postgres` |
| `kaas-c5-registry` | `kaas-c5-registry` | `environments/sandbox/registry/application` |
| `kaas-demo-observability` | `kaas-demo-observability` | `environments/sandbox/monitoring/collection` |
| `kaas-dashboard-recordings` | `kaas-dashboard-recordings` | `environments/sandbox/monitoring/recording-rules` |
| `kaas-sbx-tenants-<x>` (from the ApplicationSet) | `kaas-sbx-tenants` | `environments/sandbox/tenants/<x>` |

The operator installs are defined in `operator-applications.yaml`. Since 8 December 2026 every Argo CD Application, AppProject and ApplicationSet on the sandbox reads only from this repository, and no project allows another repository. The Keycloak realm import, the last object whose definition lived elsewhere, is in `environments/sandbox/keycloak/` and is applied by hand.

`monitoring-platform-application.yaml` defines `kaas-demo-monitoring-platform`. It manages the two ConfigMaps under `environments/sandbox/monitoring/platform` that switch user workload monitoring on and set its retention and storage. The broker metrics, the recording rules and the alerts all depend on it. It is for a bare cluster or the sandbox; on a cluster prepared by a platform team those ConfigMaps belong to that team and this file is not applied. Never delete this Application with cascade, because that would switch user workload monitoring off. On the sandbox the live Application and its project read from this repository.

The sandbox shows a newer streams operator version (3.2.2-9) waiting for approval. The pin stays at 3.2.1-10; do not approve the newer InstallPlan as part of a sync.

## Apply (Platform owner)

Projects first, then applications. Applying creates or updates the Argo objects only. It does not sync anything.

```sh
oc apply -f gitops/bootstrap/appprojects.yaml
oc apply -f gitops/bootstrap/applications.yaml
oc get applications.argoproj.io -n openshift-gitops \
  -o custom-columns=NAME:.metadata.name,REPO:.spec.source.repoURL,REV:.status.sync.revision,SYNC:.status.sync.status,HEALTH:.status.health.status
```

On the current sandbox the applications and projects already match these files.

The first `oc apply` on an object created some other way prints a warning about a missing `last-applied-configuration` annotation. That warning is expected.

## Roll out a change

1. Merge the pull request.
2. In `applications.yaml`, set `targetRevision` of each affected app to the new full commit SHA, in a small pull request of its own.
3. After it merges, run `oc apply -f gitops/bootstrap/applications.yaml`.
4. Check the diff of each affected app in Argo. Only the change you expect should be OutOfSync.
5. Sync each affected app by hand. Keep auto-sync and prune off.

Order matters when a change spans apps. Sync Kafka first, then monitoring collection, then rules.

## Tenant applications

Status: **applied to the sandbox on 5 December 2026.** The ApplicationSet took over the two existing
Applications for tenants A and B without a sync and without changing a topic or a user. Tenant A is the pilot
for `auto`; tenant B is `manual`.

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

### Verification on the sandbox (5 December 2026)

Argo CD 3.5.6 (OpenShift GitOps 1.22.3).

| Check | Result |
|---|---|
| Takeover of the two existing Applications | Adopted by name, no sync started, no topic or user modified |
| Tenant A switched to `auto` (PR 29, with a label change on one topic) | Automated policy added and the change synced by Argo CD about 4 minutes after the merge; only that topic changed |
| Tenant B in `manual` | No automated policy, no sync |
| Freeze set, then a change merged for tenant A (PR 30) | "Sync prevented by sync window" logged; OutOfSync and not applied for 9 minutes |
| Freeze removed | Argo CD applied the pending change by itself about 2 minutes later |

A merged tenant change in `auto` mode lands in roughly two to six minutes: the ApplicationSet reads Git every
three minutes and Argo CD refreshes on a similar cycle.

The block is shown in the Argo CD console (a "Sync Window: Deny" badge) and in the application-controller log,
not as a condition on the Application.

### Manual Sync during a freeze (8 December 2026)

Freeze set at 18:34:04 UTC with the command above. A manual Sync of `kaas-sbx-tenants-b` to its current revision
started at 18:34:39 and finished at 18:34:43: `Succeeded`, Synced and Healthy, no object replaced (same UIDs).
The window has `manualSync: true`, so a fix can still be applied by hand. The controller logged "Sync prevented
by sync window" for the application's automatic path right after. The freeze was removed at 18:35:07.

### Migration of tenants A and B (done)

`oc apply -f gitops/bootstrap/appprojects.yaml`, then `oc apply -f gitops/bootstrap/tenants-applicationset.yaml`.
The ApplicationSet adopted `kaas-sbx-tenants-a` and `-b` by name: project `kaas-sbx-tenants`, revision `main`,
both Synced and Healthy. The old projects `kaas-sbx-tenants-a` and `-b` were unused and were removed from
`appprojects.yaml` and the cluster on 7 December.

The ApplicationSet has `preserveResourcesOnDeletion: true`: deleting it, or a `tenant.json`, removes only the
Argo CD Application and leaves the tenant's topics and users on the cluster.

Credential delivery (`tenants/<x>/delivery/`) is part of each tenant's Application: the tenant's `kustomization.yaml` lists `delivery`, and the shared project allows the delivery kinds in `kaas-kafka` and `kaas-demo`. The generator writes it this way for a new tenant.

## Test objects outside Argo

Six older test objects are live in the sandbox: four `kaas-dev-smoke-*` topics, the `kaas-smoke-client` account and the `kaas-dashboard-evidence-platform` rule. Argo lists them under `kaas-demo-kafka` and `kaas-dashboard-recordings`, but their `IgnoreExtraneous` and `Prune=false,Delete=false` annotations keep Argo from removing them. Argo still lists them as OutOfSync with `requiresPruning`, and a sync without prune leaves them alone. They are preserved, with when and why to use them, in [`validation/`](../validation/README.md).
