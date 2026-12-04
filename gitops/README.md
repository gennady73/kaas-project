# Argo CD source settings

Each `*.source-patch.json` file is the `spec.source` patch for one existing Argo CD Application in `openshift-gitops`. Each one points the Application at `https://github.com/gennady73/kaas-project.git`, pinned to a reviewed commit.

`environments/sandbox/` at that commit is byte-identical to what Argo synced from `gennady73/kaas` at `328468f`. So repointing changes the source only. Argo should report **Synced** with no resource changes.

## Apply (Platform owner)

```sh
for app in kaas-demo-kafka kaas-c5-postgres kaas-c5-registry kaas-demo-observability \
           kaas-dashboard-recordings kaas-sbx-tenants-a kaas-sbx-tenants-b; do
  oc patch application.argoproj.io/$app -n openshift-gitops --type merge \
     --patch-file gitops/$app.source-patch.json
done
oc get applications.argoproj.io -n openshift-gitops \
  -o custom-columns=NAME:.metadata.name,REPO:.spec.source.repoURL,REV:.status.sync.revision,SYNC:.status.sync.status,HEALTH:.status.health.status
```

Expect each app to show the new revision with `Synced` and `Healthy`. If one shows `OutOfSync`, stop: don't sync it. Compare its diff first.

## Later changes

Merge a pull request, set `targetRevision` in the affected patch to the new full commit SHA, re-apply that one patch, and sync that Application by hand. Keep auto-sync and prune off.

Not managed here: `kaas-c5-operator`, `kaas-demo-operator` and `kaas-demo-monitoring-platform` still read their original sources.
