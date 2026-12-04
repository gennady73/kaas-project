# Argo CD source settings

Each `*.source-patch.json` file is the `spec.source` patch for one existing Argo CD Application in `openshift-gitops`. Each one points the Application at `https://github.com/gennady73/kaas-project.git`, pinned to a reviewed commit.

The pinned commit is `f3b6c82`, which includes consumer lag (PR 3) and alert rules (PR 4). Four apps are unchanged from what Argo synced from `gennady73/kaas` at `328468f`: `kaas-c5-postgres`, `kaas-c5-registry`, `kaas-sbx-tenants-a` and `kaas-sbx-tenants-b`. Three apps carry new resources:

| Application | What changes on sync |
|---|---|
| `kaas-demo-kafka` | The Kafka CR gains `kafkaExporter`. Strimzi starts a `kaas-dev-kafka-exporter` pod. Adding the exporter alone should not roll the brokers. |
| `kaas-demo-observability` | Adds the `kaas-dev-kafka-exporter` PodMonitor. |
| `kaas-dashboard-recordings` | Adds the `kaas-consumer-lag` recording rules and the `kaas-alerts` alert rules. |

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

Expect the four unchanged apps to show the new revision with `Synced` and `Healthy`. Expect the three apps above to show `OutOfSync` with only the listed additions. If any other app shows `OutOfSync`, or a diff holds anything else, stop and compare first.

## Sync the three changed apps (Platform owner)

Sync by hand, in this order, and wait between steps:

1. `kaas-demo-kafka`. Wait until `oc get pods -n kaas-kafka -l strimzi.io/name=kaas-dev-kafka-exporter` shows the pod `Running`, and the Kafka CR is `Ready`.
2. `kaas-demo-observability`.
3. `kaas-dashboard-recordings`.

Then check in Observe > Metrics that `kaas:kafka_exporter_up` is 1 and that `kaas:consumergroup_lag` has a series for `kaas-sbx-a-events-group`. Alerts appear under Observe > Alerting. No notification route is configured, so they are not sent anywhere yet.

## Later changes

Merge a pull request, set `targetRevision` in the affected patch to the new full commit SHA, re-apply that one patch, and sync that Application by hand. Keep auto-sync and prune off.

Not managed here: `kaas-c5-operator`, `kaas-demo-operator` and `kaas-demo-monitoring-platform` still read their original sources.
