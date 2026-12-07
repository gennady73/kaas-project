# Operations

You watch the service, coordinate changes and lead incidents. Platform fixes configuration and access. Application teams own their processing.

[![System map, operations part highlighted](diagrams/map-operations.svg)](diagrams/map-operations.svg?raw=true)

<sub>Click the image to open it full screen and zoom.</sub>

Highlighted: the part this guide covers. Grey: the rest of the service, shown for context. The whole map is in [Architecture](architecture.md).

## What to watch

| What | How |
|---|---|
| Broker health: ISR, under-replicated or offline partitions, controllers, scrape problems | Recording rules `kaas:broker_*` in OpenShift monitoring |
| Storage, CPU and memory, Registry and PostgreSQL pods, certificate expiry | Standard OpenShift monitoring. No KaaS rules cover these. |
| Consumer lag | `kaas:consumergroup_lag` by group and topic, from Kafka Exporter (`kaas:kafka_exporter_up` shows whether it is scraped) |
| Processing errors | From the application teams |
| Argo sync state | `oc get applications -n openshift-gitops` |
| Request check runner | `oc get pods -n arc-systems` shows the controller and the `kaas-request-check` listener Running. If a check stays queued, look there first. When the GitHub token expires, the runner stops taking jobs; renew it as in the [runner README](../validation/request-check/runner/README.md). |

**Alerts:** `kaas-alerts` (in `environments/sandbox/monitoring/recording-rules/alerts.yaml`) raises offline partitions, under-min-ISR, under-replication, controller problems, missing broker metrics, high consumer lag, a down exporter and a user throttled by its quota (`KaasClientThrottled`, covering tenants A and B only, because the broker metrics configuration names those users). On 7 December 2026 a test producer held above tenant A's quota made this alert go pending within about a minute, fire after its 10 minutes, appear in the platform Alertmanager, and clear about 2.5 minutes after the producer stopped. The brokers report a user's throttle time only while that client is active, so the rule shows no data between client runs. There is no disk or network capacity alert yet. They show under Observe → Alerting. **No notification route is configured yet**, so they don't reach anyone by email or chat until one is added.

## Changes

1. The application team opens a pull request.
2. For a topic request, Platform runs the request check. The pull request can merge only after APPROVE.
3. Platform reviews the diff, merges and pins the commit, then syncs the one Application by hand.
4. Operations confirms the resources are Ready.

Be careful with changes to retention, partitions and credentials: they can't simply be reverted with Git.

A change to a topic's `replicas` is carried out by Cruise Control, which moves data between brokers. The `KafkaTopic` shows the change in its status until it is done. Kafka's own topics (`__consumer_offsets`, `__transaction_state`) are not `KafkaTopic` resources: the broker setting applies only when they are first created, so on a cluster that already has them, raise their replication with `kafka-reassign-partitions.sh`. On the sandbox `__consumer_offsets` was raised to 3 replicas this way. The three `strimzi.cruisecontrol.*` topics still have 2; they hold only Cruise Control's metric samples.

## Capacity checks

Before raising a tenant's quotas, onboarding a much larger tenant, or after a Kafka upgrade, plan a [24-hour activity simulation](../validation/README.md#24-hour-activity-simulation-proposed) with Platform. It is proposed and not built yet.

## Incidents

1. **Scope it:** time range, topic and group, business impact, and how much of the 6-hour retention is left.
2. **Collect:** the application's errors, event IDs, and ACK, receipt and commit records, plus Platform's findings on Kafka, Registry, access and trust.
3. **Preserve:** keep partial receipts, logs and offsets. Don't reset offsets, overwrite receipts or retry blindly. A send that timed out may still have reached Kafka.
4. **Reconcile:** the application owners match sent, acknowledged, stored and committed events, and only then decide on a retry or replay.
5. **Record** what happened and what is still uncertain.

## Example run evidence

Each example run stores its journal and receipts on PVC `kaas-demo/kaas-r2-native-evidence` under `orders-warehouse/<runId>/`. Copy them, with their hashes, into `examples/orders-warehouse/result/<runId>/`. Why the result is kept, and how it's used, is in [the reference run](../examples/orders-warehouse/README.md#the-reference-run).
