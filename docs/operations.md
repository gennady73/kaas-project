# Operations

You watch the service, coordinate changes and lead incidents. Platform fixes configuration and access. Application teams own their processing.

```mermaid
flowchart LR
  subgraph People[" "]
    direction TB
    Team([Application team])
    Owner([Platform owner])
    Ops([Operations])
  end
  subgraph Config["Configuration path"]
    direction LR
    Git[Git: kaas-project]
    Check[Request check runner]
    Argo[Argo CD]
    Op[Streams operator]
  end
  subgraph Data["Event path"]
    direction LR
    App[Producer and consumer apps]
    Kafka[(Kafka kaas-dev)]
    Reg[Apicurio Registry]
  end
  subgraph Watch["Watching"]
    Mon[Monitoring and alerts]
  end
  Team -->|request PR| Git
  Owner -->|starts| Check
  Check -->|verdict| Git
  Git -->|pinned commit| Argo
  Owner -->|syncs| Argo
  Argo --> Op
  Op -->|topics, users, ACLs, quotas| Kafka
  Owner -->|credentials, CA, tokens| App
  Owner -->|publishes schemas| Reg
  Team -->|builds and runs| App
  App <-->|events| Kafka
  App -.->|reads schema| Reg
  Kafka -->|metrics| Mon
  Mon -->|alerts| Ops
  classDef focus fill:#ddf4ff,stroke:#0969da,stroke-width:2px,color:#0a3069
  classDef dim fill:#f6f8fa,stroke:#d0d7de,color:#8c959f
  style People fill:none,stroke:none
  style Config fill:none,stroke:#d0d7de,stroke-dasharray:4
  style Data fill:none,stroke:#d0d7de,stroke-dasharray:4
  style Watch fill:none,stroke:#d0d7de,stroke-dasharray:4
  class Ops,Check,Argo,App,Kafka,Mon focus
  class Team,Owner,Git,Op,Reg dim
  linkStyle 0,1,2,3,4,5,6,7,8,9,11 stroke:#d0d7de,color:#8c959f
```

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

**Alerts:** `kaas-alerts` (in `environments/sandbox/monitoring/recording-rules/alerts.yaml`) raises offline partitions, under-min-ISR, under-replication, controller problems, missing broker metrics, high consumer lag and a down exporter. They show under Observe → Alerting. **No notification route is configured yet**, so they don't reach anyone by email or chat until one is added.

## Changes

1. The application team opens a pull request.
2. For a topic request, Platform runs the request check. The pull request can merge only after APPROVE.
3. Platform reviews the diff, merges and pins the commit, then syncs the one Application by hand.
4. Operations confirms the resources are Ready.

Be careful with changes to retention, partitions and credentials: they can't simply be reverted with Git.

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
