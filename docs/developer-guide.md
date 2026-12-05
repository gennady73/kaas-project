# Developer guide

You publish or consume events. You don't need cluster admin access.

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
  class Team,Git,App,Kafka,Reg focus
  class Owner,Ops,Check,Argo,Op,Mon dim
  linkStyle 1,2,3,4,5,6,7,8,12,13 stroke:#d0d7de,color:#8c959f
```

Highlighted: the part this guide covers. Grey: the rest of the service, shown for context. The whole map is in [Architecture](architecture.md).

## 1. Get a stream

Open a pull request that adds one file, `tenants/<your-team>/request.yaml`, a filled-in copy of [`tenants/template/request.yaml.template`](../tenants/template/request.yaml.template). It records owners, the topic, the expected size and volume, and the schema. The team name uses lowercase letters, digits and hyphens. Keep the pull request to that one file, or the check refuses it.

The pull request shows the status `kaas/request-check: pending`. Platform reviews the request and runs the [request check](../validation/request-check/README.md), which tests the cluster with your requested settings and posts the verdict on your pull request:

- **success (APPROVE):** Platform merges it and creates your topic and users.
- **failure (REJECT or INCONCLUSIVE):** the run summary names the failed or missing check. Change the request and push. A new commit sets the status back to pending.

The example uses existing tenant A, so it needs no request.

## 2. Agree the event

The producing team owns the event's meaning. Consumers review any change that affects them. For the example:

- **Event:** `OrderCreated` means "Orders saved a new order and accepted it." It says nothing about payment, stock or shipping.
- **Schema:** [`order-created-v1.avsc`](../examples/orders-warehouse/order-created-v1.avsc), with string fields `eventId`, `orderId` and `occurredAt` (RFC3339 UTC).
- **Registry:** group `orders-warehouse-sandbox`, artifact `order-created`, version `1`. Rules are FULL validity and BACKWARD compatibility.
- **Rules:** `eventId` is unique per event and stays the same on retry. A later correction is a new event with the same `orderId`.

Platform publishes approved schema versions with the Registry writer account.

## 3. Receive your connection settings (from Platform)

| Setting | Tenant A value |
|---|---|
| Bootstrap | `kaas-dev-kafka-bootstrap.kaas-kafka.svc:9093` (works only inside the cluster, from `kaas-demo`) |
| Security | `SASL_SSL`, `SCRAM-SHA-512`, keep certificate and hostname checks on |
| Topic / group | `kaas-sbx-a-events` / `kaas-sbx-a-events-group` |
| Producer / consumer user | `kaas-sbx-a-producer` / `kaas-sbx-a-consumer` |
| Passwords | Secrets with those names in `kaas-demo`, key `password`. Mount them, never copy them. |
| Kafka CA | ConfigMap `kaas-r2-cluster-ca`, key `ca.crt` |
| Registry | API URL in [architecture](architecture.md). CA in ConfigMap `kaas-orders-warehouse-registry-ca`. Reader tokens are in Secrets `kaas-orders-warehouse-{orders,warehouse}-registry-token` and last 5 minutes. |
| Limits | Producer 64 KiB/s, consumer 256 KiB/s, 3 MiB maximum record size, 6-hour retention, 1 partition |

## 4. Build your client

[`examples/orders-warehouse`](../examples/orders-warehouse/README.md) is a working reference in Go:

- **Orders:** fetches schema v1 from the Registry and checks its hash. It encodes the event as Avro inside a JSON envelope (`kaas-avro-envelope-v1`) and sends it with `acks=all`.
- **Warehouse:** reads the event, checks and decodes it, writes a receipt file and syncs it to disk, *then* commits the offset.

The envelope is custom to this example. Standard Apicurio serializers would be a separate, agreed change.

## 5. Run, watch, report

Give Operations your logs, receipts and offsets. Watch your lag: unread events expire after 6 hours. To change a topic, access or quota, open a pull request. If something goes wrong, send Operations the time range, the event IDs, the topic and group, and the sanitized error. Never include passwords or tokens.
