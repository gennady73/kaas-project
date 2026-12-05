# Architecture

This is the whole service. Each guide shows the same map with its own part highlighted.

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
    KC[Keycloak]
    PG[(PostgreSQL)]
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
  KC -->|OIDC roles| Reg
  Reg --> PG
  classDef focus fill:#ddf4ff,stroke:#0969da,stroke-width:2px,color:#0a3069
  classDef dim fill:#f6f8fa,stroke:#d0d7de,color:#8c959f
  style People fill:none,stroke:none
  style Config fill:none,stroke:#d0d7de,stroke-dasharray:4
  style Data fill:none,stroke:#d0d7de,stroke-dasharray:4
  style Watch fill:none,stroke:#d0d7de,stroke-dasharray:4
  class Team,Owner,Ops,Git,Check,Argo,Op,App,Kafka,Reg,Mon,KC,PG focus
```

## Components

| Component | Where | Purpose |
|---|---|---|
| Kafka `kaas-dev` | ns `kaas-kafka`, 3 combined broker/controller nodes, 20 Gi each | Carries events. Internal TLS listener on port 9093, SCRAM-SHA-512. |
| Streams operator | cluster | Creates topics and users from `KafkaTopic` and `KafkaUser` resources |
| Apicurio Registry | ns `kaas-c5-registry`, PostgreSQL backend | Stores versioned Avro schemas. API at `https://kaas-c5-registry-api.apps.ocp.rddgh.sandbox3088.opentlc.com/apis/registry/v3` |
| Keycloak | ns `keycloak`, realm `kaas-c5-poc` | Logins and roles for the Registry (`sr-admin`, `sr-developer`, `sr-readonly`) |
| Argo CD | ns `openshift-gitops` | Applies `environments/sandbox/*`. Sync is manual only. |
| Monitoring | `environments/sandbox/monitoring/` | Broker metrics, plus six recording rules (scrape problem, missing metrics, under-min-ISR, under-replicated, offline partitions, active controllers) |

## Key boundaries

- **Configuration goes through Git and Argo. Events go directly** from clients to Kafka.
- **Kafka access and Registry access are separate.** A Registry role gives no Kafka permission, and Kafka ACLs give no Registry access.
- **Isolation** comes from the listener allowing only `kaas-kafka` and `kaas-demo` as client namespaces, together with per-user ACLs. This is not full multi-tenant isolation.
- **Durability:** RF 2, minimum in-sync replicas 2, `acks=all`. If only one replica is in sync, writes stop. Retention is 6 hours, which is a buffer, not an archive.
- **These are sandbox settings**, not production sizing. PostgreSQL runs a single instance.
