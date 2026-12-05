# Kafka as a Service (KaaS) on OpenShift

KaaS gives application teams a governed event stream. Kafka carries the events, Apicurio Registry stores the event definitions, and reviewed Git configuration (applied by hand through Argo CD) controls topics, accounts, permissions and quotas.

The service is running in the sandbox cluster. This repository describes it and shows how to use it. It does not install it.

## Start here

| You are | Read |
|---|---|
| Application developer (you publish or consume events) | [Developer guide](docs/developer-guide.md) |
| Platform owner (you configure and give access) | [Platform guide](docs/platform-guide.md) |
| Architect / service owner (you own the service as a whole) | [Architecture](docs/architecture.md) and [service contract](docs/service-contract.md) |
| Operations (you watch it and handle incidents) | [Operations](docs/operations.md) |

## Repository layout

| Path | What it is |
|---|---|
| `environments/sandbox/` | The live service configuration: Kafka, Registry with PostgreSQL, monitoring, and tenants A and B. Argo CD syncs these by hand. |
| `tenants/template/` | Request, topic and user templates for a new tenant |
| `gitops/` | Argo CD AppProjects and Applications that deploy `environments/sandbox/` |
| `validation/` | Tests that back a decision: the request check (run from GitHub on an in-cluster runner), a proposed 24-hour simulation, and the evidence store dashboard |
| `examples/orders-warehouse/` | A working example: Orders publishes `OrderCreated` and Warehouse processes it. Includes source, schema, Job manifest and a [reference run](examples/orders-warehouse/README.md#the-reference-run) to compare against. |

## How it works, end to end

```mermaid
flowchart LR
  subgraph Request
    direction TB
    S1["1. Team opens a request PR"] --> S2["2. Owner starts the request check"]
    S2 --> S3["3. Runner tests the cluster and posts the verdict"]
  end
  subgraph Provision
    direction TB
    S4["4. Owner merges, writes the tenant's topic and users, pins the commit"] --> S5["5. Owner syncs Argo CD"]
    S5 --> S6["6. Operator creates the topic, users, ACLs and quotas"]
    S6 --> S7["7. Owner delivers credentials, CA and Registry tokens"]
  end
  subgraph Use
    direction TB
    S8["8. Team's apps send and read events, with schemas from the Registry"] --> S9["9. Alerts show in the console, Operations watches and responds"]
  end
  S3 -->|APPROVE| S4
  S3 -->|REJECT: change the request| S1
  S7 --> S8
  classDef manual fill:#fff8c5,stroke:#9a6700,color:#3b2300
  classDef auto fill:#dafbe1,stroke:#1a7f37,color:#0f3d1f
  classDef team fill:#ffffff,stroke:#8c959f,color:#24292f
  class S1,S8 team
  class S2,S4,S5,S7,S9 manual
  class S3,S6 auto
```

Yellow steps are done by hand today, green steps are automatic, and white steps are the application team's own work. Registry tokens last 5 minutes and don't refresh, so step 7 is repeated before each run. Not there yet: a self-service portal, a generated connection package, and alert delivery by email or chat. See [service contract](docs/service-contract.md#limits-and-gaps).

History, qualification records and earlier decision documents remain in [gennady73/kaas](https://github.com/gennady73/kaas).
