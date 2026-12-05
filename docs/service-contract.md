# Service contract

The contract is what crosses the line between the application teams and the service: events, schemas and change requests.

```mermaid
flowchart LR
  subgraph Apps["Application teams"]
    App[Producer and consumer apps]
    Team([Team])
  end
  subgraph Service["KaaS service"]
    Kafka[(Kafka)]
    Reg[Apicurio Registry]
    Git[Git and request check]
  end
  App <-->|"events: acks=all, quotas, 6 h retention, 3 MiB max"| Kafka
  App -.->|"schemas: read with short-lived tokens"| Reg
  Team -->|"changes: pull request, checked and reviewed"| Git
  classDef focus fill:#ddf4ff,stroke:#0969da,stroke-width:2px,color:#0a3069
  classDef dim fill:#f6f8fa,stroke:#d0d7de,color:#8c959f
  class App,Team dim
  class Kafka,Reg,Git focus
```

## Roles

| Role | Owns | Hands to |
|---|---|---|
| Architect / service owner | Service scope, limits, support commitments, this contract | Everyone: the rules below |
| Platform owner | Config review and manual Argo sync, network and trust, credential delivery and renewal, schema publication | Developers: connection settings. Ops: service findings. |
| Application teams (producer owns the event; consumers review changes) | Event meaning, client code, durable processing, retry and replay decisions | Ops: logs, receipts, offsets, impact |
| Operations | Watching the service, first response, coordinating incidents | Everyone: a reconciled outcome |

Contacts, support hours and a backup responder are not assigned yet. Fill them in before a real team relies on the service.

## What the service provides (sandbox)

| Item | Value |
|---|---|
| Durability | RF 2, minimum in-sync replicas 2. Producers must use `acks=all`. |
| Retention | 6 hours, delete policy. Not an archive. |
| Size limits | 3 MiB per record on the broker. The client's own limits also apply. |
| Rate limits | Quotas per user, e.g. producer 64 KiB/s and consumer 256 KiB/s for tenant A |
| Access | TLS with SCRAM per user, literal topic and group ACLs, Registry roles through Keycloak |
| Changes | Pull request, review, manual sync. No automatic topic creation. A new or changed topic request merges only after the request check approves it. |

## What applications must do

- Treat a send as done only after `acks=all` returns. Keep event IDs stable on retry.
- Store your result durably *before* committing the offset, and make reprocessing safe.
- Keep your lag well inside 6 hours, including any outage and catch-up time.
- Stay within your quotas, and ask before increasing size or rate.

## Limits and gaps

- **Manual:** starting the request check, Argo sync, credential delivery, Registry tokens (5 minutes, no refresh).
- **Missing:**
  - alert delivery (alert rules exist, including consumer lag; no notification route sends them anywhere)
  - outside-cluster access
  - a standard serializer (the example uses a custom envelope)
  - per-tenant namespaces
  - production sizing
  - backup and restore for Registry and PostgreSQL
- **Tested:** the four-event [reference run](../examples/orders-warehouse/README.md#the-reference-run), one controlled follower restart, and one request check from GitHub (tenant c sample, APPROVE). Nothing broader is qualified.
