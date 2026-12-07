# Service contract

The contract is what crosses the line between the application teams and the service: events, schemas and change requests.

[![The service contract interface](diagrams/contract.svg)](diagrams/contract.svg?raw=true)

<sub>Click the image to open it full screen and zoom.</sub>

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
| Durability | RF 3, minimum in-sync replicas 2. Writes continue with one broker down. Producers must use `acks=all`. |
| Retention | 6 hours, delete policy. Not an archive. |
| Size limits | 3 MiB per record on the broker. The client's own limits also apply. |
| Rate limits | Quotas per user, e.g. producer 64 KiB/s and consumer 256 KiB/s for tenant A. Kafka enforces a quota on each broker separately, so with three brokers a client can briefly move up to three times its quota. Quotas protect the cluster; they are not a guarantee or a billing measure. |
| Access | TLS with SCRAM per user, literal topic and group ACLs, Registry roles through Keycloak |
| Changes | Pull request, review, then Argo sync: automatic for a tenant in `auto` mode, manual for a tenant in `manual` mode and for the platform itself. No automatic topic creation. A new or changed topic request merges only after the request check approves it. |

## What applications must do

- Treat a send as done only after `acks=all` returns. Keep event IDs stable on retry.
- Store your result durably *before* committing the offset, and make reprocessing safe.
- Keep your lag well inside 6 hours, including any outage and catch-up time.
- Stay within your quotas, and ask before increasing size or rate.
- Expect to be slowed down, not refused, when you exceed a quota: the broker delays your client so that its rate equals the quota. A producer that keeps sending faster than its quota builds a backlog, and records that wait longer than the producer's `delivery.timeout.ms` (2 minutes by default) fail with a timeout. In a sandbox test at about 8 times the quota, 535 records failed this way; at 1.6 times the quota with a 10-minute delivery timeout, none did. Limit your send rate or handle these send errors.

## Limits and gaps

- **Encryption at rest:** Kafka does not encrypt stored data. It depends on the storage class under the brokers, which is not verified for the sandbox. Sensitive fields need encryption in the client.
- **Partitions:** a topic's partition count can never be reduced, and an increase changes which partition a key goes to, so ordering by key is not kept across the change.
- **Manual:** starting the request check for a request from a fork, Argo sync for the platform applications and for tenants in `manual` mode (tenant B), the forced refresh of a delivered Secret after a password rotation, Registry tokens (5 minutes, no refresh).
- **Missing:**
  - alert delivery (alert rules exist, including consumer lag; no notification route sends them anywhere)
  - outside-cluster access
  - a standard serializer (the example uses a custom envelope)
  - per-tenant namespaces
  - production sizing
  - backup and restore for Registry and PostgreSQL
- **Tested:** the four-event [reference run](../examples/orders-warehouse/README.md#the-reference-run), one controlled follower restart, and one request check from GitHub (tenant c sample, APPROVE). After the move to RF 3 on 5 December 2026: one request check from the command line (tenant c sample, APPROVE), and one broker restart during a 3-minute run on a smoke topic (1800 records at 10 per second, `acks=all`: all acknowledged, all received once, no failed offset commit). Nothing broader is qualified.
