# Service contract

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
| Changes | Pull request, review, manual sync. No automatic topic creation. |

## What applications must do

- Treat a send as done only after `acks=all` returns. Keep event IDs stable on retry.
- Store your result durably *before* committing the offset, and make reprocessing safe.
- Keep your lag well inside 6 hours, including any outage and catch-up time.
- Stay within your quotas, and ask before increasing size or rate.

## Limits and gaps

- **Manual:** onboarding, credential delivery, Registry tokens (5 minutes, no refresh).
- **Missing:**
  - alert notification routing (alert rules exist; nothing is sent)
  - consumer-lag metrics
  - alert delivery
  - outside-cluster access
  - a standard serializer (the example uses a custom envelope)
  - per-tenant namespaces
  - production sizing
  - backup and restore for Registry and PostgreSQL
- **Tested:** the four-event example (Dec 4, 2026), and one controlled follower restart. Nothing broader is qualified.
