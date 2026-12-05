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
| `examples/orders-warehouse/` | A working example: Orders publishes `OrderCreated` and Warehouse processes it. Includes source, schema, Job manifest and the latest passing run. |

## Proof that it works

On December 4, 2026, run `demo-20261204-1844` sent four schema-checked events from Orders to Warehouse through tenant A. All four were received and stored, offsets moved from 6033 to 6037, and lag ended at zero. The details are in [examples/orders-warehouse/result](examples/orders-warehouse/result/demo-20261204-1844/README.md).

## What is manual today

Argo syncs, credential delivery, and Registry token issue (tokens last 5 minutes and do not refresh) are manual. A tenant request is checked by the [request check](validation/request-check/runner/README.md): the owner starts it from GitHub, it runs on the cluster, and its verdict is a required status on the request pull request. There is no self-service portal, no generated connection package and no alert delivery. See [service contract](docs/service-contract.md#limits-and-gaps).

History, qualification records and earlier decision documents remain in [gennady73/kaas](https://github.com/gennady73/kaas).
