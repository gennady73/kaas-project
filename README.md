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
| `tenants/` | The request template for a new tenant, and the generator that turns a request into its topic and user files |
| `gitops/` | Argo CD AppProjects and Applications that deploy `environments/sandbox/` |
| `validation/` | Tests that back a decision: the request check (run from GitHub on an in-cluster runner), a proposed 24-hour simulation, and the evidence store dashboard |
| `examples/orders-warehouse/` | A working example: Orders publishes `OrderCreated` and Warehouse processes it. Includes source, schema, Job manifest and a [reference run](examples/orders-warehouse/README.md#the-reference-run) to compare against. |

## How it works, end to end

[![How KaaS works, end to end](docs/diagrams/flow.svg)](docs/diagrams/flow.svg?raw=true)

<sub>Click the image to open it full screen and zoom.</sub>

Yellow steps are done by hand today, green steps are automatic, and white steps are the application team's own work. Registry tokens last 5 minutes and don't refresh, so step 7 is repeated before each run. Not there yet: a self-service portal, a generated connection package, and alert delivery by email or chat. See [service contract](docs/service-contract.md#limits-and-gaps).
