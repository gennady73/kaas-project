# Platform guide

You configure the service and give teams access. You don't decide what events mean.

## What is already running

| Argo CD Application (`openshift-gitops`) | Path in this repo |
|---|---|
| `kaas-demo-kafka` | `environments/sandbox/kafka` |
| `kaas-c5-postgres` / `kaas-c5-registry` | `environments/sandbox/registry/{postgres,application}` |
| `kaas-demo-observability` / `kaas-dashboard-recordings` | `environments/sandbox/monitoring/{collection,recording-rules}` |
| `kaas-sbx-tenants-a` / `kaas-sbx-tenants-b` | `environments/sandbox/tenants/{a,b}` |

All of them sync manually: no auto-sync, no prune. They are defined in [`gitops/bootstrap/`](../gitops/bootstrap/) and pinned to commits of this repo; see [`gitops/README.md`](../gitops/README.md) for how to apply and update them.

## Onboard a tenant

1. **Review the request** (a filled-in `tenants/template/request.yaml.template`).
   Before approving, run the [request smoke test](../validation/README.md#request-smoke-test) with the requested topic settings, and attach its evidence record to the request. The record decides: approve if every check passes, reject if any fails.
2. **Write the resources** in a new `environments/sandbox/tenants/<x>/` folder, using [`topic.yaml.template`](../tenants/template/topic.yaml.template) and [`user.yaml.template`](../tenants/template/user.yaml.template):
   - **Topic:** partitions, RF 2, `min.insync.replicas` 2, retention, maximum message size.
   - **Users:** a separate producer and consumer. Use literal topic and group ACLs, and quotas.
   - Copy `tenants/a/` as the model.
3. **Merge, pin the commit, then sync** the tenant's Argo Application by hand. Check that the `KafkaTopic` and `KafkaUser` resources show `Ready=True`.
4. **Deliver access** to the team's namespace. The operator creates each user's password Secret in `kaas-kafka`; copy it to the team's namespace. Also supply the Kafka CA (`kaas-r2-cluster-ca`). Client namespaces must be listed as listener peers in `environments/sandbox/kafka/resources.yaml`; today only `kaas-demo` is.
5. **Send the team the connection table** from the [developer guide](developer-guide.md#3-receive-your-connection-settings-from-platform), filled in for them.

## Schemas

Publish approved versions with the `c5-writer` account (role `sr-developer`). [`registry-v1-publication.json`](../examples/orders-warehouse/deploy/registry-v1-publication.json) shows the exact API calls. Never overwrite a published version, and never change the global rules.

## Registry tokens for the example

Applications read schemas with short-lived reader tokens. [`tools/registry-tokens/issue-tokens.py`](../examples/orders-warehouse/tools/registry-tokens/) logs in as `c5-reader` (using the in-cluster bootstrap Secret) and creates the two token Secrets in `kaas-demo`:

- Run it with `--deliver --authority <reference>`.
- It stops if the Secrets already exist, so delete expired ones first.
- Tokens last 300 seconds, so issue them just before a run.
