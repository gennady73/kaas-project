# Platform guide

You configure the service and give teams access. You don't decide what events mean.

[![System map, platform part highlighted](diagrams/map-platform.svg)](diagrams/map-platform.svg?raw=true)

<sub>Click the image to open it full screen and zoom.</sub>

Highlighted: the part this guide covers. Grey: the rest of the service, shown for context. The whole map is in [Architecture](architecture.md).

## What is already running

| Argo CD Application (`openshift-gitops`) | Path in this repo |
|---|---|
| `kaas-demo-kafka` | `environments/sandbox/kafka` |
| `kaas-c5-postgres` / `kaas-c5-registry` | `environments/sandbox/registry/{postgres,application}` |
| `kaas-demo-observability` / `kaas-dashboard-recordings` | `environments/sandbox/monitoring/{collection,recording-rules}` |
| `kaas-sbx-tenants-a` / `kaas-sbx-tenants-b` | `environments/sandbox/tenants/{a,b}` |

All of them sync manually: no auto-sync, no prune. They are defined in [`gitops/bootstrap/`](../gitops/bootstrap/) and pinned to commits of this repo; see [`gitops/README.md`](../gitops/README.md) for how to apply and update them.

## Onboard a tenant

1. **Review and check the request** (`tenants/<x>/request.yaml`, a filled-in `tenants/template/request.yaml.template`, alone in its pull request).
   The check starts by itself for a request from a branch of this repository. For a request from a fork, read it first, then run **Actions > Request check > Run workflow** with the PR number. It takes about 3 minutes and posts `kaas/request-check` on the PR; the evidence folder is kept as a workflow artifact for 30 days. The verdict decides: merge on APPROVE, close the PR with the verdict as the reason on REJECT, and fix the run and run again on INCONCLUSIVE. The ruleset on `main` blocks the merge until the status is `success`. If the runner is down, `run_check.py` does the same from your own `oc` session; see the [request check README](../validation/request-check/README.md#run-a-check-on-the-cluster) and the [runner README](../validation/request-check/runner/README.md).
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
