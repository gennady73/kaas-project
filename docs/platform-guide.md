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

The platform applications sync manually and are pinned to commits of this repo. The tenant applications come from one ApplicationSet, follow `main`, and sync automatically or manually according to each tenant's `tenant.json` (tenant A is `auto`, tenant B is `manual`). Nothing prunes. They are defined in [`gitops/bootstrap/`](../gitops/bootstrap/); see [`gitops/README.md`](../gitops/README.md) for how to apply and update them.

## Onboard a tenant

1. **Review and check the request** (`tenants/<x>/request.yaml`, a filled-in `tenants/template/request.yaml.template`, alone in its pull request).
   The check starts by itself for a request from a branch of this repository. For a request from a fork, read it first, then run **Actions > Request check > Run workflow** with the PR number. It takes about 3 minutes and posts `kaas/request-check` on the PR; the evidence folder is kept as a workflow artifact for 30 days. The verdict decides: merge on APPROVE, close the PR with the verdict as the reason on REJECT, and fix the run and run again on INCONCLUSIVE. The ruleset on `main` blocks the merge until the status is `success`. If the runner is down, `run_check.py` does the same from your own `oc` session; see the [request check README](../validation/request-check/README.md#run-a-check-on-the-cluster) and the [runner README](../validation/request-check/runner/README.md).
2. **Generate the resources** from the merged request:
   ```sh
   python3 tenants/generate.py tenants/<x>/request.yaml
   ```
   It writes `environments/sandbox/tenants/<x>/` (one `KafkaTopic`, a producer and a consumer `KafkaUser` with literal topic and group ACLs and the requested quotas) and adds the tenant to `environments/sandbox/tenants/kustomization.yaml`. It needs Python 3 with PyYAML and never contacts the cluster.
   - The tenant ID is `kaas-sbx-<x>`, the topic must start with `kaas-sbx-<x>-`, and the consumer group is `<topic>-group`.
   - Replication, minimum in-sync replicas and the namespace come from [`tenants/defaults.json`](../tenants/defaults.json), not from the request.
   - A request outside the platform limits in `checks.json` is refused. `--check` reports whether the committed files still match the request.
   - It covers one topic per request. Write a second topic by hand, as tenants A and B have, using [`topic.yaml.template`](../tenants/template/topic.yaml.template) and [`user.yaml.template`](../tenants/template/user.yaml.template).
   - It also writes `tenant.json`, which holds the tenant's sync mode (`auto` or `manual`). A new tenant gets its Argo Application from that file and needs nothing in `gitops/bootstrap/`. See the [Argo CD README](../gitops/README.md#tenant-applications).
3. **Merge.** Within a few minutes the ApplicationSet creates or updates the tenant's Argo Application. In `auto` mode Argo applies the change by itself; in `manual` mode, sync the Application by hand. Check that the `KafkaTopic` and `KafkaUser` resources show `Ready=True`.
4. **Deliver access** to the team's namespace. The operator creates each user's password Secret in `kaas-kafka`; copy it to the team's namespace. Also supply the Kafka CA (`kaas-r2-cluster-ca`). Client namespaces must be listed as listener peers in `environments/sandbox/kafka/resources.yaml`; today only `kaas-demo` is. This copy is automatic: the tenant's Argo Application also applies its `delivery/` folder, and the External Secrets Operator then delivers `<user>-kafka` Secrets into `kaas-demo`. The generator writes the delivery files for a new tenant. See `environments/sandbox/external-secrets/README.md`.
5. **Send the team the connection table** from the [developer guide](developer-guide.md#3-receive-your-connection-settings-from-platform), filled in for them.

## Schemas

Publish approved versions with the `c5-writer` account (role `sr-developer`). [`registry-v1-publication.json`](../examples/orders-warehouse/deploy/registry-v1-publication.json) shows the exact API calls. Never overwrite a published version, and never change the global rules.

## Registry tokens for the example

Applications read schemas with short-lived reader tokens. [`tools/registry-tokens/issue-tokens.py`](../examples/orders-warehouse/tools/registry-tokens/) logs in as `c5-reader` (using the in-cluster bootstrap Secret) and creates the two token Secrets in `kaas-demo`:

- Run it with `--deliver --authority <reference>`.
- It stops if the Secrets already exist, so delete expired ones first.
- Tokens last 300 seconds, so issue them just before a run.
