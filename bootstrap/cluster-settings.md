# Per-cluster settings

Values that differ from cluster to cluster. Today they are written directly into the files below, which is why
the repository installs only on the sandbox. The goal is one settings overlay per cluster, with every other
file free of these values.

| Setting | Sandbox value | Where it is written today |
|---|---|---|
| Registry API address | `kaas-c5-registry-api.apps.ocp.rddgh.sandbox3088.opentlc.com` | `environments/sandbox/registry/application/resources.yaml`, `examples/orders-warehouse/deploy/config-tenant-a.json`, `deploy/job-tenant-a.yaml`, `main.go` (fixed in code), `tools/registry-tokens/issue-tokens.py`, `docs/architecture.md` |
| Registry UI address | `kaas-c5-registry-ui.apps.ocp.rddgh.sandbox3088.opentlc.com` | `environments/sandbox/registry/application/resources.yaml` |
| Identity provider issuer | `sso.apps.ocp.rddgh.sandbox3088.opentlc.com/realms/kaas-c5-poc` | `environments/sandbox/registry/application/resources.yaml`, `tools/registry-tokens/issue-tokens.py` |
| Storage class | `gp3-csi` (the sandbox has no default class) | `environments/sandbox/kafka/resources.yaml`, `environments/sandbox/registry/postgres/resources.yaml`, `environments/sandbox/monitoring/platform/user-workload-monitoring-config.yaml` (bare cluster only) |
| Git repository address | `https://github.com/gennady73/kaas-project.git` | `gitops/bootstrap/applications.yaml`, `appprojects.yaml`, `operator-applications.yaml`, `monitoring-platform-application.yaml`, `tenants-applicationset.yaml` |
| Operator catalog source | `redhat-operators` | The three Subscriptions under `environments/sandbox/` |
| Argo CD namespace | `openshift-gitops` | Every file under `gitops/bootstrap/` |
| Registry address used by the example | `kaas-c5-registry-app-tls.kaas-c5-registry.svc:8443` (in the cluster; no load balancer address since 8 December 2026) | `examples/orders-warehouse/main.go` (fixed in code), `deploy/config-tenant-a.json`, `deploy/job-tenant-a.yaml` |
| Request check runner | GitHub repository and credential | `validation/request-check/runner/scale-set-values.yaml` |

Order of work:

1. Introduce `environments/<cluster>/settings` with the values above, and make the Registry, Kafka and Argo CD
   files take them from there.
2. Make the example read the Registry address from its configuration instead of the code. (It already reaches
   the Registry inside the cluster, so no load balancer address is needed.)
3. Add a second environment folder for a rehearsal cluster and install from it.
