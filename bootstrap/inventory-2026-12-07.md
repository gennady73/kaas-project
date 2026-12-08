# Inventory: sandbox against this repository (7 December 2026)

A read-only comparison of the sandbox (OpenShift 4.21.42) with this repository at `v0.1.0-alpha.4` and with the
older `kaas-demo` repository. It answers one question: what does the platform depend on that this repository
does not define yet? Nothing on the cluster was changed, and no Secret value was read.

Update 8 December 2026: nothing on the platform reads from the older repositories any more; the realm import
was copied here. Since the inventory, the operator installs, three namespaces and three controller Roles were added to this
repository (`environments/sandbox/operators/`, `gitops/bootstrap/namespaces.yaml`,
`gitops/bootstrap/controller-access.yaml`). The tables show the state after that change.

"Here" means this repository. "Cluster only" means the object was created by hand and exists in no repository.

## Operators

| Operator | Version on the sandbox | Approval | Defined | Needed |
|---|---|---|---|---|
| streams for Apache Kafka | 3.2.1-10 | Manual | Here. The live Application reads this repository since 7 December | Yes |
| Apicurio Registry 3 | 3.3.4-r1 | Manual | Here, same remark | Yes |
| External Secrets | 1.3.0 | Automatic on the sandbox; Manual in git since 7 December, not applied yet | Here | Yes |
| Keycloak (RHBK) | 26.4.18 | Automatic | Cluster only | Yes for Registry login, unless the cluster provides an identity provider |
| OpenShift GitOps | 1.22.3 | Manual | Cluster only | Yes, expected from the platform team |
| Request check runner (two Helm releases) | | | Values here, installed by hand | Optional |

## Namespaces

| Namespace | Defined | Needed |
|---|---|---|
| `kafka-operator`, `kaas-kafka`, `kaas-c5-registry` | Here | Yes |
| `external-secrets-operator`, `arc-runners` | Here | Yes / optional |
| `kaas-demo` (client namespace) | Cluster only, created with `oc new-project` | Yes |
| `keycloak` | Cluster only | Yes if Keycloak is bundled |
| `arc-systems` | Cluster only, created by Helm | Optional |

## Argo CD

| Object | Defined | Needed |
|---|---|---|
| Five platform Applications, the tenant ApplicationSet and their projects | Here | Yes |
| Applications `kaas-demo-operator`, `kaas-c5-operator` and project `kaas-demo` | Here; the live objects read this repository since 7 December | Yes |
| Application and project `kaas-demo-monitoring-platform` | Here; the live objects read this repository since 7 December. It manages the two user workload monitoring ConfigMaps. An earlier version of this line said it renders nothing, which was wrong | Yes on a bare cluster; owned by the platform team on a prepared cluster |
| Access settings of the Argo CD instance and the group `kaas-sandbox-argocd-admins` | Cluster only | Yes, owned by the platform team on a prepared cluster |
| Controller Roles for Kafka, the broker PodMonitor and the Registry | Here | Yes |
| Controller Roles for alert rules and credential delivery | Here | Yes |

Argo CD needs no repository credentials today because the repository is public. A GitLab repository in an
air-gapped network will need a read-only deploy token.

## Objects created by hand that the platform needs

| Object | Namespace | Defined | Remark |
|---|---|---|---|
| Keycloak instance, its Service and Route | `keycloak` | Cluster only | |
| PostgreSQL for Keycloak (Deployment, Service, PVC) | `keycloak` | Cluster only | |
| Realm import `kaas-c5-poc` | `keycloak` | Here, `environments/sandbox/keycloak/` (copied from the older repository on 8 December), applied by hand | A realm import creates the realm once; later changes are not applied |
| `cluster-monitoring-config` with user workload monitoring on | `openshift-monitoring` | Here, `environments/sandbox/monitoring/platform` | Owned by the platform team on a prepared cluster |
| `user-workload-monitoring-config` (24h retention, storage) | `openshift-user-workload-monitoring` | Here, same folder | Same |
| Alertmanager configuration | `openshift-monitoring` | Cluster default | No receiver is configured, so alerts notify nobody |

## Secrets that must be supplied from outside

| Secret | Namespace | Purpose | Needed |
|---|---|---|---|
| `keycloak-pgsql-user` | `keycloak` | Keycloak database login | Only if Keycloak is bundled |
| `kaas-c5-realm-bootstrap` | `keycloak` | Passwords of the realm's clients and users; also read by the example's token tool | Only if Keycloak is bundled |
| `registry-db-credentials` | `kaas-c5-registry` | Registry database login | Yes |
| `registry-oidc-trust` | `kaas-c5-registry` | Lets the Registry verify the identity provider | Yes; can be derived from the cluster's CA |
| `kaas-arc-github` | `arc-runners` | GitHub credential of the request check runner | Optional |

Everything else is generated: Kafka user passwords and the cluster CA, the delivered tenant Secrets, the
Keycloak initial admin, and the TLS Secrets issued by OpenShift's service CA.

## The example application

The Orders and Warehouse example is not self-contained. Its Job uses a ServiceAccount (`kaas-r2-harness`) and a
storage claim (`kaas-r2-native-evidence`) left over from earlier tests, an image that exists only in the
sandbox's internal registry (built by `deploy/build.yaml` since 8 December), and, until 8 December, a NetworkPolicy with
fixed load balancer addresses (replaced by `deploy/network.yaml`). It needs its own clean-up
before it can be part of a bootstrap.

## Leftovers

About 120 objects in `kaas-demo` and one namespace (`kaas-r3-negative-peer`) come from earlier qualification
tests: probe ServiceAccounts and NetworkPolicies, a continuity collector, test images and builds, finished Jobs
and archive ConfigMaps. None is needed. Four stale hand-copied Secrets and one failed Job were deleted on
7 December; the rest is untouched.
