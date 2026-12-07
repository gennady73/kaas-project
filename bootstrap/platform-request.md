# What the platform needs from a platform team

The bootstrap is designed first for a cluster that a platform team has already prepared with its own Day-2
procedures. This page is the request list for such a cluster. It is a draft: the assumptions have not been
confirmed with a platform team, and each row is a question for the first target cluster.

The rule on such a cluster: the bootstrap never changes what the platform team owns.

## Expected to exist

| Area | What the platform expects | How the preflight checks it |
|---|---|---|
| OpenShift | Version 4.21 (the only version tested) | Checked |
| Argo CD | OpenShift GitOps with an instance the platform may use | Checked |
| Git | A GitLab repository holding a mirror of this repository at a release tag | Not checked yet |
| Operator catalog | A catalog that offers the packages in the [mirror list](mirror/v0.1.0-alpha.4.md) | Checked by package, catalog source and channel |
| Images | The images of the mirror list in a registry the cluster can pull from | Not checked yet |
| Identity provider | Keycloak or another OpenID Connect provider | Only whether a Keycloak operator exists |
| Monitoring | User workload monitoring switched on | Checked |
| Storage | A storage class for Kafka and PostgreSQL volumes | Checked |
| Secret store | Optional: a store such as Vault, reachable through External Secrets | Not checked yet |

## Requests

| Request | Why |
|---|---|
| Namespaces `kafka-operator`, `kaas-kafka`, `kaas-c5-registry`, the External Secrets operator namespace, and one client namespace per tenant | The platform's operators, services and tenant credentials live there |
| Permission to install three operators with manual approval: streams for Apache Kafka, Apicurio Registry, External Secrets (unless External Secrets is already installed) | The platform's services are operator-managed |
| Argo CD projects for the platform and the right to register Applications and one ApplicationSet in them | Everything after the operators is applied through Argo CD |
| Read access from Argo CD to the GitLab repository (a read-only deploy token) | Argo CD pulls the manifests |
| Roles for the Argo CD application controller in the platform's namespaces, as in `gitops/bootstrap/controller-access.yaml`, `recording-rules-access.yaml` and `tenant-delivery-access.yaml` | The shared Argo CD instance has no rights there by default. None of these Roles includes delete |
| Registry clients in the identity provider, with the issuer address and its CA | The Registry authenticates users and services through OpenID Connect |
| Permission to create alert rules in `kaas-kafka`, and a route for the platform's alerts | Alerts exist today but reach nobody |
| A path in the secret store for the Registry database login | The only outside secret that is always required |

## Open questions for the first platform team

1. Does the platform get its own realm in Keycloak, or only clients in a shared realm?
2. May a tenant team register projects and Applications in the shared Argo CD, or does the platform team do it?
3. Is a secret store available, and is External Secrets already installed cluster-wide?
4. Which catalog source name and which image registry does the mirror use?
5. Who approves operator InstallPlans, and how are operator upgrades scheduled?
