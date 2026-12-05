# Credential delivery with External Secrets

Status: **prepared, not installed.** Nothing in this folder is applied to the sandbox yet, and no Argo CD
Application reads it. Tenant credentials are still copied by hand until this is rolled out and verified.

## What it does

The Strimzi User Operator writes each tenant user's password Secret in `kaas-kafka`, where tenants have no access.
The External Secrets Operator for Red Hat OpenShift copies it into the tenant's own namespace as one ready-to-mount
Secret that also carries the bootstrap address, the user name and the cluster CA certificate. It re-reads the source
every hour, so a rotated password or a renewed CA arrives without anyone handling it. No password is stored in Git.

## Folders

| Folder | Content | Apply order |
| --- | --- | --- |
| `operator/` | Namespace, OperatorGroup and Subscription (`redhat-operators`, channel `stable-v1`) | 1 |
| `config/` | `ExternalSecretsConfig` named `cluster`, which makes the operator deploy External Secrets | 2, after the operator is ready |
| `../tenants/a/delivery/` | Pilot for tenant A: reader account, Role, SecretStore and two ExternalSecrets | 3 |

## Access model

Each tenant gets its own namespaced `SecretStore`, never a `ClusterSecretStore`. The store uses a ServiceAccount in
the tenant's namespace. A Role in `kaas-kafka` lets that account `get` only the tenant's own user Secrets and the
cluster CA certificate, by name. Tenant A can therefore never read tenant B's password.

## Support status

The operator is provided and supported by Red Hat (generally available since 1.0). Red Hat's documentation lists
the cloud and Vault providers as tested. The `kubernetes` provider used here, which reads a Secret from another
namespace of the same cluster, is part of the product but is not on that tested list. Confirm with Red Hat before
promising a customer full support for this use.

## To verify on the sandbox before relying on it

1. The `SecretStore` reports `Valid` with a Role that is limited by `resourceNames`.
2. `property: ca.crt` is read as a plain key (the key name contains a dot).
3. The delivered Secret works with a real client from `kaas-demo`.
4. Deleting the source user Secret makes Strimzi issue a new password, and it arrives within the refresh interval.

The delivered Secrets use new names (`<user>-kafka`). The hand-copied Secrets that the example applications mount
today are left untouched.
