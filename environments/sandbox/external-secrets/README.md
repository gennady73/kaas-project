# Credential delivery with External Secrets

Status: **installed on the sandbox and verified for tenant A on 5 December 2026**, applied by hand with
`oc apply -k`. No Argo CD Application reads these folders yet. Tenant B still uses hand-copied Secrets.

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
| `../tenants/a/delivery/` | Tenant A: reader account, Role, SecretStore and two ExternalSecrets | 3 |
| `../tenants/b/delivery/` | Tenant B: the same pattern. Prepared, not applied yet | 3 |

## Access model

Each tenant gets its own namespaced `SecretStore`, never a `ClusterSecretStore`. The store uses a ServiceAccount in
the tenant's namespace. A Role in `kaas-kafka` lets that account `get` only the tenant's own user Secrets and the
cluster CA certificate, by name. Tenant A can therefore never read tenant B's password.

## Support status

The operator is provided and supported by Red Hat (generally available since 1.0). Red Hat's documentation lists
the cloud and Vault providers as tested. The `kubernetes` provider used here, which reads a Secret from another
namespace of the same cluster, is part of the product but is not on that tested list. Confirm with Red Hat before
promising a customer full support for this use.

## Verification on the sandbox (5 December 2026)

Operator 1.3.0 from `redhat-operators`, channel `stable-v1`.

| Check | Result |
| --- | --- |
| `SecretStore` with a Role limited by `resourceNames` | Valid |
| Both `ExternalSecret` resources | Synced within about a minute |
| `property: ca.crt` (key name with a dot) | Read correctly |
| Delivered password and CA against the source | Match, compared by hash |
| Reader account on tenant B's Secrets, the smoke client's Secret, and listing Secrets | Refused |
| Client in `kaas-demo` using only the delivered Secrets | 20 records produced with `acks=all`, 20 of 20 consumed |
| Tenant A producer on tenant B's topic | Refused with `TopicAuthorizationException` |

Not verified yet: password rotation (delete the source user Secret and confirm the new password arrives within
the refresh interval), and the consumer group permission, because the test read the partition without a group.

## New tenants

`tenants/generate.py` writes the same files for a new tenant into `environments/sandbox/tenants/<x>/delivery/`.
The delivery namespace, bootstrap address and CA Secret name come from `tenants/defaults.json`. Apply the folder
with `oc apply -k` after the tenant's users are Ready.

The delivered Secrets use new names (`<user>-kafka`). The hand-copied Secrets that the example applications mount
today are left untouched.
