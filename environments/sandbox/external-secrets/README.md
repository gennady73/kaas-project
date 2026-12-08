# Credential delivery with External Secrets

Status: **installed on the sandbox and in use for tenants A and B.** The operator and its config were applied by
hand with `oc apply -k`. Each tenant's delivery folder is applied by the tenant's Argo CD Application.

## What it does

The Strimzi User Operator writes each tenant user's password Secret in `kaas-kafka`, where tenants have no access.
The External Secrets Operator for Red Hat OpenShift copies it into the tenant's own namespace as one ready-to-mount
Secret that also carries the bootstrap address, the user name and the cluster CA certificate. It re-reads the source
every hour, so a rotated password or a renewed CA arrives without anyone handling it. No password is stored in Git.

## Folders

| Folder | Content | Apply order |
| --- | --- | --- |
| `operator/` | Namespace, OperatorGroup and Subscription (`redhat-operators`, channel `stable-v1`, pinned to 1.3.0 with manual InstallPlan approval) | 1 |
| `config/` | `ExternalSecretsConfig` named `cluster`, which makes the operator deploy External Secrets | 2, after the operator is ready |
| `../tenants/<x>/delivery/` | Per tenant: reader account, Role, SecretStore and two ExternalSecrets | 3, by the tenant's Argo CD Application |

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

### Under Argo CD, tenant B and rotation (6 December 2026)

| Check | Result |
| --- | --- |
| Tenant A's Application (`auto`) takes over the six hand-applied delivery objects | Synced by itself about 4 minutes after the merge; delivered Secrets unchanged by hash |
| Tenant B's Application (`manual`) after a manual Sync | Six delivery objects created, store Valid, both Secrets synced and matching the source |
| Isolation between tenants | Each reader account is refused for the other tenant's Secrets and for listing |
| Rotation of tenant A's producer password | New password issued within a second; after a forced refresh the delivered Secret matched it; a client using only the delivered Secret produced 5 records with `acks=all` |

### Automatic pickup, consumer group and the Orders example (7 December 2026)

| Check | Result |
| --- | --- |
| Automatic pickup after rotating tenant B's consumer password, with no forced refresh | The delivered Secret took the new password at the next hourly refresh, 28 min 50 s after the rotation. The ExternalSecret stayed `SecretSynced` throughout. A client using only the delivered Secret then logged in and read its group |
| Access during that wait | A client using the delivered Secret cannot log in between the rotation and the refresh. The worst case is about one hour, which is why the procedure below forces the refresh |
| Consumer group permission with a delivered Secret | Tenant A's consumer reset the offsets of its own group using only `kaas-sbx-a-consumer-kafka` |
| Orders and Warehouse example with delivered Secrets | Completed: schema resolved, 4 events produced, consumed, stored and committed, no authentication or TLS error |

### Source Secret missing for 5 minutes (8 December 2026)

A throwaway user `kaas-outage-test` (no ACLs) with its own store and an ExternalSecret refreshing every minute was
used, so that no tenant was touched. The User Operator recreates a deleted user Secret within a second, so its
reconciliation was paused (`strimzi.io/pause-reconciliation`) and the source Secret deleted from 18:36:05 to
18:41:19 UTC. All test objects were deleted afterwards.

| Check | Result |
|---|---|
| SecretStore | Stayed `Valid` throughout: the store only checks that it can reach the API |
| ExternalSecret | `SecretSyncedError` ("could not get secret data from provider", event `UpdateFailed`: secret not found) from the first refresh after the deletion, 18:36:44; 9 failed attempts until 18:40:59 |
| Delivered Secret | Kept as it was: same UID, same resource version, same password. A client keeps working with it as long as Kafka still accepts that password |
| After the source came back (new password, 18:41:19) | No change for about 4 minutes, because the controller backs off after repeated errors. At 18:45:15 the ExternalSecret was `SecretSynced` again by itself and the delivered Secret held the new password (same UID, updated in place) |

So a missing source does not break clients that already run, and delivery recovers without a hand step, but a
few minutes later than the refresh interval suggests. After a long outage, force the refresh as in the
rotation procedure below.

## Rotating a password

1. Delete the user's Secret in `kaas-kafka`, for example `oc delete secret kaas-sbx-a-producer -n kaas-kafka`.
   The User Operator creates a new password at once. From then on Kafka accepts only the new one.
2. Refresh the delivered Secret right away, otherwise clients fail to authenticate until the next hourly refresh:
   `oc annotate externalsecret kaas-sbx-a-producer-kafka -n kaas-demo force-sync=$(date +%s) --overwrite`
3. Restart clients that read the password only at start.

A hand-copied Secret would not be updated by this, so clients must mount the delivered
`<user>-kafka` Secrets.

## New tenants

`tenants/generate.py` writes the same files for a new tenant into `environments/sandbox/tenants/<x>/delivery/`
and lists the folder in the tenant's kustomization, so the tenant's Argo CD Application applies it. The delivery
namespace, bootstrap address and CA Secret name come from `tenants/defaults.json`. Argo CD's access to the
delivery kinds in `kaas-demo` comes from `gitops/bootstrap/tenant-delivery-access.yaml`.

The delivered Secrets use new names (`<user>-kafka`). The Orders and Warehouse example (tenant A) and tenant B's
client checks mount them. No hand-copied tenant user Secret is left in `kaas-demo`: the four copies
(`kaas-sbx-a-producer`, `kaas-sbx-a-consumer`, `kaas-sbx-b-producer`, `kaas-sbx-b-consumer`, two of them with
passwords that stopped working at the rotation tests) were deleted on 7 December 2026.

### Tenant B on the delivered Secrets only (8 December 2026)

| Check | Result |
|---|---|
| Tenant user Secrets in `kaas-demo` | Only the four delivered ones, each owned by its ExternalSecret (`SecretSynced`) |
| Workloads that reference a hand-copied tenant Secret | None running. Two finished tenant A Jobs from 4 December (`kaas-orders-warehouse-a-owfix1`, `kaas-orders-warehouse-demo-20261204-1844`) still name the deleted copies in their specs; they never start again |
| Tenant B clients | Job `kaas-sbx-b-rotation-check-202459` (7 December) and the check below mount only `kaas-sbx-b-*-kafka` |
| Login with `kaas-sbx-b-producer-kafka` and `kaas-sbx-b-consumer-kafka` | Both authenticated and listed 3 brokers, no authentication error |
| `kaas-sbx-b-events-group` | No active members, committed offset = end offset, lag 0. Nothing was written or committed by the check |
