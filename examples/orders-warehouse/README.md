# Orders → Warehouse example

Orders publishes `OrderCreated` and Warehouse processes it. Both run as two roles in one program and one Pod in `kaas-demo`, using tenant A. Each role has its own Kafka user and its own Registry token.

## Files

| File | Purpose |
|---|---|
| `main.go`, `client_init.go`, `go.mod` | The program: fetch the schema, publish, consume, store a receipt, commit |
| `order-created-v1.avsc` | Schema v1 (published as `orders-warehouse-sandbox/order-created/1`) |
| `deploy/config-tenant-a.json` | Runtime configuration (disabled by default) |
| `deploy/job-tenant-a.yaml` | Arming and runtime ConfigMaps plus the Job. Replace `RUN_ID` throughout. |
| `deploy/network.yaml` | NetworkPolicy to the Registry's in-cluster HTTPS Service, and the service CA ConfigMap the client trusts |
| `deploy/build.yaml` | BuildConfig for the image, built in the cluster from this folder |
| `deploy/registry-v1-publication.json` | Registry API calls that published v1 (already done) |
| `tools/registry-tokens/` | Issues the two short-lived Registry reader tokens (run from a workstation) |
| `Dockerfile` | Two stages: vet, test and build on UBI 9, then the runtime image |
| `result/demo-20261204-1844/` | The reference run: journal, 4 receipts, hashes. See [below](#the-reference-run). |

## What it does

1. Each role fetches schema v1 and checks its SHA-256 (`f08db912…4c50`).
2. **Orders** sends 4 events as Avro inside a JSON envelope (`kaas-avro-envelope-v1`). It uses `acks=all` with no client retries, keyed by `eventId`.
3. **Warehouse** reads partition 0, decodes each event, writes `<eventId>.warehouse.json` and fsyncs it, then commits the next offset.
4. The run ends with a `journey_reconciled` line once the sent, stored and committed counts all match.

It refuses to start unless the consumer group is empty and fully caught up, and it stops on any unexpected data. Limits: 4 values, at most 16 KiB in total, a 295-second Job deadline.

## Run it once (roles)

0. **Platform, once:** `oc apply -f deploy/network.yaml`. The Registry side (Service `kaas-c5-registry-app-tls` on port 8443 and its ingress rule) comes with the `kaas-c5-registry` Application.
1. **Platform:** check readiness. Kafka and the users are Ready, and `kaas-sbx-a-events-group` is Empty with committed = end offset. Note that end offset.
2. **Platform:** delete the expired token Secrets, then run `tools/registry-tokens/issue-tokens.py --deliver --authority <ref>`.
3. **Developers:** pick `RUN_ID` (`demo-YYYYMMDD-HHMM`). In `deploy/job-tenant-a.yaml`, set the arming `enabled` value to `'true'`. In the runtime JSON, set `execution_enabled`, `authority`, `run_id`, the baseline offsets, `readiness_utc` (within 2 minutes of the start) and `exclusive_topic_and_group_approved`. Add `-execute` to the args. Apply it; the Job is created suspended.
4. **Operations:** start it with `oc patch job kaas-orders-warehouse-<RUN_ID> -n kaas-demo -p '{"spec":{"suspend":false}}'`.
5. **Operations:** confirm the Job Completed with `KAAS_CLIENT_EXIT 0`, committed = start + 4, and lag 0. Copy the evidence from the log into `result/<RUN_ID>/`.
6. **Platform:** suspend the Job again. The tokens expire on their own.

**Registry access.** The client calls the Registry inside the cluster at
`https://kaas-c5-registry-app-tls.kaas-c5-registry.svc:8443/apis/registry/v3` and trusts only OpenShift's service
CA, read from ConfigMap `kaas-orders-warehouse-service-ca` (`registry_ca_file` is required). The Registry's
certificate is issued and renewed by the service CA. Nothing depends on the public route or on load balancer
addresses any more; the hand-made NetworkPolicy `kaas-orders-warehouse-route` was removed on 8 December 2026.
The token tool still logs in through the public Keycloak and Registry addresses, because it runs from a
workstation (on Windows, check out with LF line endings: the route CA file is pinned by its hash; the
repository's `.gitattributes` sees to that). If the group has fallen behind because other clients wrote to the topic, reset it to the latest
offset with the tenant consumer's own credentials before step 1.

**Verified on 8 December 2026** (run `a-tls-20261208-184700`, image `sha256:43043180…9ac4`): both roles resolved
schema v1 from the in-cluster address with only the service CA trusted, 4 events were acknowledged, 4 receipts
stored and 4 offsets committed (112020 to 112024), `journey_reconciled` with 0 missing, `KAAS_CLIENT_EXIT 0`.
The group then showed no members and lag 0, and the Job was suspended again. The hand-made route policy had
been deleted before the run.

## The reference run

`result/<RUN_ID>/` keeps the output of a passing run: `journey.jsonl` (each stage: schema resolved, sent, acknowledged, stored, committed), one receipt per event, and `SHA256SUMS` over those files. It is kept in Git because it shows what a correct run looks like, step by step, and it is used three ways:

| Who | Uses it to |
|---|---|
| Developers | Compare their own client's journal and receipts with a known-good run, stage by stage. |
| Operations | Reconcile an incident the same way: match sent, acknowledged, stored and committed events by event ID. The reference run shows the records to ask for. |
| Platform | Check the service after a change (Kafka upgrade, config change, new tenant setup): run the example again and compare the new result with the reference. |

The hashes show the files were not edited after the run. Credentials never appear in it. When a new run replaces the reference, copy it in with its hashes and update the link in the Files table.

The current image is `image-registry.openshift-image-registry.svc:5000/kaas-demo/kaas-orders-warehouse@sha256:43043180df3188bbee2d227d28c69aa58a6a10a96b9f1c76ddaee1657b729ac4` (tag `registry-tls-20261208`, built 8 December 2026 by `deploy/build.yaml`; binary SHA-256 `09d0b512…4758`). It produces order IDs `DEMO-<tenant>-<runId>-<n>`. The previous image, `sha256:08dac328512fd6547578ff4ec92c0face4e9363b765f144ed00082cce03883f5` (tag `ow-live01-fix1-20261204`, public route), is kept for rollback; it only works with the old `registry_api` and the route CA.
