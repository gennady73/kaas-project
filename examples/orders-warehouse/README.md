# Orders → Warehouse example

Orders publishes `OrderCreated` and Warehouse processes it. Both run as two roles in one program and one Pod in `kaas-demo`, using tenant A. Each role has its own Kafka user and its own Registry token.

## Files

| File | Purpose |
|---|---|
| `main.go`, `client_init.go`, `go.mod` | The program: fetch the schema, publish, consume, store a receipt, commit |
| `order-created-v1.avsc` | Schema v1 (published as `orders-warehouse-sandbox/order-created/1`) |
| `deploy/config-tenant-a.json` | Runtime configuration (disabled by default) |
| `deploy/job-tenant-a.yaml` | Arming and runtime ConfigMaps plus the Job. Replace `RUN_ID` throughout. |
| `deploy/registry-v1-publication.json` | Registry API calls that published v1 (already done) |
| `tools/registry-tokens/` | Issues the two short-lived Registry reader tokens |
| `Dockerfile` | Runtime image |
| `result/demo-20261204-1844/` | The reference run: journal, 4 receipts, hashes. See [below](#the-reference-run). |

## What it does

1. Each role fetches schema v1 and checks its SHA-256 (`f08db912…4c50`).
2. **Orders** sends 4 events as Avro inside a JSON envelope (`kaas-avro-envelope-v1`). It uses `acks=all` with no client retries, keyed by `eventId`.
3. **Warehouse** reads partition 0, decodes each event, writes `<eventId>.warehouse.json` and fsyncs it, then commits the next offset.
4. The run ends with a `journey_reconciled` line once the sent, stored and committed counts all match.

It refuses to start unless the consumer group is empty and fully caught up, and it stops on any unexpected data. Limits: 4 values, at most 16 KiB in total, a 295-second Job deadline.

## Run it once (roles)

1. **Platform:** check readiness. Kafka and the users are Ready, and `kaas-sbx-a-events-group` is Empty with committed = end offset. Note that end offset.
2. **Platform:** delete the expired token Secrets, then run `tools/registry-tokens/issue-tokens.py --deliver --authority <ref>`.
3. **Developers:** pick `RUN_ID` (`demo-YYYYMMDD-HHMM`). In `deploy/job-tenant-a.yaml`, set the arming `enabled` value to `'true'`. In the runtime JSON, set `execution_enabled`, `authority`, `run_id`, the baseline offsets, `readiness_utc` (within 2 minutes of the start) and `exclusive_topic_and_group_approved`. Add `-execute` to the args. Apply it; the Job is created suspended.
4. **Operations:** start it with `oc patch job kaas-orders-warehouse-<RUN_ID> -n kaas-demo -p '{"spec":{"suspend":false}}'`.
5. **Operations:** confirm the Job Completed with `KAAS_CLIENT_EXIT 0`, committed = start + 4, and lag 0. Copy the evidence from the log into `result/<RUN_ID>/`.
6. **Platform:** suspend the Job again. The tokens expire on their own.

**Known limit of the sandbox setup.** The example reaches the Registry through its public route, and the
NetworkPolicy `kaas-orders-warehouse-route` in `kaas-demo` (created by hand, not in this repository) allows that
only to two fixed load balancer addresses. Those addresses can change when the sandbox restarts; the client then
stops with `STOP registry_transport` before it connects to Kafka. On 7 December 2026 the addresses were updated
by hand and the run passed with the delivered Kafka Secrets. A lasting fix has the client call the Registry's
Service inside the cluster over TLS, which needs a change to the fixed Registry address in `main.go`, a rebuilt
image, and both NetworkPolicies in this repository. If the group has fallen behind because other clients wrote
to the topic, reset it to the latest offset with the tenant consumer's own credentials before step 1.

## The reference run

`result/<RUN_ID>/` keeps the output of a passing run: `journey.jsonl` (each stage: schema resolved, sent, acknowledged, stored, committed), one receipt per event, and `SHA256SUMS` over those files. It is kept in Git because it shows what a correct run looks like, step by step, and it is used three ways:

| Who | Uses it to |
|---|---|
| Developers | Compare their own client's journal and receipts with a known-good run, stage by stage. |
| Operations | Reconcile an incident the same way: match sent, acknowledged, stored and committed events by event ID. The reference run shows the records to ask for. |
| Platform | Check the service after a change (Kafka upgrade, config change, new tenant setup): run the example again and compare the new result with the reference. |

The hashes show the files were not edited after the run. Credentials never appear in it. When a new run replaces the reference, copy it in with its hashes and update the link in the Files table.

The last image built is `image-registry.openshift-image-registry.svc:5000/kaas-demo/kaas-orders-warehouse@sha256:08dac328…83f5`. It produces order IDs `DEMO-a-<n>`. The current `main.go` produces `DEMO-<tenant>-<runId>-<n>`, so rebuild the image to get the new format.
