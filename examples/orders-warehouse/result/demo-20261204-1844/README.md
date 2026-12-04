# Orders to Warehouse role demonstration demo-20261204-1844

**PASS — one tenant-A attempt, four events, 1180 Kafka value bytes, 11 seconds Job runtime, offsets 6033→6037, lag zero.**

## Scope and role handoffs

| Step | Role | What happened | Evidence |
|---|---|---|---|
| 1 | Architect | Selected tenant A, four events, ≤16 KiB values, 295-second Job bound and existing tested image. | User-authorized run-demo-by-roles prompt; immutable image below. |
| 2 | Platform | Kafka/topic/users and relevant Pods Ready, Registry HTTP 200, tenant Argo Synced; group Empty, committed=end=6033. | Readiness 2026-12-04T16:45:59.266976+00:00; metadata-only group queries. |
| 3 | Platform | Verified two Registry tokens expired, deleted only those Secrets, issued fresh reader tokens via deliver-mode helper; CAs reused. | Two fixed token references in runtime; ≥240 seconds remaining at delivery/start. |
| 4 | Orders + Warehouse developers | Checked schema/hash, topic/group, mounted references and unique run configuration; created two armed ConfigMaps and one suspended Job. | Run ID `demo-20261204-1844`; Job UID `8248d98b-3602-414b-bdea-efe682e9d9e8`. |
| 5 | Operations | Started the new Job once at offset 6033. | Requested start 2026-12-04T16:47:01.360245+00:00; Job start 2026-12-04T16:47:02Z. |
| 6 | Orders application | Resolved schema and published four records with acks=all. | journey.jsonl: schemas_resolved, four publish_intent and broker_ack stages. |
| 7 | Warehouse application | Decoded four records, synced receipts and explicitly committed next offsets. | Four receipt files and warehouse_stored/offset_committed stages. |
| 8 | Operations | Matched IDs/hashes, ACKs, receipts, commits and final group; Job Completed/client exit zero. | Final Empty/members0/committed=end=6037/lag0; journal and receipt table. |
| 9 | Platform | Suspended only the new Job; old Job UIDs/resourceVersions/suspension unchanged; tokens left to expire. | New Job suspend=true; old Jobs checked before/after. |
| 10 | Operations + developers | Exported journal/receipts and hashes from bounded Pod-log frames; originals remain on existing PVC. | SHA256SUMS and five evidence files in this folder. |

## Exact resources and result

- Job: `kaas-demo/kaas-orders-warehouse-demo-20261204-1844`; Pod: `kaas-orders-warehouse-demo-20261204-1844-m9tbq`.
- Arming/runtime ConfigMaps: `demo-20261204-1844-arming`, `demo-20261204-1844-runtime`.
- Kafka topic/group: `kaas-sbx-a-events` / `kaas-sbx-a-events-group`; one partition, separate producer/consumer identities.
- Registry schema: `orders-warehouse-sandbox/order-created/1`; pinned hash `f08db9122ec7daca094ec164403f1611af554a792779922f326ff43a36084c50`; not republished.
- Image requested and observed: `image-registry.openshift-image-registry.svc:5000/kaas-demo/kaas-orders-warehouse@sha256:08dac328512fd6547578ff4ec92c0face4e9363b765f144ed00082cce03883f5`.
- Existing evidence PVC: `kaas-demo/kaas-r2-native-evidence`; originals under `/orders-warehouse/demo-20261204-1844`.
- Job start/completion: `2026-12-04T16:47:02Z` / `2026-12-04T16:47:13Z`; client exit 0; missing/duplicate/unresolved 0.

The reused tested image produces the accepted historical `DEMO-a-<n>` order IDs; the newer source-only order-ID change was not built or run.

| Event ID | Order ID | Record offset | Committed next offset |
|---|---|---:|---:|
| demo-20261204-1844-0 | DEMO-a-0 | 6033 | 6034 |
| demo-20261204-1844-1 | DEMO-a-1 | 6034 | 6035 |
| demo-20261204-1844-2 | DEMO-a-2 | 6035 | 6036 |
| demo-20261204-1844-3 | DEMO-a-3 | 6036 | 6037 |

## Evidence

`journey.jsonl` records two schema resolutions, four intents, four broker ACKs, four durable receipts and four commits, followed by journey reconciliation. The four `<eventId>.warehouse.json` files contain decoded events, schema references, record offsets and serialized-value hashes. `SHA256SUMS` covers exact exported file bytes. Export used fixed bounded frames emitted after fsync; no independent post-exit volume remount/readback was performed.

No Kafka/topic/user/ACL/quota, Argo, Keycloak or Registry change, offset reset, image rebuild or old-Job start occurred. Only the two expired token Secrets were replaced and the three new run objects created; the new Job was started once and suspended afterwards. Existing documents and the kaas-demo checkout were not edited. API credentials were held in memory and not written to kubeconfig or this evidence. Both fixed Registry token Secrets are left to expire; no credentials appear in this folder.
