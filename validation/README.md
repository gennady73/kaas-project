# Validation tests

Tests that check a request, or the platform itself, before a decision. Nothing here is part of the running service, and no Argo Application manages these files. A platform owner applies them by hand for a test and removes them afterwards.

| Test | Use it | Who | Files |
|---|---|---|---|
| Request smoke test | Before approving a topic request | Platform owner | [`request-smoke/`](request-smoke/), checked by [`request-check/`](request-check/README.md) |
| 24-hour activity simulation (proposed) | Before raising quotas, onboarding a large tenant, or after a Kafka upgrade | Operations, with the platform owner | Not built yet |
| Evidence store dashboard | While test results are kept in the evidence store | Operations | [`evidence-sink/`](evidence-sink/) |

## Request smoke test

**Why.** A topic request names partitions, retention, message size and expected rate. Before approval, the platform owner proves the cluster can deliver that, under the tenant quotas, without touching the tenant's real topic. The result is the evidence that approves or rejects the request.

**When.** Every new topic request, and every request that changes a topic's settings or a tenant's quotas.

**How.**

1. Set the four topics in `request-smoke/topics.yaml` to the settings the request asks for.
2. `oc apply -f validation/request-smoke/` creates the four topics and the `kaas-smoke-client` account.
3. Run a short producer and consumer as `kaas-smoke-client` at the requested message size and rate. Record what was sent, what was received, the latency and any throttling. The client is [`request-check/Smoke.java`](request-check/Smoke.java).
4. Write the evidence record (below) and attach it to the request pull request.
5. `oc delete -f validation/request-smoke/` removes the topics and the account.

### The evidence decides

The evidence record is the trigger for the decision. The platform owner does not approve on judgement alone: a request whose evidence passes every check is approved, and one that fails any check is rejected with the record as the reason. A request without a record is not reviewed.

Evidence record, one per run, kept with the request:

| Field | Example |
|---|---|
| Request | tenant, topic name, pull request link |
| Requested settings | partitions, retention, max message size, expected rate |
| Run | run ID, start and end time, client version |
| Sent / acknowledged / received | 1000 / 1000 / 1000 |
| Largest message sent | 2.9 MiB |
| Producer and consumer throttle time | 0 ms |
| Consumer lag at end | 0 |
| Topic `Ready` and in-sync replicas at end | True, 2 of 2 |
| Result | PASS or FAIL, with the failed check named |

Checks (proposed; adjust before first use):

| Check | Pass when |
|---|---|
| Delivery | Every acknowledged message was received, with no duplicates by event ID |
| Durability | Every send used `acks=all` and succeeded with 2 in-sync replicas |
| Size | The largest requested message size was sent and received |
| Rate | The requested rate was held for the run without throttling beyond the tenant quota |
| Catch-up | Consumer lag returned to 0 within one minute of the last send |
| Health | No broker restart and no under-replicated partition during the run |

The record format and the evaluator are in [`request-check/`](request-check/README.md); `evaluate.py` turns a record into APPROVE, REJECT or INCONCLUSIVE. Later, the same checks can run as a required check on the request pull request, so a failing record blocks the merge on its own.

The account can only reach topics and groups that start with `kaas-dev-smoke-`, so it can never read or write a tenant's data.

## 24-hour activity simulation (proposed)

**Why.** The smoke test runs for minutes and proves one request works. It does not show what a full day of traffic does: retention filling disks, lag building at peak, quota throttling, broker load. Capacity decisions need that.

**When.** Before raising a tenant's quotas, before onboarding a tenant much larger than the current ones, and after a Kafka or operator upgrade.

**How (to build).** Use a dedicated load-test tenant (topics, account and quotas created from `tenants/template/`), drive a realistic daily traffic shape for 24 hours, and read the result from the existing broker metrics, consumer-lag rules and alerts. Remove the tenant afterwards. This is the same flow as the smoke test, only longer, so it can reuse the same client once that is in this repository.

## Evidence store dashboard

`evidence-sink/prometheusrule.yaml` records free space and availability of the test evidence store in `kaas-demo` (PVC `kaas-r2-native-evidence`, Deployment `kaas-r2-evidence`). Earlier test runs stored their results there. The Deployment has been scaled to zero since the December cleanup, and the 3 GiB volume is kept. Retire this rule when the evidence store itself is retired.

## Current state in the sandbox

Copies of all six objects are live: the four `kaas-dev-smoke-*` topics and `kaas-smoke-client` in `kaas-kafka`, and `kaas-dashboard-evidence-platform` in `kaas-demo`. They are left from the November and December runs. Argo still lists them under `kaas-demo-kafka` and `kaas-dashboard-recordings`, because they were created under those apps. Their `IgnoreExtraneous` and `Prune=false,Delete=false` annotations keep Argo from reporting or removing them. They can stay until the next test run. A run can reuse them, or `oc delete` them first and apply the copies from this folder.
