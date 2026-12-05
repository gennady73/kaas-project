# Validation tests

[![System map, request check part highlighted](../docs/diagrams/map-validation.svg)](../docs/diagrams/map-validation.svg?raw=true)

<sub>Click the image to open it full screen and zoom.</sub>

Highlighted: the part the request check uses. It tests against dedicated smoke topics in the same Kafka cluster, never a tenant's topics. The whole map is in [Architecture](../docs/architecture.md).

Tests that check a request, or the platform itself, before a decision. Nothing here is part of the running service, and no Argo Application manages these files. Each test creates what it needs for a run and removes it afterwards.

| Test | Use it | Who | Files |
|---|---|---|---|
| Request check | Before approving a topic request | Platform owner, from GitHub | [`request-check/`](request-check/README.md), runner in [`request-check/runner/`](request-check/runner/README.md), test topics in [`request-smoke/`](request-smoke/) |
| 24-hour activity simulation (proposed) | Before raising quotas, onboarding a large tenant, or after a Kafka upgrade | Operations, with the platform owner | Not built yet |
| Evidence store dashboard | While test results are kept in the evidence store | Operations | [`evidence-sink/`](evidence-sink/) |

## Request check

**Why.** A topic request names partitions, retention, message size and expected rate. Before approval, the platform owner proves the cluster can deliver that, under the tenant quotas, without touching the tenant's real topic. The result is the evidence that approves or rejects the request.

**When.** Every new topic request, and every request that changes a topic's settings or a tenant's quotas.

**How.** The check starts when a request PR is opened or updated from a branch of this repository. For a PR from a fork, the platform owner starts it with **Actions > Request check > Run workflow** and the PR number. An in-cluster runner runs [`run_check.py`](request-check/README.md#run-a-check-on-the-cluster) against the four `kaas-dev-smoke-*` topics with the `kaas-smoke-client` account, builds the evidence record, and posts the verdict on the PR as `kaas/request-check`. The setup and the security guards are in [`request-check/runner/`](request-check/runner/README.md). If the runner is down, the owner runs `run_check.py` from an `oc` session instead.

`request-smoke/` holds the smoke topics and account the check uses. They are live already (see [Current state](#current-state-in-the-sandbox)); apply them only if they were removed.

### The evidence decides

The evidence record is the trigger for the decision. The platform owner does not approve on judgement alone: a request whose evidence passes every check is approved, and one that fails any check is rejected with the record as the reason. A request without a record is not reviewed.

Evidence record, one per run, kept as a workflow artifact for 30 days (the exact format is `request-evidence/v1` in [`request-check/`](request-check/README.md#evidence-record)):

| Field | Example |
|---|---|
| Request | tenant, topic name, pull request link |
| Requested settings | partitions, retention, max message size, expected rate |
| Run | run ID, start and end time, client version |
| Sent / acknowledged / received | 1000 / 1000 / 1000 |
| Largest message sent | 2.9 MiB |
| Producer and consumer throttle time | 0 ms |
| Consumer lag at end | 0 |
| Topic `Ready` and in-sync replicas at end | True, 3 of 3 |
| Result | PASS or FAIL, with the failed check named |

Checks, in short (the exact rules and thresholds are in [`request-check/`](request-check/README.md#the-checks) and `checks.json`):

| Check | Pass when |
|---|---|
| Delivery | Every acknowledged message was received, with no duplicates by event ID |
| Durability | Every send used `acks=all` and succeeded with 2 in-sync replicas |
| Size | The largest requested message size was sent and received |
| Rate | The requested rate was held for the run without throttling beyond the tenant quota |
| Catch-up | Consumer lag returned to 0 within one minute of the last send |
| Health | No broker restart and no under-replicated partition during the run |

`evaluate.py` turns a record into APPROVE, REJECT or INCONCLUSIVE. `kaas/request-check` is a required status on `main` (ruleset `topic-request-check`), so a request PR can merge only after APPROVE.

The account can only reach topics and groups that start with `kaas-dev-smoke-`, so it can never read or write a tenant's data.

## 24-hour activity simulation (proposed)

**Why.** The request check runs for minutes and proves one request works. It does not show what a full day of traffic does: retention filling disks, lag building at peak, quota throttling, broker load. Capacity decisions need that.

**When.** Before raising a tenant's quotas, before onboarding a tenant much larger than the current ones, and after a Kafka or operator upgrade.

**How (to build).** Use a dedicated load-test tenant (topics, account and quotas created from `tenants/template/`), drive a realistic daily traffic shape for 24 hours, and read the result from the existing broker metrics, consumer-lag rules and alerts. Remove the tenant afterwards. This is the same flow as the request check, only longer. Its load client is xk6, which is not in this repository yet.

## Evidence store dashboard

`evidence-sink/prometheusrule.yaml` records free space and availability of the test evidence store in `kaas-demo` (PVC `kaas-r2-native-evidence`, Deployment `kaas-r2-evidence`). Earlier test runs stored their results there. The Deployment is scaled to zero, and the 3 GiB volume is kept. Retire this rule when the evidence store itself is retired.

## Current state in the sandbox

Copies of all six objects are live: the four `kaas-dev-smoke-*` topics and `kaas-smoke-client` in `kaas-kafka`, and `kaas-dashboard-evidence-platform` in `kaas-demo`. They are left from earlier test runs. Argo still lists them under `kaas-demo-kafka` and `kaas-dashboard-recordings`, because they were created under those apps. Their `IgnoreExtraneous` and `Prune=false,Delete=false` annotations keep Argo from removing them. Argo still lists them as OutOfSync with `requiresPruning`, and a sync without prune leaves them alone. They can stay until the next test run. A run can reuse them, or `oc delete` them first and apply the copies from this folder.
