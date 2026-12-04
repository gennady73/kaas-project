# Request check

Decides a tenant topic request from evidence. A request is approved only when a test run proves the cluster can carry it within the requested limits.

| Verdict | Exit code | Meaning | Next step |
|---|---|---|---|
| APPROVE | 0 | Every check passed | Platform owner merges the request PR |
| REJECT | 1 | At least one check failed | Close the PR with the verdict as the reason |
| INCONCLUSIVE | 2 | Nothing failed, but evidence is missing or malformed | Fix the run and run again. Never approve. |

## Files

| File | Role | Origin |
|---|---|---|
| `checks.json` | Thresholds and platform limits. Tune them here. | New |
| `prepare_cases.py` | Expected records for the run, sized from the request: 1 KiB, 64 KiB, half of max and exactly max, on each of the four smoke topics | `kaas-demo/tests/dev-smoke/prepare_cases.py` |
| `Smoke.java` | Smoke client: sends every expected record with `acks=all`, receives and checksums each one, commits offsets | `kaas-demo/tests/dev-smoke/Smoke.java` (PASS 2026-11-23) |
| `reconcile.py` | Delivery check of the client log against the expected records | `kaas-demo/tests/dev-smoke/reconcile.py` |
| `build_record.py` | Joins the request, delivery result, perf test output and platform facts into one evidence record | New |
| `evaluate.py` | Applies the checks and prints the verdict | New |
| `run_check.py` | Runs one check on the cluster with `oc` and prints the verdict | New |
| `job/smoke-job.yaml`, `job/perf-job.yaml` | The two Jobs it runs, as templates | New |
| `collect_platform.py` | Topic `Ready`, in-sync replicas and broker restarts from what the run saved | New |
| `samples/` | An example request and an example evidence record | New |
| `tests/` | Offline tests | New |
| `runner/` | Runs the check from GitHub on an in-cluster runner and posts the verdict on the PR. See [runner/README.md](runner/README.md). | New |

The three adapted files keep their original logic. What changed: record count, topic count and deadlines now come from the request instead of being fixed at 16 records, 4 topics and 300 s, and the xk6 path is dropped. The xk6 client stays the tool for the 24-hour simulation.

## The checks

| Check | Pass when |
|---|---|
| Request | Size at most 3 MiB, expected peak at most the requested producer quota, quotas, partitions and retention within the platform limits. Checked before any run: `evaluate.py --request request.yaml`. |
| Delivery | Every record acknowledged and received once, with the right size and checksum, at the acknowledged location |
| Durability | `acks=all`, at least 2 in-sync replicas, smoke topic `Ready` |
| Size | The largest requested message size was sent |
| Rate | `kafka-producer-perf-test` reached at least 95% of the expected peak, with no producer throttling, using a test account whose quota equals the requested quota |
| Catch-up | Nothing left unread, and the last record was read within 60 s of the last send |
| Health | No broker restart and no under-replicated partition during the run |

A check whose evidence is missing reports MISSING. Any FAIL gives REJECT. Otherwise any MISSING gives INCONCLUSIVE.

## Evidence record

`request-evidence/v1`, one JSON file per run. See [`samples/record.example.json`](samples/record.example.json). It has five parts: `request`, `run`, `delivery`, `rate` and `platform`, plus `evidence_sha256`, the hashes of the files it was built from. Values that could not be measured are `null`.

## Run a check on the cluster

Platform owner, logged in with `oc`, from the repository root:

```sh
python3 validation/request-check/run_check.py \
  --request tenants/<x>/request.yaml --run-id req-<tenant>-<yyyymmdd-hhmm> --out checks/req-<tenant>-<yyyymmdd-hhmm>
```

It needs Python 3 with PyYAML when the request is YAML. It takes about 6 minutes and runs these steps:

1. **Request limits.** A request the platform cannot meet is rejected here, before anything touches the cluster.
2. **Smoke Job** in `kaas-demo` (`kaas-request-check-<run>-smoke`). The client sends each expected record once with `acks=all`, reads it back, checks it and commits. It then reads the smoke topics' replicas through the Admin API, which needs only the Describe permission the smoke account already has. It runs at most 300 s.
3. **Requested quota.** `kaas-smoke-client` gets the requested producer and consumer quotas, so the rate test meets the same limit as the tenant would.
4. **Perf Job** (`kaas-request-check-<run>-perf`). `kafka-producer-perf-test` sends at the expected peak rate for 120 s.
5. **Cleanup.** The original quota is restored and the run Secret and ConfigMap are deleted, also when a step fails.
6. **Evidence and verdict.** The record and verdict are written to `--out`, and the exit code is the verdict's.

What it changes on the cluster: one Secret and one ConfigMap (both deleted at the end) and two Jobs in `kaas-demo`, all labelled `kaas.example.com/run-id=<run>`, plus the smoke account's quota for the length of the rate test. The Jobs remove themselves after 24 hours. The pods carry the `kaas.example.com/r2-component: client` label, whose NetworkPolicy allows only DNS and Kafka on port 9093. They use the broker's own AMQ Streams image, and no service account token is mounted. The password goes from Secret to Secret and is never printed or saved.

Lag is measured by the smoke client itself, because the Kafka Exporter only watches `kaas-sbx-*` topics. Replicas and under-replicated partitions are read once, at the end of the smoke run.

## Run the tests

```sh
python3 -m unittest discover -s validation/request-check/tests -v
```

They need Python 3 and PyYAML, and no cluster. They check every verdict path, including tampered and malformed records, a full record built from a synthetic client log, the Job templates, and `run_check.py` end to end against a fake `oc`. That last test confirms the quota is restored, the Secret deleted and the password never written out.

## Try the evaluator

```sh
python3 validation/request-check/evaluate.py --request validation/request-check/samples/request.example.json
python3 validation/request-check/evaluate.py --record validation/request-check/samples/record.example.json
```
