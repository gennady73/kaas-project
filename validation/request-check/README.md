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
| `samples/` | An example request and an example evidence record | New |
| `tests/` | Offline tests | New |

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

## Run the tests

```sh
python3 -m unittest discover -s validation/request-check/tests -v
```

They need only Python 3. They check every verdict path, including tampered and malformed records, and a full record built from a synthetic client log.

## Try the evaluator

```sh
python3 validation/request-check/evaluate.py --request validation/request-check/samples/request.example.json
python3 validation/request-check/evaluate.py --record validation/request-check/samples/record.example.json
```
