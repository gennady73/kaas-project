# Sandbox environment

The live service configuration, managed by the Argo CD Applications listed in the [platform guide](../../docs/platform-guide.md).

| Path | Contents |
|---|---|
| `kafka/` | Kafka `kaas-dev`, its node pool and listener (ns `kaas-kafka`) |
| `registry/postgres/`, `registry/application/` | Apicurio Registry and its PostgreSQL (ns `kaas-c5-registry`) |
| `monitoring/collection/`, `monitoring/recording-rules/` | Broker metrics and the `kaas:broker_*` recording rules |
| `tenants/a/`, `tenants/b/` | Each tenant's events and audit topics, plus producer and consumer users with ACLs and quotas |

Names, URLs, storage and sizing are sandbox values. Change them only through a pull request, then a manual sync of the owning Application. Do not apply this folder directly.
