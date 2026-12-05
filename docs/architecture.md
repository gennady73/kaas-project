# Architecture

This is the whole service. Each guide shows the same map with its own part highlighted.

[![KaaS system map](diagrams/map-architecture.svg)](diagrams/map-architecture.svg?raw=true)

<sub>Click the image to open it full screen and zoom.</sub>

## Components

| Component | Where | Purpose |
|---|---|---|
| Kafka `kaas-dev` | ns `kaas-kafka`, 3 combined broker/controller nodes, 20 Gi each | Carries events. Internal TLS listener on port 9093, SCRAM-SHA-512. |
| Streams operator | cluster | Creates topics and users from `KafkaTopic` and `KafkaUser` resources |
| Apicurio Registry | ns `kaas-c5-registry`, PostgreSQL backend | Stores versioned Avro schemas. API at `https://kaas-c5-registry-api.apps.ocp.rddgh.sandbox3088.opentlc.com/apis/registry/v3` |
| Keycloak | ns `keycloak`, realm `kaas-c5-poc` | Logins and roles for the Registry (`sr-admin`, `sr-developer`, `sr-readonly`) |
| Argo CD | ns `openshift-gitops` | Applies `environments/sandbox/*`. Sync is manual only. |
| Monitoring | `environments/sandbox/monitoring/` | Broker metrics, plus six recording rules (scrape problem, missing metrics, under-min-ISR, under-replicated, offline partitions, active controllers) |

## Key boundaries

- **Configuration goes through Git and Argo. Events go directly** from clients to Kafka.
- **Kafka access and Registry access are separate.** A Registry role gives no Kafka permission, and Kafka ACLs give no Registry access.
- **Isolation** comes from the listener allowing only `kaas-kafka` and `kaas-demo` as client namespaces, together with per-user ACLs. This is not full multi-tenant isolation.
- **Durability:** RF 3, minimum in-sync replicas 2, `acks=all`. Writes continue with one broker down. If only one replica is in sync, writes stop. Retention is 6 hours, which is a buffer, not an archive.
- **These are sandbox settings**, not production sizing. PostgreSQL runs a single instance.
