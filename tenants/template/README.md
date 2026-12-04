# Tenant templates

- `request.yaml.template`: what an application team fills in. It's a document for review, not something applied to the cluster.
- `topic.yaml.template`, `user.yaml.template`: the `KafkaTopic` and `KafkaUser` patterns Platform fills in under `environments/sandbox/tenants/<x>/`.

The steps are in the [platform guide](../../docs/platform-guide.md#onboard-a-tenant).
