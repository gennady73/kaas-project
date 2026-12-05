# Tenant templates

- `request.yaml.template`: what an application team fills in. It's a document for review, not something applied to the cluster.
- [`../generate.py`](../generate.py): turns a merged request into the `KafkaTopic` and `KafkaUser` files under `environments/sandbox/tenants/<x>/`. It also writes the credential delivery files into `environments/sandbox/tenants/<x>/delivery/`. Platform settings it applies are in [`../defaults.json`](../defaults.json). Tests: `python3 -m unittest discover -s tenants/tests -v`.
- `topic.yaml.template`, `user.yaml.template`: the patterns for anything written by hand, such as a second topic.

The steps are in the [platform guide](../../docs/platform-guide.md#onboard-a-tenant).
