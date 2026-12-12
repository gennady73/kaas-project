# Diagrams

The diagrams in the docs are SVG images rendered from the Mermaid sources here. Click a diagram in any doc to open the raw SVG full screen, where the browser can zoom it.

| Source | Used in |
|---|---|
| `flow.mmd` | [README](../../README.md): the end-to-end flow |
| `map-architecture.mmd` | [Architecture](../architecture.md): the whole system map |
| `map-developer.mmd`, `map-platform.mmd`, `map-operations.mmd`, `map-validation.mmd` | The same map with one part highlighted, in the [developer](../developer-guide.md), [platform](../platform-guide.md) and [operations](../operations.md) guides and in [validation](../../validation/README.md) |
| `contract.mmd` | [Service contract](../service-contract.md) |
| `deployment.mmd` | [Architecture](../architecture.md#deployment): namespaces and what runs where on the sandbox |
| `rollout-sequence.mmd` | [Architecture](../architecture.md#from-request-to-running-clients): request PR to running clients |

To change a diagram, edit its `.mmd` file, then run `sh docs/diagrams/render.sh` (needs Node.js) and commit both the `.mmd` and the `.svg`. The four `map-*` files share the same nodes and edges and differ only in their `class` and `linkStyle` lines, so change all of them together.
